//! `read_dbf(path)`: a dBase or FoxPro table as rows of DuckDB, for SpelaionDB's folders of
//! files (SDB-323). It reads through [`crate::dbf`], which checks every count and length of the
//! file before reading.
//!
//! **It reads only what DuckDB would.** A file is read through Rust, not DuckDB's file system, so
//! the function applies DuckDB's own settings itself, read from the query's client context: with
//! `enable_external_access` off (as a folder of files is set up), the table must be inside one of
//! `allowed_directories`, after its path is resolved (links and `..` included). A table outside
//! is refused before it is opened. With external access on, as on any other DuckDB connection,
//! it reads what `read_csv` would.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder,
    Int32Builder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, Field as ArrowField, Schema, SchemaRef, TimeUnit};
use duckdb::core::{DataChunkHandle, LogicalTypeHandle, LogicalTypeId};
use duckdb::vtab::arrow::{record_batch_to_duckdb_data_chunk, to_duckdb_logical_type};
use duckdb::vtab::{BindInfo, InitInfo, TableFunctionInfo, VTab};

use crate::dbf::{Kind, Rows, Table, Value};

/// Rows handed to DuckDB at a time: its vector size.
const CHUNK: usize = 2048;

pub struct ReadDbf;

pub struct Bound {
    table: Table,
    schema: SchemaRef,
}

pub struct Scan {
    rows: Mutex<Option<Rows>>,
}

/// The Arrow type a field's values are given as.
fn arrow_type(kind: Kind) -> DataType {
    match kind {
        Kind::Character | Kind::Varchar | Kind::Memo { binary: false } => DataType::Utf8,
        Kind::Numeric { precision, scale } => {
            DataType::Decimal128(precision, i8::try_from(scale).unwrap_or(i8::MAX))
        }
        // An i64 of ten-thousandths: 19 digits.
        Kind::Currency => DataType::Decimal128(19, 4),
        Kind::Float | Kind::Double { .. } => DataType::Float64,
        Kind::Integer { .. } => DataType::Int32,
        Kind::Logical => DataType::Boolean,
        Kind::Date => DataType::Date32,
        Kind::DateTime => DataType::Timestamp(TimeUnit::Microsecond, None),
        Kind::Memo { binary: true } | Kind::Bytes => DataType::Binary,
    }
}

/// A DuckDB setting read in the query's context, as text.
fn setting(bind: &BindInfo, name: &str) -> Option<String> {
    bind.get_config_option(name).map(|value| value.to_string())
}

/// `path`, resolved, when DuckDB's settings let this query read it.
fn allowed(bind: &BindInfo, path: &str) -> Result<PathBuf, String> {
    let resolved = std::fs::canonicalize(path).map_err(|e| format!("{path}: {e}"))?;
    let external =
        setting(bind, "enable_external_access").is_none_or(|v| !v.eq_ignore_ascii_case("false"));
    if external {
        return Ok(resolved);
    }
    let folders: Vec<String> = bind
        .get_config_option("allowed_directories")
        .and_then(|value| value.to_list())
        .unwrap_or_default()
        .iter()
        .map(|v| v.to_string())
        .collect();
    let inside = folders.iter().any(|folder| {
        std::fs::canonicalize(folder.trim_end_matches(['/', '\\']))
            .is_ok_and(|folder| resolved.starts_with(folder))
    });
    if inside {
        Ok(resolved)
    } else {
        Err(format!(
            "{path} is outside the folders this connection may read (enable_external_access is off)"
        ))
    }
}

impl VTab for ReadDbf {
    type BindData = Bound;
    type InitData = Scan;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn std::error::Error>> {
        let path = bind.get_parameter(0).to_string();
        let resolved = allowed(bind, &path)?;
        let table = Table::open(Path::new(&resolved)).map_err(|e| format!("{path}: {e}"))?;
        let mut names = std::collections::HashSet::new();
        let mut fields = Vec::with_capacity(table.fields.len());
        for field in &table.fields {
            // Two fields of one name (a damaged file) are told apart.
            let mut name = if field.name.is_empty() {
                "field".to_string()
            } else {
                field.name.clone()
            };
            let base = name.clone();
            let mut n = 2;
            while !names.insert(name.to_lowercase()) {
                name = format!("{base}_{n}");
                n += 1;
            }
            let data_type = arrow_type(field.kind);
            bind.add_result_column(&name, to_duckdb_logical_type(&data_type)?);
            fields.push(ArrowField::new(name, data_type, true));
        }
        bind.set_cardinality(table.records, false);
        Ok(Bound {
            table,
            schema: Arc::new(Schema::new(fields)),
        })
    }

    fn init(_: &InitInfo) -> Result<Self::InitData, Box<dyn std::error::Error>> {
        Ok(Scan {
            rows: Mutex::new(None),
        })
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let bound = func.get_bind_data();
        let scan = func.get_init_data();
        let mut guard = scan
            .rows
            .lock()
            .map_err(|_| "the scan's lock is poisoned")?;
        if guard.is_none() {
            *guard = Some(bound.table.rows()?);
        }
        let rows = guard.as_mut().expect("opened above");
        let batch = next_batch(rows, &bound.schema)?;
        if batch.num_rows() == 0 {
            output.set_len(0);
            return Ok(());
        }
        record_batch_to_duckdb_data_chunk(&batch, output)?;
        Ok(())
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![LogicalTypeHandle::from(LogicalTypeId::Varchar)])
    }
}

enum Builder {
    Text(StringBuilder),
    Decimal(Decimal128Builder),
    Float(Float64Builder),
    Int(Int32Builder),
    Bool(BooleanBuilder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder),
    Bytes(BinaryBuilder),
}

fn builder(data_type: &DataType) -> Builder {
    match data_type {
        DataType::Decimal128(p, s) => Builder::Decimal(
            Decimal128Builder::new()
                .with_precision_and_scale(*p, *s)
                .expect("a valid precision and scale"),
        ),
        DataType::Float64 => Builder::Float(Float64Builder::new()),
        DataType::Int32 => Builder::Int(Int32Builder::new()),
        DataType::Boolean => Builder::Bool(BooleanBuilder::new()),
        DataType::Date32 => Builder::Date(Date32Builder::new()),
        DataType::Timestamp(..) => Builder::Timestamp(TimestampMicrosecondBuilder::new()),
        DataType::Binary => Builder::Bytes(BinaryBuilder::new()),
        _ => Builder::Text(StringBuilder::new()),
    }
}

/// Up to [`CHUNK`] records as one batch; an empty batch at the end.
fn next_batch(
    rows: &mut Rows,
    schema: &SchemaRef,
) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let code_page = rows.table().code_page;
    let mut builders: Vec<Builder> = schema
        .fields()
        .iter()
        .map(|f| builder(f.data_type()))
        .collect();
    let mut count = 0;
    while count < CHUNK {
        let Some(record) = rows.next_record()? else {
            break;
        };
        for (builder, value) in builders.iter_mut().zip(record) {
            append(builder, value, code_page);
        }
        count += 1;
    }
    let arrays: Vec<ArrayRef> = builders
        .into_iter()
        .map(|b| -> ArrayRef {
            match b {
                Builder::Text(mut b) => Arc::new(b.finish()),
                Builder::Decimal(mut b) => Arc::new(b.finish()),
                Builder::Float(mut b) => Arc::new(b.finish()),
                Builder::Int(mut b) => Arc::new(b.finish()),
                Builder::Bool(mut b) => Arc::new(b.finish()),
                Builder::Date(mut b) => Arc::new(b.finish()),
                Builder::Timestamp(mut b) => Arc::new(b.finish()),
                Builder::Bytes(mut b) => Arc::new(b.finish()),
            }
        })
        .collect();
    Ok(RecordBatch::try_new(schema.clone(), arrays)?)
}

/// Appends `value` to its column's builder. The reader gives each field one kind of value, so
/// the only mismatch is a FoxPro memo marked binary in a text field: it is its text.
fn append(builder: &mut Builder, value: Value, code_page: crate::dbf::CodePage) {
    match (builder, value) {
        (Builder::Text(b), Value::Text(t)) => b.append_value(t),
        (Builder::Text(b), Value::Bytes(bytes)) => b.append_value(code_page.decode(&bytes)),
        (Builder::Decimal(b), Value::Decimal(v)) => b.append_value(v),
        (Builder::Float(b), Value::Float(v)) => b.append_value(v),
        (Builder::Int(b), Value::Integer(v)) => b.append_value(v),
        (Builder::Bool(b), Value::Bool(v)) => b.append_value(v),
        (Builder::Date(b), Value::Date(v)) => b.append_value(v),
        (Builder::Timestamp(b), Value::Timestamp(v)) => b.append_value(v),
        (Builder::Bytes(b), Value::Bytes(v)) => b.append_value(v),
        (Builder::Bytes(b), Value::Text(t)) => b.append_value(t.as_bytes()),
        (b, _) => match b {
            Builder::Text(b) => b.append_null(),
            Builder::Decimal(b) => b.append_null(),
            Builder::Float(b) => b.append_null(),
            Builder::Int(b) => b.append_null(),
            Builder::Bool(b) => b.append_null(),
            Builder::Date(b) => b.append_null(),
            Builder::Timestamp(b) => b.append_null(),
            Builder::Bytes(b) => b.append_null(),
        },
    }
}
