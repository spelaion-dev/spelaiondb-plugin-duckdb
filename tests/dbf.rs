//! `read_dbf` (SDB-323) through the driver, as SpelaionDB's folders of files use it: tables
//! written by real dBase III, dBase IV, FoxPro and Visual FoxPro tools (`tests/fixtures/dbf`, from
//! the dbf gem's fixtures, with its own summaries and records as the expected values), and the
//! folder's boundary. Hostile files are `src/dbf.rs`'s tests. It needs nothing external.

use std::path::{Path, PathBuf};

use futures_util::TryStreamExt;
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, Value,
};
use spelaion_driver_duckdb::DuckdbDriver;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/dbf")
}

/// A path as DuckDB is given it: `/` separators, no verbatim prefix.
fn sql_path(path: &Path) -> String {
    let text = std::fs::canonicalize(path)
        .unwrap()
        .display()
        .to_string()
        .replace('\\', "/");
    text.trim_start_matches("//?/").to_string()
}

async fn memory() -> Box<dyn Connection> {
    DuckdbDriver::default()
        .connect(&ConnectParams {
            database: ":memory:".into(),
            read_only: true,
            ..Default::default()
        })
        .await
        .expect("opening :memory:")
}

/// What a query gave: each column's name and DuckDB type, and every row as text.
struct Read {
    columns: Vec<(String, String)>,
    rows: Vec<Vec<String>>,
}

async fn try_read(conn: &dyn Connection, sql: &str) -> Result<Read, DriverError> {
    let events: Vec<ExecEvent> = conn
        .execute(sql, &ExecOptions::default())
        .await?
        .try_collect()
        .await?;
    let mut read = Read {
        columns: Vec::new(),
        rows: Vec::new(),
    };
    let mut logicals = Vec::new();
    for event in events {
        match event {
            ExecEvent::Columns(schema) => {
                logicals = schema.columns.iter().map(|c| c.logical).collect();
                read.columns = schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.native_type.clone()))
                    .collect();
            }
            ExecEvent::Batch(batch) => {
                for row in 0..batch.num_rows() {
                    read.rows.push(
                        (0..batch.num_columns())
                            .map(|i| {
                                Value::from_array(batch.column(i).as_ref(), row, logicals[i])
                                    .expect("a value")
                                    .to_string()
                            })
                            .collect(),
                    );
                }
            }
            _ => {}
        }
    }
    Ok(read)
}

async fn read(conn: &dyn Connection, sql: &str) -> Read {
    try_read(conn, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn table(conn: &dyn Connection, name: &str) -> Read {
    let path = sql_path(&fixtures().join(format!("{name}.dbf")));
    read(conn, &format!("SELECT * FROM read_dbf('{path}')")).await
}

/// The dbf gem's summary of a fixture: its record count and each field's name and letter.
fn summary(name: &str) -> (usize, Vec<(String, String)>) {
    let text = std::fs::read_to_string(fixtures().join(format!("{name}_summary.txt"))).unwrap();
    let records = text
        .lines()
        .find_map(|l| l.strip_prefix("Records: "))
        .and_then(|n| n.trim().parse().ok())
        .expect("a record count");
    let fields = text
        .lines()
        .skip_while(|l| !l.starts_with("----"))
        .skip(1)
        .filter_map(|l| {
            let mut words = l.split_whitespace();
            Some((words.next()?.to_string(), words.next()?.to_string()))
        })
        .filter(|(_, letter)| letter != "0")
        .collect();
    (records, fields)
}

/// The DuckDB type a field of `letter` is read as (see `src/read_dbf.rs`), without the
/// precision of decimals.
fn duckdb_type(letter: &str) -> &'static str {
    match letter {
        "C" | "V" | "M" => "VARCHAR",
        "N" | "Y" => "DECIMAL",
        "F" | "B" | "O" => "DOUBLE",
        "I" | "+" => "INTEGER",
        "L" => "BOOLEAN",
        "D" => "DATE",
        "T" => "TIMESTAMP",
        _ => "BLOB",
    }
}

#[tokio::test]
async fn every_fixture_reads_with_the_fields_and_records_its_tool_wrote() {
    let conn = memory().await;
    for name in [
        "dbase_03", "dbase_30", "dbase_31", "dbase_32", "dbase_83", "dbase_8b", "dbase_f5",
        "cp1251",
    ] {
        let (records, fields) = summary(name);
        let got = table(conn.as_ref(), name).await;
        assert_eq!(got.columns.len(), fields.len(), "{name}");
        for ((field, letter), (column, ty)) in fields.iter().zip(&got.columns) {
            // A field named twice gets a suffix; its name otherwise is the file's.
            assert!(
                column == field || column.starts_with(&format!("{field}_")),
                "{name}: {column} for {field}"
            );
            assert!(
                ty.starts_with(duckdb_type(letter)),
                "{name}.{field} ({letter}) is {ty}"
            );
        }
        // The gem counts the records the header says, deleted ones included; none of these has
        // a deleted record.
        assert_eq!(got.rows.len(), records, "{name}");
    }
}

/// The `- value` items of the gem's YAML record. A double-quoted value may go on over the
/// following indented lines, which YAML joins with a space.
fn yaml_record(name: &str) -> Vec<String> {
    let text = std::fs::read_to_string(fixtures().join(name)).unwrap();
    let mut items: Vec<String> = Vec::new();
    for line in text.lines() {
        if let Some(item) = line.trim_start().strip_prefix("- ") {
            items.push(item.to_string());
        } else if line.starts_with("  ")
            && let Some(last) = items.last_mut()
        {
            last.push(' ');
            last.push_str(line.trim());
        }
    }
    items
        .iter()
        .map(|v| v.as_str())
        .map(|v| {
            if let Some(inner) = v.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
                inner
                    .replace("\\r", "\r")
                    .replace("\\n", "\n")
                    .replace("\\\"", "\"")
            } else if let Some(inner) = v.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
                inner.replace("''", "'")
            } else {
                v.to_string()
            }
        })
        .collect()
}

#[tokio::test]
async fn dbase_iii_records_and_their_memos_are_what_the_gem_reads() {
    let conn = memory().await;
    let got = table(conn.as_ref(), "dbase_83").await;
    for (index, file) in [(0, "dbase_83_record_0.yml"), (9, "dbase_83_record_9.yml")] {
        let expected = yaml_record(file);
        let row = &got.rows[index];
        assert_eq!(row.len(), expected.len(), "{file}");
        for ((value, want), (column, ty)) in row.iter().zip(&expected).zip(&got.columns) {
            if ty.starts_with("DECIMAL") {
                // The gem gives floats (`0.0`): the decimal is the same number, exactly.
                let got: f64 = value.parse().unwrap();
                let want: f64 = want.parse().unwrap();
                assert_eq!(got, want, "{file}: {column}");
            } else {
                assert_eq!(value, want, "{file}: {column}");
            }
        }
    }
}

#[tokio::test]
async fn dbase_iv_foxpro_and_visual_foxpro_types_are_exact() {
    let conn = memory().await;
    // dBase IV, with its .dbt: numerics, dates, a NULL logical, floats and memos.
    let iv = table(conn.as_ref(), "dbase_8b").await;
    assert_eq!(
        iv.rows[0],
        [
            "One",
            "1.00",
            "1970-01-01",
            "true",
            "1.23456789012346",
            "First memo\r\n"
        ]
    );
    assert_eq!(iv.rows[2][3], "NULL");
    assert_eq!(iv.rows[2][5], "Thierd memo");
    // Visual FoxPro with auto-increment: integers, currency to four places, _NullFlags hidden.
    let vfp = table(conn.as_ref(), "dbase_31").await;
    assert_eq!(
        vfp.columns[5],
        ("UNITPRICE".to_string(), "DECIMAL(19,4)".to_string())
    );
    assert_eq!(
        vfp.rows[0],
        [
            "1",
            "Chai",
            "1",
            "1",
            "10 boxes x 20 bags",
            "18.0000",
            "39",
            "0",
            "10",
            "false"
        ]
    );
    // Visual FoxPro's varchar, as long as it was written.
    assert_eq!(
        table(conn.as_ref(), "dbase_32").await.rows,
        [vec!["Bad Meets Evil".to_string()]]
    );
    // Visual FoxPro's timestamps and .fpt memos.
    let vfp30 = table(conn.as_ref(), "dbase_30").await;
    let at = |name: &str| vfp30.columns.iter().position(|c| c.0 == name).unwrap();
    assert_eq!(
        vfp30.rows[0][at("CLASSES")],
        "Domestic Life\r\nWeddings\r\n"
    );
    assert_eq!(vfp30.rows[0][at("UPDATED")], "2006-04-20 17:13:04.999");
    assert_eq!(vfp30.rows[0][at("WEBINCLUDE")], "false");
    // FoxPro for DOS with no code page said: code page 437, and its .fpt memos.
    let dos = table(conn.as_ref(), "dbase_f5").await;
    let at = |name: &str| dos.columns.iter().position(|c| c.0 == name).unwrap();
    assert_eq!(dos.rows[0][at("COMN")], "baix penedès");
    assert_eq!(dos.rows[0][at("OFIC")], "químic prof sec");
    assert!(dos.rows[1][at("OBSE")].starts_with("El meu pare.\r\n"));
    // Windows-1251 said by the language driver.
    assert_eq!(
        table(conn.as_ref(), "cp1251").await.rows[0][1],
        "амбулаторно-поликлиническое"
    );
    // No code page said, and the text is UTF-8.
    assert_eq!(
        table(conn.as_ref(), "dbase_03_cyrillic").await.rows[0][0],
        "Номер"
    );
}

struct Outside(PathBuf);

impl Drop for Outside {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// With external access off and the fixtures' folder allowed, as a folder of files is set up,
/// only tables inside it are read, however their path is written.
#[tokio::test]
async fn only_the_allowed_folder_is_read_once_external_access_is_off() {
    // Next to the allowed folder, so `..` from inside it reaches it.
    let outside = Outside(fixtures().with_file_name(format!("dbf-outside-{}", std::process::id())));
    std::fs::create_dir_all(&outside.0).unwrap();
    std::fs::copy(
        fixtures().join("dbase_03.dbf"),
        outside.0.join("dbase_03.dbf"),
    )
    .unwrap();
    let elsewhere = sql_path(&outside.0.join("dbase_03.dbf"));

    let conn = memory().await;
    // External access on (any DuckDB connection): read where read_csv would.
    assert_eq!(
        read(
            conn.as_ref(),
            &format!("SELECT count(*) FROM read_dbf('{elsewhere}')")
        )
        .await
        .rows[0][0],
        "14"
    );

    let folder = sql_path(&fixtures());
    read(
        conn.as_ref(),
        &format!("SET allowed_directories = ['{folder}/']"),
    )
    .await;
    read(conn.as_ref(), "SET enable_external_access = false").await;
    let inside = format!("{folder}/dbase_03.dbf");
    assert_eq!(
        read(
            conn.as_ref(),
            &format!("SELECT count(*) FROM read_dbf('{inside}')")
        )
        .await
        .rows[0][0],
        "14"
    );
    let escaping = format!(
        "{folder}/../{}",
        outside.0.file_name().unwrap().to_string_lossy()
    );
    for refused in [elsewhere.clone(), format!("{escaping}/dbase_03.dbf")] {
        let err = try_read(
            conn.as_ref(),
            &format!("SELECT count(*) FROM read_dbf('{refused}')"),
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("{refused} was read"));
        assert!(err.to_string().contains("outside the folders"), "{err}");
    }
}

/// A file that is not a table is an error of the query, never a crash of the plugin.
#[tokio::test]
async fn a_file_that_is_not_a_table_is_an_error() {
    let conn = memory().await;
    let summary = sql_path(&fixtures().join("dbase_03_summary.txt"));
    let err = try_read(
        conn.as_ref(),
        &format!("SELECT * FROM read_dbf('{summary}')"),
    )
    .await
    .err()
    .expect("refused");
    assert!(
        err.to_string().contains("not a dBase or FoxPro table"),
        "{err}"
    );
    // The connection goes on.
    assert_eq!(read(conn.as_ref(), "SELECT 1").await.rows[0][0], "1");
}
