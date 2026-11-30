//! A reader of dBase and FoxPro tables (`.dbf`) and their memo files (`.dbt`, `.fpt`), for
//! SpelaionDB's folders of files (SDB-323). Read only: nothing here writes a table.
//!
//! **A file someone sent is untrusted input.** Every count and length in it is checked against
//! the file's size and fixed limits before anything is allocated or read:
//!
//! - the header must fit in the file, and the field descriptors in the header ([`MAX_FIELDS`]);
//! - a record's length must hold its fields (and `_NullFlags`), and the records read are those
//!   that fit in the file, whatever the header counts;
//! - a memo is read from a block inside its file, at most [`MAX_MEMO`] bytes, its length bounded
//!   by what is left of the file; offsets are computed in 64 bits.
//!
//! **Values are exact**: `N` is a decimal built from its digits (never a float), `Y` (currency) a
//! decimal with 4 places, `D` a date, `T` a timestamp, `L` a boolean, `I` an integer, `B` and `F`
//! floats, `C`, `V` and `M` text in the table's code page, and binary memos bytes. A blank value
//! is NULL. A value that is not what its field says is an error naming the field and the record,
//! never a value guessed.

use std::borrow::Cow;
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

/// Field descriptors read at most: dBase IV allows 255 fields, Visual FoxPro 255.
pub const MAX_FIELDS: usize = 1024;

/// The largest memo read, in bytes.
pub const MAX_MEMO: u64 = 64 * 1024 * 1024;

/// What a table could not be read for.
#[derive(Debug, thiserror::Error)]
pub enum DbfError {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("not a dBase or FoxPro table: {0}")]
    Format(String),
    #[error("record {record}, field {field}: {message}")]
    Value {
        record: u64,
        field: String,
        message: String,
    },
}

type Result<T> = std::result::Result<T, DbfError>;

fn format_error<T>(message: impl Into<String>) -> Result<T> {
    Err(DbfError::Format(message.into()))
}

/// How a field's values are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `C`: text, padded with spaces.
    Character,
    /// `V` (Visual FoxPro): text up to its length.
    Varchar,
    /// `N`: an exact decimal with `scale` places, written as text.
    Numeric { precision: u8, scale: u8 },
    /// `F`: a number written as text, read as a float.
    Float,
    /// `D`: `YYYYMMDD`.
    Date,
    /// `L`: `T`/`Y` or `F`/`N`; `?` or blank is NULL.
    Logical,
    /// `M` (and dBase's `B`, `G`, `P`): a memo; `binary` memos are bytes.
    Memo { binary: bool },
    /// `I` (and `+`, dBase 7's auto-increment): a 32-bit integer.
    Integer { dbase7: bool },
    /// `B` (Visual FoxPro) and `O` (dBase 7): a 64-bit float.
    Double { dbase7: bool },
    /// `Y`: a 64-bit integer of ten-thousandths.
    Currency,
    /// `T`: a Julian day and the milliseconds since midnight.
    DateTime,
    /// `Q` (Visual FoxPro varbinary), and any type this reader does not know: its bytes.
    Bytes,
}

/// One column of a table.
#[derive(Debug, Clone)]
pub struct Field {
    pub name: String,
    /// The type letter as written in the file.
    pub letter: char,
    pub kind: Kind,
    pub length: usize,
    pub decimals: u8,
    /// Where its bytes start in a record (the deletion flag is byte 0).
    offset: usize,
    /// Its bit in `_NullFlags` when it is nullable.
    null_bit: Option<usize>,
    /// Its bit in `_NullFlags` saying a `V` or `Q` value is shorter than the field.
    varlen_bit: Option<usize>,
}

/// The code page a table's text is in, from its language driver byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodePage {
    Oem(u16),
    Windows(u16),
    /// A multi-byte code page read through `encoding_rs`.
    Wide(&'static encoding_rs::Encoding),
    /// No code page said (the byte is 0 or unknown): text that is valid UTF-8 is UTF-8, as
    /// newer tools write it; anything else is in the fallback code page.
    Guess(u16),
}

impl CodePage {
    /// The code page of a language driver byte (dBase and FoxPro's table) in a table of
    /// `version`. With none said, text is UTF-8 when it is valid UTF-8, else DOS's code page 437
    /// for FoxPro's DOS tables and Windows' Western European code page for the others, which
    /// most files without one were written in.
    pub fn of(driver: u8, version: u8) -> CodePage {
        use CodePage::{Guess, Oem, Wide, Windows};
        match driver {
            0x01 | 0x09 | 0x0B | 0x0D | 0x0F | 0x11 | 0x15 | 0x18 | 0x19 | 0x1B => Oem(437),
            0x02 | 0x0A | 0x0E | 0x10 | 0x12 | 0x14 | 0x16 | 0x1A | 0x1D | 0x25 | 0x37 => Oem(850),
            0x08 | 0x17 | 0x66 => Oem(865),
            0x1C | 0x6C => Oem(863),
            0x1F | 0x22 | 0x23 | 0x40 | 0x64 | 0x87 => Oem(852),
            0x24 => Oem(860),
            0x26 | 0x65 => Oem(866),
            0x67 => Oem(861),
            0x6A | 0x86 => Oem(737),
            0x6B | 0x88 => Oem(857),
            0x50 | 0x7C => Oem(874),
            0x13 | 0x7B => Wide(encoding_rs::SHIFT_JIS),
            0x4D | 0x7A => Wide(encoding_rs::GBK),
            0x4E | 0x79 => Wide(encoding_rs::EUC_KR),
            0x4F | 0x78 => Wide(encoding_rs::BIG5),
            0x7D => Windows(1255),
            0x7E => Windows(1256),
            0xC8 => Windows(1250),
            0xC9 => Windows(1251),
            0xCA => Windows(1254),
            0xCB => Windows(1253),
            0xCC => Windows(1257),
            0x03 | 0x57 | 0x58 | 0x59 => Windows(1252),
            _ if matches!(version, 0xF5 | 0xFB) => Guess(437),
            _ => Guess(1252),
        }
    }

    /// `bytes` as text. A byte the code page does not define becomes U+FFFD.
    pub fn decode<'a>(self, bytes: &'a [u8]) -> Cow<'a, str> {
        use yore::CodePage as _;
        use yore::code_pages as cp;
        match self {
            CodePage::Guess(fallback) => match std::str::from_utf8(bytes) {
                Ok(text) => Cow::Borrowed(text),
                Err(_) => CodePage::Oem(fallback).decode(bytes),
            },
            CodePage::Wide(encoding) => encoding.decode_without_bom_handling(bytes).0,
            CodePage::Oem(437) => cp::CP437.decode_lossy(bytes),
            CodePage::Oem(737) => cp::CP737.decode_lossy(bytes),
            CodePage::Oem(850) => cp::CP850.decode_lossy(bytes),
            CodePage::Oem(852) => cp::CP852.decode_lossy(bytes),
            CodePage::Oem(857) => cp::CP857.decode_lossy(bytes),
            CodePage::Oem(860) => cp::CP860.decode_lossy(bytes),
            CodePage::Oem(861) => cp::CP861.decode_lossy(bytes),
            CodePage::Oem(863) => cp::CP863.decode_lossy(bytes),
            CodePage::Oem(865) => cp::CP865.decode_lossy(bytes),
            CodePage::Oem(866) => cp::CP866.decode_lossy(bytes),
            CodePage::Oem(874) => cp::CP874.decode_lossy(bytes),
            CodePage::Windows(1250) => cp::CP1250.decode_lossy(bytes),
            CodePage::Windows(1251) => cp::CP1251.decode_lossy(bytes),
            CodePage::Windows(1253) => cp::CP1253.decode_lossy(bytes),
            CodePage::Windows(1254) => cp::CP1254.decode_lossy(bytes),
            CodePage::Windows(1255) => cp::CP1255.decode_lossy(bytes),
            CodePage::Windows(1256) => cp::CP1256.decode_lossy(bytes),
            CodePage::Windows(1257) => cp::CP1257.decode_lossy(bytes),
            CodePage::Oem(_) | CodePage::Windows(_) => cp::CP1252.decode_lossy(bytes),
        }
    }
}

/// The table versions that are Visual FoxPro's: a memo pointer is a 4-byte integer, `B` is a
/// double and `_NullFlags` may follow the fields.
fn is_visual_foxpro(version: u8) -> bool {
    matches!(version, 0x30..=0x32)
}

/// A table's header, read and checked: what it holds and where.
#[derive(Debug, Clone)]
pub struct Table {
    path: PathBuf,
    pub version: u8,
    pub code_page: CodePage,
    pub fields: Vec<Field>,
    /// Records the file holds whole (at most the header's count).
    pub records: u64,
    header_length: u64,
    record_length: usize,
    /// `_NullFlags`: its offset and length in a record.
    null_flags: Option<(usize, usize)>,
    /// The memo file next to the table, when a field needs one and it is there.
    memo: Option<MemoFile>,
}

#[derive(Debug, Clone)]
struct MemoFile {
    path: PathBuf,
    format: MemoFormat,
    block_size: u64,
    length: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MemoFormat {
    /// dBase III `.dbt`: 512-byte blocks, ended by `0x1A`.
    Dbase3,
    /// dBase IV `.dbt`: a block starts `FF FF 08 00` and its length.
    Dbase4,
    /// FoxPro `.fpt`: a block starts with its type and length, big-endian.
    Foxpro,
}

fn le_u16(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([b[at], b[at + 1]])
}

fn le_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

fn be_u32(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

/// The file next to `path` with `extension`, in any case (`.DBT`, `.dbt`).
fn sibling(path: &Path, extension: &str) -> Option<PathBuf> {
    let stem = path.file_stem()?.to_string_lossy().to_lowercase();
    let folder = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::read_dir(folder).ok()?.flatten().find_map(|entry| {
        let candidate = entry.path();
        let name = candidate.file_name()?.to_string_lossy().to_lowercase();
        (name == format!("{stem}.{extension}") && candidate.is_file()).then_some(candidate)
    })
}

impl Table {
    /// Reads and checks the header of the table at `path`.
    pub fn open(path: &Path) -> Result<Table> {
        let mut file = File::open(path)?;
        let file_length = file.metadata()?.len();
        let mut head = [0u8; 32];
        if file_length < 33 {
            return format_error("the file is shorter than a header");
        }
        file.read_exact(&mut head)?;
        let version = head[0];
        let header_count = u64::from(le_u32(&head, 4));
        let header_length = u64::from(le_u16(&head, 8));
        let record_length = usize::from(le_u16(&head, 10));
        let code_page = CodePage::of(head[29], head[0]);
        if !matches!(
            version,
            0x02 | 0x03
                | 0x04
                | 0x05
                | 0x30
                | 0x31
                | 0x32
                | 0x43
                | 0x63
                | 0x7B
                | 0x83
                | 0x8B
                | 0x8C
                | 0x8E
                | 0xCB
                | 0xF5
                | 0xFB
        ) {
            return format_error(format!("unknown version byte {version:#04x}"));
        }
        if version == 0x02 {
            return format_error("dBase II tables are not supported");
        }
        if header_length < 33 || header_length > file_length {
            return format_error(format!(
                "the header says it is {header_length} bytes, in a file of {file_length}"
            ));
        }
        if record_length < 1 {
            return format_error("the header says records have no length");
        }

        // Field descriptors: 32 bytes each, after the first 32, until 0x0D. dBase 7 (version
        // 0x8C) writes 48-byte descriptors after a 68-byte header.
        let dbase7 = version == 0x8C;
        let (first, size) = if dbase7 { (68usize, 48usize) } else { (32, 32) };
        let descriptors_end = usize::try_from(header_length).unwrap_or(usize::MAX);
        let mut header = vec![0u8; descriptors_end];
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut header)?;
        let visual = is_visual_foxpro(version);
        let mut fields = Vec::new();
        let mut offset = 1usize;
        let mut at = first;
        let mut null_flags = None;
        let mut nullable = Vec::new();
        loop {
            if at >= header.len() {
                return format_error("the field descriptors run past the header");
            }
            if header[at] == 0x0D {
                break;
            }
            if at + size > header.len() {
                return format_error("a field descriptor runs past the header");
            }
            if fields.len() >= MAX_FIELDS {
                return format_error(format!("more than {MAX_FIELDS} fields"));
            }
            let d = &header[at..at + size];
            let name_len = if dbase7 { 32 } else { 11 };
            let raw_name = &d[..name_len];
            let name_end = raw_name.iter().position(|&b| b == 0).unwrap_or(name_len);
            let name = code_page.decode(&raw_name[..name_end]).trim().to_string();
            let (letter, mut length, decimals, flags) = if dbase7 {
                (d[32], usize::from(d[33]), d[34], 0u8)
            } else {
                (d[11], usize::from(d[16]), d[17], d[18])
            };
            // FoxPro and Clipper write a character field longer than 255 with the decimal
            // count as its high byte.
            if letter == b'C' && !dbase7 && decimals > 0 && !matches!(version, 0x03 | 0x83) {
                length += usize::from(decimals) * 256;
            }
            if letter == b'0' {
                // `_NullFlags`: a system column, not shown.
                null_flags = Some((offset, length));
                offset += length;
                at += size;
                continue;
            }
            if length == 0 {
                return format_error(format!("field {name} has no length"));
            }
            let kind = kind_of(letter, length, decimals, version, flags, &name)?;
            let field = Field {
                name,
                letter: char::from(letter),
                kind,
                length,
                decimals,
                offset,
                null_bit: None,
                varlen_bit: None,
            };
            nullable.push(visual && flags & 0x02 != 0);
            offset = offset.saturating_add(length);
            fields.push(field);
            at += size;
        }
        if fields.is_empty() {
            return format_error("the table has no fields");
        }
        if offset > record_length {
            return format_error(format!(
                "the fields take {offset} bytes, in records of {record_length}"
            ));
        }
        // `_NullFlags` bits, in field order: a `V` or `Q` field's length bit, then its null bit.
        if let Some((_, flags_length)) = null_flags {
            let mut bit = 0usize;
            for (field, nullable) in fields.iter_mut().zip(&nullable) {
                if matches!(field.letter, 'V' | 'Q') {
                    field.varlen_bit = Some(bit);
                    bit += 1;
                }
                if *nullable {
                    field.null_bit = Some(bit);
                    bit += 1;
                }
            }
            if bit > flags_length * 8 {
                return format_error("_NullFlags is too short for the nullable fields");
            }
        }

        let room = file_length - header_length;
        let records = header_count.min(room / record_length as u64);

        let needs_memo = fields.iter().any(|f| matches!(f.kind, Kind::Memo { .. }));
        let memo = if needs_memo {
            MemoFile::find(path, version)?
        } else {
            None
        };
        Ok(Table {
            path: path.to_path_buf(),
            version,
            code_page,
            fields,
            records,
            header_length,
            record_length,
            null_flags,
            memo,
        })
    }

    /// The table's records from the first, deleted ones left out.
    pub fn rows(&self) -> Result<Rows> {
        let mut file = BufReader::new(File::open(&self.path)?);
        file.seek(SeekFrom::Start(self.header_length))?;
        let memo = match &self.memo {
            Some(memo) => Some(File::open(&memo.path)?),
            None => None,
        };
        Ok(Rows {
            table: self.clone(),
            file,
            memo,
            next: 0,
            buffer: vec![0u8; self.record_length],
        })
    }
}

fn kind_of(
    letter: u8,
    length: usize,
    decimals: u8,
    version: u8,
    flags: u8,
    name: &str,
) -> Result<Kind> {
    let visual = is_visual_foxpro(version);
    let fixed = |want: usize, kind: Kind| {
        if length == want {
            Ok(kind)
        } else {
            format_error(format!(
                "field {name} of type {} is {length} bytes, not {want}",
                char::from(letter)
            ))
        }
    };
    match letter {
        b'C' => Ok(Kind::Character),
        b'V' => Ok(Kind::Varchar),
        b'N' => {
            let scale = decimals;
            if usize::from(scale) >= length.max(1) && scale > 0 {
                return format_error(format!(
                    "field {name} has {scale} decimals in {length} characters"
                ));
            }
            // At most 38 digits (DuckDB's widest decimal); a wider field is still exact as
            // its digits, which do not fit: refused.
            let precision = u8::try_from(length.min(38)).unwrap_or(38).max(scale + 1);
            if length > 38 {
                return format_error(format!(
                    "field {name} is numeric with {length} characters, more than 38 digits"
                ));
            }
            Ok(Kind::Numeric { precision, scale })
        }
        b'F' => Ok(Kind::Float),
        b'D' => fixed(8, Kind::Date),
        b'L' => fixed(1, Kind::Logical),
        b'M' if visual && length == 4 => Ok(Kind::Memo {
            binary: flags & 0x04 != 0,
        }),
        b'M' => Ok(Kind::Memo { binary: false }),
        b'G' | b'P' if visual => fixed(4, Kind::Memo { binary: true }),
        b'G' | b'P' => Ok(Kind::Memo { binary: true }),
        b'B' if visual => fixed(8, Kind::Double { dbase7: false }),
        b'B' => Ok(Kind::Memo { binary: true }),
        b'I' => fixed(4, Kind::Integer { dbase7: false }),
        b'+' => fixed(4, Kind::Integer { dbase7: true }),
        b'O' => fixed(8, Kind::Double { dbase7: true }),
        b'Y' => fixed(8, Kind::Currency),
        b'T' => fixed(8, Kind::DateTime),
        _ => Ok(Kind::Bytes),
    }
}

impl MemoFile {
    /// The memo file of the table at `path`, read and checked. A table whose memo file is
    /// missing still opens: its memos are NULL.
    fn find(path: &Path, version: u8) -> Result<Option<MemoFile>> {
        let foxpro = matches!(version, 0x30..=0x32 | 0xF5 | 0xFB);
        let (extension, format) = if foxpro {
            ("fpt", MemoFormat::Foxpro)
        } else if version == 0x83 {
            ("dbt", MemoFormat::Dbase3)
        } else {
            ("dbt", MemoFormat::Dbase4)
        };
        let Some(memo_path) = sibling(path, extension) else {
            return Ok(None);
        };
        let mut file = File::open(&memo_path)?;
        let length = file.metadata()?.len();
        let mut head = [0u8; 24];
        if length < head.len() as u64 {
            return format_error("the memo file is shorter than its header");
        }
        file.read_exact(&mut head)?;
        let block_size = match format {
            MemoFormat::Dbase3 => 512,
            MemoFormat::Dbase4 => match le_u16(&head, 20) {
                0 => 512,
                size => u64::from(size),
            },
            MemoFormat::Foxpro => u64::from(u16::from_be_bytes([head[6], head[7]])),
        };
        if block_size == 0 {
            return format_error("the memo file's blocks have no size");
        }
        Ok(Some(MemoFile {
            path: memo_path,
            format,
            block_size,
            length,
        }))
    }

    /// The memo at `block`: its bytes, and whether a FoxPro memo says it is binary. `None` for a
    /// block outside the file, as the tools that read these files treat it.
    fn read(&self, file: &mut File, block: u64) -> Result<Option<(Vec<u8>, bool)>> {
        let Some(start) = block.checked_mul(self.block_size) else {
            return Ok(None);
        };
        if block == 0 || start >= self.length {
            return Ok(None);
        }
        let left = self.length - start;
        file.seek(SeekFrom::Start(start))?;
        match self.format {
            MemoFormat::Dbase3 => {
                // Blocks until 0x1A, at most what the file and MAX_MEMO allow.
                let limit = left.min(MAX_MEMO + 1);
                let mut data = Vec::new();
                file.take(limit).read_to_end(&mut data)?;
                let end = data.iter().position(|&b| b == 0x1A).unwrap_or(data.len());
                if end as u64 > MAX_MEMO {
                    return format_error(format!("a memo is larger than {MAX_MEMO} bytes"));
                }
                data.truncate(end);
                data.retain(|&b| b != 0);
                Ok(Some((data, false)))
            }
            MemoFormat::Dbase4 => {
                if left < 8 {
                    return Ok(None);
                }
                let mut head = [0u8; 8];
                file.read_exact(&mut head)?;
                // The length counts the 8 bytes of the block's header.
                let length = u64::from(le_u32(&head, 4)).saturating_sub(8);
                let length = length.min(left - 8);
                if length > MAX_MEMO {
                    return format_error(format!("a memo is larger than {MAX_MEMO} bytes"));
                }
                let mut data = vec![0u8; usize::try_from(length).unwrap_or(0)];
                file.read_exact(&mut data)?;
                let end = data
                    .iter()
                    .position(|&b| b == 0x1F || b == 0x1A)
                    .unwrap_or(data.len());
                data.truncate(end);
                Ok(Some((data, false)))
            }
            MemoFormat::Foxpro => {
                if left < 8 {
                    return Ok(None);
                }
                let mut head = [0u8; 8];
                file.read_exact(&mut head)?;
                let kind = be_u32(&head, 0);
                let length = u64::from(be_u32(&head, 4));
                if length > left - 8 {
                    return format_error("a memo runs past the end of its file");
                }
                if length > MAX_MEMO {
                    return format_error(format!("a memo is larger than {MAX_MEMO} bytes"));
                }
                let mut data = vec![0u8; usize::try_from(length).unwrap_or(0)];
                file.read_exact(&mut data)?;
                Ok(Some((data, kind != 1)))
            }
        }
    }
}

/// A value of a record.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Text(String),
    /// An exact decimal: the integer of `scale` places.
    Decimal(i128),
    Float(f64),
    Integer(i32),
    Bool(bool),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01.
    Timestamp(i64),
    Bytes(Vec<u8>),
}

/// The records of a table, read one at a time.
pub struct Rows {
    table: Table,
    file: BufReader<File>,
    memo: Option<File>,
    /// The next record's number (from 0).
    next: u64,
    buffer: Vec<u8>,
}

impl Rows {
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// The next record that is not deleted, or `None` at the end.
    pub fn next_record(&mut self) -> Result<Option<Vec<Value>>> {
        while self.next < self.table.records {
            let number = self.next;
            self.next += 1;
            self.file.read_exact(&mut self.buffer)?;
            match self.buffer[0] {
                b'*' => continue,
                // The end-of-file mark where a record was counted.
                0x1A => {
                    self.next = self.table.records;
                    return Ok(None);
                }
                _ => {}
            }
            let mut values = Vec::with_capacity(self.table.fields.len());
            for index in 0..self.table.fields.len() {
                let value = self.value(index).map_err(|message| DbfError::Value {
                    record: number + 1,
                    field: self.table.fields[index].name.clone(),
                    message,
                })?;
                values.push(value);
            }
            return Ok(Some(values));
        }
        Ok(None)
    }

    fn flag(&self, bit: usize) -> bool {
        let Some((offset, length)) = self.table.null_flags else {
            return false;
        };
        let byte = bit / 8;
        byte < length && self.buffer[offset + byte] & (1 << (bit % 8)) != 0
    }

    fn value(&mut self, index: usize) -> std::result::Result<Value, String> {
        let field = &self.table.fields[index];
        if field.null_bit.is_some_and(|bit| self.flag(bit)) {
            return Ok(Value::Null);
        }
        let mut raw = &self.buffer[field.offset..field.offset + field.length];
        if field.varlen_bit.is_some_and(|bit| self.flag(bit)) {
            // The value's length is its last byte.
            let length = usize::from(raw[raw.len() - 1]).min(raw.len() - 1);
            raw = &raw[..length];
        }
        let code_page = self.table.code_page;
        let text = |raw: &[u8]| -> String {
            let end = raw
                .iter()
                .rposition(|&b| b != b' ' && b != 0)
                .map_or(0, |p| p + 1);
            code_page.decode(&raw[..end]).into_owned()
        };
        Ok(match field.kind {
            Kind::Character | Kind::Varchar => Value::Text(text(raw)),
            Kind::Numeric { scale, .. } => match decimal(raw, scale)? {
                Some(value) => Value::Decimal(value),
                None => Value::Null,
            },
            Kind::Float => {
                let t = ascii(raw)?;
                let t = t.trim();
                if t.is_empty() || t.bytes().all(|b| b == b'*') {
                    Value::Null
                } else {
                    Value::Float(t.parse().map_err(|_| format!("{t:?} is not a number"))?)
                }
            }
            Kind::Date => date(raw)?,
            Kind::Logical => match raw[0] {
                b'T' | b't' | b'Y' | b'y' => Value::Bool(true),
                b'F' | b'f' | b'N' | b'n' => Value::Bool(false),
                b'?' | b' ' | 0 => Value::Null,
                other => return Err(format!("{:?} is not a logical value", char::from(other))),
            },
            Kind::Integer { dbase7 } => {
                let bytes = [raw[0], raw[1], raw[2], raw[3]];
                Value::Integer(if dbase7 {
                    (u32::from_be_bytes(bytes) ^ 0x8000_0000) as i32
                } else {
                    i32::from_le_bytes(bytes)
                })
            }
            Kind::Double { dbase7 } => {
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&raw[..8]);
                Value::Float(if dbase7 {
                    // dBase 7 stores the bits big-endian, flipped so they sort as bytes.
                    let bits = u64::from_be_bytes(bytes);
                    let bits = if bits & (1 << 63) != 0 {
                        bits ^ (1 << 63)
                    } else {
                        !bits
                    };
                    f64::from_bits(bits)
                } else {
                    f64::from_le_bytes(bytes)
                })
            }
            Kind::Currency => {
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&raw[..8]);
                Value::Decimal(i128::from(i64::from_le_bytes(bytes)))
            }
            Kind::DateTime => {
                let day = i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
                let millis = i32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
                if day == 0 {
                    Value::Null
                } else if !(0..86_400_000).contains(&millis) {
                    return Err(format!("{millis} is not a time of day in milliseconds"));
                } else {
                    // Julian day 2440588 is 1970-01-01.
                    let days = i64::from(day) - 2_440_588;
                    Value::Timestamp(days * 86_400_000_000 + i64::from(millis) * 1000)
                }
            }
            Kind::Memo { binary } => {
                let block = if is_visual_foxpro(self.table.version) && field.length == 4 {
                    u64::from(le_u32(raw, 0))
                } else {
                    let t = ascii(raw)?;
                    let t = t.trim();
                    if t.is_empty() {
                        0
                    } else {
                        t.parse()
                            .map_err(|_| format!("{t:?} is not a memo block"))?
                    }
                };
                let (Some(memo), Some(file)) = (&self.table.memo, self.memo.as_mut()) else {
                    return Ok(Value::Null);
                };
                match memo.read(file, block).map_err(|e| e.to_string())? {
                    None => Value::Null,
                    Some((data, says_binary)) if binary || says_binary => Value::Bytes(data),
                    Some((data, _)) => Value::Text(code_page.decode(&data).into_owned()),
                }
            }
            Kind::Bytes => Value::Bytes(raw.to_vec()),
        })
    }
}

fn ascii(raw: &[u8]) -> std::result::Result<&str, String> {
    std::str::from_utf8(raw)
        .map_err(|_| "a number field holds bytes that are not digits".to_string())
}

/// The integer of `scale` places that a numeric field's text is; `None` when blank.
fn decimal(raw: &[u8], scale: u8) -> std::result::Result<Option<i128>, String> {
    let t = ascii(raw)?.trim_matches(|c: char| c == ' ' || c == '\0');
    // Blank, or the stars a tool writes when a value did not fit.
    if t.is_empty() || t.bytes().all(|b| b == b'*') {
        return Ok(None);
    }
    let (negative, digits) = match t.as_bytes()[0] {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let digits_only = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if (whole.is_empty() && fraction.is_empty()) || !digits_only(whole) || !digits_only(fraction) {
        return Err(format!("{t:?} is not a number"));
    }
    let scale = usize::from(scale);
    let kept = fraction.trim_end_matches('0');
    if kept.len() > scale {
        return Err(format!("{t:?} has more than {scale} decimals"));
    }
    let mut value: i128 = 0;
    for b in whole.bytes().chain(fraction.bytes().take(scale)) {
        value = value
            .checked_mul(10)
            .and_then(|v| v.checked_add(i128::from(b - b'0')))
            .ok_or_else(|| format!("{t:?} does not fit 38 digits"))?;
    }
    for _ in fraction.len().min(scale)..scale {
        value = value
            .checked_mul(10)
            .ok_or_else(|| format!("{t:?} does not fit 38 digits"))?;
    }
    Ok(Some(if negative { -value } else { value }))
}

/// A `YYYYMMDD` date; blank or zeros is NULL.
fn date(raw: &[u8]) -> std::result::Result<Value, String> {
    let t = ascii(raw).map_err(|_| "a date holds bytes that are not digits".to_string())?;
    let t = t.trim_matches(|c: char| c == ' ' || c == '\0');
    if t.is_empty() || t.bytes().all(|b| b == b'0') {
        return Ok(Value::Null);
    }
    let parse = |s: &str| s.parse::<i64>().map_err(|_| format!("{t:?} is not a date"));
    if t.len() != 8 {
        return Err(format!("{t:?} is not a date"));
    }
    let (year, month, day) = (parse(&t[..4])?, parse(&t[4..6])?, parse(&t[6..])?);
    if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) {
        return Err(format!("{t:?} is not a date"));
    }
    Ok(Value::Date(
        i32::try_from(days_from_civil(year, month, day))
            .map_err(|_| format!("{t:?} is out of range"))?,
    ))
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_are_exact() {
        assert_eq!(decimal(b"  123.45", 2), Ok(Some(12345)));
        assert_eq!(decimal(b" -0.5", 2), Ok(Some(-50)));
        assert_eq!(decimal(b"7", 3), Ok(Some(7000)));
        assert_eq!(decimal(b"1.230", 2), Ok(Some(123)));
        assert_eq!(decimal(b"     ", 2), Ok(None));
        assert_eq!(decimal(b"*****", 2), Ok(None));
        assert_eq!(
            decimal(b"12345678901234567890", 0),
            Ok(Some(12_345_678_901_234_567_890))
        );
        assert!(decimal(b"1.234", 2).is_err());
        assert!(decimal(b"1e5", 0).is_err());
        assert!(decimal(b"--1", 0).is_err());
        assert!(decimal(b".", 0).is_err());
    }

    #[test]
    fn dates_are_checked() {
        assert_eq!(date(b"19700101"), Ok(Value::Date(0)));
        assert_eq!(date(b"20000229"), Ok(Value::Date(11_016)));
        assert_eq!(date(b"        "), Ok(Value::Null));
        assert_eq!(date(b"00000000"), Ok(Value::Null));
        assert!(date(b"20010229").is_err());
        assert!(date(b"2001-1-1").is_err());
    }

    /// A table written byte by byte: `version`, its fields (name, letter, length, decimals) and
    /// its records (each without its deletion flag), with the header counting `count` records.
    fn table_bytes(
        version: u8,
        fields: &[(&str, u8, u8, u8)],
        records: &[&[u8]],
        count: u32,
    ) -> Vec<u8> {
        let record_length: usize = 1 + fields.iter().map(|f| usize::from(f.2)).sum::<usize>();
        let header_length = 32 + 32 * fields.len() + 1;
        let mut b = vec![0u8; 32];
        b[0] = version;
        b[4..8].copy_from_slice(&count.to_le_bytes());
        b[8..10].copy_from_slice(&(header_length as u16).to_le_bytes());
        b[10..12].copy_from_slice(&(record_length as u16).to_le_bytes());
        for (name, letter, length, decimals) in fields {
            let mut d = [0u8; 32];
            d[..name.len()].copy_from_slice(name.as_bytes());
            d[11] = *letter;
            d[16] = *length;
            d[17] = *decimals;
            b.extend_from_slice(&d);
        }
        b.push(0x0D);
        for record in records {
            b.push(b' ');
            b.extend_from_slice(record);
        }
        b
    }

    struct Dir(PathBuf);

    impl Dir {
        fn new(name: &str) -> Dir {
            let dir =
                std::env::temp_dir().join(format!("spelaion-dbf-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Dir(dir)
        }

        fn write(&self, name: &str, bytes: &[u8]) -> PathBuf {
            let path = self.0.join(name);
            std::fs::write(&path, bytes).unwrap();
            path
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn all(path: &Path) -> Result<Vec<Vec<Value>>> {
        let table = Table::open(path)?;
        let mut rows = table.rows()?;
        let mut out = Vec::new();
        while let Some(row) = rows.next_record()? {
            out.push(row);
        }
        Ok(out)
    }

    fn refused(result: Result<impl std::fmt::Debug>, says: &str) {
        match result {
            Err(e) => assert!(e.to_string().contains(says), "{e}"),
            Ok(v) => panic!("read: {v:?}"),
        }
    }

    #[test]
    fn a_header_longer_than_its_file_is_refused() {
        let dir = Dir::new("header");
        let mut bytes = table_bytes(0x03, &[("A", b'C', 3, 0)], &[b"abc"], 1);
        bytes[8..10].copy_from_slice(&60_000u16.to_le_bytes());
        refused(Table::open(&dir.write("t.dbf", &bytes)), "header says");
        refused(
            Table::open(&dir.write("short.dbf", &[0x03; 20])),
            "shorter than a header",
        );
        refused(
            Table::open(&dir.write("version.dbf", &[0x42; 64])),
            "unknown version",
        );
    }

    #[test]
    fn field_descriptors_are_bounded_by_the_header_and_a_count() {
        let dir = Dir::new("fields");
        // No 0x0D: the descriptors would run on into the records.
        let mut bytes = table_bytes(0x03, &[("A", b'C', 3, 0)], &[b"abc"], 1);
        bytes[64] = b'X';
        refused(
            Table::open(&dir.write("noend.dbf", &bytes)),
            "past the header",
        );
        // More fields than any tool writes, in a header that holds them all.
        let many: Vec<(String, u8, u8, u8)> = (0..MAX_FIELDS + 1)
            .map(|i| (format!("F{i}"), b'C', 1, 0))
            .collect();
        let many: Vec<(&str, u8, u8, u8)> =
            many.iter().map(|f| (f.0.as_str(), f.1, f.2, f.3)).collect();
        let mut bytes = table_bytes(0x03, &many, &[], 0);
        // A record length of the fields alone would not fit 16 bits: the field count is hit first.
        bytes[10..12].copy_from_slice(&u16::MAX.to_le_bytes());
        refused(Table::open(&dir.write("many.dbf", &bytes)), "more than");
        let zero = table_bytes(0x03, &[("A", b'C', 0, 0)], &[], 0);
        refused(Table::open(&dir.write("zero.dbf", &zero)), "no length");
    }

    #[test]
    fn a_record_must_hold_its_fields() {
        let dir = Dir::new("record");
        let mut bytes = table_bytes(0x03, &[("A", b'C', 10, 0)], &[b"abcdefghij"], 1);
        bytes[10..12].copy_from_slice(&5u16.to_le_bytes());
        refused(Table::open(&dir.write("t.dbf", &bytes)), "fields take");
    }

    #[test]
    fn only_the_records_the_file_holds_are_read() {
        let dir = Dir::new("count");
        // The header counts a billion records; the file holds two and half of a third.
        let mut bytes = table_bytes(0x03, &[("A", b'C', 3, 0)], &[b"abc", b"def"], 1_000_000_000);
        bytes.extend_from_slice(b" gh");
        let rows = all(&dir.write("t.dbf", &bytes)).unwrap();
        assert_eq!(
            rows,
            [
                vec![Value::Text("abc".into())],
                vec![Value::Text("def".into())]
            ]
        );
    }

    #[test]
    fn a_value_that_is_not_its_type_names_its_record_and_field() {
        let dir = Dir::new("value");
        let bytes = table_bytes(
            0x03,
            &[("AMOUNT", b'N', 5, 2), ("DAY", b'D', 8, 0)],
            &[b" 1.00", b"12a  "],
            2,
        );
        // The second record is cut short: it is not read.
        let path = dir.write("t.dbf", &bytes[..bytes.len() - 8]);
        assert_eq!(
            all(&path).unwrap().len(),
            0,
            "a record that is not whole is not read"
        );
        let good = table_bytes(
            0x03,
            &[("AMOUNT", b'N', 5, 2), ("DAY", b'D', 8, 0)],
            &[b" 1.0020240229", b"12a  20240230"],
            2,
        );
        refused(all(&dir.write("bad.dbf", &good)), "record 2, field AMOUNT");
    }

    /// A dBase IV table with one memo field whose memo file is `memo`.
    fn with_memo(dir: &Dir, memo: &[u8], block: &[u8; 10]) -> PathBuf {
        dir.write("m.dbt", memo);
        let bytes = table_bytes(0x8B, &[("NOTE", b'M', 10, 0)], &[block], 1);
        dir.write("m.dbf", &bytes)
    }

    #[test]
    fn a_memo_length_is_bounded_by_its_file() {
        let dir = Dir::new("memo");
        // Block 1 (512 bytes in): FF FF 08 00, then a length of 4 GiB, then 5 bytes.
        let mut memo = vec![0u8; 512];
        memo.extend_from_slice(&[0xFF, 0xFF, 0x08, 0x00]);
        memo.extend_from_slice(&u32::MAX.to_le_bytes());
        memo.extend_from_slice(b"hello");
        let path = with_memo(&dir, &memo, b"         1");
        assert_eq!(all(&path).unwrap(), [vec![Value::Text("hello".into())]]);
        // A block past the end of the file, and one whose offset would overflow 32 bits.
        let path = with_memo(&dir, &memo, b"4000000000");
        assert_eq!(all(&path).unwrap(), [vec![Value::Null]]);
    }

    #[test]
    fn a_foxpro_memo_past_its_file_or_with_no_block_size_is_refused() {
        let dir = Dir::new("fpt");
        let table = table_bytes(0xF5, &[("NOTE", b'M', 10, 0)], &[b"         1"], 1);
        let mut memo = vec![0u8; 512];
        memo[6..8].copy_from_slice(&64u16.to_be_bytes());
        // Block 1 is at 64: type 1 (text), a length of 1000, then 3 bytes.
        memo[64..68].copy_from_slice(&1u32.to_be_bytes());
        memo[68..72].copy_from_slice(&1000u32.to_be_bytes());
        memo.truncate(75);
        dir.write("f.fpt", &memo);
        refused(all(&dir.write("f.dbf", &table)), "past the end");
        let mut no_size = vec![0u8; 512];
        no_size[6..8].copy_from_slice(&0u16.to_be_bytes());
        dir.write("f.fpt", &no_size);
        refused(Table::open(&dir.write("f.dbf", &table)), "no size");
    }

    #[test]
    fn code_pages_come_from_the_language_driver() {
        assert_eq!(CodePage::of(0x03, 0x30).decode(&[0xE9]), "é");
        assert_eq!(CodePage::of(0x01, 0x03).decode(&[0x82]), "é");
        assert_eq!(CodePage::of(0xC9, 0x30).decode(&[0xC0]), "А");
        assert_eq!(CodePage::of(0x26, 0x03).decode(&[0x80]), "А");
        // None said: UTF-8 when it is, else FoxPro DOS's 437 or Windows' 1252.
        assert_eq!(CodePage::of(0x00, 0x03).decode("Номер".as_bytes()), "Номер");
        assert_eq!(CodePage::of(0x00, 0x03).decode(&[0x85]), "…");
        assert_eq!(CodePage::of(0x00, 0xF5).decode(&[0x8A]), "è");
    }
}
