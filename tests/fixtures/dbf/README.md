# dBase and FoxPro fixtures

Tables written by real dBase III, dBase IV, FoxPro and Visual FoxPro tools, read by
`tests/dbf.rs`. They are the fixtures of the Ruby dbf gem (github.com/infused/dbf,
`spec/fixtures`, commit `3b9a8a167d9a5ba120c893c895409c21841315b2`), byte for byte, under its MIT license (`LICENSE` here).
Its summaries (`*_summary.txt`: version, record count, each field's name, type, length and
decimals) and records (`dbase_83_record_*.yml`) are the expected values: another reader's,
not ours.

| File | Version | What it has |
|---|---|---|
| `dbase_03.dbf` | 03, dBase III | character, numeric, date |
| `dbase_83.dbf`, `.dbt` | 83, dBase III with memo | memos in 512-byte blocks |
| `dbase_8b.dbf`, `.dbt` | 8b, dBase IV with memo | float, a NULL logical, dBase IV memo blocks |
| `dbase_f5.dbf`, `.fpt` | f5, FoxPro (DOS) with memo | no code page said (code page 437), FoxPro memos |
| `dbase_30.dbf`, `.fpt` | 30, Visual FoxPro | timestamps, 4-byte memo pointers |
| `dbase_31.dbf` | 31, Visual FoxPro | integer, currency, `_NullFlags` |
| `dbase_32.dbf` | 32, Visual FoxPro | varchar |
| `cp1251.dbf` | 30, Visual FoxPro | Windows-1251 by its language driver |
| `dbase_03_cyrillic.dbf` | 03, dBase III | no code page said, UTF-8 text |

Hostile files are not here: `src/dbf.rs`'s tests write them byte by byte.
