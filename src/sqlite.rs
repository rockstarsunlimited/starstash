//! SQLite / SQLCipher [`SnapshotStore`] adapter.
//!
//! Snapshots live inside the open SQLite database as BLOBs, so they inherit the
//! database's encryption (when using SQLCipher), WAL, backup, and transaction
//! boundaries without creating plaintext sidecar files.
//!
//! Writes use SQLite incremental BLOB I/O (`ZeroBlob` + `sqlite3_blob_open`)
//! inside a `SAVEPOINT` so large payloads are streamed without materializing an
//! extra bind-buffer copy in SQLite, and partial writes roll back atomically.

use crate::SnapshotStore;
use rusqlite::blob::{Blob, ZeroBlob};
use rusqlite::{params, Connection, OptionalExtension};
use std::borrow::Borrow;
use std::io::{self, BufWriter, Read, Write};

const DEFAULT_TABLE: &str = "starstash_snapshots";
const DEFAULT_KEY_COLUMN: &str = "key";
const DEFAULT_CODEC_VERSION: i64 = 1;
const BLOB_BUFFER_CAPACITY: usize = 256 * 1024;

/// Configuration for [`SqliteSnapshotStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqliteStoreOptions {
    table: String,
    key_column: String,
    codec_version: i64,
    foreign_key: Option<(String, String)>,
}

impl Default for SqliteStoreOptions {
    fn default() -> Self {
        Self {
            table: DEFAULT_TABLE.to_string(),
            key_column: DEFAULT_KEY_COLUMN.to_string(),
            codec_version: DEFAULT_CODEC_VERSION,
            foreign_key: None,
        }
    }
}

impl SqliteStoreOptions {
    /// Creates options with the default table (`starstash_snapshots`), key column (`key`),
    /// and codec version (`1`).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the SQLite table name used to store snapshots.
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = table.into();
        self
    }

    /// Sets the primary-key column name.
    pub fn key_column(mut self, key_column: impl Into<String>) -> Self {
        self.key_column = key_column.into();
        self
    }

    /// Sets the codec version stored alongside each snapshot.
    ///
    /// Rows with a different codec version are treated as stale and deleted on load.
    pub fn codec_version(mut self, codec_version: i64) -> Self {
        self.codec_version = codec_version;
        self
    }

    /// Adds a `FOREIGN KEY (<key_column>) REFERENCES <ref_table>(<ref_column>) ON DELETE CASCADE`
    /// constraint when creating the snapshot table.
    pub fn foreign_key_cascade(
        mut self,
        ref_table: impl Into<String>,
        ref_column: impl Into<String>,
    ) -> Self {
        self.foreign_key = Some((ref_table.into(), ref_column.into()));
        self
    }
}

fn validate_identifier(name: &str, label: &str) -> io::Result<()> {
    let mut chars = name.chars();
    let valid = match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {
            chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid SQLite {label} identifier: {name:?}"),
        ))
    }
}

fn with_savepoint<T>(
    conn: &Connection,
    name: &str,
    f: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    conn.execute_batch(&format!("SAVEPOINT {name};"))?;
    match f() {
        Ok(value) => {
            conn.execute_batch(&format!("RELEASE SAVEPOINT {name};"))?;
            Ok(value)
        }
        Err(error) => {
            let _ = conn.execute_batch(&format!(
                "ROLLBACK TO SAVEPOINT {name}; RELEASE SAVEPOINT {name};"
            ));
            Err(error)
        }
    }
}

/// [`SnapshotStore`] backed by a SQLite or SQLCipher [`Connection`].
///
/// `C` can be an owned [`Connection`] or a borrowed `&Connection`.
///
/// Call [`ensure_table`](Self::ensure_table) once after opening the database to
/// install the snapshot table.
pub struct SqliteSnapshotStore<C = Connection> {
    conn: C,
    options: SqliteStoreOptions,
}

impl<C: Borrow<Connection>> SqliteSnapshotStore<C> {
    /// Creates a store using the default [`SqliteStoreOptions`].
    pub fn new(conn: C) -> Self {
        Self {
            conn,
            options: SqliteStoreOptions::default(),
        }
    }

    /// Creates a store with custom [`SqliteStoreOptions`], validating all SQL identifiers.
    pub fn with_options(conn: C, options: SqliteStoreOptions) -> io::Result<Self> {
        validate_identifier(&options.table, "table")?;
        validate_identifier(&options.key_column, "key column")?;
        if let Some((ref_table, ref_column)) = &options.foreign_key {
            validate_identifier(ref_table, "foreign-key table")?;
            validate_identifier(ref_column, "foreign-key column")?;
        }
        Ok(Self { conn, options })
    }

    /// Returns a shared reference to the underlying SQLite connection.
    pub fn connection(&self) -> &Connection {
        self.conn.borrow()
    }

    /// Consumes the store and returns the underlying connection handle.
    pub fn into_inner(self) -> C {
        self.conn
    }

    /// Installs the snapshot table if it does not already exist.
    ///
    /// Keeps `payload` physically last so SQLite does not expand `ZeroBlob`
    /// allocations when trailing columns contain data.
    pub fn ensure_table(&self) -> rusqlite::Result<()> {
        let table = &self.options.table;
        let key_col = &self.options.key_column;
        let fk_clause = match &self.options.foreign_key {
            Some((ref_table, ref_col)) => {
                format!(",\n            FOREIGN KEY ({key_col}) REFERENCES {ref_table}({ref_col}) ON DELETE CASCADE")
            }
            None => String::new(),
        };
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {table} (\n\
                {key_col} TEXT PRIMARY KEY,\n\
                codec_version INTEGER NOT NULL,\n\
                parked_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n\
                payload BLOB NOT NULL{fk_clause}\n\
            );"
        );
        self.connection().execute_batch(&sql)
    }

    /// Discards all stored snapshots.
    ///
    /// If an older table layout does not have `payload` as its last column,
    /// rebuilds the table atomically inside a savepoint so incremental `ZeroBlob`
    /// allocations remain compact.
    pub fn clear(&self) -> rusqlite::Result<()> {
        let conn = self.connection();
        let table = &self.options.table;
        let last_column: Option<String> = conn
            .query_row(
                &format!("SELECT name FROM pragma_table_info('{table}') ORDER BY cid DESC LIMIT 1"),
                [],
                |row| row.get(0),
            )
            .optional()?;
        match last_column.as_deref() {
            Some("payload") => {
                conn.execute(&format!("DELETE FROM {table}"), [])?;
                Ok(())
            }
            Some(_) => with_savepoint(conn, "starstash_reset_snapshots", || {
                conn.execute_batch(&format!("DROP TABLE {table}"))?;
                self.ensure_table()
            }),
            None => self.ensure_table(),
        }
    }

    /// Removes one snapshot row by key.
    pub fn remove_row(&self, key: &str) -> rusqlite::Result<()> {
        let table = &self.options.table;
        let key_col = &self.options.key_column;
        let mut stmt = self
            .connection()
            .prepare_cached(&format!("DELETE FROM {table} WHERE {key_col}=?1"))?;
        stmt.execute([key])?;
        Ok(())
    }

    /// Replaces one snapshot using SQLite incremental BLOB I/O inside a savepoint.
    ///
    /// `payload_len` must equal the exact number of bytes that `write` emits;
    /// otherwise the savepoint is rolled back and an error is returned.
    pub fn store_with_writer<F>(
        &self,
        key: &str,
        payload_len: usize,
        write: F,
    ) -> rusqlite::Result<usize>
    where
        F: FnOnce(&mut dyn Write) -> rusqlite::Result<()>,
    {
        struct CountingWriter<W> {
            inner: W,
            written: usize,
        }

        impl<W: Write> Write for CountingWriter<W> {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                let n = self.inner.write(buf)?;
                self.written = self
                    .written
                    .checked_add(n)
                    .ok_or_else(|| io::Error::other("snapshot byte count overflow"))?;
                Ok(n)
            }

            fn flush(&mut self) -> io::Result<()> {
                self.inner.flush()
            }
        }

        let size = i32::try_from(payload_len)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let conn = self.connection();
        let table = &self.options.table;
        let key_col = &self.options.key_column;
        let codec_version = self.options.codec_version;

        with_savepoint(conn, "starstash_store_snapshot", || {
            let row_id: i64 = {
                let mut statement = conn.prepare_cached(&format!(
                    "INSERT INTO {table} ({key_col}, codec_version, payload, parked_at) \
                     VALUES (?1, ?2, ?3, CURRENT_TIMESTAMP) \
                     ON CONFLICT({key_col}) DO UPDATE SET \
                     codec_version=excluded.codec_version, payload=excluded.payload, parked_at=excluded.parked_at \
                     RETURNING rowid"
                ))?;
                let mut rows =
                    statement.query(params![key, codec_version, ZeroBlob(size as u64)])?;
                let row_id = rows
                    .next()?
                    .ok_or(rusqlite::Error::QueryReturnedNoRows)?
                    .get(0)?;
                while rows.next()?.is_some() {}
                row_id
            };
            let mut blob =
                conn.blob_open(rusqlite::MAIN_DB, table.as_str(), "payload", row_id, false)?;
            let write_result = {
                let mut writer = CountingWriter {
                    inner: BufWriter::with_capacity(BLOB_BUFFER_CAPACITY, &mut blob),
                    written: 0,
                };
                let result = write(&mut writer).and_then(|()| {
                    writer.flush().map_err(|error| {
                        rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                    })?;
                    if writer.written != payload_len {
                        return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                format!(
                                    "snapshot writer emitted {} bytes, expected {payload_len}",
                                    writer.written
                                ),
                            ),
                        )));
                    }
                    Ok(())
                });
                // Discard unwritten bytes after failure instead of retrying writes in BufWriter::drop.
                let _ = writer.inner.into_parts();
                result
            };
            let close_result = blob.close();
            write_result?;
            close_result?;
            Ok(size as usize)
        })
    }

    /// Loads one snapshot using SQLite incremental BLOB I/O.
    ///
    /// Returns `Ok(None)` if the key is absent or has a mismatched codec version
    /// (in which case the stale row is removed).
    pub fn load_with_reader<T, F>(&self, key: &str, read: F) -> rusqlite::Result<Option<T>>
    where
        F: FnOnce(&mut Blob<'_>) -> rusqlite::Result<T>,
    {
        let conn = self.connection();
        let table = &self.options.table;
        let key_col = &self.options.key_column;
        let row: Option<(i64, i64)> = {
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT codec_version, rowid FROM {table} WHERE {key_col}=?1"
            ))?;
            stmt.query_row([key], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()?
        };
        let Some((version, row_id)) = row else {
            return Ok(None);
        };
        if version != self.options.codec_version {
            self.remove_row(key)?;
            return Ok(None);
        }
        let mut blob =
            conn.blob_open(rusqlite::MAIN_DB, table.as_str(), "payload", row_id, true)?;
        let value = read(&mut blob)?;
        blob.close()?;
        Ok(Some(value))
    }
}

impl<C: Borrow<Connection>> SnapshotStore for SqliteSnapshotStore<C> {
    fn store(&mut self, key: &str, bytes: &[u8]) -> io::Result<()> {
        let size = i32::try_from(bytes.len())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let conn = self.connection();
        let table = &self.options.table;
        let key_col = &self.options.key_column;
        let codec_version = self.options.codec_version;

        with_savepoint(conn, "starstash_store_snapshot", || {
            let row_id: i64 = {
                let mut statement = conn.prepare_cached(&format!(
                    "INSERT INTO {table} ({key_col}, codec_version, payload, parked_at) \
                     VALUES (?1, ?2, ?3, CURRENT_TIMESTAMP) \
                     ON CONFLICT({key_col}) DO UPDATE SET \
                     codec_version=excluded.codec_version, payload=excluded.payload, parked_at=excluded.parked_at \
                     RETURNING rowid"
                ))?;
                let mut rows =
                    statement.query(params![key, codec_version, ZeroBlob(size as u64)])?;
                let row_id = rows
                    .next()?
                    .ok_or(rusqlite::Error::QueryReturnedNoRows)?
                    .get(0)?;
                while rows.next()?.is_some() {}
                row_id
            };
            let mut blob =
                conn.blob_open(rusqlite::MAIN_DB, table.as_str(), "payload", row_id, false)?;
            let write_result = blob
                .write_all(bytes)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)));
            let close_result = blob.close();
            write_result?;
            close_result?;
            Ok(())
        })
        .map_err(io::Error::other)
    }

    fn load(&mut self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.load_with_reader(key, |blob| {
            let mut bytes = Vec::with_capacity(blob.len());
            blob.read_to_end(&mut bytes).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    blob.len(),
                    rusqlite::types::Type::Blob,
                    Box::new(error),
                )
            })?;
            Ok(bytes)
        })
        .map_err(io::Error::other)
    }

    fn remove(&mut self, key: &str) -> io::Result<()> {
        self.remove_row(key).map_err(io::Error::other)
    }
}
