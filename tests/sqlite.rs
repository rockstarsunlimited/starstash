//! SQLite / SQLCipher snapshot store integration tests.

#![cfg(feature = "rusqlite")]

use rusqlite::Connection;
#[cfg(feature = "postcard")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "postcard")]
use starstash::{ParkingLot, ParkingPolicy};
use starstash::{SnapshotStore, SqliteSnapshotStore, SqliteStoreOptions};
#[cfg(feature = "postcard")]
use std::time::Duration;

#[cfg(feature = "postcard")]
#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
struct Document {
    title: String,
    blocks: Vec<u32>,
}

#[cfg(feature = "postcard")]
#[test]
fn sqlite_store_round_trips_through_parking_lot() {
    let conn = Connection::open_in_memory().unwrap();
    let store = SqliteSnapshotStore::new(conn);
    store.ensure_table().unwrap();

    let mut lot = ParkingLot::new(store, ParkingPolicy::idle_after(Duration::from_secs(60)));
    lot.insert(
        "doc-1",
        Document {
            title: "Chapter 1".to_string(),
            blocks: vec![1, 2, 3, 5, 8],
        },
    )
    .unwrap();

    assert!(lot.park("doc-1").unwrap());
    assert!(lot.is_parked("doc-1"));

    let title = lot.with("doc-1", |doc| doc.title.clone()).unwrap();
    assert_eq!(title.as_deref(), Some("Chapter 1"));
    assert!(!lot.is_parked("doc-1"));
}

#[test]
fn sqlite_store_replaces_existing_snapshot_atomically() {
    let conn = Connection::open_in_memory().unwrap();
    let mut store = SqliteSnapshotStore::new(conn);
    store.ensure_table().unwrap();

    store.store("k1", b"first payload").unwrap();
    assert_eq!(
        store.load("k1").unwrap().as_deref(),
        Some(&b"first payload"[..])
    );

    store.store("k1", b"second larger payload").unwrap();
    assert_eq!(
        store.load("k1").unwrap().as_deref(),
        Some(&b"second larger payload"[..])
    );

    store.remove("k1").unwrap();
    assert_eq!(store.load("k1").unwrap(), None);
}

#[test]
fn sqlite_store_drops_stale_codec_version_on_load() {
    let conn = Connection::open_in_memory().unwrap();
    let mut v1 =
        SqliteSnapshotStore::with_options(&conn, SqliteStoreOptions::new().codec_version(1))
            .unwrap();
    v1.ensure_table().unwrap();
    v1.store("k1", b"old bytes").unwrap();

    let mut v2 =
        SqliteSnapshotStore::with_options(&conn, SqliteStoreOptions::new().codec_version(2))
            .unwrap();
    assert_eq!(v2.load("k1").unwrap(), None);

    let remaining: i64 = conn
        .query_row("SELECT COUNT(*) FROM starstash_snapshots", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(remaining, 0);
}

#[test]
fn sqlite_store_clear_rebuilds_legacy_column_order() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys=ON;
         CREATE TABLE projects(id TEXT PRIMARY KEY);
         INSERT INTO projects VALUES ('p1');
         CREATE TABLE parked_project_state (
            project_id TEXT PRIMARY KEY,
            codec_version INTEGER NOT NULL,
            payload BLOB NOT NULL,
            parked_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
         );
         INSERT INTO parked_project_state(project_id, codec_version, payload) VALUES ('p1', 1, X'0102');",
    )
    .unwrap();

    let store = SqliteSnapshotStore::with_options(
        &conn,
        SqliteStoreOptions::new()
            .table("parked_project_state")
            .key_column("project_id")
            .foreign_key_cascade("projects", "id"),
    )
    .unwrap();
    store.clear().unwrap();

    let columns: Vec<String> = conn
        .prepare("SELECT name FROM pragma_table_info('parked_project_state') ORDER BY cid")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        columns,
        ["project_id", "codec_version", "parked_at", "payload"]
    );
}

#[test]
fn sqlite_store_rejects_invalid_identifiers() {
    let conn = Connection::open_in_memory().unwrap();
    let result = SqliteSnapshotStore::with_options(
        &conn,
        SqliteStoreOptions::new().table("bad; DROP TABLE users;--"),
    );
    assert!(result.is_err());
}

#[test]
fn sqlite_store_handles_empty_payload() {
    let conn = Connection::open_in_memory().unwrap();
    let mut store = SqliteSnapshotStore::new(conn);
    store.ensure_table().unwrap();

    store.store("empty", &[]).unwrap();
    assert_eq!(store.load("empty").unwrap().as_deref(), Some(&[][..]));
}

#[test]
fn sqlite_store_rejects_mismatched_writer_byte_count() {
    let conn = Connection::open_in_memory().unwrap();
    let store = SqliteSnapshotStore::new(&conn);
    store.ensure_table().unwrap();

    let err = store.store_with_writer("k1", 10, |writer| {
        writer
            .write_all(b"short")
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
    });
    assert!(err.is_err());

    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM starstash_snapshots", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);
}
