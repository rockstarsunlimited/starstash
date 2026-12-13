# Changelog

All notable changes to `starstash` will be documented in this file.

## [0.3.1] - 2026-12-13

### Fixed
- Gate `postcard`-dependent `SqliteSnapshotStore` integration tests behind `#[cfg(feature = "postcard")]` so `cargo test --no-default-features --features rusqlite` compiles and passes.
- Enforce exact byte count in `SqliteSnapshotStore::store_with_writer`, rolling back the savepoint if the writer emits fewer bytes than `payload_len`.

### Changed
- Relax `SqliteSnapshotStore::store_with_writer` and `load_with_reader` receivers from `&mut self` to `&self`.

## [0.3.0] - 2026-12-13

### Added
- Opt-in `rusqlite` feature providing `SqliteSnapshotStore` and `SqliteStoreOptions` for SQLite / SQLCipher encrypted-at-rest snapshotting using incremental BLOB I/O (`ZeroBlob` + `blob_open`) inside savepoints.

## [0.2.1] - 2026-12-12

### Changed
- Set Rock Stars Unlimited as crate author and bumped MSRV to 1.88 for `postcard` 1.2 compatibility.
