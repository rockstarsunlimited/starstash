# Changelog

All notable changes to `starstash` will be documented in this file.

## [0.3.0] - 2026-12-13

### Added
- Opt-in `rusqlite` feature providing `SqliteSnapshotStore` and `SqliteStoreOptions` for SQLite / SQLCipher encrypted-at-rest snapshotting using incremental BLOB I/O (`ZeroBlob` + `blob_open`) inside savepoints.

## [0.2.1] - 2026-12-12

### Changed
- Set Rock Stars Unlimited as crate author and bumped MSRV to 1.88 for `postcard` 1.2 compatibility.
