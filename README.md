# starstash

[![crates.io](https://img.shields.io/crates/v/starstash.svg)](https://crates.io/crates/starstash)
[![docs.rs](https://docs.rs/starstash/badge.svg)](https://docs.rs/starstash)
[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

Keep idle state out of RAM without losing it.

`starstash` parks values that have gone quiet: it serializes them to a snapshot store, drops the live allocation, and restores them on the next read. Desktop apps with several large documents open keep a bounded memory footprint without paying a full rebuild on every click.

## The problem

An app that keeps every open document in memory grows without bound. Evicting an idle document is cheap, but rebuilding it from the source of truth on the next access can be expensive and may throw away derived state. Parking sits in between: serialize the value to a snapshot store (which you can encrypt), drop the live value, and restore it on the next read.

Writes do not unpark. A write to a parked key invalidates the snapshot, so the next read reloads from your source of truth instead of serving stale state.

## Example

```rust
use std::time::Duration;
use starstash::{InMemorySnapshotStore, ParkingLot, ParkingPolicy};

fn main() -> Result<(), starstash::ParkingError> {
    let mut lot = ParkingLot::new(
        InMemorySnapshotStore::new(),
        ParkingPolicy::idle_after(Duration::from_secs(60)),
    );

    lot.insert("project-1", vec![1_u8, 2, 3])?;

    // Your maintenance tick parks values unread for the policy timeout.
    // `park` parks one key immediately.
    assert!(lot.park("project-1")?);

    // Reads unpark transparently. `None` means "reload from the source of truth".
    let len = lot.with("project-1", |items| items.len())?;
    assert_eq!(len, Some(3));

    Ok(())
}
```

`InMemorySnapshotStore` is a reference implementation for tests. In a real app, use `SqliteSnapshotStore` (behind the `rusqlite` feature) over an encrypted SQLCipher database, or implement `SnapshotStore` over encrypted files, because parked values can contain private user data.

## Encrypted-at-rest snapshotting with SQLite / SQLCipher

Enable the `rusqlite` feature to store parked snapshots inside an open SQLite or SQLCipher database using incremental BLOB I/O (`ZeroBlob` + `blob_open` inside a `SAVEPOINT`), inheriting your database's encryption key, WAL, and backup boundaries:

```rust
use std::time::Duration;
use rusqlite::Connection;
use starstash::{ParkingLot, ParkingPolicy, SqliteSnapshotStore};

fn open_encrypted_lot(path: &str, key: &str) -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connection::open(path)?;
    // When using SQLCipher (`rusqlite` with `bundled-sqlcipher`), unlock the database first:
    conn.pragma_update(None, "key", key)?;

    let store = SqliteSnapshotStore::new(conn);
    store.ensure_table()?;

    let mut lot = ParkingLot::new(store, ParkingPolicy::idle_after(Duration::from_secs(60)));
    lot.insert("project-1", vec![1_u8, 2, 3])?;
    lot.park("project-1")?;
    Ok(())
}
```

## Swapping codecs

By default `starstash` uses `PostcardCodec` (via the `postcard` feature). To use `bincode`, `rkyv`, `serde_json`, or layer compression (`zstd`, `lz4`), implement `Codec<T>` and construct the lot with `ParkingLot::with_codec` (you can also set `default-features = false` to drop `postcard` and `serde` completely):

```rust
use starstash::{Codec, InMemorySnapshotStore, ParkingLot, ParkingPolicy};

struct MyCodec;

impl Codec<MyState> for MyCodec {
    fn encode(&self, value: &MyState) -> Result<Vec<u8>, String> {
        // e.g. postcard, bincode, rkyv, or zstd-compressed bytes
        todo!()
    }
    fn decode(&self, bytes: &[u8]) -> Result<MyState, String> {
        todo!()
    }
}

let lot = ParkingLot::with_codec(
    InMemorySnapshotStore::new(),
    ParkingPolicy::sixty_seconds(),
    MyCodec,
);
```

## What it is not

- Not a general-purpose cache. There is no eviction or refresh policy to tune: a parked value stays recoverable until you invalidate or remove it.
- Not async or thread-aware. `ParkingLot` is a plain synchronous struct; wrap it in a mutex if several threads share it.
- Not a long-term wire format by itself. The default `PostcardCodec` assumes compatible types across park and unpark; swap in a versioned `Codec` if you need cross-version compatibility.

## How it compares

| Crate | What it does | Where `starstash` differs |
| -- | -- | -- |
| [`moka`](https://crates.io/crates/moka) | High-concurrency in-memory cache with time-to-idle | Drops evicted entries instead of serializing them and rehydrating from a snapshot store |
| [`foyer`](https://crates.io/crates/foyer) | Async hybrid memory and disk cache with block engines | Built for high-throughput servers; heavy async and block-engine footprint for a desktop app |
| [`savefile`](https://crates.io/crates/savefile) / `serde` | Binary serialization of Rust structs | Pure serialization with no idle clock, parking policy, or invalidation lifecycle |

`starstash` is `#![forbid(unsafe_code)]`, synchronous, has no Tokio dependency, and targets local-first desktop and GUI apps rather than web servers.

## Origin

Extracted from [Sequence Tool](https://sequencetool.com) by [Rock Stars Unlimited](https://rockstarsunlimited.com), where it keeps a macOS video editor's multi-project RAM footprint low. Forking, issues and PRs are very welcome: we run this in production, so improvements help everyone.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this crate by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
