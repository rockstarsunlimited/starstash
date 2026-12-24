#![allow(missing_docs)]

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use rusqlite::Connection;
use starstash::{SnapshotStore, SqliteSnapshotStore};

const SIZES: [usize; 3] = [1_024, 1_048_576, 16_777_216];

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

fn open_store() -> SqliteSnapshotStore {
    let conn = Connection::open_in_memory().unwrap();
    let store = SqliteSnapshotStore::new(conn);
    store.ensure_table().unwrap();
    store
}

fn store_snapshot(c: &mut Criterion) {
    let mut group = c.benchmark_group("sqlite_store");
    for len in SIZES {
        group.throughput(Throughput::Bytes(len as u64));
        group.bench_with_input(BenchmarkId::from_parameter(len), &len, |b, &len| {
            let mut store = open_store();
            let bytes = payload(len);
            b.iter(|| store.store("doc", &bytes).unwrap());
        });
    }
    group.finish();
}

fn load_snapshot(c: &mut Criterion) {
    let mut group = c.benchmark_group("sqlite_load");
    for len in SIZES {
        group.throughput(Throughput::Bytes(len as u64));
        group.bench_with_input(BenchmarkId::from_parameter(len), &len, |b, &len| {
            let mut store = open_store();
            store.store("doc", &payload(len)).unwrap();
            b.iter(|| black_box(store.load("doc").unwrap()));
        });
    }
    group.finish();
}

criterion_group!(benches, store_snapshot, load_snapshot);
criterion_main!(benches);
