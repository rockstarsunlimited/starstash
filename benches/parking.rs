#![allow(missing_docs)]

use criterion::{
    black_box, criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, Throughput,
};
use starstash::{InMemorySnapshotStore, ParkingLot, ParkingPolicy};
use std::time::{Duration, Instant};

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// Full park (encode + store) followed by a read that rehydrates (load + decode).
/// An unchanged value is parked every iteration, so this also tracks the cost of re-parking.
fn park_and_rehydrate(c: &mut Criterion) {
    let mut group = c.benchmark_group("park_and_rehydrate");
    for len in [1_024_usize, 1_048_576, 16_777_216] {
        group.throughput(Throughput::Bytes(len as u64));
        group.bench_with_input(BenchmarkId::from_parameter(len), &len, |b, &len| {
            let mut lot = ParkingLot::new(
                InMemorySnapshotStore::new(),
                ParkingPolicy::sixty_seconds(),
            );
            lot.insert("doc", payload(len)).unwrap();
            b.iter(|| {
                lot.park("doc").unwrap();
                black_box(lot.with("doc", |value| value.len()).unwrap())
            });
        });
    }
    group.finish();
}

/// Maintenance tick that parks every idle slot.
fn park_idle(c: &mut Criterion) {
    let mut group = c.benchmark_group("park_idle");
    for slots in [100_usize, 1_000] {
        group.bench_with_input(BenchmarkId::from_parameter(slots), &slots, |b, &slots| {
            b.iter_batched(
                || {
                    let mut lot = ParkingLot::new(
                        InMemorySnapshotStore::new(),
                        ParkingPolicy::idle_after(Duration::from_secs(1)),
                    );
                    for i in 0..slots {
                        lot.insert(&format!("doc-{i}"), payload(4_096)).unwrap();
                    }
                    lot
                },
                |mut lot| {
                    let later = Instant::now() + Duration::from_secs(5);
                    let parked = lot.park_idle_at(later).unwrap();
                    (parked, lot)
                },
                BatchSize::LargeInput,
            );
        });
    }
    group.finish();
}

/// Read of a value that is already live (the hot path).
fn live_read(c: &mut Criterion) {
    let mut lot = ParkingLot::new(InMemorySnapshotStore::new(), ParkingPolicy::sixty_seconds());
    lot.insert("doc", payload(65_536)).unwrap();
    c.bench_function("live_read_64k", |b| {
        b.iter(|| black_box(lot.with("doc", |value| value.len()).unwrap()));
    });
}

/// Bookkeeping counters over many slots.
fn counters(c: &mut Criterion) {
    let mut lot = ParkingLot::new(InMemorySnapshotStore::new(), ParkingPolicy::sixty_seconds());
    for i in 0..1_000 {
        lot.insert(&format!("doc-{i}"), payload(64)).unwrap();
    }
    for i in 0..500 {
        lot.park(&format!("doc-{i}")).unwrap();
    }
    c.bench_function("counters_1000_slots", |b| {
        b.iter(|| black_box((lot.live_count(), lot.parked_count())));
    });
}

criterion_group!(benches, park_and_rehydrate, park_idle, live_read, counters);
criterion_main!(benches);
