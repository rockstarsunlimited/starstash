//! Parking lifecycle, idle-clock, codec, and snapshot cleanup regressions.

#![cfg(feature = "postcard")]

use serde::{Deserialize, Serialize};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use starstash::{Codec, InMemorySnapshotStore, ParkingLot, ParkingPolicy, SnapshotStore};

#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
struct Projection {
    segments: Vec<u32>,
    title: String,
}

fn projection() -> Projection {
    Projection {
        segments: vec![1, 1, 2, 3, 5, 8],
        title: "root".to_string(),
    }
}

fn lot() -> ParkingLot<Projection, InMemorySnapshotStore> {
    ParkingLot::new(
        InMemorySnapshotStore::new(),
        ParkingPolicy::idle_after(Duration::from_secs(60)),
    )
}

#[test]
fn park_idle_at_parks_slots_past_the_timeout_deterministically() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    let future = Instant::now() + Duration::from_secs(61);
    assert_eq!(lot.park_idle_at(future).unwrap(), 1);
    assert!(lot.is_parked("p1"));
    assert_eq!(lot.parked_count(), 1);
    assert_eq!(lot.live_count(), 0);
    assert_eq!(lot.len(), 1);
}

#[test]
fn park_idle_at_leaves_recently_read_slots_live() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    lot.with("p1", |_| ()).unwrap();
    let soon = Instant::now() + Duration::from_secs(5);
    assert_eq!(lot.park_idle_at(soon).unwrap(), 0);
    assert!(!lot.is_parked("p1"));
    assert_eq!(lot.live_count(), 1);
}

#[test]
fn read_auto_unparks_a_valid_snapshot() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    assert!(lot.park("p1").unwrap());
    assert!(lot.is_parked("p1"));

    let title = lot.with("p1", |value| value.title.clone()).unwrap();
    assert_eq!(title.as_deref(), Some("root"));
    assert!(!lot.is_parked("p1"));
}

#[test]
fn with_mut_unparks_and_persists_mutation() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    assert!(lot.park("p1").unwrap());

    lot.with_mut("p1", |value| {
        value.title = "edited".to_string();
    })
    .unwrap();
    assert!(!lot.is_parked("p1"));

    assert!(lot.park("p1").unwrap());
    let title = lot.with("p1", |value| value.title.clone()).unwrap();
    assert_eq!(title.as_deref(), Some("edited"));
}

#[test]
fn insert_over_a_parked_slot_removes_its_snapshot() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    assert!(lot.park("p1").unwrap());

    lot.insert("p1", projection()).unwrap();

    assert!(!lot.is_parked("p1"));
    assert!(lot.into_store().load("p1").unwrap().is_none());
}

#[test]
fn invalidate_drops_parked_slot_and_forces_reload_without_unparking() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    lot.park("p1").unwrap();

    assert!(lot.invalidate("p1").unwrap());
    assert!(
        !lot.is_parked("p1"),
        "invalidated slot must not remain as a zombie"
    );
    assert_eq!(lot.parked_count(), 0);
    assert!(lot.is_empty());

    let stale = lot.with("p1", |_| "served from snapshot").unwrap();
    assert_eq!(stale, None);

    lot.insert("p1", projection()).unwrap();
    let fresh = lot.with("p1", |value| value.title.clone()).unwrap();
    assert_eq!(fresh.as_deref(), Some("root"));
}

#[test]
fn remove_drops_slot_and_snapshot() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    lot.park("p1").unwrap();
    assert!(lot.remove("p1").unwrap());
    assert!(!lot.contains_key("p1"));
    assert_eq!(lot.parked_count(), 0);
    assert!(lot.is_empty());
    let gone = lot.with("p1", |_| ()).unwrap();
    assert_eq!(gone, None);
}

#[test]
fn note_write_keeps_idle_tracking_honest() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    lot.note_write("p1");
    let future = Instant::now() + Duration::from_secs(61);
    assert_eq!(
        lot.park_idle_at(future).unwrap(),
        1,
        "writes must not refresh read idleness"
    );
}

#[test]
fn policy_and_collection_ergonomics() {
    let mut lot = lot();
    assert!(lot.is_empty());
    assert_eq!(
        lot.policy(),
        ParkingPolicy::idle_after(Duration::from_secs(60))
    );

    lot.set_policy(ParkingPolicy::idle_after(Duration::from_secs(10)));
    assert_eq!(
        lot.policy(),
        ParkingPolicy::idle_after(Duration::from_secs(10))
    );

    lot.insert("a", projection()).unwrap();
    lot.insert("b", projection()).unwrap();
    assert_eq!(lot.len(), 2);
    assert_eq!(lot.live_count(), 2);
    assert!(lot.contains_key("a"));

    lot.park("a").unwrap();
    assert_eq!(lot.live_count(), 1);
    assert_eq!(lot.parked_count(), 1);
}

#[test]
fn remove_and_invalidate_preserve_parked_state_when_store_remove_fails() {
    struct FailingRemoveStore(Arc<Mutex<(Option<Vec<u8>>, bool)>>);
    impl SnapshotStore for FailingRemoveStore {
        fn store(&mut self, _: &str, bytes: &[u8]) -> io::Result<()> {
            self.0.lock().unwrap().0 = Some(bytes.to_vec());
            Ok(())
        }
        fn load(&mut self, _: &str) -> io::Result<Option<Vec<u8>>> {
            Ok(self.0.lock().unwrap().0.clone())
        }
        fn remove(&mut self, _: &str) -> io::Result<()> {
            let mut state = self.0.lock().unwrap();
            if state.1 {
                return Err(io::Error::other("remove failed"));
            }
            state.0 = None;
            Ok(())
        }
    }

    let state = Arc::new(Mutex::new((None, true)));
    let mut lot = ParkingLot::new(
        FailingRemoveStore(Arc::clone(&state)),
        ParkingPolicy::sixty_seconds(),
    );
    lot.insert("p1", projection()).unwrap();
    lot.park("p1").unwrap();

    assert!(lot.remove("p1").is_err());
    assert!(lot.is_parked("p1"));
    assert!(lot.invalidate("p1").is_err());
    assert!(lot.is_parked("p1"));

    state.lock().unwrap().1 = false;
    assert!(lot.remove("p1").unwrap());
    assert!(lot.is_empty());
    assert!(state.lock().unwrap().0.is_none());
}

#[test]
fn custom_codec_works() {
    struct Utf8Codec;
    impl Codec<String> for Utf8Codec {
        fn encode(&self, value: &String) -> Result<Vec<u8>, String> {
            Ok(value.as_bytes().to_vec())
        }
        fn decode(&self, bytes: &[u8]) -> Result<String, String> {
            String::from_utf8(bytes.to_vec()).map_err(|e| e.to_string())
        }
    }

    let mut lot = ParkingLot::with_codec(
        InMemorySnapshotStore::new(),
        ParkingPolicy::sixty_seconds(),
        Utf8Codec,
    );
    lot.insert("k", "hello".to_string()).unwrap();
    assert!(lot.park("k").unwrap());
    assert_eq!(
        lot.with("k", |s| s.clone()).unwrap().as_deref(),
        Some("hello")
    );
}

#[test]
fn park_idle_at_continues_after_store_error() {
    #[derive(Default)]
    struct FailKeyStore {
        inner: InMemorySnapshotStore,
        fail_key: &'static str,
    }

    impl SnapshotStore for FailKeyStore {
        fn store(&mut self, key: &str, bytes: &[u8]) -> io::Result<()> {
            if key == self.fail_key {
                return Err(io::Error::other("injected store error"));
            }
            self.inner.store(key, bytes)
        }
        fn load(&mut self, key: &str) -> io::Result<Option<Vec<u8>>> {
            self.inner.load(key)
        }
        fn remove(&mut self, key: &str) -> io::Result<()> {
            self.inner.remove(key)
        }
    }

    let store = FailKeyStore {
        inner: InMemorySnapshotStore::new(),
        fail_key: "b",
    };
    let mut lot = ParkingLot::new(store, ParkingPolicy::idle_after(Duration::from_millis(10)));
    for key in ["a", "b", "c"] {
        lot.insert(key, vec![1_u8, 2, 3]).unwrap();
    }
    let err = lot
        .park_idle_at(Instant::now() + Duration::from_secs(1))
        .unwrap_err();
    assert!(matches!(err, starstash::ParkingError::Store(_)));
    assert_eq!(lot.parked_count(), 2);
    assert_eq!(lot.live_count(), 1);
    assert!(lot.is_parked("a"));
    assert!(!lot.is_parked("b"));
    assert!(lot.is_parked("c"));
}

#[test]
fn missing_snapshot_returns_dedicated_error_variant() {
    #[derive(Default)]
    struct EmptyLoadStore;

    impl SnapshotStore for EmptyLoadStore {
        fn store(&mut self, _key: &str, _bytes: &[u8]) -> io::Result<()> {
            Ok(())
        }
        fn load(&mut self, _key: &str) -> io::Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn remove(&mut self, _key: &str) -> io::Result<()> {
            Ok(())
        }
    }

    let mut lot = ParkingLot::new(EmptyLoadStore, ParkingPolicy::sixty_seconds());
    lot.insert("gone", vec![1_u8]).unwrap();
    assert!(lot.park("gone").unwrap());
    let err = lot.with("gone", |v| v.len()).unwrap_err();
    assert!(matches!(err, starstash::ParkingError::MissingSnapshot(k) if k == "gone"));
}

#[test]
fn counters_stay_consistent_across_lifecycle() {
    let mut lot = ParkingLot::new(InMemorySnapshotStore::new(), ParkingPolicy::sixty_seconds());
    lot.insert("a", vec![1_u8]).unwrap();
    lot.insert("a", vec![2_u8]).unwrap();
    lot.insert("b", vec![3_u8]).unwrap();
    assert_eq!((lot.live_count(), lot.parked_count()), (2, 0));
    lot.park("a").unwrap();
    assert_eq!((lot.live_count(), lot.parked_count()), (1, 1));
    // Re-inserting over a parked slot transitions it back to live.
    lot.insert("a", vec![4_u8]).unwrap();
    assert_eq!((lot.live_count(), lot.parked_count()), (2, 0));
    lot.park("b").unwrap();
    assert_eq!((lot.live_count(), lot.parked_count()), (1, 1));
    // Invalidating a parked slot drops it without touching live_count.
    assert!(lot.invalidate("b").unwrap());
    assert_eq!((lot.live_count(), lot.parked_count()), (1, 0));
    // Removing a live slot decrements live_count.
    assert!(lot.remove("a").unwrap());
    assert_eq!((lot.live_count(), lot.parked_count()), (0, 0));
}
