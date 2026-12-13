//! Parking lifecycle, idle-clock and snapshot cleanup regressions.

use serde::{Deserialize, Serialize};
use std::thread::sleep;
use std::time::Duration;

use starstash::{InMemorySnapshotStore, ParkingLot, ParkingPolicy};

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
        ParkingPolicy::idle_after(Duration::from_millis(20)),
    )
}

#[test]
fn park_idle_parks_slots_past_the_timeout() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    sleep(Duration::from_millis(40));
    assert_eq!(lot.park_idle().unwrap(), 1);
    assert!(lot.is_parked("p1"));
    assert_eq!(lot.parked_count(), 1);
}

#[test]
fn park_idle_leaves_recently_read_slots_live() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    sleep(Duration::from_millis(40));
    lot.with("p1", |_| ()).unwrap(); // fresh read
    assert_eq!(lot.park_idle().unwrap(), 0);
    assert!(!lot.is_parked("p1"));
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
fn insert_over_a_parked_slot_removes_its_snapshot() {
    use starstash::SnapshotStore;
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    assert!(lot.park("p1").unwrap());

    lot.insert("p1", projection()).unwrap();

    assert!(!lot.is_parked("p1"));
    assert!(lot.into_store().load("p1").unwrap().is_none());
}

#[test]
fn invalidate_forces_reload_without_unparking() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    lot.park("p1").unwrap();

    // A transcript write lands while the project is parked.
    lot.invalidate("p1");
    assert!(lot.is_parked("p1"), "invalidate must not unpark");

    // The next read reports "reload from source" instead of serving stale state.
    let stale = lot.with("p1", |_| "served from snapshot").unwrap();
    assert_eq!(stale, None);

    // Recompute and re-insert, then reads work again.
    lot.insert("p1", projection()).unwrap();
    let fresh = lot.with("p1", |value| value.title.clone()).unwrap();
    assert_eq!(fresh.as_deref(), Some("root"));
}

#[test]
fn remove_drops_slot_and_snapshot() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    lot.park("p1").unwrap();
    lot.remove("p1").unwrap();
    assert!(!lot.is_parked("p1"));
    assert_eq!(lot.parked_count(), 0);
    let gone = lot.with("p1", |_| ()).unwrap();
    assert_eq!(gone, None);
}

#[test]
fn note_write_keeps_idle_tracking_honest() {
    let mut lot = lot();
    lot.insert("p1", projection()).unwrap();
    sleep(Duration::from_millis(40));
    lot.note_write("p1");
    assert_eq!(
        lot.park_idle().unwrap(),
        1,
        "writes must not refresh read idleness"
    );
}

#[test]
fn unpark_removes_snapshot_and_preserves_parked_state_when_cleanup_fails() {
    use starstash::SnapshotStore;
    use std::sync::{Arc, Mutex};
    struct Store(Arc<Mutex<(Option<Vec<u8>>, bool)>>);
    impl SnapshotStore for Store {
        fn store(&mut self, _: &str, bytes: &[u8]) -> std::io::Result<()> {
            self.0.lock().unwrap().0 = Some(bytes.to_vec());
            Ok(())
        }
        fn load(&mut self, _: &str) -> std::io::Result<Option<Vec<u8>>> {
            Ok(self.0.lock().unwrap().0.clone())
        }
        fn remove(&mut self, _: &str) -> std::io::Result<()> {
            let mut state = self.0.lock().unwrap();
            if state.1 {
                return Err(std::io::Error::other("cleanup failed"));
            }
            state.0 = None;
            Ok(())
        }
    }
    let state = Arc::new(Mutex::new((None, true)));
    let mut lot = ParkingLot::new(Store(Arc::clone(&state)), ParkingPolicy::sixty_seconds());
    lot.insert("p1", projection()).unwrap();
    lot.park("p1").unwrap();
    assert!(lot.with("p1", |_| ()).is_err());
    assert!(lot.is_parked("p1"));
    assert!(state.lock().unwrap().0.is_some());
    state.lock().unwrap().1 = false;
    assert_eq!(
        lot.with("p1", |value| value.title.clone()).unwrap(),
        Some("root".into())
    );
    assert!(state.lock().unwrap().0.is_none());
}
