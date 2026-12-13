//! Keep idle, serializable state out of memory without losing it.
//!
//! After an idle timeout, serialize a value to a [`SnapshotStore`] and free it
//! from memory; rehydrate on the next read. Reads unpark a slot. Writes to a
//! parked slot do **not** force a rehydrate: they invalidate the snapshot so
//! the next read reloads from the source of truth.
//!
//! This suits local-first desktop and GUI applications that keep several large
//! documents open: a bounded RAM footprint without paying a full reload on
//! every access.
//!
//! ```
//! use std::time::Duration;
//! use starstash::{InMemorySnapshotStore, ParkingLot, ParkingPolicy};
//!
//! let mut lot = ParkingLot::new(
//!     InMemorySnapshotStore::new(),
//!     ParkingPolicy::idle_after(Duration::from_millis(20)),
//! );
//! lot.insert("project-1", vec![1_u8, 2, 3]).unwrap();
//!
//! // The maintenance tick parks the slot and drops the live value.
//! assert!(lot.park("project-1").unwrap());
//!
//! // The next read restores it transparently.
//! assert_eq!(lot.with("project-1", |items| items.len()).unwrap(), Some(3));
//! ```

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io;
use std::time::{Duration, Instant};

use serde::{de::DeserializeOwned, Serialize};

/// Errors produced by [`ParkingLot`].
#[derive(Debug, thiserror::Error)]
pub enum ParkingError {
    /// Snapshot store I/O failure.
    #[error("snapshot store I/O error: {0}")]
    Store(#[from] io::Error),
    /// Snapshot (de)serialization failed.
    #[error("snapshot codec error: {0}")]
    Codec(String),
}

/// Tracks read/write activity for one parkable value.
#[derive(Debug, Clone)]
pub struct IdleClock {
    last_read: Instant,
    last_write: Instant,
}

impl IdleClock {
    /// Starts a clock stamped at creation.
    pub fn now() -> Self {
        Self {
            last_read: Instant::now(),
            last_write: Instant::now(),
        }
    }

    /// Records a read.
    pub fn note_read(&mut self) {
        self.last_read = Instant::now();
    }

    /// Records a write.
    pub fn note_write(&mut self) {
        self.last_write = Instant::now();
    }

    /// Time since the last read.
    pub fn since_last_read(&self) -> Duration {
        self.last_read.elapsed()
    }

    /// Time since the last write.
    pub fn since_last_write(&self) -> Duration {
        self.last_write.elapsed()
    }
}

/// When to park a slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParkingPolicy {
    /// Park after this long without a read.
    pub idle_after: Duration,
}

impl ParkingPolicy {
    /// Policy that parks after 60 seconds without a read.
    pub fn sixty_seconds() -> Self {
        Self {
            idle_after: Duration::from_secs(60),
        }
    }

    /// Policy with a custom timeout.
    pub fn idle_after(idle_after: Duration) -> Self {
        Self { idle_after }
    }

    /// Whether the clock has been idle long enough to park.
    pub fn should_park(&self, clock: &IdleClock) -> bool {
        clock.since_last_read() >= self.idle_after
    }
}

/// Where parked snapshots live.
///
/// Implementations should encrypt at rest: snapshots can contain private user
/// data, and a plaintext copy would defeat the point of parking it out of
/// memory. Use a store backed by encrypted files or an encrypted database.
pub trait SnapshotStore {
    /// Persists a snapshot, replacing any previous one for `key`.
    fn store(&mut self, key: &str, bytes: &[u8]) -> io::Result<()>;
    /// Loads a snapshot, or `None` if the key has none.
    fn load(&mut self, key: &str) -> io::Result<Option<Vec<u8>>>;
    /// Removes a snapshot.
    fn remove(&mut self, key: &str) -> io::Result<()>;
}

/// In-memory store for tests and as a reference implementation.
/// Never use this as an app store: it keeps everything in RAM.
#[derive(Default)]
pub struct InMemorySnapshotStore {
    blobs: HashMap<String, Vec<u8>>,
}

impl InMemorySnapshotStore {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

impl SnapshotStore for InMemorySnapshotStore {
    fn store(&mut self, key: &str, bytes: &[u8]) -> io::Result<()> {
        self.blobs.insert(key.to_string(), bytes.to_vec());
        Ok(())
    }

    fn load(&mut self, key: &str) -> io::Result<Option<Vec<u8>>> {
        Ok(self.blobs.get(key).cloned())
    }

    fn remove(&mut self, key: &str) -> io::Result<()> {
        self.blobs.remove(key);
        Ok(())
    }
}

#[derive(Debug)]
enum SlotState<T> {
    Live(T),
    Parked { snapshot_valid: bool },
}

#[derive(Debug)]
struct Slot<T> {
    state: SlotState<T>,
    clock: IdleClock,
}

/// A set of parkable values keyed by string, backed by a snapshot store.
pub struct ParkingLot<T, S: SnapshotStore> {
    store: S,
    policy: ParkingPolicy,
    slots: HashMap<String, Slot<T>>,
}

impl<T, S: SnapshotStore> ParkingLot<T, S>
where
    T: Serialize + DeserializeOwned,
{
    /// Creates a lot over `store` with the given parking policy.
    pub fn new(store: S, policy: ParkingPolicy) -> Self {
        Self {
            store,
            policy,
            slots: HashMap::new(),
        }
    }

    /// Inserts a live value, replacing any previous slot.
    ///
    /// A parked slot's snapshot is removed first: once the slot is live nothing else refers to
    /// that snapshot, so leaving it would keep a stale copy of the value in the store. If the
    /// store cannot remove it, the slot stays parked and the error is returned.
    pub fn insert(&mut self, key: &str, value: T) -> Result<(), ParkingError> {
        if self.is_parked(key) {
            self.store.remove(key)?;
        }
        self.slots.insert(
            key.to_string(),
            Slot {
                state: SlotState::Live(value),
                clock: IdleClock::now(),
            },
        );
        Ok(())
    }

    /// True if the key exists and is currently parked.
    pub fn is_parked(&self, key: &str) -> bool {
        matches!(
            self.slots.get(key).map(|slot| &slot.state),
            Some(SlotState::Parked { .. })
        )
    }

    /// Number of parked slots.
    pub fn parked_count(&self) -> usize {
        self.slots
            .values()
            .filter(|slot| matches!(slot.state, SlotState::Parked { .. }))
            .count()
    }

    /// Reads a value through `f`, auto-unparking a valid parked snapshot first.
    ///
    /// Returns `Ok(None)` when the key is absent or its snapshot was
    /// invalidated, so callers should reload from the source of truth.
    pub fn with<R>(
        &mut self,
        key: &str,
        f: impl FnOnce(&mut T) -> R,
    ) -> Result<Option<R>, ParkingError> {
        let Some(slot) = self.slots.get_mut(key) else {
            return Ok(None);
        };
        match &mut slot.state {
            SlotState::Live(value) => {
                slot.clock.note_read();
                Ok(Some(f(value)))
            }
            SlotState::Parked { snapshot_valid } => {
                if !*snapshot_valid {
                    return Ok(None);
                }
                let bytes = self.store.load(key)?.ok_or_else(|| {
                    ParkingError::Codec(format!("missing snapshot for key {key}"))
                })?;
                let value: T = bincode::deserialize(&bytes)
                    .map_err(|error| ParkingError::Codec(error.to_string()))?;
                self.store.remove(key)?;
                slot.clock.note_read();
                slot.state = SlotState::Live(value);
                match &mut slot.state {
                    SlotState::Live(value) => Ok(Some(f(value))),
                    SlotState::Parked { .. } => {
                        unreachable!("slot was just transitioned to live")
                    }
                }
            }
        }
    }

    /// Parks one slot immediately, serializing its live value.
    ///
    /// Returns `Ok(false)` if the key is absent or already parked.
    pub fn park(&mut self, key: &str) -> Result<bool, ParkingError> {
        let Some(slot) = self.slots.get_mut(key) else {
            return Ok(false);
        };
        let SlotState::Live(value) = &slot.state else {
            return Ok(false);
        };
        let bytes =
            bincode::serialize(value).map_err(|error| ParkingError::Codec(error.to_string()))?;
        self.store.store(key, &bytes)?;
        slot.state = SlotState::Parked {
            snapshot_valid: true,
        };
        Ok(true)
    }

    /// Parks every slot idle long enough per the policy. Returns how many parked.
    pub fn park_idle(&mut self) -> Result<usize, ParkingError> {
        let keys: Vec<String> = self
            .slots
            .iter()
            .filter(|(_, slot)| {
                matches!(slot.state, SlotState::Live(_)) && self.policy.should_park(&slot.clock)
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut parked = 0;
        for key in keys {
            if self.park(&key)? {
                parked += 1;
            }
        }
        Ok(parked)
    }

    /// Marks a parked snapshot stale: the next read must reload from source.
    ///
    /// Does **not** unpark. This is the write-while-parked path: the write
    /// lands in the source of truth, the derived snapshot stops being valid,
    /// and the next read reloads instead of serving stale state.
    pub fn invalidate(&mut self, key: &str) {
        if let Some(slot) = self.slots.get_mut(key) {
            if let SlotState::Parked { snapshot_valid } = &mut slot.state {
                *snapshot_valid = false;
                let _ = self.store.remove(key);
            }
            slot.clock.note_write();
        }
    }

    /// Notes a write on a slot (keeps idle tracking honest for live slots).
    pub fn note_write(&mut self, key: &str) {
        if let Some(slot) = self.slots.get_mut(key) {
            slot.clock.note_write();
        }
    }

    /// Removes a slot and its snapshot.
    pub fn remove(&mut self, key: &str) -> Result<(), ParkingError> {
        self.slots.remove(key);
        self.store.remove(key)?;
        Ok(())
    }

    /// Consumes the lot, returning the store (for tests and teardown).
    pub fn into_store(self) -> S {
        self.store
    }
}
