//! Keep idle, serializable state out of memory without losing it.
//!
//! After an idle timeout, serialize a value to a [`SnapshotStore`] and free it
//! from memory; rehydrate on the next read. Reads unpark a slot. Writes to a
//! parked slot do **not** force a rehydrate: they invalidate and drop the
//! snapshot so the next read reloads from the source of truth.
//!
//! This suits local-first desktop and GUI applications that keep several large
//! documents open: a bounded RAM footprint without paying a full reload on
//! every access.
//!
//! ```
//! # #[cfg(feature = "postcard")] {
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
//! # }
//! ```

#![forbid(unsafe_code)]

#[cfg(feature = "rusqlite")]
pub mod sqlite;
#[cfg(feature = "rusqlite")]
pub use sqlite::{SqliteSnapshotStore, SqliteStoreOptions};

use std::collections::HashMap;
use std::io;
use std::time::{Duration, Instant};

/// Errors produced by [`ParkingLot`].
#[derive(Debug, thiserror::Error)]
pub enum ParkingError {
    /// Snapshot store I/O failure.
    #[error("snapshot store I/O error: {0}")]
    Store(#[from] io::Error),
    /// Snapshot (de)serialization failed.
    #[error("snapshot codec error: {0}")]
    Codec(String),
    /// No snapshot exists in the store for a parked slot.
    #[error("missing snapshot for key {0}")]
    MissingSnapshot(String),
}

/// Serializes and deserializes parked values.
///
/// Implement this trait to use a custom format or layer compression (for
/// example `zstd` or `lz4`) on top of your preferred serializer.
pub trait Codec<T> {
    /// Encodes `value` into bytes for storage in a [`SnapshotStore`].
    fn encode(&self, value: &T) -> Result<Vec<u8>, String>;
    /// Decodes a value from bytes loaded from a [`SnapshotStore`].
    fn decode(&self, bytes: &[u8]) -> Result<T, String>;
}

/// Default [`Codec`] backed by [`postcard`] (Serde-based, compact varint encoding).
#[cfg(feature = "postcard")]
#[derive(Debug, Default, Clone, Copy)]
pub struct PostcardCodec;

#[cfg(feature = "postcard")]
impl<T> Codec<T> for PostcardCodec
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    fn encode(&self, value: &T) -> Result<Vec<u8>, String> {
        postcard::to_allocvec(value).map_err(|error| error.to_string())
    }

    fn decode(&self, bytes: &[u8]) -> Result<T, String> {
        postcard::from_bytes(bytes).map_err(|error| error.to_string())
    }
}

/// Tracks read/write activity for one parkable value.
#[derive(Debug, Clone)]
pub struct IdleClock {
    last_read: Instant,
    last_write: Instant,
}

impl IdleClock {
    /// Starts a clock stamped at the current instant.
    pub fn now() -> Self {
        Self::at(Instant::now())
    }

    /// Starts a clock stamped at `now` (useful for deterministic tests).
    pub fn at(now: Instant) -> Self {
        Self {
            last_read: now,
            last_write: now,
        }
    }

    /// Records a read at the current instant.
    pub fn note_read(&mut self) {
        self.last_read = Instant::now();
    }

    /// Records a write at the current instant.
    pub fn note_write(&mut self) {
        self.last_write = Instant::now();
    }

    /// Time since the last read.
    pub fn since_last_read(&self) -> Duration {
        self.since_last_read_at(Instant::now())
    }

    /// Time since the last read relative to `now`.
    pub fn since_last_read_at(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.last_read)
    }

    /// Time since the last write.
    pub fn since_last_write(&self) -> Duration {
        self.since_last_write_at(Instant::now())
    }

    /// Time since the last write relative to `now`.
    pub fn since_last_write_at(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.last_write)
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
        self.should_park_at(clock, Instant::now())
    }

    /// Whether the clock has been idle long enough to park at `now`.
    pub fn should_park_at(&self, clock: &IdleClock, now: Instant) -> bool {
        clock.since_last_read_at(now) >= self.idle_after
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
    Parked,
}

#[derive(Debug)]
struct Slot<T> {
    state: SlotState<T>,
    clock: IdleClock,
}

/// A set of parkable values keyed by string, backed by a [`SnapshotStore`] and [`Codec`].
#[cfg(feature = "postcard")]
pub struct ParkingLot<T, S: SnapshotStore, C = PostcardCodec> {
    store: S,
    codec: C,
    policy: ParkingPolicy,
    slots: HashMap<String, Slot<T>>,
    live_count: usize,
}

/// A set of parkable values keyed by string, backed by a [`SnapshotStore`] and [`Codec`].
#[cfg(not(feature = "postcard"))]
pub struct ParkingLot<T, S: SnapshotStore, C> {
    store: S,
    codec: C,
    policy: ParkingPolicy,
    slots: HashMap<String, Slot<T>>,
    live_count: usize,
}

#[cfg(feature = "postcard")]
impl<T, S: SnapshotStore> ParkingLot<T, S, PostcardCodec>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    /// Creates a lot over `store` with the given parking policy and [`PostcardCodec`].
    pub fn new(store: S, policy: ParkingPolicy) -> Self {
        Self::with_codec(store, policy, PostcardCodec)
    }
}

impl<T, S: SnapshotStore, C: Codec<T>> ParkingLot<T, S, C> {
    /// Creates a lot over `store` with a custom [`Codec`].
    pub fn with_codec(store: S, policy: ParkingPolicy, codec: C) -> Self {
        Self {
            store,
            codec,
            policy,
            slots: HashMap::new(),
            live_count: 0,
        }
    }

    /// Returns the active parking policy.
    pub fn policy(&self) -> ParkingPolicy {
        self.policy
    }

    /// Updates the parking policy for future idle checks.
    pub fn set_policy(&mut self, policy: ParkingPolicy) {
        self.policy = policy;
    }

    /// Total number of slots (live plus parked).
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// True if the lot contains no slots.
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// True if `key` is present (either live or parked).
    pub fn contains_key(&self, key: &str) -> bool {
        self.slots.contains_key(key)
    }

    /// Number of currently live (in-memory) slots.
    pub fn live_count(&self) -> usize {
        self.live_count
    }

    /// Number of currently parked slots.
    pub fn parked_count(&self) -> usize {
        self.slots.len().saturating_sub(self.live_count)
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
        let prev = self.slots.insert(
            key.to_string(),
            Slot {
                state: SlotState::Live(value),
                clock: IdleClock::now(),
            },
        );
        if !matches!(
            prev.as_ref().map(|slot| &slot.state),
            Some(SlotState::Live(_))
        ) {
            self.live_count += 1;
        }
        Ok(())
    }

    /// True if the key exists and is currently parked.
    pub fn is_parked(&self, key: &str) -> bool {
        matches!(
            self.slots.get(key).map(|slot| &slot.state),
            Some(SlotState::Parked)
        )
    }

    /// Reads a value through `f`, auto-unparking a parked snapshot first.
    ///
    /// Updates the slot's read clock. Returns `Ok(None)` when the key is absent
    /// (including after [`invalidate`](Self::invalidate)), so callers should
    /// reload from the source of truth.
    pub fn with<R>(
        &mut self,
        key: &str,
        f: impl FnOnce(&T) -> R,
    ) -> Result<Option<R>, ParkingError> {
        self.ensure_live(key)?;
        let Some(slot) = self.slots.get_mut(key) else {
            return Ok(None);
        };
        slot.clock.note_read();
        match &slot.state {
            SlotState::Live(value) => Ok(Some(f(value))),
            SlotState::Parked => unreachable!("slot was just transitioned to live"),
        }
    }

    /// Mutates a value through `f`, auto-unparking a parked snapshot first.
    ///
    /// Updates both read and write clocks so idle tracking stays accurate.
    /// Returns `Ok(None)` when the key is absent.
    pub fn with_mut<R>(
        &mut self,
        key: &str,
        f: impl FnOnce(&mut T) -> R,
    ) -> Result<Option<R>, ParkingError> {
        self.ensure_live(key)?;
        let Some(slot) = self.slots.get_mut(key) else {
            return Ok(None);
        };
        slot.clock.note_read();
        slot.clock.note_write();
        match &mut slot.state {
            SlotState::Live(value) => Ok(Some(f(value))),
            SlotState::Parked => unreachable!("slot was just transitioned to live"),
        }
    }

    fn ensure_live(&mut self, key: &str) -> Result<(), ParkingError> {
        let is_parked = matches!(
            self.slots.get(key).map(|slot| &slot.state),
            Some(SlotState::Parked)
        );
        if !is_parked {
            return Ok(());
        }
        let bytes = self
            .store
            .load(key)?
            .ok_or_else(|| ParkingError::MissingSnapshot(key.to_string()))?;
        let value = self.codec.decode(&bytes).map_err(ParkingError::Codec)?;
        self.store.remove(key)?;
        if let Some(slot) = self.slots.get_mut(key) {
            if matches!(slot.state, SlotState::Parked) {
                self.live_count += 1;
            }
            slot.state = SlotState::Live(value);
        }
        Ok(())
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
        let bytes = self.codec.encode(value).map_err(ParkingError::Codec)?;
        self.store.store(key, &bytes)?;
        slot.state = SlotState::Parked;
        self.live_count = self.live_count.saturating_sub(1);
        Ok(true)
    }

    /// Parks every slot idle long enough per the policy. Returns how many parked.
    pub fn park_idle(&mut self) -> Result<usize, ParkingError> {
        self.park_idle_at(Instant::now())
    }

    /// Parks every slot idle long enough per the policy as of `now`.
    ///
    /// Continues attempting to park remaining idle slots if one fails, returning
    /// the first error encountered after all idle slots have been processed.
    ///
    /// Useful for deterministic tests without sleeping.
    pub fn park_idle_at(&mut self, now: Instant) -> Result<usize, ParkingError> {
        let keys: Vec<String> = self
            .slots
            .iter()
            .filter(|(_, slot)| {
                matches!(slot.state, SlotState::Live(_))
                    && self.policy.should_park_at(&slot.clock, now)
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut parked = 0;
        let mut first_error = None;
        for key in keys {
            match self.park(&key) {
                Ok(true) => parked += 1,
                Ok(false) => {}
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(parked),
        }
    }

    /// Invalidates a parked snapshot without unparking it.
    ///
    /// Removes the snapshot from the store first; if that succeeds, the parked
    /// slot is removed from the lot so the next read sees `Ok(None)` and reloads
    /// from the source of truth. For a live slot, notes a write and returns
    /// `Ok(false)`. Returns `Ok(true)` if a parked snapshot was invalidated.
    pub fn invalidate(&mut self, key: &str) -> Result<bool, ParkingError> {
        if self.is_parked(key) {
            self.store.remove(key)?;
            self.slots.remove(key);
            return Ok(true);
        }
        if let Some(slot) = self.slots.get_mut(key) {
            slot.clock.note_write();
        }
        Ok(false)
    }

    /// Notes a write on a slot (keeps idle tracking honest for live slots).
    pub fn note_write(&mut self, key: &str) {
        if let Some(slot) = self.slots.get_mut(key) {
            slot.clock.note_write();
        }
    }

    /// Removes a slot and, if parked, its snapshot.
    ///
    /// For parked slots, removes the snapshot from the store before dropping
    /// the slot so an I/O failure leaves state consistent. Live slots skip
    /// store I/O. Returns `Ok(true)` if a slot was removed.
    pub fn remove(&mut self, key: &str) -> Result<bool, ParkingError> {
        if self.is_parked(key) {
            self.store.remove(key)?;
        }
        match self.slots.remove(key) {
            Some(slot) => {
                if matches!(slot.state, SlotState::Live(_)) {
                    self.live_count = self.live_count.saturating_sub(1);
                }
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Consumes the lot, returning the store (for tests and teardown).
    pub fn into_store(self) -> S {
        self.store
    }
}
