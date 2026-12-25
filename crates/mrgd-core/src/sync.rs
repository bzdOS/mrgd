// START_AI_HEADER
// MODULE: crates/mrgd-core/src/sync.rs
// PURPOSE: The locks of this tree. A panic while one is held is not handed on to
//          everybody who locks it later: the next one takes the data as it is.
// INTENT: One type in place of a recovery at every lock site. The signatures are
//         those of std::sync, so a call site changes only its import; the result
//         is always Ok. A test in tests/all keeps std's locks out of the tree.
// DEPENDENCIES: std::sync
// PUBLIC_API: Mutex, RwLock
// END_AI_HEADER

use std::sync::{LockResult, MutexGuard, PoisonError, RwLockReadGuard, RwLockWriteGuard};
use std::sync::{TryLockError, TryLockResult};

fn recover<G>(taken: Result<G, PoisonError<G>>, clear: impl FnOnce()) -> G {
    taken.unwrap_or_else(|poisoned| {
        eprintln!("mrgd: a lock was held by a panicking thread; taken over as it is");
        clear();
        poisoned.into_inner()
    })
}

fn try_recover<G>(taken: TryLockResult<G>, clear: impl FnOnce()) -> TryLockResult<G> {
    match taken {
        Err(TryLockError::Poisoned(p)) => Ok(recover(Err(p), clear)),
        other => other,
    }
}

#[derive(Debug, Default)]
pub struct Mutex<T: ?Sized>(std::sync::Mutex<T>);

impl<T> Mutex<T> {
    pub const fn new(value: T) -> Self {
        Self(std::sync::Mutex::new(value))
    }
}

impl<T: ?Sized> Mutex<T> {
    pub fn into_inner(self) -> LockResult<T>
    where
        T: Sized,
    {
        Ok(self.0.into_inner().unwrap_or_else(PoisonError::into_inner))
    }

    pub fn get_mut(&mut self) -> LockResult<&mut T> {
        Ok(self.0.get_mut().unwrap_or_else(PoisonError::into_inner))
    }

    /// True from a panic under the lock until the next one takes it.
    pub fn is_poisoned(&self) -> bool {
        self.0.is_poisoned()
    }

    pub fn lock(&self) -> LockResult<MutexGuard<'_, T>> {
        Ok(recover(self.0.lock(), || self.0.clear_poison()))
    }

    pub fn try_lock(&self) -> TryLockResult<MutexGuard<'_, T>> {
        try_recover(self.0.try_lock(), || self.0.clear_poison())
    }
}

#[derive(Debug, Default)]
pub struct RwLock<T: ?Sized>(std::sync::RwLock<T>);

impl<T> RwLock<T> {
    pub const fn new(value: T) -> Self {
        Self(std::sync::RwLock::new(value))
    }
}

impl<T: ?Sized> RwLock<T> {
    pub fn read(&self) -> LockResult<RwLockReadGuard<'_, T>> {
        Ok(recover(self.0.read(), || self.0.clear_poison()))
    }

    pub fn write(&self) -> LockResult<RwLockWriteGuard<'_, T>> {
        Ok(recover(self.0.write(), || self.0.clear_poison()))
    }

    pub fn try_read(&self) -> TryLockResult<RwLockReadGuard<'_, T>> {
        try_recover(self.0.try_read(), || self.0.clear_poison())
    }

    pub fn try_write(&self) -> TryLockResult<RwLockWriteGuard<'_, T>> {
        try_recover(self.0.try_write(), || self.0.clear_poison())
    }
}
