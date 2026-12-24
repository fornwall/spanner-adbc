//! The object behind each handle's `private_data`, and how entry points reach it.
//!
//! `private_data` owns a reference to an [`Exported`], and every call takes another, so a
//! `Release` that overlaps other calls leaves the object to the last of them. Calls serialize on
//! the state mutex, and a panic poisons every state the panicking call locked. [`cancel`] avoids
//! that lock so it can interrupt a blocked call.

use std::ffi::c_void;
use std::sync::atomic::{AtomicPtr, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use adbc_core::CancelHandle;
use adbc_core::error::{Error, Result, Status};
use adbc_core::options::OptionValue;

use super::abi::{ADBC_STATUS_OK, AdbcError, AdbcStatusCode};
use super::error::export_error;
use super::guard::{catch, missing_argument};
use crate::error::{err, invalid_state};
use crate::runtime::forked_err;

/// An ABI handle struct: `AdbcDatabase`, `AdbcConnection` or `AdbcStatement`.
pub(super) trait FfiHandle {
    /// What lives behind `private_data`.
    type State: Send;
    /// The object's name in diagnostics: "database", "connection" or "statement".
    const KIND: &'static str;
    /// The `private_data` field, as a raw place because calls on a handle can overlap.
    fn private_data(handle: *mut Self) -> *mut *mut c_void;
}

/// A database or connection before or after `Init`. ADBC splits construction across
/// `New`/`SetOption`/`Init`, while the driver's constructors take all options at once.
pub(crate) enum Staged<K, S> {
    /// Options set before `Init`, ordered by each key's latest set: a URI expands into individual
    /// options, so an endpoint set after it must override it, even if also set before.
    Pending(Vec<(K, OptionValue)>),
    Ready(S),
}

/// The state `New` installs.
impl<K, S> Default for Staged<K, S> {
    fn default() -> Self {
        Self::Pending(Vec::new())
    }
}

impl<K, S> Staged<K, S> {
    /// The initialized state, or `InvalidState` before `Init`.
    pub(crate) fn ready(&mut self, kind: &str) -> Result<&mut S> {
        match self {
            Self::Ready(state) => Ok(state),
            Self::Pending(_) => Err(uninitialized(kind)),
        }
    }

    /// The buffered options, or `InvalidState` after `Init`. `Init` clones them rather than taking
    /// them, so a failed `Init` can be retried.
    pub(crate) fn pending(&self, kind: &str) -> Result<&[(K, OptionValue)]> {
        match self {
            Self::Pending(options) => Ok(options),
            Self::Ready(_) => Err(invalid_state(format!("{kind} is already initialized"))),
        }
    }
}

/// What a handle's `private_data` points to, shared by the threads using the handle.
pub(super) struct Exported<H: FfiHandle> {
    /// Set once the state is initialized. Kept outside `state` so [`cancel`] works while another
    /// call holds the state lock.
    cancel: OnceLock<Box<dyn CancelHandle>>,
    /// Locked by every call except [`cancel`].
    state: Mutex<H::State>,
    /// The process that created the handle. A thread that only exists there may hold any lock
    /// behind it, so a forked child refuses calls on the handle and releases it without a drop.
    pid: u32,
}

// Raw pointers bypass `Send`/`Sync` checks at call sites. Fail to compile if a new field makes
// sharing a handle between threads unsound.
fn _exported_is_shareable<H: FfiHandle>(exported: &Exported<H>) -> &(dyn Send + Sync) {
    exported
}

impl<H: FfiHandle> Exported<H> {
    pub(super) fn new(state: H::State) -> Self {
        Self {
            cancel: OnceLock::new(),
            state: Mutex::new(state),
            pid: std::process::id(),
        }
    }

    /// Install the cancel handle of a newly initialized state, which happens at most once.
    pub(super) fn install_cancel_handle(&self, cancel: Box<dyn CancelHandle>) {
        let _ = self.cancel.set(cancel);
    }

    /// Lock the state, refusing one poisoned by a panic, including one in another handle's call
    /// that borrowed it: `AdbcConnectionInit` borrows its database and `AdbcStatementNew` its
    /// connection.
    pub(super) fn lock(&self) -> Result<MutexGuard<'_, H::State>> {
        self.state.lock().map_err(|_| poisoned(H::KIND))
    }
}

/// A handle's `private_data`, locked while a call reads or replaces it.
///
/// adbc.h lets `Cancel` and the option getters overlap any other call, including `Release`, so
/// reading the pointer and taking a reference to the object must be one step.
struct Slot<'a, H: FfiHandle> {
    field: &'a AtomicPtr<Exported<H>>,
    /// Null in an empty handle, otherwise from [`Arc::into_raw`], or odd if a thread of the parent
    /// had locked the handle at a fork.
    object: *const Exported<H>,
    /// The current process.
    pid: u32,
}

impl<H: FfiHandle> Slot<'_, H> {
    /// Lock the handle's field, or return `None` for a null handle.
    ///
    /// # Safety
    /// `handle` must be null or point to a valid ABI struct that outlives the lock.
    unsafe fn lock(handle: *mut H) -> Option<Self> {
        if handle.is_null() {
            return None;
        }
        let field = unsafe { AtomicPtr::from_ptr(H::private_data(handle).cast()) };
        let pid = std::process::id();
        // Odd, unlike any object's address, and different in a forked child, which must not wait for
        // a thread of its parent.
        let locked = std::ptr::without_provenance_mut(((pid as usize) << 1) | 1);
        loop {
            let object = field.swap(locked, Ordering::Acquire);
            if object != locked {
                return Some(Self { field, object, pid });
            }
            std::thread::yield_now();
        }
    }

    /// Whether this process inherited the handle through a fork.
    fn forked(&self) -> bool {
        self.object.addr() % 2 == 1
            || unsafe { self.object.as_ref() }.is_some_and(|object| object.pid != self.pid)
    }
}

impl<H: FfiHandle> Drop for Slot<'_, H> {
    fn drop(&mut self) {
        self.field.store(self.object.cast_mut(), Ordering::Release);
    }
}

/// For a null slot, a pending state or a missing cancel handle.
#[cold]
#[inline(never)]
fn uninitialized(kind: &str) -> Error {
    invalid_state(format!("{kind} is uninitialized or already released"))
}

#[cold]
#[inline(never)]
fn poisoned(kind: &str) -> Error {
    err(
        format!("{kind} is unusable after an earlier panic in the driver"),
        Status::Internal,
    )
}

/// A reference to the object behind `handle`, or `InvalidState` if it has none or was inherited
/// through a fork.
///
/// # Safety
/// `handle` must be null or point to a valid ABI struct.
pub(super) unsafe fn object<H: FfiHandle>(handle: *mut H) -> Result<Arc<Exported<H>>> {
    let slot = unsafe { Slot::lock(handle) }
        .filter(|slot| !slot.object.is_null())
        .ok_or_else(|| uninitialized(H::KIND))?;
    if slot.forked() {
        return Err(forked_err());
    }
    // The handle keeps its own reference; this adds one.
    Ok(unsafe {
        Arc::increment_strong_count(slot.object);
        Arc::from_raw(slot.object)
    })
}

/// Lock a handle that `New` may populate. A populated one is refused, as overwriting it would leak
/// its object; ADBC requires a zero-initialized struct.
///
/// # Safety
/// `handle` must be null or point to a valid ABI struct that outlives the lock.
unsafe fn lock_empty<'a, H: FfiHandle>(handle: *mut H) -> Result<Slot<'a, H>> {
    let slot = unsafe { Slot::lock(handle) }.ok_or_else(|| missing_argument(H::KIND))?;
    if !slot.object.is_null() {
        return Err(invalid_state(format!(
            "{} already holds a driver object; release it before creating another, and pass a \
             zero-initialized struct to a first one",
            H::KIND
        )));
    }
    Ok(slot)
}

/// Refuse a handle that [`populate`] would, before creating an object for it.
///
/// # Safety
/// `handle` must be null or point to a valid ABI struct.
pub(super) unsafe fn require_empty<H: FfiHandle>(handle: *mut H) -> Result<()> {
    unsafe { lock_empty(handle) }.map(drop)
}

/// Give an empty handle its object.
///
/// # Safety
/// `handle` must be null or point to a valid ABI struct.
pub(super) unsafe fn populate<H: FfiHandle>(handle: *mut H, object: Exported<H>) -> Result<()> {
    let mut slot = unsafe { lock_empty(handle) }?;
    slot.object = Arc::into_raw(Arc::new(object));
    Ok(())
}

/// Run `f` against the state behind `handle`, containing panics and reporting errors through
/// `error`.
///
/// # Safety
/// `handle` must be null or point to a valid ABI struct.
pub(super) unsafe fn with_state<H, F>(handle: *mut H, error: *mut AdbcError, f: F) -> AdbcStatusCode
where
    H: FfiHandle,
    F: FnOnce(&mut H::State) -> Result<()>,
{
    let outcome = catch(|| {
        let object = unsafe { object(handle) }?;
        // The guard must unwind before `catch` handles a panic so the mutex records poisoning.
        let mut state = object.lock()?;
        f(&mut state)
    });
    unsafe { finish(outcome, error) }
}

/// Every `*Cancel`. Avoids the state lock so a blocked call can be cancelled, even after a panic
/// poisoned the state. Before `Init` there is no cancel handle (`InvalidState`); with nothing in
/// flight it returns OK (see `SlotCancelHandle`).
///
/// # Safety
/// `handle` must be null or point to a valid ABI struct.
pub(super) unsafe extern "C" fn cancel<H: FfiHandle>(
    handle: *mut H,
    error: *mut AdbcError,
) -> AdbcStatusCode {
    let outcome = catch(|| match unsafe { object(handle) }?.cancel.get() {
        Some(cancel) => cancel.try_cancel(),
        None => Err(uninitialized(H::KIND)),
    });
    unsafe { finish(outcome, error) }
}

/// `AdbcDatabaseNew`/`AdbcConnectionNew`. Statements have no `Init` and are built by
/// [`super::statement::statement_new`] instead.
///
/// # Safety
/// `handle` must be null or point to a valid ABI struct.
// Guard-exempt: relies on the `Staged` default allocating nothing; allocation failure for
// `Exported` aborts rather than panics.
pub(super) unsafe extern "C" fn new_handle<H: FfiHandle>(
    handle: *mut H,
    error: *mut AdbcError,
) -> AdbcStatusCode
where
    H::State: Default,
{
    let outcome = unsafe { populate(handle, Exported::new(H::State::default())) };
    unsafe { finish(outcome, error) }
}

/// Every `*Release`. Empties the handle, so a second release is an error instead of a double free.
/// Calls still running on other threads keep the object until they return.
///
/// # Safety
/// `handle` must be null or point to a valid ABI struct.
pub(super) unsafe extern "C" fn release_handle<H: FfiHandle>(
    handle: *mut H,
    error: *mut AdbcError,
) -> AdbcStatusCode {
    let outcome = catch(|| {
        let mut slot = unsafe { Slot::lock(handle) }.ok_or_else(|| missing_argument(H::KIND))?;
        let forked = slot.forked();
        let object = std::mem::replace(&mut slot.object, std::ptr::null());
        // Unlock before dropping driver state, which runs arbitrary code such as closing clients.
        drop(slot);
        if object.is_null() {
            return Err(uninitialized(H::KIND));
        }
        if !forked {
            drop(unsafe { Arc::from_raw(object) });
        }
        Ok(())
    });
    unsafe { finish(outcome, error) }
}

/// Convert a driver result into a status code, exporting the error when there is one.
///
/// # Safety
/// `error` must be null or point to an `AdbcError` that [`export_error`] accepts.
pub(crate) unsafe fn finish(result: Result<()>, error: *mut AdbcError) -> AdbcStatusCode {
    match result {
        Ok(()) => ADBC_STATUS_OK,
        Err(failure) => {
            let status = AdbcStatusCode::from(failure.status);
            unsafe { export_error(error, failure) };
            status
        }
    }
}

#[cfg(test)]
mod tests;
