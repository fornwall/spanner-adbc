//! `AdbcDatabase*` entry points.

use std::mem::offset_of;
use std::sync::atomic::{AtomicPtr, Ordering};

use adbc_core::Driver;
use adbc_core::error::Result;
use adbc_core::options::OptionDatabase;

use super::abi::{AdbcDatabase, AdbcError, AdbcStatusCode};
use super::handle::{FfiHandle, Staged, with_state};
use crate::driver::{SpannerDatabase, SpannerDriver};
use crate::runtime::{SharedRuntime, new_runtime};

pub(super) const KIND: &str = "database";

pub(super) type State = Staged<OptionDatabase, SpannerDatabase>;

impl FfiHandle for AdbcDatabase {
    type State = State;
    const KIND: &'static str = KIND;
    const PRIVATE_DATA: usize = offset_of!(Self, private_data);
}

/// A driver on the one Tokio runtime that every database in the process shares.
///
/// A lock around the runtime could be held by another thread at a fork, and then the child could
/// never create a database. It replaces the runtime it inherits, whose threads only exist in the
/// parent.
fn shared_driver() -> Result<SpannerDriver> {
    static RUNTIME: AtomicPtr<SharedRuntime> = AtomicPtr::new(std::ptr::null_mut());

    let current = RUNTIME.load(Ordering::Acquire);
    // A runtime is never freed once it is in the static.
    let runtime = match unsafe { current.as_ref() } {
        Some(runtime) if !runtime.forked() => runtime,
        _ => {
            let new = Box::into_raw(Box::new(new_runtime()?));
            match RUNTIME.compare_exchange(current, new, Ordering::Release, Ordering::Acquire) {
                Ok(_) => unsafe { &*new },
                // Another thread of this process was first.
                Err(first) => {
                    drop(unsafe { Box::from_raw(new) });
                    unsafe { &*first }
                }
            }
        }
    };
    Ok(SpannerDriver {
        runtime: runtime.clone(),
    })
}

/// # Safety
/// `database` must be null or point to a valid `AdbcDatabase`.
pub(super) unsafe extern "C" fn database_init(
    database: *mut AdbcDatabase,
    error: *mut AdbcError,
) -> AdbcStatusCode {
    unsafe {
        with_state(database, error, |state| {
            let options = state.pending(KIND)?;
            let database = shared_driver()?.new_database_with_opts(options.to_vec())?;
            *state = State::Ready(database);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
