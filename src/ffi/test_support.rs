//! Helpers shared by the C ABI unit tests.

use super::abi::{ADBC_STATUS_OK, AdbcError, AdbcStatusCode};

/// A zeroed `AdbcError` as a 1.1.0 caller passes it, with the sentinel `vendor_code`.
pub(super) fn zeroed_error() -> AdbcError {
    AdbcError::default()
}

/// A zero-initialized ABI struct, as `New` expects and `Release` leaves behind.
pub(super) fn zeroed<T>() -> T {
    unsafe { std::mem::zeroed() }
}

/// Run the error's release callback, if set.
pub(super) fn release_error(error: &mut AdbcError) {
    if let Some(release) = error.release {
        unsafe { release(&raw mut *error) };
    }
}

/// The error's message, if set.
pub(super) fn error_message(error: &AdbcError) -> Option<String> {
    if error.message.is_null() {
        return None;
    }
    let message = unsafe { std::ffi::CStr::from_ptr(error.message) };
    Some(message.to_string_lossy().into_owned())
}

/// Null for any pointer argument; `*mut T` coerces to `*const T`.
pub(super) fn null<T>() -> *mut T {
    std::ptr::null_mut()
}

/// The status and message with which an entry point fails.
pub(super) type Refusal = (AdbcStatusCode, String);

/// The outcome of a call that fails with this status and message.
pub(super) fn refused(status: AdbcStatusCode, message: &str) -> Result<(), Refusal> {
    Err((status, message.to_owned()))
}

/// Run `entry_point` with a new error struct, which it must fill if it fails.
#[track_caller]
pub(super) fn checked(
    entry_point: impl FnOnce(*mut AdbcError) -> AdbcStatusCode,
) -> Result<(), Refusal> {
    let mut error = zeroed_error();
    let status = entry_point(&raw mut error);
    let message = error_message(&error);
    release_error(&mut error);
    assert_eq!(message.is_none(), status == ADBC_STATUS_OK);
    message.map_or(Ok(()), |message| Err((status, message)))
}

/// Calls an entry point with these arguments and an error struct. See [`checked`].
macro_rules! call {
    ($entry_point:expr $(, $argument:expr)* $(,)?) => {
        $crate::ffi::test_support::checked(|error| unsafe { $entry_point($($argument,)* error) })
    };
}
pub(super) use call;

/// A panic payload whose destructor panics with another `PanicOnDrop`.
pub(super) struct PanicOnDrop;

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        std::panic::panic_any(Self);
    }
}
