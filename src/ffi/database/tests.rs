use std::ffi::CString;
use std::time::{Duration, Instant};

use adbc_core::constants::ADBC_OPTION_URI as URI;

use super::*;
use crate::ffi::abi::{
    ADBC_STATUS_INVALID_ARGUMENT, ADBC_STATUS_INVALID_STATE, ADBC_STATUS_NOT_FOUND,
    ADBC_STATUS_NOT_IMPLEMENTED, ADBC_STATUS_TIMEOUT, AdbcConnection,
};
use crate::ffi::connection::connection_init;
use crate::ffi::handle::{new_handle, release_handle};
use crate::ffi::options::{get_option_string, set_option_int, set_option_string};
use crate::ffi::test_support::{Refusal, call, zeroed};
use crate::mock_server::DATABASE_URI;
use crate::{OPTION_EMULATOR, OPTION_ENDPOINT, OPTION_RPC_TIMEOUT_CONNECT};

/// Releases the database at the end of its test.
struct Database(AdbcDatabase);

impl Drop for Database {
    fn drop(&mut self) {
        call!(release_handle, &raw mut self.0).unwrap();
    }
}

impl Database {
    fn new(options: &[(&str, &str)]) -> Self {
        let mut database = Self(zeroed());
        call!(new_handle, &raw mut database.0).unwrap();
        for (key, value) in options {
            database.set(key, value);
        }
        database
    }

    /// Nothing listens on its endpoint. `Init` makes no network calls.
    fn initialized() -> Self {
        let mut database = Self::new(&[
            (URI, DATABASE_URI),
            (OPTION_ENDPOINT, "http://127.0.0.1:1"),
            (OPTION_EMULATOR, "true"),
        ]);
        call!(database_init, &raw mut database.0).unwrap();
        database
    }

    fn set(&mut self, key: &str, value: &str) {
        let [key, value] = [key, value].map(|text| CString::new(text).unwrap());
        call!(
            set_option_string,
            &raw mut self.0,
            key.as_ptr(),
            value.as_ptr()
        )
        .unwrap();
    }

    fn get(&mut self, key: &str) -> std::result::Result<String, Refusal> {
        let key = CString::new(key).unwrap();
        let mut buffer = [0; 128];
        let mut length = buffer.len();
        let (value, len) = (buffer.as_mut_ptr(), &raw mut length);
        call!(get_option_string, &raw mut self.0, key.as_ptr(), value, len)?;
        let value = unsafe { std::ffi::CStr::from_ptr(value) };
        Ok(value.to_str().unwrap().to_owned())
    }
}

/// A URI sets several options, so the order matters.
#[test]
fn init_applies_each_option_when_it_was_last_set() {
    let uri = |endpoint| (URI, DATABASE_URI.replace("///", endpoint));
    let endpoint = |endpoint: &str| (OPTION_ENDPOINT, endpoint.to_owned());
    for (options, expected) in [
        ([endpoint("a"), uri("//b/"), endpoint("c")], "c"),
        ([uri("//a/"), endpoint("b"), uri("//c/")], "c"),
    ] {
        let options = options
            .each_ref()
            .map(|(key, value)| (*key, value.as_str()));
        let mut database = Database::new(&options);
        let (status, message) = database.get(OPTION_ENDPOINT).unwrap_err();
        assert_eq!(status, ADBC_STATUS_NOT_FOUND);
        assert!(message.ends_with("initialize it first"), "{message}");
        call!(database_init, &raw mut database.0).unwrap();
        assert_eq!(database.get(OPTION_ENDPOINT).unwrap(), expected);
    }
}

/// adbc.h prefers `SetOption` to refuse an unknown key, but only the initialized database knows
/// what it accepts.
#[test]
fn a_failed_init_names_the_option_and_can_be_repeated() {
    let init = |database: &mut Database| call!(database_init, &raw mut database.0);
    let mut database = Database::new(&[(URI, DATABASE_URI), (OPTION_ENDPOINT, "a")]);
    let emulator = CString::new(OPTION_EMULATOR).unwrap();
    call!(set_option_int, &raw mut database.0, emulator.as_ptr(), 1).unwrap();
    let (status, message) = init(&mut database).unwrap_err();
    assert_eq!(status, ADBC_STATUS_INVALID_ARGUMENT);
    assert!(message.contains(OPTION_EMULATOR), "{message}");
    assert!(message.ends_with("got the integer 1"), "{message}");

    database.set(OPTION_EMULATOR, "true");
    init(&mut database).unwrap();
    assert_eq!(database.get(OPTION_ENDPOINT).unwrap(), "a");
    let again = Err((
        ADBC_STATUS_INVALID_STATE,
        "database is already initialized".into(),
    ));
    assert_eq!(init(&mut database), again);

    let (status, message) = init(&mut Database::new(&[("spanner.endpoin", "a")])).unwrap_err();
    assert_eq!(status, ADBC_STATUS_NOT_IMPLEMENTED);
    assert!(message.ends_with("spanner.endpoin"), "{message}");
}

/// Calls that waited for a failed connect share its error. If each tried again, the last would
/// wait for all of their timeouts.
#[test]
fn connections_waiting_for_a_failed_connect_fail_with_it() {
    crate::mock_server::assert_no_emulator_host();
    let mut database = Database::initialized();
    let connect = |database: usize| {
        let mut connection: AdbcConnection = zeroed();
        let handle = &raw mut connection;
        call!(new_handle, handle).unwrap();
        let connected = call!(connection_init, handle, database as *mut AdbcDatabase);
        assert_eq!(connected.unwrap_err().0, ADBC_STATUS_TIMEOUT);
        call!(release_handle, handle).unwrap();
    };
    // Both threads must make their call within the timeout, however slow the machine is.
    let mut timeout = Duration::from_millis(125);
    loop {
        let seconds = timeout.as_secs_f64().to_string();
        database.set(OPTION_RPC_TIMEOUT_CONNECT, &seconds);
        let address = (&raw mut database.0) as usize;
        let start = Instant::now();
        std::thread::scope(|scope| {
            scope.spawn(|| connect(address));
            scope.spawn(|| connect(address));
        });
        if start.elapsed() < 2 * timeout {
            break;
        }
        assert!(timeout < Duration::from_secs(4), "each call timed out");
        timeout *= 2;
    }
    let start = Instant::now();
    connect((&raw mut database.0) as usize);
    assert!(start.elapsed() >= timeout, "a later call must try again");
}

/// docs/adbc.md tells callers to create a new database in a forked child. That hung if another
/// thread of the parent was creating one at the fork.
#[cfg(unix)]
#[test]
fn a_forked_child_creates_databases_on_one_new_runtime() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    let done = AtomicBool::new(false);
    let failure = std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    drop(Database::initialized());
                }
            });
        }
        let failure = (0..10)
            .map(|_| unsafe {
                let child = libc::fork();
                if child == 0 {
                    // Ends a child that hangs.
                    libc::alarm(60);
                    drop(Database::initialized());
                    let [first, second] = [(); 2].map(|()| shared_driver().unwrap().runtime);
                    let new = !first.forked() && Arc::ptr_eq(&first, &second);
                    libc::_exit(if new { 0 } else { 1 });
                }
                let mut status = -1;
                libc::waitpid(child, &raw mut status, 0);
                status
            })
            .find(|status| *status != 0);
        done.store(true, Ordering::Relaxed);
        failure
    });
    assert_eq!(failure, None);
}
