use std::ffi::CString;
use std::time::{Duration, Instant};

use super::*;
use crate::ffi::abi::{
    ADBC_STATUS_INVALID_ARGUMENT, ADBC_STATUS_INVALID_STATE, ADBC_STATUS_NOT_FOUND,
    ADBC_STATUS_NOT_IMPLEMENTED, ADBC_STATUS_OK, ADBC_STATUS_TIMEOUT, AdbcConnection,
};
use crate::ffi::connection::connection_init;
use crate::ffi::handle::{new_handle, release_handle};
use crate::ffi::options::{get_option_string, set_option_int, set_option_string};
use crate::ffi::test_support::{null, release_error, zeroed, zeroed_error};

/// Nothing here reaches a server, so the database need not exist.
const DATABASE: &str = "projects/a-project/instances/an-instance/databases/a-database";

fn pending() -> AdbcDatabase {
    let mut database: AdbcDatabase = zeroed();
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { new_handle(&raw mut database, &raw mut error) },
        ADBC_STATUS_OK
    );
    database
}

fn set(database: &mut AdbcDatabase, key: &str, value: &str) -> AdbcStatusCode {
    let key = CString::new(key).unwrap();
    let value = CString::new(value).unwrap();
    let mut error = zeroed_error();
    let status = unsafe {
        set_option_string(
            &raw mut *database,
            key.as_ptr(),
            value.as_ptr(),
            &raw mut error,
        )
    };
    release_error(&mut error);
    status
}

fn get(database: &mut AdbcDatabase, key: &str) -> std::result::Result<String, AdbcStatusCode> {
    let key = CString::new(key).unwrap();
    let mut error = zeroed_error();
    let mut length = 0_usize;
    // Ask for the size first.
    let status = unsafe {
        get_option_string(
            &raw mut *database,
            key.as_ptr(),
            null(),
            &raw mut length,
            &raw mut error,
        )
    };
    if status != ADBC_STATUS_OK {
        release_error(&mut error);
        return Err(status);
    }
    let mut buffer = vec![0; length];
    let status = unsafe {
        get_option_string(
            &raw mut *database,
            key.as_ptr(),
            buffer.as_mut_ptr(),
            &raw mut length,
            &raw mut error,
        )
    };
    release_error(&mut error);
    if status != ADBC_STATUS_OK {
        return Err(status);
    }
    Ok(unsafe { std::ffi::CStr::from_ptr(buffer.as_ptr()) }
        .to_string_lossy()
        .into_owned())
}

/// An emulator-mode database pointed at an endpoint nothing listens on. `Init` makes no network
/// calls; the client is built by the first connection.
fn initialized() -> AdbcDatabase {
    let mut database = pending();
    for (key, value) in [
        (
            adbc_core::constants::ADBC_OPTION_URI,
            &*format!("spanner:///{DATABASE}"),
        ),
        (crate::OPTION_ENDPOINT, "http://127.0.0.1:1"),
        (crate::OPTION_EMULATOR, "true"),
    ] {
        assert_eq!(set(&mut database, key, value), ADBC_STATUS_OK);
    }
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { database_init(&raw mut database, &raw mut error) },
        ADBC_STATUS_OK
    );
    database
}

fn release(database: &mut AdbcDatabase) -> AdbcStatusCode {
    let mut error = zeroed_error();
    let status = unsafe { release_handle(&raw mut *database, &raw mut error) };
    release_error(&mut error);
    status
}

/// Overwriting a populated handle would leak its object; the refusal leaves it releasable.
#[test]
fn a_second_new_on_a_populated_handle_is_refused() {
    let mut database = pending();
    let first = database.private_data;
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { new_handle(&raw mut database, &raw mut error) },
        ADBC_STATUS_INVALID_STATE
    );
    release_error(&mut error);
    assert_eq!(database.private_data, first);
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
}

#[test]
fn setting_the_same_option_twice_keeps_the_later_value() {
    let mut database = pending();
    assert_eq!(
        set(
            &mut database,
            adbc_core::constants::ADBC_OPTION_URI,
            "spanner:///projects/p/instances/i/databases/first"
        ),
        ADBC_STATUS_OK
    );
    assert_eq!(
        set(
            &mut database,
            adbc_core::constants::ADBC_OPTION_URI,
            "spanner:///projects/p/instances/i/databases/second"
        ),
        ADBC_STATUS_OK
    );
    assert_eq!(
        set(&mut database, crate::OPTION_EMULATOR, "true"),
        ADBC_STATUS_OK
    );
    // Nothing is readable before `Init`.
    assert_eq!(
        get(&mut database, adbc_core::constants::ADBC_OPTION_URI).unwrap_err(),
        ADBC_STATUS_NOT_FOUND
    );
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { database_init(&raw mut database, &raw mut error) },
        ADBC_STATUS_OK
    );
    assert_eq!(
        get(&mut database, adbc_core::constants::ADBC_OPTION_URI).unwrap(),
        "spanner:///projects/p/instances/i/databases/second"
    );
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
}

#[test]
fn repeated_options_keep_their_order_relative_to_uri_expansion() {
    let uri = adbc_core::constants::ADBC_OPTION_URI;
    let endpoint = crate::OPTION_ENDPOINT;
    for (options, expected) in [
        (
            [
                (endpoint, "http://first:9010"),
                (uri, "spanner://uri:9010/projects/p/instances/i/databases/d"),
                (endpoint, "http://last:9010"),
            ],
            "http://last:9010",
        ),
        (
            [
                (
                    uri,
                    "spanner://first:9010/projects/p/instances/i/databases/d",
                ),
                (endpoint, "http://explicit:9010"),
                (
                    uri,
                    "spanner://last:9010/projects/p/instances/i/databases/d",
                ),
            ],
            "last:9010",
        ),
    ] {
        let mut database = pending();
        for (key, value) in options {
            assert_eq!(set(&mut database, key, value), ADBC_STATUS_OK);
        }
        assert_eq!(
            unsafe { database_init(&raw mut database, null()) },
            ADBC_STATUS_OK
        );
        let found = get(&mut database, endpoint).unwrap();
        assert_eq!(release(&mut database), ADBC_STATUS_OK);
        assert_eq!(found, expected);
    }
}

#[test]
fn a_failed_init_keeps_the_buffered_options_for_a_retry() {
    let mut database = pending();
    assert_eq!(
        set(
            &mut database,
            adbc_core::constants::ADBC_OPTION_URI,
            &format!("spanner:///{DATABASE}")
        ),
        ADBC_STATUS_OK
    );
    assert_eq!(
        set(&mut database, crate::OPTION_ENDPOINT, "http://127.0.0.1:1"),
        ADBC_STATUS_OK
    );
    // Buffered now, rejected by `Init`.
    assert_eq!(
        set(&mut database, crate::OPTION_EMULATOR, "maybe"),
        ADBC_STATUS_OK
    );
    let mut error = zeroed_error();
    assert_ne!(
        unsafe { database_init(&raw mut database, &raw mut error) },
        ADBC_STATUS_OK
    );
    release_error(&mut error);

    assert_eq!(
        set(&mut database, crate::OPTION_EMULATOR, "true"),
        ADBC_STATUS_OK
    );
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { database_init(&raw mut database, &raw mut error) },
        ADBC_STATUS_OK
    );
    assert_eq!(
        get(&mut database, adbc_core::constants::ADBC_OPTION_URI).unwrap(),
        format!("spanner:///{DATABASE}")
    );
    assert_eq!(
        get(&mut database, crate::OPTION_ENDPOINT).unwrap(),
        "http://127.0.0.1:1"
    );
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
}

/// Calls that waited for a failed connect share its error. If each tried again, the last would
/// wait for all of their timeouts.
#[test]
fn connections_waiting_for_a_failed_connect_fail_with_it() {
    crate::mock_server::assert_no_emulator_host();
    let mut database = initialized();
    let address = (&raw mut database) as usize;
    let connect = || {
        let mut connection: AdbcConnection = zeroed();
        unsafe {
            assert_eq!(new_handle(&raw mut connection, null()), ADBC_STATUS_OK);
            assert_eq!(
                connection_init(&raw mut connection, address as *mut AdbcDatabase, null()),
                ADBC_STATUS_TIMEOUT
            );
            assert_eq!(release_handle(&raw mut connection, null()), ADBC_STATUS_OK);
        }
    };
    // Both threads must make their call within the timeout, however slow the machine is.
    let mut timeout = Duration::from_millis(125);
    loop {
        let seconds = timeout.as_secs_f64().to_string();
        assert_eq!(
            set(&mut database, crate::OPTION_RPC_TIMEOUT_CONNECT, &seconds),
            ADBC_STATUS_OK
        );
        let start = Instant::now();
        std::thread::scope(|scope| {
            scope.spawn(connect);
            scope.spawn(connect);
        });
        if start.elapsed() < 2 * timeout {
            break;
        }
        assert!(timeout < Duration::from_secs(4), "each call timed out");
        timeout *= 2;
    }
    let start = Instant::now();
    connect();
    assert!(start.elapsed() >= timeout, "a later call must try again");
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
}

#[test]
fn a_panic_while_creating_a_database_does_not_stop_later_ones() {
    let panicked = std::panic::catch_unwind(|| {
        let _driver = shared_driver().unwrap();
        panic!("while creating a database");
    });
    assert!(panicked.is_err());
    assert_eq!(release(&mut initialized()), ADBC_STATUS_OK);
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
                    release(&mut initialized());
                }
            });
        }
        let inherited = shared_driver().unwrap().runtime;
        let failure = (0..10)
            .map(|_| unsafe {
                let child = libc::fork();
                if child == 0 {
                    // Ends a child that hangs.
                    libc::alarm(60);
                    let created = release(&mut initialized()) == ADBC_STATUS_OK;
                    let [first, second] = [(); 2].map(|()| shared_driver().unwrap().runtime);
                    let shared = Arc::ptr_eq(&first, &second);
                    let new = !Arc::ptr_eq(&first, &inherited);
                    libc::_exit(if created && shared && new { 0 } else { 1 });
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

#[test]
fn initializing_twice_is_an_invalid_state() {
    let mut database = initialized();
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { database_init(&raw mut database, &raw mut error) },
        ADBC_STATUS_INVALID_STATE
    );
    release_error(&mut error);
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
}

#[test]
fn a_released_handle_rejects_every_call_including_a_second_release() {
    let mut database = initialized();
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
    assert!(database.private_data.is_null());
    assert_eq!(release(&mut database), ADBC_STATUS_INVALID_STATE);
    assert_eq!(
        set(&mut database, crate::OPTION_ENDPOINT, "http://127.0.0.1:2"),
        ADBC_STATUS_INVALID_STATE
    );
    assert_eq!(
        get(&mut database, crate::OPTION_ENDPOINT).unwrap_err(),
        ADBC_STATUS_INVALID_STATE
    );
}

#[test]
fn null_handles_and_keys_are_rejected() {
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { new_handle::<AdbcDatabase>(null(), &raw mut error) },
        ADBC_STATUS_INVALID_ARGUMENT
    );
    release_error(&mut error);

    let mut database = pending();
    let value = CString::new("x").unwrap();
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { set_option_string(&raw mut database, null(), value.as_ptr(), &raw mut error) },
        ADBC_STATUS_INVALID_ARGUMENT
    );
    release_error(&mut error);

    // Rejected before the handle is consulted.
    let key = CString::new(adbc_core::constants::ADBC_OPTION_URI).unwrap();
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { set_option_string(&raw mut database, key.as_ptr(), null(), &raw mut error) },
        ADBC_STATUS_INVALID_ARGUMENT
    );
    release_error(&mut error);
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
}

/// Pre-`Init` sets are unvalidated; the live database checks the value type when `Init` replays
/// the buffer.
#[test]
fn a_typed_set_is_validated_by_the_live_database() {
    let mut database = pending();
    let key = CString::new(adbc_core::constants::ADBC_OPTION_URI).unwrap();
    assert_eq!(
        unsafe { set_option_int(&raw mut database, key.as_ptr(), 1, null()) },
        ADBC_STATUS_OK
    );

    let mut error = zeroed_error();
    assert_eq!(
        unsafe { database_init(&raw mut database, &raw mut error) },
        ADBC_STATUS_INVALID_ARGUMENT
    );
    release_error(&mut error);

    assert_eq!(
        set(
            &mut database,
            adbc_core::constants::ADBC_OPTION_URI,
            &format!("spanner:///{DATABASE}")
        ),
        ADBC_STATUS_OK
    );
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { database_init(&raw mut database, &raw mut error) },
        ADBC_STATUS_OK
    );
    release_error(&mut error);
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
}

/// adbc.h prefers `SetOption` to reject an unknown key immediately with `NOT_IMPLEMENTED`. Here
/// the database's setter is the only validator (`adbc.uri` expands into several keys), so a typo
/// is buffered and reported by `Init`, which names the key.
#[test]
fn a_typo_before_init_is_reported_when_init_replays_it() {
    let mut database = pending();
    assert_eq!(
        set(&mut database, "spanner.endpoin", "http://127.0.0.1:1"),
        ADBC_STATUS_OK
    );
    assert_eq!(
        set(
            &mut database,
            adbc_core::constants::ADBC_OPTION_URI,
            &format!("spanner:///{DATABASE}")
        ),
        ADBC_STATUS_OK
    );
    let mut error = zeroed_error();
    assert_eq!(
        unsafe { database_init(&raw mut database, &raw mut error) },
        ADBC_STATUS_NOT_IMPLEMENTED
    );
    let message = crate::ffi::test_support::error_message(&error)
        .expect("the refusal must name the offending key");
    release_error(&mut error);
    assert!(message.contains("spanner.endpoin"), "{message}");
    assert_eq!(release(&mut database), ADBC_STATUS_OK);
}
