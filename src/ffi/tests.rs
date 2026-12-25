use super::abi::{
    ADBC_STATUS_INVALID_ARGUMENT, ADBC_STATUS_INVALID_STATE, ADBC_STATUS_NOT_FOUND,
    ADBC_STATUS_NOT_IMPLEMENTED,
};
use super::connection::connection_init;
use super::handle::{cancel, new_handle, release_handle};
use super::options::{get_option_string, set_option_string};
use super::statement::statement_new;
use super::*;
use crate::ffi::test_support::{call, null, refused, zeroed};

const POINTERS: usize = size_of::<AdbcDriver>() / size_of::<*const c_void>();

/// The table is an array of pointers: two to data, and then one to each function.
#[test]
fn the_table_has_the_functions_of_its_version() {
    let prefix = ADBC_DRIVER_1_0_0_SIZE / size_of::<*const c_void>();
    let untouched = c"untouched".as_ptr().cast::<c_void>();
    for (version, filled) in [(ADBC_VERSION_1_0_0, prefix), (ADBC_VERSION_1_1_0, POINTERS)] {
        let mut table = [untouched; POINTERS];
        call!(AdbcSpannerInit, version, table.as_mut_ptr().cast()).unwrap();
        assert_eq!(table[..2], [std::ptr::null(); 2]);
        for (index, function) in table.iter().enumerate().skip(2) {
            assert!(!function.is_null(), "function {index}");
            assert_eq!(*function == untouched, index >= filled, "function {index}");
        }
        let table = table.as_mut_ptr().cast::<AdbcDriver>();
        let release = unsafe { (*table).release }.unwrap();
        call!(release, table).unwrap();
        let again = refused(ADBC_STATUS_INVALID_STATE, "driver is already released");
        assert_eq!(call!(release, table), again);
    }

    let missing = refused(ADBC_STATUS_INVALID_ARGUMENT, "driver must not be null");
    assert_eq!(call!(AdbcSpannerInit, ADBC_VERSION_1_1_0, null()), missing);
    let mut table = [untouched; POINTERS];
    let (status, message) = call!(AdbcSpannerInit, 999, table.as_mut_ptr().cast()).unwrap_err();
    // adbc.h tells callers to try an older version then.
    assert_eq!(status, ADBC_STATUS_NOT_IMPLEMENTED);
    assert!(
        message.starts_with("unsupported ADBC version 999"),
        "{message}"
    );
    assert_eq!(table, [untouched; POINTERS]);
}

/// A handle is null, zeroed as before `New` and after `Release`, or not yet initialized.
#[test]
fn a_handle_without_its_object_is_refused() {
    let mut database: AdbcDatabase = zeroed();
    let mut connection: AdbcConnection = zeroed();
    let mut statement: AdbcStatement = zeroed();
    let (d, c, s) = (&raw mut database, &raw mut connection, &raw mut statement);
    let key = c"spanner.request.tag".as_ptr();
    let mut length = 0;
    let len = &raw mut length;
    let uninitialized = |kind| {
        let message = format!("{kind} is uninitialized or already released");
        refused(ADBC_STATUS_INVALID_STATE, &message)
    };

    let missing = refused(ADBC_STATUS_INVALID_ARGUMENT, "connection must not be null");
    assert_eq!(call!(new_handle::<AdbcConnection>, null()), missing);
    assert_eq!(call!(release_handle::<AdbcConnection>, null()), missing);
    assert_eq!(call!(release_handle, c), uninitialized("connection"));
    for c in [null(), c] {
        for refusal in [
            call!(connection_init, c, d),
            call!(cancel, c),
            call!(set_option_string, c, key, key),
            call!(get_option_string, c, key, null(), len),
            call!(statement_new, c, s),
        ] {
            assert_eq!(refusal, uninitialized("connection"));
        }
    }

    call!(new_handle, c).unwrap();
    let message = "connection already holds a driver object; release it before creating another, \
                   and pass a zero-initialized struct to a first one";
    let populated = refused(ADBC_STATUS_INVALID_STATE, message);
    assert_eq!(call!(new_handle, c), populated);
    assert_eq!(call!(cancel, c), uninitialized("connection"));
    assert_eq!(call!(statement_new, c, s), uninitialized("connection"));
    assert_eq!(call!(connection_init, c, d), uninitialized("database"));
    call!(new_handle, d).unwrap();
    assert_eq!(call!(connection_init, c, d), uninitialized("database"));
    let (status, message) = call!(get_option_string, c, key, null(), len).unwrap_err();
    assert_eq!(status, ADBC_STATUS_NOT_FOUND);
    assert!(message.contains("tag cannot be read before"), "{message}");
    call!(release_handle, c).unwrap();
    call!(release_handle, d).unwrap();
    assert!(connection.private_data.is_null() && database.private_data.is_null());
}

/// A server closing a connection killed C and C++ hosts, which leave `SIGPIPE` at its default.
#[cfg(unix)]
#[test]
fn runtime_threads_block_sigpipe() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let blocked = runtime.block_on(async {
        tokio::spawn(async {
            unsafe {
                let mut set: libc::sigset_t = std::mem::zeroed();
                libc::pthread_sigmask(libc::SIG_BLOCK, std::ptr::null(), &raw mut set);
                libc::sigismember(&raw const set, libc::SIGPIPE) == 1
            }
        })
        .await
    });
    assert!(blocked.unwrap());
}
