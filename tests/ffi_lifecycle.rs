//! Result streams through the shared library on a real backend.
//!
//! In the C ABI a stream is an object of its own, so it must stay safe after its statement,
//! connection and database are released or used again. The C++ suite has the same scenarios as
//! TestResultIndependence and TestResultInvalidation.
//!
//! Tests skip unless a target is configured and `cargo build` has built the library; see
//! `docs/testing.md`.

use std::path::PathBuf;

use adbc_core::options::{AdbcVersion, OptionDatabase};
use adbc_core::{Connection, Database, Driver, Optionable, Statement};
use adbc_driver_manager::ManagedDriver;
use arrow_array::RecordBatchReader;
use spanner_adbc::{OPTION_ROWS_PER_BATCH, SpannerDriver};

// Shares its target and database names with `tests/integration.rs`.
mod common;
use common::{TestTarget, connect_with_retry, ensure_database_once, require_target, test_target};

/// The configured target and the library's driver, or `None` to skip.
fn setup() -> Option<(TestTarget, ManagedDriver)> {
    let Some(target) = test_target() else {
        eprintln!("skipping: no Spanner target configured");
        return None;
    };
    ensure_database_once(&target);
    let init = Some(&b"AdbcSpannerInit"[..]);
    let version = AdbcVersion::V110;
    let driver = ManagedDriver::load_dynamic_from_filename(library_path()?, init, version);
    Some((target, driver.unwrap()))
}

/// The library that `cargo build` puts in `target/<profile>/`, or `None` to skip. Cargo's layout
/// decides how deep below that directory the test binary sits.
fn library_path() -> Option<PathBuf> {
    let name = libloading::library_filename("spanner_adbc");
    let exe = std::env::current_exe().unwrap();
    let mut paths = exe.ancestors().map(|dir| dir.join(&name));
    let found = paths.find(|path| path.exists());
    if found.is_none() {
        assert!(!require_target(), "run `cargo build` first");
        eprintln!("skipping: run `cargo build` first");
    }
    found
}

fn connect<D: Driver>(
    driver: &mut D,
    target: &TestTarget,
) -> <D::DatabaseType as Database>::ConnectionType {
    let uri = (OptionDatabase::Uri, target.database_uri().into());
    connect_with_retry(&driver.new_database_with_opts([uri]).unwrap())
}

/// A query for 1,000 rows in batches of 100, which needs no table.
fn numbers<C: Connection>(connection: &mut C) -> C::StatementType {
    let mut statement = connection.new_statement().unwrap();
    statement
        .set_option(OPTION_ROWS_PER_BATCH.into(), 100.into())
        .unwrap();
    statement
        .set_sql_query("SELECT * FROM UNNEST(GENERATE_ARRAY(1, 1000))")
        .unwrap();
    statement
}

fn count(reader: impl RecordBatchReader) -> usize {
    reader.map(|batch| batch.unwrap().num_rows()).sum()
}

/// The stream holds the runtime and the client. Releasing the last object of a driver manager
/// unloads the library, unless that is pinned.
#[test]
fn a_stream_outlives_all_that_produced_it() {
    fn check(mut driver: impl Driver, target: &TestTarget) {
        let mut connection = connect(&mut driver, target);
        let mut statement = numbers(&mut connection);
        let mut reader = statement.execute().unwrap();
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 100);
        drop((statement, connection, driver));
        assert_eq!(count(reader), 900);
    }
    let Some((target, driver)) = setup() else {
        return;
    };
    check(driver, &target);
    check(SpannerDriver::try_new().unwrap(), &target);
}

/// ADBC lets the second execution end the first stream, but not break it.
#[test]
fn a_statement_executes_again_while_its_stream_is_open() {
    let Some((target, mut driver)) = setup() else {
        return;
    };
    let mut statement = numbers(&mut connect(&mut driver, &target));
    let mut first = statement.execute().unwrap();
    first.next().unwrap().unwrap();
    assert_eq!(count(statement.execute().unwrap()), 1000);
    first.take_while(Result::is_ok).for_each(drop);
}

/// Releasing an unfinished stream stops the task that reads ahead.
#[test]
fn a_stream_is_released_while_another_query_runs() {
    let Some((target, mut driver)) = setup() else {
        return;
    };
    let mut connection = connect(&mut driver, &target);
    for _ in 0..50 {
        let mut reader = numbers(&mut connection).execute().unwrap();
        reader.next().unwrap().unwrap();
        let mut other = numbers(&mut connection);
        std::thread::scope(|scope| {
            scope.spawn(move || drop(reader));
            assert_eq!(count(other.execute().unwrap()), 1000);
        });
    }
}

/// A driver manager may unload the library while the runtime's threads or an open stream still run
/// its code, so `AdbcDriverInit` pins it. Runs in a child process, where nothing else has loaded
/// the library.
#[cfg(all(target_os = "linux", feature = "ffi"))]
#[test]
fn the_library_stays_loaded_after_dlclose() {
    use adbc_core::constants::{ADBC_STATUS_INVALID_ARGUMENT, ADBC_VERSION_1_1_0};
    use adbc_ffi::{FFI_AdbcDriverInitFunc, FFI_AdbcError};

    let Some(path) = library_path() else { return };
    if std::env::var_os("SPANNER_ADBC_PIN_CHILD").is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["the_library_stays_loaded_after_dlclose", "--exact"])
            .env("SPANNER_ADBC_PIN_CHILD", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("1 passed"), "{output:?}");
        return;
    }

    let mapped = || {
        let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
        maps.contains(path.to_str().unwrap())
    };
    assert!(!mapped());
    let library = unsafe { libloading::Library::new(&path) }.unwrap();
    let init: libloading::Symbol<FFI_AdbcDriverInitFunc> =
        unsafe { library.get(b"AdbcDriverInit") }.unwrap();
    // Even a refused call leaves an error that is released through the library.
    let mut error = FFI_AdbcError::default();
    let status = unsafe { init(ADBC_VERSION_1_1_0, std::ptr::null_mut(), &mut error) };
    assert_eq!(status, ADBC_STATUS_INVALID_ARGUMENT);
    drop(library);
    assert!(mapped(), "dlclose unloaded the library");
}
