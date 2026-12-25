//! The driver as a host sees it: through `adbc_driver_manager`, which has its own transcription of
//! the C header, and with a mock server behind it.

use std::ffi::{c_int, c_void};
use std::sync::mpsc::channel;

use adbc_core::error::Status;
use adbc_core::options::{AdbcVersion, ObjectDepth, OptionConnection, OptionDatabase, OptionValue};
use adbc_core::schemas::{GET_STATISTIC_NAMES_SCHEMA, GET_TABLE_TYPES_SCHEMA};
use adbc_core::{Connection, Database, Driver, Optionable, Statement};
use adbc_driver_manager::{ManagedConnection, ManagedDriver};
use prost_types::Value;

use super::abi::{AdbcError, AdbcStatusCode};
use crate::mock_server::{DATABASE_URI, MockServer, Script, assert_no_emulator_host, sent, serve};
use crate::{OPTION_EMULATOR, OPTION_ENDPOINT, OPTION_RPC_TIMEOUT_QUERY};

fn connect(server: &MockServer) -> ManagedConnection {
    assert_no_emulator_host();
    // `load_static` wants `adbc_ffi`'s init function type. Ours differs only in the error
    // pointer's type, and both error structs have the same `#[repr(C)]` layout.
    type OurInit = unsafe extern "C" fn(c_int, *mut c_void, *mut AdbcError) -> AdbcStatusCode;
    let ours: OurInit = super::AdbcSpannerInit;
    let init: adbc_ffi::FFI_AdbcDriverInitFunc = unsafe { std::mem::transmute(ours) };
    let mut driver = ManagedDriver::load_static(&init, AdbcVersion::V110).unwrap();
    let database = driver.new_database_with_opts([
        (OptionDatabase::Uri, DATABASE_URI.into()),
        (OPTION_ENDPOINT.into(), server.endpoint.as_str().into()),
        (OPTION_EMULATOR.into(), "true".into()),
    ]);
    database.unwrap().new_connection().unwrap()
}

/// The compiler only notices a function in the wrong slot, or an argument in the wrong place, if
/// their types differ.
#[test]
fn functions_and_arguments_of_the_same_type_are_not_swapped() {
    let server = serve(Script::default());
    let mut connection = connect(&server);
    let types = connection.get_table_types().unwrap();
    assert_eq!(types.schema(), *GET_TABLE_TYPES_SCHEMA);
    let names = connection.get_statistic_names().unwrap();
    assert_eq!(names.schema(), *GET_STATISTIC_NAMES_SCHEMA);

    let (all, types) = (ObjectDepth::All, Some(vec!["VIEW"]));
    let (d, s, t) = (Some("d"), Some("s"), Some("t"));
    let objects = connection.get_objects(all, d, s, t, types, Some("c"));
    assert_eq!(objects.unwrap().next().unwrap().unwrap().num_rows(), 1);
    connection.get_table_schema(d, s, "t").unwrap();
    // The server sends no statistics, which the driver finds out last.
    assert!(connection.get_statistics(d, s, t, true).is_err());
    for query in server.queries.take() {
        for (name, value) in query.params.unwrap_or_default().fields {
            let expected = match name.as_str() {
                "types" => vec![Value::from("VIEW")].into(),
                name => name[..1].into(),
            };
            assert_eq!(value, expected, "{name} in {}", query.sql);
        }
    }

    let mut statement = connection.new_statement().unwrap();
    let unprepared = statement.prepare().unwrap_err();
    assert_eq!(unprepared.status, Status::InvalidState);
    statement.set_sql_query("SELECT @p").unwrap();
    statement.prepare().unwrap();
    let parameters = statement.get_parameter_schema().unwrap();
    assert_eq!(parameters.field(0).name(), "p");
    let results = statement.execute_schema().unwrap();
    assert_eq!(results.field(0).name(), "c");

    let autocommit = OptionConnection::AutoCommit;
    connection.set_option(autocommit, "false".into()).unwrap();
    statement.set_sql_query("DELETE FROM t WHERE TRUE").unwrap();
    server.queries.take();
    statement.execute_update().unwrap();
    connection.rollback().unwrap();
    connection.commit().unwrap();
    assert!(server.is_idle());
    statement.execute_update().unwrap();
    connection.commit().unwrap();
    server.commits.one();
}

#[test]
fn options_have_four_types() {
    let server = serve(Script::default());
    let mut statement = connect(&server).new_statement().unwrap();
    let key = || OPTION_RPC_TIMEOUT_QUERY.into();
    for (value, stored) in [("1".into(), 1), (2.into(), 2), (3.0.into(), 3)] {
        statement.set_option(key(), value).unwrap();
        let text = stored.to_string();
        assert_eq!(statement.get_option_string(key()).unwrap(), text);
        assert_eq!(statement.get_option_bytes(key()).unwrap(), text.as_bytes());
        assert_eq!(statement.get_option_int(key()).unwrap(), stored);
        assert_eq!(statement.get_option_double(key()).unwrap(), stored as f64);
    }
    let bytes = OptionValue::Bytes(b"four".into());
    let error = statement.set_option(key(), bytes).unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    assert!(error.message.contains("bytes"), "{error}");
}

/// The server holds its answers back, so only a cancel can end the calls.
#[test]
fn a_cancel_ends_the_waiting_call_of_a_statement_and_of_a_connection() {
    let (arrived, held) = channel();
    let server = serve(Script {
        query: Box::new(move |_, _| {
            let (answer, response) = sent([]);
            arrived.send(answer).unwrap();
            Ok(response)
        }),
        ..Default::default()
    });
    let mut connection = connect(&server);
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query("SELECT 1").unwrap();
    let handles = [
        statement.get_cancel_handle(),
        connection.get_cancel_handle(),
    ];
    std::thread::scope(|scope| {
        let answers = scope.spawn(move || {
            handles.map(|handle| {
                let answer = held.recv().unwrap();
                handle.try_cancel().unwrap();
                answer
            })
        });
        let query = statement.execute_update();
        assert_eq!(query.unwrap_err().status, Status::Cancelled);
        let lookup = connection.get_table_schema(None, None, "t");
        assert_eq!(lookup.unwrap_err().status, Status::Cancelled);
        answers.join().unwrap();
    });
}
