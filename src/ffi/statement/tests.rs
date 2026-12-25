use std::ffi::CString;

use super::*;
use crate::ffi::abi::ADBC_STATUS_INVALID_ARGUMENT;
use crate::ffi::handle::release_handle;
use crate::ffi::test_support::{call, null, refused, zeroed};
use crate::mock_server::{MockServer, Script, serve};

/// A statement on `server`, for the caller to release.
fn statement(server: &MockServer) -> AdbcStatement {
    let mut statement = zeroed();
    let state = server.connect().new_statement().unwrap();
    unsafe { populate(&raw mut statement, Exported::new(state)) }.unwrap();
    statement
}

/// The Python DBAPI runs every `execute` with a result stream, so DML must report its count there
/// too. The count of a query is unknown.
#[test]
fn an_execution_reports_its_row_count_with_or_without_a_stream() {
    let server = serve(Script::default());
    let mut statement = statement(&server);
    let s = &raw mut statement;
    let update = "UPDATE t SET c = 'x' WHERE TRUE";
    for (sql, count) in [
        (update, 1),
        (&format!("{update}; {update}"), 2),
        ("SELECT c FROM t", -1),
    ] {
        let sql = CString::new(sql).unwrap();
        call!(statement_set_sql_query, s, sql.as_ptr()).unwrap();
        for with_stream in [true, false] {
            let mut stream = FFI_ArrowArrayStream::empty();
            let out = if with_stream { &raw mut stream } else { null() };
            call!(statement_execute_query, s, out, null()).unwrap();
            let mut affected = 42;
            call!(statement_execute_query, s, out, &raw mut affected).unwrap();
            assert_eq!(affected, count, "{sql:?}");
            assert_eq!(stream.release().is_some(), with_stream);
        }
    }
    call!(release_handle, s).unwrap();
}

/// The caller could not collect the results.
#[test]
fn a_missing_output_is_refused_before_a_query_runs() {
    let server = serve(Script::default());
    let mut statement = statement(&server);
    let s = &raw mut statement;
    call!(statement_set_sql_query, s, c"SELECT @p".as_ptr()).unwrap();
    let (mut schema, mut partitions) = (FFI_ArrowSchema::empty(), zeroed());
    let (schema, partitions) = (&raw mut schema, &raw mut partitions);
    for refusal in [
        call!(statement_execute_schema, s, null()),
        call!(statement_get_parameter_schema, s, null()),
        call!(statement_execute_partitions, s, null(), partitions, null()),
    ] {
        let expected = refused(ADBC_STATUS_INVALID_ARGUMENT, "schema must not be null");
        assert_eq!(refusal, expected);
    }
    let refusal = call!(statement_execute_partitions, s, schema, null(), null());
    let expected = refused(ADBC_STATUS_INVALID_ARGUMENT, "partitions must not be null");
    assert_eq!(refusal, expected);
    assert!(server.is_idle());
    call!(release_handle, s).unwrap();
}

#[test]
fn partitions_live_until_their_release() {
    let one = [&b"the only partition"[..]];
    let three = [&b"the first partition"[..], b"", b"the third partition"];
    for payloads in [&[][..], &one, &three] {
        let mut exported = export_partitions(payloads.iter().map(|bytes| bytes.to_vec()).collect());
        assert_eq!(exported.num_partitions, payloads.len());
        for (index, expected) in payloads.iter().enumerate() {
            let payload = unsafe {
                let length = *exported.partition_lengths.add(index);
                std::slice::from_raw_parts(*exported.partitions.add(index), length)
            };
            assert_eq!(payload, *expected);
        }
        // Not an empty `Vec`'s dangling pointer.
        assert_eq!(exported.partitions.is_null(), payloads.is_empty());
        assert_eq!(exported.partition_lengths.is_null(), payloads.is_empty());

        let release = exported.release.unwrap();
        // adbc.h allows a second release.
        for _ in 0..2 {
            unsafe { release(&raw mut exported) };
            assert_eq!(exported.num_partitions, 0);
            assert!(exported.partitions.is_null() && exported.partition_lengths.is_null());
            assert!(exported.private_data.is_null() && exported.release.is_none());
        }
        unsafe { release(null()) };
    }
}
