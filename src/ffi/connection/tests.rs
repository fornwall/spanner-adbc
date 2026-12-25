use std::ptr::dangling_mut;

use super::*;
use crate::ffi::abi::{ADBC_STATUS_INVALID_ARGUMENT, ADBC_STATUS_INVALID_STATE};
use crate::ffi::handle::{new_handle, release_handle};
use crate::ffi::options::{set_option_bytes, set_option_int, set_option_string};
use crate::ffi::test_support::{call, null, refused, zeroed};

/// Arguments are checked first, so these calls need no initialized connection.
#[test]
fn a_wrong_argument_is_named() {
    let mut connection: AdbcConnection = zeroed();
    let c = &raw mut connection;
    call!(new_handle, c).unwrap();
    let (valid, invalid) = (c"t".as_ptr(), c"\xFF".as_ptr());
    let names = [valid; 4];
    // No call gets as far as writing there.
    let (out, schema) = (dangling_mut(), dangling_mut());

    let get_objects = |depth, [catalog, db_schema, table, column]: [_; 4], types, out| {
        call!(
            connection_get_objects,
            c,
            depth,
            catalog,
            db_schema,
            table,
            types,
            column,
            out
        )
    };
    let get_statistics = |[catalog, db_schema, table, _]: [_; 4], out| {
        call!(
            connection_get_statistics,
            c,
            catalog,
            db_schema,
            table,
            1,
            out
        )
    };
    let get_table_schema = |[catalog, db_schema, table, _]: [_; 4], schema| {
        call!(
            connection_get_table_schema,
            c,
            catalog,
            db_schema,
            table,
            schema
        )
    };

    // The caller could not collect the results.
    for refusal in [
        get_objects(0, names, null(), null()),
        get_statistics(names, null()),
        call!(connection_get_info, c, null(), 0, null()),
        call!(connection_get_table_types, c, null()),
        call!(connection_get_statistic_names, c, null()),
        call!(connection_read_partition, c, null(), 0, null()),
    ] {
        let expected = refused(ADBC_STATUS_INVALID_ARGUMENT, "out must not be null");
        assert_eq!(refusal, expected);
    }

    let types = [valid, invalid, null()];
    let mut refusals = vec![
        (get_table_schema(names, null()), "schema must not be null"),
        (
            get_table_schema([null(); 4], schema),
            "table_name must not be null",
        ),
        (
            get_objects(0, names, types.as_ptr(), out),
            "table_type must be valid UTF-8",
        ),
        (
            call!(connection_read_partition, c, null(), 7, out),
            "serialized_partition",
        ),
        (
            call!(set_option_string, c, null(), valid),
            "key must not be null",
        ),
        (
            call!(set_option_string, c, invalid, valid),
            "key must be valid UTF-8",
        ),
        (
            call!(set_option_string, c, valid, null()),
            "value must not be null",
        ),
        (
            call!(set_option_int, c, invalid, 1),
            "key must be valid UTF-8",
        ),
        (call!(set_option_bytes, c, valid, null(), 3), "value"),
    ];
    for (index, problem) in [
        "catalog must be valid UTF-8",
        "db_schema must be valid UTF-8",
        "table_name must be valid UTF-8",
        "column_name must be valid UTF-8",
    ]
    .into_iter()
    .enumerate()
    {
        let mut names = names;
        names[index] = invalid;
        refusals.push((get_objects(0, names, null(), out), problem));
        if index < 3 {
            refusals.push((get_statistics(names, out), problem));
            refusals.push((get_table_schema(names, schema), problem));
        }
    }
    // 4 is no depth, because ADBC_OBJECT_DEPTH_COLUMNS is an alias of 0.
    for depth in [-1, 4] {
        let refusal = get_objects(depth, names, null(), out);
        refusals.push((refusal, "AdbcConnectionGetObjects depth"));
    }
    for (refusal, problem) in refusals {
        let (status, message) = refusal.unwrap_err();
        assert_eq!(status, ADBC_STATUS_INVALID_ARGUMENT);
        assert!(message.starts_with(problem), "{message}");
    }

    for depth in 0..=3 {
        let message = "connection is uninitialized or already released";
        let expected = refused(ADBC_STATUS_INVALID_STATE, message);
        assert_eq!(get_objects(depth, names, null(), out), expected);
    }
    call!(release_handle, c).unwrap();
}
