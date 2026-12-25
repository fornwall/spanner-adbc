use google_cloud_gax::client_builder::Error as BuilderError;
use google_cloud_gax::error::rpc::Status as RpcStatus;
use google_cloud_gax::error::{CredentialsError, Error as GaxError};
use serde_json::json;

use super::*;

/// The error for a gRPC status, which is the same as the answer to a call, after a retry loop gave
/// up and inside a response.
#[track_caller]
fn from_status(code: Code, message: &str, details: &[serde_json::Value]) -> Error {
    let decoded = details
        .iter()
        .map(|detail| StatusDetails::from(&any(detail)));
    let status = RpcStatus::default()
        .set_code(code)
        .set_message(message)
        .set_details(decoded);
    let error = from_spanner(GaxError::service(status.clone()));
    assert_eq!(error.vendor_code, code as i32);
    let exhausted = GaxError::exhausted(GaxError::exhausted(GaxError::service(status)));
    assert_eq!(from_spanner(exhausted), error);
    let details: Vec<Any> = details.iter().map(any).collect();
    assert_eq!(from_status_parts(code as i32, message, &details), error);
    error
}

fn any(detail: &serde_json::Value) -> Any {
    serde_json::from_value(detail.clone()).unwrap()
}

#[test]
fn grpc_codes_map_to_adbc_statuses() {
    for (code, status) in [
        (Code::NotFound, Status::NotFound),
        (Code::AlreadyExists, Status::Integrity),
        (Code::Unauthenticated, Status::Unauthenticated),
        (Code::PermissionDenied, Status::Unauthorized),
        (Code::InvalidArgument, Status::InvalidArguments),
        (Code::OutOfRange, Status::InvalidData),
        (Code::FailedPrecondition, Status::InvalidState),
        (Code::Unknown, Status::Unknown),
        (Code::DataLoss, Status::IO),
        (Code::DeadlineExceeded, Status::Timeout),
        (Code::Cancelled, Status::Cancelled),
        (Code::Unavailable, Status::IO),
        (Code::Aborted, Status::IO),
        (Code::ResourceExhausted, Status::IO),
        (Code::Unimplemented, Status::NotImplemented),
        (Code::Internal, Status::Internal),
        (Code::Ok, Status::Internal),
        // An unrecognized wire code decodes to `Code::Unknown`.
        (Code::from(9999), Status::Unknown),
    ] {
        assert_eq!(from_status(code, "", &[]).status, status, "{code:?}");
    }
    let error = from_status(Code::Aborted, "Transaction was aborted.", &[]);
    let expected = "Spanner error: ABORTED: Transaction was aborted.";
    assert_eq!(error.message, expected);
    assert_eq!(error.details, None);
}

/// Spanner's messages, as Omni reports them, and those of the emulator.
#[test]
fn constraint_violations_are_integrity_errors() {
    for (code, messages) in [
        (
            Code::AlreadyExists,
            &[
                "Row [1] in table P already exists",
                "Unique index violation on index PByName at index key [a,1]. It conflicts with \
                 row [1] in table P.",
                "Failed to insert row with primary key ({pk#Id:1}) due to previously existing row",
                "Table P: Row {Int64(1)} already exists.",
                "UNIQUE violation on index PByName,  duplicate key: {String(\"a\")} in this \
                 transaction.",
            ][..],
        ),
        (
            Code::FailedPrecondition,
            &[
                "Name must not be NULL in table P.",
                "A new row in table P does not specify a non-null value for these NOT NULL \
                 columns: Name.",
                "Adding a NOT NULL constraint on a column D.V is not allowed because it has a \
                 NULL value at key: [3]",
                "Foreign key constraint `FkP` is violated on table `C`. Cannot find referenced \
                 values in P(Id).",
                "Foreign key constraint violation when deleting or updating referenced row(s): \
                 referencing row(s) found in table `C`.",
                "Found uniqueness violation: [x,1] [x,2].",
                "Integrity constraint violation during DELETE/REPLACE. Found child row [1,1] in \
                 table I.",
                "Cannot specify a null value for column: P.Name in table: P",
                "A new row in table P does not specify a non-null value for NOT NULL column: Name",
                "Foreign key `FkP` constraint violation on table `C`. Cannot find referenced key \
                 `{Int64(99)}` in table `P`.",
                "Found uniqueness violation on index DByV,  duplicate key: {String(\"x\")}",
                "Delete failed because one or more keys exist within the child table:  Parent \
                 Table: P  Child Table: I  Key: {Int64(1)}",
            ],
        ),
        (
            Code::OutOfRange,
            &["Check constraint `P`.`CkAge` is violated for key (5)"],
        ),
        (
            Code::NotFound,
            &[
                "Parent row for row [99,1] in table I is missing. Row cannot be written.",
                // Spanner cuts messages off at 1024 characters, here within a long key.
                "Parent row for row [aaaaaaaaaaaaaaaa...",
                "Insert failed because key was not found in parent table:  Parent Table: P  \
                 Child Table: I  Key: {Int64(99)}",
            ],
        ),
    ] {
        for message in messages {
            let error = from_status(code, message, &[]);
            assert_eq!(error.status, Status::Integrity, "{error}");
        }
    }
    // Spanner uses the same codes for other errors.
    for (code, message) in [
        (Code::FailedPrecondition, "Duplicate name in schema: P."),
        (Code::NotFound, "Table not found: Missing"),
        (Code::NotFound, "Column not found in table P: Nope"),
        (Code::OutOfRange, "Integer overflow in addition"),
        (Code::InvalidArgument, "Foreign key constraint violation"),
    ] {
        let error = from_status(code, message, &[]);
        assert_eq!(error.status, status_for_grpc_code(code), "{error}");
    }
}

#[test]
fn errors_without_a_grpc_status_map_by_kind() {
    let rpc_like = || r#"{"code":9,"message":"not an RPC status"}"#.into();
    for (error, status) in [
        (GaxError::timeout("attempt deadline"), Status::Timeout),
        (GaxError::connect("connection refused"), Status::IO),
        (GaxError::io("connection reset"), Status::IO),
        (GaxError::transport(Default::default(), ""), Status::IO),
        (GaxError::exhausted(GaxError::io("reset")), Status::IO),
        (GaxError::deser("no structured status"), Status::Internal),
        (GaxError::exhausted("no status"), Status::Internal),
        (
            GaxError::http(400, Default::default(), rpc_like()),
            Status::IO,
        ),
    ] {
        let expected = err(format!("Spanner error: {error}"), status);
        assert_eq!(from_spanner(error), expected);
    }
    let error = from_builder(BuilderError::transport("invalid uri character"));
    let expected = "Spanner error: could not initialize transport client: invalid uri character";
    assert_eq!(error, err(expected, Status::Internal));
}

/// Authentication errors can quote token responses and URLs, including secrets.
#[test]
fn authentication_errors_say_what_to_check_and_leak_nothing() {
    let info = json!({
        "@type": "type.googleapis.com/google.rpc.ErrorInfo",
        "reason": "SECRET",
        "metadata": {"token": "SECRET"},
    });
    let status = RpcStatus::default()
        .set_code(Code::PermissionDenied)
        .set_message("SECRET")
        .set_details([StatusDetails::from(&any(&info))]);
    let http = GaxError::http(401, Default::default(), "SECRET".into());
    let both = GaxError::service_with_http_metadata(status.clone(), Some(403), None);
    let configuration =
        "check the credential configuration, token validity and any impersonation permissions";
    let connectivity = "check connectivity to the authentication service and retry";
    for (source, code, transient, guidance) in [
        (GaxError::io("SECRET"), "", true, connectivity),
        (http, " (HTTP 401)", false, configuration),
        (both, " (HTTP 403)", false, configuration),
        (
            GaxError::service(status),
            " (PERMISSION_DENIED)",
            false,
            configuration,
        ),
    ] {
        let expected = err(
            format!(
                "Spanner authentication failed{code}: could not obtain authentication headers; \
                 {guidance}"
            ),
            Status::Unauthenticated,
        );
        let source = CredentialsError::new(transient, "SECRET", source);
        assert_eq!(from_credentials(&source), expected);
        let source = GaxError::authentication(source);
        assert_eq!(authentication_error(&source), Some(expected.clone()));
        let exhausted = GaxError::exhausted(source);
        assert_eq!(from_spanner(exhausted), expected);
    }
    let source = GaxError::authentication(CredentialsError::from_msg(false, "SECRET"));
    let error = from_builder(BuilderError::transport(source));
    assert_eq!(error.status, Status::Unauthenticated);
    assert!(!error.message.contains("SECRET"), "{error}");
}

#[test]
fn status_details_keep_their_order_and_type_names() {
    let details = [
        (
            "google.rpc.retryinfo",
            json!({"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "1s"}),
        ),
        // The client doesn't know this type.
        (
            "mycompany.customdetail",
            json!({"@type": "type.googleapis.com/mycompany.CustomDetail", "foo": "bar"}),
        ),
    ];
    let values = details.each_ref().map(|(_, value)| value.clone());
    let error = from_status(Code::Aborted, "Transaction was aborted.", &values);
    let forwarded = error.details.unwrap();
    assert_eq!(forwarded.len(), details.len());
    for ((key, value), expected) in forwarded.iter().zip(&details) {
        let value = serde_json::from_slice(value).unwrap();
        assert_eq!((key.as_str(), value), *expected);
    }
}

#[test]
fn a_missing_permission_points_to_iam() {
    let denied = |reason: &str| {
        let info = json!({
            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "reason": reason,
        });
        from_status(Code::PermissionDenied, "denied", &[info]).message
    };
    let unspecified = from_status(Code::PermissionDenied, "denied", &[]).message;
    let expected = "Spanner error: PERMISSION_DENIED: denied (grant an IAM role that includes it; \
                    see https://cloud.google.com/spanner/docs/iam)";
    assert_eq!(unspecified, expected);
    assert_eq!(denied("IAM_PERMISSION_DENIED"), expected);
    // Google's message says how to enable an API.
    let expected = "Spanner error: PERMISSION_DENIED: denied";
    assert_eq!(denied("SERVICE_DISABLED"), expected);
}

#[test]
fn an_option_set_at_the_wrong_level_names_where_it_belongs() {
    for (object, key, level) in [
        ("connection", crate::OPTION_ENDPOINT, "database"),
        ("connection", crate::OPTION_ROWS_PER_BATCH, "statement"),
        ("statement", crate::OPTION_TRANSACTION_TAG, "connection"),
        (
            "database",
            crate::OPTION_READ_STALENESS,
            "connection or statement",
        ),
    ] {
        let expected = format!("option {key} is a {level} option and can't be set on a {object}");
        assert_eq!(unknown_option(object, key), unsupported(expected));
    }
    let key = crate::OPTION_COMMIT_STATS_MUTATION_COUNT;
    let expected = format!("option {key} is read-only");
    assert_eq!(unknown_option("statement", key), unsupported(expected));
    let error = unknown_option("statement", "spanner.typo");
    let expected = "unsupported Spanner statement option: spanner.typo";
    assert_eq!(error, unsupported(expected));
}

/// A commit that Spanner refused has changed nothing. Any other failure can follow one that it
/// applied.
#[test]
fn only_a_refused_commit_has_a_known_outcome() {
    for (code, unknown) in [
        (Code::DeadlineExceeded, true),
        (Code::Cancelled, true),
        (Code::Unavailable, true),
        (Code::Unknown, true),
        (Code::Internal, true),
        (Code::Aborted, false),
        (Code::ResourceExhausted, false),
        (Code::AlreadyExists, false),
    ] {
        let error = from_status(code, "", &[]);
        assert_eq!(commit_outcome_unknown(&error), unknown, "{error}");
    }
    for error in [
        GaxError::timeout("attempt deadline"),
        GaxError::io("connection reset"),
        GaxError::deser("no response"),
    ] {
        assert!(commit_outcome_unknown(&from_spanner(error)));
    }
}
