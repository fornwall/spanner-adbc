use adbc_core::error::Status;
use google_cloud_spanner::model::transaction_options::IsolationLevel;

use super::{decode_partition, isolation_to_adbc_string, parse_isolation_level};

/// Spanner has two levels, so an ADBC level maps to the weaker one that satisfies it, and the option
/// reads back as that one.
#[test]
fn isolation_levels_map_to_the_effective_spanner_level() {
    use IsolationLevel::{RepeatableRead, Serializable, Unspecified};
    let option = |level: &str| format!("adbc.connection.transaction.isolation.{level}");
    for (requested, level, effective) in [
        ("default", Unspecified, "default"),
        ("serializable", Serializable, "serializable"),
        ("linearizable", Serializable, "serializable"),
        ("repeatable_read", RepeatableRead, "repeatable_read"),
        ("snapshot", RepeatableRead, "repeatable_read"),
        ("read_committed", RepeatableRead, "repeatable_read"),
        ("read_uncommitted", RepeatableRead, "repeatable_read"),
    ] {
        let parsed = parse_isolation_level(option(requested).as_str().into()).unwrap();
        assert_eq!(parsed, level, "{requested}");
        assert_eq!(isolation_to_adbc_string(&parsed), option(effective));
    }
    let error = parse_isolation_level("serializable".into()).unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    let key = "adbc.connection.transaction.isolation_level";
    assert!(error.message.contains(key), "{error}");
}

/// `read_partition` takes caller-supplied bytes, so decoding must reject anything else with
/// `InvalidArguments`, and a descriptor of another version on its version, not its payload.
/// `lib.rs`'s fuzzing oracle checks the accepted seeds' round trip.
#[test]
fn malformed_partition_descriptors_are_invalid_arguments() {
    let cases: [(&[u8], &str); 7] = [
        (b"{", "invalid partition descriptor: EOF"),
        (
            br#"{"inner":{"Query":{"sql":"SELECT 1"}}}"#,
            "missing \"v\" version field",
        ),
        (
            br#"{"v":"one"}"#,
            "version \"one\" is not an unsigned integer",
        ),
        (
            br#"{"v":2,"partition":{"future":"format"}}"#,
            "version 2 is not supported by this driver, which reads version 1",
        ),
        (br#"{"v":1}"#, "missing \"partition\" field"),
        (br#"{"v":1,"partition":{}}"#, "invalid partition descriptor"),
        (
            br#"{"v":1,"partition":{"version":1,"inner":{"Query":{"sql":"SELECT 1"}}}}"#,
            "missing session",
        ),
    ];
    for (descriptor, expected) in cases {
        let error = decode_partition(descriptor).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{descriptor:?}");
        assert!(
            error.message.contains(expected),
            "{descriptor:?}: {}",
            error.message
        );
    }
}
