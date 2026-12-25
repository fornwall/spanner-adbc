use super::*;
use adbc_core::error::Status;

fn s(v: &str) -> OptionValue {
    OptionValue::String(v.to_string())
}

#[test]
fn bool_option_accepts_exact_true_false_only() {
    assert!(bool_option(s("true"), "o").unwrap());
    assert!(!bool_option(s("false"), "o").unwrap());
    for (value, shown) in [
        (s("TRUE"), "\"TRUE\""),
        (s("1"), "\"1\""),
        (s(""), "\"\""),
        (OptionValue::Int(1), "the integer 1"),
        (OptionValue::Double(0.0), "the double 0"),
    ] {
        let error = bool_option(value, "o").unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        assert_eq!(
            error.message,
            format!("option o expects the string \"true\" or \"false\", got {shown}")
        );
    }
    assert!(!bool_option_unsettable(s(" "), "o").unwrap());
}

#[test]
fn numeric_parsers_name_the_option_and_echo_the_value() {
    let error = f64_option(s("soon"), "o", F64Range::NonNegativeSeconds).unwrap_err();
    assert_eq!(
        error.message,
        "option o expects a finite, non-negative number of seconds, got \"soon\""
    );
    for bad in [s("-1"), s("inf"), s("NaN"), OptionValue::Double(1e20)] {
        assert!(f64_option(bad, "o", F64Range::NonNegativeSeconds).is_err());
    }
    // Only the seconds ranges must fit in a `Duration`.
    assert_eq!(
        f64_option(OptionValue::Double(1e20), "o", F64Range::PositiveFactor).unwrap(),
        Some(1e20)
    );
    assert_eq!(
        f64_option(s(" 0 "), "o", F64Range::NonNegativeSeconds).unwrap(),
        Some(0.0)
    );
    assert!(f64_option(s("0"), "o", F64Range::PositiveSeconds).is_err());
    assert_eq!(
        f64_option(s(""), "o", F64Range::PositiveSeconds).unwrap(),
        None
    );

    assert_eq!(positive_usize(OptionValue::Int(5), "o").unwrap(), 5);
    let error = positive_usize(OptionValue::Int(0), "o").unwrap_err();
    assert_eq!(
        error.message,
        "option o expects a positive integer, got the integer 0"
    );
}

#[test]
fn typed_getters_parse_the_stored_string() {
    assert_eq!(
        parse_stored::<i64>(Ok("-5".into()), "o", "an integer").unwrap(),
        -5
    );
    assert_eq!(
        parse_stored::<f64>(Ok("1.5".into()), "o", "a number").unwrap(),
        1.5
    );
    // NotFound would mean the option is unset.
    let error = parse_stored::<i64>(Ok("1.5".into()), "o", "an integer").unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    assert_eq!(error.message, "option o value \"1.5\" is not an integer");
    let error = parse_stored::<f64>(Ok("true".into()), "o", "a number").unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
}

#[test]
fn typed_getters_propagate_the_string_lookup_error_unchanged() {
    let unset = || crate::error::option_not_set("o");
    let expected = unset().message;
    let error = parse_stored::<i64>(Err(unset()), "o", "an integer").unwrap_err();
    assert_eq!(error.status, Status::NotFound);
    assert_eq!(error.message, expected);
    let error = parse_stored::<f64>(Err(unset()), "o", "a number").unwrap_err();
    assert_eq!(error.status, Status::NotFound);
    assert_eq!(error.message, expected);
}

/// The keys of the `OPTION_*` constants in `lib.rs`.
fn driver_keys() -> impl Iterator<Item = &'static str> {
    include_str!("../lib.rs")
        .split("pub const OPTION_")
        .skip(1)
        .map(|rest| {
            rest.split('"')
                .nth(1)
                .expect("an option constant is a string")
        })
}

/// Every shared option stores what it accepts, keeps it when a later value is rejected, passes it
/// on to new statements, and returns to its default on `""`.
#[test]
fn shared_options_round_trip_inherit_and_reset() {
    use crate::*;
    use std::collections::BTreeSet;

    // Each key with an accepted value and its stored form.
    let table = [
        (OPTION_READ_STALENESS, " max:10s ", "max:10s"),
        (OPTION_REQUEST_PRIORITY, " high ", "high"),
        (OPTION_REQUEST_TAG, " app=a ", " app=a "),
        (OPTION_DIRECTED_READ, " include:a ", "include:a"),
        (OPTION_MAX_COMMIT_DELAY, " 0.1s ", "0.1s"),
        (OPTION_COMMIT_STATS, "true", "true"),
        (OPTION_EXCLUDE_TXN_FROM_CHANGE_STREAMS, "true", "true"),
        (OPTION_QUERY_OPTIMIZER_VERSION, " 6", " 6"),
        (OPTION_QUERY_OPTIMIZER_STATISTICS_PACKAGE, "p ", "p "),
        (
            OPTION_MAX_TIMESTAMP_PRECISION,
            " microseconds ",
            "microseconds",
        ),
        (OPTION_RPC_TIMEOUT_QUERY, " 2.50 ", "2.5"),
        (OPTION_RPC_TIMEOUT_UPDATE, "0", "0"),
        (OPTION_RPC_TIMEOUT_FETCH, "1e3", "1000"),
        (OPTION_RETRY_MAX_ATTEMPTS, " 4 ", "4"),
        (OPTION_RETRY_MAX_ELAPSED_SECONDS, "5", "5"),
        (OPTION_RETRY_BACKOFF_INITIAL_SECONDS, "0.6", "0.6"),
        (OPTION_RETRY_BACKOFF_MAX_SECONDS, "7", "7"),
        (OPTION_RETRY_BACKOFF_MULTIPLIER, "1.8", "1.8"),
    ];
    let shared = driver_keys().filter(|key| option_level(key) == Some("connection or statement"));
    assert_eq!(BTreeSet::from(table.map(|(key, ..)| key)), shared.collect());

    let get = |config: &SharedConfig, key| config.option_string(key).map_err(|e| e.status);
    let default = |key| match key {
        OPTION_COMMIT_STATS | OPTION_EXCLUDE_TXN_FROM_CHANGE_STREAMS => Ok("false".to_string()),
        OPTION_MAX_TIMESTAMP_PRECISION => Ok("nanoseconds_error_on_overflow".to_string()),
        _ => Err(Status::NotFound),
    };
    // Checking each default after setting the keys before it shows that no two share state.
    let mut connection = SharedConfig::default();
    for (key, value, _) in table {
        assert_eq!(get(&connection, key), default(key), "{key}");
        connection.set_option(key, s(value)).unwrap();
    }
    let mut statement = connection.inherit();
    for (key, _, stored) in table {
        let stored = Ok(stored.to_string());
        let error = statement
            .set_option(key, OptionValue::Bytes(vec![1]))
            .unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{key}");
        assert!(error.message.contains(key), "{}", error.message);
        assert_eq!(get(&statement, key), stored, "{key}");
        statement.set_option(key, s("")).unwrap();
        assert_eq!(get(&statement, key), default(key), "{key}");
        assert_eq!(get(&connection, key), stored, "{key}");
    }
}

/// Every option key the driver handles must appear in `docs/options.md`.
#[test]
fn every_handled_option_key_is_documented() {
    use adbc_core::constants;

    let doc = include_str!("../../docs/options.md");
    let standard_keys = [
        constants::ADBC_OPTION_URI,
        constants::ADBC_CONNECTION_OPTION_AUTOCOMMIT,
        constants::ADBC_CONNECTION_OPTION_READ_ONLY,
        constants::ADBC_CONNECTION_OPTION_ISOLATION_LEVEL,
        constants::ADBC_CONNECTION_OPTION_CURRENT_CATALOG,
        constants::ADBC_CONNECTION_OPTION_CURRENT_DB_SCHEMA,
        constants::ADBC_STATEMENT_OPTION_INCREMENTAL,
        constants::ADBC_INGEST_OPTION_TARGET_TABLE,
        constants::ADBC_INGEST_OPTION_TARGET_DB_SCHEMA,
        constants::ADBC_INGEST_OPTION_TARGET_CATALOG,
        constants::ADBC_INGEST_OPTION_TEMPORARY,
        constants::ADBC_INGEST_OPTION_MODE,
    ];
    let mut count = 0;
    for key in driver_keys().chain(standard_keys) {
        count += 1;
        // Backticks keep a short key like `uri` from matching inside another word.
        assert!(
            doc.contains(&format!("`{key}`")),
            "option key `{key}` is handled by the driver but missing from docs/options.md"
        );
    }
    assert!(count > standard_keys.len(), "found no OPTION_ constants");
}
