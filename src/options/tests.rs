use super::*;
use crate::*;
use adbc_core::error::Status;
use adbc_core::options::OptionValue::{Bytes, Double, Int};

fn s(v: &str) -> OptionValue {
    OptionValue::String(v.to_string())
}

/// What each option stores for the values it accepts. Refusing one keeps the stored value.
#[test]
fn shared_options_accept_only_values_with_a_meaning() {
    let positive = || {
        vec![
            s("0"),
            Int(-3),
            Double(-1.0),
            s("abc"),
            s("1s"),
            s("inf"),
            Double(f64::NAN),
        ]
    };
    let too_long = || vec![Double(1e20)];
    let seconds = || vec![(s(" 2.5 "), "2.5"), (Int(30), "30"), (Double(0.05), "0.05")];
    let durations = [
        OPTION_RETRY_MAX_ELAPSED_SECONDS,
        OPTION_RETRY_BACKOFF_INITIAL_SECONDS,
        OPTION_RETRY_BACKOFF_MAX_SECONDS,
    ];
    let mut table = vec![
        (
            OPTION_COMMIT_STATS,
            vec![
                (s(" "), "false"),
                (s("false"), "false"),
                (s("true"), "true"),
            ],
            vec![s("TRUE"), s("1"), Int(1), Double(0.0)],
        ),
        (
            OPTION_REQUEST_PRIORITY,
            vec![
                (s("low"), "low"),
                (s("medium"), "medium"),
                (s("high"), "high"),
            ],
            vec![s("urgent"), s("HIGH"), Int(1)],
        ),
        (
            OPTION_MAX_COMMIT_DELAY,
            vec![(s("0"), "0"), (s("500ms"), "500ms")],
            vec![s("501ms"), s("0.6s"), s("-1ms"), s("1x")],
        ),
        (
            OPTION_RPC_TIMEOUT_QUERY,
            vec![(s(" 0 "), "0"), (Int(0), "0"), (Double(1.5), "1.5")],
            [vec![s("-1"), s("soon"), s("inf"), s("NaN")], too_long()].concat(),
        ),
        (
            OPTION_RETRY_MAX_ATTEMPTS,
            vec![(s(" 1 "), "1"), (Int(5), "5"), (Double(2.0), "2")],
            [positive(), vec![Double(2.5), Double(1e300), Int(1 << 32)]].concat(),
        ),
        (
            OPTION_RETRY_BACKOFF_MULTIPLIER,
            [seconds(), vec![(Double(1e20), "100000000000000000000")]].concat(),
            positive(),
        ),
    ];
    let retry = |key| (key, seconds(), [positive(), too_long()].concat());
    table.extend(durations.map(retry));
    for (key, accepted, refused) in table {
        let mut config = SharedConfig::default();
        let mut last = "";
        for (value, stored) in accepted {
            config.set_option(key, value).unwrap();
            assert_eq!(config.option_string(key).unwrap(), stored, "{key}");
            last = stored;
        }
        for value in refused {
            let error = config.set_option(key, value.clone()).unwrap_err();
            assert_eq!(error.status, Status::InvalidArguments, "{key} {value:?}");
            assert_eq!(config.option_string(key).unwrap(), last, "{key} {value:?}");
        }
    }
}

#[test]
fn a_refusal_names_the_option_and_the_value() {
    let seconds = |range| move |value| f64_option(value, "o", range).map(drop);
    type Parse = Box<dyn Fn(OptionValue) -> Result<()>>;
    let cases: [(Parse, OptionValue, &str); 6] = [
        (
            Box::new(|value| bool_option(value, "o").map(drop)),
            s("1"),
            "option o expects the string \"true\" or \"false\", got \"1\"",
        ),
        (
            Box::new(|value| string_option(value, "o").map(drop)),
            Bytes(vec![1]),
            "option o expects a string, got a bytes value",
        ),
        (
            Box::new(|value| positive_usize(value, "o").map(drop)),
            Int(0),
            "option o expects a positive integer, got the integer 0",
        ),
        (
            Box::new(seconds(F64Range::PositiveSeconds)),
            Double(0.0),
            "option o expects a finite, strictly positive number of seconds, got the double 0",
        ),
        (
            Box::new(seconds(F64Range::NonNegativeSeconds)),
            s("soon"),
            "option o expects a finite, non-negative number of seconds, got \"soon\"",
        ),
        (
            Box::new(seconds(F64Range::PositiveFactor)),
            s("x"),
            "option o expects a finite, strictly positive number, got \"x\"",
        ),
    ];
    for (parse, value, message) in cases {
        let error = parse(value).unwrap_err();
        assert_eq!(
            (error.status, &*error.message),
            (Status::InvalidArguments, message)
        );
    }
    assert_eq!(positive_usize(Int(5), "o").unwrap(), 5);
}

/// `NotFound` would mean that the option is unset.
#[test]
fn typed_getters_parse_the_stored_string() {
    assert_eq!(
        parse_stored::<i64>(Ok("-5".into()), "o", "an integer").unwrap(),
        -5
    );
    let error = parse_stored::<i64>(Ok("1.5".into()), "o", "an integer").unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    assert_eq!(error.message, "option o value \"1.5\" is not an integer");
    let unset = crate::error::option_not_set("o");
    let error = parse_stored::<f64>(Err(unset.clone()), "o", "a number").unwrap_err();
    assert_eq!(
        (error.status, error.message),
        (Status::NotFound, unset.message)
    );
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
