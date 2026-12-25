use super::*;

/// `BeginTransaction` rejects the bounds that leave Spanner a choice.
#[test]
fn transactions_use_the_stalest_timestamp_that_a_bound_allows() {
    let exact = TimestampBound::exact_staleness;
    let at = |time: &str| Timestamp::try_from(time).unwrap();
    let read = |time| TimestampBound::read_timestamp(at(time));
    for (value, seconds) in [
        ("exact:10", 10.0),
        (" exact : 1h ", 3600.0),
        ("exact:1.5m", 90.0),
        ("exact:2.5s", 2.5),
        ("exact:500ms", 0.5),
        ("exact:250us", 250e-6),
        ("exact:3µs", 3e-6),
        ("exact:7ns", 7e-9),
        ("exact:0", 0.0),
    ] {
        let expected = both(exact(Duration::from_secs_f64(seconds)));
        assert_eq!(parse_read_bound(value).unwrap(), expected, "{value}");
    }
    for value in [
        "2026-07-07T00:00:00Z",
        "read:2026-07-07T00:00:00Z",
        "read : 2026-07-07T02:00:00+02:00",
    ] {
        let expected = both(read("2026-07-07T00:00:00Z"));
        assert_eq!(parse_read_bound(value).unwrap(), expected, "{value}");
    }
    let limit = Duration::from_millis(500);
    let before_1970 = "1969-12-31T23:59:59.25Z";
    for (value, single_use, multi_use) in [
        (
            "max:500ms",
            TimestampBound::max_staleness(limit),
            exact(limit),
        ),
        (
            "min:1969-12-31T23:59:59.25Z",
            TimestampBound::min_read_timestamp(at(before_1970)),
            read(before_1970),
        ),
    ] {
        let expected = Bounds {
            single_use,
            multi_use,
        };
        assert_eq!(parse_read_bound(value).unwrap(), expected, "{value}");
    }
}

/// An unknown prefix is the likely mistake, so the message shows the known ones.
#[test]
fn a_refused_bound_says_what_is_wrong() {
    let grammar = "is not a valid read bound; expected \"exact:<duration>\"";
    let duration = "does not carry a valid duration; expected a number with an optional unit";
    let timestamp = "does not carry a valid RFC 3339 timestamp (";
    for (value, problem) in [
        ("10s", grammar),
        ("soon:10s", grammar),
        ("EXACT:10s", grammar),
        ("2026-07-07", grammar),
        ("exact:", duration),
        ("exact:abc", duration),
        ("exact:-5", duration),
        ("exact:1x", duration),
        // Too large for a `Duration`, once multiplied by its unit.
        ("exact:1e19h", duration),
        ("max:1e12", "exceeds 10,000 years"),
        ("read:", timestamp),
        ("min:12345", timestamp),
        // Spanner's timestamps begin a day later.
        ("read:0000-12-31T00:00:00Z", timestamp),
    ] {
        let error = parse_read_bound(value).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        let expected = format!("option spanner.read.staleness: {value:?} {problem}");
        assert!(error.message.starts_with(&expected), "{}", error.message);
    }
}
