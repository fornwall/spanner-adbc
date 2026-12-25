use super::*;
use adbc_core::error::Status;

#[test]
fn parses_exact_lowercase_priorities() {
    for (input, expected) in [
        ("low", Priority::Low),
        ("medium", Priority::Medium),
        ("high", Priority::High),
    ] {
        assert_eq!(parse_priority(input).unwrap(), expected, "{input}");
    }
}

#[test]
fn rejects_unknown_priorities() {
    for bad in [
        "urgent",
        "0",
        "priority_high",
        "hi gh",
        "médium",
        "HIGH",
        "High",
        "Medium",
        "LOW",
    ] {
        let error = parse_priority(bad).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{bad}");
    }
}

#[test]
fn parses_max_commit_delay_with_units_and_enforces_the_500ms_cap() {
    assert_eq!(
        parse_max_commit_delay("0.2s").unwrap(),
        Duration::from_millis(200)
    );
    assert_eq!(
        parse_max_commit_delay("200ms").unwrap(),
        Duration::from_millis(200)
    );
    assert_eq!(parse_max_commit_delay("0").unwrap(), Duration::ZERO);
    assert_eq!(
        parse_max_commit_delay("500ms").unwrap(),
        Duration::from_millis(500)
    );
    for bad in ["501ms", "1s", "0.6s", "-1ms", "abc", "1x"] {
        let error = parse_max_commit_delay(bad).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{bad}");
    }
}

#[test]
fn commit_stats_sink_records_most_recent_and_ignores_none() {
    let sink = CommitStats::default();
    assert_eq!(sink.mutation_count(), None);

    sink.record(None);
    assert_eq!(sink.mutation_count(), None);

    sink.record(Some(5));
    assert_eq!(sink.mutation_count(), Some(5));
    sink.record(Some(9));
    assert_eq!(sink.mutation_count(), Some(9));
    sink.record(None);
    assert_eq!(sink.mutation_count(), Some(9));

    // Clones share the cell.
    let clone = sink.clone();
    sink.record(Some(11));
    assert_eq!(clone.mutation_count(), Some(11));
}
