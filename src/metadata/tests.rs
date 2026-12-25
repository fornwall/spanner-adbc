use super::*;
use arrow_array::Int64Array;

/// ADBC patterns have no escape character.
#[test]
fn patterns_match_whole_characters() {
    for (pattern, matching, others) in [
        ("", &[""][..], &["x"][..]),
        ("Singers", &["Singers"], &["singers", "Singers2"]),
        ("%", &["", "anything", "%foo"], &[]),
        ("Sing%", &["Singers", "Sing"], &["sing"]),
        ("a%", &["a%b"], &["ba"]),
        ("%a%a%", &["banana"], &["ban"]),
        ("_", &["é", "🦀"], &["", "éé"]),
        ("日%語", &["日本語", "日語", "日本語日本語"], &["日本"]),
        ("é_é", &["éaé"], &["été été"]),
        (r"\_", &[r"\x"], &["_"]),
    ] {
        for value in matching {
            assert!(like_match(pattern, value), "{pattern:?} {value:?}");
        }
        for value in others {
            assert!(!like_match(pattern, value), "{pattern:?} {value:?}");
        }
    }
}

/// adbc.h defines an empty catalog as the objects without one, which Spanner doesn't have.
#[test]
fn lookups_take_only_the_database_as_their_catalog() {
    let catalog = database_catalog("projects/p/instances/i/databases/d");
    for requested in [None, Some("d")] {
        check_lookup_catalog(requested, catalog).unwrap();
    }
    for requested in ["other", ""] {
        let error = check_lookup_catalog(Some(requested), catalog).unwrap_err();
        assert_eq!(error.status, Status::NotFound);
        assert_eq!(
            error.message,
            format!("catalog {requested:?} not found: this connection has only the catalog \"d\"")
        );
    }
}

/// A result that doesn't match its query is an error, because a panic must not reach the C ABI.
#[test]
fn a_missing_or_mistyped_column_is_an_error() {
    let strings = std::sync::Arc::new(StringArray::from(vec!["x"])) as _;
    let batch = RecordBatch::try_from_iter([("c", strings)]).unwrap();
    assert_eq!(str_cols::<1>(&batch).unwrap()[0].value(0), "x");
    let missing = str_cols::<2>(&batch).unwrap_err();
    let mistyped = column::<Int64Array>(&batch, 0).unwrap_err();
    for (error, index) in [(missing, 1), (mistyped, 0)] {
        assert_eq!(error.status, Status::Internal);
        assert!(
            error.message.contains(&format!("column {index} ")),
            "{error}"
        );
    }
}
