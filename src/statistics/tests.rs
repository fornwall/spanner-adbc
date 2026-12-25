use super::*;
use crate::nested::tests::{batch, string_columns, text};
use adbc_core::constants::{
    ADBC_STATISTIC_DISTINCT_COUNT_KEY as DISTINCT, ADBC_STATISTIC_NULL_COUNT_KEY as NULLS,
    ADBC_STATISTIC_ROW_COUNT_KEY as ROWS,
};
use arrow_array::StructArray;

#[test]
fn statistics_are_nested_by_schema() {
    let statistic = |column: Option<&str>, key, value| Statistic {
        table: "T".into(),
        column: column.map(Into::into),
        key,
        value,
    };
    let statistics = vec![statistic(None, ROWS, 42), statistic(Some("C"), NULLS, 3)];
    let db_schema = "s".into();
    let schemas = vec![SchemaStatistics {
        db_schema,
        statistics,
    }];
    let expected = "{catalog_name: db, catalog_db_schemas: [\
         {db_schema_name: s, db_schema_statistics: [\
         {table_name: T, statistic_key: 6, statistic_value: 42, statistic_is_approximate: false}, \
         {table_name: T, column_name: C, statistic_key: 5, statistic_value: 3, \
         statistic_is_approximate: false}]}]}";
    let none = "{catalog_name: db, catalog_db_schemas: []}";
    for (schemas, expected) in [(schemas, expected), (vec![], none)] {
        let batch = build("db", schemas).unwrap();
        assert_eq!(batch.schema(), *GET_STATISTICS_SCHEMA);
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(text(&StructArray::from(batch), 0), expected);
    }
}

/// A plan names the statistic in each column of its query's result.
#[test]
fn a_table_is_counted_in_one_query() {
    // `Empty` has no visible columns.
    let discovery = [
        "|Empty|-|-",
        "|T|Id|INT64",
        "|T|Tags|ARRAY<INT64>",
        "s|T|Id|INT64",
    ];
    let prepared = prepare_queries(&batch(string_columns(&discovery))).unwrap();
    let id = [
        (None, ROWS),
        (Some("Id".to_owned()), NULLS),
        (Some("Id".to_owned()), DISTINCT),
    ];
    let tags = (Some("Tags".to_owned()), NULLS);
    let expected = [
        (
            ("", "Empty"),
            "SELECT COUNT(*) FROM `Empty`",
            id[..1].to_vec(),
        ),
        (
            ("", "T"),
            "SELECT COUNT(*), COUNTIF(`Id` IS NULL), COUNT(DISTINCT `Id`), \
             COUNTIF(`Tags` IS NULL) FROM `T`",
            [&id[..], &[tags]].concat(),
        ),
        (
            ("s", "T"),
            "SELECT COUNT(*), COUNTIF(`Id` IS NULL), COUNT(DISTINCT `Id`) FROM `s`.`T`",
            id.to_vec(),
        ),
    ];
    assert_eq!(prepared.len(), expected.len());
    for (query, (table, sql, plan)) in prepared.into_iter().zip(expected) {
        assert_eq!((&*query.schema, &*query.table), table);
        assert_eq!((&*query.sql, query.plan), (sql, plan));
    }
}

/// The most columns a table can have need more functions than a query may use.
#[test]
fn a_wide_table_is_counted_in_several_queries() {
    let names: Vec<String> = (0..1_024).map(|i| format!("c{i}")).collect();
    let columns: Vec<_> = names.iter().map(|name| (name.as_str(), true)).collect();
    let queries = build_table_queries("", "Wide", &columns).unwrap();
    assert_eq!(queries.len(), 17);
    for (sql, plan) in &queries {
        assert!(plan.len() <= AGGREGATES_PER_QUERY);
        assert_eq!(sql.matches("COUNT").count(), plan.len());
    }
    let plan = queries.iter().flat_map(|(_, plan)| plan);
    let counted = plan.filter(|(_, key)| *key == NULLS);
    assert!(
        counted
            .map(|(column, _)| column.as_ref().unwrap())
            .eq(&names)
    );
}

#[test]
fn a_malformed_result_is_an_error_not_a_panic() {
    let parse = |batch: RecordBatch| {
        let plan = vec![(None, ROWS), (Some("Id".to_owned()), NULLS)];
        parse_table_statistics(&batch, "T", plan)
    };
    let counts = |columns: &[&[Option<i64>]]| {
        let column = |values: &&[Option<i64>]| Arc::new(Int64Array::from(values.to_vec())) as _;
        batch(columns.iter().map(column).collect())
    };
    let parsed = parse(counts(&[&[Some(5)], &[Some(2)]])).unwrap();
    let parsed = parsed
        .iter()
        .map(|s| (&*s.table, s.column.as_deref(), s.key, s.value));
    assert!(parsed.eq([("T", None, ROWS, 5), ("T", Some("Id"), NULLS, 2)]));
    for malformed in [
        counts(&[&[Some(5)]]),
        counts(&[&[Some(5)], &[Some(2)], &[Some(1)]]),
        counts(&[&[], &[]]),
        counts(&[&[Some(5); 2], &[Some(2); 2]]),
        counts(&[&[Some(5)], &[None]]),
        counts(&[&[Some(5)], &[Some(-1)]]),
        batch(string_columns(&["5|2"])),
    ] {
        assert_eq!(parse(malformed).err().unwrap().status, Status::Internal);
    }
}

/// COUNT(DISTINCT) over these fails the whole query. The last is a PROTO on the emulator.
#[test]
fn some_types_have_no_distinct_count() {
    for spanner_type in ["INT64", "STRING(MAX)", "BYTES(10)", "UUID"] {
        assert!(is_groupable(spanner_type), "{spanner_type}");
    }
    for spanner_type in [
        "ARRAY<INT64>",
        "STRUCT<a INT64>",
        "JSON",
        "TOKENLIST",
        "INTERVAL",
        "PROTO<a.B>",
        "`a.B`",
    ] {
        assert!(!is_groupable(spanner_type), "{spanner_type}");
    }
}
