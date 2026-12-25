use super::*;
use adbc_core::constants::{
    ADBC_STATISTIC_DISTINCT_COUNT_KEY, ADBC_STATISTIC_NULL_COUNT_KEY, ADBC_STATISTIC_ROW_COUNT_KEY,
};
use adbc_core::schemas::GET_STATISTICS_SCHEMA;
use arrow_array::{ListArray, StructArray, UnionArray};

const CATALOG: &str = "adbc-test";

/// The statistics of the first db schema in a [`build`] result.
fn only_schema_statistics(batch: &RecordBatch) -> StructArray {
    let list = |array: &dyn Array| {
        array
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("a list")
            .value(0)
    };
    let db_schemas = list(batch.column(1).as_ref());
    let db_schemas = db_schemas.as_any().downcast_ref::<StructArray>().unwrap();
    let stats = list(
        db_schemas
            .column_by_name("db_schema_statistics")
            .unwrap()
            .as_ref(),
    );
    stats
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap()
        .clone()
}

/// Statistics are exact counts, so `statistic_is_approximate` is always false.
#[test]
fn build_reports_each_statistic_exactly_and_never_as_approximate() {
    let schemas = vec![SchemaStatistics {
        db_schema: String::new(),
        statistics: vec![
            Statistic {
                table: "Users".into(),
                column: None,
                key: ADBC_STATISTIC_ROW_COUNT_KEY,
                value: 42,
            },
            Statistic {
                table: "Users".into(),
                column: Some("Name".into()),
                key: ADBC_STATISTIC_NULL_COUNT_KEY,
                value: 3,
            },
        ],
    }];
    let batch = build(CATALOG, schemas).unwrap();
    assert_eq!(batch.schema(), GET_STATISTICS_SCHEMA.clone());
    assert_eq!(batch.num_rows(), 1); // one catalog

    let stats = only_schema_statistics(&batch);
    assert_eq!(stats.len(), 2);
    let column = |name: &str| stats.column_by_name(name).unwrap().clone();
    let tables = column("table_name");
    let tables = tables.as_any().downcast_ref::<StringArray>().unwrap();
    let columns = column("column_name");
    let columns = columns.as_any().downcast_ref::<StringArray>().unwrap();
    let keys = column("statistic_key");
    let keys = keys.as_any().downcast_ref::<Int16Array>().unwrap();
    let approximate = column("statistic_is_approximate");
    let approximate = approximate.as_any().downcast_ref::<BooleanArray>().unwrap();
    let values = column("statistic_value");
    let values = values.as_any().downcast_ref::<UnionArray>().unwrap();
    let int64 = |row: usize| -> i64 {
        assert_eq!(values.type_id(row), INT64_BRANCH, "row {row}");
        let child = values.value(row);
        child
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    };

    assert_eq!(tables.value(0), "Users");
    assert!(columns.is_null(0), "ROW_COUNT is a table-level statistic");
    assert_eq!(keys.value(0), ADBC_STATISTIC_ROW_COUNT_KEY);
    assert_eq!(int64(0), 42);
    assert_eq!(tables.value(1), "Users");
    assert_eq!(columns.value(1), "Name");
    assert_eq!(keys.value(1), ADBC_STATISTIC_NULL_COUNT_KEY);
    assert_eq!(int64(1), 3);

    assert!(
        (0..stats.len()).all(|row| !approximate.value(row)),
        "every reported statistic is exact"
    );
}

/// `plan[i]` names the statistic at result column `i`.
#[test]
fn build_table_queries_pairs_each_aggregate_with_its_plan_entry() {
    let columns = vec![
        ("Id", true),
        // Not groupable, like an ARRAY column: no COUNT(DISTINCT).
        ("Tags", false),
        ("Name", true),
    ];
    let [(sql, plan)] = &build_table_queries("", "Users", &columns).unwrap()[..] else {
        panic!("one query is enough")
    };
    assert_eq!(
        sql,
        "SELECT COUNT(*), COUNTIF(`Id` IS NULL), COUNT(DISTINCT `Id`), \
         COUNTIF(`Tags` IS NULL), COUNTIF(`Name` IS NULL), COUNT(DISTINCT `Name`) \
         FROM `Users`"
    );
    assert_eq!(
        *plan,
        [
            (None, ADBC_STATISTIC_ROW_COUNT_KEY),
            (Some("Id".to_string()), ADBC_STATISTIC_NULL_COUNT_KEY),
            (Some("Id".to_string()), ADBC_STATISTIC_DISTINCT_COUNT_KEY),
            (Some("Tags".to_string()), ADBC_STATISTIC_NULL_COUNT_KEY),
            (Some("Name".to_string()), ADBC_STATISTIC_NULL_COUNT_KEY),
            (Some("Name".to_string()), ADBC_STATISTIC_DISTINCT_COUNT_KEY),
        ]
    );

    // A non-empty schema qualifies the table; a table with no columns is just the row count.
    assert_eq!(
        build_table_queries("app", "Users", &[]).unwrap(),
        [(
            "SELECT COUNT(*) FROM `app`.`Users`".to_string(),
            vec![(None, ADBC_STATISTIC_ROW_COUNT_KEY)]
        )]
    );
}

/// The most columns a table can have need more functions than a query may use.
#[test]
fn a_wide_table_gets_several_queries() {
    let names: Vec<String> = (0..1_024).map(|i| format!("c{i}")).collect();
    let columns: Vec<_> = names.iter().map(|name| (name.as_str(), true)).collect();
    let queries = build_table_queries("", "Wide", &columns).unwrap();
    assert_eq!(queries.len(), 17);
    for (sql, plan) in &queries {
        assert!(plan.len() <= AGGREGATES_PER_QUERY);
        assert_eq!(sql.matches("COUNT").count(), plan.len());
    }
    let plan = queries.iter().flat_map(|(_, plan)| plan);
    let null_counts = plan.filter(|(_, key)| *key == ADBC_STATISTIC_NULL_COUNT_KEY);
    assert!(
        null_counts
            .map(|(column, _)| column.as_ref().unwrap())
            .eq(&names)
    );
}

#[test]
fn prepare_queries_groups_discovery_rows_by_table() {
    let strings = |values: Vec<Option<&str>>| Arc::new(StringArray::from(values)) as ArrayRef;
    // `Empty` has no visible columns, so its row has NULL columns.
    let discovery = RecordBatch::try_from_iter([
        ("TABLE_SCHEMA", strings(vec![Some(""); 3])),
        (
            "TABLE_NAME",
            strings(vec![Some("Empty"), Some("Users"), Some("Users")]),
        ),
        ("COLUMN_NAME", strings(vec![None, Some("Id"), Some("Tags")])),
        (
            "SPANNER_TYPE",
            strings(vec![None, Some("INT64"), Some("ARRAY<INT64>")]),
        ),
    ])
    .unwrap();

    let prepared = prepare_queries(&discovery).unwrap();
    let tables: Vec<_> = prepared
        .iter()
        .map(|p| (p.table.as_str(), p.sql.as_str()))
        .collect();
    assert_eq!(
        tables,
        [
            ("Empty", "SELECT COUNT(*) FROM `Empty`"),
            (
                "Users",
                "SELECT COUNT(*), COUNTIF(`Id` IS NULL), COUNT(DISTINCT `Id`), \
                 COUNTIF(`Tags` IS NULL) FROM `Users`"
            ),
        ]
    );
}

/// Distinct counts catch an off-by-one between `plan` and the result columns, which would
/// silently report one statistic's value as another's.
#[test]
fn parse_table_statistics_reads_each_plan_entry_at_its_own_aggregate() {
    let columns = vec![("Id", true), ("Tags", false)];
    let (_, plan) = build_table_queries("", "Users", &columns)
        .unwrap()
        .remove(0);
    // COUNT(*), COUNTIF(Id IS NULL), COUNT(DISTINCT Id), COUNTIF(Tags IS NULL).
    let counts = [100i64, 7, 93, 11];
    let batch = RecordBatch::try_from_iter(counts.iter().enumerate().map(|(i, c)| {
        (
            format!("f{i}"),
            Arc::new(Int64Array::from(vec![*c])) as ArrayRef,
        )
    }))
    .unwrap();

    let stats = parse_table_statistics(&batch, "Users", plan).unwrap();
    let seen: Vec<(Option<&str>, i16, i64)> = stats
        .iter()
        .map(|s| (s.column.as_deref(), s.key, s.value))
        .collect();
    assert_eq!(
        seen,
        vec![
            (None, ADBC_STATISTIC_ROW_COUNT_KEY, 100),
            (Some("Id"), ADBC_STATISTIC_NULL_COUNT_KEY, 7),
            (Some("Id"), ADBC_STATISTIC_DISTINCT_COUNT_KEY, 93),
            (Some("Tags"), ADBC_STATISTIC_NULL_COUNT_KEY, 11),
        ]
    );
    assert!(stats.iter().all(|s| s.table == "Users"));
}

/// A malformed aggregate result is an `Internal` error; nothing may panic across the C ABI.
#[test]
fn parse_table_statistics_rejects_malformed_aggregates() {
    let counts = |columns: Vec<Vec<Option<i64>>>| {
        RecordBatch::try_from_iter(columns.into_iter().enumerate().map(|(i, values)| {
            (
                format!("c{i}"),
                Arc::new(Int64Array::from(values)) as ArrayRef,
            )
        }))
        .unwrap()
    };
    let row_count = || vec![(None, ADBC_STATISTIC_ROW_COUNT_KEY)];
    let null_count = || {
        let mut plan = row_count();
        plan.push((Some("Id".to_string()), ADBC_STATISTIC_NULL_COUNT_KEY));
        plan
    };
    let string_aggregate = RecordBatch::try_from_iter([
        ("c0", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("c1", Arc::new(StringArray::from(vec!["3"])) as ArrayRef),
    ])
    .unwrap();
    let cases = [
        (
            "two rows",
            counts(vec![vec![Some(1), Some(2)], vec![Some(3), Some(4)]]),
            null_count(),
        ),
        (
            "a missing aggregate",
            counts(vec![vec![Some(1)]]),
            null_count(),
        ),
        (
            "an extra aggregate",
            counts(vec![vec![Some(1)], vec![Some(0)]]),
            row_count(),
        ),
        ("a string aggregate", string_aggregate, null_count()),
        ("a NULL count", counts(vec![vec![None]]), row_count()),
        (
            "a negative count",
            counts(vec![vec![Some(-1)]]),
            row_count(),
        ),
        (
            "no columns",
            RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())),
            row_count(),
        ),
    ];
    for (case, batch, plan) in cases {
        let Err(error) = parse_table_statistics(&batch, "Users", plan) else {
            panic!("{case} must be rejected")
        };
        assert_eq!(error.status, Status::Internal, "{case}");
    }
}

#[test]
fn groupable_types() {
    for t in [
        "INT64",
        "STRING(MAX)",
        "BOOL",
        "BYTES(10)",
        "NUMERIC",
        "TIMESTAMP",
        "DATE",
        // Verified on the emulator.
        "UUID",
    ] {
        assert!(is_groupable(t), "{t} should be groupable");
    }
    // COUNT(DISTINCT) over these fails the scan.
    for t in [
        "ARRAY<INT64>",
        "STRUCT<a INT64>",
        "JSON",
        "TOKENLIST",
        "INTERVAL",
        "PROTO<examples.spanner.music.SingerInfo>",
        "`examples.spanner.music.SingerInfo`",
    ] {
        assert!(!is_groupable(t), "{t} should not be groupable");
    }
}

#[test]
fn empty_is_valid() {
    let batch = build(CATALOG, Vec::new()).unwrap();
    assert_eq!(batch.schema(), GET_STATISTICS_SCHEMA.clone());
    assert_eq!(batch.num_rows(), 1);
}
