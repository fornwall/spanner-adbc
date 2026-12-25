//! Exact row, null and distinct counts for
//! [`Connection::get_statistics`](adbc_core::Connection::get_statistics), one aggregate scan per
//! table, or several if it is wide. Min/max values are omitted because the statistic union cannot
//! represent every Spanner type.

use std::sync::Arc;

use adbc_core::error::{Error, Result, Status};
use adbc_core::schemas::GET_STATISTICS_SCHEMA;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int16Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, FieldRef};
use futures_util::stream::{self, StreamExt, TryStreamExt};
use google_cloud_spanner::client::DatabaseClient;

use crate::error::err;
use crate::metadata::{metadata_sql_builder, pattern_query, query_txn, str_cols};
use crate::nested::{arrow_err, dense_union, field, shape_err, strings, struct_list};
use crate::options::SharedConfig;
use crate::runtime::{CancelSignal, SharedRuntime};
use crate::sql::{qualified_table, quote_ident};

/// The `int64` branch of the `statistic_value` union (see `STATISTIC_VALUE_SCHEMA`).
const INT64_BRANCH: i8 = 0;

/// Bound concurrent aggregate scans to limit load on Spanner.
pub(crate) const STATISTICS_SCAN_CONCURRENCY: usize = 8;

/// Spanner allows 1,000 functions per query, and planning takes a time that grows with the square of
/// their number: over a minute on Omni for 1,200 aggregates, but a second for this many.
const AGGREGATES_PER_QUERY: usize = 128;

/// One computed statistic for a table (or one of its columns).
pub(crate) struct Statistic {
    pub table: String,
    /// `None` for table-level statistics such as `ROW_COUNT`.
    pub column: Option<String>,
    /// `ADBC_STATISTIC_*_KEY`.
    pub key: i16,
    pub value: i64,
}

/// The statistics of all tables in one db schema.
pub(crate) struct SchemaStatistics {
    pub db_schema: String,
    pub statistics: Vec<Statistic>,
}

/// One row per visible column of each matching base table, in ordinal order, or one row with null
/// columns for a table without any. Hidden columns, such as implicit `rowid` keys, are omitted as in
/// `get_objects`.
const DISCOVERY_SQL: &str = "SELECT t.TABLE_SCHEMA, t.TABLE_NAME, c.COLUMN_NAME, c.SPANNER_TYPE \
     FROM INFORMATION_SCHEMA.TABLES AS t \
     LEFT JOIN INFORMATION_SCHEMA.COLUMNS AS c \
       ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME \
      AND NOT CAST(c.IS_HIDDEN AS BOOL) \
     WHERE t.TABLE_TYPE = 'BASE TABLE' \
       AND t.TABLE_SCHEMA LIKE @schema AND t.TABLE_NAME LIKE @table \
     ORDER BY t.TABLE_SCHEMA, t.TABLE_NAME, c.ORDINAL_POSITION";

/// Compute exact statistics for the base tables matching the `LIKE` filters: `ROW_COUNT` per
/// table, and per column `NULL_COUNT` plus `DISTINCT_COUNT` for groupable types.
pub(crate) fn collect_statistics(
    runtime: &SharedRuntime,
    client: &DatabaseClient,
    cancel: &CancelSignal,
    config: &SharedConfig,
    db_schema: Option<&str>,
    table_name: Option<&str>,
) -> Result<Vec<SchemaStatistics>> {
    let bound = config.read_staleness.multi_use_timestamp_bound();
    let discovery = pattern_query(
        config,
        DISCOVERY_SQL,
        &[("schema", db_schema), ("table", table_name)],
    );
    // One cancel signal and query deadline cover discovery and every scan, as for `get_objects`.
    let (prepared, batches) = config
        .timeouts
        .block_on_query(runtime, cancel, async move || {
            // Discovery and aggregate scans share one snapshot, including for stale reads.
            let txn = crate::staleness::multi_use(client, bound).await?;
            let prepared = prepare_queries(&query_txn(&txn, discovery).await?)?;
            // `buffered` keeps input order.
            let batches: Vec<RecordBatch> = stream::iter(
                prepared
                    .iter()
                    .map(|p| query_txn(&txn, metadata_sql_builder(config, p.sql.as_str()))),
            )
            .buffered(STATISTICS_SCAN_CONCURRENCY)
            .try_collect()
            .await?;
            Ok::<_, Error>((prepared, batches))
        })?;

    // Discovery orders by schema, so each schema's queries are adjacent.
    let mut schemas: Vec<SchemaStatistics> = Vec::new();
    for (p, batch) in prepared.into_iter().zip(batches) {
        let stats = parse_table_statistics(&batch, &p.table, p.plan)?;
        match schemas.last_mut() {
            Some(last) if last.db_schema == p.schema => last.statistics.extend(stats),
            _ => schemas.push(SchemaStatistics {
                db_schema: p.schema,
                statistics: stats,
            }),
        }
    }
    Ok(schemas)
}

/// Build the aggregate queries of all discovered base tables.
fn prepare_queries(discovery: &RecordBatch) -> Result<Vec<PreparedQuery>> {
    let [schema, table, column, spanner_type] = str_cols(discovery)?;
    let name = |r: usize| (schema.value(r), table.value(r));
    let rows: Vec<usize> = (0..discovery.num_rows()).collect();
    let mut queries = Vec::new();
    // Each table's rows are adjacent: discovery orders by schema and table.
    for rows in rows.chunk_by(|&a, &b| name(a) == name(b)) {
        let (schema, table) = name(rows[0]);
        let columns: Vec<(&str, bool)> = rows
            .iter()
            .filter(|&&r| column.is_valid(r))
            .map(|&r| (column.value(r), is_groupable(spanner_type.value(r))))
            .collect();
        for (sql, plan) in build_table_queries(schema, table, &columns)? {
            queries.push(PreparedQuery {
                schema: schema.to_string(),
                table: table.to_string(),
                sql,
                plan,
            });
        }
    }
    Ok(queries)
}

/// The (column, statistic key) of each result column, with no column for a table-level statistic.
type Plan = Vec<(Option<String>, i16)>;

/// An aggregate query over one table, prepared but not yet run.
struct PreparedQuery {
    schema: String,
    table: String,
    sql: String,
    plan: Plan,
}

/// Build the aggregate queries of one table, each with its [`Plan`]: `COUNT(*)`, and per column
/// `COUNTIF(... IS NULL)` and (if groupable) `COUNT(DISTINCT ...)`.
fn build_table_queries(
    schema: &str,
    table: &str,
    columns: &[(&str, bool)],
) -> Result<Vec<(String, Plan)>> {
    use adbc_core::constants::{
        ADBC_STATISTIC_DISTINCT_COUNT_KEY, ADBC_STATISTIC_NULL_COUNT_KEY,
        ADBC_STATISTIC_ROW_COUNT_KEY,
    };

    let mut aggregates = vec![("COUNT(*)".to_string(), (None, ADBC_STATISTIC_ROW_COUNT_KEY))];
    for &(name, groupable) in columns {
        let quoted = quote_ident(name)?;
        let mut add = |sql, key| aggregates.push((sql, (Some(name.to_string()), key)));
        add(
            format!("COUNTIF({quoted} IS NULL)"),
            ADBC_STATISTIC_NULL_COUNT_KEY,
        );
        if groupable {
            add(
                format!("COUNT(DISTINCT {quoted})"),
                ADBC_STATISTIC_DISTINCT_COUNT_KEY,
            );
        }
    }
    let table = qualified_table(Some(schema), table)?;
    let queries = aggregates.chunks(AGGREGATES_PER_QUERY).map(|chunk| {
        let (exprs, plan): (Vec<_>, Plan) = chunk.iter().cloned().unzip();
        (format!("SELECT {} FROM {table}", exprs.join(", ")), plan)
    });
    Ok(queries.collect())
}

/// Extract the statistics in `plan` from the single row that an aggregate query returns.
fn parse_table_statistics(batch: &RecordBatch, table: &str, plan: Plan) -> Result<Vec<Statistic>> {
    if batch.num_rows() != 1 || batch.num_columns() != plan.len() {
        return Err(err(
            "statistic aggregate has an unexpected number of rows or columns",
            Status::Internal,
        ));
    }
    plan.into_iter()
        .enumerate()
        .map(|(index, (column, key))| {
            let counts = crate::metadata::column::<Int64Array>(batch, index)?;
            if counts.is_null(0) || counts.value(0) < 0 {
                return Err(err(
                    "statistic aggregate is not a non-null, non-negative integer",
                    Status::Internal,
                ));
            }
            Ok(Statistic {
                table: table.to_string(),
                column,
                key,
                value: counts.value(0),
            })
        })
        .collect()
}

/// Whether a SPANNER_TYPE supports COUNT(DISTINCT). Unsupported types must be skipped
/// or the entire table scan fails.
fn is_groupable(t: &str) -> bool {
    !(t.starts_with("ARRAY")
        || t.starts_with("STRUCT")
        || t.starts_with("PROTO")
        // The emulator gives PROTO and ENUM types alike as a name in backticks.
        || t.starts_with('`')
        || t == "JSON"
        || t == "TOKENLIST"
        || t == "INTERVAL")
}

/// Build the `get_statistics` batch for `catalog`, the connection's only catalog.
pub(crate) fn build(catalog: &str, schemas: Vec<SchemaStatistics>) -> Result<RecordBatch> {
    let out_schema = GET_STATISTICS_SCHEMA.clone();
    let db_schemas_field = field(out_schema.fields(), "catalog_db_schemas")?;
    let db_schemas = struct_list(&db_schemas_field, &[schemas.len()], None, &|f| {
        Ok(match f.name().as_str() {
            "db_schema_name" => Some(strings(schemas.iter().map(|s| s.db_schema.as_str()))),
            "db_schema_statistics" => Some(statistics_list(f, &schemas)?),
            _ => None,
        })
    })?;
    RecordBatch::try_new(out_schema, vec![strings([catalog]), db_schemas]).map_err(arrow_err)
}

/// Each schema's `db_schema_statistics`. All values are exact integers.
fn statistics_list(field: &FieldRef, schemas: &[SchemaStatistics]) -> Result<ArrayRef> {
    let lengths: Vec<usize> = schemas.iter().map(|s| s.statistics.len()).collect();
    let stats: Vec<&Statistic> = schemas.iter().flat_map(|s| &s.statistics).collect();
    struct_list(field, &lengths, None, &|f| {
        Ok(Some(match f.name().as_str() {
            "table_name" => strings(stats.iter().map(|s| s.table.as_str())),
            // NULL for table-level statistics.
            "column_name" => Arc::new(StringArray::from_iter(
                stats.iter().map(|s| s.column.as_deref()),
            )),
            "statistic_key" => Arc::new(Int16Array::from_iter_values(stats.iter().map(|s| s.key))),
            "statistic_value" => {
                let DataType::Union(union_fields, _) = f.data_type() else {
                    return Err(shape_err("`statistic_value` to be a union"));
                };
                let values: ArrayRef =
                    Arc::new(Int64Array::from_iter_values(stats.iter().map(|s| s.value)));
                // Every value is in the `int64` branch; `dense_union` leaves the others empty.
                dense_union(
                    union_fields,
                    &[(INT64_BRANCH, values)],
                    vec![INT64_BRANCH; stats.len()],
                    (0..stats.len() as i32).collect(),
                )?
            }
            "statistic_is_approximate" => Arc::new(BooleanArray::from(vec![false; stats.len()])),
            _ => return Ok(None),
        }))
    })
}

#[cfg(test)]
mod tests;
