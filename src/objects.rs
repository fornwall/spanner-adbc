//! Builds the nested [`Connection::get_objects`](adbc_core::Connection::get_objects) result from
//! `INFORMATION_SCHEMA`.
//!
//! Levels below the requested [`ObjectDepth`] are null. Lists at or above it are always valid,
//! possibly empty: per the ADBC spec, a filter that matches nothing still yields the parent
//! skeleton.

use std::collections::HashMap;
use std::sync::Arc;

use adbc_core::error::Result;
use adbc_core::options::ObjectDepth;
use adbc_core::schemas::GET_OBJECTS_SCHEMA;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
    new_null_array,
};
use arrow_buffer::NullBuffer;
use arrow_schema::FieldRef;
use futures_util::try_join;
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::types;

use crate::metadata::{column, pattern_query, query_txn, str_cols};
use crate::nested::{arrow_err, field, list_item, list_of, strings, struct_list};
use crate::options::SharedConfig;
use crate::runtime::{CancelSignal, SharedRuntime};

/// A column of a table, as returned by `get_objects`.
struct Column<'a> {
    name: &'a str,
    ordinal: i32,
    nullable: bool,
    /// `SPANNER_TYPE`, e.g. `STRING(MAX)`; reported as `xdbc_type_name`.
    type_name: &'a str,
    /// The `DEFAULT` expression.
    default: Option<&'a str>,
    generated: bool,
    /// An identity column, which Spanner fills from a sequence.
    identity: bool,
}

/// A column that a foreign key references.
struct Usage<'a> {
    db_schema: &'a str,
    table: &'a str,
    column: &'a str,
}

/// A constraint on a table.
struct Constraint<'a> {
    name: &'a str,
    /// `CHECK`, `FOREIGN KEY`, `PRIMARY KEY` or `UNIQUE`.
    constraint_type: &'a str,
    /// Key columns in key order, or the columns a check constraint reads, by name.
    columns: Vec<&'a str>,
    /// A foreign key's referenced columns, in the order of `columns`. `None` for other
    /// constraints, which the spec reports with a null usage list.
    usages: Option<Vec<Usage<'a>>>,
}

/// A table with its columns and constraints.
struct Table<'a> {
    name: &'a str,
    table_type: &'a str,
    columns: Vec<Column<'a>>,
    constraints: Vec<Constraint<'a>>,
}

/// A database schema with its tables.
struct DbSchema<'a> {
    name: &'a str,
    tables: Vec<Table<'a>>,
}

/// `get_objects` filters: ADBC `LIKE` patterns for names and an exact-match list of table types.
/// `None` means no filter. So does an empty `table_type` list, as in the C++ reference drivers;
/// the Go and Python driver managers pass an empty list as NULL.
pub(crate) struct ObjectFilters<'a> {
    pub db_schema: Option<&'a str>,
    pub table_name: Option<&'a str>,
    pub table_type: Option<&'a [&'a str]>,
    pub column_name: Option<&'a str>,
}

// The `get_objects` queries. Each SELECT list starts with its string columns, in the order
// `assemble` reads them.

/// Each schema, without its tables.
const SCHEMAS_SQL: &str = "SELECT SCHEMA_NAME, CAST(NULL AS STRING) AS TABLE_NAME, \
     CAST(NULL AS STRING) AS TABLE_TYPE \
     FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME LIKE @schema ORDER BY SCHEMA_NAME";

/// One row per table, or one row with a null table for a schema without any.
const TABLES_SQL: &str = "SELECT s.SCHEMA_NAME, t.TABLE_NAME, t.TABLE_TYPE \
     FROM INFORMATION_SCHEMA.SCHEMATA AS s \
     LEFT JOIN INFORMATION_SCHEMA.TABLES AS t \
       ON t.TABLE_SCHEMA = s.SCHEMA_NAME AND t.TABLE_NAME LIKE @table \
      AND (ARRAY_LENGTH(@types) = 0 OR t.TABLE_TYPE IN UNNEST(@types)) \
     WHERE s.SCHEMA_NAME LIKE @schema ORDER BY s.SCHEMA_NAME, t.TABLE_NAME";

/// Keeps only the columns `SELECT *` returns, so `get_objects` agrees with `get_table_schema`.
/// Spanner hides the implicit `rowid` key that bulk ingest creates for tables without a primary
/// key (see [`bind::create_table_sql`](crate::bind::create_table_sql)).
///
/// `IS_HIDDEN` is documented as the `STRING` `"TRUE"`/`"FALSE"`, but the emulator types it as a
/// `BOOL`; the `CAST` accepts both.
const COLUMNS_SQL: &str = "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, IS_NULLABLE, \
     SPANNER_TYPE, COLUMN_DEFAULT, IS_GENERATED, IS_IDENTITY, ORDINAL_POSITION \
     FROM INFORMATION_SCHEMA.COLUMNS \
     WHERE NOT CAST(IS_HIDDEN AS BOOL) \
       AND TABLE_SCHEMA LIKE @schema AND TABLE_NAME LIKE @table AND COLUMN_NAME LIKE @column \
     ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION";

/// One row per constraint column, with the column a foreign key column references.
/// `POSITION_IN_UNIQUE_CONSTRAINT` is that column's position in the referenced constraint. Check
/// constraints have no key columns, so their columns come from `CONSTRAINT_COLUMN_USAGE`. A
/// constraint without columns is one row with null columns.
///
/// Keeps the constraint types the ADBC spec defines, which leaves out placement keys. Drops the
/// check Spanner lists for each NOT NULL column, which `xdbc_nullable` already reports; DDL can't
/// use its `CK_IS_NOT_NULL_` prefix. Also drops constraints on hidden columns, so no constraint
/// names a column `get_objects` omits.
///
/// A table without a primary key gets a `PK_<table>` primary key on its hidden `rowid`.
/// `CONSTRAINT_COLUMN_USAGE` names that column, and for a foreign key the referenced columns,
/// which are never hidden.
const CONSTRAINTS_SQL: &str = "SELECT tc.TABLE_SCHEMA, tc.TABLE_NAME, tc.CONSTRAINT_NAME, \
     tc.CONSTRAINT_TYPE, COALESCE(k.COLUMN_NAME, ck.COLUMN_NAME) AS COLUMN_NAME, \
     rk.TABLE_SCHEMA AS REF_SCHEMA, rk.TABLE_NAME AS REF_TABLE, rk.COLUMN_NAME AS REF_COLUMN \
     FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS AS tc \
     LEFT JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS k \
       ON k.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA AND k.CONSTRAINT_NAME = tc.CONSTRAINT_NAME \
     LEFT JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE AS ck \
       ON tc.CONSTRAINT_TYPE = 'CHECK' AND ck.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA \
      AND ck.CONSTRAINT_NAME = tc.CONSTRAINT_NAME \
     LEFT JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS AS r \
       ON r.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA AND r.CONSTRAINT_NAME = tc.CONSTRAINT_NAME \
     LEFT JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS rk \
       ON rk.CONSTRAINT_SCHEMA = r.UNIQUE_CONSTRAINT_SCHEMA \
      AND rk.CONSTRAINT_NAME = r.UNIQUE_CONSTRAINT_NAME \
      AND rk.ORDINAL_POSITION = k.POSITION_IN_UNIQUE_CONSTRAINT \
     WHERE tc.CONSTRAINT_TYPE IN ('CHECK', 'FOREIGN KEY', 'PRIMARY KEY', 'UNIQUE') \
       AND NOT STARTS_WITH(tc.CONSTRAINT_NAME, 'CK_IS_NOT_NULL_') \
       AND NOT EXISTS ( \
         SELECT 1 FROM INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE AS cu \
         JOIN INFORMATION_SCHEMA.COLUMNS AS c \
           ON c.TABLE_SCHEMA = cu.TABLE_SCHEMA AND c.TABLE_NAME = cu.TABLE_NAME \
          AND c.COLUMN_NAME = cu.COLUMN_NAME \
         WHERE cu.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA \
           AND cu.CONSTRAINT_NAME = tc.CONSTRAINT_NAME \
           AND CAST(c.IS_HIDDEN AS BOOL)) \
       AND tc.TABLE_SCHEMA LIKE @schema AND tc.TABLE_NAME LIKE @table \
     ORDER BY tc.TABLE_SCHEMA, tc.TABLE_NAME, tc.CONSTRAINT_NAME, k.ORDINAL_POSITION, \
       ck.COLUMN_NAME";

/// Query `INFORMATION_SCHEMA` and build the `get_objects` batch for `catalog`, the connection's
/// only catalog.
pub(crate) fn get_objects(
    runtime: &SharedRuntime,
    client: &DatabaseClient,
    cancel: &CancelSignal,
    config: &SharedConfig,
    catalog: &str,
    depth: ObjectDepth,
    filters: &ObjectFilters<'_>,
) -> Result<RecordBatch> {
    if depth == ObjectDepth::Catalogs {
        return build(depth, catalog, &[]);
    }
    let schema = ("schema", filters.db_schema);
    let table = ("table", filters.table_name);
    let column = ("column", filters.column_name);
    let tables = if depth == ObjectDepth::Schemas {
        pattern_query(config, SCHEMAS_SQL, &[schema])
    } else {
        pattern_query(config, TABLES_SQL, &[schema, table]).add_typed_param(
            "types",
            filters.table_type.unwrap_or_default().to_vec(),
            types::array(types::string()),
        )
    };
    let columns = pattern_query(config, COLUMNS_SQL, &[schema, table, column]);
    let constraints = pattern_query(config, CONSTRAINTS_SQL, &[schema, table]);

    let bound = config.read_staleness.multi_use_timestamp_bound();
    let (tables, details) = config.timeouts.block_on_query(runtime, cancel, async {
        // The queries share one snapshot.
        let txn = crate::staleness::multi_use(client, bound).await?;
        let tables = query_txn(&txn, tables).await?;
        let [_, names] = str_cols(&tables)?;
        let with_columns = matches!(depth, ObjectDepth::All | ObjectDepth::Columns);
        let details = if with_columns && names.null_count() < names.len() {
            Some(try_join!(
                query_txn(&txn, columns),
                query_txn(&txn, constraints)
            )?)
        } else {
            None
        };
        Ok((tables, details))
    })?;
    build(depth, catalog, &assemble(&tables, details.as_ref())?)
}

/// Assemble the hierarchy from the rows of the tables query and, where they were queried, of the
/// columns and constraints queries. Kept apart from the I/O in [`get_objects`] so it can be tested
/// offline.
fn assemble<'a>(
    tables: &'a RecordBatch,
    details: Option<&'a (RecordBatch, RecordBatch)>,
) -> Result<Vec<DbSchema<'a>>> {
    let mut columns: HashMap<(&str, &str), Vec<Column>> = HashMap::new();
    let mut constraints: HashMap<(&str, &str), Vec<Constraint>> = HashMap::new();
    if let Some((column_rows, constraint_rows)) = details {
        let [
            schema,
            table,
            name,
            nullable,
            type_name,
            default,
            generated,
            identity,
        ] = str_cols(column_rows)?;
        let ordinal = column::<Int64Array>(column_rows, 8)?;
        for r in 0..column_rows.num_rows() {
            columns
                .entry((schema.value(r), table.value(r)))
                .or_default()
                .push(Column {
                    name: name.value(r),
                    ordinal: ordinal.value(r) as i32,
                    nullable: nullable.value(r).eq_ignore_ascii_case("YES"),
                    type_name: type_name.value(r),
                    default: default.is_valid(r).then(|| default.value(r)),
                    generated: generated.value(r) == "ALWAYS",
                    identity: identity.value(r) == "YES",
                });
        }

        let [
            schema,
            table,
            name,
            constraint_type,
            key_column,
            ref_schema,
            ref_table,
            ref_column,
        ] = str_cols(constraint_rows)?;
        for r in 0..constraint_rows.num_rows() {
            let table_constraints = constraints
                .entry((schema.value(r), table.value(r)))
                .or_default();
            // A constraint's rows are adjacent: the query orders by constraint name.
            if table_constraints
                .last()
                .is_none_or(|c| c.name != name.value(r))
            {
                table_constraints.push(Constraint {
                    name: name.value(r),
                    constraint_type: constraint_type.value(r),
                    columns: Vec::new(),
                    usages: (constraint_type.value(r) == "FOREIGN KEY").then(Vec::new),
                });
            }
            let Some(constraint) = table_constraints.last_mut() else {
                continue;
            };
            if key_column.is_valid(r) {
                constraint.columns.push(key_column.value(r));
            }
            if let Some(usages) = &mut constraint.usages
                && ref_column.is_valid(r)
            {
                usages.push(Usage {
                    db_schema: ref_schema.value(r),
                    table: ref_table.value(r),
                    column: ref_column.value(r),
                });
            }
        }
    }

    let [schema, name, table_type] = str_cols(tables)?;
    let mut table = |r: usize| {
        let key = (schema.value(r), name.value(r));
        Table {
            name: key.1,
            table_type: table_type.value(r),
            columns: columns.remove(&key).unwrap_or_default(),
            constraints: constraints.remove(&key).unwrap_or_default(),
        }
    };
    let rows: Vec<usize> = (0..tables.num_rows()).collect();
    // A schema's rows are adjacent: the query orders by schema.
    Ok(rows
        .chunk_by(|&a, &b| schema.value(a) == schema.value(b))
        .map(|rows| DbSchema {
            name: schema.value(rows[0]),
            tables: rows
                .iter()
                .copied()
                .filter(|&r| name.is_valid(r))
                .map(&mut table)
                .collect(),
        })
        .collect())
}

/// Build the `get_objects` batch for the connection's only catalog. `catalog` is also every
/// foreign-key usage's `fk_catalog`, since foreign keys cannot cross databases.
fn build(depth: ObjectDepth, catalog: &str, schemas: &[DbSchema<'_>]) -> Result<RecordBatch> {
    let out_schema = GET_OBJECTS_SCHEMA.clone();
    let db_schemas_field = field(out_schema.fields(), "catalog_db_schemas")?;
    let db_schemas = if depth == ObjectDepth::Catalogs {
        new_null_array(db_schemas_field.data_type(), 1)
    } else {
        let with_tables = depth != ObjectDepth::Schemas;
        let with_columns = matches!(depth, ObjectDepth::All | ObjectDepth::Columns);
        struct_list(&db_schemas_field, &[schemas.len()], None, |f| {
            match f.name().as_str() {
                "db_schema_name" => Ok(Some(strings(schemas.iter().map(|s| s.name)))),
                "db_schema_tables" if with_tables => {
                    tables_list(f, catalog, schemas, with_columns).map(Some)
                }
                _ => Ok(None),
            }
        })?
    };
    RecordBatch::try_new(out_schema, vec![strings([catalog]), db_schemas]).map_err(arrow_err)
}

/// Each schema's `db_schema_tables`.
fn tables_list(
    field: &FieldRef,
    catalog: &str,
    schemas: &[DbSchema],
    with_columns: bool,
) -> Result<ArrayRef> {
    let lengths: Vec<usize> = schemas.iter().map(|s| s.tables.len()).collect();
    let tables: Vec<&Table> = schemas.iter().flat_map(|s| &s.tables).collect();
    struct_list(field, &lengths, None, |f| match f.name().as_str() {
        "table_name" => Ok(Some(strings(tables.iter().map(|t| t.name)))),
        "table_type" => Ok(Some(strings(tables.iter().map(|t| t.table_type)))),
        "table_columns" if with_columns => columns_list(f, &tables).map(Some),
        "table_constraints" if with_columns => constraints_list(f, catalog, &tables).map(Some),
        _ => Ok(None),
    })
}

/// Each table's `table_columns`. The other `xdbc_*` fields stay null.
fn columns_list(field: &FieldRef, tables: &[&Table]) -> Result<ArrayRef> {
    let lengths: Vec<usize> = tables.iter().map(|t| t.columns.len()).collect();
    let columns: Vec<&Column> = tables.iter().flat_map(|t| &t.columns).collect();
    struct_list(field, &lengths, None, |f| {
        Ok(match f.name().as_str() {
            "column_name" => Some(strings(columns.iter().map(|c| c.name))),
            "ordinal_position" => Some(Arc::new(Int32Array::from_iter_values(
                columns.iter().map(|c| c.ordinal),
            ))),
            "xdbc_type_name" => Some(strings(columns.iter().map(|c| c.type_name))),
            // JDBC's `columnNoNulls` (0) and `columnNullable` (1).
            "xdbc_nullable" => Some(Arc::new(Int16Array::from_iter_values(
                columns.iter().map(|c| i16::from(c.nullable)),
            ))),
            "xdbc_column_def" => Some(Arc::new(StringArray::from_iter(
                columns.iter().map(|c| c.default),
            ))),
            "xdbc_is_nullable" => Some(strings(
                columns
                    .iter()
                    .map(|c| if c.nullable { "YES" } else { "NO" }),
            )),
            "xdbc_is_generatedcolumn" => Some(Arc::new(BooleanArray::from_iter(
                columns.iter().map(|c| Some(c.generated)),
            ))),
            "xdbc_is_autoincrement" => Some(Arc::new(BooleanArray::from_iter(
                columns.iter().map(|c| Some(c.identity)),
            ))),
            _ => None,
        })
    })
}

/// Each table's `table_constraints`.
fn constraints_list(field: &FieldRef, catalog: &str, tables: &[&Table]) -> Result<ArrayRef> {
    let lengths: Vec<usize> = tables.iter().map(|t| t.constraints.len()).collect();
    let constraints: Vec<&Constraint> = tables.iter().flat_map(|t| &t.constraints).collect();
    struct_list(field, &lengths, None, |f| match f.name().as_str() {
        "constraint_name" => Ok(Some(strings(constraints.iter().map(|c| c.name)))),
        "constraint_type" => Ok(Some(strings(constraints.iter().map(|c| c.constraint_type)))),
        "constraint_column_names" => {
            let lengths: Vec<usize> = constraints.iter().map(|c| c.columns.len()).collect();
            let names = strings(constraints.iter().flat_map(|c| c.columns.iter().copied()));
            list_of(list_item(f)?, &lengths, names, None).map(Some)
        }
        "constraint_column_usage" => usages_list(f, catalog, &constraints).map(Some),
        _ => Ok(None),
    })
}

/// Each constraint's `constraint_column_usage`: null except for foreign keys.
fn usages_list(field: &FieldRef, catalog: &str, constraints: &[&Constraint]) -> Result<ArrayRef> {
    let lengths: Vec<usize> = constraints
        .iter()
        .map(|c| c.usages.as_ref().map_or(0, Vec::len))
        .collect();
    let nulls = NullBuffer::from_iter(constraints.iter().map(|c| c.usages.is_some()));
    let usages: Vec<&Usage> = constraints
        .iter()
        .flat_map(|c| c.usages.iter().flatten())
        .collect();
    struct_list(field, &lengths, Some(nulls), |f| {
        Ok(match f.name().as_str() {
            "fk_catalog" => Some(strings(usages.iter().map(|_| catalog))),
            "fk_db_schema" => Some(strings(usages.iter().map(|u| u.db_schema))),
            "fk_table" => Some(strings(usages.iter().map(|u| u.table))),
            "fk_column_name" => Some(strings(usages.iter().map(|u| u.column))),
            _ => None,
        })
    })
}

#[cfg(test)]
mod tests;
