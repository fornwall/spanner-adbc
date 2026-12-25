//! Convert Arrow parameter rows and bulk-ingest rows to Spanner values.
//!
//! [`resolve_parameter_names`] maps columns to named SQL parameters; [`cell_value`] supplies the
//! shared encoding for queries and mutations. Dictionary cells bind as their decoded values.
//! Lists, large lists and fixed-size lists of supported scalars, dictionary-encoded or not, become
//! arrays; nested arrays and structs are rejected.
//!
//! Integers widen to INT64, except UInt64, which can exceed its range. Float16/Float32 widen
//! losslessly. Strings, bytes, booleans, dates, timestamps and Decimal128 retain their values and
//! nulls. Timestamps preserve the source unit's precision; decimals must fit `NUMERIC` exactly.
//!
//! Parameters carry their Arrow logical type, including nulls and empty lists. `arrow.json`-tagged
//! strings bind as `JSON`; Arrow `Null` leaves inference to SQL. Mutations use the target column's
//! type instead.

use std::fmt::Write;
use std::ops::RangeInclusive;

use adbc_core::error::Result;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal128Type, Float16Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type,
};
use arrow_array::{Array, Decimal128Array, RecordBatch, downcast_dictionary_array};
use arrow_schema::{DataType, Field, TimeUnit};
use google_cloud_spanner::mutation::Mutation;
use google_cloud_spanner::statement::StatementBuilder;
use google_cloud_spanner::types::{self, Type};
use google_cloud_spanner::value::Value;

use crate::conversion::is_json_field;
use crate::error::{annotate, invalid_argument};
use crate::sql::{has_positional_placeholder, named_parameters, qualified_table, quote_ident};

/// Bind one row using parameter names resolved once for the SQL and batch schema.
pub(crate) fn bind_params(
    mut builder: StatementBuilder,
    names: &[String],
    batch: &RecordBatch,
    row: usize,
) -> Result<StatementBuilder> {
    let fields = batch.schema_ref().fields();
    for ((name, field), column) in names.iter().zip(fields).zip(batch.columns()) {
        let value = cell_value(Target::Parameter(name), column.as_ref(), row)?;
        builder = match parameter_type(field) {
            Some(t) => builder.add_typed_param(name, value, t),
            None => builder.add_param(name, value),
        };
    }
    Ok(builder)
}

/// Map bound columns to query parameters, resolving names once for reuse across rows.
///
/// Positional binding pairs columns with distinct parameters in query order and requires equal
/// counts. By-name binding matches case-insensitively, rejecting unknown or duplicate columns;
/// omitted query parameters remain unbound for Spanner to report.
///
/// A failure on SQL written with `?` placeholders says that GoogleSQL needs `@name` parameters.
pub(crate) fn resolve_parameter_names(
    sql: &str,
    batch: &RecordBatch,
    bind_by_name: bool,
) -> Result<Vec<String>> {
    resolve_names(sql, batch, bind_by_name).map_err(|error| {
        if has_positional_placeholder(sql) {
            annotate(error, |message| {
                format!("{message}; {POSITIONAL_PLACEHOLDER_HINT}")
            })
        } else {
            error
        }
    })
}

/// Appended to a failed parameter resolution when the SQL contains `?`.
const POSITIONAL_PLACEHOLDER_HINT: &str = "the SQL contains a `?` placeholder, which GoogleSQL \
     does not support: use named parameters such as `@p1`, `@p2` instead";

fn resolve_names(sql: &str, batch: &RecordBatch, bind_by_name: bool) -> Result<Vec<String>> {
    let schema = batch.schema();
    let params = named_parameters(sql);

    // Spanner matches case-insensitively; send each name using the query's spelling.
    if bind_by_name {
        let by_name: std::collections::HashMap<String, &str> = params
            .iter()
            .map(|p| (p.to_ascii_lowercase(), p.as_str()))
            .collect();
        let mut resolved = Vec::with_capacity(batch.num_columns());
        let mut bound = std::collections::HashSet::with_capacity(batch.num_columns());
        for field in schema.fields() {
            let column = field.name();
            let Some(param) = by_name.get(&column.to_ascii_lowercase()) else {
                return Err(invalid_argument(format!(
                    "cannot bind column {column:?}: adbc.statement.bind_by_name is true, so every \
                     bound column must be named after one of the query's parameters, which are \
                     {params:?}; rename the column or set adbc.statement.bind_by_name to false to \
                     bind positionally",
                )));
            };
            // Reject duplicate bindings before Spanner sees the request.
            if !bound.insert(*param) {
                return Err(invalid_argument(format!(
                    "cannot bind column {column:?}: it names the same query parameter {param:?} as \
                     an earlier column (parameter names are case-insensitive); bind one column per \
                     parameter",
                )));
            }
            resolved.push((*param).to_string());
        }
        return Ok(resolved);
    }

    if params.len() != batch.num_columns() {
        return Err(invalid_argument(format!(
            "parameter count mismatch: query references {} parameter(s) {:?} but {} column(s) were bound",
            params.len(),
            params,
            batch.num_columns(),
        )));
    }
    Ok(params)
}

/// The wire type of a parameter: its Arrow logical type, or `JSON` for tagged strings. Arrow `Null`
/// (including list elements) needs SQL context. Keep this separate from value encoding: mutation
/// values take their type from the target table.
fn parameter_type(field: &Field) -> Option<Type> {
    match dictionary_values(field.data_type()) {
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            Some(types::array(parameter_type(item)?))
        }
        _ if is_json_field(field) => Some(types::json()),
        scalar => scalar_type(scalar).map(|(spanner_type, _)| spanner_type()),
    }
}

/// Builds a Spanner type only when one is needed, since [`is_bindable`] runs for every cell.
type TypeFn = fn() -> Type;

/// The Spanner type and DDL column type of a scalar that [`cell_value`] accepts. Arrow `Null` has
/// neither. Keep new type support aligned with the read mapping.
fn scalar_type(data_type: &DataType) -> Option<(TypeFn, &'static str)> {
    Some(match data_type {
        DataType::Boolean => (types::bool, "BOOL"),
        // UInt64 is excluded because its range exceeds INT64.
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => (types::int64, "INT64"),
        DataType::Float16 | DataType::Float32 => (types::float32, "FLOAT32"),
        DataType::Float64 => (types::float64, "FLOAT64"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => (types::string, "STRING(MAX)"),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => (types::bytes, "BYTES(MAX)"),
        DataType::Date32 | DataType::Date64 => (types::date, "DATE"),
        DataType::Timestamp(_, _) => (types::timestamp, "TIMESTAMP"),
        // A larger scale, possible in an imported schema, would overflow `numeric_string`'s i128
        // divisor.
        DataType::Decimal128(_, scale) if *scale <= 38 => (types::numeric, "NUMERIC"),
        _ => return None,
    })
}

/// Whether [`cell_value`] encodes `data_type`: scalars and arrays of them, dictionary-encoded or
/// not. An unsupported type fails even on a null or empty cell.
fn is_bindable(data_type: &DataType) -> bool {
    let is_scalar = |t: &DataType| matches!(t, DataType::Null) || scalar_type(t).is_some();
    match dictionary_values(data_type) {
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            is_scalar(dictionary_values(item.data_type()))
        }
        scalar => is_scalar(scalar),
    }
}

/// The value type of a possibly nested dictionary type.
fn dictionary_values(mut data_type: &DataType) -> &DataType {
    while let DataType::Dictionary(_, value) = data_type {
        data_type = value;
    }
    data_type
}

/// Build an insert mutation using the same value encoding as query parameters, and measure its
/// values' approximate wire size. Mutation values take their type from the target column; column
/// names are unquoted.
pub(crate) fn insert_mutation(
    table: &str,
    batch: &RecordBatch,
    row: usize,
) -> Result<(Mutation, usize)> {
    let mut builder = Mutation::new_insert_builder(table);
    let mut bytes = 0;
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        let value = cell_value(Target::Column(field.name()), column.as_ref(), row)?;
        bytes += wire_bytes(&value);
        builder = builder.set(field.name().clone()).to(value);
    }
    Ok((builder.build(), bytes))
}

/// The approximate protobuf size of a value: about 4 bytes of framing plus the payload, which is
/// text for everything but floats, booleans and nulls.
fn wire_bytes(value: &Value) -> usize {
    4 + match value.as_list() {
        Some(elements) => elements.iter().map(wire_bytes).sum(),
        None => value.as_str().map_or(8, str::len),
    }
}

/// Run the mutation value conversion over `batch` and discard the values, so an ingest can reject
/// a bad value before its DDL runs. Converting the first row checks a column's type, and later rows
/// are only converted if a stored value might be bad.
///
/// A non-nullable field's nulls are bad values too, since the create modes make it a `NOT NULL`
/// column. Arrow only checks physical nulls, which miss a valid dictionary key that selects a null
/// value.
pub(crate) fn check_ingest_values(batch: &RecordBatch) -> Result<()> {
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        if !field.is_nullable() && column.logical_null_count() > 0 {
            return Err(invalid_argument(format!(
                "ingest column {:?} is non-nullable but contains nulls; mark the field nullable \
                 or remove the nulls",
                field.name()
            )));
        }
        for row in 0..batch.num_rows() {
            cell_value(Target::Column(field.name()), column.as_ref(), row)?;
            if row == 0 && stored_values_convert(column.as_ref()) {
                break;
            }
        }
    }
    Ok(())
}

/// Whether every value stored in `column`, whose type is supported, converts. `false` isn't final:
/// a value may only be out of range under a null, and nested values aren't looked at.
fn stored_values_convert(column: &dyn Array) -> bool {
    match column.data_type() {
        DataType::Date32 => {
            let days = column.as_primitive::<Date32Type>().values();
            days.iter().all(|&days| SPANNER_DAYS.contains(&days.into()))
        }
        DataType::Timestamp(unit, _) => {
            let per_day = 86_400 * units_per_second(*unit);
            let values = timestamps(column, *unit);
            values
                .iter()
                .all(|value| SPANNER_DAYS.contains(&value.div_euclid(per_day)))
        }
        DataType::Decimal128(_, scale) => {
            let values = column.as_primitive::<Decimal128Type>().values();
            values
                .iter()
                .all(|&value| numeric_units(value, *scale).is_some())
        }
        data_type => values_always_convert(data_type),
    }
}

/// Whether every value of `data_type` converts once its type is accepted.
fn values_always_convert(data_type: &DataType) -> bool {
    match dictionary_values(data_type) {
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            values_always_convert(item.data_type())
        }
        scalar => !matches!(
            scalar,
            DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Decimal128(_, _)
        ),
    }
}

/// Whether `data_type` holds binary data, directly or in lists, or `None` for Arrow `Null`, which
/// fits any column.
pub(crate) fn holds_binary(data_type: &DataType) -> Option<bool> {
    match dictionary_values(data_type) {
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            holds_binary(item.data_type())
        }
        DataType::Null => None,
        scalar => Some(scalar.is_binary()),
    }
}

/// Qualify a mutation table with its schema, without SQL identifier quoting.
pub(crate) fn mutation_table(db_schema: Option<&str>, table_name: &str) -> String {
    match db_schema.filter(|s| !s.is_empty()) {
        Some(schema) => format!("{schema}.{table_name}"),
        None => table_name.to_string(),
    }
}

/// Encode a cell for a query or mutation, retaining its value and nulls. Smaller integers and
/// floats widen losslessly.
fn cell_value(target: Target<'_>, column: &dyn Array, row: usize) -> Result<Value> {
    let data_type = column.data_type();
    if !is_bindable(data_type) {
        return Err(unsupported(target, dictionary_values(data_type)));
    }
    // NullArray has no validity buffer, so its physical `is_null` returns false.
    if column.is_null(row) || matches!(data_type, DataType::Null) {
        return Ok(Value::null());
    }
    Ok(match data_type {
        DataType::List(_) => list_value(target, &column.as_list::<i32>().value(row))?,
        DataType::LargeList(_) => list_value(target, &column.as_list::<i64>().value(row))?,
        DataType::FixedSizeList(_, _) => {
            list_value(target, &column.as_fixed_size_list().value(row))?
        }
        DataType::Dictionary(_, _) => downcast_dictionary_array!(
            column => match column.key(row) {
                Some(key) => cell_value(target, column.values().as_ref(), key)?,
                None => Value::null(),
            },
            _ => unreachable!("downcast_dictionary_array dispatched a non-dictionary {data_type:?}")
        ),
        DataType::Int64 => column.as_primitive::<Int64Type>().value(row).into(),
        DataType::Int32 => i64::from(column.as_primitive::<Int32Type>().value(row)).into(),
        DataType::Int16 => i64::from(column.as_primitive::<Int16Type>().value(row)).into(),
        DataType::Int8 => i64::from(column.as_primitive::<Int8Type>().value(row)).into(),
        DataType::UInt32 => i64::from(column.as_primitive::<UInt32Type>().value(row)).into(),
        DataType::UInt16 => i64::from(column.as_primitive::<UInt16Type>().value(row)).into(),
        DataType::UInt8 => i64::from(column.as_primitive::<UInt8Type>().value(row)).into(),
        DataType::Float64 => column.as_primitive::<Float64Type>().value(row).into(),
        DataType::Float32 => f64::from(column.as_primitive::<Float32Type>().value(row)).into(),
        DataType::Float16 => f64::from(column.as_primitive::<Float16Type>().value(row)).into(),
        DataType::Boolean => column.as_boolean().value(row).into(),
        DataType::Utf8 => column.as_string::<i32>().value(row).into(),
        DataType::LargeUtf8 => column.as_string::<i64>().value(row).into(),
        DataType::Utf8View => column.as_string_view().value(row).into(),
        DataType::Binary => column.as_binary::<i32>().value(row).into(),
        DataType::LargeBinary => column.as_binary::<i64>().value(row).into(),
        DataType::BinaryView => column.as_binary_view().value(row).into(),
        DataType::FixedSizeBinary(_) => column.as_fixed_size_binary().value(row).into(),
        DataType::Date32 => {
            let days = column.as_primitive::<Date32Type>().value(row);
            date_string(target, days.into())?.into()
        }
        DataType::Date64 => {
            let millis = column.as_primitive::<Date64Type>().value(row);
            date_string(target, date64_days(target, millis)?)?.into()
        }
        DataType::Timestamp(unit, _) => {
            timestamp_string(target, *unit, timestamps(column, *unit)[row])?.into()
        }
        DataType::Decimal128(_, _) => numeric_string(target, column.as_primitive(), row)?.into(),
        _ => return Err(unsupported(target, data_type)),
    })
}

/// Encode a list cell's elements, consuming them; `ToValue` would deep-copy them.
fn list_value(target: Target<'_>, elements: &dyn Array) -> Result<Value> {
    // Embeddings are long enough for the dispatch on every element to show.
    if let Some(floats) = elements.as_primitive_opt::<Float32Type>() {
        let values: Vec<Value> = floats.iter().map(|v| v.map(f64::from).into()).collect();
        return Ok(values.into());
    }
    if let Some(floats) = elements.as_primitive_opt::<Float64Type>() {
        return Ok(floats.iter().map(Value::from).collect::<Vec<_>>().into());
    }
    let mut values = Vec::with_capacity(elements.len());
    for i in 0..elements.len() {
        values.push(cell_value(target, elements, i)?);
    }
    Ok(values.into())
}

/// The values stored in a timestamp column.
fn timestamps(column: &dyn Array, unit: TimeUnit) -> &[i64] {
    match unit {
        TimeUnit::Second => column.as_primitive::<TimestampSecondType>().values(),
        TimeUnit::Millisecond => column.as_primitive::<TimestampMillisecondType>().values(),
        TimeUnit::Microsecond => column.as_primitive::<TimestampMicrosecondType>().values(),
        TimeUnit::Nanosecond => column.as_primitive::<TimestampNanosecondType>().values(),
    }
}

/// What a converted value is bound to, for error messages.
#[derive(Clone, Copy)]
enum Target<'a> {
    Parameter(&'a str),
    Column(&'a str),
}

impl std::fmt::Display for Target<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Target::Parameter(name) => write!(f, "parameter {name:?}"),
            Target::Column(name) => write!(f, "ingest column {name:?}"),
        }
    }
}

fn unsupported(target: Target<'_>, data_type: &DataType) -> adbc_core::error::Error {
    invalid_argument(format!(
        "cannot bind {target}: unsupported Arrow type {data_type}"
    ))
}

/// Convert Date64 milliseconds to days. Arrow requires whole days but its constructors don't
/// check.
fn date64_days(target: Target<'_>, millis: i64) -> Result<i64> {
    if millis % 86_400_000 != 0 {
        return Err(invalid_argument(format!(
            "cannot bind {target} as DATE: Date64 value {millis}ms is not a whole number of days; use a timestamp type to retain time of day"
        )));
    }
    Ok(millis / 86_400_000)
}

/// Days since 1970-01-01 that `DATE` and `TIMESTAMP` can hold: 0001-01-01 through 9999-12-31.
const SPANNER_DAYS: RangeInclusive<i64> = -719_162..=2_932_896;

/// Format days since the Unix epoch as the Spanner `DATE` wire form, `YYYY-MM-DD`.
fn date_string(target: Target<'_>, days: i64) -> Result<String> {
    if !SPANNER_DAYS.contains(&days) {
        return Err(invalid_argument(format!(
            "cannot bind {target} as DATE: {days} days since 1970-01-01 is out of range; Spanner supports 0001-01-01 through 9999-12-31"
        )));
    }
    let mut text = String::with_capacity(10);
    push_date(&mut text, days);
    Ok(text)
}

/// Format a UTC timestamp at its source precision, rejecting years outside Spanner's range.
/// Negative subsecond values retain their exact instant (for example, -1 ns ends in .999999999Z).
fn timestamp_string(target: Target<'_>, unit: TimeUnit, value: i64) -> Result<String> {
    let per_second = units_per_second(unit);
    let seconds = value.div_euclid(per_second);
    let days = seconds.div_euclid(86_400);
    if !SPANNER_DAYS.contains(&days) {
        return Err(invalid_argument(format!(
            "cannot bind {target} as TIMESTAMP: {value} ({unit:?}) is out of range; Spanner supports years 0001 through 9999"
        )));
    }
    let second = seconds.rem_euclid(86_400) as u32;
    let mut text = String::with_capacity(30);
    push_date(&mut text, days);
    for (separator, part) in [
        ('T', second / 3_600),
        (':', second / 60 % 60),
        (':', second % 60),
    ] {
        text.push(separator);
        push_digits(&mut text, part, 2);
    }
    if per_second > 1 {
        text.push('.');
        push_digits(
            &mut text,
            value.rem_euclid(per_second) as u32,
            per_second.ilog10(),
        );
    }
    text.push('Z');
    Ok(text)
}

fn units_per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// Append a day in [`SPANNER_DAYS`] as `YYYY-MM-DD`.
fn push_date(text: &mut String, days: i64) {
    // Howard Hinnant's `civil_from_days`, the inverse of the read path's `date_days`: years start
    // in March so that the leap day comes last, and the calendar repeats every 146,097 days.
    let days = (days + 719_468) as u32;
    let (era, day_of_era) = (days / 146_097, days % 146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (year_of_era * 365 + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = (month_from_march + 2) % 12 + 1;
    let year = era * 400 + year_of_era + u32::from(month <= 2);
    push_digits(text, year, 4);
    for part in [month, day] {
        text.push('-');
        push_digits(text, part, 2);
    }
}

/// Append `value` in decimal, zero-padded to `width` digits.
fn push_digits(text: &mut String, value: u32, width: u32) {
    for place in (0..width).rev() {
        text.push(char::from(b'0' + (value / 10_u32.pow(place) % 10) as u8));
    }
}

/// Rescale a `Decimal128` value, whose scale is at most 38, to `NUMERIC`'s scale 9, or `None` if
/// `NUMERIC` can't hold it exactly.
fn numeric_units(value: i128, scale: i8) -> Option<i128> {
    let shift = 9 - i32::from(scale);
    let units = match u32::try_from(shift) {
        // A zero fits at any scale, even where the multiplier overflows.
        Ok(shift) => match 10_i128.checked_pow(shift) {
            Some(multiplier) => value.checked_mul(multiplier),
            None => (value == 0).then_some(0),
        },
        Err(_) => {
            let divisor = 10_i128.pow(shift.unsigned_abs());
            (value % divisor == 0).then(|| value / divisor)
        }
    };
    units.filter(|units| units.unsigned_abs() < 10_u128.pow(38))
}

/// Format a `Decimal128` cell as a Spanner `NUMERIC`. A value that `NUMERIC` can't hold exactly is
/// an error naming it: Spanner would reject it with a failed precondition, and rounding would
/// change the data.
fn numeric_string(target: Target<'_>, array: &Decimal128Array, row: usize) -> Result<String> {
    let units = numeric_units(array.value(row), array.scale()).ok_or_else(|| {
        invalid_argument(format!(
            "cannot bind {target} as NUMERIC: {} does not fit Spanner's NUMERIC, which holds up \
             to 29 integer and 9 fractional digits (precision 38, scale 9)",
            array.value_as_string(row)
        ))
    })?;
    // Zero-pad to one integer digit and nine fractional ones, plus any sign.
    let width = if units < 0 { 11 } else { 10 };
    let mut text = String::with_capacity(40);
    write!(text, "{units:0width$}").expect("writing to a String cannot fail");
    text.insert(text.len() - 9, '.');
    Ok(text)
}

/// Map an ingest field to DDL, rejecting types the value encoder cannot bind before any DDL runs.
/// JSON-tagged strings, including list elements, become `JSON`.
fn spanner_column_type(field: &Field) -> Result<String> {
    if is_json_field(field) {
        return Ok("JSON".to_string());
    }
    let data_type = dictionary_values(field.data_type());
    match data_type {
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _)
            if is_bindable(data_type) =>
        {
            Ok(format!("ARRAY<{}>", spanner_column_type(item)?))
        }
        other => match scalar_type(other) {
            Some((_, column_type)) => Ok(column_type.to_string()),
            None => Err(invalid_argument(format!(
                "cannot create a Spanner column for Arrow type {other}; cast it to a type with a \
                 Spanner equivalent before ingesting"
            ))),
        },
    }
}

/// Build ingest DDL, optionally qualified by schema and guarded by `IF NOT EXISTS`.
///
/// With no primary key in the Arrow schema, omit `PRIMARY KEY` so Spanner supplies its hidden
/// rowid key (<https://cloud.google.com/spanner/docs/primary-key-default-value#tables-without-primary-keys>).
/// Callers needing a specific key should create the table themselves and ingest in append mode.
pub(crate) fn create_table_sql(
    table: &str,
    db_schema: Option<&str>,
    schema: &arrow_schema::Schema,
    if_not_exists: bool,
) -> Result<String> {
    let mut columns: Vec<String> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let column_type = spanner_column_type(field)
            .map_err(|e| annotate(e, |m| format!("ingest column {:?}: {m}", field.name())))?;
        let not_null = if field.is_nullable() { "" } else { " NOT NULL" };
        columns.push(format!(
            "{} {column_type}{not_null}",
            quote_ident(field.name())?
        ));
    }
    let guard = if if_not_exists { "IF NOT EXISTS " } else { "" };
    Ok(format!(
        "CREATE TABLE {guard}{} ({})",
        qualified_table(db_schema, table)?,
        columns.join(", "),
    ))
}

#[cfg(test)]
mod tests;
