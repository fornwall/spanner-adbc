//! Conversion from Spanner result sets to Arrow record batches.
//!
//! Spanner sends INT64, DATE, TIMESTAMP and NUMERIC values as strings and floats as numbers, with
//! column types carried separately in the result set metadata. The metadata selects an Arrow type
//! per column (see the type mapping in `README.md`), and values are decoded strictly: a malformed
//! non-null value is an error, never a null.
//!
//! Struct fields are positional in both Spanner and Arrow, so duplicate and empty field names
//! carry over. ENUM and PROTO structure lives in the database's proto descriptors rather than the
//! query metadata, so they map to their wire primitives (an `Int64` ordinal and `Binary` bytes).

use std::collections::HashMap;
use std::ops::{Add, Mul};
use std::sync::Arc;

use adbc_core::error::{Result, Status};
use adbc_core::options::OptionValue;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int64Builder, PrimitiveBuilder, StringBuilder, TimestampMicrosecondBuilder,
    TimestampNanosecondBuilder,
};
use arrow_array::{ArrayRef, ListArray, RecordBatch, RecordBatchOptions, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit};
use base64::Engine;
use google_cloud_spanner::result::{ResultSet, ResultSetMetadata};
use google_cloud_spanner::value::{Kind, List, Type, TypeCode, Value};

use crate::error::{err, from_spanner, invalid_argument};

/// Conventional name of an Arrow `List` item field.
const LIST_ITEM: &str = "item";

/// Bound the server-provided type walk to avoid stack exhaustion. Matches prost's decode limit.
const MAX_TYPE_NESTING_DEPTH: usize = 100;

/// Spanner `NUMERIC` has a fixed precision of 38 and scale of 9.
const NUMERIC_PRECISION: u8 = 38;
const NUMERIC_SCALE: i8 = 9;
/// Spanner `TIMESTAMP` values are absolute instants in UTC.
const TIMESTAMP_TZ: &str = "UTC";

const ARROW_EXTENSION_NAME: &str = "ARROW:extension:name";
const ARROW_EXTENSION_METADATA: &str = "ARROW:extension:metadata";
const ARROW_JSON_EXTENSION: &str = "arrow.json";

/// How Spanner `TIMESTAMP` columns map to Arrow, set by
/// [`spanner.max_timestamp_precision`](crate::OPTION_MAX_TIMESTAMP_PRECISION).
///
/// Spanner timestamps span years 0001-9999 at nanosecond precision, but Arrow's
/// `Timestamp(Nanosecond)` covers only ~1677-09-21 to 2262-04-11. There is no wrapping mode: a
/// wrapped timestamp is indistinguishable from real data.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum TimestampPrecision {
    /// `Timestamp(Nanosecond, "UTC")`. An instant outside the representable range is an error
    /// naming the column and value.
    #[default]
    NanosecondsErrorOnOverflow,
    /// `Timestamp(Microsecond, "UTC")`, covering Spanner's full range. Sub-microsecond digits are
    /// truncated toward negative infinity.
    Microseconds,
}

impl TimestampPrecision {
    /// Option value selecting [`Self::NanosecondsErrorOnOverflow`].
    pub(crate) const NANOSECONDS_ERROR_ON_OVERFLOW: &'static str = "nanoseconds_error_on_overflow";
    /// Option value selecting [`Self::Microseconds`].
    pub(crate) const MICROSECONDS: &'static str = "microseconds";

    /// Parse an option value; the empty string resets to the default.
    pub(crate) fn parse_option(value: OptionValue) -> Result<Self> {
        let key = crate::OPTION_MAX_TIMESTAMP_PRECISION;
        let s = crate::options::string_option(value, key)?;
        match s.trim() {
            "" => Ok(Self::default()),
            Self::NANOSECONDS_ERROR_ON_OVERFLOW => Ok(Self::NanosecondsErrorOnOverflow),
            Self::MICROSECONDS => Ok(Self::Microseconds),
            other => Err(invalid_argument(format!(
                "option {key} expects {:?} or {:?} (or \"\" to reset to the default), got {other:?}",
                Self::NANOSECONDS_ERROR_ON_OVERFLOW,
                Self::MICROSECONDS,
            ))),
        }
    }

    /// The option value, for `get_option`.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NanosecondsErrorOnOverflow => Self::NANOSECONDS_ERROR_ON_OVERFLOW,
            Self::Microseconds => Self::MICROSECONDS,
        }
    }

    fn time_unit(self) -> TimeUnit {
        match self {
            Self::NanosecondsErrorOnOverflow => TimeUnit::Nanosecond,
            Self::Microseconds => TimeUnit::Microsecond,
        }
    }
}

/// Drain `rs` into a single record batch.
pub(crate) async fn result_set_to_batch(
    mut rs: ResultSet,
    precision: TimestampPrecision,
) -> Result<RecordBatch> {
    // The ResultSet retains the metadata sent with the first partial result set, so the schema is
    // known even for an empty result.
    let mut batch = BatchBuilder::new(build_schema(rs.metadata(), precision)?);
    while let Some(row) = rs.next().await {
        batch.push(row.map_err(from_spanner)?.raw_values())?;
    }
    batch.finish()
}

/// Build the result schema from column metadata. The client rejects rows that arrive without
/// it, so every row has one value per column.
pub(crate) fn build_schema(
    metadata: &ResultSetMetadata,
    precision: TimestampPrecision,
) -> Result<SchemaRef> {
    let fields = metadata
        .column_names()
        .iter()
        .zip(metadata.column_types())
        .map(|(name, ty)| arrow_field(name, ty, precision).map_err(within("column", name)))
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// Build the nullable Arrow field for a Spanner column type, tagging `JSON` with the `arrow.json`
/// extension. Rejects types nested deeper than [`MAX_TYPE_NESTING_DEPTH`].
pub(crate) fn arrow_field(
    name: impl Into<String>,
    ty: &Type,
    precision: TimestampPrecision,
) -> Result<Field> {
    arrow_field_at(name, ty, precision, 0)
}

/// [`arrow_field`] at nesting `depth`.
fn arrow_field_at(
    name: impl Into<String>,
    ty: &Type,
    precision: TimestampPrecision,
    depth: usize,
) -> Result<Field> {
    let field = Field::new(name, arrow_type(ty, precision, depth)?, true);
    Ok(if ty.code() == TypeCode::Json {
        field.with_metadata(json_extension_metadata())
    } else {
        field
    })
}

/// Recognize `arrow.json` only on string storage, looking through dictionary encoding.
/// Binding and ingest DDL use this to preserve JSON types without accepting invalid tags.
pub(crate) fn is_json_field(field: &Field) -> bool {
    let mut storage = field.data_type();
    while let DataType::Dictionary(_, value) = storage {
        storage = value;
    }
    matches!(
        storage,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && field
        .metadata()
        .get(ARROW_EXTENSION_NAME)
        .map(String::as_str)
        == Some(ARROW_JSON_EXTENSION)
}

/// Field metadata marking a Utf8 column as `arrow.json`, whose extension metadata is empty.
fn json_extension_metadata() -> HashMap<String, String> {
    HashMap::from([
        (
            ARROW_EXTENSION_NAME.to_string(),
            ARROW_JSON_EXTENSION.to_string(),
        ),
        (ARROW_EXTENSION_METADATA.to_string(), String::new()),
    ])
}

fn arrow_type(ty: &Type, precision: TimestampPrecision, depth: usize) -> Result<DataType> {
    // Fail on pathologically nested metadata from a hostile endpoint instead of exhausting the
    // stack.
    if depth > MAX_TYPE_NESTING_DEPTH {
        return Err(err(
            format!(
                "nested STRUCT/ARRAY type exceeds the maximum depth of {MAX_TYPE_NESTING_DEPTH}"
            ),
            Status::Internal,
        ));
    }
    Ok(match ty.code() {
        TypeCode::Bool => DataType::Boolean,
        TypeCode::Int64 => DataType::Int64,
        TypeCode::Float64 => DataType::Float64,
        TypeCode::Float32 => DataType::Float32,
        TypeCode::Bytes => DataType::Binary,
        TypeCode::Date => DataType::Date32,
        TypeCode::Timestamp => {
            DataType::Timestamp(precision.time_unit(), Some(TIMESTAMP_TZ.into()))
        }
        TypeCode::Numeric => DataType::Decimal128(NUMERIC_PRECISION, NUMERIC_SCALE),
        TypeCode::Struct => match ty.struct_type() {
            Some(st) => DataType::Struct(struct_fields(st, precision, depth)?),
            // Without its fields, a struct can only be shown as JSON text.
            None => DataType::Utf8,
        },
        TypeCode::Array => match ty.array_element_type() {
            // Spanner has no arrays of arrays; anything unexpected falls back to JSON text.
            Some(element) if !matches!(element.code(), TypeCode::Array | TypeCode::Unspecified) => {
                DataType::List(Arc::new(arrow_field_at(
                    LIST_ITEM,
                    element,
                    precision,
                    depth + 1,
                )?))
            }
            _ => DataType::Utf8,
        },
        // ENUM arrives as a decimal ordinal string (like INT64), PROTO as base64 (like BYTES).
        TypeCode::Enum => DataType::Int64,
        TypeCode::Proto => DataType::Binary,
        // STRING, JSON, UUID, INTERVAL and unknown codes. Only JSON is tagged, so UUID and
        // INTERVAL values (like ENUM and PROTO) bind back as their storage type, and DML needs
        // `CAST(@p AS ...)` to write one back. Bulk-ingest mutations are unaffected.
        _ => DataType::Utf8,
    })
}

/// Child fields of a struct type. Names are kept verbatim, including empty and duplicate ones.
fn struct_fields(
    st: &google_cloud_spanner::model::StructType,
    precision: TimestampPrecision,
    depth: usize,
) -> Result<Fields> {
    st.fields
        .iter()
        .map(|f| {
            let field_type = f.r#type.as_deref().cloned().map_or_default(Type::from);
            arrow_field_at(&f.name, &field_type, precision, depth + 1)
        })
        .collect()
}

/// Builds record batches from rows appended one at a time.
///
/// Reading each row while it is still in cache converts wide and nested results two to four times
/// faster than going column by column over many rows, and lets the caller drop the row at once.
///
/// A row that fails to convert leaves the builder half filled, so only [`finish`](Self::finish)
/// one that took every row.
pub(crate) struct BatchBuilder {
    schema: SchemaRef,
    columns: Vec<ColumnBuilder>,
    rows: usize,
    bytes: usize,
}

impl BatchBuilder {
    pub(crate) fn new(schema: SchemaRef) -> Self {
        Self {
            columns: ColumnBuilder::for_fields(schema.fields()),
            schema,
            rows: 0,
            bytes: 0,
        }
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// The approximate size of the rows as decoded Spanner values.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Append a row, given as one value per column.
    pub(crate) fn push(&mut self, row: &[Value]) -> Result<()> {
        push_all(
            &mut self.columns,
            self.schema.fields(),
            row.iter(),
            "column",
            &mut self.bytes,
        )?;
        self.rows += 1;
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<RecordBatch> {
        // An explicit row count lets a result with no columns form a batch.
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        RecordBatch::try_new_with_options(self.schema, finish_all(self.columns)?, &options)
            .map_err(arrow_err)
    }
}

/// Prefix an error with the column or struct field it occurred in, so errors are traceable in
/// wide and nested results.
fn within(
    kind: &str,
    name: &str,
) -> impl FnOnce(adbc_core::error::Error) -> adbc_core::error::Error {
    move |mut e| {
        e.message = format!("{kind} {name:?}: {}", e.message);
        e
    }
}

fn arrow_err(e: ArrowError) -> adbc_core::error::Error {
    err(format!("failed to build Arrow data: {e}"), Status::Internal)
}

/// Error for a non-NULL value that cannot be decoded as its type. Mapping it to NULL instead would
/// silently corrupt data.
fn decode_error(spanner_type: &str, value: &Value) -> adbc_core::error::Error {
    let message = match value.as_str() {
        // A well-formed TIMESTAMP can only have failed on the narrower Arrow range. A value out of
        // range for its type is a data error, as in PEP 249.
        Some(s) if spanner_type == "TIMESTAMP" && parse_timestamp(s).is_some() => format!(
            "TIMESTAMP {s:?} is outside the Arrow Timestamp(Nanosecond) range (1677-09-21 to \
             2262-04-11); set {}={} to read it",
            crate::OPTION_MAX_TIMESTAMP_PRECISION,
            TimestampPrecision::MICROSECONDS,
        ),
        _ => format!(
            "cannot decode Spanner {spanner_type} wire value {}",
            value_to_json(value).map_or_else(|_| format!("{value:?}"), |json| json.to_string())
        ),
    };
    err(message, Status::InvalidData)
}

/// Builds an Arrow array of one of the types [`arrow_type`] returns from Spanner values appended
/// one at a time.
enum ColumnBuilder {
    Bool(BooleanBuilder),
    Int64(Int64Builder),
    Float64(Float64Builder),
    Float32(Float32Builder),
    Date(Date32Builder),
    Nanos(TimestampNanosecondBuilder),
    Micros(TimestampMicrosecondBuilder),
    Numeric(Decimal128Builder),
    /// Base64 is decoded into one reused buffer, which avoids an allocation per value.
    Bytes(BinaryBuilder, Vec<u8>),
    /// Utf8 and fallbacks: strings verbatim, anything else as JSON text.
    Text(StringBuilder),
    List {
        item: FieldRef,
        items: Box<ColumnBuilder>,
        /// Where each list starts, and the end of the last one.
        offsets: Vec<i32>,
        validity: NullBufferBuilder,
    },
    Struct {
        fields: Fields,
        columns: Vec<ColumnBuilder>,
        validity: NullBufferBuilder,
    },
}

impl ColumnBuilder {
    /// The builders start without capacity. Their default, 1,024 values, would dominate the many
    /// small batches of a query that runs once per bound row.
    fn new(data_type: &DataType) -> Self {
        let ty = data_type.clone();
        match data_type {
            DataType::Boolean => Self::Bool(BooleanBuilder::with_capacity(0)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(0)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(0)),
            DataType::Float32 => Self::Float32(Float32Builder::with_capacity(0)),
            DataType::Date32 => Self::Date(Date32Builder::with_capacity(0)),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                Self::Nanos(PrimitiveBuilder::with_capacity(0).with_data_type(ty))
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                Self::Micros(PrimitiveBuilder::with_capacity(0).with_data_type(ty))
            }
            DataType::Decimal128(..) => {
                Self::Numeric(PrimitiveBuilder::with_capacity(0).with_data_type(ty))
            }
            DataType::Binary => Self::Bytes(BinaryBuilder::with_capacity(0, 0), Vec::new()),
            DataType::List(item) => Self::List {
                item: item.clone(),
                items: Box::new(Self::new(item.data_type())),
                offsets: vec![0],
                validity: NullBufferBuilder::new(0),
            },
            DataType::Struct(fields) => Self::Struct {
                fields: fields.clone(),
                columns: Self::for_fields(fields),
                validity: NullBufferBuilder::new(0),
            },
            _ => Self::Text(StringBuilder::with_capacity(0, 0)),
        }
    }

    fn for_fields(fields: &Fields) -> Vec<Self> {
        fields.iter().map(|f| Self::new(f.data_type())).collect()
    }

    /// Append a value, where `None` is NULL as well. One that cannot be decoded is an error.
    ///
    /// Adds the value's size to `bytes`, counting its own storage even when it is NULL or an empty
    /// list; counting only payloads would leave large arrays of those unbounded.
    fn push(&mut self, value: Option<&Value>, bytes: &mut usize) -> Result<()> {
        *bytes += size_of::<Value>() + value.and_then(Value::as_str).map_or(0, str::len);
        let value = value.filter(|v| !v.is_null());
        match self {
            Self::Bool(b) => b.append_option(decode(value, "BOOL", Value::as_bool)?),
            Self::Int64(b) => b.append_option(decode(value, "INT64", parse_int64)?),
            Self::Float64(b) => b.append_option(decode(value, "FLOAT64", parse_f64)?),
            Self::Float32(b) => b.append_option(decode(value, "FLOAT32", parse_f32)?),
            Self::Date(b) => b.append_option(decode(value, "DATE", text(parse_date_days))?),
            Self::Nanos(b) => {
                b.append_option(decode(value, "TIMESTAMP", text(parse_timestamp_nanos))?)
            }
            // Every Spanner instant fits in i64 microseconds, so there is no out-of-range case.
            Self::Micros(b) => {
                b.append_option(decode(value, "TIMESTAMP", text(parse_timestamp_micros))?)
            }
            Self::Numeric(b) => {
                b.append_option(decode(value, "NUMERIC", text(parse_numeric_i128))?)
            }
            Self::Bytes(b, decoded) => b.append_option(decode(value, "BYTES", move |v| {
                decoded.clear();
                base64::engine::general_purpose::STANDARD
                    .decode_vec(v.as_str()?, decoded)
                    .ok()?;
                Some(&*decoded)
            })?),
            Self::Text(b) => match value {
                None => b.append_null(),
                Some(value) => match value.as_str() {
                    Some(s) => b.append_value(s),
                    None => {
                        let json = value_to_json(value)?.to_string();
                        *bytes += json.len();
                        b.append_value(json);
                    }
                },
            },
            Self::List {
                items,
                offsets,
                validity,
                ..
            } => {
                let list = decode(value, "ARRAY", Value::as_list)?;
                for item in list.into_iter().flat_map(List::iter) {
                    items.push(Some(item), bytes)?;
                }
                let start = offsets.last().copied().unwrap_or_default();
                let end = i32::try_from(list.map_or(0, List::len))
                    .ok()
                    .and_then(|len| start.checked_add(len))
                    .ok_or_else(|| {
                        err(
                            "ARRAY result exceeds the i32 offset range",
                            Status::Internal,
                        )
                    })?;
                offsets.push(end);
                validity.append(list.is_some());
            }
            // Only Spanner's positional encoding (a list in field order) is accepted, which keeps
            // duplicate and empty field names apart.
            Self::Struct {
                fields,
                columns,
                validity,
            } => {
                let list = decode(value, "STRUCT", Value::as_list)?;
                match list {
                    Some(list) if list.len() != fields.len() => {
                        return Err(err(
                            format!(
                                "cannot decode Spanner STRUCT: expected {} fields, got {}",
                                fields.len(),
                                list.len()
                            ),
                            Status::InvalidData,
                        ));
                    }
                    Some(list) => push_all(columns, fields, list.iter(), "field", bytes)?,
                    None => {
                        for column in columns {
                            column.push(None, bytes)?;
                        }
                    }
                }
                validity.append(list.is_some());
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<ArrayRef> {
        Ok(match self {
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Float32(mut b) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Nanos(mut b) => Arc::new(b.finish()),
            Self::Micros(mut b) => Arc::new(b.finish()),
            Self::Numeric(mut b) => Arc::new(b.finish()),
            Self::Bytes(mut b, _) => Arc::new(b.finish()),
            Self::Text(mut b) => Arc::new(b.finish()),
            Self::List {
                item,
                items,
                offsets,
                mut validity,
            } => {
                let offsets = OffsetBuffer::new(offsets.into());
                let list = ListArray::try_new(item, offsets, items.finish()?, validity.finish());
                Arc::new(list.map_err(arrow_err)?)
            }
            Self::Struct {
                fields,
                columns,
                mut validity,
            } => {
                // Without fields, the length can't be inferred.
                let len = validity.len();
                let columns = finish_all(columns)?;
                let array =
                    StructArray::try_new_with_length(fields, columns, validity.finish(), len);
                Arc::new(array.map_err(arrow_err)?)
            }
        })
    }
}

/// Append one value to the builder of each of `fields`. `kind` says what those are in an error.
fn push_all<'a>(
    builders: &mut [ColumnBuilder],
    fields: &Fields,
    values: impl Iterator<Item = &'a Value>,
    kind: &str,
    bytes: &mut usize,
) -> Result<()> {
    for ((builder, field), value) in builders.iter_mut().zip(fields).zip(values) {
        builder
            .push(Some(value), bytes)
            .map_err(within(kind, field.name()))?;
    }
    Ok(())
}

fn finish_all(builders: Vec<ColumnBuilder>) -> Result<Vec<ArrayRef>> {
    builders.into_iter().map(ColumnBuilder::finish).collect()
}

/// Adapt a parser of text to a value holding it.
fn text<T>(parse: impl Fn(&str) -> Option<T>) -> impl Fn(&Value) -> Option<T> {
    move |value| parse(value.as_str()?)
}

/// Parse a value unless it is NULL.
fn decode<'a, T>(
    value: Option<&'a Value>,
    spanner_type: &str,
    parse: impl FnOnce(&'a Value) -> Option<T>,
) -> Result<Option<T>> {
    value
        .map(|v| parse(v).ok_or_else(|| decode_error(spanner_type, v)))
        .transpose()
}

/// Spanner sends `INT64` as a string so values above 2^53 survive. A JSON number is rejected
/// because it may already have been rounded through `f64`.
fn parse_int64(value: &Value) -> Option<i64> {
    value.as_str()?.parse::<i64>().ok()
}

/// Parse a Spanner floating-point value. Finite values arrive as numbers; `NaN` and the infinities
/// arrive as strings.
fn parse_f64(value: &Value) -> Option<f64> {
    if let Some(f) = value.as_f64() {
        return Some(f);
    }
    match value.as_str()? {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        s => s.parse::<f64>().ok().filter(|f| f.is_finite()),
    }
}

/// Explicit infinities are kept, but a finite wire value is never turned into one.
fn parse_f32(value: &Value) -> Option<f32> {
    let wide = parse_f64(value)?;
    let narrow = wide as f32;
    (!wide.is_finite() || narrow.is_finite()).then_some(narrow)
}

/// The value of a run of ASCII digits, or `None` if any byte is not a digit. Callers bound the
/// length so the result fits in `T`.
fn digits<T: From<u8> + Mul<Output = T> + Add<Output = T>>(b: &[u8]) -> Option<T> {
    b.iter().try_fold(T::from(0), |n, &c| {
        let d = c.wrapping_sub(b'0');
        (d < 10).then(|| n * T::from(10) + T::from(d))
    })
}

/// Days since 1970-01-01 of a `YYYY-MM-DD` date in years 1-9999, or `None` if it is malformed or
/// does not exist.
fn date_days(b: &[u8]) -> Option<i32> {
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let (year, month, day): (u32, u32, u32) =
        (digits(&b[..4])?, digits(&b[5..7])?, digits(&b[8..])?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = match month {
        2 => 28 + u32::from(leap),
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    if year == 0 || day == 0 || day > month_days {
        return None;
    }
    // Howard Hinnant's `days_from_civil`: years start in March so that the leap day comes last,
    // and the calendar repeats every 400 years (146,097 days).
    let y = if month <= 2 { year - 1 } else { year };
    let (era, year_of_era) = (y / 400, y % 400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some((era * 146_097 + day_of_era) as i32 - 719_468)
}

/// Parse a Spanner `DATE` (`YYYY-MM-DD`, the only form Spanner sends) into days since the Unix
/// epoch.
pub(crate) fn parse_date_days(s: &str) -> Option<i32> {
    date_days(s.as_bytes())
}

/// Parse the canonical UTC form Spanner sends for a `TIMESTAMP`,
/// `YYYY-MM-DDTHH:MM:SS[.fraction]Z` with 1-9 fractional digits, into whole seconds since the
/// Unix epoch and the nanoseconds past them. Any other shape returns `None`.
fn parse_timestamp(s: &str) -> Option<(i64, u32)> {
    let b = s.as_bytes();
    if b.len() < 20 || b[10] != b'T' || b[13] != b':' || b[16] != b':' || b[b.len() - 1] != b'Z' {
        return None;
    }
    let days = date_days(&b[..10])?;
    let (hour, min, sec): (u32, u32, u32) = (
        digits(&b[11..13])?,
        digits(&b[14..16])?,
        digits(&b[17..19])?,
    );
    if hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    let nanos = match &b[19..b.len() - 1] {
        [] => 0,
        [b'.', frac @ ..] if (1..=9).contains(&frac.len()) => {
            digits::<u32>(frac)? * 10_u32.pow(9 - frac.len() as u32)
        }
        _ => return None,
    };
    let secs = i64::from(days) * 86_400 + i64::from(hour * 3_600 + min * 60 + sec);
    Some((secs, nanos))
}

/// Parse a Spanner `TIMESTAMP` into nanoseconds since the Unix epoch. `None` if malformed or
/// outside the i64 nanosecond range (~1677-09-21 to 2262-04-11).
pub(crate) fn parse_timestamp_nanos(s: &str) -> Option<i64> {
    let (secs, nanos) = parse_timestamp(s)?;
    i64::try_from(i128::from(secs) * 1_000_000_000 + i128::from(nanos)).ok()
}

/// Parse a Spanner `TIMESTAMP` into microseconds since the Unix epoch, truncating sub-microsecond
/// digits toward negative infinity, so `1969-12-31T23:59:59.9999999Z` becomes -1. `None` if
/// malformed.
pub(crate) fn parse_timestamp_micros(s: &str) -> Option<i64> {
    let (secs, nanos) = parse_timestamp(s)?;
    Some(secs * 1_000_000 + i64::from(nanos / 1_000))
}

/// Split off a leading `-` or `+`, returning whether it was `-`.
fn split_sign(b: &[u8]) -> (bool, &[u8]) {
    match b {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, b),
    }
}

/// Split `b` after the run of ASCII digits it starts with.
fn split_digits(b: &[u8]) -> (&[u8], &[u8]) {
    b.split_at(
        b.iter()
            .position(|c| !c.is_ascii_digit())
            .unwrap_or(b.len()),
    )
}

/// Parse a Spanner `NUMERIC` into an unscaled `i128` at scale 9. Spanner sends
/// `[-]digits[.digits]`, but the wire format also allows a `+`, an empty integer or fraction part
/// and an exponent, as in `+.5e-3`. `None` if malformed, or if the value isn't exactly
/// representable with 38 digits, 9 of them fractional.
pub(crate) fn parse_numeric_i128(s: &str) -> Option<i128> {
    let (negative, b) = split_sign(s.as_bytes());
    let unscaled = decimal_numeric(b).or_else(|| scientific_numeric(b))?;
    Some(if negative { -unscaled } else { unscaled })
}

/// The unsigned form Spanner sends, with at most 29 integer and 9 fractional digits. Skipping
/// [`scientific_numeric`]'s normalization keeps the common case fast.
fn decimal_numeric(b: &[u8]) -> Option<i128> {
    let (int, frac) = match b.iter().position(|&c| c == b'.') {
        Some(i) => (&b[..i], &b[i + 1..]),
        None => (b, &b[b.len()..]),
    };
    if int.len() > 29 || frac.len() > 9 || int.len() + frac.len() == 0 {
        return None;
    }
    // `.25` is 250_000_000.
    let frac = digits::<u32>(frac)? * 10_u32.pow(9 - frac.len() as u32);
    Some((digits::<u128>(int)? * 1_000_000_000 + u128::from(frac)) as i128)
}

/// Any other unsigned value of the wire format, as in [`parse_numeric_i128`].
fn scientific_numeric(b: &[u8]) -> Option<i128> {
    let (int, b) = split_digits(b);
    let (frac, b) = match b {
        [b'.', rest @ ..] => split_digits(rest),
        _ => (&b[..0], b),
    };
    let exponent = match b {
        [] => 0,
        [e, rest @ ..] if e | 0x20 == b'e' => {
            let (negative, digits) = split_sign(rest);
            if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
                return None;
            }
            // Saturating stays exact: any nonzero value is out of range long before.
            let n = digits.iter().fold(0_i32, |n, c| {
                n.saturating_mul(10).saturating_add(i32::from(c - b'0'))
            });
            if negative { -n } else { n }
        }
        _ => return None,
    };
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    // The value at scale 9 is `significand` times 10^`shift`. Padding zeros don't count toward the
    // 38 digits, and trailing ones can absorb a negative shift.
    let all_digits = [int, frac].concat();
    let start = all_digits.iter().take_while(|&&c| c == b'0').count();
    let mut significand = &all_digits[start..];
    if significand.is_empty() {
        return Some(0);
    }
    let mut shift = i64::from(NUMERIC_SCALE) + i64::from(exponent) - frac.len() as i64;
    while shift < 0
        && let [rest @ .., b'0'] = significand
    {
        significand = rest;
        shift += 1;
    }
    let shift = u32::try_from(shift).ok()?;
    if significand.len() + shift as usize > usize::from(NUMERIC_PRECISION) {
        return None;
    }
    Some((digits::<u128>(significand)? * 10_u128.pow(shift)) as i128)
}

/// Convert a Spanner value to JSON, for rendering non-string values as text.
fn value_to_json(value: &Value) -> Result<serde_json::Value> {
    Ok(match value.kind() {
        Kind::Null => serde_json::Value::Null,
        Kind::Bool => serde_json::Value::Bool(value.as_bool().expect("bool kind")),
        Kind::Number => serde_json::json!(value.as_f64().expect("number kind")),
        Kind::String => serde_json::Value::String(value.as_str().expect("string kind").to_string()),
        Kind::List => serde_json::Value::Array(
            value
                .as_list()
                .expect("list kind")
                .iter()
                .map(value_to_json)
                .collect::<Result<_>>()?,
        ),
        Kind::Unknown => {
            return Err(err(
                format!("cannot decode unexpected Spanner wire value {value:?}"),
                Status::InvalidData,
            ));
        }
    })
}

#[cfg(test)]
mod tests;
