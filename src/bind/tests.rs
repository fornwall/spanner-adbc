use std::sync::Arc;

use adbc_core::error::Status;
use arrow_array::types::ArrowPrimitiveType;
use arrow_array::{
    ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray, Float16Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, NullArray, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::Schema;

use super::*;

/// What binding each cell of `array` sends. The array can be a slice of shared buffers, so cells
/// must be read through it. The ADBC PostgreSQL driver had this bug for sliced lists
/// (apache/arrow-adbc#4320).
#[track_caller]
fn sent(array: &dyn Array) -> Vec<Value> {
    let value = |array: &dyn Array, row| cell_value(Target::Parameter("p"), array, row).unwrap();
    let sent: Vec<_> = (0..array.len()).map(|row| value(array, row)).collect();
    for (row, cell) in sent.iter().enumerate() {
        assert_eq!(value(&array.slice(row, 1), 0), *cell);
    }
    sent
}

/// The rows of `array` that can't be bound because of `reason`. An ingest, which checks all values
/// before it changes anything, must stop at the first.
#[track_caller]
fn refused(array: &ArrayRef, reason: &str) -> Vec<usize> {
    let mut refused = Vec::new();
    let mut first = None;
    for row in 0..array.len() {
        let Err(error) = cell_value(Target::Column("c"), array, row) else {
            continue;
        };
        assert_eq!(error.status, Status::InvalidArguments, "{error}");
        let bound_to = "cannot bind ingest column \"c\"";
        assert!(error.message.starts_with(bound_to), "{error}");
        assert!(error.message.contains(reason), "{error}");
        refused.push(row);
        first.get_or_insert(error.message);
    }
    let batch = RecordBatch::try_from_iter_with_nullable([("c", array.clone(), true)]).unwrap();
    let checked = check_ingest_values(&batch).err();
    assert_eq!(checked.map(|error| error.message), first);
    refused
}

fn field(data_type: DataType) -> Field {
    Field::new("item", data_type, true)
}

/// The type of a parameter for `field`, and that of a new column.
fn spanner_types(field: &Field) -> (Option<Type>, String) {
    (parameter_type(field), spanner_column_type(field).unwrap())
}

/// Each type sends a value and a null, which keeps the type.
#[test]
fn scalars_bind_with_their_spanner_types() {
    macro_rules! check {
        ($($array:ident($value:expr) => $sent:expr, $spanner_type:ident $column_type:literal;)*) => {$(
            let array = $array::from(vec![Some($value), None]);
            assert_eq!(sent(&array), [Value::from($sent), Value::null()]);
            let types = spanner_types(&field(array.data_type().clone()));
            assert_eq!(types, (Some(types::$spanner_type()), $column_type.to_string()));
        )*};
    }
    let f16 = <Float16Type as ArrowPrimitiveType>::Native::from_f32;
    let long = "longer than a view's twelve inline bytes";
    let abcd = b"abcd".as_ref();
    let micros = 1_705_322_096_789_012_i64;
    check! {
        BooleanArray(true) => true, bool "BOOL";
        // Integers widen to INT64, which travels as a decimal string.
        Int8Array(i8::MIN) => "-128", int64 "INT64";
        Int16Array(i16::MIN) => "-32768", int64 "INT64";
        Int32Array(i32::MIN) => "-2147483648", int64 "INT64";
        Int64Array(i64::MIN) => "-9223372036854775808", int64 "INT64";
        UInt8Array(u8::MAX) => "255", int64 "INT64";
        UInt16Array(u16::MAX) => "65535", int64 "INT64";
        UInt32Array(u32::MAX) => "4294967295", int64 "INT64";
        // Narrow floats widen to f64 exactly.
        Float16Array(f16(-1.5)) => -1.5, float32 "FLOAT32";
        Float32Array(0.1) => f64::from(0.1_f32), float32 "FLOAT32";
        Float64Array(f64::NAN) => "NaN", float64 "FLOAT64";
        StringArray("hello") => "hello", string "STRING(MAX)";
        LargeStringArray("hello") => "hello", string "STRING(MAX)";
        StringViewArray(long) => long, string "STRING(MAX)";
        // BYTES travel as base64.
        BinaryArray(abcd) => "YWJjZA==", bytes "BYTES(MAX)";
        LargeBinaryArray(abcd) => "YWJjZA==", bytes "BYTES(MAX)";
        BinaryViewArray(abcd) => "YWJjZA==", bytes "BYTES(MAX)";
        Date32Array(19_737) => "2024-01-15", date "DATE";
        Date64Array(19_737 * 86_400_000) => "2024-01-15", date "DATE";
        // Each timestamp unit keeps its own precision.
        TimestampSecondArray(micros / 1_000_000) => "2024-01-15T12:34:56Z", timestamp "TIMESTAMP";
        TimestampMillisecondArray(micros / 1_000) => "2024-01-15T12:34:56.789Z", timestamp "TIMESTAMP";
        TimestampMicrosecondArray(micros) => "2024-01-15T12:34:56.789012Z", timestamp "TIMESTAMP";
        TimestampNanosecondArray(-1) => "1969-12-31T23:59:59.999999999Z", timestamp "TIMESTAMP";
        Decimal128Array(1_500_000_000) => "0.150000000", numeric "NUMERIC";
    }
    let sized = FixedSizeBinaryArray::try_from(vec![Some(abcd), None]).unwrap();
    assert_eq!(sent(&sized), [Value::from("YWJjZA=="), Value::null()]);
    // A time zone only says how to show an instant.
    let zoned = TimestampSecondArray::from(vec![0]).with_timezone("+02:00");
    assert_eq!(sent(&zoned), [Value::from("1970-01-01T00:00:00Z")]);
    // Arrow `Null` leaves the type to the SQL.
    assert_eq!(sent(&NullArray::new(1)), [Value::null()]);
    assert_eq!(parameter_type(&field(DataType::Null)), None);
}

/// Decimals bind at `NUMERIC`'s scale 9 if they fit it exactly, whatever their own scale.
#[test]
fn decimals_bind_exactly_or_not_at_all() {
    let decimals = |value, scale| -> ArrayRef {
        let decimals = Decimal128Array::from(vec![0, value]);
        Arc::new(decimals.with_precision_and_scale(38, scale).unwrap())
    };
    let max = 10_i128.pow(38) - 1;
    for (value, scale, expected) in [
        (-2_250_000_000, 9, "-2.250000000"),
        (-1, 9, "-0.000000001"),
        (-7, 0, "-7.000000000"),
        (max, 9, "99999999999999999999999999999.999999999"),
        (-max, 9, "-99999999999999999999999999999.999999999"),
        // Digits past the ninth fractional one may be zeros.
        (15_000_000_000, 10, "1.500000000"),
        (10_i128.pow(37), 38, "0.100000000"),
        (-99, -2, "-9900.000000000"),
        (
            10_i128.pow(27),
            -1,
            "10000000000000000000000000000.000000000",
        ),
        (0, i8::MIN, "0.000000000"),
    ] {
        let decimals = decimals(value, scale);
        let expected = ["0.000000000", expected].map(Value::from);
        assert_eq!(sent(&decimals), expected);
        assert!(stored_values_convert(&decimals));
    }
    for (value, scale) in [
        (1, 10),
        (15_000_000_001, 10),
        (max, 38),
        (max + 1, 9),
        (10_i128.pow(29), 0),
        (10_i128.pow(28), -1),
        (1, -29),
        (1, i8::MIN),
        (i128::MIN, -1),
    ] {
        let decimals = decimals(value, scale);
        let shown = decimals.as_primitive::<Decimal128Type>().value_as_string(1);
        let reason = format!(" as NUMERIC: {shown} does not fit Spanner's NUMERIC");
        assert_eq!(refused(&decimals, &reason), [1]);
    }
}

/// Spanner's dates and timestamps are in the years 1 to 9999.
#[test]
fn values_outside_spanners_years_are_refused() {
    // 0001-01-01 and the day after 9999-12-31.
    let (first, end) = (-719_162_i64, 2_932_897);
    macro_rules! check {
        ($($array:ident($per_day:literal) => $first:literal, $last:literal;)*) => {$({
            let (first, end) = (first * $per_day, end * $per_day);
            let edges = [first, end - 1, first - 1, end];
            let edges = edges.into_iter().map(|value| value as _);
            let column: ArrayRef = Arc::new($array::from_iter_values(edges));
            assert_eq!(refused(&column, " is out of range"), [2, 3]);
            for row in 0..4 {
                assert_eq!(stored_values_convert(&column.slice(row, 1)), row < 2);
            }
            assert_eq!(sent(&column.slice(0, 2)), [$first, $last].map(Value::from));
        })*};
    }
    check! {
        Date32Array(1) => "0001-01-01", "9999-12-31";
        TimestampSecondArray(86_400) => "0001-01-01T00:00:00Z", "9999-12-31T23:59:59Z";
        TimestampMillisecondArray(86_400_000) => "0001-01-01T00:00:00.000Z", "9999-12-31T23:59:59.999Z";
        TimestampMicrosecondArray(86_400_000_000) =>
            "0001-01-01T00:00:00.000000Z", "9999-12-31T23:59:59.999999Z";
    }

    let day = 86_400_000;
    // The last two don't fit a Date32 either.
    let days = [first, first - 1, end, i64::MIN / day, i64::MAX / day];
    let dates: ArrayRef = Arc::new(Date64Array::from_iter_values(days.map(|days| days * day)));
    assert_eq!(refused(&dates, " is out of range"), [1, 2, 3, 4]);
    // Arrow requires whole days in a Date64, but its constructors don't check.
    let times: ArrayRef = Arc::new(Date64Array::from(vec![1, 0, -1]));
    assert_eq!(refused(&times, " is not a whole number of days"), [0, 2]);

    let dates = Date32Array::from(vec![0, i32::MAX]);
    let keys = Int8Array::from(vec![0, 1]);
    let lists = || [0, i32::MAX].map(|day| Some([Some(day)]));
    let nested: [ArrayRef; _] = [
        Arc::new(DictionaryArray::new(keys, Arc::new(dates.clone()))),
        Arc::new(ListArray::from_iter_primitive::<Date32Type, _, _>(lists())),
        Arc::new(LargeListArray::from_iter_primitive::<Date32Type, _, _>(
            lists(),
        )),
        Arc::new(FixedSizeListArray::from_iter_primitive::<Date32Type, _, _>(
            lists(),
            1,
        )),
    ];
    for column in nested {
        assert_eq!(refused(&column, " is out of range"), [1]);
    }
    // What is stored under a null is never sent.
    let nulls = NullBuffer::from(vec![true, false]);
    let hidden: ArrayRef = Arc::new(Date32Array::new(dates.values().clone(), Some(nulls)));
    assert!(refused(&hidden, "").is_empty());
}

/// The read path's parsers, themselves tested against chrono, read back what binding writes.
#[test]
fn temporal_text_parses_back_to_the_same_value() {
    use crate::conversion::{parse_date_days, parse_timestamp_micros, parse_timestamp_nanos};
    let target = Target::Parameter("t");
    // 23 is coprime to the 146,097 days of the 400-year calendar cycle, so none is skipped.
    for days in SPANNER_DAYS.step_by(23) {
        let text = date_string(target, days).unwrap();
        assert_eq!(parse_date_days(&text), Some(days as i32), "{text}");
    }
    for (unit, micros) in [
        (TimeUnit::Second, 1_000_000),
        (TimeUnit::Millisecond, 1_000),
        (TimeUnit::Microsecond, 1),
    ] {
        for instant in
            (-62_135_596_800_000_000..253_402_300_800_000_000).step_by(31_415_926_535_897)
        {
            let value = instant / micros;
            let text = timestamp_string(target, unit, value).unwrap();
            assert_eq!(
                parse_timestamp_micros(&text),
                Some(value * micros),
                "{text}"
            );
        }
    }
    for value in (i64::MIN..=i64::MAX).step_by(1_837_465_920_183_746) {
        let text = timestamp_string(target, TimeUnit::Nanosecond, value).unwrap();
        assert_eq!(parse_timestamp_nanos(&text), Some(value), "{text}");
    }
}

/// A null array and an empty one stay distinct.
#[test]
fn lists_bind_as_arrays() {
    let ints = || [Some(vec![Some(1), None, Some(3)]), None, Some(vec![])];
    let expected = ints().map(|list| match list {
        Some(list) => Value::from(list.into_iter().collect::<Vec<Option<i32>>>()),
        None => Value::null(),
    });
    let list = ListArray::from_iter_primitive::<Int32Type, _, _>(ints());
    assert_eq!(sent(&list), expected);
    let list = LargeListArray::from_iter_primitive::<Int32Type, _, _>(ints());
    assert_eq!(sent(&list), expected);

    // Floats, as in embeddings, have their own code, which must encode them like a column's.
    let floats = Float32Array::from(vec![Some(0.5), None, Some(f32::NAN), Some(f32::INFINITY)]);
    let doubles: Float64Array = floats.iter().map(|value| value.map(f64::from)).collect();
    let floats: [ArrayRef; _] = [Arc::new(floats), Arc::new(doubles)];
    for floats in floats {
        let cells = sent(&floats);
        let expected = cells.chunks(2).map(|pair| Value::from(pair.to_vec()));
        let item = Arc::new(field(floats.data_type().clone()));
        let pairs = FixedSizeListArray::new(item, 2, floats, None);
        assert_eq!(sent(&pairs), expected.collect::<Vec<_>>());
    }

    // pyarrow and Polars type `[]` and `[None]` as `List(Null)`. Spanner rejects an ARRAY type
    // without an element type, so these bind untyped and take their type from the SQL.
    let item = Arc::new(field(DataType::Null));
    let offsets = OffsetBuffer::from_lengths([1, 0]);
    let nulls = ListArray::new(item, offsets, Arc::new(NullArray::new(1)), None);
    let expected = [vec![Value::null()], vec![]].map(Value::from);
    assert_eq!(sent(&nulls), expected);
    assert_eq!(parameter_type(&field(nulls.data_type().clone())), None);
}

/// A valid key can select a null value. The ADBC PostgreSQL driver once mishandled this
/// ("insufficient data left in message").
#[test]
fn dictionary_cells_bind_as_their_values() {
    let keys = || Int8Array::from(vec![Some(1), None, Some(0)]);
    let strings = StringArray::from(vec![None, Some("a")]);
    let strings = DictionaryArray::new(keys(), Arc::new(strings));
    let expected = [Some("a"), None, None];
    assert_eq!(sent(&strings), expected.map(Value::from));

    let lists = || [None, Some([Some(1)])];
    let lists: [ArrayRef; _] = [
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(lists())),
        Arc::new(LargeListArray::from_iter_primitive::<Int32Type, _, _>(
            lists(),
        )),
        Arc::new(FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            lists(),
            1,
        )),
    ];
    for lists in lists {
        let lists = DictionaryArray::new(keys(), lists);
        let expected = [Some(vec![1]), None, None];
        assert_eq!(sent(&lists), expected.map(Value::from));
    }

    // Polars sends `List(Categorical)` as a list of dictionary-encoded strings.
    let item = Arc::new(field(strings.data_type().clone()));
    let offsets = OffsetBuffer::from_lengths([1, 2]);
    let lists = LargeListArray::new(item, offsets, Arc::new(strings), None);
    let expected = [vec![Some("a")], vec![None, None]];
    assert_eq!(sent(&lists), expected.map(Value::from));
}

/// Dictionaries count as their values, lists as arrays, and strings with the `arrow.json` tag, which
/// the read path gives JSON columns, as JSON.
#[test]
fn nested_types_map_to_spanner_types() {
    use DataType::{Date32, Decimal128, Dictionary, FixedSizeBinary, FixedSizeList, Float32};
    use DataType::{Int8, Int64, LargeList, LargeUtf8, List, Null, UInt64, Utf8};
    use types::{array, bytes, date, float32, int64, json, string};
    let tagged =
        |data_type| field(data_type).with_metadata([("ARROW:extension:name", "arrow.json")]);
    let dictionary = |values| Dictionary(Box::new(Int8), Box::new(values));
    let list = |item| List(Arc::new(item));
    macro_rules! check {
        ($($field:expr => $spanner_type:expr, $column_type:literal;)*) => {$(
            let expected = (Some($spanner_type), $column_type.to_string());
            assert_eq!(spanner_types(&$field), expected);
        )*};
    }
    check! {
        field(FixedSizeBinary(4)) => bytes(), "BYTES(MAX)";
        field(dictionary(Utf8)) => string(), "STRING(MAX)";
        field(list(field(Date32))) => array(date()), "ARRAY<DATE>";
        field(list(field(dictionary(LargeUtf8)))) => array(string()), "ARRAY<STRING(MAX)>";
        field(FixedSizeList(Arc::new(field(Float32)), 768)) => array(float32()), "ARRAY<FLOAT32>";
        tagged(Utf8) => json(), "JSON";
        tagged(dictionary(dictionary(Utf8))) => json(), "JSON";
        field(list(tagged(Utf8))) => array(json()), "ARRAY<JSON>";
        field(dictionary(LargeList(Arc::new(tagged(Utf8))))) => array(json()), "ARRAY<JSON>";
        // The tag is only defined over string storage.
        tagged(Int64) => int64(), "INT64";
    }

    // Arrow arrays have no scale above 38, but a schema from the C ABI can declare one.
    let overflowing = Decimal128(38, 39);
    for (data_type, bindable) in [
        (Null, true),
        (list(field(Null)), true),
        (UInt64, false),
        (overflowing.clone(), false),
        (dictionary(overflowing.clone()), false),
        (list(field(overflowing)), false),
        (list(field(list(field(Int64)))), false),
        (dictionary(list(field(list(field(Int64))))), false),
        (list(field(dictionary(UInt64))), false),
    ] {
        assert_eq!(is_bindable(&data_type), bindable, "{data_type}");
        let schema = Schema::new(vec![Field::new("c", data_type, true)]);
        let error = create_table_sql("t", None, &schema, false).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        let expected = "ingest column \"c\": cannot create a Spanner column for Arrow type ";
        assert!(error.message.starts_with(expected), "{error}");
    }
}

/// An unsupported type is refused even for a null.
#[test]
fn unsupported_types_are_refused() {
    let numbers: ArrayRef = Arc::new(UInt64Array::from(vec![Some(1), None]));
    let keys = Int8Array::from(vec![None, Some(0)]);
    let dictionary: ArrayRef = Arc::new(DictionaryArray::new(keys, numbers.clone()));
    let nulls = |item| -> ArrayRef { Arc::new(ListArray::new_null(Arc::new(field(item)), 2)) };
    let lists = nulls(nulls(DataType::Int64).data_type().clone());
    let dictionaries = nulls(dictionary.data_type().clone());
    for (array, data_type) in [
        (&numbers, "UInt64"),
        (&dictionary, "UInt64"),
        (&lists, "List(List(Int64))"),
        (&dictionaries, "List(Dictionary(Int8, UInt64))"),
    ] {
        let reason = format!(": unsupported Arrow type {data_type}");
        assert_eq!(refused(array, &reason), [0, 1]);
    }
    let error = cell_value(Target::Parameter("p"), &numbers, 0).unwrap_err();
    let expected = "cannot bind parameter \"p\": unsupported Arrow type UInt64";
    assert_eq!(error.message, expected);
}

/// Without a primary key, Spanner adds a hidden one.
#[test]
fn a_new_table_keeps_names_and_nullability() {
    let schema = Schema::new(vec![
        Field::new("order", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    let columns = "(`order` INT64 NOT NULL, `name` STRING(MAX))";
    let sql = create_table_sql("t", None, &schema, false).unwrap();
    assert_eq!(sql, format!("CREATE TABLE `t` {columns}"));
    let sql = create_table_sql("t", Some("app"), &schema, true).unwrap();
    let expected = format!("CREATE TABLE IF NOT EXISTS `app`.`t` {columns}");
    assert_eq!(sql, expected);
}

/// Arrow accepts this column because all its keys are valid, but the column that an ingest creates
/// for it is `NOT NULL`.
#[test]
fn an_ingest_refuses_a_null_value_in_a_non_nullable_dictionary() {
    let strings = Arc::new(StringArray::from(vec![Some("a"), None]));
    let column: ArrayRef = Arc::new(DictionaryArray::new(Int8Array::from(vec![0, 1]), strings));
    let batch = RecordBatch::try_from_iter_with_nullable([("c", column, false)]).unwrap();
    let error = check_ingest_values(&batch).unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    let expected = "ingest column \"c\" is non-nullable but contains nulls";
    assert!(error.message.starts_with(expected), "{error}");
    check_ingest_values(&batch.slice(0, 1)).unwrap();
}

/// Names are case-insensitive, and reach Spanner in the query's spelling.
#[test]
fn columns_resolve_to_parameters_by_position_or_by_name() {
    let resolve = |sql, columns: &[&str], by_name| {
        let column: ArrayRef = Arc::new(NullArray::new(0));
        let columns = columns.iter().map(|name| (*name, column.clone(), true));
        let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
        resolve_parameter_names(sql, &batch, by_name)
    };
    // By position, the names of the columns don't matter.
    let names = resolve("SELECT @a, @b, '?'", &["b", "a"], false).unwrap();
    assert_eq!(names, ["a", "b"]);
    // Spanner reports the parameters without a column, here `@c`.
    let names = resolve("SELECT @a, @b, @c", &["b", "A"], true).unwrap();
    assert_eq!(names, ["b", "a"]);

    for (sql, columns, by_name, reason) in [
        ("SELECT @a, @b", &["a"][..], false, "but 1 column(s)"),
        ("SELECT @a", &["a", "b"], false, "but 2 column(s)"),
        ("SELECT @a, @b", &["a", "x"], true, "column \"x\""),
        ("SELECT @a", &["a", "A"], true, "the same query parameter"),
        ("SELECT ?", &["x"], false, "0 parameter(s)"),
        ("SELECT @a, ?", &["x", "y"], false, "1 parameter(s)"),
        ("SELECT ?", &["x"], true, "column \"x\""),
        ("SELECT '?' -- ?", &["x"], false, "0 parameter(s)"),
    ] {
        let error = resolve(sql, columns, by_name).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        assert!(error.message.contains(reason), "{error}");
        // GoogleSQL has no `?` placeholders, so the error points to named parameters.
        let hint = error.message.ends_with(POSITIONAL_PLACEHOLDER_HINT);
        assert_eq!(hint, sql.contains('?') && !sql.contains('\''), "{error}");
    }
}
