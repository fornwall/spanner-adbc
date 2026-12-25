use DataType::{Binary, Boolean, Date32, Float32, Float64, Int64, Utf8};
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int64Array, StringArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_buffer::NullBuffer;
use chrono::{DateTime, Datelike, NaiveDate, Timelike, Utc};
use google_cloud_spanner::{model, types};

use super::*;

const NUMERIC: DataType = DataType::Decimal128(NUMERIC_PRECISION, NUMERIC_SCALE);

fn nanos() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

fn micros() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn field(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true)
}

fn list_of(item: DataType) -> DataType {
    DataType::List(Arc::new(field("item", item)))
}

fn struct_type(fields: Vec<(&str, Type)>) -> Type {
    let fields = fields.into_iter().map(|(name, ty)| {
        model::struct_type::Field::new()
            .set_name(name)
            .set_type(model::Type::from(ty))
    });
    model::Type::new()
        .set_code(model::TypeCode::Struct)
        .set_struct_type(model::StructType::new().set_fields(fields))
        .into()
}

/// A column of `values`, then a NULL, and one more as the field of a NULL struct.
fn build(data_type: &DataType, values: &[Value]) -> Result<ArrayRef> {
    let mut builder = ColumnBuilder::new(data_type);
    for value in values.iter().chain([&Value::null()]) {
        builder.push(Some(value), &mut 0)?;
    }
    builder.push(None, &mut 0)?;
    builder.finish()
}

#[test]
fn spanner_types_map_to_arrow_types() {
    let code = |code: i32| Type::from(model::Type::new().set_code(model::TypeCode::from(code)));
    let column = |data_type| field("c", data_type);
    // The tag is on the field that holds the JSON, not on the list or struct around it.
    let json = |name| {
        let metadata = [
            ("ARROW:extension:name", "arrow.json"),
            ("ARROW:extension:metadata", ""),
        ];
        field(name, Utf8).with_metadata(metadata)
    };
    let row = struct_type(vec![
        ("x", types::int64()),
        ("x", types::json()),
        ("", types::array(types::json())),
    ]);
    let json_list = DataType::List(Arc::new(json("item")));
    let row_fields = vec![field("x", Int64), json("x"), field("", json_list)];
    let row_type = DataType::Struct(row_fields.into());
    for (ty, expected) in [
        (types::bool(), column(Boolean)),
        (types::int64(), column(Int64)),
        (types::pg_oid(), column(Int64)),
        (types::float32(), column(Float32)),
        (types::float64(), column(Float64)),
        (types::numeric(), column(NUMERIC)),
        (types::string(), column(Utf8)),
        (types::json(), json("c")),
        (types::pg_jsonb(), json("c")),
        (types::uuid(), column(Utf8)),
        (types::interval(), column(Utf8)),
        (types::bytes(), column(Binary)),
        (types::date(), column(Date32)),
        (types::timestamp(), column(nanos())),
        (types::proto_enum("pkg.Color"), column(Int64)),
        (types::proto("pkg.Message"), column(Binary)),
        (types::array(row.clone()), column(list_of(row_type.clone()))),
        (row, column(row_type)),
        // Shapes Spanner does not send fall back to text.
        (types::array(types::array(types::int64())), column(Utf8)),
        (types::array(Type::default()), column(Utf8)),
        (code(9), column(Utf8)), // STRUCT without fields
        (code(999), column(Utf8)),
    ] {
        let mapped = arrow_field("c", &ty, TimestampPrecision::default()).unwrap();
        assert_eq!(mapped, expected, "{ty:?}");
        // An empty result still builds columns of the schema's types.
        let empty = ColumnBuilder::new(mapped.data_type()).finish().unwrap();
        assert_eq!(empty.data_type(), mapped.data_type());
        assert!(empty.is_empty());
    }
    let ty = types::array(types::timestamp());
    let mapped = arrow_field("c", &ty, TimestampPrecision::Microseconds).unwrap();
    assert_eq!(mapped, column(list_of(micros())));
}

/// A hostile server can't exhaust the stack.
#[test]
fn a_type_nested_too_deeply_is_an_error() {
    let nested = |depth| (0..depth).fold(types::int64(), |ty, _| struct_type(vec![("f", ty)]));
    let map = |depth| arrow_field("c", &nested(depth), TimestampPrecision::default());
    map(MAX_TYPE_NESTING_DEPTH).unwrap();
    let error = map(MAX_TYPE_NESTING_DEPTH + 1).unwrap_err();
    assert_eq!(error.status, Status::Internal);
    assert!(error.message.contains("maximum depth"), "{error}");
}

#[test]
fn wire_values_decode_exactly() {
    macro_rules! check {
        ($($array:ident $(, $data_type:expr)? => {$($wire:expr => $value:expr),* $(,)?})*) => {$(
            let expected = $array::from(vec![$(Some($value),)* None, None]);
            $(let expected = expected.with_data_type($data_type);)?
            let wire = [$(Value::from($wire)),*];
            let built = build(expected.data_type(), &wire).unwrap();
            assert_eq!(built.as_ref(), &expected as &dyn Array);
        )*};
    }
    let above_2_53 = (1_i64 << 53) + 1;
    let tiny = f32::from_bits(1);
    let max_numeric = 10_i128.pow(38) - 1;
    check! {
        BooleanArray => {true => true, false => false}
        Int64Array => {above_2_53 => above_2_53, i64::MIN => i64::MIN}
        Float64Array => {
            "NaN" => f64::NAN, "Infinity" => f64::INFINITY, "-Infinity" => f64::NEG_INFINITY,
            "1e30" => 1e30, 1.25 => 1.25, -0.0 => -0.0,
        }
        Float32Array => {
            f64::from(f32::MIN) => f32::MIN, f64::from(f32::MAX) => f32::MAX,
            f64::from(tiny) => tiny, -0.0 => -0.0, "NaN" => f32::NAN, "Infinity" => f32::INFINITY,
        }
        Date32Array => {
            "1970-01-01" => 0, "1969-12-31" => -1,
            "0001-01-01" => -719_162, "9999-12-31" => 2_932_896,
        }
        TimestampNanosecondArray, nanos() => {
            "1970-01-01T00:00:00Z" => 0, "1969-12-31T23:59:59.999999999Z" => -1,
            "2024-01-15T12:34:56.7Z" => 1_705_322_096_700_000_000,
        }
        // Digits past the microseconds are cut off towards the past.
        TimestampMicrosecondArray, micros() => {
            "0001-01-01T00:00:00Z" => -62_135_596_800_000_000,
            "9999-12-31T23:59:59.999999999Z" => 253_402_300_799_999_999,
            "1969-12-31T23:59:59.9999999Z" => -1,
        }
        Decimal128Array, NUMERIC => {
            "0" => 0, "-0" => 0, "1.5" => 1_500_000_000, "-2.25" => -2_250_000_000,
            "99999999999999999999999999999.999999999" => max_numeric,
            "-99999999999999999999999999999.999999999" => -max_numeric,
        }
        BinaryArray => {"AQID" => &[1_u8, 2, 3][..], "" => &[][..]}
        StringArray => {
            "naïve 日本語" => "naïve 日本語", "" => "", true => "true",
            vec![Value::from(1.5), Value::null(), "a".into()] => r#"[1.5,null,"a"]"#,
        }
    }
}

#[test]
fn malformed_values_are_errors_naming_the_type_and_value() {
    macro_rules! check {
        ($($spanner_type:literal, $data_type:expr => $($wire:expr),*;)*) => {$(
            for wire in [$(Value::from($wire)),*] {
                let shown = value_to_json(&wire).unwrap();
                let error = build(&$data_type, &[wire]).unwrap_err();
                assert_eq!(error.status, Status::InvalidData, "{error}");
                let expected = format!(concat!("cannot decode Spanner ", $spanner_type, " wire value {}"), shown);
                assert_eq!(error.message, expected);
            }
        )*};
    }
    check! {
        "BOOL", Boolean => "true";
        // A number may already have been rounded through f64.
        "INT64", Int64 => 42.0, "9223372036854775808";
        "FLOAT64", Float64 => "1e999";
        "FLOAT32", Float32 => f64::MAX, "-1e39", "abc";
        "DATE", Date32 => "2023-02-29";
        // Malformed, not out of range.
        "TIMESTAMP", nanos() => "2024-13-45T99:99:99Z", "0000-01-01T00:00:00Z";
        "TIMESTAMP", micros() => "2024-01-01T00:00:00+00:00";
        "NUMERIC", NUMERIC => "NaN";
        "BYTES", Binary => "!!!";
        "ARRAY", list_of(Int64) => "scalar";
        "STRUCT", DataType::Struct(vec![field("id", Int64)].into()) => "scalar";
    }

    let item = DataType::Struct(vec![field("price", NUMERIC)].into());
    let schema = Schema::new(vec![field("Items", list_of(item))]);
    let mut batch = BatchBuilder::new(Arc::new(schema));
    let error = batch.push(&[vec![vec!["abc"]].into()]).unwrap_err();
    let expected =
        r#"column "Items": field "price": cannot decode Spanner NUMERIC wire value "abc""#;
    assert_eq!(error.message, expected);
}

#[test]
fn a_timestamp_beyond_nanoseconds_points_to_the_option() {
    let wire = [Value::from("1500-06-15T12:34:56Z")];
    let error = build(&nanos(), &wire).unwrap_err();
    assert_eq!(error.status, Status::InvalidData);
    let option = "set spanner.max_timestamp_precision=microseconds to read it";
    assert!(
        error.message.contains("\"1500-06-15T12:34:56Z\""),
        "{error}"
    );
    assert!(error.message.ends_with(option), "{error}");
    build(&micros(), &wire).unwrap();
}

/// `text` and every text that one edit makes of it: a character removed, replaced or inserted.
fn edits(text: &str) -> Vec<String> {
    let mut edits = vec![text.to_string()];
    for at in 0..=text.len() {
        let (before, after) = text.split_at(at);
        let rest = after.get(1..);
        edits.extend(rest.map(|rest| format!("{before}{rest}")));
        for c in "0123456789+-.:/ TZtzeEa".chars() {
            edits.push(format!("{before}{c}{after}"));
            edits.extend(rest.map(|rest| format!("{before}{c}{rest}")));
        }
    }
    edits
}

/// chrono accepts more than Spanner sends: any RFC 3339 timestamp, and dates with signs, spaces and
/// other numbers of digits.
#[test]
fn dates_and_timestamps_match_chrono() {
    let check_date = |text: &str| {
        let date = NaiveDate::parse_from_str(text, "%Y-%m-%d").ok();
        let date = date.filter(|date| date.year() >= 1 && date.to_string() == text);
        let days = date.map(|date| (date - NaiveDate::default()).num_days() as i32);
        assert_eq!(parse_date_days(text), days, "{text}");
    };
    let check_timestamp = |text: &str| {
        let canonical = |time: &DateTime<Utc>| {
            let seconds = time.format("%Y-%m-%dT%H:%M:%S").to_string();
            let leap_second = time.nanosecond() >= 1_000_000_000;
            let nanoseconds = text.len() <= "2024-01-15T12:34:56.123456789Z".len();
            time.year() >= 1
                && !leap_second
                && nanoseconds
                && text.starts_with(&seconds)
                && text.ends_with('Z')
        };
        let time = DateTime::parse_from_rfc3339(text).ok();
        let time = time.map(|time| time.to_utc()).filter(canonical);
        let micros = time.map(|time| time.timestamp_micros());
        assert_eq!(parse_timestamp_micros(text), micros, "{text}");
        let nanos = time.and_then(|time| time.timestamp_nanos_opt());
        assert_eq!(parse_timestamp_nanos(text), nanos, "{text}");
    };
    for year in 0..=9999 {
        for day in ["02-28", "02-29", "03-01", "12-31"] {
            check_date(&format!("{year:04}-{day}"));
        }
        check_timestamp(&format!("{year:04}-02-28T23:59:59.987654321Z"));
    }
    for year in [2023, 2024] {
        for month in 0..=13 {
            for day in 0..=32 {
                check_date(&format!("{year}-{month:02}-{day:02}"));
            }
        }
    }
    for text in edits("2024-01-15") {
        check_date(&text);
    }
    for text in [
        "2024-01-15T20:50:50Z",
        // The first and last instants that fit an Arrow timestamp in nanoseconds.
        "1677-09-21T00:12:43.145224192Z",
        "2262-04-11T23:47:16.854775807Z",
    ] {
        for text in edits(text) {
            check_timestamp(&text);
        }
    }
}

/// NUMERIC text as an unscaled value at scale 9, by moving the decimal point.
fn reference_numeric(text: &str) -> Option<i128> {
    let magnitude = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (mantissa, exponent) = magnitude.split_once(['e', 'E']).unwrap_or((magnitude, "0"));
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let exponent_digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    let digits = [int, frac, exponent_digits];
    if int.len() + frac.len() == 0
        || exponent_digits.is_empty()
        || !digits.concat().bytes().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    // Moving it further doesn't matter: the value is too large or too precise by then.
    let exponent = exponent.parse::<i64>().unwrap().clamp(-90, 90);
    let padded = format!("{int:0>100}{frac:0<100}");
    let (kept, dropped) = padded.split_at((100 + 9 + exponent) as usize);
    let kept = kept.trim_start_matches('0');
    if kept.len() > 38 || dropped.contains(|c| c != '0') {
        return None;
    }
    let value = kept.parse().unwrap_or(0);
    Some(if text.starts_with('-') { -value } else { value })
}

/// Spanner sends `[-]digits[.digits]`, but the wire format also allows a `+`, an empty integer or
/// fraction part and an exponent. Padding zeros don't count towards the 38 digits.
#[test]
fn numerics_match_the_reference() {
    let check =
        |text: &str| assert_eq!(parse_numeric_i128(text), reference_numeric(text), "{text}");
    let digits = "0123456789".repeat(4);
    for int in 0..=31 {
        for frac in 0..=11 {
            for int in [&digits[..int], &"9".repeat(int), &"0".repeat(int)] {
                check(&format!("-{int}.{}", &digits[..frac]));
                check(&format!("{int}{}", &"0.0000000000000"[..frac + 2]));
            }
        }
    }
    for len in 1..=40 {
        for exponent in -45..=45 {
            check(&format!("{}e{exponent}", &digits[..len]));
            check(&format!(".{}e{exponent}", &digits[..len]));
            check(&format!("9.{}e{exponent}", "0".repeat(len)));
        }
    }
    for text in [
        "-12.5",
        "+.5e-2",
        "5.",
        "1E+5",
        "0e2147483648",
        "1e2147483648",
    ] {
        for text in edits(text) {
            check(&text);
        }
    }
}

/// Structs arrive as lists in field order, so duplicate and empty names don't matter.
#[test]
fn arrays_and_structs_keep_nulls_and_positional_fields() {
    let wire = [
        Vec::<i64>::new().into(),
        vec![Some(1_i64), None, Some(3)].into(),
    ];
    let list = build(&list_of(Int64), &wire).unwrap();
    let expected = [Some(vec![]), Some(vec![Some(1), None, Some(3)]), None, None];
    let expected = ListArray::from_iter_primitive::<Int64Type, _, _>(expected);
    assert_eq!(list.as_ref(), &expected as &dyn Array);

    let fields = Fields::from(vec![
        field("x", Int64),
        field("x", Utf8),
        field("", Boolean),
    ]);
    let ty = DataType::Struct(fields.clone());
    let wire = [
        vec![Value::from("1"), "a".into(), true.into()].into(),
        vec![Value::null(); 3].into(),
    ];
    let expected = StructArray::new(
        fields,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, None, None])),
            Arc::new(StringArray::from(vec![Some("a"), None, None, None])),
            Arc::new(BooleanArray::from(vec![Some(true), None, None, None])),
        ],
        Some(NullBuffer::from(vec![true, true, false, false])),
    );
    let row = build(&ty, &wire).unwrap();
    assert_eq!(row.as_ref(), &expected as &dyn Array);
    for count in [0, 2, 4] {
        let error = build(&ty, &[vec!["1"; count].into()]).unwrap_err();
        assert_eq!(error.status, Status::InvalidData);
        let expected = format!("expected 3 fields, got {count}");
        assert!(error.message.ends_with(&expected), "{error}");
    }

    let wire = [Vec::<Value>::new().into()];
    let row = build(&DataType::Struct(Fields::empty()), &wire).unwrap();
    let valid = NullBuffer::from(vec![true, false, false]);
    let expected = StructArray::new_empty_fields(3, Some(valid));
    assert_eq!(row.as_ref(), &expected as &dyn Array);
}

#[test]
fn the_precision_option_parses_its_own_names() {
    let parse = |text: &str| TimestampPrecision::parse_option(text.into());
    for precision in [
        TimestampPrecision::NanosecondsErrorOnOverflow,
        TimestampPrecision::Microseconds,
    ] {
        assert_eq!(parse(precision.as_str()).unwrap(), precision);
    }
    assert_eq!(parse("").unwrap(), TimestampPrecision::default());
    // Snowflake's wrapping `nanoseconds` mode is not offered.
    let error = parse("nanoseconds").unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    assert!(error.message.ends_with("got \"nanoseconds\""), "{error}");
}

/// A query that runs once per bound row returns a batch for each, so a small batch must not reserve
/// memory for a large one.
#[test]
fn a_small_batch_takes_little_memory() {
    let scalars = [
        Boolean,
        Int64,
        Float64,
        Float32,
        Date32,
        nanos(),
        micros(),
        NUMERIC,
        Binary,
        Utf8,
    ];
    let lists = scalars.clone().map(list_of);
    for data_type in scalars.into_iter().chain(lists) {
        let size = build(&data_type, &[]).unwrap().get_buffer_memory_size();
        assert!(size <= 256, "{data_type}: {size} bytes for two NULLs");
    }
}

/// Arrow can't infer the length of a batch without columns, as from planning a statement that
/// returns nothing.
#[test]
fn a_result_without_columns_is_an_empty_batch() {
    let batch = BatchBuilder::new(Arc::new(Schema::empty())).finish();
    let batch = batch.unwrap();
    assert_eq!((batch.num_columns(), batch.num_rows()), (0, 0));
}

/// The reader ends a batch by this size, so NULLs, empty values and JSON text must count too.
#[test]
fn batch_bytes_count_strings_and_nested_value_storage() {
    let bytes = |item, list: Vec<Value>| {
        let schema = Schema::new(vec![field("c", list_of(item))]);
        let mut batch = BatchBuilder::new(Arc::new(schema));
        batch.push(&[list.into()]).unwrap();
        batch.bytes()
    };
    let value = size_of::<Value>();
    assert_eq!(bytes(Boolean, vec![Value::null(), false.into()]), 3 * value);
    assert_eq!(bytes(Utf8, vec!["".into(), "hello".into()]), 3 * value + 5);
    let json = r#"["a","b"]"#.len();
    assert_eq!(bytes(Utf8, vec![vec!["a", "b"].into()]), 2 * value + json);
}
