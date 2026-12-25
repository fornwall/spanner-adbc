//! Benchmarks for decoding synthetic Spanner wire values into Arrow batches, through the hidden
//! `bench_support` module.
//!
//! Run with `cargo bench`, or `cargo bench -- --test` for a single pass. Each benchmark converts
//! one default-size batch of 8192 rows.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use base64::Engine as _;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use google_cloud_spanner::value::{ToValue, Value};
use spanner_adbc::bench_support::build_batch;

/// The default `spanner.rows_per_batch`.
const ROWS: usize = 8192;

/// Benchmark converting [`ROWS`] rows of columns of `types`.
fn bench(c: &mut Criterion, name: &str, types: Vec<DataType>, row: impl Fn(usize) -> Vec<Value>) {
    let fields = types
        .into_iter()
        .enumerate()
        .map(|(i, ty)| Field::new(format!("c{i}"), ty, true))
        .collect::<Fields>();
    let schema = Arc::new(Schema::new(fields));
    let rows: Vec<Vec<Value>> = (0..ROWS).map(row).collect();
    let mut group = c.benchmark_group("row_to_arrow");
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function(name, |b| {
        b.iter(|| build_batch(schema.clone(), &rows).expect("benchmark values must decode"))
    });
    group.finish();
}

/// NULL in every 16th row.
fn sparse(i: usize, value: impl ToValue) -> Value {
    (i % 16 != 0).then_some(value).to_value()
}

fn bench_conversion(c: &mut Criterion) {
    // The common flat shape. INT64 arrives as a string, FLOAT64 and BOOL natively.
    let scalars = [
        DataType::Int64,
        DataType::Float64,
        DataType::Utf8,
        DataType::Boolean,
    ];
    let scalar_row = |i: usize| {
        vec![
            sparse(i, (i as i64).wrapping_mul(2_654_435_761)),
            (i as f64 * 0.25).to_value(),
            format!("row-{i}-payload").to_value(),
            (i % 3 == 0).to_value(),
        ]
    };
    bench(
        c,
        "scalars_int64_float64_string_bool",
        scalars.to_vec(),
        scalar_row,
    );
    let wide = vec![scalars; 16].concat();
    bench(c, "wide_64_scalars", wide, |i| {
        (0..16).flat_map(|j| scalar_row(i * 16 + j)).collect()
    });

    // Types parsed from strings.
    let date = |i: usize| format!("2024-{:02}-{:02}", 1 + i % 12, 1 + i % 28);
    let nanoseconds = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    bench(
        c,
        "temporal_date_timestamp_numeric",
        vec![DataType::Date32, nanoseconds, DataType::Decimal128(38, 9)],
        |i| {
            let (minute, second) = ((i / 60) % 60, i % 60);
            vec![
                date(i).to_value(),
                format!("2024-01-15T12:{minute:02}:{second:02}.{i:09}Z").to_value(),
                format!("{i}.{i:09}").to_value(),
            ]
        },
    );
    bench(c, "dates_date32", vec![DataType::Date32], |i| {
        vec![sparse(i, date(i))]
    });

    // 48 decoded bytes per cell.
    bench(c, "bytes_binary", vec![DataType::Binary], |i| {
        let payload: Vec<u8> = (0..48).map(|j| ((i + j) % 256) as u8).collect();
        let encoded = base64::engine::general_purpose::STANDARD.encode(&payload);
        vec![sparse(i, encoded)]
    });

    // Eight elements per array; structs are positional lists, as on the wire.
    let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    let pair = DataType::Struct(Fields::from(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    bench(c, "nested_array_int64_struct", vec![list, pair], |i| {
        let items: Vec<i64> = (0..8).map(|j| (i * 8 + j) as i64).collect();
        let pair = vec![(i as i64).to_value(), format!("name-{i}").to_value()];
        vec![items.to_value(), pair.to_value()]
    });

    let fields = (0..32)
        .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
        .collect::<Fields>();
    bench(
        c,
        "wide_struct_32_int64",
        vec![DataType::Struct(fields)],
        |i| {
            let values: Vec<i64> = (0..32).map(|j| (i * 32 + j) as i64).collect();
            vec![sparse(i, values)]
        },
    );
}

criterion_group!(benches, bench_conversion);
criterion_main!(benches);
