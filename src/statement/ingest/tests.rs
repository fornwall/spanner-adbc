use std::sync::Arc;

use adbc_core::error::Status;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, FixedSizeListArray, Float32Array, Int32Array, Int64Array,
    RecordBatchOptions, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema};

use super::*;

/// A batch of `rows` rows with `columns` Int64 columns, 8 bytes per cell.
fn int_batch(rows: usize, columns: usize) -> RecordBatch {
    let fields: Vec<Field> = (0..columns)
        .map(|i| Field::new(format!("c{i}"), DataType::Int64, false))
        .collect();
    let arrays: Vec<ArrayRef> = (0..columns)
        .map(|_| Arc::new(Int64Array::from(vec![0_i64; rows])) as ArrayRef)
        .collect();
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .unwrap()
}

fn one_column(array: impl Array + 'static) -> RecordBatch {
    RecordBatch::try_from_iter([("c", Arc::new(array) as ArrayRef)]).unwrap()
}

/// The number of rows in each chunk that an ingest of `batches` commits.
fn chunk_sizes(batches: &[RecordBatch]) -> Vec<usize> {
    let mut sizes = Vec::new();
    for_each_chunk(batches, "t", |rows, mutations| {
        assert_eq!(rows.len(), mutations.len());
        sizes.push(rows.len());
        Ok(())
    })
    .unwrap();
    sizes
}

#[test]
fn ingest_chunks_cut_at_the_mutation_limit_across_batches() {
    let per_chunk = INGEST_CHUNK_MUTATION_LIMIT / 10;
    assert_eq!(chunk_sizes(&[int_batch(per_chunk, 10)]), [per_chunk]);
    assert_eq!(chunk_sizes(&[int_batch(per_chunk + 1, 10)]), [per_chunk, 1]);
    // A chunk can span batches.
    let half = per_chunk / 2 + 1;
    assert_eq!(
        chunk_sizes(&[int_batch(half, 10), int_batch(0, 10), int_batch(half, 10)]),
        [per_chunk, 2]
    );
    // 20,000 / 3 rounds down.
    assert_eq!(chunk_sizes(&[int_batch(6_667, 3)]), [6_666, 1]);
}

#[test]
fn ingest_chunks_cut_at_the_byte_budget() {
    // Two rows of just under 2 MiB fit the 4 MiB budget; a third doesn't.
    let value = "x".repeat(2 * 1024 * 1024 - 8);
    let batch = one_column(StringArray::from(vec![value.as_str(); 5]));
    assert_eq!(chunk_sizes(&[batch]), [2, 2, 1]);
}

/// The budget holds for the rows' own values, whether or not they share memory or are alike.
#[test]
fn ingest_chunks_measure_each_row() {
    let value = "x".repeat(1024 * 1024 - 8);
    let shared_by_keys = DictionaryArray::new(
        Int32Array::from(vec![0; 8]),
        Arc::new(StringArray::from(vec![value.as_str()])),
    );
    assert_eq!(chunk_sizes(&[one_column(shared_by_keys)]), [4, 4]);

    let view = StringViewArray::from_iter_values([value.as_str()]);
    let shared_by_views = StringViewArray::new(
        vec![view.views()[0]; 8].into(),
        view.data_buffers().to_vec(),
        None,
    );
    assert_eq!(chunk_sizes(&[one_column(shared_by_views)]), [4, 4]);

    // A list counts its elements, 12 bytes for each of these floats.
    let item = Arc::new(Field::new_list_field(DataType::Float32, true));
    let floats = Arc::new(Float32Array::from(vec![0.5; 4 * 100_000]));
    let embeddings = FixedSizeListArray::new(item, 100_000, floats, None);
    assert_eq!(chunk_sizes(&[one_column(embeddings)]), [3, 1]);

    // The average row is small, but the large ones come first.
    let large_then_small = (0..1_000).map(|row| if row < 8 { value.as_str() } else { "" });
    let uneven = one_column(StringArray::from_iter_values(large_then_small));
    assert_eq!(chunk_sizes(std::slice::from_ref(&uneven))[0], 4);
    // A slice doesn't count the rest of its parent's buffers.
    assert_eq!(chunk_sizes(&[uneven.slice(8, 992)]), [992]);
}

#[test]
fn ingest_chunks_never_starve_on_an_oversized_row() {
    let value = "x".repeat(INGEST_CHUNK_BYTE_BUDGET + 1);
    let batch = one_column(StringArray::from(vec![value.as_str(); 3]));
    assert_eq!(chunk_sizes(&[batch]), [1, 1, 1]);
    assert_eq!(chunk_sizes(&[int_batch(100_000, 0)]), [100_000]);
}

#[test]
fn ingest_of_zero_rows_emits_no_chunks() {
    assert!(chunk_sizes(&[]).is_empty());
    assert!(chunk_sizes(&[int_batch(0, 10)]).is_empty());
}

#[test]
fn mid_ingest_failure_notes_committed_rows() {
    let source = || {
        let mut e = err("Spanner error: row already exists", Status::AlreadyExists);
        e.vendor_code = 6; // gRPC ALREADY_EXISTS
        e.details = Some(vec![(
            "google.rpc.errorinfo".to_string(),
            br#"{"reason":"DUPLICATE_KEY"}"#.to_vec(),
        )]);
        e
    };
    let untouched = note_rows_already_committed(source(), 0);
    assert_eq!(untouched.message, "Spanner error: row already exists");
    assert_eq!(untouched.status, Status::AlreadyExists);
    let annotated = note_rows_already_committed(source(), 4_000);
    assert!(
        annotated
            .message
            .contains("4000 row(s) from this bulk ingest were already committed"),
        "{}",
        annotated.message
    );
    assert!(
        annotated.message.contains("row already exists"),
        "{}",
        annotated.message
    );
    assert_eq!(annotated.status, Status::AlreadyExists);
    assert_eq!(annotated.vendor_code, 6);
    assert_eq!(annotated.details, source().details);
}

#[test]
fn timed_out_or_cancelled_chunk_reports_unknown_outcome() {
    for status in [Status::Timeout, Status::Cancelled] {
        // The failing chunk may have landed even if no earlier chunk did.
        let first = note_rows_already_committed(err("commit interrupted", status), 0);
        assert_eq!(first.status, status);
        assert!(
            first.message.contains("outcome is unknown")
                && first.message.contains("duplicate rows"),
            "{}",
            first.message
        );

        let later = note_rows_already_committed(err("commit interrupted", status), 4_000);
        assert!(
            later
                .message
                .contains("4000 row(s) from this bulk ingest were already committed"),
            "{}",
            later.message
        );
        assert!(
            later.message.contains("outcome is unknown"),
            "{}",
            later.message
        );
    }
}

#[test]
fn accepts_only_the_connections_own_ingest_catalog() {
    assert_eq!(
        check_target_catalog("adbc-test".to_string(), "adbc-test").unwrap(),
        "adbc-test"
    );
    for other in ["main", ""] {
        let error = check_target_catalog(other.to_string(), "adbc-test").unwrap_err();
        assert_eq!(error.status, Status::NotImplemented);
    }
}

#[test]
fn ingest_mode_parses_both_spellings_and_rejects_unknown() {
    let key = OptionStatement::IngestMode;
    for (canonical, short, mode) in [
        ("adbc.ingest.mode.append", "append", IngestMode::Append),
        ("adbc.ingest.mode.create", "create", IngestMode::Create),
        (
            "adbc.ingest.mode.create_append",
            "create_append",
            IngestMode::CreateAppend,
        ),
        ("adbc.ingest.mode.replace", "replace", IngestMode::Replace),
    ] {
        for spelling in [canonical, short] {
            assert_eq!(
                ingest_mode_option(&key, OptionValue::String(spelling.into())).unwrap(),
                mode,
                "spelling {spelling:?}"
            );
        }
        assert_eq!(String::from(mode), canonical);
    }
    let error = ingest_mode_option(&key, OptionValue::String("upsert".into())).unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    assert!(error.message.contains("ingest mode \"upsert\""), "{error}");
    let error = ingest_mode_option(&key, OptionValue::Int(1)).unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    assert!(error.message.contains("adbc.ingest.mode"), "{error}");
}
