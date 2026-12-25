use std::sync::Arc;

use adbc_core::error::Status;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, FixedSizeListArray, Float32Array, Int32Array, Int64Array,
    RecordBatchOptions, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema};

use super::*;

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
fn chunks_stay_within_the_mutation_limit() {
    let batch = |rows: usize, columns: usize| {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![0; rows]));
        let columns = (0..columns).map(|i| (i.to_string(), column.clone()));
        RecordBatch::try_from_iter(columns).unwrap()
    };
    assert_eq!(INGEST_CHUNK_MUTATION_LIMIT, 20_000);
    assert_eq!(chunk_sizes(&[batch(2_000, 10)]), [2_000]);
    assert_eq!(chunk_sizes(&[batch(2_001, 10)]), [2_000, 1]);
    // A chunk can span batches.
    let batches = [1_001, 0, 1_001].map(|rows| batch(rows, 10));
    assert_eq!(chunk_sizes(&batches), [2_000, 2]);
    assert_eq!(chunk_sizes(&[batch(6_667, 3)]), [6_666, 1]);

    let rows = RecordBatchOptions::new().with_row_count(Some(100_000));
    let schema = Arc::new(Schema::empty());
    let no_columns = RecordBatch::try_new_with_options(schema, vec![], &rows).unwrap();
    assert_eq!(chunk_sizes(&[no_columns]), [100_000]);

    assert!(chunk_sizes(&[]).is_empty());
    assert!(chunk_sizes(&[batch(0, 10)]).is_empty());
}

/// The budget holds for the rows' own values, whether or not they share memory or are alike.
#[test]
fn chunks_stay_within_the_byte_budget() {
    fn batch(column: impl Array + 'static) -> RecordBatch {
        RecordBatch::try_from_iter([("c", Arc::new(column) as ArrayRef)]).unwrap()
    }
    // `n` rows of `value(n)` fit the budget and another one doesn't.
    let value = |n| "x".repeat(INGEST_CHUNK_BYTE_BUDGET / n - 8);
    let two = StringArray::from(vec![value(2); 5]);
    assert_eq!(chunk_sizes(&[batch(two)]), [2, 2, 1]);
    let oversized = StringArray::from(vec!["x".repeat(INGEST_CHUNK_BYTE_BUDGET + 1); 3]);
    assert_eq!(chunk_sizes(&[batch(oversized)]), [1, 1, 1]);

    let one = Arc::new(StringArray::from(vec![value(4)]));
    let shared_by_keys = DictionaryArray::new(Int32Array::from(vec![0; 8]), one);
    assert_eq!(chunk_sizes(&[batch(shared_by_keys)]), [4, 4]);
    let view = StringViewArray::from_iter_values([value(4)]);
    let views = vec![view.views()[0]; 8].into();
    let shared_by_views = StringViewArray::new(views, view.data_buffers().to_vec(), None);
    assert_eq!(chunk_sizes(&[batch(shared_by_views)]), [4, 4]);

    // A list counts its elements, 12 bytes for each of these floats.
    let item = Arc::new(Field::new_list_field(DataType::Float32, true));
    let floats = Arc::new(Float32Array::from(vec![0.5; 4 * 100_000]));
    let embeddings = FixedSizeListArray::new(item, 100_000, floats, None);
    assert_eq!(chunk_sizes(&[batch(embeddings)]), [3, 1]);

    // The average row is small, but the large ones come first.
    let large_then_small = (0..1_000).map(|row| if row < 8 { value(4) } else { String::new() });
    let uneven = batch(StringArray::from_iter_values(large_then_small));
    assert_eq!(chunk_sizes(std::slice::from_ref(&uneven))[0], 4);
    // A slice doesn't count the rest of its parent's buffers.
    assert_eq!(chunk_sizes(&[uneven.slice(8, 992)]), [992]);
}

#[test]
fn ingest_mode_parses_both_spellings_and_rejects_unknown() {
    let parse = |mode: OptionValue| ingest_mode_option(&OptionStatement::IngestMode, mode);
    for short in ["append", "create", "create_append", "replace"] {
        let canonical = format!("adbc.ingest.mode.{short}");
        for spelling in [short, &canonical] {
            assert_eq!(String::from(parse(spelling.into()).unwrap()), canonical);
        }
    }
    for (invalid, reason) in [
        (OptionValue::from("upsert"), "ingest mode \"upsert\""),
        (OptionValue::Int(1), "adbc.ingest.mode"),
    ] {
        let error = parse(invalid).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        assert!(error.message.contains(reason), "{error}");
    }
}
