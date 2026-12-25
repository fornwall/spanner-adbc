use std::sync::Arc;
use std::time::Instant;

use arrow_schema::Schema;

use super::*;
use crate::mock_server::{Script, emulator_database, serve, stream, text};
use crate::runtime::new_runtime;
use crate::runtime::tests::{Source, forked_runtime};

/// Queries a server that answers with `rows`, one STRING value each, and passes the result to
/// `read` when all of them have arrived.
fn with_result<T>(rows: Vec<String>, read: impl AsyncFnOnce(SharedRuntime, ResultSet) -> T) -> T {
    let server = serve(Script {
        query: Box::new(move |_, request| {
            let rows = rows.iter().map(String::as_str);
            Ok(stream([Ok(text(request, rows))]))
        }),
        ..Default::default()
    });
    let database = emulator_database(&server.endpoint);
    let connected = database.connect(Instant::now()).unwrap();
    let runtime = new_runtime().unwrap();
    runtime.block_on(async {
        let transaction = connected.client.single_use().build();
        let result = transaction.execute_query("SELECT c FROM t").await;
        read(runtime.clone(), result.unwrap()).await
    })
}

/// Reads `rows` in batches of two. Returns whether that takes a task, and the size of each batch.
fn read_in_pairs(rows: Vec<String>) -> (bool, Vec<usize>) {
    with_result(rows, async |runtime, rs| {
        let (cancel, precision) = (CancelSignal::new(), TimestampPrecision::default());
        let reader = stream_query(runtime, cancel, rs, 2, precision, None, None).await;
        let mut reader = reader.unwrap();
        let task = reader.rest.is_some();
        let sizes = reader.by_ref().map(|batch| batch.unwrap().num_rows());
        let sizes = sizes.collect();
        assert!(reader.next().is_none());
        (task, sizes)
    })
}

/// Most results are small, and a task would take a fifth of the CPU time of a query for one row.
#[test]
fn a_result_that_ends_in_the_first_batch_starts_no_task() {
    let rows = |n| vec!["row".to_string(); n];
    assert_eq!(read_in_pairs(rows(0)), (false, vec![]));
    assert_eq!(read_in_pairs(rows(1)), (false, vec![1]));
    // Only the next pull finds that nothing is left.
    assert_eq!(read_in_pairs(rows(2)), (true, vec![2]));
    assert_eq!(read_in_pairs(rows(3)), (true, vec![2, 1]));
}

/// A batch is capped by size as well as by rows, and a row over the cap still forms one.
#[test]
fn a_batch_ends_at_the_byte_budget() {
    let rows = [CHUNK_BYTE_BUDGET, 1, 1].map(|len| "x".repeat(len));
    assert_eq!(read_in_pairs(rows.to_vec()), (true, vec![1, 2]));
}

/// A dropped or cancelled reader would otherwise convert up to a whole batch that has already
/// arrived before it stops.
#[test]
fn pulling_a_batch_yields_between_rows_that_are_ready() {
    with_result(vec!["x".repeat(YIELD_BYTES / 2); 3], async |_, rs| {
        let schema = build_schema(rs.metadata(), TimestampPrecision::default()).unwrap();
        let mut rs = Some(rs);
        let mut pull = std::pin::pin!(pull_batch(&mut rs, None, &schema, 3));
        assert!(futures_util::poll!(&mut pull).is_pending());
        assert_eq!(pull.await.unwrap().unwrap().unwrap().num_rows(), 3);
    });
}

fn reader_of(
    runtime: SharedRuntime,
    source: impl ChunkSource<Chunk = RecordBatch>,
) -> SpannerBatchReader {
    let schema = Arc::new(Schema::empty());
    SpannerBatchReader::new(runtime, CancelSignal::new(), schema, None, Some(source))
}

#[test]
fn background_fetch_panic_is_an_error_not_end_of_stream() {
    let source = Source(|| -> std::future::Ready<Result<Option<RecordBatch>>> {
        panic!("row decoder failed")
    });
    let mut reader = reader_of(new_runtime().unwrap(), source);
    let error = reader.next().unwrap().unwrap_err().to_string();
    assert!(error.contains("result is incomplete"), "{error}");
    assert!(error.contains("row decoder failed"), "{error}");
    assert!(reader.next().is_none());
}

/// Aborting the task takes the runtime's locks. A child forked while a thread of the parent held
/// one hung when it dropped its copy of the reader.
#[test]
fn a_forked_child_leaves_the_prefetch_task_alone() {
    let (held, stopped) = std::sync::mpsc::channel::<()>();
    let source = Source(move || {
        let _ = &held;
        std::future::pending()
    });
    drop(reader_of(forked_runtime(), source));
    let outcome = stopped.recv_timeout(Duration::from_millis(200));
    assert_eq!(outcome, Err(std::sync::mpsc::RecvTimeoutError::Timeout));
}
