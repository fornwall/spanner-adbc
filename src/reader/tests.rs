use std::sync::Arc;

use adbc_core::{Connection, Optionable, Statement};
use arrow_array::cast::AsArray;
use arrow_schema::Schema;
use spanner_grpc_mock::MockSpanner;
use spanner_grpc_mock::google::spanner::v1;
use tokio::sync::mpsc;

use super::*;
use crate::mock_server::MockServer;

/// The start of a result with STRING columns called `names`.
fn columns(names: &[&str]) -> v1::PartialResultSet {
    let fields = names.iter().map(|name| v1::struct_type::Field {
        name: name.to_string(),
        r#type: Some(v1::Type {
            code: v1::TypeCode::String as i32,
            ..Default::default()
        }),
    });
    v1::PartialResultSet {
        metadata: Some(v1::ResultSetMetadata {
            row_type: Some(v1::StructType {
                fields: fields.collect(),
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn string(value: String) -> prost_types::Value {
    prost_types::Value {
        kind: Some(prost_types::value::Kind::StringValue(value)),
    }
}

/// A server that answers a query with `rows`, one STRING value each. The stream stays open for as
/// long as the returned sender does.
fn serve_rows(
    rows: Vec<String>,
) -> (
    MockServer,
    mpsc::Sender<tonic::Result<v1::PartialResultSet>>,
) {
    let (tx, rx) = mpsc::channel(rows.len() + 1);
    tx.try_send(Ok(columns(&["c"]))).unwrap();
    for row in rows {
        let message = v1::PartialResultSet {
            values: vec![string(row)],
            // The client holds rows back until a resume token covers them.
            resume_token: b"token".to_vec(),
            ..Default::default()
        };
        tx.try_send(Ok(message)).unwrap();
    }
    let mut mock = MockSpanner::new();
    mock.expect_execute_streaming_sql()
        .return_once(move |_| Ok(tonic::Response::new(rx)));
    (MockServer::serve(mock), tx)
}

/// The client starts a stream over that breaks before its first resume token. If the table changed
/// in between, the new stream has other columns, and its rows must not end up under the old names.
#[test]
fn a_restarted_stream_brings_its_own_columns() {
    let row = |names: &[&str]| v1::PartialResultSet {
        values: names.iter().map(|name| string(name.repeat(2))).collect(),
        ..columns(names)
    };
    let broken = tonic::Status::unavailable("connection lost");
    let mut streams = [
        vec![Ok(row(&["a", "b"])), Err(broken)],
        vec![Ok(row(&["b", "a", "c"]))],
    ]
    .into_iter();
    let mut mock = MockSpanner::new();
    mock.expect_execute_streaming_sql().returning(move |_| {
        let (tx, rx) = mpsc::channel(2);
        for message in streams.next().unwrap() {
            tx.try_send(message).unwrap();
        }
        Ok(tonic::Response::new(rx))
    });
    let server = MockServer::serve(mock);
    let mut statement = server.connect().new_statement().unwrap();
    statement.set_sql_query("SELECT * FROM T").unwrap();
    let batch = statement.execute().unwrap().next().unwrap().unwrap();
    assert_eq!(batch.num_columns(), 3);
    for name in ["a", "b", "c"] {
        let column = batch.column_by_name(name).unwrap().as_string::<i32>();
        assert_eq!(column.value(0), name.repeat(2));
    }
}

/// The prefetch task would otherwise wait for more rows for as long as the server lets it.
#[test]
fn dropping_or_cancelling_a_reader_closes_its_stream() {
    for cancel in [false, true] {
        let (server, stream) = serve_rows(vec!["row".to_string()]);
        let mut statement = server.connect().new_statement().unwrap();
        statement
            .set_option(crate::OPTION_ROWS_PER_BATCH.into(), 1_i64.into())
            .unwrap();
        statement.set_sql_query("SELECT c FROM T").unwrap();
        let mut reader = statement.execute().unwrap();
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 1);
        assert!(!stream.is_closed());
        if cancel {
            statement.get_cancel_handle().try_cancel().unwrap();
        } else {
            drop(reader);
        }
        let closed = async { tokio::time::timeout(Duration::from_secs(30), stream.closed()).await };
        crate::runtime::new_runtime()
            .unwrap()
            .block_on(closed)
            .unwrap_or_else(|_| panic!("the stream is still open, cancel: {cancel}"));
    }
}

/// A batch is capped by size as well as by rows, and a row over the cap still forms one.
#[test]
fn a_batch_ends_at_the_byte_budget() {
    let rows = [CHUNK_BYTE_BUDGET, 1, 1].map(|len| "x".repeat(len));
    let (server, stream) = serve_rows(rows.to_vec());
    drop(stream);
    let mut statement = server.connect().new_statement().unwrap();
    statement.set_sql_query("SELECT c FROM T").unwrap();
    let batches: Vec<RecordBatch> = statement
        .execute()
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, [1, 2]);
}

/// Prefetched batches are already converted, but a cancelled reader must not return them.
#[test]
fn cancelling_discards_a_prefetched_batch() {
    struct ReadySource;
    impl ChunkSource for ReadySource {
        type Chunk = RecordBatch;

        async fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
            Ok(Some(RecordBatch::new_empty(Arc::new(Schema::empty()))))
        }
    }

    let cancel = CancelSignal::new();
    let mut reader = SpannerBatchReader::new(
        crate::runtime::new_runtime().unwrap(),
        cancel.clone(),
        Arc::new(Schema::empty()),
        None,
        Some(ReadySource),
    );
    while reader.rest.as_ref().unwrap().0.is_empty() {
        std::thread::yield_now();
    }
    cancel.signal();
    let error = reader.next().unwrap().unwrap_err();
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert!(reader.next().is_none());
}

/// A dropped or cancelled reader would otherwise convert up to a whole batch that has already
/// arrived before it stops.
#[test]
fn pulling_a_batch_yields_between_rows_that_are_ready() {
    let (server, stream) = serve_rows(vec!["x".repeat(YIELD_BYTES / 2); 3]);
    drop(stream);
    let database = crate::mock_server::emulator_database(&server.endpoint);
    let transaction = database
        .connect(std::time::Instant::now())
        .unwrap()
        .client
        .single_use()
        .build();
    crate::runtime::new_runtime().unwrap().block_on(async {
        let rs = transaction.execute_query("SELECT c FROM T").await.unwrap();
        let schema = build_schema(rs.metadata(), TimestampPrecision::default()).unwrap();
        // Lets all rows arrive; if some haven't, waiting for them looks like a yield.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut rs = Some(rs);
        let mut pull = std::pin::pin!(pull_batch(&mut rs, None, &schema, 3));
        assert!(futures_util::poll!(&mut pull).is_pending());
        assert_eq!(pull.await.unwrap().unwrap().unwrap().num_rows(), 3);
    });
}

/// Most results are small, and a task would take a fifth of the CPU time of a query for one row.
#[test]
fn a_result_that_ends_in_the_first_batch_starts_no_task() {
    let runtime = crate::runtime::new_runtime().unwrap();
    for (rows, batches) in [&[] as &[usize], &[1], &[2], &[2, 1]]
        .into_iter()
        .enumerate()
    {
        let (server, stream) = serve_rows(vec!["row".to_string(); rows]);
        drop(stream);
        let database = crate::mock_server::emulator_database(&server.endpoint);
        let connected = database.connect(std::time::Instant::now()).unwrap();
        let transaction = connected.client.single_use().build();
        let mut reader = runtime
            .block_on(async {
                let rs = transaction.execute_query("SELECT c FROM T").await.unwrap();
                let cancel = CancelSignal::new();
                let precision = TimestampPrecision::default();
                stream_query(runtime.clone(), cancel, rs, 2, precision, None, None).await
            })
            .unwrap();
        // After a full batch, only the next pull finds that nothing is left.
        assert_eq!(reader.rest.is_some(), rows >= 2);
        let sizes: Vec<usize> = reader.by_ref().map(|b| b.unwrap().num_rows()).collect();
        assert_eq!(sizes, batches);
        assert!(reader.next().is_none());
    }
}

struct PanickingSource;

impl ChunkSource for PanickingSource {
    type Chunk = RecordBatch;

    async fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
        panic!("row decoder failed");
    }
}

#[test]
fn background_fetch_panic_is_an_error_not_end_of_stream() {
    let mut reader = SpannerBatchReader::new(
        crate::runtime::new_runtime().unwrap(),
        CancelSignal::new(),
        Arc::new(Schema::empty()),
        None,
        Some(PanickingSource),
    );
    let error = reader
        .next()
        .expect("failed fetch must not report EOF")
        .unwrap_err();
    let ArrowError::ExternalError(error) = error else {
        panic!("expected an ADBC error");
    };
    let error = error.downcast_ref::<adbc_core::error::Error>().unwrap();
    assert_eq!(error.status, Status::Internal);
    assert!(error.message.contains("result is incomplete"), "{error}");
    assert!(error.message.contains("row decoder failed"), "{error}");
    assert!(reader.next().is_none());
}

/// Aborting the task takes the runtime's locks. A child forked while a thread of the parent held
/// one hung when it dropped its copy of the reader.
#[test]
fn a_forked_child_leaves_the_prefetch_task_alone() {
    struct PendingSource(#[allow(dead_code)] std::sync::mpsc::Sender<()>);
    impl ChunkSource for PendingSource {
        type Chunk = RecordBatch;

        async fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
            std::future::pending().await
        }
    }

    let (sender, stopped) = std::sync::mpsc::channel();
    drop(SpannerBatchReader::new(
        crate::runtime::tests::forked_runtime(),
        CancelSignal::new(),
        Arc::new(Schema::empty()),
        None,
        Some(PendingSource(sender)),
    ));
    let outcome = stopped.recv_timeout(Duration::from_millis(200));
    assert_eq!(outcome, Err(std::sync::mpsc::RecvTimeoutError::Timeout));
}

/// The FFI stream export (`src/ffi/stream.rs`) recovers the ADBC status by downcasting. If the
/// error were stringified, cancelled reads would stop reporting `ECANCELED` without any FFI test
/// failing.
#[test]
fn to_arrow_error_boxes_the_adbc_error_for_the_ffi_stream_export() {
    let arrow = to_arrow_error(err("operation cancelled", Status::Cancelled));
    let ArrowError::ExternalError(boxed) = &arrow else {
        panic!("the driver error must stay an ExternalError, not be stringified: {arrow:?}")
    };
    let recovered = boxed.downcast_ref::<adbc_core::error::Error>().unwrap();
    assert_eq!(recovered.status, Status::Cancelled);
    assert_eq!(recovered.message, "operation cancelled");
}
