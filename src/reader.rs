//! Streaming Arrow readers over Spanner result sets.
//!
//! Executing a query pulls the first batch, because Spanner sends the column metadata with it, and
//! a background task prefetches the rest. Rows are converted as they arrive, so only Arrow data
//! waits for the caller.

use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::{Result, Status};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::statement::Statement as SpannerSql;
use google_cloud_spanner::transaction::MultiUseReadOnlyTransaction;

use crate::conversion::{BatchBuilder, TimestampPrecision, build_schema};
use crate::error::{err, from_spanner};
use crate::runtime::{
    CancelSignal, ChunkSource, SharedRuntime, block_on_cancellable, spawn_prefetch,
};
use crate::timeout::with_timeout;

/// Approximate cap on the decoded size of the rows in a batch, alongside the row-count cap.
const CHUNK_BYTE_BUDGET: usize = 32 * 1024 * 1024;

/// Decoded size to convert between yields, a few milliseconds of work. Only a suspended task can be
/// stopped, and waiting for rows that have already arrived doesn't suspend it.
const YIELD_BYTES: usize = 1024 * 1024;

/// Pull up to `max` rows into a batch, stopping early at the end of the result or once
/// [`CHUNK_BYTE_BUDGET`] is reached. `None` if no rows are left.
///
/// The outer error is a failed fetch and the inner one a value that can't be converted, which
/// `execute` leaves for the reader to report.
async fn pull_batch(
    rs: &mut ResultSet,
    schema: &SchemaRef,
    max: usize,
) -> Result<Option<Result<RecordBatch>>> {
    let mut batch = BatchBuilder::new(schema.clone());
    let mut yields = 0;
    // Checked before each row, so an oversized one still forms a batch.
    while batch.rows() < max && batch.bytes() < CHUNK_BYTE_BUDGET {
        if batch.bytes() / YIELD_BYTES > yields {
            yields += 1;
            tokio::task::yield_now().await;
        }
        let Some(row) = rs.next().await else {
            break;
        };
        if let Err(error) = batch.push(row.map_err(from_spanner)?.raw_values()) {
            return Ok(Some(Err(error)));
        }
    }
    Ok((batch.rows() > 0).then(|| batch.finish()))
}

/// Stream a [`ResultSet`] as Arrow batches.
///
/// The first batch is pulled here, under the caller's query deadline. A background task prefetches
/// the rest, each fetch bounded by `fetch_timeout`. `fallback_schema` is used when the result
/// carries no columns.
pub(crate) async fn stream_query(
    runtime: SharedRuntime,
    cancel: CancelSignal,
    mut rs: ResultSet,
    batch_size: usize,
    precision: TimestampPrecision,
    fetch_timeout: Option<Duration>,
    fallback_schema: Option<SchemaRef>,
) -> Result<SpannerBatchReader> {
    let schema = match fallback_schema {
        Some(schema) if rs.metadata().column_names().is_empty() => schema,
        _ => build_schema(rs.metadata(), precision)?,
    };
    let first = pull_batch(&mut rs, &schema, batch_size).await?;
    let source = ResultSetChunks {
        result_set: Some(rs),
        bound: None,
        schema: schema.clone(),
        batch_size,
        fetch_timeout,
    };
    Ok(SpannerBatchReader::new(
        runtime, cancel, schema, first, source,
    ))
}

/// A streaming [`RecordBatchReader`] over Spanner rows.
///
/// A background task keeps at most one undelivered batch buffered plus one in flight. The
/// [`CancelSignal`] belongs to the producing operation, so a cancelled reader stays cancelled and
/// later operations on the statement or connection are unaffected.
pub(crate) struct SpannerBatchReader {
    runtime: SharedRuntime,
    cancel: CancelSignal,
    schema: SchemaRef,
    /// The batch pulled up front.
    first: Option<Result<RecordBatch>>,
    /// `None` once the stream has ended, failed or been cancelled.
    chunks: Option<crate::runtime::ChunkReceiver<RecordBatch>>,
    task: tokio::task::JoinHandle<()>,
}

impl SpannerBatchReader {
    /// Start prefetching the rest of `source`.
    fn new<S: ChunkSource<Chunk = RecordBatch>>(
        runtime: SharedRuntime,
        cancel: CancelSignal,
        schema: SchemaRef,
        first: Option<Result<RecordBatch>>,
        source: S,
    ) -> Self {
        let (chunks, task) = spawn_prefetch(&runtime, cancel.clone(), source);
        Self {
            runtime,
            cancel,
            schema,
            first,
            chunks: Some(chunks),
            task,
        }
    }

    /// Stop prefetching.
    fn stop(&mut self) {
        let chunks = self.chunks.take();
        if self.runtime.forked() {
            // A thread that only exists in the parent may hold the locks needed to stop the task.
            std::mem::forget(chunks);
        } else {
            // Dropping the receiver would stop the task only at its next send; abort also cancels
            // an in-flight fetch.
            self.task.abort();
        }
    }
}

impl Drop for SpannerBatchReader {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Box a driver error as an [`ArrowError`]. The FFI stream export downcasts it to recover the
/// ADBC status, so it must not be stringified.
fn to_arrow_error(e: adbc_core::error::Error) -> ArrowError {
    ArrowError::ExternalError(Box::new(e))
}

impl Iterator for SpannerBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let rx = self.chunks.as_mut()?;
        let first = self.first.take();
        let task = &mut self.task;
        // Check cancellation before yielding any rows, including the batch pulled by execute().
        let batch = block_on_cancellable(&self.runtime, &self.cancel, async {
            if first.is_some() {
                return first.transpose();
            }
            let batch = rx.recv().await;
            if batch.is_none() {
                // A task panic also closes the channel. Check completion before reporting EOF
                // so a failed background fetch cannot silently truncate a result.
                task.await.map_err(|error| {
                    err(
                        format!("background row fetch failed; result is incomplete: {error}"),
                        Status::Internal,
                    )
                })?;
            }
            batch.transpose()
        })
        .transpose();
        if !matches!(batch, Some(Ok(_))) {
            self.stop();
        }
        batch.map(|batch| batch.map_err(to_arrow_error))
    }
}

impl RecordBatchReader for SpannerBatchReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// A bound query's per-row statements.
type Statements = Box<dyn Iterator<Item = Result<SpannerSql>> + Send>;

/// Stream the results of a bound query's per-row statements as one reader, executing them all in
/// `transaction` so every row sees the same snapshot.
///
/// The first statement runs here to settle the schema, which all statements share since they run
/// the same SQL. The prefetch task owns `transaction` (the connection's snapshot in a manual
/// transaction, a dedicated one in autocommit) and keeps it alive while pulling batches. Read-only
/// transactions need no commit, so dropping it is enough.
pub(crate) async fn stream_bound_query(
    runtime: SharedRuntime,
    cancel: CancelSignal,
    transaction: Arc<MultiUseReadOnlyTransaction>,
    mut statements: Statements,
    batch_size: usize,
    precision: TimestampPrecision,
    fetch_timeout: Option<Duration>,
) -> Result<SpannerBatchReader> {
    let mut result_set = match statements.next() {
        Some(statement) => Some(
            transaction
                .execute_query(statement?)
                .await
                .map_err(from_spanner)?,
        ),
        // No bound rows: an empty reader.
        None => None,
    };
    let schema = match &result_set {
        Some(rs) => build_schema(rs.metadata(), precision)?,
        None => Arc::new(Schema::empty()),
    };
    let first = match result_set.as_mut() {
        Some(rs) => pull_batch(rs, &schema, batch_size).await?,
        None => None,
    };
    let source = ResultSetChunks {
        result_set,
        bound: Some((transaction, statements)),
        schema: schema.clone(),
        batch_size,
        fetch_timeout,
    };
    Ok(SpannerBatchReader::new(
        runtime, cancel, schema, first, source,
    ))
}

/// Prefetch source for a result set. The fetch timeout bounds each `next_chunk`, including any
/// execution of the next row's statement.
struct ResultSetChunks {
    /// The result set currently being drained.
    result_set: Option<ResultSet>,
    /// A bound query's transaction and the statements it has yet to run.
    bound: Option<(Arc<MultiUseReadOnlyTransaction>, Statements)>,
    schema: SchemaRef,
    batch_size: usize,
    fetch_timeout: Option<Duration>,
}

impl ResultSetChunks {
    /// Pull the next batch, executing further statements as result sets drain so a row with an
    /// empty result yields no empty batch. `None` once all are drained.
    async fn pull(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(rs) = self.result_set.as_mut() {
                if let Some(batch) = pull_batch(rs, &self.schema, self.batch_size).await? {
                    return batch.map(Some);
                }
                self.result_set = None;
            }
            let Some((transaction, statements)) = self.bound.as_mut() else {
                return Ok(None);
            };
            let Some(statement) = statements.next() else {
                return Ok(None);
            };
            let rs = transaction.execute_query(statement?).await;
            self.result_set = Some(rs.map_err(from_spanner)?);
        }
    }
}

impl ChunkSource for ResultSetChunks {
    type Chunk = RecordBatch;

    fn next_chunk(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Option<RecordBatch>>> + Send {
        with_timeout(
            self.fetch_timeout,
            crate::OPTION_RPC_TIMEOUT_FETCH,
            self.pull(),
        )
    }
}

#[cfg(test)]
mod tests;
