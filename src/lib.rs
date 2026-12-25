//! An [ADBC](https://arrow.apache.org/adbc/) driver for
//! [Google Cloud Spanner](https://cloud.google.com/spanner). Query results are returned as Arrow
//! [`RecordBatch`](arrow_array::RecordBatch)es.
//!
//! ```no_run
//! use adbc_core::{Driver, Database, Connection, Statement};
//! use adbc_core::options::{OptionDatabase, OptionValue};
//! use spanner_adbc::SpannerDriver;
//!
//! # fn main() -> adbc_core::error::Result<()> {
//! let mut driver = SpannerDriver::try_new()?;
//! let database = driver.new_database_with_opts([(
//!     OptionDatabase::Uri,
//!     OptionValue::String("spanner:///projects/p/instances/i/databases/d".into()),
//! )])?;
//! let mut connection = database.new_connection()?;
//! let mut statement = connection.new_statement()?;
//! statement.set_sql_query("SELECT 1 AS one")?;
//! let reader = statement.execute()?;
//! for batch in reader {
//!     let batch = batch?;
//!     println!("got {} rows", batch.num_rows());
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Databases, connections and statements are configured with ADBC options. The `OPTION_*` constants
//! name the driver's own, and
//! [docs/options.md](https://github.com/fornwall/spanner-adbc/blob/main/docs/options.md) describes
//! every option.
//!
//! Connections start in autocommit mode. [`SpannerConnection`] describes manual transactions.
//!
//! The ADBC traits are synchronous. From async code, use the driver, including reading its results,
//! inside `tokio::task::spawn_blocking` or on a dedicated thread. A call on a current-thread
//! runtime's own thread panics.

// Other crate-wide lints live in `[lints.rust]` in Cargo.toml; these two depend on features.
// Unsafe code is confined to the C ABI layer and the test-only ASan canary.
#![deny(unsafe_code)]
#![cfg_attr(not(feature = "ffi"), forbid(unsafe_code))]

// The validation suite enables this ASan check with `--cfg asan_canary`.
#[cfg(asan_canary)]
mod asan_canary;

mod bind;
mod connection;
mod conversion;
mod directed_read;
mod driver;
mod error;
#[cfg(feature = "ffi")]
#[allow(unsafe_code)] // The hand-written C ABI; see the module docs.
mod ffi;
mod info;
mod metadata;
#[cfg(test)]
mod mock_server;
mod nested;
mod objects;
mod options;
mod query_options;
mod reader;
mod request;
mod retry;
mod runtime;
mod sql;
mod staleness;
mod statement;
mod statistics;
mod timeout;

pub use connection::SpannerConnection;
pub use driver::{SpannerDatabase, SpannerDriver};
pub use statement::SpannerStatement;

/// Internal parsing helpers for the fuzz targets (the `fuzzing` feature). Not a stable API.
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;

/// Internal conversion entry point for the benchmarks in `benches/`, which can only reach the
/// public API. Not a stable API.
#[doc(hidden)]
pub mod bench_support {
    use arrow_array::RecordBatch;
    use arrow_schema::SchemaRef;
    use google_cloud_spanner::value::Value;

    /// Convert rows of Spanner [`Value`]s, as `execute` does.
    pub fn build_batch(
        schema: SchemaRef,
        rows: &[Vec<Value>],
    ) -> adbc_core::error::Result<RecordBatch> {
        let mut batch = crate::conversion::BatchBuilder::new(schema);
        for row in rows {
            batch.push(row)?;
        }
        batch.finish()
    }
}

/// Database option: the gRPC endpoint URL. Unset means the production service. `https://` uses
/// TLS; any other scheme, or a bare `host:port`, is plaintext.
pub const OPTION_ENDPOINT: &str = "spanner.endpoint";

/// Database option: `true` connects anonymously to the emulator at [`OPTION_ENDPOINT`] or
/// `SPANNER_EMULATOR_HOST`. Setting that variable also turns this on.
pub const OPTION_EMULATOR: &str = "spanner.emulator";

/// Database option: `cloud` (the default) or `omni`, which needs an [`OPTION_ENDPOINT`] and
/// connects anonymously unless a credential option is set.
pub const OPTION_INSTANCE_TYPE: &str = "spanner.instance_type";

/// Database option: the path of a credential JSON file, such as a service account key.
pub const OPTION_KEYFILE: &str = "spanner.auth.keyfile";

/// Database option: inline credential JSON, used instead of [`OPTION_KEYFILE`] if both are set. It
/// can't be read back or set in a URI.
pub const OPTION_KEYFILE_JSON: &str = "spanner.auth.keyfile_json";

/// Database option: the email of a service account to impersonate, with the keyfile or Application
/// Default Credentials as source credentials.
pub const OPTION_IMPERSONATE_TARGET_PRINCIPAL: &str = "spanner.auth.impersonate.target_principal";

/// Database option: the delegation chain to [`OPTION_IMPERSONATE_TARGET_PRINCIPAL`], as
/// comma-separated emails or unique IDs.
pub const OPTION_IMPERSONATE_DELEGATES: &str = "spanner.auth.impersonate.delegates";

/// Database option: the comma-separated OAuth scopes of the impersonated token. Defaults to
/// `cloud-platform`.
pub const OPTION_IMPERSONATE_SCOPES: &str = "spanner.auth.impersonate.scopes";

/// Database option: the lifetime of the impersonated token in whole seconds, from 1 to 43200.
/// Defaults to 3600.
pub const OPTION_IMPERSONATE_LIFETIME: &str = "spanner.auth.impersonate.lifetime";

/// Database option: an OAuth access token, which the driver never refreshes. It can't be read back,
/// set in a URI, or combined with a keyfile, inline JSON or impersonation.
pub const OPTION_ACCESS_TOKEN: &str = "spanner.auth.access_token";

/// Database option: the project charged for quota. With Application Default Credentials,
/// `GOOGLE_CLOUD_QUOTA_PROJECT` takes precedence.
pub const OPTION_QUOTA_PROJECT: &str = "spanner.auth.quota_project";

/// Database option: the deadline in seconds for building the client on the first connection.
/// Defaults to 30; `0` disables it.
pub const OPTION_RPC_TIMEOUT_CONNECT: &str = "spanner.rpc.timeout_seconds.connect";

/// Statement option: the maximum number of rows per Arrow
/// [`RecordBatch`](arrow_array::RecordBatch). Defaults to 8192.
pub const OPTION_ROWS_PER_BATCH: &str = "spanner.rows_per_batch";

/// Statement option: `true` runs the partitions of
/// [`Statement::execute_partitions`](adbc_core::Statement::execute_partitions) on
/// [Data Boost](https://docs.cloud.google.com/spanner/docs/databoost/databoost-overview).
pub const OPTION_DATA_BOOST: &str = "spanner.data_boost";

/// Statement option: `true` binds each Arrow column to the `@name` parameter with its name, ignoring
/// case, instead of by position.
pub const OPTION_BIND_BY_NAME: &str = "adbc.statement.bind_by_name";

/// Statement option: `true` ingests with BatchWrite, which isn't atomic and can apply a row more than
/// once. Manual transactions ignore it.
pub const OPTION_INGEST_BATCH_WRITE: &str = "spanner.ingest.batch_write";

/// Statement option: `true` runs an idempotent `UPDATE` or `DELETE` as
/// [partitioned DML](https://docs.cloud.google.com/spanner/docs/dml-partitioned), which isn't atomic
/// and reports a lower bound for the row count.
pub const OPTION_DML_PARTITIONED: &str = "spanner.dml.partitioned";

/// Connection and statement option: the timestamp bound of queries, as `exact:<duration>`,
/// `max:<duration>`, `read:<timestamp>` or `min:<timestamp>`. Unset means a strong read.
pub const OPTION_READ_STALENESS: &str = "spanner.read.staleness";

/// Connection and statement option: the priority of requests, `low`, `medium` or `high` (the
/// default).
pub const OPTION_REQUEST_PRIORITY: &str = "spanner.request.priority";

/// Connection and statement option: the
/// [replicas for queries](https://docs.cloud.google.com/spanner/docs/directed-reads), such as
/// `include:us-east1:read_only`. Unset leaves the choice to Spanner.
pub const OPTION_DIRECTED_READ: &str = "spanner.directed_read";

/// Connection and statement option: the request tag of queries and DML.
pub const OPTION_REQUEST_TAG: &str = "spanner.request.tag";

/// Connection and statement option: the query optimizer version, such as `6` or `latest`.
pub const OPTION_QUERY_OPTIMIZER_VERSION: &str = "spanner.query.optimizer_version";

/// Connection and statement option: the query optimizer statistics package.
pub const OPTION_QUERY_OPTIMIZER_STATISTICS_PACKAGE: &str =
    "spanner.query.optimizer_statistics_package";

/// Connection and statement option: the deadline in seconds for starting a query and for metadata
/// reads. Unset or `0` means none.
pub const OPTION_RPC_TIMEOUT_QUERY: &str = "spanner.rpc.timeout_seconds.query";

/// Connection and statement option: the deadline in seconds for each write or DDL operation, which
/// may still be applied after it expires. Unset or `0` means none.
pub const OPTION_RPC_TIMEOUT_UPDATE: &str = "spanner.rpc.timeout_seconds.update";

/// Connection and statement option: the deadline in seconds for each result chunk after the first.
/// Unset or `0` means none.
pub const OPTION_RPC_TIMEOUT_FETCH: &str = "spanner.rpc.timeout_seconds.fetch";

/// Connection and statement option: the maximum attempts per request, including the first. Unset
/// means no limit for DML and commits, and 10 for queries and BatchWrite.
pub const OPTION_RETRY_MAX_ATTEMPTS: &str = "spanner.retry.max_attempts";

/// Connection and statement option: the time limit in seconds for retrying DML and commits. Queries
/// and BatchWrite ignore it.
pub const OPTION_RETRY_MAX_ELAPSED_SECONDS: &str = "spanner.retry.max_elapsed_seconds";

/// Connection and statement option: the first retry delay in seconds. Defaults to 1.
pub const OPTION_RETRY_BACKOFF_INITIAL_SECONDS: &str = "spanner.retry.backoff.initial_seconds";

/// Connection and statement option: the longest retry delay in seconds. Defaults to 60.
pub const OPTION_RETRY_BACKOFF_MAX_SECONDS: &str = "spanner.retry.backoff.max_seconds";

/// Connection and statement option: the growth of the retry delay per attempt. Defaults to 2.
pub const OPTION_RETRY_BACKOFF_MULTIPLIER: &str = "spanner.retry.backoff.multiplier";

/// Connection option: the tag of write transactions and BatchWrite requests.
pub const OPTION_TRANSACTION_TAG: &str = "spanner.transaction.tag";

/// Connection and statement option: the extra delay Spanner may add to batch commits together, from
/// `0` to `500ms`.
pub const OPTION_MAX_COMMIT_DELAY: &str = "spanner.commit.max_delay";

/// Connection and statement option: `true` requests the mutation count of each commit, reported by
/// [`OPTION_COMMIT_STATS_MUTATION_COUNT`].
pub const OPTION_COMMIT_STATS: &str = "spanner.commit_stats";

/// Read-only option: the mutation count of the last commit made with [`OPTION_COMMIT_STATS`]. The
/// connection reports manual commits, and the statement its autocommit DML and ingest.
pub const OPTION_COMMIT_STATS_MUTATION_COUNT: &str = "spanner.commit_stats.mutation_count";

/// Connection and statement option: `true` hides writes from change streams created with
/// `allow_txn_exclusion=true`.
pub const OPTION_EXCLUDE_TXN_FROM_CHANGE_STREAMS: &str =
    "spanner.transaction.exclude_from_change_streams";

/// Connection and statement option: the Arrow type of timestamps in results.
/// `nanoseconds_error_on_overflow` (the default) fails for values outside about 1677 to 2262, and
/// `microseconds` covers Spanner's whole range.
pub const OPTION_MAX_TIMESTAMP_PRECISION: &str = "spanner.max_timestamp_precision";

/// The vendor name reported by [`Connection::get_info`](adbc_core::Connection::get_info).
pub const VENDOR_NAME: &str = "Google Cloud Spanner";

/// The driver name reported by [`Connection::get_info`](adbc_core::Connection::get_info).
pub const DRIVER_NAME: &str = "spanner-adbc";

/// The version of this driver.
pub const DRIVER_VERSION: &str = env!("CARGO_PKG_VERSION");
