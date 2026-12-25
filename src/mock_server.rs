//! An in-process mock Spanner server for unit tests and `tests/mock_spanner.rs`, which includes this
//! file by path and so reaches the driver through `super`. Each of them needs only a part of it.
#![allow(dead_code)]

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adbc_core::error::{Error, Status};
use adbc_core::options::{OptionDatabase, OptionValue};
use adbc_core::{Database, Driver};
use prost_types::{Timestamp, Value};
use spanner_grpc_mock::MockSpanner;
use spanner_grpc_mock::google::spanner::v1;
use v1::TypeCode;
use v1::transaction_selector::Selector;

use super::{OPTION_EMULATOR, OPTION_ENDPOINT, SpannerConnection, SpannerDatabase, SpannerDriver};

pub(crate) const DATABASE_URI: &str = "spanner:///projects/p/instances/i/databases/d";

/// The requests an RPC received, in order.
pub(crate) struct Log<Q>(Arc<Mutex<Vec<Q>>>);

impl<Q> Log<Q> {
    /// The requests since the last call.
    pub(crate) fn take(&self) -> Vec<Q> {
        std::mem::take(&mut self.0.lock().unwrap())
    }

    /// The only request since the last call.
    #[track_caller]
    pub(crate) fn one(&self) -> Q {
        let mut requests = self.take();
        assert_eq!(requests.len(), 1);
        requests.remove(0)
    }
}

pub(crate) type Messages<T> = tokio::sync::mpsc::Receiver<tonic::Result<T>>;

/// Answers a request, given how many came before it.
pub(crate) type Answer<Q, R> = Box<dyn FnMut(usize, &Q) -> tonic::Result<R> + Send>;

/// How the server answers. By default everything succeeds; see [`answer`] for queries, and each DML
/// statement changes one row.
pub(crate) struct Script {
    pub(crate) session: Answer<v1::CreateSessionRequest, v1::Session>,
    pub(crate) query: Answer<v1::ExecuteSqlRequest, Messages<v1::PartialResultSet>>,
    pub(crate) batch_dml: Answer<v1::ExecuteBatchDmlRequest, v1::ExecuteBatchDmlResponse>,
    pub(crate) commit: Answer<v1::CommitRequest, v1::CommitResponse>,
    pub(crate) batch_write: Answer<v1::BatchWriteRequest, Messages<v1::BatchWriteResponse>>,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            session: Box::new(|earlier, request| {
                Ok(v1::Session {
                    name: format!("{}/sessions/{earlier}", request.database),
                    multiplexed: true,
                    ..Default::default()
                })
            }),
            query: Box::new(|_, request| Ok(answer(request))),
            batch_dml: Box::new(|_, request| {
                let mut transaction = begun(&request.transaction);
                let result = |_| v1::ResultSet {
                    metadata: Some(v1::ResultSetMetadata {
                        transaction: transaction.take(),
                        ..Default::default()
                    }),
                    stats: Some(row_count(1)),
                    ..Default::default()
                };
                Ok(v1::ExecuteBatchDmlResponse {
                    result_sets: request.statements.iter().map(result).collect(),
                    ..Default::default()
                })
            }),
            commit: Box::new(|_, _| Ok(v1::CommitResponse::default())),
            batch_write: Box::new(|_, request| {
                let groups = 0..request.mutation_groups.len() as i32;
                Ok(stream([Ok(written(groups))]))
            }),
        }
    }
}

/// A server that follows a [`Script`] and logs the requests.
pub(crate) struct MockServer {
    pub(crate) endpoint: String,
    pub(crate) sessions: Log<v1::CreateSessionRequest>,
    pub(crate) queries: Log<v1::ExecuteSqlRequest>,
    pub(crate) batch_dml: Log<v1::ExecuteBatchDmlRequest>,
    pub(crate) begins: Log<v1::BeginTransactionRequest>,
    pub(crate) commits: Log<v1::CommitRequest>,
    pub(crate) batch_writes: Log<v1::BatchWriteRequest>,
    _running: Arc<()>,
    _runtime: tokio::runtime::Runtime,
}

/// Serve `script`, and `UNIMPLEMENTED` for the RPCs that it doesn't have. An unmatched call would
/// panic the server task, which the client retries as a transport error forever, and a watchdog
/// aborts a test still running after two minutes.
pub(crate) fn serve(script: Script) -> MockServer {
    /// The log of an RPC and its handler.
    fn logged<Q: Clone + Send + 'static, R: 'static>(
        mut answer: Answer<Q, R>,
    ) -> (
        Log<Q>,
        impl FnMut(tonic::Request<Q>) -> tonic::Result<tonic::Response<R>> + Send + 'static,
    ) {
        let log = Arc::<Mutex<Vec<Q>>>::default();
        let requests = log.clone();
        let mut earlier = 0;
        let handler = move |request: tonic::Request<Q>| {
            let request = request.into_inner();
            requests.lock().unwrap().push(request.clone());
            earlier += 1;
            answer(earlier - 1, &request).map(tonic::Response::new)
        };
        (Log(log), handler)
    }

    let mut mock = MockSpanner::new();
    let (sessions, handler) = logged(script.session);
    mock.expect_create_session().returning(handler);
    let (queries, handler) = logged(script.query);
    mock.expect_execute_streaming_sql().returning(handler);
    let (batch_dml, handler) = logged(script.batch_dml);
    mock.expect_execute_batch_dml().returning(handler);
    let (begins, handler) = logged(Box::new(|_, _: &v1::BeginTransactionRequest| {
        Ok(transaction())
    }));
    mock.expect_begin_transaction().returning(handler);
    let (commits, handler) = logged(script.commit);
    mock.expect_commit().returning(handler);
    let (batch_writes, handler) = logged(script.batch_write);
    mock.expect_batch_write().returning(handler);
    mock.expect_partition_query().returning(|_| {
        Ok(tonic::Response::new(v1::PartitionResponse {
            partitions: vec![v1::Partition {
                partition_token: b"partition".to_vec(),
            }],
            ..Default::default()
        }))
    });
    macro_rules! reject {
        ($($method:ident),+) => {
            $(
                mock.$method().returning(|_| {
                    Err(tonic::Status::unimplemented(concat!(
                        "mock spanner server: unscripted ",
                        stringify!($method),
                    )))
                });
            )+
        };
    }
    reject!(
        expect_batch_create_sessions,
        expect_get_session,
        expect_list_sessions,
        expect_delete_session,
        expect_execute_sql,
        expect_read,
        expect_streaming_read,
        expect_rollback,
        expect_partition_read,
        expect_fetch_cache_update
    );

    let running = Arc::new(());
    let watched = Arc::downgrade(&running);
    let test = std::thread::current()
        .name()
        .unwrap_or("a mock server test")
        .to_string();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(120));
        if watched.upgrade().is_some() {
            // The test harness would capture `eprintln!`, and the abort lose it.
            let message = "still running after two minutes; aborting";
            let _ = writeln!(std::io::stderr(), "watchdog: {test} {message}");
            std::process::abort();
        }
    });

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (endpoint, _) = runtime
        .block_on(spanner_grpc_mock::start("127.0.0.1:0", mock))
        .unwrap();
    MockServer {
        endpoint,
        sessions,
        queries,
        batch_dml,
        begins,
        commits,
        batch_writes,
        _running: running,
        _runtime: runtime,
    }
}

impl MockServer {
    pub(crate) fn connect(&self) -> SpannerConnection {
        emulator_database(&self.endpoint).new_connection().unwrap()
    }

    /// Whether no query or write arrived since the last look at each log.
    pub(crate) fn is_idle(&self) -> bool {
        self.queries.take().is_empty()
            && self.batch_dml.take().is_empty()
            && self.begins.take().is_empty()
            && self.commits.take().is_empty()
            && self.batch_writes.take().is_empty()
    }
}

/// A database in emulator mode, which skips credentials and TLS.
pub(crate) fn emulator_database(endpoint: &str) -> SpannerDatabase {
    assert_no_emulator_host();
    SpannerDriver::try_new()
        .unwrap()
        .new_database_with_opts([
            (OptionDatabase::Uri, OptionValue::from(DATABASE_URI)),
            (OPTION_ENDPOINT.into(), endpoint.into()),
            (OPTION_EMULATOR.into(), "true".into()),
        ])
        .unwrap()
}

/// The client sends every request to `SPANNER_EMULATOR_HOST` when it is set, so a test that dials
/// its own endpoint would reach that host instead.
pub(crate) fn assert_no_emulator_host() {
    assert!(
        std::env::var_os("SPANNER_EMULATOR_HOST").is_none(),
        "SPANNER_EMULATOR_HOST would replace this test's endpoint; run unit and mock-server tests \
         without it"
    );
}

/// The error of `attempt`, which gets a timeout in seconds. A loaded machine may need longer than
/// that for what the test expects to happen first, so the timeout doubles while it is the error.
pub(crate) fn error_before_timeout(mut attempt: impl FnMut(&str) -> Error) -> Error {
    let mut seconds = 0.1;
    loop {
        let error = attempt(&seconds.to_string());
        if error.status != Status::Timeout || seconds > 30.0 {
            return error;
        }
        seconds *= 2.0;
    }
}

/// The transaction that a request begins, whose id the client expects in the answer.
pub(crate) fn begun(selector: &Option<v1::TransactionSelector>) -> Option<v1::Transaction> {
    let begins = matches!(selector.as_ref()?.selector, Some(Selector::Begin(_)));
    begins.then(transaction)
}

pub(crate) fn transaction() -> v1::Transaction {
    v1::Transaction {
        id: b"begun".to_vec(),
        read_timestamp: Some(Timestamp {
            seconds: 1,
            nanos: 123_456_789,
        }),
        ..Default::default()
    }
}

/// A response stream that sends `messages` and ends.
pub(crate) fn stream<T: std::fmt::Debug>(
    messages: impl IntoIterator<Item = tonic::Result<T>>,
) -> Messages<T> {
    sent(messages).1
}

/// A response stream that sends `messages` and then stays silent.
pub(crate) fn silent_after<T: std::fmt::Debug + Send + 'static>(
    messages: impl IntoIterator<Item = tonic::Result<T>>,
) -> Messages<T> {
    let (sender, receiver) = sent(messages);
    tokio::spawn(async move { sender.closed().await });
    receiver
}

pub(crate) fn sent<T: std::fmt::Debug>(
    messages: impl IntoIterator<Item = tonic::Result<T>>,
) -> (tokio::sync::mpsc::Sender<tonic::Result<T>>, Messages<T>) {
    let (sender, receiver) = tokio::sync::mpsc::channel(10);
    for message in messages {
        sender.try_send(message).unwrap();
    }
    (sender, receiver)
}

pub(crate) fn wire_type(code: TypeCode) -> v1::Type {
    v1::Type {
        code: code as i32,
        ..Default::default()
    }
}

pub(crate) fn row_type<'a>(
    fields: impl IntoIterator<Item = (&'a str, v1::Type)>,
) -> v1::StructType {
    let field = |(name, r#type): (&str, _)| v1::struct_type::Field {
        name: name.into(),
        r#type: Some(r#type),
    };
    v1::StructType {
        fields: fields.into_iter().map(field).collect(),
    }
}

/// The first message of a result, with the values of its rows.
pub(crate) fn first<'a>(
    request: &v1::ExecuteSqlRequest,
    fields: impl IntoIterator<Item = (&'a str, v1::Type)>,
    values: impl IntoIterator<Item = impl Into<Value>>,
) -> v1::PartialResultSet {
    v1::PartialResultSet {
        metadata: Some(v1::ResultSetMetadata {
            row_type: Some(row_type(fields)),
            transaction: begun(&request.transaction),
            ..Default::default()
        }),
        values: values.into_iter().map(Into::into).collect(),
        resume_token: b"1".to_vec(),
        ..Default::default()
    }
}

/// The first message of a result with one STRING column, `c`.
pub(crate) fn text<'a>(
    request: &v1::ExecuteSqlRequest,
    values: impl IntoIterator<Item = &'a str>,
) -> v1::PartialResultSet {
    first(request, [("c", wire_type(TypeCode::String))], values)
}

/// A row that answers each of the driver's metadata queries with the column `c` of a table `t`. It
/// reads their columns by position: the schema or column, the table, the column and its type.
pub(crate) fn metadata(request: &v1::ExecuteSqlRequest) -> v1::PartialResultSet {
    let mut fields = vec![("", wire_type(TypeCode::String)); 8];
    fields.extend([TypeCode::Int64, TypeCode::Bool].map(|code| ("", wire_type(code))));
    let values = ["c", "t", "c", "STRING(MAX)", "", "", "", "", "1"].map(Value::from);
    first(request, fields, values.into_iter().chain([false.into()]))
}

/// Answers a query with the row `v`, and one for metadata with [`metadata`].
pub(crate) fn answer(request: &v1::ExecuteSqlRequest) -> Messages<v1::PartialResultSet> {
    let result = match request.sql.contains("INFORMATION_SCHEMA") {
        true => metadata(request),
        false => text(request, ["v"]),
    };
    stream([Ok(result)])
}

pub(crate) fn row_count(count: i64) -> v1::ResultSetStats {
    v1::ResultSetStats {
        row_count: Some(v1::result_set_stats::RowCount::RowCountExact(count)),
        ..Default::default()
    }
}

/// Reports that the mutation groups `indexes` were written.
pub(crate) fn written(indexes: impl IntoIterator<Item = i32>) -> v1::BatchWriteResponse {
    v1::BatchWriteResponse {
        indexes: indexes.into_iter().collect(),
        ..Default::default()
    }
}
