//! The driver against an in-process mock Spanner server, for what the emulator can't show: the
//! options on the wire, and answers, delays and broken connections it never produces. Needs no
//! backend.
//!
//! The server is `spanner-grpc-mock`, which the pinned `google-cloud-spanner` client uses for its
//! own tests, at the same revision so the protos match. The driver reaches it as it would an
//! emulator.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use adbc_core::error::{Error, Status};
use adbc_core::options::{ObjectDepth, OptionConnection, OptionDatabase};
use adbc_core::{CancelHandle, Connection, Database, Driver, Optionable, Statement};
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, Date32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use prost::Message;
use prost_types::{Timestamp, Value};
use spanner_adbc::*;
use spanner_grpc_mock::MockSpanner;
use spanner_grpc_mock::google::rpc;
use spanner_grpc_mock::google::spanner::v1;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use v1::TypeCode;
use v1::transaction_options::Mode;
use v1::transaction_options::read_only::TimestampBound;
use v1::transaction_selector::Selector;

#[path = "../src/mock_server.rs"]
mod mock_server;
use mock_server::{DATABASE_URI, MockServer, emulator_database};

const SELECT: &str = "SELECT c FROM t";
const INSERT: &str = "INSERT INTO t (c) VALUES ('x')";
const RETURNING: &str = "INSERT INTO t (c) VALUES ('x') THEN RETURN c";
const DROP: &str = "DROP TABLE t";
const BOUND_INSERT: &str = "INSERT INTO t (c) VALUES (@c)";
const BOUND_RETURNING: &str = "INSERT INTO t (c) VALUES (@c) THEN RETURN c";
const PARTITION: &[u8] = include_bytes!("../fuzz/seeds/partition/enveloped-query-descriptor");

/// The requests an RPC received, in order.
struct Log<Q>(Arc<Mutex<Vec<Q>>>);

impl<Q> Log<Q> {
    /// The requests since the last call.
    fn take(&self) -> Vec<Q> {
        std::mem::take(&mut self.0.lock().unwrap())
    }

    /// The only request since the last call.
    #[track_caller]
    fn one(&self) -> Q {
        let mut requests = self.take();
        assert_eq!(requests.len(), 1);
        requests.remove(0)
    }
}

type Messages<T> = tokio::sync::mpsc::Receiver<tonic::Result<T>>;

/// Answers a request, given how many came before it.
type Answer<Q, R> = Box<dyn FnMut(usize, &Q) -> tonic::Result<R> + Send>;

/// How the server answers. By default everything succeeds; see [`answer`] for queries, and each DML
/// statement changes one row.
struct Script {
    query: Answer<v1::ExecuteSqlRequest, Messages<v1::PartialResultSet>>,
    batch_dml: Answer<v1::ExecuteBatchDmlRequest, v1::ExecuteBatchDmlResponse>,
    commit: Answer<v1::CommitRequest, v1::CommitResponse>,
    batch_write: Answer<v1::BatchWriteRequest, Messages<v1::BatchWriteResponse>>,
}

impl Default for Script {
    fn default() -> Self {
        Self {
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
struct Spanner {
    server: MockServer,
    sessions: Log<v1::CreateSessionRequest>,
    queries: Log<v1::ExecuteSqlRequest>,
    batch_dml: Log<v1::ExecuteBatchDmlRequest>,
    begins: Log<v1::BeginTransactionRequest>,
    commits: Log<v1::CommitRequest>,
    batch_writes: Log<v1::BatchWriteRequest>,
}

fn serve(script: Script) -> Spanner {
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
    let (sessions, handler) = logged(Box::new(|_, request: &v1::CreateSessionRequest| {
        Ok(v1::Session {
            name: format!("{}/sessions/mock", request.database),
            multiplexed: true,
            ..Default::default()
        })
    }));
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
    Spanner {
        server: MockServer::serve(mock),
        sessions,
        queries,
        batch_dml,
        begins,
        commits,
        batch_writes,
    }
}

impl Spanner {
    fn connect(&self) -> SpannerConnection {
        self.server.connect()
    }

    /// Whether no query or write arrived since the last look at each log.
    fn is_idle(&self) -> bool {
        self.queries.take().is_empty()
            && self.batch_dml.take().is_empty()
            && self.begins.take().is_empty()
            && self.commits.take().is_empty()
            && self.batch_writes.take().is_empty()
    }
}

/// The transaction that a request begins, whose id the client expects in the answer.
fn begun(selector: &Option<v1::TransactionSelector>) -> Option<v1::Transaction> {
    let begins = matches!(selector.as_ref()?.selector, Some(Selector::Begin(_)));
    begins.then(transaction)
}

fn transaction() -> v1::Transaction {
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
fn stream<T: std::fmt::Debug>(messages: impl IntoIterator<Item = tonic::Result<T>>) -> Messages<T> {
    sent(messages).1
}

/// A response stream that sends `messages` and then stays silent.
fn silent_after<T: std::fmt::Debug + Send + 'static>(
    messages: impl IntoIterator<Item = tonic::Result<T>>,
) -> Messages<T> {
    let (sender, receiver) = sent(messages);
    tokio::spawn(async move { sender.closed().await });
    receiver
}

fn sent<T: std::fmt::Debug>(
    messages: impl IntoIterator<Item = tonic::Result<T>>,
) -> (tokio::sync::mpsc::Sender<tonic::Result<T>>, Messages<T>) {
    let (sender, receiver) = tokio::sync::mpsc::channel(10);
    for message in messages {
        sender.try_send(message).unwrap();
    }
    (sender, receiver)
}

fn wire_type(code: TypeCode) -> v1::Type {
    v1::Type {
        code: code as i32,
        ..Default::default()
    }
}

fn row_type<'a>(fields: impl IntoIterator<Item = (&'a str, v1::Type)>) -> v1::StructType {
    let field = |(name, r#type): (&str, _)| v1::struct_type::Field {
        name: name.into(),
        r#type: Some(r#type),
    };
    v1::StructType {
        fields: fields.into_iter().map(field).collect(),
    }
}

/// The first message of a result, with the values of its rows.
fn first<'a>(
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
fn text<const N: usize>(
    request: &v1::ExecuteSqlRequest,
    values: [&str; N],
) -> v1::PartialResultSet {
    first(request, [("c", wire_type(TypeCode::String))], values)
}

/// A row that answers each of the driver's metadata queries with the column `c` of a table `t`. It
/// reads their columns by position: the schema or column, the table, the column and its type.
fn metadata(request: &v1::ExecuteSqlRequest) -> v1::PartialResultSet {
    let mut fields = vec![("", wire_type(TypeCode::String)); 8];
    fields.extend([TypeCode::Int64, TypeCode::Bool].map(|code| ("", wire_type(code))));
    let values = ["c", "t", "c", "STRING(MAX)", "", "", "", "", "1"].map(Value::from);
    first(request, fields, values.into_iter().chain([false.into()]))
}

/// Answers a query with the row `v`, and one for metadata with [`metadata`].
fn answer(request: &v1::ExecuteSqlRequest) -> Messages<v1::PartialResultSet> {
    let result = match request.sql.contains("INFORMATION_SCHEMA") {
        true => metadata(request),
        false => text(request, ["v"]),
    };
    stream([Ok(result)])
}

fn row_count(count: i64) -> v1::ResultSetStats {
    v1::ResultSetStats {
        row_count: Some(v1::result_set_stats::RowCount::RowCountExact(count)),
        ..Default::default()
    }
}

/// Reports that the mutation groups `indexes` were written.
fn written(indexes: impl IntoIterator<Item = i32>) -> v1::BatchWriteResponse {
    v1::BatchWriteResponse {
        indexes: indexes.into_iter().collect(),
        ..Default::default()
    }
}

/// Sets `options`, which must read back as they were set.
#[track_caller]
fn configure<O: Optionable>(target: &mut O, options: &[(&str, &str)])
where
    O::Option: for<'a> From<&'a str>,
{
    for (key, value) in options {
        target.set_option((*key).into(), (*value).into()).unwrap();
        let set = target.get_option_string((*key).into());
        assert_eq!(set.unwrap_or_default(), *value, "{key}");
    }
}

#[track_caller]
fn set_autocommit(connection: &mut SpannerConnection, enabled: bool) {
    connection
        .set_option(OptionConnection::AutoCommit, enabled.into())
        .unwrap();
}

#[track_caller]
fn prepare(connection: &mut SpannerConnection, sql: &str) -> SpannerStatement {
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query(sql).unwrap();
    statement
}

#[track_caller]
fn update(connection: &mut SpannerConnection, sql: &str) -> Option<i64> {
    prepare(connection, sql).execute_update().unwrap()
}

/// The first column's values.
#[track_caller]
fn values(reader: impl Iterator<Item = Result<RecordBatch, ArrowError>>) -> Vec<String> {
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let column = batch.column(0).as_string::<i32>();
        values.extend(column.iter().map(|value| value.unwrap().to_string()));
    }
    values
}

#[track_caller]
fn fetch(statement: &mut SpannerStatement) -> Vec<String> {
    values(statement.execute().unwrap())
}

/// `n` rows with one STRING column, `c`: "0", "1" and so on.
fn numbered(n: usize) -> RecordBatch {
    let column: StringArray = (0..n).map(|i| Some(i.to_string())).collect();
    RecordBatch::try_from_iter([("c", Arc::new(column) as ArrayRef)]).unwrap()
}

/// `n` rows with one DATE column, `c`, whose last value is out of Spanner's range.
fn last_out_of_range(n: usize) -> RecordBatch {
    let days = (1..=n).map(|row| if row == n { i32::MAX } else { 0 });
    let column = Arc::new(Date32Array::from_iter_values(days));
    RecordBatch::try_from_iter([("c", column as ArrayRef)]).unwrap()
}

/// An `append` ingest of `rows` into the table `t`.
#[track_caller]
fn append(connection: &mut SpannerConnection, rows: RecordBatch) -> SpannerStatement {
    let mut statement = connection.new_statement().unwrap();
    configure(
        &mut statement,
        &[
            ("adbc.ingest.target_table", "t"),
            ("adbc.ingest.mode", "adbc.ingest.mode.append"),
        ],
    );
    statement.bind(rows).unwrap();
    statement
}

#[track_caller]
fn execute_error(statement: &mut SpannerStatement) -> Error {
    statement.execute().err().expect("the statement must fail")
}

/// The number of rows before the error that ends a result, and that error.
#[track_caller]
fn read_to_error(
    reader: &mut dyn Iterator<Item = Result<RecordBatch, ArrowError>>,
) -> (usize, Error) {
    let mut rows = 0;
    let error = loop {
        match reader.next().expect("the result must fail") {
            Ok(batch) => rows += batch.num_rows(),
            Err(ArrowError::ExternalError(source)) => break *source.downcast().unwrap(),
            Err(other) => panic!("not an error of the driver: {other}"),
        }
    };
    assert!(reader.next().is_none(), "a result ends with its error");
    (rows, error)
}

/// What a [`Proxy`] does to connections.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    /// Accepts new connections and never answers them.
    Silent,
    /// Ends connections with a TCP reset.
    Reset,
    /// Ends connections as a server that exits does.
    Close,
}

impl Fault {
    fn breaks(&self) -> bool {
        matches!(self, Fault::Reset | Fault::Close)
    }
}

/// A TCP proxy in front of a server. The driver opens a connection for each schema change, so that
/// one can be silent while the connection for data works.
struct Proxy {
    endpoint: String,
    fault: watch::Sender<Fault>,
    _runtime: tokio::runtime::Runtime,
}

impl Proxy {
    /// Ends each connection after `limit` bytes from the server.
    fn start(server: &Spanner, limit: u64) -> Self {
        async fn forward(
            mut client: TcpStream,
            upstream: String,
            limit: u64,
            mut fault: watch::Receiver<Fault>,
        ) {
            if *fault.borrow() == Fault::Silent {
                let _ = fault.wait_for(|fault| *fault != Fault::Silent).await;
                return;
            }
            let mut server = TcpStream::connect(upstream).await.unwrap();
            let (from_server, mut to_server) = server.split();
            let mut from_server = from_server.take(limit);
            let (mut from_client, mut to_client) = client.split();
            tokio::select! {
                // Checked first, so that nothing passes a broken connection.
                biased;
                fault = fault.wait_for(Fault::breaks) => {
                    if fault.is_ok_and(|fault| *fault == Fault::Reset) {
                        client.set_zero_linger().unwrap();
                    }
                }
                _ = tokio::io::copy(&mut from_client, &mut to_server) => {}
                _ = tokio::io::copy(&mut from_server, &mut to_client) => {}
            }
        }

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let upstream = server.server.endpoint.replace("http://", "");
        let (fault, watched) = watch::channel(Fault::None);
        runtime.spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(forward(client, upstream.clone(), limit, watched.clone()));
            }
        });
        Self {
            endpoint,
            fault,
            _runtime: runtime,
        }
    }

    fn connect(&self) -> SpannerConnection {
        emulator_database(&self.endpoint).new_connection().unwrap()
    }

    /// Returns once `fault` ended the open connections.
    fn set(&self, fault: Fault) {
        self.fault.send_replace(fault);
        // The listener's receiver is the only one left.
        while fault.breaks() && self.fault.receiver_count() > 1 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Runs `call` while the connection is broken, which heals once the call is likely retrying.
    fn heal_during<T>(&self, fault: Fault, call: impl FnOnce() -> T) -> T {
        self.set(fault);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(100));
                self.set(Fault::None);
            });
            call()
        })
    }
}

/// Retries almost at once, instead of after a delay that starts at a second.
const FAST_RETRIES: [(&str, &str); 2] = [
    (OPTION_RETRY_BACKOFF_INITIAL_SECONDS, "0.001"),
    (OPTION_RETRY_BACKOFF_MULTIPLIER, "1"),
];

/// Omni needs an endpoint but no credentials.
#[test]
fn omni_connects_without_credentials() {
    let server = serve(Script::default());
    let options = [
        (OptionDatabase::Uri, DATABASE_URI),
        (OPTION_INSTANCE_TYPE.into(), "omni"),
        (OPTION_ENDPOINT.into(), &server.server.endpoint),
    ];
    let options = options.map(|(key, value)| (key, value.into()));
    let mut driver = SpannerDriver::try_new().unwrap();
    let database = driver.new_database_with_opts(options).unwrap();
    let mut connection = database.new_connection().unwrap();
    assert_eq!(fetch(&mut prepare(&mut connection, SELECT)), ["v"]);
}

/// A client is expensive, so a database's connections share one until an option changes. Each
/// client creates one session.
#[test]
fn connections_share_a_client_until_an_option_is_set() {
    let server = serve(Script::default());
    let mut database = emulator_database(&server.server.endpoint);
    assert!(server.sessions.take().is_empty());
    let _connections = [(); 2].map(|()| database.new_connection().unwrap());
    server.sessions.one();
    let debug = format!("{database:?}");
    assert!(
        debug.contains(r#"connected: Some("<client stack>")"#),
        "{debug}"
    );
    let endpoint = server.server.endpoint.as_str();
    configure(&mut database, &[(OPTION_ENDPOINT, endpoint)]);
    database.new_connection().unwrap();
    server.sessions.one();
}

/// Blocking the thread of a current-thread runtime panics. Tokio catches a task's panic, so the
/// application can go on to use the driver correctly, whose locks the panic poisoned.
#[test]
fn a_panic_in_async_code_leaves_the_driver_usable() {
    #[track_caller]
    fn assert_panics(call: impl FnOnce()) {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let call = std::panic::AssertUnwindSafe(call);
        let called = async { std::panic::catch_unwind(call) };
        assert!(runtime.build().unwrap().block_on(called).is_err());
    }
    let server = serve(Script::default());
    let endpoint = server.server.endpoint.as_str();
    let mut database = emulator_database(endpoint);
    assert_panics(|| drop(database.new_connection()));
    let mut connection = database.new_connection().unwrap();
    configure(&mut database, &[(OPTION_ENDPOINT, endpoint)]);

    // Enabling autocommit commits while it holds the lock on the transaction.
    set_autocommit(&mut connection, false);
    update(&mut connection, INSERT);
    assert_panics(|| set_autocommit(&mut connection, true));
    connection.commit().unwrap();
    server.commits.one();
}

/// The only catalog is the database. `get_objects` asks for columns and constraints only if a table
/// matched.
#[test]
fn get_objects_sends_only_the_queries_it_needs() {
    let server = serve(Script {
        query: Box::new(|_, request| {
            let mut result = metadata(request);
            let patterns = &request.params.as_ref().unwrap().fields;
            if patterns.get("table") == Some(&"none".into()) {
                // Null.
                result.values[1] = Value::default();
            }
            Ok(stream([Ok(result)]))
        }),
        ..Default::default()
    });
    let connection = server.connect();
    for (depth, catalog, table, catalogs, queries) in [
        (ObjectDepth::Catalogs, None, None, 1, 0),
        (ObjectDepth::Catalogs, Some("d%"), None, 1, 0),
        (ObjectDepth::Catalogs, Some(""), None, 0, 0),
        (ObjectDepth::All, Some("other"), None, 0, 0),
        (ObjectDepth::Schemas, None, None, 1, 1),
        (ObjectDepth::Tables, None, None, 1, 1),
        (ObjectDepth::All, None, None, 1, 3),
        (ObjectDepth::All, None, Some("none"), 1, 1),
    ] {
        let case = format!("{depth:?} {catalog:?} {table:?}");
        let objects = connection.get_objects(depth, catalog, None, table, None, None);
        assert_eq!(values(objects.unwrap()), vec!["d"; catalogs], "{case}");
        assert_eq!(server.queries.take().len(), queries, "{case}");
    }
}

/// Generic clients set options that Spanner has no use for to their default, which must work.
#[test]
fn unsupported_options_accept_their_default() {
    fn check<O: Optionable>(target: &mut O, options: &[(&str, &str, &str)])
    where
        O::Option: for<'a> From<&'a str>,
    {
        for (key, default, other) in options {
            configure(target, &[(key, default)]);
            let error = target.set_option((*key).into(), (*other).into());
            let error = error.unwrap_err();
            assert_eq!(error.status, Status::NotImplemented, "{error}");
            assert!(error.message.contains(default), "{error}");
        }
    }
    let server = serve(Script::default());
    let mut connection = server.connect();
    check(
        &mut connection,
        &[
            ("adbc.connection.catalog", "d", "other"),
            ("adbc.connection.db_schema", "", "other"),
        ],
    );
    check(
        &mut connection.new_statement().unwrap(),
        &[
            ("adbc.ingest.target_catalog", "d", "other"),
            ("adbc.ingest.temporary", "false", "true"),
            ("adbc.statement.exec.incremental", "false", "true"),
        ],
    );
}

/// An empty string returns the driver's own options to their default. A query clears the whole
/// ingest target, because the Python DBAPI reuses one statement for both and sets the schema only if
/// it has one.
#[test]
fn statement_options_reset() {
    let server = serve(Script::default());
    let mut statement = server.connect().new_statement().unwrap();
    for (key, value, default) in [
        (OPTION_ROWS_PER_BATCH, "5", "8192"),
        (OPTION_DATA_BOOST, "true", "false"),
        (OPTION_INGEST_BATCH_WRITE, "true", "false"),
        (OPTION_DML_PARTITIONED, "true", "false"),
    ] {
        configure(&mut statement, &[(key, value)]);
        statement.set_option(key.into(), "".into()).unwrap();
        assert_eq!(statement.get_option_string(key.into()).unwrap(), default);
    }

    let target = [
        ("adbc.ingest.target_catalog", "d"),
        ("adbc.ingest.target_db_schema", "s"),
        ("adbc.ingest.target_table", "t"),
    ];
    configure(&mut statement, &target);
    statement.set_sql_query(SELECT).unwrap();
    for (key, _) in target {
        let error = statement.get_option_string(key.into()).unwrap_err();
        assert_eq!(error.status, Status::NotFound, "{key}");
    }
}

/// The driver rejects what it can before it sends anything. DDL can't be rolled back, `replace`
/// drops the table and a large ingest commits in chunks, so a later error would leave a part behind.
#[test]
fn invalid_requests_send_nothing() {
    let server = serve(Script::default());
    let mut connection = server.connect();
    let named = |name| RecordBatch::try_from_iter([(name, numbered(1).remove_column(0))]).unwrap();
    for mode in ["append", "create", "create_append", "replace"] {
        for (schema, table, rows) in [
            ("", "", numbered(1)),
            ("", "t`x", numbered(1)),
            ("", "t\\x", numbered(1)),
            ("s`", "t", numbered(1)),
            ("", "t", named("")),
            ("", "t", named("c`d")),
            // One row more than the first chunk.
            ("", "t", last_out_of_range(20_001)),
        ] {
            let mut ingest = append(&mut connection, rows);
            configure(
                &mut ingest,
                &[
                    ("adbc.ingest.mode", &format!("adbc.ingest.mode.{mode}")),
                    ("adbc.ingest.target_db_schema", schema),
                    ("adbc.ingest.target_table", table),
                ],
            );
            let error = ingest.execute_update().unwrap_err();
            let case = format!("{mode} {schema:?}.{table:?}: {error}");
            assert_eq!(error.status, Status::InvalidArguments, "{case}");
        }
    }

    let mut reject = |partitioned: &str, sql: &str, rows, reason: &str| {
        let mut statement = prepare(&mut connection, sql);
        configure(&mut statement, &[(OPTION_DML_PARTITIONED, partitioned)]);
        if let Some(rows) = rows {
            statement.bind(rows).unwrap();
        }
        let error = execute_error(&mut statement);
        assert_eq!(error.status, Status::InvalidArguments, "{error}");
        assert!(error.message.contains(reason), "{error}");
    };
    let batch = |statements: [&str; 2]| statements.join("; ");
    let late = last_out_of_range(2);
    reject("false", "SELECT @c, @d", Some(numbered(2)), "1 column(s)");
    reject("false", BOUND_INSERT, Some(late), "out of range");
    reject("false", &batch([INSERT, SELECT]), None, "all-DML");
    reject("false", &batch([SELECT; 2]), None, "all-DML");
    reject("false", &batch([DROP, INSERT]), None, "all DDL");
    reject("true", &batch([INSERT; 2]), None, "batch of 2");
    reject("true", RETURNING, None, "THEN RETURN");
    reject("true", BOUND_INSERT, Some(numbered(3)), "3 parameter rows");

    for sql in [INSERT, DROP] {
        let mut statement = prepare(&mut connection, sql);
        let schema = statement.execute_schema().unwrap_err();
        let partitions = statement.execute_partitions().err().unwrap();
        for error in [schema, partitions] {
            assert_eq!(error.status, Status::InvalidArguments, "{error}");
            assert!(error.message.contains("only supports queries"), "{error}");
        }
    }
    let mut statement = prepare(&mut connection, &batch([RETURNING; 2]));
    let returning = execute_error(&mut statement);
    let substrait = statement.set_substrait_plan(b"plan").unwrap_err();
    for error in [returning, substrait] {
        assert_eq!(error.status, Status::NotImplemented, "{error}");
    }
    assert!(server.is_idle());
}

fn request_options(
    priority: v1::request_options::Priority,
    request_tag: &str,
    transaction_tag: &str,
) -> Option<v1::RequestOptions> {
    Some(v1::RequestOptions {
        priority: priority as i32,
        request_tag: request_tag.into(),
        transaction_tag: transaction_tag.into(),
        ..Default::default()
    })
}

/// Queries carry the read options of their statement, and of the connection for those it leaves
/// out. The driver's own reads carry no tag, because Spanner's statistics list user statements by
/// tag, and DML no directed read, which Spanner rejects in a read/write transaction.
#[test]
fn read_options_reach_queries() {
    use v1::directed_read_options::{
        ExcludeReplicas, IncludeReplicas, ReplicaSelection, Replicas, replica_selection::Type,
    };
    use v1::request_options::Priority;

    let server = serve(Script::default());
    let mut connection = server.connect();
    configure(
        &mut connection,
        &[
            (OPTION_REQUEST_PRIORITY, "high"),
            (OPTION_REQUEST_TAG, "request"),
            (OPTION_TRANSACTION_TAG, "transaction"),
            (OPTION_DIRECTED_READ, "include:us-east1:read_only"),
            (OPTION_QUERY_OPTIMIZER_VERSION, "6"),
            (OPTION_QUERY_OPTIMIZER_STATISTICS_PACKAGE, "package"),
        ],
    );
    let directed = |replicas| {
        Some(v1::DirectedReadOptions {
            replicas: Some(replicas),
        })
    };
    let replicas = |location: &str, r#type: Type| {
        vec![ReplicaSelection {
            location: location.into(),
            r#type: r#type as i32,
        }]
    };
    let inherited = directed(Replicas::IncludeReplicas(IncludeReplicas {
        replica_selections: replicas("us-east1", Type::ReadOnly),
        auto_failover_disabled: false,
    }));
    let optimizer = |version: &str| {
        Some(v1::execute_sql_request::QueryOptions {
            optimizer_version: version.into(),
            optimizer_statistics_package: "package".into(),
        })
    };

    fetch(&mut prepare(&mut connection, SELECT));
    let query = server.queries.one();
    let options = request_options(Priority::High, "request", "");
    assert_eq!(query.request_options, options);
    assert_eq!(query.directed_read_options, inherited);
    assert_eq!(query.query_options, optimizer("6"));

    let mut statement = prepare(&mut connection, SELECT);
    configure(
        &mut statement,
        &[
            (OPTION_REQUEST_PRIORITY, "low"),
            (OPTION_DIRECTED_READ, "exclude:eu-west1"),
            (OPTION_QUERY_OPTIMIZER_VERSION, "latest"),
        ],
    );
    fetch(&mut statement);
    let query = server.queries.one();
    let options = request_options(Priority::Low, "request", "");
    assert_eq!(query.request_options, options);
    let excluded = directed(Replicas::ExcludeReplicas(ExcludeReplicas {
        replica_selections: replicas("eu-west1", Type::Unspecified),
    }));
    assert_eq!(query.directed_read_options, excluded);
    assert_eq!(query.query_options, optimizer("latest"));

    connection.get_table_schema(None, None, "t").unwrap();
    let depth = ObjectDepth::All;
    let objects = connection.get_objects(depth, None, None, None, None, None);
    assert_eq!(objects.unwrap().count(), 1);
    // Checks that the table exists, because there is no row to insert.
    let mut ingest = append(&mut connection, numbered(0));
    assert_eq!(ingest.execute_update().unwrap(), Some(0));
    let reads = server.queries.take();
    assert_eq!(reads.len(), 6);
    for read in reads {
        let options = request_options(Priority::High, "", "");
        assert_eq!(read.request_options, options, "{}", read.sql);
        assert_eq!(read.directed_read_options, inherited, "{}", read.sql);
    }

    let mut bound = prepare(&mut connection, BOUND_RETURNING);
    bound.bind(numbered(1)).unwrap();
    for mut dml in [prepare(&mut connection, RETURNING), bound] {
        dml.execute_update().unwrap();
        assert_eq!(server.queries.one().directed_read_options, None);
    }
}

/// Each way to write sends the options of its transaction and records the mutations that Spanner
/// counted.
#[test]
fn transaction_options_reach_every_write() {
    use adbc_core::constants::{
        ADBC_CONNECTION_OPTION_ISOLATION_LEVEL as ISOLATION,
        ADBC_OPTION_ISOLATION_LEVEL_REPEATABLE_READ as REPEATABLE_READ,
    };
    use v1::request_options::Priority;
    use v1::transaction_options::IsolationLevel;

    let server = serve(Script {
        commit: Box::new(|earlier, _| {
            Ok(v1::CommitResponse {
                commit_stats: Some(v1::commit_response::CommitStats {
                    mutation_count: 100 + earlier as i64,
                }),
                ..Default::default()
            })
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    configure(
        &mut connection,
        &[
            (ISOLATION, REPEATABLE_READ),
            (OPTION_REQUEST_PRIORITY, "high"),
            (OPTION_REQUEST_TAG, "request"),
            (OPTION_TRANSACTION_TAG, "transaction"),
            (OPTION_MAX_COMMIT_DELAY, "100ms"),
            (OPTION_COMMIT_STATS, "true"),
            (OPTION_EXCLUDE_TXN_FROM_CHANGE_STREAMS, "true"),
        ],
    );
    let begins_read_write = |selector: Option<v1::TransactionSelector>| {
        let Some(Selector::Begin(options)) = selector.unwrap().selector else {
            panic!("the first request must begin the transaction");
        };
        assert!(matches!(options.mode, Some(Mode::ReadWrite(_))));
        assert_eq!(
            options.isolation_level,
            IsolationLevel::RepeatableRead as i32
        );
        assert!(options.exclude_txn_from_change_streams);
    };
    let commits = |mutations| {
        let commit = server.commits.one();
        assert_eq!(commit.mutations.len(), mutations);
        assert!(commit.return_commit_stats);
        assert_eq!(commit.max_commit_delay.unwrap().nanos, 100_000_000);
        let options = request_options(Priority::High, "", "transaction");
        assert_eq!(commit.request_options, options);
    };
    let count = OPTION_COMMIT_STATS_MUTATION_COUNT;

    // Autocommit DML is all of its transaction, and tells Spanner so.
    let mut insert = prepare(&mut connection, INSERT);
    assert_eq!(insert.execute_update().unwrap(), Some(1));
    let batch = server.batch_dml.one();
    assert!(batch.last_statements);
    let options = request_options(Priority::High, "request", "transaction");
    assert_eq!(batch.request_options, options);
    begins_read_write(batch.transaction);
    commits(0);

    let mut returning = prepare(&mut connection, RETURNING);
    assert_eq!(fetch(&mut returning), ["v"]);
    let query = server.queries.one();
    let options = request_options(Priority::High, "request", "transaction");
    assert_eq!(query.request_options, options);
    begins_read_write(query.transaction);
    commits(0);

    // Without DML, a commit goes through a write-only transaction, which needs a mutation to begin.
    let begins_write_only = || {
        let begin = server.begins.one();
        assert!(begin.mutation_key.is_some());
        assert!(begin.options.unwrap().exclude_txn_from_change_streams);
    };
    let mut ingest = append(&mut connection, numbered(2));
    assert_eq!(ingest.execute_update().unwrap(), Some(2));
    begins_write_only();
    commits(2);
    // Each statement keeps its own count.
    for (statement, mutations) in [(&insert, 100), (&returning, 101), (&ingest, 102)] {
        let counted = statement.get_option_int(count.into()).unwrap();
        assert_eq!(counted, mutations);
    }

    set_autocommit(&mut connection, false);
    let mut ingest = append(&mut connection, numbered(2));
    assert_eq!(ingest.execute_update().unwrap(), None);
    connection.commit().unwrap();
    begins_write_only();
    commits(2);
    assert_eq!(connection.get_option_int(count.into()).unwrap(), 103);

    // The commit applies the mutations after the DML, which is therefore not the last request.
    assert_eq!(update(&mut connection, INSERT), None);
    ingest.bind(numbered(1)).unwrap();
    assert_eq!(ingest.execute_update().unwrap(), None);
    connection.commit().unwrap();
    let batch = server.batch_dml.one();
    assert!(!batch.last_statements);
    begins_read_write(batch.transaction);
    commits(1);
    assert_eq!(connection.get_option_int(count.into()).unwrap(), 104);

    set_autocommit(&mut connection, true);
    let mut ingest = append(&mut connection, numbered(2));
    configure(&mut ingest, &[(OPTION_INGEST_BATCH_WRITE, "true")]);
    assert_eq!(ingest.execute_update().unwrap(), Some(2));
    let write = server.batch_writes.one();
    // Spanner ignores request tags here.
    let options = request_options(Priority::High, "", "transaction");
    assert_eq!(write.request_options, options);
    assert!(write.exclude_txn_from_change_streams);
}

/// The read bound of transaction options.
#[track_caller]
fn read_bound(options: &v1::TransactionOptions) -> TimestampBound {
    match &options.mode {
        Some(Mode::ReadOnly(options)) => options.timestamp_bound.unwrap(),
        other => panic!("not a read-only transaction: {other:?}"),
    }
}

/// The read bound of the transaction that the first query began. The others joined it or read at
/// its timestamp.
#[track_caller]
fn shared_bound(queries: Vec<v1::ExecuteSqlRequest>) -> TimestampBound {
    let selectors = queries.into_iter().map(|q| q.transaction.unwrap().selector);
    let mut selectors: Vec<_> = selectors.map(Option::unwrap).collect();
    let first = selectors.remove(0);
    assert!(!selectors.is_empty());
    let begun = transaction();
    let read_timestamp = TimestampBound::ReadTimestamp(begun.read_timestamp.unwrap());
    for selector in selectors {
        match selector {
            Selector::SingleUse(options) => assert_eq!(read_bound(&options), read_timestamp),
            selector => assert_eq!(selector, Selector::Id(begun.id.clone())),
        }
    }
    match &first {
        Selector::Begin(options) => read_bound(options),
        other => panic!("the first query must begin the transaction: {other:?}"),
    }
}

/// Spanner allows bounded staleness only for a single read, so a transaction shared by several
/// pins `max:<d>` to exactly `<d>` ago and `min:<t>` to `<t>`.
#[test]
fn read_staleness_reaches_every_read() {
    use TimestampBound::{ExactStaleness, MaxStaleness, MinReadTimestamp, ReadTimestamp};

    let server = serve(Script {
        query: Box::new(|_, request| {
            if request.sql.contains("COUNT(") {
                let counts = vec![("", wire_type(TypeCode::Int64)); 3];
                return Ok(stream([Ok(first(request, counts, ["3", "0", "3"]))]));
            }
            Ok(answer(request))
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    let age = prost_types::Duration {
        seconds: 0,
        nanos: 500_000_000,
    };
    let time = Timestamp {
        seconds: 1_783_382_400,
        nanos: 0,
    };
    for (staleness, single, shared) in [
        ("exact:500ms", ExactStaleness(age), ExactStaleness(age)),
        ("max:500ms", MaxStaleness(age), ExactStaleness(age)),
        (
            "read:2026-07-07T00:00:00Z",
            ReadTimestamp(time),
            ReadTimestamp(time),
        ),
        (
            "min:2026-07-07T00:00:00Z",
            MinReadTimestamp(time),
            ReadTimestamp(time),
        ),
    ] {
        configure(&mut connection, &[(OPTION_READ_STALENESS, staleness)]);
        let mut select = prepare(&mut connection, SELECT);
        fetch(&mut select);
        select.execute_schema().unwrap();
        let untyped = prepare(&mut connection, "SELECT @p");
        untyped.get_parameter_schema().unwrap();
        connection.get_table_schema(None, None, "t").unwrap();
        let queries = server.queries.take();
        assert_eq!(queries.len(), 5);
        for query in queries {
            let Some(Selector::SingleUse(options)) = query.transaction.unwrap().selector else {
                panic!("{:?} must read on its own", query.sql);
            };
            assert_eq!(read_bound(&options), single, "{staleness}: {}", query.sql);
        }

        let mut bound = prepare(&mut connection, "SELECT c FROM t WHERE c = @c");
        bound.bind(numbered(2)).unwrap();
        fetch(&mut bound);
        assert_eq!(shared_bound(server.queries.take()), shared, "{staleness}");

        let depth = ObjectDepth::All;
        let objects = connection.get_objects(depth, None, None, None, None, None);
        assert_eq!(objects.unwrap().count(), 1);
        assert_eq!(shared_bound(server.queries.take()), shared, "{staleness}");

        // The scans must see the tables that the first query found.
        let statistics = connection.get_statistics(None, None, None, false);
        assert_eq!(statistics.unwrap().count(), 1);
        assert_eq!(shared_bound(server.queries.take()), shared, "{staleness}");

        set_autocommit(&mut connection, false);
        fetch(&mut select);
        fetch(&mut select);
        // Planning reads the schema at the snapshot.
        select.execute_schema().unwrap();
        bound.get_parameter_schema().unwrap();
        let queries = server.queries.take();
        assert_eq!(queries.len(), 4);
        assert_eq!(shared_bound(queries), shared, "{staleness}");
        set_autocommit(&mut connection, true);

        select.execute_partitions().unwrap();
        let begin = server.begins.one().options.unwrap();
        assert_eq!(read_bound(&begin), shared, "{staleness}");
        server.queries.take();
    }
}

/// The limits in the table of `docs/options.md`, which a new client can change.
#[test]
fn retry_limits_bound_each_kind_of_call() {
    /// The attempt that fails for good, so that unlimited retries end.
    const LAST: usize = 12;
    fn failure(earlier: usize) -> tonic::Status {
        match earlier + 1 {
            LAST.. => tonic::Status::internal("last attempt"),
            _ => tonic::Status::unavailable("try again"),
        }
    }
    fn batch_write(connection: &mut SpannerConnection) -> SpannerStatement {
        let mut ingest = append(connection, numbered(1));
        configure(&mut ingest, &[(OPTION_INGEST_BATCH_WRITE, "true")]);
        ingest
    }
    fn schemas(connection: &SpannerConnection) {
        let depth = ObjectDepth::Schemas;
        let objects = connection.get_objects(depth, None, None, None, None, None);
        assert!(objects.is_err());
    }
    type Call = fn(&mut SpannerConnection);
    type Attempts = fn(&Spanner) -> usize;
    let [queries, batch_dml, commits, batch_writes]: [Attempts; 4] = [
        |s| s.queries.take().len(),
        |s| s.batch_dml.take().len(),
        |s| s.commits.take().len(),
        |s| s.batch_writes.take().len(),
    ];
    let calls: [(Call, Attempts, usize); 6] = [
        (
            |c| drop(prepare(c, INSERT).execute_update()),
            batch_dml,
            LAST,
        ),
        (
            |c| drop(append(c, numbered(1)).execute_update()),
            commits,
            LAST,
        ),
        (|c| drop(prepare(c, SELECT).execute()), queries, 10),
        (|c| schemas(c), queries, 10),
        // The connection that reads a partition has the limits, not its descriptor.
        (|c| drop(c.read_partition(PARTITION)), queries, 10),
        (|c| drop(batch_write(c).execute_update()), batch_writes, 10),
    ];
    for (index, (call, attempts, unlimited)) in calls.into_iter().enumerate() {
        let max_attempts = (OPTION_RETRY_MAX_ATTEMPTS, "2");
        for (options, expected) in [(&[][..], unlimited), (&[max_attempts], 2)] {
            let server = serve(Script {
                query: Box::new(|earlier, _| Err(failure(earlier))),
                batch_dml: Box::new(|earlier, _| Err(failure(earlier))),
                commit: Box::new(|earlier, _| Err(failure(earlier))),
                batch_write: Box::new(|earlier, _| Err(failure(earlier))),
            });
            let mut connection = server.connect();
            configure(&mut connection, &FAST_RETRIES);
            configure(&mut connection, options);
            call(&mut connection);
            let attempts = attempts(&server);
            assert_eq!(attempts, expected, "call {index} with {options:?}");
        }
    }

    // A stream gets a new time budget each time that the client resumes it. The retries of a write
    // end with the first, long before the timeout.
    let server = serve(Script {
        query: Box::new(|earlier, _| {
            std::thread::sleep(Duration::from_millis(30));
            Err(failure(earlier))
        }),
        batch_dml: Box::new(|_, _| Err(failure(0))),
        commit: Box::new(|_, _| Err(failure(0))),
        ..Default::default()
    });
    let mut connection = server.connect();
    configure(&mut connection, &FAST_RETRIES);
    configure(
        &mut connection,
        &[
            (OPTION_RETRY_MAX_ELAPSED_SECONDS, "0.02"),
            (OPTION_RPC_TIMEOUT_UPDATE, "60"),
        ],
    );
    execute_error(&mut prepare(&mut connection, SELECT));
    assert_eq!(server.queries.take().len(), LAST);
    let insert = prepare(&mut connection, INSERT);
    for mut write in [insert, append(&mut connection, numbered(1))] {
        let error = write.execute_update().unwrap_err();
        assert!(
            !error.message.contains(OPTION_RPC_TIMEOUT_UPDATE),
            "{error}"
        );
    }
}

/// Bound DML runs one statement per row, without the empty statements and comments around it.
/// Statements that return rows can't form a batch, so they share a transaction begun beforehand:
/// Omni can answer each with another transaction id.
#[test]
fn bound_dml_runs_once_per_row() {
    let server = serve(Script {
        query: Box::new(|_, request| {
            let mut result = text(request, ["a", "b", "c"]);
            result.stats = Some(match request.sql.contains("RETURN") {
                true => row_count(5),
                false => v1::ResultSetStats {
                    row_count: Some(v1::result_set_stats::RowCount::RowCountLowerBound(7)),
                    ..Default::default()
                },
            });
            Ok(stream([Ok(result)]))
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    let mut bound = |sql: &str, rows| {
        let sql = format!("; -- empty\n; {sql};; -- comment");
        let mut statement = prepare(&mut connection, &sql);
        statement.bind(numbered(rows)).unwrap();
        statement
    };
    let value = |params: Option<prost_types::Struct>| params.unwrap().fields["c"].clone();

    let sql = BOUND_INSERT;
    assert_eq!(bound(sql, 2).execute_update().unwrap(), Some(2));
    for (row, sent) in server.batch_dml.one().statements.into_iter().enumerate() {
        assert_eq!(
            (sent.sql.as_str(), value(sent.params)),
            (sql, row.to_string().into())
        );
    }
    server.commits.one();

    let sql = BOUND_RETURNING;
    let mut returning = bound(sql, 2);
    configure(&mut returning, &[(OPTION_ROWS_PER_BATCH, "2")]);
    let batches: Vec<_> = returning.execute().unwrap().collect();
    assert_eq!(batches.len(), 4);
    let returned = values(batches.into_iter());
    assert_eq!(returned, ["a", "b", "c", "a", "b", "c"]);
    let begin = server.begins.one().options.unwrap();
    assert!(matches!(begin.mode, Some(Mode::ReadWrite(_))));
    let sent = server.queries.take();
    assert_eq!(sent.len(), 2);
    for (row, sent) in sent.into_iter().enumerate() {
        assert_eq!(
            (sent.sql.as_str(), value(sent.params)),
            (sql, row.to_string().into())
        );
        let id = Selector::Id(b"begun".to_vec());
        assert_eq!(sent.transaction.unwrap().selector, Some(id));
    }
    let id = v1::commit_request::Transaction::TransactionId(b"begun".to_vec());
    assert_eq!(server.commits.one().transaction, Some(id));
    assert_eq!(bound(sql, 2).execute_update().unwrap(), Some(10));
    server.queries.take();
    server.begins.take();

    let sql = "UPDATE t SET c = @c WHERE TRUE";
    let mut partitioned = bound(sql, 1);
    configure(
        &mut partitioned,
        &[
            (OPTION_DML_PARTITIONED, "true"),
            (OPTION_EXCLUDE_TXN_FROM_CHANGE_STREAMS, "true"),
        ],
    );
    assert_eq!(partitioned.execute_update().unwrap(), Some(7));
    let begin = server.begins.one().options.unwrap();
    assert!(matches!(begin.mode, Some(Mode::PartitionedDml(_))));
    assert!(begin.exclude_txn_from_change_streams);
    let sent = server.queries.one();
    assert_eq!((sent.sql.as_str(), value(sent.params)), (sql, "0".into()));
}

/// Spanner stops at an error but keeps the partitions that already committed, so the error says so
/// unless Spanner refused to run the statement.
#[test]
fn failed_partitioned_dml_says_partitions_may_have_committed() {
    for (code, may_have_run) in [
        // A unique index violation, found while running.
        (tonic::Code::AlreadyExists, true),
        (tonic::Code::Internal, true),
        (tonic::Code::InvalidArgument, false),
        (tonic::Code::PermissionDenied, false),
    ] {
        let server = serve(Script {
            query: Box::new(move |_, _| Err(tonic::Status::new(code, "mock failure"))),
            ..Default::default()
        });
        let mut statement = prepare(&mut server.connect(), "DELETE FROM t WHERE TRUE");
        configure(&mut statement, &[(OPTION_DML_PARTITIONED, "true")]);
        let error = statement.execute_update().unwrap_err();
        assert_eq!(error.vendor_code, code as i32, "{error}");
        let warns = error.message.contains("partitions may already have");
        assert_eq!(warns, may_have_run, "{error}");
    }
}

/// A manual transaction is either queries or DML: DML would commit outside the snapshot that the
/// queries share, and queries would not see the buffered DML. A rejected statement leaves nothing
/// to commit.
#[test]
fn a_manual_transaction_is_either_queries_or_dml() {
    let server = serve(Script::default());
    let mut connection = server.connect();
    set_autocommit(&mut connection, false);
    let mut select = prepare(&mut connection, SELECT);

    assert_eq!(select.execute_update().unwrap(), None);
    let error = prepare(&mut connection, INSERT)
        .execute_update()
        .unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(error.message.contains("began with a query"), "{error}");
    // DDL is part of neither. It gets as far as the server, which doesn't implement it.
    let mut ddl = prepare(&mut connection, DROP);
    let error = ddl.execute_update().unwrap_err();
    assert_eq!(error.status, Status::NotImplemented, "{error}");
    connection.commit().unwrap();

    let mixed = prepare(&mut connection, &format!("{INSERT}; SELECT 1"));
    let mut bound = prepare(&mut connection, &format!("{BOUND_INSERT}; {BOUND_INSERT}"));
    bound.bind(numbered(1)).unwrap();
    let ingest = append(&mut connection, last_out_of_range(2));
    for mut statement in [mixed, bound, ingest] {
        let error = statement.execute_update().unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{error}");
    }
    connection.commit().unwrap();
    assert!(server.commits.take().is_empty());

    assert_eq!(update(&mut connection, INSERT), None);
    for error in [
        select.execute().err(),
        select.execute_update().err(),
        select.execute_partitions().err(),
    ] {
        let error = error.unwrap();
        assert_eq!(error.status, Status::InvalidState);
        assert!(error.message.contains("read-your-writes"), "{error}");
    }
    connection.rollback().unwrap();
    assert_eq!(fetch(&mut select), ["v"]);
    connection.commit().unwrap();

    // These can't wait for the commit. Committing leaves autocommit off, so it is no remedy.
    let mut partitioned = prepare(&mut connection, "DELETE FROM t WHERE TRUE");
    configure(&mut partitioned, &[(OPTION_DML_PARTITIONED, "true")]);
    let returning = prepare(&mut connection, RETURNING);
    for (mut statement, remedy) in [
        (partitioned, "Enable adbc.connection.autocommit, or unset"),
        (returning, "Re-enable autocommit"),
    ] {
        let error = statement.execute_update().unwrap_err();
        assert_eq!(error.status, Status::InvalidState);
        assert!(error.message.contains("manual transaction"), "{error}");
        assert!(error.message.contains(remedy), "{error}");
    }
    assert!(server.batch_dml.take().is_empty());
}

/// The first query of a manual transaction that succeeds begins its snapshot, and later ones read at
/// its timestamp. One that fails begins nothing, so that DML can still come first.
#[test]
fn the_first_successful_query_begins_the_snapshot() {
    let server = serve(Script {
        query: Box::new(|_, request| match request.sql.contains("missing") {
            true => Err(tonic::Status::invalid_argument("mock failure")),
            false => Ok(answer(request)),
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    set_autocommit(&mut connection, false);
    for rows in [1, 2] {
        let query = |connection: &mut SpannerConnection, table: &str| {
            let sql = format!("SELECT c FROM {table} WHERE c = @c");
            let mut statement = prepare(connection, &sql);
            statement.bind(numbered(rows)).unwrap();
            statement.execute().map(|reader| values(reader).len())
        };
        assert!(query(&mut connection, "missing").is_err());
        assert_eq!(update(&mut connection, INSERT), None);
        connection.rollback().unwrap();
        assert!(query(&mut connection, "missing").is_err());
        let failed = server.queries.take();
        assert!(failed.iter().all(|q| begun(&q.transaction).is_some()));

        assert_eq!(query(&mut connection, "t").unwrap(), rows);
        assert!(query(&mut connection, "missing").is_err());
        assert_eq!(query(&mut connection, "t").unwrap(), rows);
        let queries = server.queries.take();
        assert_eq!(queries.len(), rows + 1 + rows);
        shared_bound(queries);
        connection.commit().unwrap();
    }
}

/// While the first query begins the snapshot, other queries wait and DML is refused. If it fails, is
/// cancelled or times out, the next one begins the snapshot.
#[test]
fn a_waiting_query_takes_over_from_a_first_one_that_ends_early() {
    const FIRST: &str = "SELECT first";
    let (arrived, held) = mpsc::channel();
    let server = serve(Script {
        query: Box::new(move |_, request| {
            if request.sql != FIRST {
                return Ok(answer(request));
            }
            let (sender, receiver) = sent([]);
            arrived.send(sender).unwrap();
            Ok(receiver)
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    set_autocommit(&mut connection, false);
    for ended in [Status::InvalidArguments, Status::Cancelled, Status::Timeout] {
        let mut first = prepare(&mut connection, FIRST);
        if ended == Status::Timeout {
            configure(&mut first, &[(OPTION_RPC_TIMEOUT_QUERY, "0.2")]);
        }
        let cancel = first.get_cancel_handle();
        let mut second = prepare(&mut connection, SELECT);
        std::thread::scope(|scope| {
            let first = scope.spawn(move || execute_error(&mut first).status);
            let answer = held.recv().unwrap();
            if ended != Status::Timeout {
                let mut insert = prepare(&mut connection, INSERT);
                let refused = insert.execute_update().unwrap_err();
                assert_eq!(refused.status, Status::InvalidState);
            }
            let second = scope.spawn(move || fetch(&mut second));
            // Usually enough for the second query to wait; the result is the same if it isn't.
            std::thread::sleep(Duration::from_millis(50));
            match ended {
                Status::InvalidArguments => {
                    let error = tonic::Status::invalid_argument("mock failure");
                    answer.blocking_send(Err(error)).unwrap();
                }
                Status::Cancelled => cancel.try_cancel().unwrap(),
                _ => {}
            }
            assert_eq!(first.join().unwrap(), ended);
            assert_eq!(second.join().unwrap(), ["v"], "after {ended:?}");
        });
        connection.rollback().unwrap();
    }
}

/// Unread results fill the flow-control window of their HTTP/2 connection, and the client keeps each
/// transaction on one connection. If the queries shared one, the fourth result would never arrive.
#[test]
fn large_unread_results_do_not_block_the_next_query() {
    const ROWS: usize = 8;
    let server = serve(Script {
        query: Box::new(|_, request| {
            let mut row = text(request, [&"x".repeat(1024 * 1024)]);
            Ok(stream((0..ROWS).map(|_| {
                let sent = row.clone();
                row.metadata = None;
                Ok(sent)
            })))
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    set_autocommit(&mut connection, false);
    let readers = [(); 4].map(|()| {
        let mut statement = prepare(&mut connection, SELECT);
        configure(&mut statement, &[(OPTION_ROWS_PER_BATCH, "1")]);
        statement.execute().unwrap()
    });
    for reader in readers {
        assert_eq!(values(reader).len(), ROWS);
    }
}

/// Spanner can abort a transaction, which then runs again as a whole. After any other error the
/// writes are kept for the next commit.
#[test]
fn a_repeated_commit_sends_all_writes_again() {
    use tonic::Code::{Aborted, FailedPrecondition};
    let server = serve(Script {
        commit: Box::new(
            |earlier, _| match [Aborted, FailedPrecondition].get(earlier) {
                Some(code) => Err(tonic::Status::new(*code, "mock failure")),
                None => Ok(v1::CommitResponse::default()),
            },
        ),
        ..Default::default()
    });
    let mut connection = server.connect();
    set_autocommit(&mut connection, false);
    update(&mut connection, INSERT);
    let mut ingest = append(&mut connection, numbered(2));
    ingest.execute_update().unwrap();
    let error = connection.commit().unwrap_err();
    assert_eq!(error.status, Status::InvalidState, "{error}");
    connection.commit().unwrap();
    // Nothing is left for this one.
    connection.commit().unwrap();
    let batches = server.batch_dml.take().into_iter();
    let statements = batches.map(|batch| batch.statements.len());
    assert_eq!(statements.collect::<Vec<_>>(), [1; 3]);
    let commits = server.commits.take().into_iter();
    let mutations = commits.map(|commit| commit.mutations.len());
    assert_eq!(mutations.collect::<Vec<_>>(), [2; 3]);
}

/// Spanner's errors don't know the driver's ways past the mutation limit, nor do they say that a
/// commit without an answer may have been applied.
#[test]
fn a_failed_commit_says_what_to_do() {
    use tonic::Code::{InvalidArgument, Unavailable};
    for (code, autocommit, manual) in [
        (
            InvalidArgument,
            "set spanner.dml.partitioned",
            "ingest with autocommit enabled",
        ),
        (
            Unavailable,
            "executing it again could apply it twice",
            "committing again could apply it twice",
        ),
    ] {
        let server = serve(Script {
            commit: Box::new(move |_, _| {
                let message = "The transaction contains too many mutations.";
                Err(tonic::Status::new(code, message))
            }),
            ..Default::default()
        });
        let mut connection = server.connect();
        configure(&mut connection, &[(OPTION_RETRY_MAX_ATTEMPTS, "1")]);
        for sql in [INSERT, RETURNING] {
            let error = execute_error(&mut prepare(&mut connection, sql));
            assert_eq!(error.vendor_code, code as i32, "{error}");
            assert!(error.message.contains(autocommit), "{error}");
        }
        set_autocommit(&mut connection, false);
        update(&mut connection, INSERT);
        let error = connection.commit().unwrap_err();
        assert_eq!(error.vendor_code, code as i32, "{error}");
        assert!(error.message.contains(manual), "{error}");
    }
}

/// A read-only connection rejects a commit of DML buffered before it became read-only, also when
/// enabling autocommit would commit it, and keeps the DML for a later commit.
#[test]
fn a_read_only_connection_keeps_buffered_dml() {
    let server = serve(Script::default());
    let mut connection = server.connect();
    let read_only = |connection: &mut SpannerConnection, enabled: bool| {
        let option = OptionConnection::ReadOnly;
        connection.set_option(option, enabled.into()).unwrap();
    };
    set_autocommit(&mut connection, false);
    assert_eq!(update(&mut connection, INSERT), None);
    read_only(&mut connection, true);

    let error = connection.commit().unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(error.message.contains("read-only"), "{error}");
    let autocommit = OptionConnection::AutoCommit;
    let error = connection.set_option(autocommit.clone(), true.into());
    assert_eq!(error.unwrap_err().status, Status::InvalidState);
    assert_eq!(connection.get_option_string(autocommit).unwrap(), "false");
    assert!(server.batch_dml.take().is_empty());

    read_only(&mut connection, false);
    connection.commit().unwrap();
    assert_eq!(server.batch_dml.one().statements[0].sql, INSERT);
    server.commits.one();

    // These write nothing.
    assert_eq!(update(&mut connection, INSERT), None);
    read_only(&mut connection, true);
    connection.rollback().unwrap();
    fetch(&mut prepare(&mut connection, SELECT));
    connection.commit().unwrap();
    assert!(server.commits.take().is_empty());
}

/// DML on another thread during a commit is left for the next one. Enabling autocommit commits the
/// pending work first: DML waits for that commit, then runs in autocommit mode, or joins the manual
/// transaction if the commit was cancelled. Releasing a statement or reader doesn't wait.
#[test]
fn dml_during_a_commit_is_not_part_of_it() {
    const LATE: &str = "UPDATE t SET c = 'late' WHERE TRUE";
    for (enable, cancel) in [(false, false), (true, false), (true, true)] {
        let (arrived, commit_arrived) = mpsc::channel();
        // Commits are answered once `answer` is dropped.
        let (answer, answers) = mpsc::channel::<()>();
        let server = serve(Script {
            commit: Box::new(move |_, _| {
                arrived.send(()).unwrap();
                let _ = answers.recv();
                Ok(v1::CommitResponse::default())
            }),
            ..Default::default()
        });
        let batches = || {
            let batches = server.batch_dml.take().into_iter();
            let statements = |b: v1::ExecuteBatchDmlRequest| b.statements.into_iter();
            batches
                .map(|b| statements(b).map(|s| s.sql).collect())
                .collect::<Vec<Vec<_>>>()
        };

        let mut connection = server.connect();
        let mut released = prepare(&mut connection, SELECT);
        let reader = released.execute().unwrap();
        set_autocommit(&mut connection, false);
        update(&mut connection, INSERT);
        let mut late = prepare(&mut connection, LATE);
        let handle = connection.get_cancel_handle();
        let (committed, late) = std::thread::scope(|scope| {
            let commit = scope.spawn(|| match enable {
                true => connection.set_option(OptionConnection::AutoCommit, true.into()),
                false => connection.commit(),
            });
            commit_arrived.recv().unwrap();
            let late = scope.spawn(move || late.execute_update());
            if enable {
                std::thread::sleep(Duration::from_millis(100));
            } else {
                while !late.is_finished() {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            assert_eq!(batches(), [[INSERT]], "the DML overtook the commit");
            drop((reader, released));
            if cancel {
                handle.try_cancel().unwrap();
            } else {
                drop(answer);
            }
            (commit.join().unwrap(), late.join().unwrap())
        });

        let autocommit = connection.get_option_string(OptionConnection::AutoCommit);
        assert_eq!(autocommit.unwrap(), (enable && !cancel).to_string());
        if enable && !cancel {
            assert_eq!(late.unwrap(), Some(1));
        } else {
            assert_eq!(late.unwrap(), None);
            connection.commit().unwrap();
        }
        if cancel {
            let error = committed.unwrap_err();
            assert_eq!(error.status, Status::Cancelled);
            assert!(error.message.contains("may still have been applied"));
            assert_eq!(batches(), [[INSERT, LATE]]);
        } else {
            committed.unwrap();
            assert_eq!(batches(), [[LATE]]);
        }
    }
}

/// Omni can leave out the row type of a partition without rows, so the descriptor carries it. The
/// connection that reads the partition chooses the timestamp precision.
#[test]
fn a_partition_descriptor_carries_the_types_and_data_boost() {
    let server = serve(Script {
        query: Box::new(|_, request| {
            let types = [TypeCode::Timestamp, TypeCode::Json].map(wire_type);
            let mut result = first(request, ["T", "J"].into_iter().zip(types), [""; 0]);
            if !request.partition_token.is_empty() {
                result.metadata = Some(v1::ResultSetMetadata::default());
            }
            Ok(stream([Ok(result)]))
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    let mut statement = prepare(&mut connection, SELECT);
    configure(&mut statement, &[(OPTION_DATA_BOOST, "true")]);
    let planned = statement.execute_partitions().unwrap();
    let plan = v1::execute_sql_request::QueryMode::Plan as i32;
    assert_eq!(server.queries.one().query_mode, plan);
    let timestamp = |unit| DataType::Timestamp(unit, Some("UTC".into()));
    let planned_types = planned.schema.fields();
    assert_eq!(
        planned_types[0].data_type(),
        &timestamp(TimeUnit::Nanosecond)
    );

    let mut connection = server.connect();
    configure(
        &mut connection,
        &[(OPTION_MAX_TIMESTAMP_PRECISION, "microseconds")],
    );
    let reader = connection.read_partition(&planned.partitions[0]).unwrap();
    let schema = reader.schema();
    assert_eq!(reader.count(), 0);
    assert_eq!(
        schema.field(0).data_type(),
        &timestamp(TimeUnit::Microsecond)
    );
    // JSON has an Arrow extension type.
    assert_eq!(schema.field(1), planned_types[1].as_ref());
    let read = server.queries.one();
    assert_eq!(read.partition_token, b"partition");
    assert!(read.data_boost_enabled);
}

/// A query runs once per bound row, which the driver converts only when its turn comes. Planning it
/// sends the first row and leaves the data bound.
#[test]
fn a_bound_query_runs_once_per_row() {
    let server = serve(Script {
        query: Box::new(|_, request| Ok(stream([Ok(text(request, ["a", "b"]))]))),
        ..Default::default()
    });
    let mut statement = prepare(&mut server.connect(), "SELECT @c AS c");
    let batches = [0, 2, 0, 1].map(numbered).map(Ok);
    let reader = RecordBatchIterator::new(batches, numbered(0).schema());
    statement.bind_stream(Box::new(reader)).unwrap();
    let value = |query: v1::ExecuteSqlRequest| query.params.unwrap().fields["c"].clone();

    let planned = statement.execute_schema().unwrap();
    let field = Field::new("c", DataType::Utf8, true);
    assert_eq!(planned, Schema::new(vec![field]));
    let query = server.queries.one();
    let plan = v1::execute_sql_request::QueryMode::Plan as i32;
    assert_eq!(query.query_mode, plan);
    assert_eq!(value(query), "0".into());

    configure(&mut statement, &[(OPTION_ROWS_PER_BATCH, "1")]);
    assert_eq!(statement.execute().unwrap().count(), 6);
    let sent = server.queries.take().into_iter().map(value);
    assert_eq!(sent.collect::<Vec<_>>(), ["0", "1", "0"].map(Value::from));

    statement.bind(last_out_of_range(2)).unwrap();
    let (rows, error) = read_to_error(&mut statement.execute().unwrap());
    assert_eq!((rows, error.status), (2, Status::InvalidArguments));
}

/// The parameters are those that the SQL names, whatever the columns bound to them are called. Those
/// without a column get their type from Spanner, or none if it doesn't answer.
#[test]
fn the_parameter_schema_describes_the_sql() {
    let server = serve(Script {
        query: Box::new(|_, _| Err(tonic::Status::invalid_argument("mock failure"))),
        ..Default::default()
    });
    let mut statement = prepare(&mut server.connect(), "SELECT @b, @a, @B");
    let bound = |names: &[&str]| {
        let columns = names
            .iter()
            .map(|name| (*name, numbered(1).remove_column(0)));
        RecordBatch::try_from_iter(columns).unwrap()
    };
    statement.bind(bound(&["x", "y"])).unwrap();
    let schema = statement.get_parameter_schema().unwrap();
    assert_eq!(schema, *bound(&["b", "a"]).schema());
    assert!(server.is_idle());

    configure(&mut statement, &[(OPTION_BIND_BY_NAME, "true")]);
    statement.bind(bound(&["A"])).unwrap();
    let schema = statement.get_parameter_schema().unwrap();
    let untyped = Field::new("b", DataType::Null, true);
    let typed = Field::new("a", DataType::Utf8, false);
    assert_eq!(schema, Schema::new(vec![untyped, typed]));
    server.queries.one();
}

/// An execution uses up the bound data, even one that is rejected, so a reused statement can't
/// apply it again.
#[test]
fn an_execution_uses_up_the_bound_data() {
    let server = serve(Script::default());
    let mut connection = server.connect();
    let mut statement = prepare(&mut connection, "SELECT c FROM t WHERE c = @c");
    statement.bind(numbered(2)).unwrap();
    let error = statement.execute_partitions().unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    let reason = "at most one bound parameter row, but 2 rows";
    assert!(error.message.contains(reason), "{error}");
    assert_eq!(fetch(&mut statement), ["v"]);
    assert_eq!(server.queries.one().params, None);

    statement.bind(numbered(1)).unwrap();
    fetch(&mut statement);
    // An ingest target replaces the query.
    configure(&mut statement, &[("adbc.ingest.target_table", "t")]);
    let error = statement.execute_schema().unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    let error = statement.execute_update().unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(error.message.contains("no data has been bound"), "{error}");
}

/// A stream without batches binds zero rows, so nothing runs. A query is only planned, for its
/// schema.
#[test]
fn a_stream_without_batches_binds_zero_rows() {
    let server = serve(Script::default());
    let mut connection = server.connect();
    let mut bound = |sql: &str| {
        let mut statement = prepare(&mut connection, sql);
        let empty = std::iter::empty::<Result<RecordBatch, ArrowError>>();
        let empty = RecordBatchIterator::new(empty, numbered(0).schema());
        statement.bind_stream(Box::new(empty)).unwrap();
        statement
    };
    for sql in [INSERT, RETURNING] {
        assert_eq!(bound(sql).execute_update().unwrap(), Some(0));
    }
    assert!(server.is_idle());

    let reader = bound(SELECT).execute().unwrap();
    assert_eq!(reader.schema().field(0).name(), "c");
    assert_eq!(reader.count(), 0);
    let partitioned = bound(SELECT).execute_partitions().unwrap();
    assert!(partitioned.partitions.is_empty());
    assert_eq!(partitioned.schema.field(0).name(), "c");
    let modes = server.queries.take().into_iter().map(|q| q.query_mode);
    let plan = v1::execute_sql_request::QueryMode::Plan as i32;
    assert_eq!(modes.collect::<Vec<_>>(), [plan; 2]);
}

/// A stream whose batches change their schema is rejected, and leaves earlier data bound.
#[test]
fn bind_stream_rejects_a_batch_with_another_schema() {
    let server = serve(Script::default());
    let mut statement = server.connect().new_statement().unwrap();
    statement.bind(numbered(1)).unwrap();
    let batch = |name, data_type| {
        let field = Field::new(name, data_type, true);
        RecordBatch::new_empty(Arc::new(Schema::new(vec![field])))
    };
    let declared = batch("p", DataType::Utf8);
    for other in [batch("p", DataType::Int64), batch("q", DataType::Utf8)] {
        let batches = [Ok(declared.clone()), Ok(other)];
        let reader = RecordBatchIterator::new(batches, declared.schema());
        let error = statement.bind_stream(Box::new(reader)).unwrap_err();
        assert_eq!(error.status, Status::InvalidData);
        assert!(error.message.contains("batch 2"), "{error}");
        let bound = statement.get_parameter_schema().unwrap();
        assert_eq!(bound, *numbered(0).schema());
    }
    // Nothing says yet what to do with the data.
    let error = statement.prepare().unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    let error = statement.execute_update().unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(
        error.message.contains("adbc.ingest.target_table"),
        "{error}"
    );
    configure(&mut statement, &[("adbc.ingest.target_table", "t")]);
    statement.prepare().unwrap();
}

/// A `SELECT` with one row per batch, whose result stays silent after three rows.
fn silent_select() -> (Spanner, SpannerStatement) {
    let server = serve(Script {
        query: Box::new(|_, request| Ok(silent_after([Ok(text(request, ["1", "2", "3"]))]))),
        ..Default::default()
    });
    let mut statement = prepare(&mut server.connect(), SELECT);
    configure(&mut statement, &[(OPTION_ROWS_PER_BATCH, "1")]);
    (server, statement)
}

/// A cancel ends the result it was meant for, wherever its reader is. Another execution doesn't
/// revive that reader, which would end as if its rows were complete.
#[test]
fn a_cancelled_reader_stays_cancelled() {
    let (_server, mut statement) = silent_select();
    for read in 0..3 {
        let mut reader = statement.execute().unwrap();
        for _ in 0..read {
            reader.next().unwrap().unwrap();
        }
        statement.get_cancel_handle().try_cancel().unwrap();
        let mut later = statement.execute().unwrap();
        let (rows, error) = read_to_error(&mut reader);
        assert_eq!((rows, error.status), (0, Status::Cancelled));
        later.next().unwrap().unwrap();
    }
}

#[test]
fn a_cancel_interrupts_a_waiting_reader() {
    let (_server, mut statement) = silent_select();
    let mut reader = statement.execute().unwrap();
    let cancel = statement.get_cancel_handle();
    std::thread::scope(|scope| {
        let reading = scope.spawn(|| read_to_error(&mut reader));
        // Usually enough for the reader to wait; the result is the same if it isn't.
        std::thread::sleep(Duration::from_millis(50));
        cancel.try_cancel().unwrap();
        let (_, error) = reading.join().unwrap();
        assert_eq!(error.status, Status::Cancelled);
    });
}

/// Spanner stops working on a result that nobody reads any more, even while the driver waits for
/// more of it.
#[test]
fn dropping_a_reader_ends_its_call() {
    let (opened, calls) = mpsc::channel();
    let server = serve(Script {
        query: Box::new(move |_, request| {
            let (sender, receiver) = sent([Ok(text(request, ["1"]))]);
            opened.send(sender).unwrap();
            Ok(receiver)
        }),
        ..Default::default()
    });
    let mut statement = prepare(&mut server.connect(), SELECT);
    configure(&mut statement, &[(OPTION_ROWS_PER_BATCH, "1")]);
    drop(statement.execute().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(calls.recv().unwrap().closed());
}

/// A deadline ends a call that Spanner doesn't answer, and names its option.
#[test]
fn a_deadline_ends_an_unanswered_call() {
    #[track_caller]
    fn assert_timed_out(error: Error, option: &str) {
        assert_eq!(error.status, Status::Timeout, "{error}");
        assert!(error.message.contains(option), "{error}");
        assert!(error.message.contains("timed out after 0.1s"), "{error}");
    }

    let (_server, mut statement) = silent_select();
    configure(&mut statement, &[(OPTION_RPC_TIMEOUT_FETCH, "0.1")]);
    let (_, error) = read_to_error(&mut statement.execute().unwrap());
    assert_timed_out(error, OPTION_RPC_TIMEOUT_FETCH);

    let server = serve(Script {
        query: Box::new(|_, _| Ok(silent_after([]))),
        ..Default::default()
    });
    let proxy = Proxy::start(&server, u64::MAX);
    let mut connection = proxy.connect();
    configure(&mut connection, &[(OPTION_RPC_TIMEOUT_QUERY, "0.1")]);
    let mut statement = prepare(&mut connection, SELECT);
    assert_timed_out(execute_error(&mut statement), OPTION_RPC_TIMEOUT_QUERY);
    let schema = connection.get_table_schema(None, None, "t");
    assert_timed_out(schema.unwrap_err(), OPTION_RPC_TIMEOUT_QUERY);

    // Spanner refuses the ingest, but doesn't say whether its table exists.
    let refusal = || tonic::Status::invalid_argument("mock refusal");
    let server = serve(Script {
        query: Box::new(
            move |_, request| match request.sql.contains("INFORMATION_SCHEMA") {
                true => Ok(silent_after([])),
                false => Err(refusal()),
            },
        ),
        commit: Box::new(move |_, _| Err(refusal())),
        ..Default::default()
    });
    let mut statement = append(&mut server.connect(), numbered(1));
    configure(&mut statement, &[(OPTION_RPC_TIMEOUT_UPDATE, "0.1")]);
    let error = execute_error(&mut statement);
    assert_eq!(error.status, Status::InvalidArguments, "{error}");

    let mut statement = prepare(&mut connection, DROP);
    // It gets as far as the server, which doesn't implement it.
    let error = execute_error(&mut statement);
    assert_eq!(error.status, Status::NotImplemented, "{error}");
    // Each schema change opens a connection. One left from the last change could be dead by now.
    proxy.set(Fault::Silent);
    configure(&mut statement, &[(OPTION_RPC_TIMEOUT_UPDATE, "0.1")]);
    let error = execute_error(&mut statement);
    let notes = error.message.matches("may still be applied").count();
    assert_eq!(notes, 1, "{error}");
    assert_timed_out(error, OPTION_RPC_TIMEOUT_UPDATE);
}

/// The query timeout is one deadline for all queries of `get_statistics`. The discovery of the tables
/// and each of their scans fit in it, but not together.
#[test]
fn one_deadline_covers_all_queries_of_get_statistics() {
    // The driver scans eight at a time. Half of the rounds are left at the deadline, so that a stall
    // of this process can't hide it.
    const TABLES: usize = 32;
    let server = serve(Script {
        query: Box::new(|_, request| {
            let (delay, result) = if request.sql.contains("INFORMATION_SCHEMA") {
                let columns = vec![("", wire_type(TypeCode::String)); 4];
                // Without columns, a table takes one scan.
                let tables = (0..TABLES).flat_map(|table| {
                    let names = [String::new(), table.to_string()].map(Value::from);
                    names
                        .into_iter()
                        .chain([Value::default(), Value::default()])
                });
                (400, first(request, columns, tables))
            } else {
                (
                    50,
                    first(request, [("", wire_type(TypeCode::Int64))], ["3"]),
                )
            };
            let (sender, receiver) = tokio::sync::mpsc::channel(1);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(delay)).await;
                let _ = sender.send(Ok(result)).await;
            });
            Ok(receiver)
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    configure(&mut connection, &[(OPTION_RPC_TIMEOUT_QUERY, "0.5")]);
    let statistics = connection.get_statistics(None, None, None, false);
    assert_eq!(statistics.err().unwrap().status, Status::Timeout);
}

/// The driver does without an answer to its check of an append's table or of a parameter's type, but
/// a cancel or deadline during the check ends the call.
#[test]
fn a_check_can_be_cancelled() {
    let cancel = Arc::<Mutex<Option<Box<dyn CancelHandle>>>>::default();
    let next = cancel.clone();
    let server = serve(Script {
        query: Box::new(move |_, _| {
            if let Some(cancel) = next.lock().unwrap().take() {
                cancel.try_cancel().unwrap();
            }
            Ok(silent_after([]))
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    let select = prepare(&mut connection, "SELECT @p");
    *cancel.lock().unwrap() = Some(select.get_cancel_handle());
    let error = select.get_parameter_schema().unwrap_err();
    assert_eq!(error.status, Status::Cancelled);

    set_autocommit(&mut connection, false);
    let mut ingest = append(&mut connection, numbered(1));
    *cancel.lock().unwrap() = Some(ingest.get_cancel_handle());
    let error = ingest.execute_update().unwrap_err();
    assert_eq!(error.status, Status::Cancelled);
    ingest.bind(numbered(1)).unwrap();
    configure(&mut ingest, &[(OPTION_RPC_TIMEOUT_UPDATE, "0.1")]);
    let error = ingest.execute_update().unwrap_err();
    assert_eq!(error.status, Status::Timeout);
    connection.commit().unwrap();
    assert!(server.commits.take().is_empty());
}

/// A value that the driver can't decode fails the result, which must not end as if it were
/// complete. An update discards the rows, but not the error. DML that can't return its rows doesn't
/// commit, because its error would invite the caller to run it again.
#[test]
fn an_undecodable_value_fails_the_result() {
    let keyed = || Value::from(BTreeMap::from([("x".to_string(), "1".into())]));
    // The names of a struct's fields need not be unique, so its fields come as a list.
    let mut listed = wire_type(TypeCode::Struct);
    listed.struct_type = Some(row_type([("x", wire_type(TypeCode::Int64))]));
    let int = wire_type(TypeCode::Int64);
    let ints = |values: &str| values.split(' ').map(Value::from).collect();
    let string = wire_type(TypeCode::String);
    let cases: [(v1::Type, Vec<Value>, usize); 5] = [
        (int.clone(), ints("1 x 3"), 0),
        (int, ints("1 2 3 4 x 6"), 3),
        (string.clone(), vec![keyed()], 0),
        (string, vec![vec![keyed()].into()], 0),
        (listed, vec![keyed()], 0),
    ];
    for (r#type, values, decodable) in cases {
        let server = serve(Script {
            query: Box::new(move |_, request| {
                let result = first(request, [("c", r#type.clone())], values.clone());
                Ok(stream([Ok(result)]))
            }),
            ..Default::default()
        });
        let mut connection = server.connect();
        let mut statement = prepare(&mut connection, SELECT);
        configure(&mut statement, &[(OPTION_ROWS_PER_BATCH, "3")]);
        let (rows, error) = read_to_error(&mut statement.execute().unwrap());
        assert_eq!(rows, decodable, "{error}");
        let updated = statement.execute_update().unwrap_err();
        let returned = execute_error(&mut prepare(&mut connection, RETURNING));
        for error in [error, updated, returned] {
            assert_eq!(error.status, Status::InvalidData, "{error}");
            assert!(error.message.contains("column \"c\""), "{error}");
        }
        assert!(server.commits.take().is_empty());
    }
}

/// `google.rpc.RetryInfo` and `google.rpc.ErrorInfo`, which the mock crate leaves out.
#[derive(Clone, PartialEq, prost::Message)]
struct RetryInfo {
    #[prost(message, optional, tag = "1")]
    retry_delay: Option<prost_types::Duration>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
}

fn status(code: tonic::Code, message: &str, detail: (&str, Vec<u8>)) -> rpc::Status {
    rpc::Status {
        code: code as i32,
        message: message.into(),
        details: vec![prost_types::Any {
            type_url: format!("type.googleapis.com/google.rpc.{}", detail.0),
            value: detail.1,
        }],
    }
}

/// The JSON detail stored under `key`.
#[track_caller]
fn detail(error: &Error, key: &str) -> serde_json::Value {
    let mut details = error.details.iter().flatten();
    let (_, value) = details.find(|(k, _)| k == key).unwrap();
    serde_json::from_slice(value).unwrap()
}

/// The client resumes a broken stream after the rows it has. If that fails, the error has the
/// status, code and details of Spanner's answer.
#[test]
fn a_failed_resumption_reports_spanners_error() {
    let server = serve(Script {
        query: Box::new(|earlier, request| {
            if earlier == 0 {
                let broken = tonic::Status::unavailable("broken");
                return Ok(stream([Ok(text(request, ["v"])), Err(broken)]));
            }
            let retry_delay = Some(prost_types::Duration {
                seconds: 0,
                nanos: 50_000_000,
            });
            let retry = RetryInfo { retry_delay }.encode_to_vec();
            let status = status(tonic::Code::Aborted, "mock abort", ("RetryInfo", retry));
            let details = status.encode_to_vec().into();
            Err(tonic::Status::with_details(
                tonic::Code::Aborted,
                "mock abort",
                details,
            ))
        }),
        ..Default::default()
    });
    let mut connection = server.connect();
    configure(&mut connection, &FAST_RETRIES);
    let error = execute_error(&mut prepare(&mut connection, SELECT));
    assert_eq!(
        (error.status, error.vendor_code),
        (Status::IO, 10),
        "{error}"
    );
    assert!(error.message.contains("mock abort"), "{error}");
    let expected = serde_json::json!({
        "@type": "type.googleapis.com/google.rpc.RetryInfo",
        "retryDelay": "0.05s",
    });
    assert_eq!(detail(&error, "google.rpc.retryinfo"), expected);
    let resumed = server.queries.take().into_iter().map(|q| q.resume_token);
    assert_eq!(resumed.collect::<Vec<_>>(), [&b""[..], b"1"]);
}

/// Index entries count towards Spanner's mutation limit too, so a chunk within the driver's own
/// budget can exceed it. The driver halves it until it fits. If a later half fails, the error
/// counts the rows of the earlier ones.
#[test]
fn an_ingest_over_the_mutation_limit_is_split() {
    let server = serve(Script {
        commit: Box::new(|earlier, request| match request.mutations.len() {
            41.. => Err(tonic::Status::invalid_argument(
                "The transaction contains too many mutations.",
            )),
            _ if earlier == 13 => Err(tonic::Status::already_exists("mock failure")),
            _ => Ok(v1::CommitResponse::default()),
        }),
        ..Default::default()
    });
    let mut ingest = append(&mut server.connect(), numbered(100));
    let sizes = || {
        let commits = server.commits.take().into_iter();
        commits.map(|c| c.mutations.len()).collect::<Vec<_>>()
    };
    assert_eq!(ingest.execute_update().unwrap(), Some(100));
    assert_eq!(sizes(), [100, 50, 25, 25, 50, 25, 25]);

    ingest.bind(numbered(100)).unwrap();
    let error = ingest.execute_update().unwrap_err();
    assert_eq!(sizes(), [100, 50, 25, 25, 50, 25, 25]);
    let count = "75 row(s) from this bulk ingest were already committed";
    assert!(error.message.contains(count), "{error}");
}

/// Other errors end an ingest at the first attempt. A role that may only insert can't query, so the
/// driver does without the check of the table before the commit, and without looking for the table
/// if the commit's status could mean that it is missing.
#[test]
fn a_failed_ingest_commit_is_not_repeated() {
    use tonic::Code::{AlreadyExists, Cancelled, InvalidArgument};
    for (code, expected, note, queries) in [
        (AlreadyExists, Status::Integrity, "into table \"t\"", 1),
        (Cancelled, Status::Cancelled, "outcome is unknown", 1),
        (InvalidArgument, Status::InvalidArguments, "mock failure", 2),
    ] {
        let server = serve(Script {
            query: Box::new(|_, _| Err(tonic::Status::permission_denied("may only insert"))),
            commit: Box::new(move |_, _| Err(tonic::Status::new(code, "mock failure"))),
            ..Default::default()
        });
        let mut ingest = append(&mut server.connect(), numbered(2));
        let error = ingest.execute_update().unwrap_err();
        assert_eq!(error.status, expected, "{error}");
        assert_eq!(error.vendor_code, code as i32, "{error}");
        assert!(error.message.contains("mock failure"), "{error}");
        assert!(error.message.contains(note), "{error}");
        server.commits.one();
        assert_eq!(server.queries.take().len(), queries, "{error}");
    }
}

/// Spanner reports a missing table as an invalid query, so the driver looks for its columns before
/// it says `NotFound`. A role without access to the table can't see its columns either, so other
/// errors keep their status.
#[test]
fn only_an_invalid_query_can_mean_a_missing_table() {
    use tonic::Code::{InvalidArgument, PermissionDenied};
    for (code, lookup_works, expected) in [
        (InvalidArgument, true, Status::NotFound),
        (InvalidArgument, false, Status::InvalidArguments),
        (PermissionDenied, true, Status::Unauthorized),
    ] {
        let server = serve(Script {
            query: Box::new(move |_, request| {
                if lookup_works && request.sql.contains("INFORMATION_SCHEMA") {
                    let mut none = metadata(request);
                    none.values.clear();
                    return Ok(stream([Ok(none)]));
                }
                Err(tonic::Status::new(code, "mock failure"))
            }),
            ..Default::default()
        });
        let schema = server.connect().get_table_schema(None, Some("s"), "t");
        let error = schema.unwrap_err();
        assert_eq!(error.status, expected, "{error}");
        let missing = error.message.contains("table `s`.`t` not found");
        assert_eq!(missing, expected == Status::NotFound, "{error}");
    }
}

/// `BatchWrite` applies rows independently and answers for each. The error keeps the status and
/// details of the first failure, and counts the rows written before and after it.
#[test]
fn a_failed_batch_write_counts_the_rows_it_wrote() {
    use tonic::Code::{AlreadyExists, PermissionDenied};
    for (code, expected) in [
        (AlreadyExists, Status::Integrity),
        (PermissionDenied, Status::Unauthorized),
    ] {
        let server = serve(Script {
            batch_write: Box::new(move |_, _| {
                let info = ErrorInfo {
                    reason: "MOCK".into(),
                };
                let mut failed = written([1]);
                let info = ("ErrorInfo", info.encode_to_vec());
                failed.status = Some(status(code, "mock failure", info));
                Ok(stream([written([0]), failed, written([2])].map(Ok)))
            }),
            ..Default::default()
        });
        let mut ingest = append(&mut server.connect(), numbered(3));
        configure(&mut ingest, &[(OPTION_INGEST_BATCH_WRITE, "true")]);
        let error = ingest.execute_update().unwrap_err();
        assert_eq!(error.status, expected, "{error}");
        assert_eq!(error.vendor_code, code as i32, "{error}");
        assert!(error.message.contains("mock failure"), "{error}");
        let count = "2 row(s) from this bulk ingest were already committed";
        assert!(error.message.contains(count), "{error}");
        assert_eq!(detail(&error, "google.rpc.errorinfo")["reason"], "MOCK");
        // Whether the table exists says nothing about these errors, so the only query is the check
        // before the write.
        server.queries.one();
    }
}

/// An interrupted `BatchWrite` may have written more rows than it confirmed.
#[test]
fn an_interrupted_batch_write_counts_the_confirmed_rows() {
    let server = serve(Script {
        batch_write: Box::new(|_, _| Ok(silent_after([Ok(written([0, 1]))]))),
        ..Default::default()
    });
    let mut ingest = append(&mut server.connect(), numbered(3));
    configure(&mut ingest, &[(OPTION_INGEST_BATCH_WRITE, "true")]);
    // On a busy machine the first deadlines can end before the confirmation arrives.
    let error = ["0.1", "1", "10"].into_iter().find_map(|deadline| {
        configure(&mut ingest, &[(OPTION_RPC_TIMEOUT_UPDATE, deadline)]);
        ingest.bind(numbered(3)).unwrap();
        let error = ingest.execute_update().unwrap_err();
        assert_eq!(error.status, Status::Timeout, "{error}");
        let count = "2 row(s) from this bulk ingest were already committed";
        error.message.contains(count).then_some(error)
    });
    let error = error.expect("the error must count the confirmed rows");
    assert!(error.message.contains("outcome is unknown"), "{error}");
}

/// A result is complete or fails, whether its connection ends between two messages or inside one.
/// The client resumes it on a new connection if it has attempts left.
#[test]
fn a_broken_connection_never_shortens_a_result() {
    let server = serve(Script {
        query: Box::new(|_, request| {
            let row = |value: String| {
                Ok(v1::PartialResultSet {
                    values: vec![value.into()],
                    ..Default::default()
                })
            };
            if !request.resume_token.is_empty() {
                return Ok(stream([row("v2".into())]));
            }
            // Without a resume token, the client must drop this row when it resumes the result.
            let large = row("x".repeat(300_000));
            Ok(silent_after([Ok(text(request, ["v1"])), large]))
        }),
        ..Default::default()
    });
    for (limit, fault) in [
        (u64::MAX, Fault::Reset),
        (u64::MAX, Fault::Close),
        (100_000, Fault::None),
    ] {
        let proxy = Proxy::start(&server, limit);
        let mut connection = proxy.connect();
        configure(&mut connection, &FAST_RETRIES);
        let mut select = |attempts: &str| {
            let mut statement = prepare(&mut connection, SELECT);
            configure(
                &mut statement,
                &[
                    (OPTION_ROWS_PER_BATCH, "1"),
                    (OPTION_RETRY_MAX_ATTEMPTS, attempts),
                ],
            );
            let mut reader = statement.execute().unwrap();
            assert_eq!(values(reader.by_ref().take(1)), ["v1"]);
            reader
        };

        let mut reader = select("1");
        proxy.set(fault);
        let (rows, error) = read_to_error(&mut reader);
        assert_eq!((rows, error.status), (0, Status::IO), "{error}");
        proxy.set(Fault::None);

        let reader = select("1000000");
        let rest = proxy.heal_during(fault, || values(reader));
        assert_eq!(rest, ["v2"]);
    }
}

/// A commit on a broken connection is retried until it reaches Spanner or the update timeout ends
/// it, which keeps the DML for another commit.
#[test]
fn a_commit_outlasts_a_broken_connection() {
    let server = serve(Script::default());
    let proxy = Proxy::start(&server, u64::MAX);
    let mut connection = proxy.connect();
    configure(&mut connection, &FAST_RETRIES);
    set_autocommit(&mut connection, false);
    assert_eq!(update(&mut connection, INSERT), None);

    configure(&mut connection, &[(OPTION_RPC_TIMEOUT_UPDATE, "0.1")]);
    proxy.set(Fault::Reset);
    let error = connection.commit().unwrap_err();
    assert_eq!(error.status, Status::Timeout, "{error}");
    configure(&mut connection, &[(OPTION_RPC_TIMEOUT_UPDATE, "")]);
    proxy
        .heal_during(Fault::Reset, || connection.commit())
        .unwrap();
    assert_eq!(server.batch_dml.one().statements.len(), 1);
    server.commits.one();
}
