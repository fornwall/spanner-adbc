use super::*;
use crate::mock_server::{MockServer, emulator_database};
use adbc_core::error::Status;
use adbc_core::{Connection, Statement};
use spanner_grpc_mock::MockSpanner;
use spanner_grpc_mock::google::spanner::v1;
use std::sync::atomic::{AtomicUsize, Ordering};

const URI: &str = "spanner:///projects/p/instances/i/databases/d";

pub(super) fn new_database() -> SpannerDatabase {
    SpannerDatabase::new(new_runtime().unwrap())
}

pub(super) fn database_with_path() -> SpannerDatabase {
    let mut db = new_database();
    db.database = Some("projects/p/instances/i/databases/d".into());
    db
}

pub(super) fn set(db: &mut SpannerDatabase, key: &str, value: &str) {
    db.set_option(key.into(), value.into()).unwrap();
}

pub(super) fn get(db: &SpannerDatabase, key: &str) -> Result<String> {
    db.get_option_string(key.into())
}

/// Blocking on a current-thread runtime's own thread panics, and Tokio catches a task's panic, so
/// the application can go on to connect correctly.
#[test]
fn a_panic_while_connecting_leaves_the_database_usable() {
    let server = MockServer::serve(MockSpanner::new());
    let mut database = emulator_database(&server.endpoint);
    let outer = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let panicked = outer.block_on(async {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| database.new_connection()))
    });
    assert!(panicked.is_err());
    database.new_connection().unwrap();
    database
        .set_option(OptionDatabase::Uri, crate::mock_server::DATABASE_URI.into())
        .unwrap();
}

#[test]
fn omni_options_validate_before_connecting() {
    let mut db = new_database();
    let key = || OptionDatabase::Other(OPTION_INSTANCE_TYPE.into());
    assert_eq!(db.get_option_string(key()).unwrap(), "cloud");
    set(
        &mut db,
        ADBC_OPTION_URI,
        "spanner:///projects/default/instances/default/databases/test?spanner.instance_type=omni",
    );
    assert_eq!(db.get_option_string(key()).unwrap(), "omni");
    let error = db.connect(Instant::now()).unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(
        error
            .message
            .contains("requires an explicit spanner.endpoint")
    );
    for invalid in ["", "Omni", "other"] {
        assert_eq!(
            db.set_option(key(), invalid.into()).unwrap_err().status,
            Status::InvalidArguments
        );
        assert_eq!(db.get_option_string(key()).unwrap(), "omni");
    }
    set(&mut db, OPTION_ENDPOINT, "http://localhost:15000");
    set(&mut db, OPTION_EMULATOR, "true");
    assert!(
        db.connect(Instant::now())
            .unwrap_err()
            .message
            .contains("cannot be combined")
    );
}

/// Credentials show only whether they are set, and the client stack only whether it is built;
/// tests/mock_spanner.rs covers a built stack.
#[test]
fn debug_redacts_credential_fields() {
    let db = new_database();
    let rendered = format!("{db:?}");
    for absent in ["keyfile: None", "access_token: None", "connected: None"] {
        assert!(rendered.contains(absent), "{rendered}");
    }

    let mut db = database_with_path();
    db.keyfile = Some("/etc/secret/key.json".into());
    db.keyfile_json = Some(r#"{"private_key":"SUPER-SECRET-PRIVATE-KEY"}"#.into());
    db.access_token = Some("ya29.LIVE-BEARER-TOKEN".into());
    db.quota_project = Some("my-billing-project".into());
    let rendered = format!("{db:?}");
    for secret in [
        "SUPER-SECRET-PRIVATE-KEY",
        "ya29.LIVE-BEARER-TOKEN",
        "/etc/secret/key.json",
    ] {
        assert!(!rendered.contains(secret), "{rendered}");
    }
    for field in ["keyfile", "keyfile_json", "access_token"] {
        assert!(
            rendered.contains(&format!(r#"{field}: Some("<redacted>")"#)),
            "{rendered}"
        );
    }
    // A project ID is not a secret.
    for shown in [
        "projects/p/instances/i/databases/d",
        r#"quota_project: Some("my-billing-project")"#,
    ] {
        assert!(rendered.contains(shown), "{rendered}");
    }

    // `connect_shared` holds this lock while it connects.
    let connecting = db.connected.lock().unwrap();
    let rendered = format!("{db:?}");
    assert!(
        rendered.contains(r#"connected: Some("<connecting>")"#),
        "{rendered}"
    );
    drop(connecting);

    // Driver managers share databases across threads.
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<SpannerDatabase>();
}

#[test]
fn connecting_without_a_uri_names_the_accepted_form() {
    let db = new_database();
    let error = db.connect(Instant::now()).unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(error.message.contains(URI_FORM), "{}", error.message);
}

#[test]
fn a_non_string_uri_is_rejected() {
    let mut db = new_database();
    let error = db
        .set_option(OptionDatabase::Uri, OptionValue::Int(42))
        .unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
}

#[test]
fn the_uri_option_can_be_spelled_as_an_other_key() {
    let mut db = new_database();
    let key = || OptionDatabase::Other("uri".into());
    db.set_option(key(), URI.into()).unwrap();
    assert_eq!(db.get_option_string(key()).unwrap(), URI);
}

#[test]
fn keyfile_path_round_trips_but_inline_json_is_write_only() {
    let mut db = new_database();
    set(&mut db, OPTION_KEYFILE, "/path/to/key.json");
    let secret_json = r#"{"type":"service_account","private_key":"SUPER-SECRET-PRIVATE-KEY"}"#;
    db.set_option(
        OptionDatabase::Other(OPTION_KEYFILE_JSON.into()),
        OptionValue::String(secret_json.into()),
    )
    .unwrap();
    assert_eq!(get(&db, OPTION_KEYFILE).unwrap(), "/path/to/key.json");
    let error = get(&db, OPTION_KEYFILE_JSON).unwrap_err();
    assert_eq!(error.status, Status::NotFound);
    assert!(error.message.contains("write-only"), "{}", error.message);
    assert!(
        !error.message.contains("SUPER-SECRET-PRIVATE-KEY"),
        "keyfile_json leaked through get_option: {}",
        error.message
    );
    // Only reading it back is refused.
    assert_eq!(db.keyfile_json.as_deref(), Some(secret_json));
}

#[test]
fn unknown_database_option_is_not_implemented() {
    // ADBC distinguishes unknown options (NotImplemented) from invalid values.
    let mut db = new_database();
    let error = db
        .set_option(
            OptionDatabase::Other("this_option_does_not_exist".into()),
            OptionValue::String("x".into()),
        )
        .unwrap_err();
    assert_eq!(error.status, Status::NotImplemented);

    for key in [OptionDatabase::Username, OptionDatabase::Password] {
        let name = key.as_ref().to_owned();
        let error = db.set_option(key, "secret".into()).unwrap_err();
        assert_eq!(error.status, Status::NotImplemented, "{name}");
        for needle in [&name, "Application Default Credentials", OPTION_KEYFILE] {
            assert!(error.message.contains(needle), "{}", error.message);
        }
        assert!(!error.message.contains("secret"), "{}", error.message);
    }
}

/// Databases run on their driver's runtime. `src/ffi/database/tests.rs` checks that the C ABI
/// uses one driver per process.
#[test]
fn every_database_a_driver_creates_shares_the_drivers_runtime() {
    let mut driver = SpannerDriver::try_new().unwrap();
    let first = driver.new_database().unwrap();
    let second = driver
        .new_database_with_opts([(OptionDatabase::Uri, URI.into())])
        .unwrap();

    assert!(
        Arc::ptr_eq(&first.runtime, &second.runtime),
        "two databases from one driver must share its runtime"
    );
    assert!(Arc::ptr_eq(&driver.runtime, &first.runtime));

    // Separate drivers have separate runtimes, so the checks above are meaningful.
    let other = SpannerDriver::try_new().unwrap();
    assert!(!Arc::ptr_eq(&driver.runtime, &other.runtime));

    // After a fork, the child's new databases need a new runtime.
    driver.runtime = crate::runtime::tests::forked_runtime();
    let child = driver.new_database().unwrap();
    assert!(!child.runtime.forked());
    assert!(Arc::ptr_eq(&driver.runtime, &child.runtime));
}

#[test]
fn ensure_scheme_adds_http_only_without_a_scheme() {
    assert_eq!(ensure_scheme(" localhost:9010 "), "http://localhost:9010");
    assert_eq!(ensure_scheme("http://host:1"), "http://host:1");
    assert_eq!(ensure_scheme("[::1]:9010"), "http://[::1]:9010");
    assert_eq!(ensure_scheme("HTTPS://host:1"), "HTTPS://host:1");
    assert_eq!(ensure_scheme(""), "");
}

/// Dialing `""` would fail with `Internal`.
#[test]
fn a_blank_endpoint_unsets_it() {
    let mut db = new_database();
    set(&mut db, ADBC_OPTION_URI, URI);
    let key = || OptionDatabase::Other(OPTION_ENDPOINT.into());
    db.set_option(key(), "http://127.0.0.1:1".into()).unwrap();
    for blank in ["", "  "] {
        db.set_option(key(), blank.into()).unwrap();
        assert_eq!(
            db.get_option_string(key()).unwrap_err().status,
            Status::NotFound
        );
        let target = db.resolve_target(Some("localhost:9010")).unwrap();
        assert_eq!(target.endpoint.as_deref(), Some("http://localhost:9010"));
        assert!(target.emulator);
        assert_eq!(db.resolve_target(None).unwrap().endpoint, None);
    }
}

/// The client refuses a blank variable, so report it before fetching credentials.
#[test]
fn a_blank_emulator_host_is_rejected() {
    let mut db = new_database();
    set(&mut db, ADBC_OPTION_URI, URI);
    for blank in ["", "  ", "/"] {
        let error = db.resolve_target(Some(blank)).unwrap_err();
        assert_eq!(error.status, Status::InvalidState);
        assert!(
            error
                .message
                .contains("SPANNER_EMULATOR_HOST is set but blank"),
            "{}",
            error.message
        );
    }
}

#[test]
fn emulator_mode_without_an_endpoint_is_rejected() {
    let mut db = new_database();
    set(
        &mut db,
        ADBC_OPTION_URI,
        "spanner:///projects/p/instances/i/databases/d?spanner.emulator=true",
    );
    let error = db.resolve_target(None).unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(
        error.message.contains("needs an endpoint"),
        "{}",
        error.message
    );

    let target = db.resolve_target(Some("localhost:9010")).unwrap();
    assert_eq!(target.endpoint.as_deref(), Some("http://localhost:9010"));
    set(&mut db, OPTION_ENDPOINT, "localhost:9010");
    assert!(db.resolve_target(None).unwrap().emulator);
}

/// `0` disables the deadline, so a connect that fails by itself still reports its own error.
#[test]
fn a_disabled_connect_timeout_still_reports_credential_errors() {
    let mut db = database_with_path();
    db.connect_timeout_secs = Some(0.0);
    db.keyfile_json = Some("not json".into());
    let error = db.connect_with(None, Instant::now()).unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments, "{}", error.message);
    assert!(
        error.message.contains("invalid credential JSON"),
        "{}",
        error.message
    );
}

fn connect_timeout_key() -> OptionDatabase {
    OptionDatabase::Other(OPTION_RPC_TIMEOUT_CONNECT.into())
}

#[test]
fn connect_timeout_option_round_trips() {
    let mut db = new_database();
    let not_found = |db: &SpannerDatabase| {
        db.get_option_string(connect_timeout_key())
            .unwrap_err()
            .status
    };
    assert_eq!(not_found(&db), Status::NotFound);
    assert_eq!(db.connect_timeout(), Some(DEFAULT_CONNECT_TIMEOUT));

    db.set_option(connect_timeout_key(), " 2.5 ".into())
        .unwrap();
    assert_eq!(db.get_option_string(connect_timeout_key()).unwrap(), "2.5");
    assert_eq!(db.get_option_double(connect_timeout_key()).unwrap(), 2.5);
    assert_eq!(db.connect_timeout(), Some(Duration::from_millis(2500)));

    db.set_option(connect_timeout_key(), OptionValue::Int(0))
        .unwrap();
    assert_eq!(db.get_option_string(connect_timeout_key()).unwrap(), "0");
    assert_eq!(db.connect_timeout(), None, "0 disables the deadline");

    db.set_option(connect_timeout_key(), OptionValue::Double(7.0))
        .unwrap();
    assert_eq!(db.get_option_int(connect_timeout_key()).unwrap(), 7);
    for invalid in ["-1", "abc", "inf", "NaN", "1e300"] {
        let error = db
            .set_option(connect_timeout_key(), invalid.into())
            .unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{invalid}");
    }
    assert_eq!(
        db.get_option_string(connect_timeout_key()).unwrap(),
        "7",
        "a rejected value keeps the previous one"
    );

    db.set_option(connect_timeout_key(), "".into()).unwrap();
    assert_eq!(not_found(&db), Status::NotFound);
    assert_eq!(db.connect_timeout(), Some(DEFAULT_CONNECT_TIMEOUT));
}

/// The client retries a refused connection without limit, and a listener that accepts but never
/// answers stalls the session RPC. The connect timeout ends both.
#[test]
fn connecting_to_a_closed_port_or_a_silent_listener_times_out() {
    crate::mock_server::assert_no_emulator_host();
    // Nothing listens on port 1. A port that was just closed could go to another test's server.
    let closed = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    for address in [closed, silent.local_addr().unwrap()] {
        let mut db = new_database();
        set(
            &mut db,
            ADBC_OPTION_URI,
            &format!(
                "spanner://{address}/projects/p/instances/i/databases/d?spanner.emulator=true"
            ),
        );
        db.connect_timeout_secs = Some(0.25);
        // On another thread, so that a connect without a deadline fails instead of hanging.
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let start = std::time::Instant::now();
            let error = db.new_connection().unwrap_err();
            let _ = sender.send((error, start.elapsed()));
        });
        let (error, elapsed) = receiver
            .recv_timeout(Duration::from_secs(60))
            .expect("connecting must end at the connect timeout");
        assert_eq!(error.status, Status::Timeout, "{}", error.message);
        for needle in [
            &format!("http://{address}"),
            "projects/p/instances/i/databases/d",
            OPTION_RPC_TIMEOUT_CONNECT,
        ] {
            assert!(error.message.contains(needle), "{}", error.message);
        }
        assert!(
            !error.message.contains("SPANNER_EMULATOR_HOST"),
            "the endpoint was explicit: {}",
            error.message
        );
        assert!(elapsed >= Duration::from_millis(250), "{elapsed:?}");
    }
}

/// The client sends every request to `SPANNER_EMULATOR_HOST` when it is set, so the admin client
/// must resolve to the same host.
#[test]
fn the_emulator_host_replaces_a_configured_endpoint() {
    let mut db = new_database();
    set(&mut db, ADBC_OPTION_URI, URI);
    set(&mut db, OPTION_ENDPOINT, "https://spanner.example.com");
    let target = db.resolve_target(Some(" emulator:9010/ ")).unwrap();
    assert_eq!(target.endpoint.as_deref(), Some("http://emulator:9010"));
    assert!(target.endpoint_from_env);
    assert!(target.emulator);
    assert_eq!(
        db.resolve_target(None).unwrap().endpoint.as_deref(),
        Some("https://spanner.example.com")
    );

    set(&mut db, OPTION_ENDPOINT, "http://localhost:15000");
    set(&mut db, OPTION_INSTANCE_TYPE, "omni");
    let target = db.resolve_target(Some("emulator:9010")).unwrap();
    assert_eq!(target.endpoint.as_deref(), Some("http://emulator:9010"));
    assert!(target.emulator);
}

/// How the first client stack a [`BreakableServer`] saw stops working. Later stacks work unless a
/// variant says otherwise.
#[derive(Clone, Copy, Debug)]
pub(super) enum Breakage {
    SessionLost,
    TokenRefused,
    /// Queries are accepted but never answered, as when the network drops a connection silently.
    Silent,
    /// The session is lost, and no new one is granted.
    AccessRevoked,
    /// The account may not run queries, whichever stack sends them.
    QueriesDenied,
}

/// Answers every query with a row until it breaks. Each client stack creates one session.
pub(super) struct BreakableServer {
    server: MockServer,
    breakage: Arc<Mutex<Option<Breakage>>>,
    sessions: Arc<AtomicUsize>,
    queries: Arc<AtomicUsize>,
}

impl BreakableServer {
    pub(super) fn start() -> Self {
        let breakage = Arc::new(Mutex::new(None));
        let sessions = Arc::new(AtomicUsize::new(0));
        let queries = Arc::new(AtomicUsize::new(0));
        let mut mock = MockSpanner::new();
        let (broken, created) = (breakage.clone(), sessions.clone());
        mock.expect_create_session().returning(move |request| {
            if let Some(Breakage::AccessRevoked) = *broken.lock().unwrap() {
                return Err(tonic::Status::permission_denied("access was revoked"));
            }
            let number = created.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(tonic::Response::new(v1::Session {
                name: format!("{}/sessions/{number}", request.into_inner().database),
                multiplexed: true,
                ..Default::default()
            }))
        });
        let (broken, asked) = (breakage.clone(), queries.clone());
        let unanswered = Mutex::new(Vec::new());
        mock.expect_execute_streaming_sql()
            .returning(move |request| {
                asked.fetch_add(1, Ordering::SeqCst);
                let (answer, response) = tokio::sync::mpsc::channel(1);
                let on_first_stack = request.get_ref().session.ends_with("/sessions/1");
                match *broken.lock().unwrap() {
                    Some(Breakage::SessionLost | Breakage::AccessRevoked) if on_first_stack => {
                        return Err(tonic::Status::not_found("Session not found"));
                    }
                    Some(Breakage::TokenRefused) if on_first_stack => {
                        return Err(tonic::Status::unauthenticated("the token was revoked"));
                    }
                    Some(Breakage::Silent) if on_first_stack => {
                        unanswered.lock().unwrap().push(answer);
                    }
                    Some(Breakage::QueriesDenied) => {
                        return Err(tonic::Status::permission_denied("queries are not allowed"));
                    }
                    _ => answer.try_send(Ok(one_row())).unwrap(),
                }
                Ok(tonic::Response::new(response))
            });
        Self {
            server: MockServer::serve(mock),
            breakage,
            sessions,
            queries,
        }
    }

    pub(super) fn endpoint(&self) -> &str {
        &self.server.endpoint
    }

    /// Break the first client stack, and backdate its last check so that the next connection
    /// makes another.
    pub(super) fn break_clients(&self, database: &SpannerDatabase, breakage: Breakage) {
        *self.breakage.lock().unwrap() = Some(breakage);
        backdate_check(database);
    }
}

fn backdate_check(database: &SpannerDatabase) {
    database.connected.lock().unwrap().as_mut().unwrap().0 -= CHECK_INTERVAL;
}

fn one_row() -> v1::PartialResultSet {
    let column = v1::struct_type::Field {
        r#type: Some(v1::Type {
            code: v1::TypeCode::Int64 as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    v1::PartialResultSet {
        metadata: Some(v1::ResultSetMetadata {
            row_type: Some(v1::StructType {
                fields: vec![column],
            }),
            ..Default::default()
        }),
        values: vec![prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue("1".into())),
        }],
        last: true,
        ..Default::default()
    }
}

pub(super) fn query(connection: &mut SpannerConnection) -> Result<()> {
    let mut statement = connection.new_statement()?;
    // Ends a query that is never answered.
    statement.set_option(crate::OPTION_RPC_TIMEOUT_QUERY.into(), "10".into())?;
    statement.set_sql_query("SELECT 1")?;
    let rows: usize = statement.execute()?.map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(rows, 1);
    Ok(())
}

/// A client stack that stopped working stays broken, so a new connection must not reuse it.
#[test]
fn a_new_connection_replaces_clients_that_stopped_working() {
    for breakage in [Breakage::SessionLost, Breakage::Silent] {
        let server = BreakableServer::start();
        let mut database = emulator_database(server.endpoint());
        let mut open = database.new_connection().unwrap();
        query(&mut open).unwrap();
        // The check may take half of this, and never finishes on a silent server.
        database.connect_timeout_secs = Some(4.0);
        server.break_clients(&database, breakage);
        let mut fresh = database.new_connection().unwrap();
        query(&mut fresh).unwrap_or_else(|e| panic!("{breakage:?}: {e}"));
        assert_eq!(server.sessions.load(Ordering::SeqCst), 2, "{breakage:?}");
        if let Breakage::SessionLost = breakage {
            assert_eq!(query(&mut open).unwrap_err().status, Status::NotFound);
        }
    }
}

/// Clients that can't be replaced fail the connection with the reason, and the next one tries
/// again.
#[test]
fn a_failed_replacement_reports_its_own_error() {
    let server = BreakableServer::start();
    let database = emulator_database(server.endpoint());
    database.new_connection().unwrap();
    server.break_clients(&database, Breakage::AccessRevoked);
    for _ in 0..2 {
        let error = database.new_connection().unwrap_err();
        assert_eq!(error.status, Status::Unauthorized, "{}", error.message);
    }
    *server.breakage.lock().unwrap() = None;
    query(&mut database.new_connection().unwrap()).unwrap();
}

/// Only an idle client stack is checked, and connections opened together share that check.
#[test]
fn working_clients_are_kept_after_one_check() {
    let server = BreakableServer::start();
    let database = emulator_database(server.endpoint());
    let open_together = || {
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| database.new_connection().unwrap());
            }
        });
        let count = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
        (count(&server.sessions), count(&server.queries))
    };
    assert_eq!(open_together(), (1, 0));
    backdate_check(&database);
    assert_eq!(open_together(), (1, 1));
    server.break_clients(&database, Breakage::QueriesDenied);
    assert_eq!(open_together(), (1, 2));
}
