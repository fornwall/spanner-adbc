use super::*;
use crate::mock_server::{
    DATABASE_URI, MockServer, Script, answer, emulator_database, serve, silent_after,
};
use adbc_core::{Connection, Statement};
use std::sync::LazyLock;

/// A database with `options`, set in order. The tests that don't connect share a runtime.
pub(super) fn database(options: &[(&str, &str)]) -> SpannerDatabase {
    static RUNTIME: LazyLock<SharedRuntime> = LazyLock::new(|| new_runtime().unwrap());
    let mut database = SpannerDatabase::new(RUNTIME.clone());
    for (option, value) in options {
        set(&mut database, option, *value).unwrap();
    }
    database
}

pub(super) fn set(
    database: &mut SpannerDatabase,
    option: &str,
    value: impl Into<OptionValue>,
) -> Result<()> {
    database.set_option(option.into(), value.into())
}

pub(super) fn get(database: &SpannerDatabase, option: &str) -> Result<String> {
    database.get_option_string(option.into())
}

/// Templated profiles pass a blank value for what they don't configure.
#[test]
fn options_read_back_until_a_blank_value_unsets_them() {
    // Each option with a value, its stored form and what resets it.
    let table = [
        (OPTION_ENDPOINT, "localhost:9010", "localhost:9010", " "),
        (OPTION_EMULATOR, "true", "true", "false"),
        (OPTION_INSTANCE_TYPE, "omni", "omni", "cloud"),
        (OPTION_KEYFILE, "/key.json", "/key.json", ""),
        (OPTION_IMPERSONATE_TARGET_PRINCIPAL, "a@b", "a@b", ""),
        (OPTION_IMPERSONATE_DELEGATES, "a, b,,", "a,b", ""),
        (OPTION_IMPERSONATE_SCOPES, " c ,d", "c,d", ""),
        (OPTION_IMPERSONATE_LIFETIME, " 900 ", "900", " "),
        (OPTION_QUOTA_PROJECT, "billing", "billing", ""),
        (OPTION_RPC_TIMEOUT_CONNECT, " 2.50 ", "2.5", " "),
    ];
    assert_eq!(table.map(|(option, ..)| option), URI_QUERY_OPTIONS);
    for (option, value, stored, reset) in table {
        let default = get(&database(&[]), option).map_err(|e| e.status);
        let expected = match reset.trim() {
            "" => Err(Status::NotFound),
            default => Ok(default.to_owned()),
        };
        assert_eq!(default, expected, "{option}");
        let uri = format!("{DATABASE_URI}?{option}={value}");
        for options in [(option, value), (ADBC_OPTION_URI, &uri)] {
            let mut db = database(&[options]);
            assert_eq!(get(&db, option).unwrap(), stored);
            set(&mut db, option, reset).unwrap();
            assert_eq!(get(&db, option).map_err(|e| e.status), default, "{option}");
        }
    }
}

#[test]
fn invalid_option_values_are_refused() {
    let seconds = "expects a non-negative integer number of seconds";
    let range = "must be between 1 and 43200 seconds";
    let unused = "authenticates with Application Default Credentials unless spanner.auth.keyfile";
    macro_rules! check {
        ($($status:ident { $($option:expr, $value:expr => $reason:expr;)+ })+) => {$($({
            let mut db = database(&[(OPTION_IMPERSONATE_LIFETIME, "900")]);
            let error = set(&mut db, $option, $value).unwrap_err();
            assert_eq!(error.status, Status::$status, "{}", error.message);
            for needle in [$option, $reason] {
                assert!(error.message.contains(needle), "{}", error.message);
            }
            assert_eq!(get(&db, OPTION_IMPERSONATE_LIFETIME).unwrap(), "900");
        })+)+};
    }
    check! {
        InvalidArguments {
            ADBC_OPTION_URI, 42 => "expects a string, got the integer 42";
            OPTION_EMULATOR, "yes" => r#"expects the string "true" or "false", got "yes""#;
            OPTION_INSTANCE_TYPE, "Omni" => r#"expects "cloud" or "omni", got "Omni""#;
            OPTION_INSTANCE_TYPE, "" => r#"expects "cloud" or "omni", got """#;
            OPTION_IMPERSONATE_LIFETIME, "1.5" => seconds;
            OPTION_IMPERSONATE_LIFETIME, -1 => seconds;
            OPTION_IMPERSONATE_LIFETIME, 0 => range;
            OPTION_IMPERSONATE_LIFETIME, "43201" => range;
            OPTION_RPC_TIMEOUT_CONNECT, "-1" => "a finite, non-negative number of seconds";
        }
        NotImplemented {
            ADBC_OPTION_USERNAME, "name" => unused;
            ADBC_OPTION_PASSWORD, "secret" => unused;
            "spanner.other", "value" => "unsupported Spanner database option";
        }
    }
    let mut db = database(&[]);
    for seconds in [1, 43200] {
        set(&mut db, OPTION_IMPERSONATE_LIFETIME, seconds).unwrap();
    }
}

#[test]
fn secrets_are_not_shown() {
    let db = database(&[
        (OPTION_KEYFILE, "/SECRET.json"),
        (OPTION_KEYFILE_JSON, "SECRET"),
        (OPTION_ACCESS_TOKEN, "SECRET"),
        (OPTION_QUOTA_PROJECT, "billing"),
    ]);
    for option in URI_SECRET_OPTIONS {
        let error = get(&db, option).unwrap_err();
        assert_eq!(error.status, Status::NotFound);
        assert!(error.message.contains("write-only"), "{}", error.message);
        assert!(!error.message.contains("SECRET"), "{}", error.message);
    }
    // `connect_shared` holds this lock while it connects.
    let _connecting = db.connected.lock().unwrap();
    let debug = format!("{db:?}");
    assert!(!debug.contains("SECRET"), "{debug}");
    for shown in [
        r#"keyfile: Some("<redacted>")"#,
        r#"keyfile_json: Some("<redacted>")"#,
        r#"access_token: Some("<redacted>")"#,
        r#"quota_project: Some("billing")"#,
        r#"connected: Some("<connecting>")"#,
    ] {
        assert!(debug.contains(shown), "{debug}");
    }
}

/// The client sends every request to `SPANNER_EMULATOR_HOST` when it is set, so schema changes
/// must go there too.
#[test]
fn the_emulator_host_replaces_the_endpoint() {
    let cloud = (OPTION_ENDPOINT, "https://spanner.example.com");
    let bare = (OPTION_ENDPOINT, " localhost:15000 ");
    let emulator = (OPTION_EMULATOR, "true");
    let omni = (OPTION_INSTANCE_TYPE, "omni");
    let host = Some(" emulator:9010/ ");
    let on_host = Ok((Some("http://emulator:9010"), true));
    let blank = Err("SPANNER_EMULATOR_HOST is set but blank");
    for (options, emulator_host, expected) in [
        (&[][..], None, Ok((None, false))),
        (&[cloud], None, Ok((Some(cloud.1), false))),
        (&[bare], None, Ok((Some("http://localhost:15000"), false))),
        (
            &[bare, emulator],
            None,
            Ok((Some("http://localhost:15000"), true)),
        ),
        (&[], host, on_host),
        (&[cloud], host, on_host),
        (&[bare, omni], host, on_host),
        (&[emulator], host, on_host),
        (&[], Some(""), blank),
        (&[], Some(" "), blank),
        (&[], Some("/"), blank),
        (&[emulator], None, Err("needs an endpoint")),
        (&[omni], None, Err("requires an explicit spanner.endpoint")),
        (&[bare, omni, emulator], None, Err("cannot be combined")),
    ] {
        let db = database(&[&[(ADBC_OPTION_URI, DATABASE_URI)], options].concat());
        match db.resolve_target(emulator_host) {
            Ok(target) => {
                assert_eq!(Ok((target.endpoint.as_deref(), target.emulator)), expected);
            }
            Err(error) => {
                assert_eq!(error.status, Status::InvalidState);
                let reason = expected.expect_err(&error.message);
                assert!(error.message.contains(reason), "{}", error.message);
            }
        }
    }
    let error = database(&[]).resolve_target(None).unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(error.message.contains(URI_FORM), "{}", error.message);
}

/// Databases run on their driver's runtime. `src/ffi/database/tests.rs` checks that the C ABI
/// uses one driver per process.
#[test]
fn the_databases_of_a_driver_share_its_runtime_until_a_fork() {
    let mut driver = SpannerDriver::try_new().unwrap();
    let databases = [(); 2].map(|()| driver.new_database().unwrap());
    for database in databases {
        assert!(Arc::ptr_eq(&driver.runtime, &database.runtime));
    }
    driver.runtime = crate::runtime::tests::forked_runtime();
    let child = driver.new_database().unwrap();
    assert!(!child.runtime.forked());
    assert!(Arc::ptr_eq(&driver.runtime, &child.runtime));
}

/// The client retries a refused connection without limit, and a listener that accepts but never
/// answers stalls the session RPC. The connect timeout ends both and names the target.
#[test]
fn connecting_to_a_closed_port_or_a_silent_listener_times_out() {
    crate::mock_server::assert_no_emulator_host();
    // Nothing listens on port 1. A port that was just closed could go to another test's server.
    const CLOSED: &str = "127.0.0.1:1";
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let silent = &listener.local_addr().unwrap().to_string();
    let overridden = "(from SPANNER_EMULATOR_HOST, which overrides spanner.endpoint) ";
    for (endpoint, emulator_host, address, source) in [
        (silent.as_str(), None, silent.as_str(), ""),
        (CLOSED, None, CLOSED, ""),
        ("", Some(CLOSED), CLOSED, "(from SPANNER_EMULATOR_HOST) "),
        ("localhost:9010", Some(CLOSED), CLOSED, overridden),
    ] {
        let db = database(&[
            (ADBC_OPTION_URI, DATABASE_URI),
            (OPTION_ENDPOINT, endpoint),
            (OPTION_RPC_TIMEOUT_CONNECT, "60.25"),
        ]);
        // Checking old clients may have used most of the time.
        let started = Instant::now() - Duration::from_secs(60);
        // On another thread, so that a connect without a deadline fails instead of hanging.
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = sender.send(db.connect_with(emulator_host, started));
        });
        let error = receiver
            .recv_timeout(Duration::from_secs(40))
            .expect("connecting must end at the connect timeout")
            .unwrap_err();
        assert_eq!(error.status, Status::Timeout, "{}", error.message);
        let expected = format!(
            "connecting to projects/p/instances/i/databases/d at http://{address} {source}timed \
             out after 60.25s ({OPTION_RPC_TIMEOUT_CONNECT}); "
        );
        assert!(error.message.starts_with(&expected), "{}", error.message);
        assert!(started.elapsed() >= Duration::from_millis(60_250));
    }
    let default = Some(DEFAULT_CONNECT_TIMEOUT);
    for (value, timeout) in [("", default), ("0", None)] {
        let db = database(&[(OPTION_RPC_TIMEOUT_CONNECT, value)]);
        assert_eq!(db.connect_timeout(), timeout);
    }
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

/// A server whose clients work until they break. Each client stack creates one session.
pub(super) struct BreakableServer {
    pub(super) server: MockServer,
    breakage: Arc<Mutex<Option<Breakage>>>,
}

impl BreakableServer {
    pub(super) fn start() -> Self {
        use Breakage::{AccessRevoked, QueriesDenied, SessionLost, Silent, TokenRefused};
        let breakage = Arc::<Mutex<Option<Breakage>>>::default();
        let (for_sessions, for_queries) = (breakage.clone(), breakage.clone());
        let mut works = Script::default();
        let server = serve(Script {
            session: Box::new(
                move |earlier, request| match *for_sessions.lock().unwrap() {
                    Some(AccessRevoked) => Err(tonic::Status::permission_denied("mock failure")),
                    _ => (works.session)(earlier, request),
                },
            ),
            query: Box::new(move |_, request| {
                let first_stack = request.session.ends_with("/0");
                match *for_queries.lock().unwrap() {
                    Some(SessionLost | AccessRevoked) if first_stack => {
                        Err(tonic::Status::not_found("Session not found"))
                    }
                    Some(TokenRefused) if first_stack => {
                        Err(tonic::Status::unauthenticated("mock failure"))
                    }
                    Some(Silent) if first_stack => Ok(silent_after([])),
                    Some(QueriesDenied) => Err(tonic::Status::permission_denied("mock failure")),
                    _ => Ok(answer(request)),
                }
            }),
            ..Default::default()
        });
        Self { server, breakage }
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

pub(super) fn query(connection: &mut SpannerConnection) -> Result<()> {
    let mut statement = connection.new_statement()?;
    // Ends a query that is never answered.
    statement.set_option(crate::OPTION_RPC_TIMEOUT_QUERY.into(), "10".into())?;
    statement.set_sql_query("SELECT 1")?;
    statement.execute_update().map(drop)
}

/// A client stack that stopped working stays broken, so a new connection must not reuse it.
#[test]
fn a_new_connection_replaces_clients_that_stopped_working() {
    for breakage in [Breakage::SessionLost, Breakage::Silent] {
        let server = BreakableServer::start();
        let mut database = emulator_database(&server.server.endpoint);
        let mut open = database.new_connection().unwrap();
        query(&mut open).unwrap();
        // The check may take half of this, and never finishes on a silent server.
        database.connect_timeout_secs = Some(2.0);
        server.break_clients(&database, breakage);
        let mut fresh = database.new_connection().unwrap();
        query(&mut fresh).unwrap_or_else(|e| panic!("{breakage:?}: {e}"));
        assert_eq!(server.server.sessions.take().len(), 2, "{breakage:?}");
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
    let database = emulator_database(&server.server.endpoint);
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
    let database = emulator_database(&server.server.endpoint);
    let open_together = || {
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| database.new_connection().unwrap());
            }
        });
        let (sessions, queries) = (&server.server.sessions, &server.server.queries);
        (sessions.take().len(), queries.take().len())
    };
    assert_eq!(open_together(), (1, 0));
    backdate_check(&database);
    assert_eq!(open_together(), (0, 1));
    server.break_clients(&database, Breakage::QueriesDenied);
    assert_eq!(open_together(), (0, 1));
}
