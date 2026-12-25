use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use ::tonic;
use ::tonic::Code;
use ::tonic::codegen::{BoxFuture, Service};
use ::tonic::transport::server::TcpIncoming;
use adbc_core::error::Status;
use google_cloud_gax::backoff_policy::BackoffPolicy;

use super::wire::WireStatus;
use super::*;
use crate::driver::credentials::CredentialChoice;
use crate::driver::tests::database;
use crate::{OPTION_ACCESS_TOKEN, OPTION_QUOTA_PROJECT};

const DATABASE: &str = "projects/p/instances/i/databases/d";
const OPERATION: &str = "projects/p/instances/i/databases/d/operations/ddl-test";
const DDL: &str = "CREATE TABLE t (id INT64) PRIMARY KEY (id)";
const POLL_INTERVAL: Duration = Duration::from_millis(5);

/// How the server answers a request.
#[derive(Clone)]
enum Answer {
    Grpc(tonic::Result<WireOperation>),
    /// A web page with this HTTP status, as from a proxy.
    Http(u16),
    /// The stream is reset, as by a lost connection.
    Reset,
    /// Nothing comes back, as from a silent network.
    Silence,
}

fn operation(done: bool, error: Option<WireStatus>) -> Answer {
    let name = OPERATION.into();
    Answer::Grpc(Ok(WireOperation { name, done, error }))
}

fn running() -> Answer {
    operation(false, None)
}

fn done() -> Answer {
    operation(true, None)
}

fn failed(code: Code) -> Answer {
    Answer::Grpc(Err(tonic::Status::new(code, "mock failure")))
}

struct Request {
    path: String,
    metadata: tonic::metadata::MetadataMap,
    /// Both requests start with a string, so a `GetOperation` has its operation as `database`.
    message: WireUpdateDatabaseDdl,
}

struct State {
    /// The last one repeats.
    answers: VecDeque<Answer>,
    requests: Vec<Request>,
}

#[derive(Clone)]
struct Mock<const POLLING: bool>(Arc<Mutex<State>>);

impl<const POLLING: bool> tonic::server::NamedService for Mock<POLLING> {
    const NAME: &'static str = if POLLING {
        "google.longrunning.Operations"
    } else {
        "google.spanner.admin.database.v1.DatabaseAdmin"
    };
}

impl<const POLLING: bool> Service<http::Request<tonic::body::Body>> for Mock<POLLING> {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move {
            let answer = {
                let answers = &mut state.lock().unwrap().answers;
                match answers.len() {
                    1 => answers[0].clone(),
                    _ => answers.pop_front().unwrap(),
                }
            };
            let path = request.uri().path().to_owned();
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            let response = grpc.unary(Unary(&state, path, &answer), request).await;
            match answer {
                Answer::Grpc(_) => Ok(response),
                Answer::Http(status) => Ok(http::Response::builder()
                    .status(status)
                    .header("content-type", "text/html")
                    .body(tonic::body::Body::empty())
                    .unwrap()),
                Answer::Reset => panic!("the server task's panic resets the stream"),
                Answer::Silence => std::future::pending().await,
            }
        })
    }
}

/// Logs a request and encodes its answer.
struct Unary<'a>(&'a Mutex<State>, String, &'a Answer);

impl tonic::server::UnaryService<WireUpdateDatabaseDdl> for Unary<'_> {
    type Response = WireOperation;
    type Future = std::future::Ready<tonic::Result<tonic::Response<WireOperation>>>;

    fn call(&mut self, request: tonic::Request<WireUpdateDatabaseDdl>) -> Self::Future {
        let (metadata, _, message) = request.into_parts();
        self.0.lock().unwrap().requests.push(Request {
            path: std::mem::take(&mut self.1),
            metadata,
            message,
        });
        std::future::ready(match self.2 {
            Answer::Grpc(answer) => answer.clone().map(tonic::Response::new),
            _ => Err(tonic::Status::internal("replaced by the caller")),
        })
    }
}

/// Brief pauses for ten attempts. A throttler would need more, and gets one that's too long.
#[derive(Debug, Default)]
struct TenPauses(AtomicUsize);

impl BackoffPolicy for TenPauses {
    fn on_failure(&self, _: &RetryState) -> Duration {
        match self.0.fetch_add(1, Ordering::Relaxed) {
            0..10 => Duration::from_millis(1),
            _ => Duration::MAX,
        }
    }
}

/// An error comes with whether the change may still be applied.
type Outcome = std::result::Result<(), (adbc_core::error::Error, bool)>;

/// Run a schema change that gets `answers` to its submission and polls.
fn run(poll_timeout: Duration, answers: impl Into<VecDeque<Answer>>) -> (Outcome, Vec<Request>) {
    let database = database(&[
        (OPTION_ACCESS_TOKEN, "token"),
        (OPTION_QUOTA_PROJECT, "billing"),
    ]);
    let credentials = database.build_credentials(CredentialChoice::AccessToken, None);
    let state = Arc::new(Mutex::new(State {
        answers: answers.into(),
        requests: Vec::new(),
    }));
    database.runtime.block_on(async {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
        let endpoint = format!("http://{}", incoming.local_addr().unwrap());
        let mut admin = DatabaseAdmin::new(Some(endpoint), credentials.unwrap());
        admin.first_poll_interval = POLL_INTERVAL;
        admin.poll_timeout = poll_timeout;
        admin.config.backoff_policy = Some(Arc::new(TenPauses::default()));
        let server = tonic::transport::Server::builder()
            .add_service(Mock::<false>(state.clone()))
            .add_service(Mock::<true>(state.clone()))
            .serve_with_incoming(incoming);
        let mut unsettled = false;
        let result = tokio::select! {
            result = admin.update_ddl(DATABASE, vec![DDL.to_owned()], &mut unsettled) => result,
            stopped = server => panic!("the server stopped: {stopped:?}"),
            () = tokio::time::sleep(Duration::from_secs(60)) => panic!("the change never ended"),
        };
        let requests = std::mem::take(&mut state.lock().unwrap().requests);
        (result.map_err(|error| (error, unsettled)), requests)
    })
}

#[test]
fn a_schema_change_is_submitted_and_polled_until_it_is_done() {
    let (result, requests) = run(POLL_TIMEOUT, [running(), running(), done()]);
    result.unwrap();
    assert_eq!(requests[0].message.statements, [DDL]);
    let submission = "/google.spanner.admin.database.v1.DatabaseAdmin/UpdateDatabaseDdl";
    let poll = "/google.longrunning.Operations/GetOperation";
    let poll = (poll, "name", OPERATION);
    let expected = [(submission, "database", DATABASE), poll, poll];
    assert_eq!(requests.len(), expected.len());
    for (request, (path, field, resource)) in requests.iter().zip(expected) {
        assert_eq!(request.path, path);
        assert_eq!(request.message.database, resource);
        let routing = format!("{field}={}", resource.replace('/', "%2F"));
        for (header, value) in [
            ("x-goog-request-params", &*routing),
            ("x-goog-user-project", "billing"),
            ("authorization", "Bearer token"),
        ] {
            assert_eq!(request.metadata.get(header).unwrap(), value);
        }
        assert!(request.metadata.contains_key("x-goog-api-client"));
    }
}

#[test]
fn a_failed_schema_change_reports_its_status() {
    let error = WireStatus {
        code: Code::Unavailable as i32,
        message: "schema change failed".into(),
        details: vec![prost_types::Any {
            type_url: "type.googleapis.com/google.rpc.RetryInfo".into(),
            value: vec![0x0a, 0x02, 0x08, 0x01], // retry_delay { seconds: 1 }
        }],
    };
    let (result, requests) = run(POLL_TIMEOUT, [running(), operation(true, Some(error))]);
    let (error, unsettled) = result.unwrap_err();
    assert!(!unsettled);
    let message = "Spanner error: UNAVAILABLE: schema change failed";
    assert_eq!((error.status, &*error.message), (Status::IO, message));
    assert_eq!(error.vendor_code, Code::Unavailable as i32);
    let (key, value) = &error.details.unwrap()[0];
    assert_eq!(key, "google.rpc.retryinfo");
    let value = String::from_utf8_lossy(value);
    assert!(value.contains(r#""retryDelay":"1s""#), "{value}");
    assert_eq!(requests.len(), 2);
}

/// Spanner refuses the repeated submission, since the first one arrived. The wait outlasts a poll
/// that fails then too.
#[test]
fn a_lost_submission_is_repeated_and_its_operation_waited_on() {
    for first_poll in [running(), failed(Code::Unavailable)] {
        let refused = failed(Code::AlreadyExists);
        let answers = [Answer::Reset, refused, first_poll, done()];
        let (result, requests) = run(POLL_TIMEOUT, answers);
        result.unwrap();
        let id = &requests[0].message.operation_id;
        assert_eq!(requests[1].message.operation_id, *id);
        let operation = format!("{DATABASE}/operations/{id}");
        let polled = requests[2..].iter().map(|poll| &poll.message.database);
        assert_eq!(polled.collect::<Vec<_>>(), [&operation; 2]);
    }
}

/// A refusal is final, but a submission that failed in another way may have arrived. Refusing a
/// poll leaves open how the change ends.
#[test]
fn a_failed_change_may_still_be_applied_unless_its_submission_was_refused() {
    use Code::{AlreadyExists, NotFound, PermissionDenied, Unavailable, Unknown};
    // An object that exists already, so there is no operation with the ID.
    let exists = vec![failed(AlreadyExists), failed(NotFound)];
    let refused_poll = vec![running(), failed(PermissionDenied)];
    for (answers, status, sent, may_be_applied) in [
        (exists, Status::Integrity, 2, false),
        (vec![failed(Unknown)], Status::Unknown, 1, true),
        (vec![failed(Unavailable)], Status::IO, 10, true),
        (refused_poll, Status::Unauthorized, 2, true),
        (vec![Answer::Http(401)], Status::IO, 1, false),
        (vec![Answer::Http(403)], Status::IO, 1, false),
        (vec![Answer::Http(404)], Status::IO, 1, false),
        (vec![running(), Answer::Http(401)], Status::IO, 2, true),
        (vec![running(), Answer::Http(403)], Status::IO, 2, true),
        (vec![running(), Answer::Http(404)], Status::IO, 2, true),
    ] {
        let (result, requests) = run(POLL_TIMEOUT, answers);
        let (error, unsettled) = result.unwrap_err();
        assert_eq!(error.status, status, "{error}");
        assert_eq!((requests.len(), unsettled), (sent, may_be_applied));
    }
}

/// None of these failures says anything about the change, nor makes the driver poll sooner.
#[test]
fn failing_requests_are_repeated() {
    let started = Instant::now();
    let answers = [
        Answer::Http(500),
        running(),
        Answer::Reset,
        failed(Code::Unavailable),
        failed(Code::DeadlineExceeded),
        failed(Code::ResourceExhausted),
        Answer::Http(502),
        Answer::Http(503),
        done(),
    ];
    let count = answers.len();
    let (result, requests) = run(POLL_TIMEOUT, answers);
    result.unwrap();
    assert_eq!(requests.len(), count);
    let next = |pause: &Duration| Some(next_poll_interval(*pause));
    let pauses = |first| std::iter::successors(Some(first), next);
    let paused = pauses(POLL_INTERVAL).take(count - 2).sum::<Duration>();
    assert!(started.elapsed() >= paused);

    let schedule = pauses(FIRST_POLL_INTERVAL).map(|pause| pause.as_millis());
    let expected = [500, 600, 720, 864, 1036, 1244, 1492, 1791, 2000, 2000];
    assert!(schedule.take(10).eq(expected));
}

/// A submission may take longer: the emulator only answers once it applied the change.
#[test]
fn only_polls_have_a_deadline() {
    run(Duration::ZERO, [done()]).0.unwrap();
    // A loaded machine may miss the deadline of the second poll as well.
    let answers = [running(), Answer::Silence, done()];
    let (result, requests) = run(Duration::from_millis(200), answers);
    result.unwrap();
    assert!(requests.len() >= 3);
}

/// A schema change that is still running is waited on for as long as it takes.
#[test]
fn failing_polls_end_the_wait_after_a_day() {
    use google_cloud_gax::error::rpc;

    let status = rpc::Status::default().set_code(rpc::Code::Unavailable);
    let unavailable = || Error::service(status.clone());
    assert!(poll_again(unavailable(), FAILING_POLLS_LIMIT - Duration::from_secs(60)).is_ok());
    assert!(poll_again(unavailable(), FAILING_POLLS_LIMIT).is_err());
}
