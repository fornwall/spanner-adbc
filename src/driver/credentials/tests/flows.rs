//! Credentials that fetch or sign a token.

use super::*;
use std::io::{BufRead, BufReader, Read, Write};

const IMPERSONATION: &str = "/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken";

/// Stands in for Google's token endpoints and logs the paths of the requests.
struct TokenServer {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
}

impl TokenServer {
    fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::<Mutex<Vec<String>>>::default();
        let log = requests.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = BufReader::new(stream.unwrap());
                let mut head = String::new();
                while !head.ends_with("\r\n\r\n") {
                    stream.read_line(&mut head).unwrap();
                }
                // The client may see a reset instead of the answer if part of its body is unread.
                let length = |line: &str| {
                    line.to_lowercase()
                        .strip_prefix("content-length: ")?
                        .parse()
                        .ok()
                };
                let length = head.lines().find_map(length).unwrap_or(0);
                stream.read_exact(&mut vec![0; length]).unwrap();
                let path = head.split(' ').nth(1).unwrap();
                let (status, body) = Self::answer(path);
                log.lock().unwrap().push(path.to_owned());
                let length = body.len();
                write!(
                    stream.get_mut(),
                    "HTTP/1.1 {status} \r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
                )
                .unwrap();
            }
        });
        Self { url, requests }
    }

    fn answer(path: &str) -> (u16, String) {
        let answer = match path {
            "/user" => json!({"access_token": "user", "expires_in": 3600, "token_type": "Bearer"}),
            "/subject" => json!({"id_token": "subject"}),
            "/external" => json!({
                "access_token": "external", "expires_in": 3600, "token_type": "Bearer",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            }),
            IMPERSONATION => {
                json!({"accessToken": "impersonated", "expireTime": "2200-01-01T00:00:00Z"})
            }
            _ => {
                let refusal = json!({"error": "invalid_grant", "error_description": "SECRET"});
                return (400, refusal.to_string());
            }
        };
        (200, answer.to_string())
    }

    fn user_json(&self, path: &str) -> Value {
        json!({
            "type": "authorized_user", "client_id": "id", "client_secret": "secret",
            "refresh_token": "token", "token_uri": format!("{}{path}", self.url),
            "quota_project_id": "json-project",
        })
    }
}

fn service_account_json() -> Value {
    // This generated fixture is not registered with any service account.
    json!({
        "type": "service_account", "project_id": "test-project",
        "private_key_id": "test-key", "private_key": include_str!("service-account-test-key.pem"),
        "client_email": "test@example.iam.gserviceaccount.com"
    })
}

/// The `authorization` and quota project that a connection with these options sends.
fn sent(options: &[(&str, &str)]) -> Result<(String, Option<String>)> {
    let db = database(options);
    let json = db.credentials_json()?;
    let choice = db.credential_choice(false, false);
    let headers = db.runtime.block_on(async {
        let credentials = db.build_credentials(choice, json)?;
        let headers = credentials.headers(Extensions::new()).await;
        headers.map_err(|e| crate::error::from_credentials(&e))
    })?;
    let CacheableResource::New { data, .. } = headers else {
        panic!("the first request needs headers");
    };
    assert!(data[AUTHORIZATION].is_sensitive());
    let text = |value: &HeaderValue| value.to_str().unwrap().to_owned();
    let quota_project = data.get(QUOTA_PROJECT_HEADER).map(text);
    Ok((text(&data[AUTHORIZATION]), quota_project))
}

/// The option's quota project replaces that of the credentials.
#[test]
fn every_kind_of_credentials_supplies_a_token_and_a_quota_project() {
    let check = |options: &[(&str, &str)], authorization: &str, quota_project| {
        let (sent_authorization, sent_quota_project) = sent(options).unwrap();
        let as_expected = sent_authorization.starts_with(authorization);
        assert!(as_expected, "{sent_authorization}");
        assert_eq!(sent_quota_project.as_deref(), quota_project);
        let billed = sent(&[options, &[QUOTA_PROJECT]].concat()).unwrap();
        assert_eq!(billed.1.as_deref(), Some("billing"));
    };
    let server = TokenServer::start();
    let url = &server.url;
    let user = server.user_json("/user");
    let external = json!({
        "type": "external_account", "audience": "audience",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": format!("{url}/external"), "quota_project_id": "json-project",
        "credential_source": {
            "url": format!("{url}/subject"),
            "format": {"type": "json", "subject_token_field_name": "id_token"},
        },
    });
    let impersonated = json!({
        "type": "impersonated_service_account", "source_credentials": user,
        "service_account_impersonation_url": format!("{url}{IMPERSONATION}"),
        "quota_project_id": "json-project",
    });
    for (json, authorization, quota_project) in [
        (user, "Bearer user", Some("json-project")),
        (external, "Bearer external", Some("json-project")),
        (impersonated, "Bearer impersonated", Some("json-project")),
        // A service account signs its own token.
        (service_account_json(), "Bearer ey", None),
    ] {
        // Inline JSON comes before a file.
        let options = [(OPTION_KEYFILE_JSON, &*json.to_string()), KEYFILE];
        check(&options, authorization, quota_project);
    }
    check(&[ACCESS_TOKEN], "Bearer ya29.token", None);
}

/// Parallel tests share the environment, so a child process runs this test again for each case.
#[test]
fn default_credentials_and_their_quota_project_come_from_the_environment() {
    const EXPECTED: &str = "SPANNER_ADBC_TEST_EXPECTED";
    if let Ok(expected) = std::env::var(EXPECTED) {
        let outcome = match sent(&[QUOTA_PROJECT]) {
            Ok((authorization, quota_project)) => {
                assert!(authorization.starts_with("Bearer ey"), "{authorization}");
                quota_project.unwrap()
            }
            Err(error) => {
                assert_eq!(error.status, Status::InvalidArguments);
                error.message
            }
        };
        assert!(outcome.contains(&expected), "{outcome}");
        return;
    }
    let key = format!("spanner-adbc-test-key-{}.json", std::process::id());
    let key = std::env::temp_dir().join(key);
    std::fs::write(&key, service_account_json().to_string()).unwrap();
    let key = key.to_str().unwrap();
    let from_file = sent(&[(OPTION_KEYFILE, key)]).unwrap();
    assert!(from_file.0.starts_with("Bearer ey"), "{}", from_file.0);
    for (key, quota_project, expected) in [
        (key, None, "billing"),
        (key, Some("environment"), "environment"),
        ("/no/such/key.json", None, "/no/such/key.json"),
    ] {
        let test = "driver::credentials::tests::flows::\
                    default_credentials_and_their_quota_project_come_from_the_environment";
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(EXPECTED, expected)
            .env("GOOGLE_APPLICATION_CREDENTIALS", key)
            .envs(quota_project.map(|project| ("GOOGLE_CLOUD_QUOTA_PROJECT", project)))
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stdout.contains("1 passed"), "{stdout}\n{stderr}");
    }
    std::fs::remove_file(key).unwrap();
}

#[test]
fn a_refused_token_fails_the_connection_without_showing_the_answer() {
    let server = TokenServer::start();
    let json = server.user_json("/refused").to_string();
    let db = database(&[URI, (OPTION_KEYFILE_JSON, &json)]);
    let error = db.connect_with(None, Instant::now()).unwrap_err();
    assert_eq!(error.status, Status::Unauthenticated, "{}", error.message);
    for absent in ["SECRET", "timed out"] {
        assert!(!error.message.contains(absent), "{}", error.message);
    }
    assert_eq!(*server.requests.lock().unwrap(), ["/refused"]);
}

/// The auth library stops refreshing a token after a permanent error, so only new credentials help.
#[test]
fn a_new_connection_replaces_a_refused_token() {
    let tokens = TokenServer::start();
    let json = tokens.user_json("/user").to_string();
    let server = BreakableServer::start();
    let endpoint = (OPTION_ENDPOINT, &*server.server.endpoint);
    let db = database(&[URI, endpoint, (OPTION_KEYFILE_JSON, &json)]);
    db.new_connection().unwrap();
    server.break_clients(&db, Breakage::TokenRefused);
    query(&mut db.new_connection().unwrap()).unwrap();
    assert_eq!(*tokens.requests.lock().unwrap(), ["/user", "/user"]);
}
