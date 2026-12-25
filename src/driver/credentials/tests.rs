use super::*;
use crate::driver::tests::{BreakableServer, Breakage, database, query};
use crate::mock_server::{DATABASE_URI, error_before_timeout};
use crate::{
    OPTION_EMULATOR, OPTION_ENDPOINT, OPTION_IMPERSONATE_DELEGATES, OPTION_IMPERSONATE_LIFETIME,
    OPTION_IMPERSONATE_SCOPES, OPTION_INSTANCE_TYPE, OPTION_RPC_TIMEOUT_CONNECT,
};
use adbc_core::Database;
use adbc_core::constants::ADBC_OPTION_URI;
use google_cloud_gax::error::CredentialsError;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Instant;

mod flows;

const URI: (&str, &str) = (ADBC_OPTION_URI, DATABASE_URI);
const KEYFILE: (&str, &str) = (OPTION_KEYFILE, "/key.json");
const KEYFILE_JSON: (&str, &str) = (OPTION_KEYFILE_JSON, "{}");
const IMPERSONATE: (&str, &str) = (OPTION_IMPERSONATE_TARGET_PRINCIPAL, "target@example.com");
const ACCESS_TOKEN: (&str, &str) = (OPTION_ACCESS_TOKEN, "ya29.token");
const QUOTA_PROJECT: (&str, &str) = (OPTION_QUOTA_PROJECT, "billing");

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(result: Result<T>, needles: &[&str]) {
    let error = result.unwrap_err();
    assert_eq!(error.status, Status::InvalidState, "{}", error.message);
    for needle in needles {
        assert!(error.message.contains(needle), "{}", error.message);
    }
}

/// Without credentials in the options, only Cloud Spanner over TLS gets the environment's. They
/// would be exposed on a plaintext connection, and are none of an Omni server's business.
#[test]
fn credentials_follow_the_options_then_the_endpoint() {
    use CredentialChoice::{AccessToken, Adc, Anonymous, Impersonate, Keyfile};
    // Neither blank values nor impersonation options without a target choose anything.
    let inert = [
        (OPTION_KEYFILE, ""),
        (OPTION_KEYFILE_JSON, ""),
        (OPTION_IMPERSONATE_TARGET_PRINCIPAL, ""),
        (OPTION_ACCESS_TOKEN, ""),
        (OPTION_IMPERSONATE_DELEGATES, "delegate@example.com"),
        (OPTION_IMPERSONATE_SCOPES, "scope"),
        (OPTION_IMPERSONATE_LIFETIME, "900"),
    ];
    let plaintext = "a plaintext (non-https) endpoint";
    let omni = "Spanner Omni (`spanner.instance_type=omni`)";
    for (endpoint, instance_type, anonymous) in [
        ("", "cloud", None),
        ("https://spanner.example.com", "cloud", None),
        ("HTTPS://h:443", "cloud", None),
        ("http://10.0.0.5:9010", "cloud", Some(plaintext)),
        ("HTTP://10.0.0.5:9010", "cloud", Some(plaintext)),
        ("10.0.0.5:9010", "cloud", Some(plaintext)),
        // Every scheme but https is dialed without TLS.
        ("grpc://10.0.0.5:9010", "cloud", Some(plaintext)),
        ("omni:15000", "omni", Some(omni)),
        ("https://omni.internal", "omni", Some(omni)),
    ] {
        let target = [
            URI,
            (OPTION_ENDPOINT, endpoint),
            (OPTION_INSTANCE_TYPE, instance_type),
        ];
        let choose = |options: &[(&str, &str)]| {
            let db = database(&[&target[..], &inert, options].concat());
            let target = db.resolve_target(None)?;
            Ok(db.credential_choice(target.emulator, target.anonymous_default))
        };
        for (options, choice) in [
            (&[][..], anonymous.map_or(Adc, |_| Anonymous)),
            (&[KEYFILE], Keyfile),
            (&[KEYFILE_JSON], Keyfile),
            (&[IMPERSONATE], Impersonate),
            (&[IMPERSONATE, KEYFILE], Impersonate),
            (&[ACCESS_TOKEN], AccessToken),
        ] {
            assert_eq!(choose(options).unwrap(), choice, "{endpoint}");
            let billed = choose(&[options, &[QUOTA_PROJECT]].concat());
            match anonymous {
                Some(mode) if choice == Anonymous => {
                    assert_refused(billed, &[mode, "anonymously", OPTION_QUOTA_PROJECT]);
                }
                _ => assert_eq!(billed.unwrap(), choice, "{endpoint}"),
            }
        }
        for other in [KEYFILE, KEYFILE_JSON, IMPERSONATE] {
            let both = choose(&[ACCESS_TOKEN, other]);
            assert_refused(both, &[OPTION_ACCESS_TOKEN, other.0, "set only one"]);
        }
    }
}

/// A stray `SPANNER_EMULATOR_HOST` must not send traffic that has credentials configured,
/// unauthenticated, to another endpoint.
#[test]
fn emulator_mode_refuses_every_credential_option_and_a_quota_project() {
    let emulator = (OPTION_EMULATOR, "true");
    for option in [
        KEYFILE,
        KEYFILE_JSON,
        IMPERSONATE,
        ACCESS_TOKEN,
        QUOTA_PROJECT,
    ] {
        for (mode, emulator_host, cause) in [
            (emulator, None, "`spanner.emulator` option"),
            (
                (OPTION_EMULATOR, "false"),
                Some("localhost:9010"),
                "`SPANNER_EMULATOR_HOST` environment variable",
            ),
        ] {
            let db = database(&[URI, option, mode]);
            assert_refused(
                db.resolve_target(emulator_host),
                &["emulator mode", cause, option.0],
            );
        }
    }
}

/// What can't work fails the connection at once, without quoting the credential.
#[test]
fn unusable_credentials_are_refused_without_showing_them() {
    let source = |of_type| {
        let url = "http://localhost/v1/projects/-/serviceAccounts/a@b:generateAccessToken";
        json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": url,
            "source_credentials": {"type": of_type, "private_key": "SECRET"},
        })
        .to_string()
    };
    let typeless = "missing a string `type` field; expected one of service_account, ";
    let impersonated = "failed to build impersonated_service_account credentials: the credential";
    for (options, reason) in [
        (
            &[(OPTION_KEYFILE, "/no/such/key.json")][..],
            r#"failed to read keyfile "/no/such/key.json": "#,
        ),
        (
            &[(OPTION_KEYFILE_JSON, "{ SECRET")],
            "invalid credential JSON key: ",
        ),
        (
            &[(OPTION_KEYFILE_JSON, r#"{"private_key": "SECRET"}"#)],
            typeless,
        ),
        (&[(OPTION_KEYFILE_JSON, r#"{"type": 42}"#)], typeless),
        (
            &[(OPTION_KEYFILE_JSON, r#"{"type": "gdch_service_account"}"#)],
            r#"unsupported credential `type` "gdch_service_account"; expected one of "#,
        ),
        (
            &[(
                OPTION_KEYFILE_JSON,
                r#"{"type": "service_account", "private_key": "SECRET", "private_key_id": 42}"#,
            )],
            "failed to build service_account credentials: the credential JSON could not be parsed",
        ),
        (
            &[(OPTION_KEYFILE_JSON, &source("other"))],
            &format!("{impersonated} type is unknown or invalid"),
        ),
        (
            &[(OPTION_KEYFILE_JSON, &source("gdch_service_account"))],
            &format!("{impersonated} type is not supported for this use"),
        ),
        (
            &[(OPTION_ACCESS_TOKEN, "SECRET\n")],
            "the `spanner.auth.access_token` option contains characters",
        ),
        (
            &[
                (OPTION_QUOTA_PROJECT, "a\n"),
                (OPTION_ACCESS_TOKEN, "SECRET"),
            ],
            "the `spanner.auth.quota_project` option contains characters",
        ),
    ] {
        // `0` disables the timeout, not the errors.
        for timeout in ["", "0"] {
            let timeout = (OPTION_RPC_TIMEOUT_CONNECT, timeout);
            let db = database(&[&[URI, timeout], options].concat());
            let error = db.connect_with(None, Instant::now()).unwrap_err();
            assert_eq!(error.status, Status::InvalidArguments);
            assert!(error.message.contains(reason), "{}", error.message);
            assert!(!error.message.contains("SECRET"), "{}", error.message);
        }
    }
}

/// The quota project belongs to the impersonated credentials instead of their source. Their token
/// comes from Google's IAM API, so look at their `Debug` output.
#[test]
fn impersonation_uses_the_keyfile_as_its_source() {
    let user =
        r#"{"type": "authorized_user", "client_id": "", "client_secret": "", "refresh_token": ""}"#;
    let db = database(&[(OPTION_KEYFILE_JSON, user), IMPERSONATE, QUOTA_PROJECT]);
    let _runtime = db.runtime.enter();
    let json = db.credentials_json().unwrap();
    let credentials = db.build_credentials(CredentialChoice::Impersonate, json);
    let debug = format!("{:?}", credentials.unwrap());
    let (impersonated, source) = debug.split_once("source_credentials").unwrap();
    assert!(impersonated.contains(r#"quota_project_id: Some("billing")"#));
    assert!(source.contains("UserCredentials") && source.contains("quota_project_id: None"));
}

#[test]
fn impersonation_delegates_use_iam_resource_names() {
    let named = "projects/-/serviceAccounts/delegate@example.com";
    for delegate in ["delegate@example.com", named] {
        assert_eq!(delegate_resource_name(delegate), named);
    }
}

/// Fails as often as listed, transiently or not, then supplies no headers.
#[derive(Debug)]
struct Failing(Mutex<Vec<bool>>);

impl CredentialsProvider for Failing {
    async fn headers(
        &self,
        _: Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        let Some(transient) = self.0.lock().unwrap().pop() else {
            return Ok(CacheableResource::NotModified);
        };
        Err(CredentialsError::from_msg(transient, "body=SECRET"))
    }

    async fn universe_domain(&self) -> Option<String> {
        None
    }
}

/// A failure is kept only until it is resolved. Otherwise a connect that times out later would
/// blame the credentials.
#[test]
fn only_a_transient_token_failure_is_retried() {
    let first_token = |failures: &[bool]| {
        let credentials = Credentials::from(Failing(Mutex::new(failures.to_vec())));
        let mut failure = None;
        let runtime = &database(&[]).runtime;
        let result = runtime.block_on(first_token(&credentials, &mut failure));
        assert_eq!(failure, None);
        result
    };
    first_token(&[true]).unwrap();
    let error = first_token(&[false]).unwrap_err();
    assert_eq!(error.status, Status::Unauthenticated);
    assert!(!error.message.contains("SECRET"), "{}", error.message);
}

/// A token endpoint that refuses connections fails every fetch transiently. The client would only
/// report the connect timeout, so the error names the credentials and the cause instead.
#[test]
fn a_token_that_never_arrives_is_unauthenticated() {
    let json = json!({
        "type": "authorized_user",
        "client_id": "id",
        "client_secret": "SECRET",
        "refresh_token": "SECRET",
        "token_uri": "http://127.0.0.1:1/token",
    })
    .to_string();
    let error = error_before_timeout(|seconds| {
        let timeout = (OPTION_RPC_TIMEOUT_CONNECT, seconds);
        let db = database(&[URI, (OPTION_KEYFILE_JSON, &json), timeout]);
        db.connect_with(None, Instant::now()).unwrap_err()
    });
    assert_eq!(error.status, Status::Unauthenticated, "{}", error.message);
    for needle in [
        "timed out after",
        "the configured credentials supplied no access token",
        "refused",
    ] {
        assert!(error.message.contains(needle), "{}", error.message);
    }
    assert!(!error.message.contains("SECRET"), "{}", error.message);
}
