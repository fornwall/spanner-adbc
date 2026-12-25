use super::*;
use crate::driver::tests::{database, get, set};
use adbc_core::constants::ADBC_OPTION_URI;
use adbc_core::error::Status;

const PATH: &str = "projects/p/instances/i/databases/d";

fn options(database: &SpannerDatabase) -> [Option<String>; URI_QUERY_OPTIONS.len()] {
    URI_QUERY_OPTIONS.map(|option| get(database, option).ok())
}

#[test]
fn a_uri_sets_the_database_and_options() {
    let domain_scoped = "projects/example.com:p/instances/i/databases/d";
    for (uri, path, carried) in [
        ("spanner:///PATH", PATH, &[][..]),
        ("Spanner:///PATH", PATH, &[]),
        (
            "spanner:///projects/example.com%3Ap/instances/i/databases/d",
            domain_scoped,
            &[],
        ),
        (
            "spanner://emulator:9010/PATH",
            PATH,
            &[(OPTION_ENDPOINT, "emulator:9010")],
        ),
        (
            "spanner://emulator:9010/PATH?spanner.endpoint=http%3A%2F%2Fother:1",
            PATH,
            &[(OPTION_ENDPOINT, "http://other:1")],
        ),
        (
            "spanner:///PATH?&spanner%2Eemulator=true&spanner.auth.quota_project=billing&",
            PATH,
            &[(OPTION_EMULATOR, "true"), (OPTION_QUOTA_PROJECT, "billing")],
        ),
        // A plus is a space only in form encoding, which URIs don't use.
        (
            "spanner:///PATH?spanner.auth.keyfile=/a+b%20c",
            PATH,
            &[(OPTION_KEYFILE, "/a+b c")],
        ),
    ] {
        let uri = uri.replace("PATH", PATH);
        let db = database(&[(ADBC_OPTION_URI, &uri)]);
        assert_eq!(db.database.as_deref(), Some(path));
        assert_eq!(options(&db), options(&database(carried)), "{uri}");
        assert_eq!(get(&db, ADBC_OPTION_URI).unwrap(), uri);
    }
}

#[test]
fn a_uri_changes_only_what_it_carries() {
    let uri = format!("spanner:///{PATH}?spanner.emulator=false");
    let db = database(&[
        (OPTION_ENDPOINT, "http://kept:9010"),
        (OPTION_EMULATOR, "true"),
        (ADBC_OPTION_URI, &uri),
    ]);
    assert_eq!(get(&db, OPTION_ENDPOINT).unwrap(), "http://kept:9010");
    assert_eq!(get(&db, OPTION_EMULATOR).unwrap(), "false");
}

/// The error of a refused URI quotes no credential that it carries.
#[test]
fn a_refused_uri_says_why_and_changes_nothing() {
    let path = "database path must be projects/<project>/instances/";
    let encoding = "malformed percent-encoding";
    let mut db = database(&[(OPTION_ENDPOINT, "http://kept:9010")]);
    let before = format!("{db:?}");
    for (uri, reason) in [
        // What users paste from other tools gets the accepted form back.
        ("PATH?spanner.auth.access_token=SECRET", URI_FORM),
        ("spanner:PATH", URI_FORM),
        ("spanner:/PATH?spanner.auth.access_token=SECRET", URI_FORM),
        ("cloudspanner:///PATH", URI_FORM),
        ("jdbc:cloudspanner:/PATH;autoConfigEmulator=true", URI_FORM),
        ("spanner+spanner:///PATH", URI_FORM),
        ("postgres://user:SECRET@localhost/d", URI_FORM),
        ("spanner://PATH", "use `spanner:///projects/...`"),
        ("spanner:///", path),
        ("spanner:///SECRET", path),
        ("spanner:///projects/p", path),
        ("spanner:///projects//instances/i/databases/d", path),
        ("spanner:///databases/d/instances/i/projects/p", path),
        ("spanner:///PATH/", path),
        ("spanner:///PATH%2F", path),
        ("spanner:///PATH\n", path),
        ("spanner:///PATH%0A", path),
        ("spanner:///PATH%", encoding),
        ("spanner:///PATH#SECRET", "must not carry a #fragment"),
        ("spanner://user:SECRET@localhost:9010/PATH", "userinfo"),
        (
            "spanner:///PATH?spanner.auth.access_token=SECRET",
            r#""spanner.auth.access_token" contains a secret"#,
        ),
        (
            "spanner:///PATH?spanner.auth.keyfile_json=SECRET",
            r#""spanner.auth.keyfile_json" contains a secret"#,
        ),
        (
            "spanner:///PATH?spanner.databoost=true",
            r#"unknown connection URI query parameter "spanner.databoost"; supported parameters: "#,
        ),
        ("spanner:///PATH?uri=x", r#"query parameter "uri""#),
        (
            "spanner:///PATH?spanner.auth.access_token%=SECRET",
            encoding,
        ),
        ("spanner:///PATH?spanner.auth.keyfile=SECRET%", encoding),
        ("spanner:///PATH?spanner.auth.keyfile=SECRET%1", encoding),
        ("spanner:///PATH?spanner.auth.keyfile=SECRET%G1", encoding),
        ("spanner:///PATH?spanner.auth.keyfile=SECRET%+5", encoding),
        (
            "spanner:///PATH?spanner.auth.keyfile=SECRET%FF",
            "percent-decodes to invalid UTF-8",
        ),
        (
            "spanner://other:1/PATH?spanner.auth.keyfile=/key.json&spanner.emulator=maybe",
            r#"option spanner.emulator expects the string "true" or "false", got "maybe""#,
        ),
    ] {
        let uri = uri.replace("PATH", PATH);
        let error = set(&mut db, ADBC_OPTION_URI, uri.as_str()).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{uri}");
        let message = error.message;
        assert!(message.contains(reason), "{uri}: {message}");
        assert!(!message.contains("SECRET"), "{message}");
        assert_eq!(format!("{db:?}"), before, "{uri}");
    }
}
