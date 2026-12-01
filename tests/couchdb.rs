//! CouchDB through this plugin's program, as SpelaionDB's core drives it: the explorer's
//! databases, design documents and views; a Mango query's documents as typed columns; view rows;
//! the server's errors as the request's errors; the user and password only in the header; a user
//! who is not an administrator browsing the database the connection names; and TLS verified
//! against the server's name.
//!
//! They need `SPELAION_TEST_COUCHDB=host:port` and, for TLS, `SPELAION_TEST_COUCHDB_TLS`
//! (`ci/services.sh` starts both: `SPELAION_TEST_COUCHDB=127.0.0.1:19984
//! SPELAION_TEST_COUCHDB_TLS=127.0.0.1:19484 cargo test`). Without them the tests are skipped,
//! which does not count as tested.

use std::path::PathBuf;

use serde_json::{Value, json};
use spelaion_driver_api::{ConnectParams, DriverError, ObjectKind, TlsMode};

mod common;

use common::{ok, request, run};

/// A database with two people, a design document with a view and a Mango index.
async fn people(connection: &dyn spelaion_driver_api::Connection, database: &str) {
    common::fresh_database(connection, database).await;
    ok(
        connection,
        "POST",
        &format!("/{database}/_bulk_docs"),
        json!({"docs": [
            {"_id": "alice", "name": "Alice", "age": 30, "admin": true, "tags": ["a"]},
            {"_id": "bob", "name": "Bob", "age": 41, "admin": false}
        ]}),
    )
    .await;
    ok(
        connection,
        "PUT",
        &format!("/{database}/_design/people"),
        json!({"views": {"by_name": {"map": "function (doc) { if (doc.name) emit(doc.name, doc.age); }"}}}),
    )
    .await;
    ok(
        connection,
        "POST",
        &format!("/{database}/_index"),
        json!({"index": {"fields": ["age"]}, "ddoc": "by_age", "type": "json"}),
    )
    .await;
}

#[tokio::test]
async fn the_explorer_lists_databases_design_documents_and_views() {
    let Some(admin) = common::admin().await else {
        return;
    };
    people(admin.as_ref(), "spelaion_explorer").await;
    assert!(
        admin
            .server_version()
            .await
            .unwrap()
            .starts_with("CouchDB 3."),
        "{}",
        admin.server_version().await.unwrap()
    );
    let schemas = admin.list_schemas().await.unwrap();
    assert!(
        schemas
            .iter()
            .any(|s| s.name == "spelaion_explorer" && !s.system),
        "{schemas:?}"
    );
    assert!(
        schemas.iter().any(|s| s.name == "_users" && s.system),
        "{schemas:?}"
    );
    let objects = admin.list_objects("spelaion_explorer").await.unwrap();
    let listed: Vec<(&str, Option<&str>)> = objects
        .iter()
        .map(|o| (o.name.as_str(), o.comment.as_deref()))
        .collect();
    assert_eq!(
        listed,
        [
            ("_all_docs", Some("documents")),
            ("_design/by_age", Some("Mango index")),
            ("_design/people", Some("design document")),
            ("_design/people/_view/by_name", Some("view")),
        ]
    );
    assert!(objects.iter().all(|o| o.kind == ObjectKind::Collection));
    // Two people and two design documents, as CouchDB counts them.
    assert_eq!(objects[0].estimated_rows, Some(4));
}

#[tokio::test]
async fn a_mango_query_types_its_columns_and_a_view_returns_its_rows() {
    let Some(admin) = common::admin().await else {
        return;
    };
    people(admin.as_ref(), "spelaion_queries").await;
    let found = ok(
        admin.as_ref(),
        "POST",
        "/spelaion_queries/_find",
        json!({"selector": {}, "limit": 200}),
    )
    .await;
    assert_eq!(found.rows(), 2);
    assert_eq!(
        &found.columns[..5],
        ["_id", "_rev", "name", "age", "admin"],
        "{:?}",
        found.columns
    );
    assert_eq!(found.columns.last().unwrap(), "…");
    assert_eq!(found.text(0, "_id").as_deref(), Some("alice"));
    assert_eq!(found.text(0, "age").as_deref(), Some("30"));
    assert_eq!(found.text(1, "admin").as_deref(), Some("false"));
    // Bob has no tags: a null cell, not a leftover.
    assert_eq!(found.text(1, "tags"), None);

    // A query no index serves says so.
    let unindexed = ok(
        admin.as_ref(),
        "POST",
        "/spelaion_queries/_find",
        json!({"selector": {"name": "Bob"}}),
    )
    .await;
    assert_eq!(unindexed.rows(), 1);
    assert!(
        unindexed.notices.iter().any(|n| n.contains("index")),
        "{:?}",
        unindexed.notices
    );

    let view = run(
        admin.as_ref(),
        request(
            "GET",
            "/spelaion_queries/_design/people/_view/by_name",
            json!({"limit": "200"}),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(view.columns, ["id", "key", "value", "…"]);
    assert_eq!(view.text(1, "key").as_deref(), Some("Bob"));
    assert_eq!(view.text(1, "value").as_deref(), Some("41"));

    let names = ok(admin.as_ref(), "GET", "/_all_dbs", Value::Null).await;
    assert_eq!(names.columns, ["value", "…"]);

    let document = ok(
        admin.as_ref(),
        "GET",
        "/spelaion_queries/alice",
        Value::Null,
    )
    .await;
    assert_eq!(document.rows(), 1);
    assert_eq!(document.text(0, "tags").as_deref(), Some("[\"a\"]"));

    let head = ok(
        admin.as_ref(),
        "HEAD",
        "/spelaion_queries/alice",
        Value::Null,
    )
    .await;
    assert_eq!(head.rows(), 1);
}

#[tokio::test]
async fn the_servers_error_is_the_requests_and_the_session_goes_on() {
    let Some(admin) = common::admin().await else {
        return;
    };
    let error = run(
        admin.as_ref(),
        request("GET", "/spelaion_no_such_database", json!({}), Value::Null),
    )
    .await
    .unwrap_err();
    match error {
        DriverError::Database { code, message, .. } => {
            assert_eq!(code.as_deref(), Some("not_found"));
            assert!(message.contains("404"), "{message}");
        }
        other => panic!("expected the server's error, got {other:?}"),
    }
    let error = run(
        admin.as_ref(),
        request(
            "POST",
            "/_users/_find",
            json!({}),
            json!({"selector": {"x": {"$notAnOperator": 1}}}),
        ),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, DriverError::Database { .. }), "{error:?}");
    let welcome = ok(admin.as_ref(), "GET", "/", Value::Null).await;
    assert_eq!(welcome.text(0, "couchdb").as_deref(), Some("Welcome"));
}

#[tokio::test]
async fn the_password_goes_only_in_the_header_and_a_wrong_one_is_refused() {
    let Some((host, port)) = common::server() else {
        return;
    };
    // A user of its own: CouchDB locks a user out after a few failed logins, and the
    // administrator must stay usable by the other tests and the runs after this one.
    let wrong = "not-the-password-0123";
    let error = common::connect(&common::params(&host, port, "spelaion_nobody", wrong))
        .await
        .map(|_| ())
        .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("refused the user or password"), "{text}");
    assert!(!text.contains(wrong), "{text}");

    let error = common::connect(&common::params(&host, port, "", common::PASSWORD))
        .await
        .map(|_| ())
        .unwrap_err();
    assert!(error.to_string().contains("give the user too"), "{error}");

    let mut with_options = common::params(&host, port, common::ADMIN, common::PASSWORD);
    with_options.options.insert("x".into(), "y".into());
    assert!(common::connect(&with_options).await.is_err());

    // Without a user, no header at all: the server answers as to anyone.
    let anonymous = common::connect(&common::params(&host, port, "", ""))
        .await
        .expect("an anonymous connection");
    let error = run(
        anonymous.as_ref(),
        request("GET", "/_all_dbs", json!({}), Value::Null),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("401"), "{error}");
}

/// A user who is not an administrator cannot list the server's databases: the connection's
/// database is the one the explorer shows.
#[tokio::test]
async fn a_member_browses_the_database_the_connection_names() {
    let Some((host, port)) = common::server() else {
        return;
    };
    let admin = common::admin().await.unwrap();
    people(admin.as_ref(), "spelaion_members").await;
    let user = "org.couchdb.user:spelaion_member";
    if let Ok(existing) = run(
        admin.as_ref(),
        request("GET", &format!("/_users/{user}"), json!({}), Value::Null),
    )
    .await
    {
        let rev = existing.text(0, "_rev").unwrap();
        run(
            admin.as_ref(),
            request(
                "DELETE",
                &format!("/_users/{user}"),
                json!({ "rev": rev }),
                Value::Null,
            ),
        )
        .await
        .expect("the member of an earlier run is deleted");
    }
    ok(
        admin.as_ref(),
        "PUT",
        &format!("/_users/{user}"),
        json!({"name": "spelaion_member", "password": "member-password", "roles": [], "type": "user"}),
    )
    .await;
    ok(
        admin.as_ref(),
        "PUT",
        "/spelaion_members/_security",
        json!({"admins": {"names": [], "roles": []}, "members": {"names": ["spelaion_member"], "roles": []}}),
    )
    .await;

    let mut params = common::params(&host, port, "spelaion_member", "member-password");
    params.database = "spelaion_members".into();
    let member = common::connect(&params).await.expect("the member connects");
    let schemas = member.list_schemas().await.unwrap();
    assert_eq!(
        schemas.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
        ["spelaion_members"]
    );
    let objects = member.list_objects("spelaion_members").await.unwrap();
    assert!(
        objects
            .iter()
            .any(|o| o.name == "_design/people/_view/by_name")
    );
    let found = ok(
        member.as_ref(),
        "POST",
        "/spelaion_members/_find",
        json!({"selector": {"name": "Alice"}}),
    )
    .await;
    assert_eq!(found.rows(), 1);

    // Without a database, listing the server's is the administrator's.
    params.database = String::new();
    let unnamed = common::connect(&params).await.unwrap();
    assert!(unnamed.list_schemas().await.is_err());

    // A database the member may not read does not open.
    params.database = "_users".into();
    assert!(common::connect(&params).await.is_err());
}

/// A database name with `/` (which CouchDB allows) is listed through the plugin's own encoded
/// paths.
#[tokio::test]
async fn a_database_whose_name_has_a_slash_is_listed() {
    let Some(admin) = common::admin().await else {
        return;
    };
    let schemas = admin.list_schemas().await.unwrap();
    let Some((host, port)) = common::server() else {
        return;
    };
    let mut params = common::params(&host, port, common::ADMIN, common::PASSWORD);
    params.database = "spelaion/slash".into();
    if !schemas.iter().any(|s| s.name == "spelaion/slash") {
        // Creating it needs `%2F`, which no request of the core can carry (its paths are
        // plain): the test writes that request to the socket itself.
        create_encoded(&host, port, "spelaion%2Fslash").await;
    }
    let connection = common::connect(&params).await.expect("connects to it");
    let objects = connection.list_objects("spelaion/slash").await.unwrap();
    assert_eq!(objects[0].name, "_all_docs");
}

/// `PUT /<name>` as the administrator, written straight to the socket.
async fn create_encoded(host: &str, port: u16, name: &str) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect((host, port)).await.unwrap();
    // spelaion:spelaion in base64.
    let request = format!(
        "PUT /{name} HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Basic c3BlbGFpb246c3BlbGFpb24=\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(
        answer.starts_with("HTTP/1.1 201") || answer.starts_with("HTTP/1.1 412"),
        "{answer}"
    );
}

/// TLS verified against the server's name, reached at the TLS front's address as through a
/// tunnel: the right name connects, another name does not.
#[tokio::test]
async fn tls_is_verified_against_the_servers_name() {
    let Some((host, port)) = common::address("SPELAION_TEST_COUCHDB_TLS") else {
        return;
    };
    let ca = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testing/keys/ca.crt");
    let params = |name: &str, tls: TlsMode| ConnectParams {
        host: name.into(),
        port,
        connect_addr: Some(format!("{host}:{port}").parse().unwrap()),
        tls,
        ca_certificate: Some(ca.clone()),
        ..common::params(name, port, common::ADMIN, common::PASSWORD)
    };
    let connection = common::connect(&params("couchdb.spelaion.test", TlsMode::VerifyFull))
        .await
        .expect("connecting over TLS");
    assert!(
        connection
            .server_version()
            .await
            .unwrap()
            .starts_with("CouchDB")
    );
    let error = common::connect(&params("elsewhere.spelaion.test", TlsMode::VerifyFull))
        .await
        .map(|_| ())
        .unwrap_err();
    assert!(error.to_string().contains("TLS"), "{error}");
    // Plain HTTP against the TLS port is not mistaken for CouchDB.
    assert!(
        common::connect(&params("couchdb.spelaion.test", TlsMode::Disable))
            .await
            .is_err()
    );
}
