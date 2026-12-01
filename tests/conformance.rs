//! The conformance set of SpelaionDB's plugin protocol, run against this plugin's own program
//! (ADR-042), through requests (protocol 1.1, ADR-056): it starts, speaks the protocol's version,
//! opens sessions, returns results in the order the contract says, fails without hanging, obeys a
//! cancel while a request waits (a long poll of `_changes`) and ends when its input closes. What
//! CouchDB's answers look like is `tests/couchdb.rs`.
//!
//! It needs CouchDB (`ci/services.sh`, `SPELAION_TEST_COUCHDB=127.0.0.1:19984`). Without the
//! variable it is skipped, which does not count as tested.

use serde_json::{Value, json};
use spelaion_plugin_host::conformance::{RequestTarget, assert_conforms_requests};

mod common;

#[tokio::test]
async fn the_plugin_conforms() {
    let Some((host, port)) = common::server() else {
        return;
    };
    let admin = common::admin().await.unwrap();
    common::fresh_database(admin.as_ref(), "spelaion_conformance").await;
    common::ok(
        admin.as_ref(),
        "PUT",
        "/spelaion_conformance/one",
        json!({"n": 1}),
    )
    .await;
    let target = RequestTarget {
        program: common::PROGRAM.into(),
        engine: "couchdb".into(),
        params: common::params(&host, port, common::ADMIN, common::PASSWORD),
        one_row: common::request("GET", "/spelaion_conformance/one", json!({}), Value::Null),
        refused: common::request(
            "POST",
            "/spelaion_conformance/_find",
            json!({}),
            json!({"selector": {"n": {"$notAnOperator": 1}}}),
        ),
        // A long poll waits for a change that never comes, for a minute.
        slow: Some(common::request(
            "GET",
            "/spelaion_conformance/_changes",
            json!({"feed": "longpoll", "since": "now", "timeout": "60000"}),
            Value::Null,
        )),
    };
    assert_conforms_requests(&target).await;
}

/// `plugin.toml` is what SpelaionDB's pin says of this plugin: it must be what the program
/// says of itself. The program says it without a server.
#[tokio::test]
async fn the_manifest_is_what_the_program_says() {
    let manifest = include_str!("../plugin.toml");
    let value = |key: &str| -> String {
        manifest
            .lines()
            .find_map(|line| line.strip_prefix(&format!("{key} = ")))
            .unwrap_or_else(|| panic!("plugin.toml has no `{key}`"))
            .trim()
            .to_string()
    };
    let plugin = spelaion_plugin_host::Plugin::new(common::PROGRAM);
    let info = plugin.describe().await.expect("the program starts");

    assert_eq!(value("protocol"), format!("\"{}\"", info.protocol));
    let engines: Vec<String> = info.engines.iter().map(|e| format!("\"{e}\"")).collect();
    assert_eq!(value("engines"), format!("[{}]", engines.join(", ")));
    assert_eq!(info.plugin.name, env!("CARGO_PKG_NAME"));
    assert_eq!(info.plugin.version, env!("CARGO_PKG_VERSION"));
    let min_app = value("min_app");
    let numbers = min_app.trim_matches('"').split('.').count();
    assert_eq!(numbers, 3, "min_app = {min_app}");
}
