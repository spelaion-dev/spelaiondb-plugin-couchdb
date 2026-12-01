//! What the tests share: where CouchDB is, connecting to it through this plugin's own program
//! (as SpelaionDB does), and running requests in the shape SpelaionDB's core sends them.

#![allow(dead_code)]

use futures_util::StreamExt;
use serde_json::{Value, json};
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, Secret, TlsMode,
};

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_spelaiondb-plugin-couchdb");

/// The test server's administrator (`testing/compose.yaml`).
pub const ADMIN: &str = "spelaion";
pub const PASSWORD: &str = "spelaion";

/// CouchDB's address, from `SPELAION_TEST_COUCHDB`; `None` (and a notice) without it.
pub fn server() -> Option<(String, u16)> {
    address("SPELAION_TEST_COUCHDB")
}

/// An address from `variable`; `None` (and a notice) without it.
pub fn address(variable: &str) -> Option<(String, u16)> {
    let Ok(addr) = std::env::var(variable) else {
        eprintln!("{variable} not set: test skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    Some((host.to_string(), port.parse().expect("a port")))
}

/// Plain HTTP to the server, as `user` with `password`.
pub fn params(host: &str, port: u16, user: &str, password: &str) -> ConnectParams {
    ConnectParams {
        host: host.into(),
        port,
        user: user.into(),
        password: (!password.is_empty()).then(|| Secret::new(password.to_string())),
        tls: TlsMode::Disable,
        ..Default::default()
    }
}

/// A connection through the plugin's program.
pub async fn connect(params: &ConnectParams) -> Result<Box<dyn Connection>, DriverError> {
    spelaion_plugin_host::Plugin::new(PROGRAM)
        .driver("couchdb")
        .connect(params)
        .await
}

/// The administrator's connection, or `None` without a server.
pub async fn admin() -> Option<Box<dyn Connection>> {
    let (host, port) = server()?;
    Some(
        connect(&params(&host, port, ADMIN, PASSWORD))
            .await
            .expect("the administrator connects"),
    )
}

/// The request SpelaionDB's core sends for `METHOD path?query` and `body`.
pub fn request(method: &str, path: &str, query: Value, body: Value) -> Value {
    json!({"method": method, "path": path, "query": query, "body": body})
}

/// What a request returned.
#[derive(Debug, Default)]
pub struct Answer {
    pub columns: Vec<String>,
    pub batches: Vec<arrow::array::RecordBatch>,
    pub notices: Vec<String>,
}

impl Answer {
    pub fn rows(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }

    pub fn column(&self, name: &str) -> usize {
        self.columns
            .iter()
            .position(|c| c == name)
            .unwrap_or_else(|| panic!("no column {name} in {:?}", self.columns))
    }

    /// A cell as text: strings as they are, JSON as its text, `None` for null.
    pub fn text(&self, row: usize, name: &str) -> Option<String> {
        use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
        let column = self.column(name);
        let mut row = row;
        for batch in &self.batches {
            if row >= batch.num_rows() {
                row -= batch.num_rows();
                continue;
            }
            let array = batch.column(column);
            if array.is_null(row) {
                return None;
            }
            let any = array.as_any();
            return Some(if let Some(a) = any.downcast_ref::<StringArray>() {
                a.value(row).to_string()
            } else if let Some(a) = any.downcast_ref::<Int64Array>() {
                a.value(row).to_string()
            } else if let Some(a) = any.downcast_ref::<Float64Array>() {
                a.value(row).to_string()
            } else if let Some(a) = any.downcast_ref::<BooleanArray>() {
                a.value(row).to_string()
            } else {
                panic!("an array of an unexpected type")
            });
        }
        panic!("no row {row}")
    }
}

/// Runs a request to its end.
pub async fn run(connection: &dyn Connection, request: Value) -> Result<Answer, DriverError> {
    let mut events = connection
        .execute_request(request, &ExecOptions::default())
        .await?;
    let mut answer = Answer::default();
    while let Some(event) = events.next().await {
        match event? {
            ExecEvent::Columns(schema) => {
                answer.columns = schema.columns.iter().map(|c| c.name.clone()).collect();
            }
            ExecEvent::Batch(batch) => answer.batches.push(batch),
            ExecEvent::Notice(notice) => answer.notices.push(notice.message),
            ExecEvent::Done { .. } => {}
        }
    }
    Ok(answer)
}

/// Runs a request that must succeed.
pub async fn ok(connection: &dyn Connection, method: &str, path: &str, body: Value) -> Answer {
    run(connection, request(method, path, json!({}), body))
        .await
        .unwrap_or_else(|e| panic!("{method} {path}: {e}"))
}

/// A database of the test's own, empty: deleted first if a run before left it.
pub async fn fresh_database(connection: &dyn Connection, name: &str) {
    let _ = run(
        connection,
        request("DELETE", &format!("/{name}"), json!({}), Value::Null),
    )
    .await;
    ok(connection, "PUT", &format!("/{name}"), Value::Null).await;
}
