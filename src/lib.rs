//! Apache CouchDB for SpelaionDB, over CouchDB's HTTP API. SpelaionDB's core reads what the user
//! types (a method, a plain path, an optional JSON body: its HTTP request language, ADR-056),
//! decides what it is to the guard and sends the request it read; this driver sends that request
//! once to the connection's server and returns its answer as Arrow rows (`rows.rs`). It never
//! reads the typed text.
//!
//! The explorer: each database is a schema (only the connection's own database when it names
//! one, since a user who is not an administrator cannot list the server's), and its objects are
//! `_all_docs` (its documents), each design document and each of its views. What opening one
//! runs is the core's (`spelaion-dialect`'s CouchDB routes).

mod http;
mod rows;
mod tls;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use spelaion_driver_api::{
    CancelHandle, Capabilities, ConnectParams, Connection, Driver, DriverError, EventStream,
    ExecOptions, ObjectInfo, ObjectKind, Result, SchemaInfo, TableInfo,
};
use tokio::sync::Notify;

/// The object that stands for a database's documents in the explorer (the core opens it with a
/// bounded Mango query).
pub const ALL_DOCS: &str = "_all_docs";

/// The methods the core's request language has.
const METHODS: [&str; 6] = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"];

#[derive(Debug, Clone, Copy)]
pub struct CouchdbDriver;

#[async_trait]
impl Driver for CouchdbDriver {
    fn engine(&self) -> &str {
        "couchdb"
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        if params.user.is_empty() && params.password.is_some() {
            return Err(DriverError::Connection(
                "CouchDB logs in with a user and a password (HTTP Basic): give the user too; \
                 JWT and proxy authentication are not supported"
                    .into(),
            ));
        }
        if !params.options.is_empty() {
            return Err(DriverError::Connection(
                "CouchDB connections have no options".into(),
            ));
        }
        let identity = match (&params.client_certificate, &params.client_key) {
            (Some(cert), Some(key)) => Some(tls::ClientIdentity { cert, key }),
            _ => None,
        };
        let tls = tls::configure(params.tls, params.ca_certificate.as_deref(), identity)?;
        let endpoint = Arc::new(http::Endpoint::new(params, tls));
        let connection = CouchdbConnection {
            client: Arc::new(tokio::sync::Mutex::new(http::Client::new(endpoint))),
            database: (!params.database.is_empty()).then(|| params.database.clone()),
            running: Arc::new(Mutex::new(None)),
            capabilities: Capabilities {
                cancel: true,
                schemas: true,
                ..Capabilities::default()
            },
        };
        tokio::time::timeout(params.connect_timeout(), connection.check(&params.user))
            .await
            .map_err(|_| {
                DriverError::Connection(
                    "the server did not answer within the connection timeout".into(),
                )
            })??;
        Ok(Box::new(connection))
    }
}

struct CouchdbConnection {
    client: Arc<tokio::sync::Mutex<http::Client>>,
    /// The connection's own database, when it names one.
    database: Option<String>,
    /// What stops the request running now.
    running: Arc<Mutex<Option<Arc<Notify>>>>,
    capabilities: Capabilities,
}

fn invalid(message: impl Into<String>) -> DriverError {
    DriverError::Other(message.into())
}

/// A path segment or a query value, percent-encoded: everything but letters, digits and
/// `-._~`. CouchDB decodes it (a database name may hold `/`, `$`, `(`, `)` and `+`).
fn encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The core's request as a method, a path with its query and a body. The core has checked the
/// path already; it is checked again here, so that no request can name another server or
/// smuggle a second path.
fn http_request(value: &Value) -> Result<(String, String, String)> {
    let method = value["method"]
        .as_str()
        .ok_or_else(|| invalid("the request has no method"))?;
    if !METHODS.contains(&method) {
        return Err(invalid(
            "the request's method is not one CouchDB's console has",
        ));
    }
    let mut path = value["path"]
        .as_str()
        .ok_or_else(|| invalid("the request has no path"))?
        .to_string();
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.contains(['%', '\\', '?', '#'])
        || path.bytes().any(|b| b <= b' ' || b >= 127)
        || path.split('/').any(|p| matches!(p, "." | ".."))
    {
        return Err(invalid("the request must name a plain path on this server"));
    }
    if let Some(query) = value["query"].as_object() {
        for (i, (key, val)) in query.iter().enumerate() {
            let val = val
                .as_str()
                .ok_or_else(|| invalid("query values must be strings"))?;
            path.push(if i == 0 { '?' } else { '&' });
            path.push_str(&encode(key));
            path.push('=');
            path.push_str(&encode(val));
        }
    }
    let body = if value["body"].is_null() {
        String::new()
    } else {
        value["body"].to_string()
    };
    Ok((method.to_string(), path, body))
}

/// An answer as JSON; an empty one (HEAD) as `{"ok": true}`.
fn json_answer(bytes: &[u8]) -> Result<Value> {
    if bytes.is_empty() {
        return Ok(json!({"ok": true}));
    }
    serde_json::from_slice(bytes)
        .map_err(|e| invalid(format!("the server's answer is not JSON: {e}")))
}

impl CouchdbConnection {
    /// A request of this driver's own, to a path it built.
    async fn get(&self, path: &str) -> Result<Value> {
        let bytes = self
            .client
            .lock()
            .await
            .request("GET", path, String::new())
            .await?;
        json_answer(&bytes)
    }

    /// That the server is CouchDB, that it takes the user and password, and that the
    /// connection's database is there.
    async fn check(&self, user: &str) -> Result<()> {
        self.server_version().await?;
        if !user.is_empty() {
            let session = self.get("/_session").await?;
            if session["userCtx"]["name"].as_str() != Some(user) {
                return Err(DriverError::Connection(
                    "the server did not log the user in".into(),
                ));
            }
        }
        if let Some(database) = &self.database {
            self.get(&format!("/{}", encode(database))).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Connection for CouchdbConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    async fn execute(&self, _sql: &str, _opts: &ExecOptions) -> Result<EventStream> {
        Err(invalid(
            "CouchDB runs requests, not statements: SpelaionDB's core sends each request as it \
             read it",
        ))
    }

    async fn execute_request(&self, value: Value, opts: &ExecOptions) -> Result<EventStream> {
        let (method, path, body) = http_request(&value)?;
        let client = self.client.clone();
        let cancelled = Arc::new(Notify::new());
        *self.running.lock().expect("lock poisoned") = Some(cancelled.clone());
        let running = self.running.clone();
        let batch_size = opts.batch_size.clamp(1, 8192);
        let stream = futures_util::stream::once(async move {
            let mut client = client.lock().await;
            let answer = tokio::select! {
                answer = client.request(&method, &path, body) => answer,
                () = cancelled.notified() => {
                    client.forget();
                    Err(DriverError::Cancelled)
                }
            };
            drop(client);
            *running.lock().expect("lock poisoned") = None;
            rows::events(json_answer(&answer?)?, batch_size)
        });
        use futures_util::{StreamExt, TryStreamExt};
        Ok(Box::pin(
            stream
                .map_ok(|events| futures_util::stream::iter(events.into_iter().map(Ok)))
                .try_flatten()
                .boxed(),
        ))
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        Arc::new(Cancel(self.running.clone()))
    }

    async fn server_version(&self) -> Result<String> {
        let welcome = self.get("/").await?;
        if welcome["couchdb"].as_str() != Some("Welcome") {
            return Err(DriverError::Connection(
                "the server is not CouchDB: its root did not welcome a CouchDB client".into(),
            ));
        }
        let version = welcome["version"].as_str().unwrap_or("unknown version");
        Ok(format!("CouchDB {version}"))
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        if let Some(database) = &self.database {
            return Ok(vec![database.clone()]);
        }
        let names = self.get("/_all_dbs").await?;
        Ok(names
            .as_array()
            .ok_or_else(|| invalid("the server's list of databases is not a list"))?
            .iter()
            .filter_map(|name| name.as_str().map(str::to_string))
            .collect())
    }

    /// A CouchDB database is what the explorer shows as a schema, as MongoDB's are. Those
    /// whose name starts with `_` are the server's own (`_users`, `_replicator`).
    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        Ok(self
            .list_databases()
            .await?
            .into_iter()
            .map(|name| SchemaInfo {
                system: name.starts_with('_'),
                name,
            })
            .collect())
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        let database = encode(schema);
        // The database's own count, which CouchDB keeps: nothing is read to get it.
        let info = self.get(&format!("/{database}")).await?;
        let mut objects = vec![ObjectInfo {
            schema: schema.into(),
            name: ALL_DOCS.into(),
            kind: ObjectKind::Collection,
            estimated_rows: info["doc_count"].as_i64(),
            comment: Some("documents".into()),
        }];
        let designs = self
            .get(&format!("/{database}/_design_docs?include_docs=true"))
            .await?;
        for row in designs["rows"].as_array().into_iter().flatten() {
            let Some(id) = row["id"].as_str() else {
                continue;
            };
            let doc = &row["doc"];
            // A Mango index is a design document too; its views are not queried as views.
            let mango = doc["language"].as_str() == Some("query");
            objects.push(ObjectInfo {
                schema: schema.into(),
                name: id.into(),
                kind: ObjectKind::Collection,
                estimated_rows: None,
                comment: Some(
                    if mango {
                        "Mango index"
                    } else {
                        "design document"
                    }
                    .into(),
                ),
            });
            if mango {
                continue;
            }
            if let Some(views) = doc["views"].as_object() {
                for view in views.keys() {
                    objects.push(ObjectInfo {
                        schema: schema.into(),
                        name: format!("{id}/_view/{view}"),
                        kind: ObjectKind::Collection,
                        estimated_rows: None,
                        comment: Some("view".into()),
                    });
                }
            }
        }
        Ok(objects)
    }

    async fn describe_table(&self, _schema: &str, _name: &str) -> Result<TableInfo> {
        Err(invalid(
            "a CouchDB database holds documents, not a SQL table",
        ))
    }
}

struct Cancel(Arc<Mutex<Option<Arc<Notify>>>>);

#[async_trait]
impl CancelHandle for Cancel {
    async fn cancel(&self) -> Result<()> {
        // `notify_one` keeps the wake-up if the request has not started waiting yet. Dropping
        // the request's connection leaves nothing of its answer behind.
        if let Some(running) = self.0.lock().expect("lock poisoned").as_ref() {
            running.notify_one();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_becomes_one_plain_path_with_its_query_encoded() {
        let (method, path, body) = http_request(&json!({
            "method": "GET", "path": "/orders/_all_docs",
            "query": {"include_docs": "true", "start_key": "\"a b&c\""}, "body": null,
        }))
        .unwrap();
        assert_eq!(method, "GET");
        assert_eq!(
            path,
            "/orders/_all_docs?include_docs=true&start_key=%22a%20b%26c%22"
        );
        assert_eq!(body, "");
        let (_, _, body) = http_request(&json!({
            "method": "POST", "path": "/orders/_find", "query": {}, "body": {"selector": {}},
        }))
        .unwrap();
        assert_eq!(body, "{\"selector\":{}}");
    }

    #[test]
    fn no_request_reaches_another_server_or_a_second_path() {
        for path in [
            "https://elsewhere/x",
            "//elsewhere/x",
            "/../x",
            "/a/./b",
            "/%2felsewhere",
            "/a?x=1",
            "/a#x",
            "/a\\b",
            "/a b",
            "orders",
        ] {
            assert!(
                http_request(&json!({"method": "GET", "path": path})).is_err(),
                "{path}"
            );
        }
        assert!(http_request(&json!({"method": "COPY", "path": "/orders/a"})).is_err());
        assert!(http_request(&json!({"method": "GET", "path": "/a", "query": {"x": 1}})).is_err());
    }

    #[test]
    fn names_are_encoded_as_one_segment() {
        assert_eq!(encode("a/b$c(d)+e"), "a%2Fb%24c%28d%29%2Be");
        assert_eq!(encode("orders-2026_x.y~"), "orders-2026_x.y~");
    }
}
