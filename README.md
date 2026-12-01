# spelaiondb-plugin-couchdb

Apache CouchDB for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb), the desktop
database client. The engine's driver, served to SpelaionDB as a plugin.

SpelaionDB's engines are programs it starts and talks to over their standard input and output
(its ADR-041). This is the one for CouchDB. It is built here, in its own repository, and
SpelaionDB pins by hash the exact release it was tested with (its ADR-042, ADR-055).

- **Protocol:** [SpelaionDB's plugin protocol](https://github.com/spelaion-dev/spelaiondb/blob/dev/docs/plugin-protocol.md),
  version 1.5. Experimental until SpelaionDB 1.0.
- **Engine:** `couchdb`, CouchDB 3 over its HTTP API, with `hyper` and rustls.
  - **Requests are SpelaionDB's.** Its core reads what the user types, as CouchDB's own
    documentation writes it: a method, a plain path and an optional JSON body
    (`POST /orders/_find` then `{"selector": {"status": "open"}}`). It decides what each request
    is to its guard, refuses a path that could leave the connection's server, and sends this
    plugin the request it read (its HTTP request language, ADR-056). This plugin sends it once
    and never reads the typed text.
  - **Logging in:** a user and a password, sent as HTTP Basic in a header. Without a user, no
    header: the server answers as it answers anyone. JWT and proxy authentication are not
    supported.
  - **Results:** a Mango query's documents are one row each, `_id` and `_rev` first, the fields
    of the first batch as typed columns and a last column `…` with whatever did not fit; Mango's
    warning (no index served the query) comes as a notice. A view's or `_all_docs`'s rows, a
    list of names and a single document or answer are rows too. A request can be cancelled.
  - **The explorer** shows each database as a schema (only the connection's own database when it
    names one: a user who is not an administrator cannot list the server's), and in it
    `_all_docs` (its documents), each design document and each of its views. What opening one
    runs is SpelaionDB's: a Mango query or a view read, of at most 200 rows.
- **What it does not do yet:** read-only connections and agents (ADR-056, point 6), results
  that arrive as they stream (an answer is read whole, up to 64 MiB), and documents whose id needs
  escaping in a path (SpelaionDB's paths are plain: read them with `_find` or `_all_docs` and
  their keys).
- **License:** Apache-2.0.

## Working on it

```bash
ci/services.sh
```

starts the test servers (CouchDB 3.5.3, the official image, in Docker, and the same behind a
TLS proxy, with its keys). Then

```bash
SPELAION_TEST_COUCHDB=127.0.0.1:19984 SPELAION_TEST_COUCHDB_TLS=127.0.0.1:19484 cargo test
```

runs the explorer's databases, design documents and views, Mango queries and their types, views,
the server's errors, where the password goes, a user who is not an administrator, a database
whose name holds `/`, TLS verified against the server's name, and the protocol's conformance set
(cancel included) against this plugin's own program. Without the variables the tests that need a
server are skipped, which does not count as tested.

To try a build with SpelaionDB, point a development build of it at the program
(`SPELAION_DEV_PLUGIN_COUCHDB=/path/to/target/debug/spelaiondb-plugin-couchdb`, in SpelaionDB's
repository; a release build ignores that variable).

`AGENTS.md` has the rules. Reports and questions go to
[SpelaionDB's issues](https://github.com/spelaion-dev/spelaiondb/issues).
