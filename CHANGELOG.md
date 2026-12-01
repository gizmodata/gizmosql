# Changelog

All notable changes to GizmoSQL will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- **Build and CI downloads retry with exponential backoff.** A transient error
  from a download host (such as GitHub's `HTTP 618 jwt:expired` or a 5xx) no
  longer fails a build at once. The CMake build downloads the nlohmann/json and
  GoogleTest archives through `cmake/RetryDownload.cmake` (5 attempts, waits of
  2, 4, 8 and 16 s, a total time limit), and re-runs a third-party superbuild
  step (Arrow, DuckDB and its extensions, SQLite, OpenTelemetry, jwt-cpp,
  cpp-httplib, replxx) when it failed on a download or git clone; any other
  failure, and any hash mismatch, still fails at once. Script downloads use
  `scripts/download_with_retry.sh`, and the Dockerfiles' `curl` calls use
  `--retry 5 --retry-all-errors` over https only, and their `apt-get` calls
  (and the CI jobs' own) retry each failed fetch 5 times. Every retry is logged with
  the URL, the attempt and the error. The limits can be changed with
  `GIZMOSQL_DOWNLOAD_ATTEMPTS`, `GIZMOSQL_DOWNLOAD_RETRY_DELAY` and
  `GIZMOSQL_DOWNLOAD_TIME_LIMIT`.

## [1.42.5] - 2026-12-01

### Added
- **Edge channel `-adbc` images**: `gizmodata/gizmosql-edge:<version>-adbc` and
  `:<version>-slim-adbc`, plus `latest-adbc` and `latest-slim-adbc` (Docker Hub
  and GHCR), built on every release. They carry the same drivers and versions as
  Hardcharger's ADBC images (DuckDB 2.0): dbc's ten drivers plus GizmoData's
  GizmoSQL 2.0.18, Oracle 1.1.0, Db2 0.3.0 and Quack 1.1.0, which speaks DuckDB
  2.0's Quack protocol. Each architecture is smoke-tested before its tags are
  published. The v1.42.4 edge `-adbc` images were published from a temporary
  branch ahead of this change.

### Fixed
- **A statement on a DuckLake catalog no longer crashes the server when another
  session changes that catalog between the statement's prepare and its
  execution.** GizmoSQL prepares every statement in one transaction and runs it
  in the next. DuckLake keeps the catalog objects a prepared plan points to
  alive only while the transaction that bound it is open, and drops them when
  any session commits a schema change (`CREATE TABLE`, `DROP TABLE`,
  `CREATE OR REPLACE TABLE ... AS`, `ALTER TABLE ... ADD COLUMN`) or runs
  `ducklake_expire_snapshots()`, while DuckDB still considers the plan current.
  The statement then ran on freed memory
  ([duckdb/duckdb#28326](https://github.com/duckdb/duckdb/issues/28326),
  [duckdb/ducklake#1911](https://github.com/duckdb/ducklake/pull/1911), not yet
  released):
  - **Edge channel (DuckDB 2.0.1):** with several sessions writing to one catalog
    in autocommit, the server died with `SIGSEGV` or `SIGBUS` (exit code 139 or
    135, nothing in the log) within seconds.
  - **Stable channel (DuckDB 1.5.6):** seen when a statement prepared earlier
    ran inside an explicit transaction that began before the other session's
    schema change, and after another session expired snapshots: the statement
    failed with an error that made no sense (*"Column "id" does not exist"*),
    an `INSERT` reported its row and the following `COMMIT` failed with
    *"cannot commit - no transaction is active"*, a row prepared with SQL
    `PREPARE` landed in another table, or the server crashed.

  GizmoSQL now has DuckDB bind such a statement again inside the transaction that
  runs it, so it never uses a plan from an earlier transaction. This covers
  statements prepared through Flight SQL and statements prepared with SQL
  (`PREPARE` / `EXECUTE`), on every channel.

  What it costs: the bind and plan step runs once more per execution, without
  parsing and without an additional query to the DuckLake metadata catalog.
  For a small statement that is a fraction of a millisecond (a one-row prepared
  `INSERT`: about 0.3 ms of 7.5 ms; a prepared point `SELECT`: not measurable).
  It grows with the size of the statement text: a single `INSERT ... VALUES`
  with 100 rows took 0.7 ms longer (8.7 to 9.4 ms), with 2,000 rows 12 ms
  (54 to 66 ms) and with 20,000 rows 135 ms (562 to 697 ms), about 20 to 25%
  for large multi-row statements (macOS arm64, local DuckLake). Statements that
  are prepared and run inside one explicit transaction (`BEGIN` ... `COMMIT`)
  are not bound again and cost what they did (the 20,000-row statement: 555 and
  559 ms), and neither are statements that touch no DuckLake catalog.

  Two things follow for a prepared statement on a DuckLake catalog that is kept
  and run in later transactions: the names in it are resolved when it runs, and
  if it would now read or write a catalog it did not use when it was prepared,
  it is refused with *"This prepared statement now resolves to catalog ...
  Prepare the statement again."* That happens after `USE other_catalog`, after
  the session creates a temporary table with the name of a table the statement
  names without a catalog (the error then names the catalog `temp`),
  and after a view the statement reads is replaced by one that reads another
  catalog. Preparing the statement again, or qualifying its table names, runs
  it ([DuckLake troubleshooting](docs/ducklake.md#troubleshooting)).
- **Prepared statements no longer change data when they are prepared.** SQL
  text that DuckDB cannot prepare as one statement (text with several
  statements; on the stable and LTS channels, an `INSERT` or `CREATE TABLE AS`
  fed by a `PIVOT`) ran once while the client prepared it and never again: a
  prepared `INSERT` or `CREATE TABLE AS` wrote when it was prepared, and
  executing the handle reported success and did nothing. Preparing such text
  no longer runs it, and each execution does. What a client sees at
  prepare time:
  - text made of queries only (`SELECT 1; SELECT 2`, a `PIVOT`) still reports
    its result schema, which GizmoSQL learns by running it (a query changes
    nothing); the first execution returns that result, later ones run it again;
  - text that changes data reports no result schema when it is prepared. A
    client that decides from the prepare-time schema whether a statement
    returns rows treats it as an update.

### Changed
- **Bulk ingestion follows the same per-statement rules as SQL.** The
  statements a bulk ingestion (Flight SQL ingest, `adbc_ingest`) runs for a
  request go through the same per-statement checks, with the same errors, as
  those statements sent as SQL. The same applies to each statement of a
  multi-statement batch, to the statements DuckDB expands one statement into
  when it runs (a `PIVOT` whose columns come from the data), and to a prepared
  statement that DuckDB binds again before running it.
- **Edge channel (DuckDB 2.x) only: a session with the `readonly` role can no
  longer create a temporary table by bulk ingestion**, matching SQL on the edge
  channel, where `CREATE TEMP TABLE` is refused for `readonly`. The stable and
  LTS channels are unchanged.
- On the edge channel, the result of a statement that DuckDB expands into
  several is computed completely before its first rows are returned, as it
  already was on the stable and LTS channels.

### Known issues
- **JDBC: a prepared statement made of several statements that are not all
  queries** (for example `INSERT ...; SELECT ...`) reports no result columns
  when it is prepared, so the JDBC driver treats it as an update and returns
  an update count instead of the `SELECT`'s rows. Send the `SELECT` as its own
  statement. (Before this release the `INSERT` ran when the statement was
  prepared, and executing it a second time returned nothing.)
- **`INSERT ... PIVOT` without an `IN` list reports 0 affected rows.** DuckDB
  expands it into several statements and returns the result of the last one;
  the rows are written correctly.

## [1.42.4] - 2026-11-25

### Security
- **OpenSSL 3.5.9** (was 3.5.1) in the Linux release binaries and every Docker
  image (all built from the portable Linux binaries), and in the iOS app (was
  3.5.0). These builds link OpenSSL statically, so they carried the old
  version's known vulnerabilities; 3.5.4 through 3.5.9 fix about 60 CVEs.
  OpenSSL 3.5 is a long-term-support line. The macOS (Homebrew `openssl@3`) and
  Windows (vcpkg) builds already take the current OpenSSL 3 at build time.

### Changed
- **Apache Arrow 26.0.1** (was 26.0.0) on every channel. A bug-fix release; for a
  Flight SQL server the notable fix is that reading an invalid map array from
  Arrow IPC no longer crashes ([GH-54936](https://github.com/apache/arrow/issues/54936)).
  It also bundles Thrift 0.24.0 and Brotli 1.2.1.
- **Edge channel: DuckDB v2.0.1** (was v2.0.0), DuckDB's first bug-fix release of
  2.0 ([release notes](https://github.com/duckdb/duckdb/releases/tag/v2.0.1)).
  Edge images ship the v2.0.1 `duckdb` CLI, and runtime `INSTALL`/`LOAD` fetch
  extensions from `extensions.duckdb.org/v2.0.1/`. Edge remains experimental and
  not for production. The stable (DuckDB v1.5.6) and LTS (v1.4.5) channels are
  unchanged.

## [1.42.3] - 2026-11-10

### Security
- **Closed indirect routes past the admin command gate.** A non-admin (token)
  user could reach every gated function, including the ones gated below
  (`postgres_query`, `ducklake_*`, `delta_*`) and the ones gated on earlier
  releases (`duckdb_secrets()`, local file reads), without naming it where the
  gate looked:
  - through a table or scalar macro that passes its argument on
    (`CREATE MACRO m(s) AS TABLE SELECT * FROM query(s)`, then
    `SELECT * FROM m('SELECT * FROM postgres_query(…)')`). Macro bodies are now
    checked like a statement when the macro is created, and SQL text or a local
    path handed to any table function as a string is checked where it is used;
  - through `CALL` (`CALL read_csv('/etc/passwd')`, `CALL duckdb_secrets()`,
    `CALL query('…')`), which is now held to the table-function rules;
  - through `query_table('<file>')` and `PRAGMA json_execute_serialized_sql`;
  - through statement forms the parser walk does not reach: `DESCRIBE` /
    `SUMMARIZE` / `SHOW (…)`, `PIVOT`, `SET VARIABLE v = (SELECT …)`,
    `CREATE TYPE … AS ENUM (SELECT …)`, and on DuckDB 1.x `UPDATE` / `DELETE` /
    `MERGE`. The gate now fails closed: a statement that names more calls of a
    gated function than the walk inspected is refused.
  Macros that already exist are not re-checked: after upgrading a shared server,
  review them with the query in
  [Admin Command Gating](docs/admin_command_gating.md#known-limitations-and-the-20-fix).
- Enterprise: a catalog-scoped session can no longer call `delta_*()` / `iceberg_*()`
  (their extensions read object storage with their own client, outside the file
  system check), including through `query()` or a macro that names them.
- DuckLake branch functions of customer builds (`ducklake_branches`,
  `ducklake_current_branch`, `ducklake_branch_table`) are checked against the
  token's read access; every other `ducklake_*` call, including the other branch
  functions, needs write access.
- **Closed cross-catalog access for non-admin (token) users on a shared server.**
  Found by a customer testing two DuckLake catalogs with per-catalog user tokens:
  - `postgres_query`, `postgres_execute` and the other `postgres_*` / `mysql_*`
    functions, plus `sqlite_scan` / `sqlite_attach`, are now admin-only (also
    inside views, CTAS and `CREATE MACRO`). They ran as the *other* catalog's
    metadata-database role, outside the token's `catalog_access`.
  - Reads and writes of `http://`, `https://` and `hf://` URLs (any table
    function, `COPY`, `FROM 'https://…'`) are now admin-only: they were an
    outbound-HTTP channel.
  - Enterprise: **a session whose token carries `catalog_access` rules can only
    reach object storage under the `data_path` of a DuckLake catalog its token
    grants access to** (read access for reads, write for writes). Before, any
    `read_parquet('gs://…/<other catalog>/…')`, `glob()`, `COPY`, macro or
    `query()` ran on the server's own storage credentials and returned or
    overwrote another catalog's files. It is enforced in the file system, so it
    holds however the path is spelled; DuckLake's own reads and writes of its data
    files are allowed by the same rule. Admins and tokens without `catalog_access`
    rules (a single-tenant server) keep object storage.
  - Enterprise: `ducklake_*` functions and `catalog.snapshots()`-style calls are
    checked against the token's catalog access (read for inspection, write for
    maintenance); `ducklake_add_data_files` is admin-only. `x.settings()` is only
    treated as a DuckLake call when `x` is an attached DuckLake catalog (a user
    function in a schema called `x` is no longer refused), and a view that wraps a
    DuckLake call is refused (it would run with the access of whoever queries it,
    not its creator).
  - Enterprise: a token with `catalog_access` rules no longer sees other
    catalogs' names through `pragma_database_list`, `pragma_database_size()`,
    `PRAGMA database_list` or `PRAGMA database_size` (`SHOW DATABASES` and
    `duckdb_databases()` were already filtered).
  - `query('<sql>')` is checked as the SQL it runs (it let a non-admin reach
    `postgres_query`, local files and `ducklake_*` past the checks, also on
    earlier releases); a `query()` with SQL that is not a string literal, and
    `json_execute_serialized_sql`, are refused for non-admins.
  See [Admin Command Gating](docs/admin_command_gating.md).

### Changed
- **Behavior change:** a non-admin can no longer create a macro whose body passes
  a parameter to a file-reading function or to `query()` / `query_table()`
  (`read_parquet(p)`, `query(s)`), nor one that reads a local file or network
  URL; macros over literal object-storage paths and ordinary macros are
  unaffected. In the statement forms listed above, a gated function is refused
  unless it reads a literal object-storage path.
- **Behavior change:** non-admin users can no longer `COPY … TO` a local path or
  read or write `http(s)://` / `hf://` URLs; do it as an admin, or from the client.
  Object-storage `COPY` and `s3://` / `gs://` reads are unchanged, except for
  catalog-scoped sessions (Enterprise), which are limited to their catalogs' data
  paths as above.
- The file system wrapper behind the sensitive-path guard is now installed on
  Enterprise builds even with `--block-sensitive-paths false`, because it also
  applies the remote-storage rule above.

## [1.42.2] - 2026-10-27

v1.42.1 was tagged but never released (its edge builds failed); its changes ship here.

### Changed
- **Edge channel: DuckDB `v2.0.0`**, the official DuckDB 2.0 release (was the
  pre-release build `v2.0.0-alpha46057`). Edge now builds from the `v2.0.0` tag
  and installs extensions from `extensions.duckdb.org/v2.0.0/`, and the edge
  Docker images carry the DuckDB v2.0.0 CLI from DuckDB's GitHub release. The
  edge channel itself stays experimental (not for production workloads); its
  startup warning, Homebrew caveat and docs now describe it as running the
  newest DuckDB major rather than a DuckDB pre-release. Stable stays on DuckDB
  v1.5.6, LTS on v1.4.5.
- On edge, results stream to the client only for a SELECT that returns rows
  and writes nothing (DuckDB 2.0's `StreamsByDefault` rule, which replaced the
  alpha's result-eagerness flag); DML, DDL and a SELECT with a data-modifying
  CTE are run to completion before their result is returned, so a client that
  stops reading early cannot roll back the write.
- Added a prominent README notice that GizmoSQL is in maintenance mode, directing users to Hardcharger and its documentation.

### Fixed
- **Edge: a session stayed blocked after a result it did not finish reading.**
  DuckDB 2.0.0 refuses any new statement on a connection while an earlier
  result is still open on it (`Resource In Use Error: connection has an open
  result`), where DuckDB 1.x and the 2.0 alphas closed the earlier result. On
  edge, a session whose DoGet was cancelled or timed out, or a JDBC/ADBC
  `getTables` call with column schemas, then failed every following statement.
  GizmoSQL now closes a session's open result before running its next
  statement, as on stable and LTS; reading further from the closed result fails
  with an error saying a later statement closed it.
- **Edge: a PostgreSQL instrumentation or catalog-logging catalog failed at
  startup** with `Table Function with name pg_clear_cache does not exist`. The
  postgres extension for DuckDB 2.0.0 renamed `pg_clear_cache()` to
  `postgres_clear_cache()`; edge now calls the new name (stable and LTS keep
  the old one, which is all their extension has).

## [1.42.0] - 2026-10-15

### Fixed
- **Bulk ingest created `month_day_nano` interval columns as `VARCHAR`**
  ([#196](https://github.com/gizmodata/gizmosql/issues/196)). A table created by
  `adbc_ingest` / `CommandStatementIngest` now gets `INTERVAL` for Arrow
  `month_day_nano`, `month` and `day_time` intervals (what ADBC drivers return
  for SQL `INTERVAL` columns, e.g. Oracle `INTERVAL DAY TO SECOND`), so interval
  math such as `epoch(col)` works on them. The same gap sent other Arrow types to
  `VARCHAR` too; each now gets the type DuckDB's own Arrow reader (and
  `adbc_driver_duckdb`) gives it: `string_view` → `VARCHAR`; `binary_view` and
  `fixed_size_binary` → `BLOB`; dictionary and run-end-encoded columns → their
  value type; `decimal32`/`decimal64` → `DECIMAL(p,s)`; `list_view` /
  `large_list_view` → lists; sparse unions → `UNION`; `arrow.uuid` → `UUID`;
  `arrow.bool8` → `BOOLEAN`. An Arrow type DuckDB cannot read (`halffloat`, dense
  unions) is now refused with a clear error instead of producing a `VARCHAR`
  column. Existing tables (append mode) keep their column types. DuckDB's own
  Arrow reader misreads `day_time` intervals (it takes the int32 days + int32
  milliseconds pair as one int64 of milliseconds, so values came out wrong or
  failed with `Could not convert Interval to Microsecond`); the server now
  converts top-level `day_time` columns to `month_day_nano` before loading them,
  in every ingest mode, and refuses a `day_time` nested in a list, struct or map.
  See `docs/bulk_ingestion.md`.

### Changed
- **Apache Arrow 26.0.0** (was 25.0.1).
- **Edge channel: DuckDB `v2.0.0-alpha46057`** (commit `b15358c371`, was
  `v2.0.0-alpha43763`), the latest published DuckDB 2.0 alpha build. That build
  moved runtime `INSTALL`/`LOAD` and its built-in HTTP client into separate
  libraries, which the edge server now links and registers. It also reports
  the temporary enum type a PIVOT creates as a write, which made read-only
  principals' PIVOTs fail on edge; that helper is now exempt (other temporary
  objects stay refused for them).
- Dependency bumps: cpp-httplib v0.61.0 (was v0.58.0), SQLite 3.54.0 (was
  3.53.4), GoogleTest v1.18.0 (was v1.17.0, tests only); the Python helper
  requirements pin `duckdb==1.5.6` and `adbc-driver-gizmosql>=2.0.15`.
- The `-adbc` images bundle gizmosql-adbc **v2.0.15** (was v2.0.14), whose Linux driver library is built for
  glibc 2.17 instead of 2.34; GizmoData's Oracle ADBC driver **v1.0.1** (was v0.4.2) and Db2 ADBC driver
  **v0.2.1** (was v0.1.11).

## [1.41.0] - 2026-10-05

### Added
- **Edge release channel (experimental — not for production workloads).** A
  third channel next to stable and LTS, built on the next DuckDB major ahead
  of its release: today DuckDB `v2.0.0-alpha43763` (commit `96063b9e39`; there
  is no v2.0.0 tag yet). It exists to evaluate DuckDB 2.0 early. Build it with
  `-DGIZMOSQL_DUCKDB_CHANNEL=edge`; releases ship `gizmosql_cli_<os>_<arch>_edge.zip`,
  `GizmoSQL-<arch>-edge.msi`, a `gizmosql-edge` Homebrew formula and
  `gizmodata/gizmosql-edge` / `ghcr.io/gizmodata/gizmosql-edge` images (no iOS
  app). Edge builds report a `-EDGE` version and
  log a warning at startup that they are not for production use. Databases an
  edge server creates use DuckDB 2.0's storage format, which the stable and
  LTS channels cannot open (`--storage-version v1.5.0` keeps them readable).
  On edge, `sql_executions.query_profile` follows DuckDB 2.0's nested layout
  (total time at `$.query.total_time` instead of `$.latency`) and is captured
  once the result has been fully fetched. See `docs/edge_channel.md`. Stable
  stays on DuckDB v1.5.6, LTS on v1.4.5.
- **VARIANT over Arrow Flight SQL** (edge channel). VARIANT columns export as
  Arrow's canonical `arrow.parquet.variant` extension type (a struct of
  Variant-encoded `metadata`/`value` binaries); `arrow.parquet.variant`
  columns ingest (`ExecuteIngest`/`DoPut`) into VARIANT columns, also when
  nested in structs or lists; and such values bind as prepared-statement
  parameters, whose schema advertises the extension type.

- **`--reject-unknown-sessions` / `GIZMOSQL_REJECT_UNKNOWN_SESSIONS`** (DuckDB,
  default `false`). A bearer token names its session; when that session has
  ended on the instance (closed or idle-evicted), or another instance created
  it (multi-replica setups that accept each other's tokens), the server has
  always started a new, empty session for the token without a word — so a
  JDBC/DBeaver client's open transaction, temp tables, `USE` and `SET` were
  silently gone. With the flag on, such a request fails with
  `Unauthenticated` and the client re-authenticates. Off by default: the
  historical behavior is unchanged.

### Changed
- **The macOS binaries now require macOS 15 (Sequoia) or later** (they
  required macOS 14). Every Apple Silicon Mac can run macOS 15, and Apple no
  longer ships security updates for macOS 14. The Homebrew formulas declare it
  (`depends_on macos: :sequoia`). The macOS release builds moved to the
  standard `macos-15` GitHub runner and set `MACOSX_DEPLOYMENT_TARGET=15.0`.
  CI fails if a shipped binary, or a Homebrew library it links, targets a newer macOS.
- **The Windows MSIs of the three channels are separate products** and install
  side by side: stable stays "GizmoSQL" in `C:\Program Files\GizmoSQL`, LTS
  is now "GizmoSQL LTS" in `C:\Program Files\GizmoSQL LTS` with
  `gizmosql_server_lts.exe` / `gizmosql_client_lts.exe`, and edge is "GizmoSQL
  Edge (experimental)". Previously the LTS MSI shared the stable product's
  upgrade code, so installing one replaced the other. **Upgrading an LTS MSI
  install from v1.40.0 or earlier:** that install is registered as the stable
  product, so uninstall "GizmoSQL" first, or the new LTS MSI installs next to
  it (and the next stable MSI would turn the old one into stable).
- `-adbc` Docker image tags now bundle `gizmosql-adbc` v2.0.14 (was v2.0.13),
  a maintenance release with current Go dependencies (arrow-go 18.8.0,
  grpc 1.84.0) built with Go 1.26.8. The driver-compatibility test matrix
  now installs `adbc-driver-gizmosql` 2.0.14.

### Security
- **Read-only access could be bypassed with multi-statement SQL.** SQL that
  DuckDB cannot prepare as a single statement (e.g. `SELECT 1; INSERT INTO t
  ...`) fell back to direct execution, which skipped the per-statement access
  checks: a token with read-only catalog access, or a `readonly`-role session,
  could write, and writes to the GizmoSQL system catalog were not blocked. Each
  statement of such SQL is now checked as DuckDB binds it, with the same
  checks and errors as a single statement.
- The admin command gate also blocks, for non-admin sessions, DuckDB's Quack
  remote-protocol functions — `quack_serve()` would open a network server
  inside GizmoSQL; also `quack_query()`, `quack_cancel()`, ... DuckDB 1.5
  autoloads the extension on first use, so this applies to the stable channel
  too.
- Edge channel (DuckDB 2.0) additions are gated for non-admins: `CONNECT`/`DISCONNECT`
  (`CONNECT` attaches its target and forwards raw SQL to it), `EXTERNAL
  RESOURCE`, passthrough SQL, `COPY ... TO` used as a CTE body (`WITH c AS
  (COPY t TO '/tmp/x') SELECT ...`), the `read_single_csv_file` /
  `read_single_json_file` readers, and local-file reads in `UPDATE ... FROM`,
  `DELETE ... USING` and `MERGE ... USING` sources.
- The sensitive-path guard also covers DuckDB 2.0's (edge channel) new
  file-system entry points (memory-mapped `ATTACH`, recursive directory create/remove, and
  file-stats lookups).

### Fixed
- **A password containing `:` could not log in.** The Basic-auth parser cut
  the decoded `username:password` at every `:`, so a password such as
  `pa:ss` was truncated to `pa` and always rejected — and, conversely,
  `<password>:<anything>` was accepted as `<password>`. The username now ends
  at the first `:` and everything after it is the password (RFC 7617). A
  username containing `:` cannot be expressed in Basic authentication, so the
  server now refuses to start with one.
- **The server crashed when it could not open its database file** — e.g. a
  file written by a newer DuckDB (such as an edge-channel database opened by a
  stable or LTS server), one locked by another process, or an unreadable one.
  The DuckDB exception escaped and aborted the process
  (`libc++abi: terminating`). Startup now fails with a clear error, which for
  a newer storage format names the DuckDB version and channel of this build.
- **Init SQL was split at every `;`.** `--init-sql-commands` /
  `--init-sql-commands-file` only understood single-quoted strings, so a `;`
  inside a `--` or `/* */` comment, a `"double;quoted"` identifier or a
  `$$...$$` string cut a statement in two and the server failed to start. The
  splitter now follows DuckDB's lexical rules (including `E'...'` strings and
  nested block comments); comment-only fragments are skipped.
- **Listing tables with their schemas queried every attached catalog per
  table.** Flight SQL `GetTables` with `include_schema` (JDBC/DBeaver table
  browsing) read each table's column details (NOT NULL, comments, defaults,
  type names) with `duckdb_columns()`, which enumerates every attached catalog
  — one metadata-store round trip per table per DuckLake or PostgreSQL
  catalog. The details now come from that one table's (or view's) catalog
  entry, with the same values as before.
- **Multi-statement SQL ran twice when sent as a query** (Flight SQL
  `CommandStatementQuery`, e.g. `SELECT 1; INSERT INTO t VALUES (1)` from
  JDBC/ADBC `execute`): once while computing the result schema at
  GetFlightInfo and again on DoGet, so its side effects happened twice. It now
  runs once, at GetFlightInfo, and DoGet returns that result.
- Edge channel / DuckDB 2.0 compatibility: `SET [GLOBAL] gizmosql.<name> = ...` (DuckDB
  2.0's grammar no longer accepts a dotted setting name unquoted); bulk
  ingest (DuckDB 2.0's `arrow_scan` takes an `ArrowScanFactory`); results
  stream instead of being fully materialized (`PreparedStatement::Execute`
  now runs to completion), with execution still interruptible by client
  cancellation and the query timeout; and statically linked extensions
  (`core_functions`, `parquet`, `icu`, `tpch`) are registered explicitly, as
  DuckDB 2.0 no longer does it for the embedding program.
- CI: the Windows arm64 build failed at configure ("CMAKE_C_COMPILER ... is
  not a full path to an existing compiler tool") after the `windows-11-arm`
  runner image moved from Visual Studio 2022 (MSVC 14.44) to Visual Studio 18
  (MSVC 14.51). The restored third-party caches held CMake build trees
  pointing at the old `cl.exe`. Every Windows cache key (vcpkg, Arrow and
  friends, DuckDB) now includes the exact MSVC toolset version, so a toolset
  change triggers a cold build instead of a broken one, and the VC++ runtime
  DLLs are copied from whichever `Microsoft.VC*.CRT` redist folder the
  toolset ships instead of a hardcoded `VC143`.
- Building with Visual Studio 2026 (MSVC 14.5x): the gRPC that Arrow bundles
  (1.76) failed to compile with `error C3539: a template-argument cannot be a
  type that contains 'auto'`. This is an MSVC bug, still open upstream
  (grpc/grpc#41436), so no gRPC release has a fix yet; it is what had kept the Windows arm64
  build (whose runner image moved to MSVC 14.51) red. The build now applies a small source
  workaround to that gRPC (`third_party/patch_grpc.cmake`, hooked in by
  `patch_arrow.cmake`).

## [1.40.0] - 2026-09-28

### Fixed
- **"Prepared statement is busy" for sequential clients (v1.39.0 regression).**
  A client that re-executes the same prepared statement right after moving on
  from the previous result (e.g. `cursor.fetchone()` then the next
  `cursor.execute()` with new parameters; the ADBC driver cancels the
  unexhausted result) could be refused when its next bind reached the server
  before the server had finished tearing down the previous result stream.
  The per-statement execution lock now waits up to 5 seconds for the previous
  execution to let go before reporting busy, and a result stream releases it as
  soon as it has sent its last batch. A second execution of the same handle
  while a result stream is genuinely still open is still refused as busy.

### Added
- `--block-unredacted-secrets` / `GIZMOSQL_BLOCK_UNREDACTED_SECRETS` (default
  **on**): GizmoSQL rejects a client's `SET allow_unredacted_secrets` to any
  value other than false (`true`, `1`, `'yes'`, `NOT false`, the `PRAGMA`
  form, ...) before DuckDB sees it, for every role including admin. DuckDB
  already refuses to enable the setting once the database is open; this
  returns a clear GizmoSQL error and keeps the block in place should that
  DuckDB behavior change. Also a new trailing `block_unredacted_secrets`
  parameter on the `RunFlightSQLServer()` C API. DuckDB backend only
  ([#193](https://github.com/gizmodata/gizmosql/pull/193), thanks @EmmS21).
- ThreadSanitizer CI workflow (`.github/workflows/tsan.yml`): builds the whole
  server and every third-party superbuild instrumented and runs the
  integration suite under it, failing on any data race. The new
  `GIZMOSQL_SANITIZER` CMake option (`thread` or `address`) forwards the
  sanitizer into Arrow, DuckDB, gflags, replxx, SQLite, and OpenTelemetry and
  is part of the superbuild input digest.

### Security
- **Sensitive-path guard (`--block-sensitive-paths`, default on).** GizmoSQL
  refuses SQL access to credential and system files on the server host for
  every client, including admins: DuckDB persistent secrets (the default
  location and the server's `secret_directory`), user credential stores
  (`~/.ssh`, `~/.aws`, `~/.azure`, `~/.config/gcloud`, `~/.kube`, `~/.gnupg`,
  `~/.docker/config.json`, `~/.netrc`, `~/.pgpass`, `~/.git-credentials`),
  `/etc/passwd`, `/etc/shadow`, `/etc/sudoers` and related, `/proc`, `/dev/fd`,
  container/Kubernetes secrets, and the server's own TLS key, license key and
  init-SQL files. It is enforced in DuckDB's file system, so it covers every
  way SQL reaches a file; `~`, relative paths and symlinks are resolved first,
  and protected entries are hidden from listings. Clients can no longer change
  `secret_directory`. Refusals are `UNAUTHORIZED` with a clear message. Add
  locations with `--sensitive-paths` / `GIZMOSQL_SENSITIVE_PATHS`; turning the
  guard off (`GIZMOSQL_BLOCK_SENSITIVE_PATHS=false`) logs a startup warning.
  Also new trailing `block_sensitive_paths` / `sensitive_paths` parameters on
  the `RunFlightSQLServer()` C API. DuckDB backend only.
- The non-admin command gate now inspects statements wrapped in `EXPLAIN` /
  `EXPLAIN ANALYZE`. `EXPLAIN ANALYZE` executes the wrapped statement, so a
  non-admin token session could previously run gated commands through it
  (e.g. `EXPLAIN ANALYZE COPY ... TO '<local path>'`, `EXPLAIN ANALYZE SET
  GLOBAL ...`, `EXPLAIN ANALYZE CHECKPOINT`, or a local `read_text()` inside a
  remote `COPY`). The unredacted-secrets check recurses into `EXPLAIN` too.
- Client SQL containing a NUL byte is rejected before any check runs, so
  GizmoSQL's security checks and DuckDB can never read different statement
  text.

### Changed
- Security rejections now say what GizmoSQL blocked and why, e.g.
  `Permission denied: GizmoSQL blocked COPY TO (local filesystem), which
  requires the 'admin' role. …`, and the unredacted-secrets rejection is now
  counted as a permission error in metrics.

- **Upgraded DuckDB (stable channel) from v1.5.5 to
  [v1.5.6](https://github.com/duckdb/duckdb/releases/tag/v1.5.6).** The iOS
  out-of-tree extension pins for `ducklake` and `httpfs` were re-synced to
  DuckDB v1.5.6's own pins; the iOS `postgres_scanner` pin remains
  intentionally decoupled. The LTS channel stays on DuckDB v1.4.5.
- Upgraded OpenTelemetry C++ from v1.28.0 to v1.29.0 (the build now passes
  its renamed `OTELCPP_*` CMake options and drops options it no longer reads)
  and cpp-httplib from v0.53.1 to v0.58.0.
- CI and `docker-compose.test.yml` run the S3-compatible test storage on the
  [Versity S3 Gateway](https://github.com/versity/versitygw) (Apache-2.0)
  instead of MinIO, whose container images are no longer pullable. The bucket
  is created with a SigV4-signed `curl` request, so no `mc` client is needed.
  The DuckLake instrumentation tests now give their S3 secret a `REGION`
  (DuckDB otherwise signs with an empty region, which MinIO accepted but real
  S3 and the gateway reject) and attach with `DATA_INLINING_ROW_LIMIT 0`, so
  they write Parquet to S3 on both DuckDB channels instead of inlining small
  inserts into the metadata catalog on the stable channel.

## [1.39.0] - 2026-09-14

### Added
- Contributor guide covering local quality checks, tests, SQL binding, and the
  Apache-2.0 terms under which contributions are accepted.
- CI formatting and script lint gates, pinned local quality tools, and clang-tidy
  checks against both DuckDB channels. Source and test changes trigger builds.
- Enterprise metrics, licensed through the new `metrics` feature: a Prometheus
  HTTP endpoint and `gizmosql_metrics()` SQL table function sharing one registry.
  Background collection keeps DuckDB and process measurements off the query path.

- INFO-level query logs for bulk ingest (`DoPutCommandStatementIngest`): attempt,
  success, and failure records with the caller's session fields, the fully
  qualified target table, and the ingested row count, gated by the query log
  level like SQL execution logs.
- README and docs list the GizmoSQL MCP server among the integrations.

### Security
- Core edition rejects external tokens containing catalog access restrictions it
  cannot enforce, matching the existing unlicensed Enterprise behavior.

### Changed
- DuckDB statements without a user result set execute during GetFlightInfo,
  enabled by default with no flag. This covers DDL/DML, COPY/EXPORT,
  ATTACH/DETACH, and side-effecting statements such as transaction control,
  SET/RESET/USE, LOAD and VACUUM. Fetching the resulting execution ticket
  replays the cached result instead of repeating the write, and reusing a
  prepared statement creates a distinct execution each time.
- Prepared DDL/DML advertises an empty dataset schema, allowing Flight SQL JDBC
  clients to select the update RPC and report affected-row counts correctly.
  `executeQuery` on such statements is now refused by JDBC drivers, per the
  JDBC specification, instead of returning a synthetic count row.
- A prepared statement handle is serialized by a per-statement execution lock
  held for the life of a result stream; a concurrent rebind or re-execute of the
  same handle fails with "Prepared statement is busy" instead of racing.
- Session removal, prepared statement close, and BEGIN TRANSACTION hold their
  server- or session-wide mutexes only for the map update; DuckDB connection
  teardown, prepared statement release, and statement execution happen outside
  the lock so other sessions are never blocked on them.

### Fixed
- The session's active-statement handle, written by execution and read by
  cancellation on other threads, is now an atomically swapped pointer instead
  of a plain string, removing a data race between cancel and statement start.
- Per-session settings written by `SET` (`query_timeout`, `query_log_level`,
  `capture_query_profile`, `bypass_queue`, `max_queue_wait`, `session_tag`,
  `query_tag`) are stored lock-free as atomics or atomically swapped strings,
  so a SET racing another request on the same session can no longer produce a
  torn read.
- Completed execution tickets expire and evict in O(1) per write through an
  insertion-order queue, instead of scanning up to 1024 cached entries under
  the session lock on every eager DDL/DML execution.
- The metrics unclean-exit marker is maintained only by a read-write server;
  read-only instances sharing a database file no longer write it or raise
  false unclean-exit alerts.
- Metrics collection sections fail independently and sample server state
  first, so one throwing probe no longer blanks the session and queue gauges.
- Metrics floating-point counters work on the older Apple libc++ used by macOS
  CI through atomic compare/exchange, without introducing a shared mutex.
- Integration CI pulls the pinned MinIO test images from Quay after Docker Hub
  stopped serving the existing image references.
- Queued statements honor client cancellation and deadlines before acquiring a
  slot, preventing an abandoned eager write from starting later.
- Successful `KILL SESSION` commands no longer enqueue duplicate instrumentation
  statement records.
- SQLite reports NULL parameter binding failures instead of ignoring them.
- CLI tags and table metadata correctly quote embedded quotes. Table row counts
  use fully qualified identifiers and distinguish names shared across catalogs.
- The CLI joins its signal watcher before destroying the connection, synchronizes
  cancellation with disconnect, and bounds cancellation/session-close RPCs.
  SIGTERM no longer invokes unsafe gRPC cleanup from an asynchronous signal handler.
- Reinitializing the library without a valid license clears previous Enterprise
  entitlements, so a later server cannot inherit an earlier server's license.

## [1.38.5] - 2026-09-11

### Changed
- CI: the MinIO used by the instrumentation tests is pinned to the last
  published `minio/minio` and `minio/mc` images and the bucket is created
  from the `mc` image. MinIO archived its open-source projects and
  `dl.min.io` now answers HTTP 410 for the client binary, which broke the
  Linux jobs. `docker-compose.test.yml` is pinned the same way.

### Added
- `gizmosql_settings()` now reports the server's startup-only configuration
  alongside the runtime settings, so clients such as the GizmoSQL MCP server
  can adapt to the server's actual configuration: `gizmosql.version`,
  `edition`, `max_sessions`,
  `session_idle_timeout`, `backend`, `read_only`, `max_metadata_size`,
  `memory_limit`, `storage_version`, `allow_unsigned_extensions`,
  `admin_bypass_queue_default`, `health_check_interval_seconds`,
  `health_check_staleness_seconds`, `auth_log_level`, `session_log_level`,
  `instance_id`, `cluster_id` and `instance_tag`; plus, for admin sessions
  only (they name the system-managed catalogs), `enable_instrumentation`,
  `instrumentation_catalog`, `instrumentation_schema`,
  `enable_catalog_logging`, `log_catalog` and `log_schema`. Secrets, paths
  and endpoints are never reported. Two new columns say how a setting can be
  changed: `settable` (BOOLEAN, `false` when only a restart with a different
  flag changes it; `scope` then reads `STARTUP`) and `cli_flag`. `SET` on a
  startup-only setting fails with a message naming the flag and environment
  variable.

### Security
- System-managed catalogs (the instrumentation catalog and the catalog-logging
  catalog) are now hidden from every non-admin session in metadata listings,
  not only denied on read. Previously the visibility filter ran only when the
  session's token carried `catalog_access` rules (and the feature was
  licensed), so a non-admin service account with no rules saw
  `_gizmosql_instr` and its tables in Flight SQL `GetCatalogs` /
  `GetDbSchemas` / `GetTables` (hence in ADBC/JDBC/MCP schema browsers),
  `duckdb_databases()` / `duckdb_tables()`, `information_schema.*` and
  `SHOW DATABASES` / `SHOW ALL TABLES`, and then got "Only administrators can
  read the system-managed catalog" when it tried to use them. The hiding is
  unconditional for non-admins; admins are unaffected. Token `catalog_access`
  rules continue to work as before.

### Fixed
- Build on a Homebrew Mac with a newer `protobuf` formula installed (36.x)
  failed with "Protobuf C++ gencode is built with an incompatible version of
  Protobuf C++ headers/runtime" because `/opt/homebrew/include` (reached via
  `Boost_INCLUDE_DIRS`) shadowed the protobuf 31.x headers vendored by the
  Arrow superbuild. The vendored protobuf, gRPC and absl include directories
  are now prepended (`BEFORE PRIVATE`), the same treatment the vendored
  DuckDB headers already had.

## [1.38.4] - 2026-09-09

### Fixed
- CI: Linux release builds took 50-75 minutes per job (v1.38.2, v1.38.3)
  because the restored Arrow/DuckDB cache trees predated the superbuild-skip
  logic and carried no recorded input hash, so every run re-drove both
  superbuilds from source. Cache key generations bumped (`deps-v5`,
  `duckdb-v2`) so fresh trees with the hash stamp are saved and the skip
  fires again.
- CMake: a third-party superbuild is no longer skipped when its install
  output is missing. The OpenTelemetry/cpp-httplib superbuild trees are
  cached separately from the shared `build/third_party` install prefix, so
  a run could restore their "done" stamps without the installed libraries
  and fail to configure with `No OpenTelemetry static libraries found`. The
  configure/build/install stamps are now dropped so ExternalProject
  re-installs from the cached build tree.

### Added
- OpenTelemetry: emit `gizmosql.statement_queue.depth` (an async gauge, labeled
  `state=active|queued`) reporting live statement admission-queue depth, so an
  external control plane consuming the OTLP metrics export (`--otel-enabled`) can
  observe queue pressure without a SQL connection. Registered automatically
  whenever telemetry is enabled; a no-op otherwise.

### Changed
- `-adbc` Docker image tags now bundle `gizmosql-adbc` v2.0.13 (was v2.0.10),
  which fixes parameterized DDL/DML issued via `cursor.execute(sql, params)`
  being silently lost or interrupted (see the gizmosql-adbc 2.0.13 notes).

## [1.38.3] - 2026-09-09

### Fixed
- Bind parameters of Arrow's canonical `arrow.uuid` extension type (what
  pyarrow, pandas and polars send for UUID columns) now bind as native DuckDB
  `UUID` values on both the prepared-query and prepared-update paths. They
  previously fell into the generic `ToString()` fallback and failed with
  `Conversion Error: Could not convert string '[ ... ]' to INT128`. Other
  extension types are now unwrapped to their storage scalar instead of being
  stringified.

## [1.38.2] - 2026-09-07

### Added
- Boot log: the `CPU:` and `Memory:` lines now show the container's cgroup
  limits (cgroup v2 `cpu.max` / `memory.max`, v1 fallback) next to the host
  figures, and spell out DuckDB's resulting default `memory_limit` (80% of
  the lower value). `sysconf()` only sees the host, so a 476 GB-capped pod on a
  512 GB node used to log "Memory: 494.8 GB" while being OOM-killed — the
  numbers the engine actually works with were invisible. Diagnosing a
  customer OOM (2026-09-07) took a container experiment to learn them.

### Fixed
- Logging: `GIZMOSQL_LOG_SCOPE_STATUS` emitted its `function-scope-lifecycle`
  END line immediately after BEGIN — always with `duration_ms=0` and
  `status=error` — because the RAII scope guard was declared inside the
  `if (log level enabled)` block and so was destroyed at that block's closing
  brace, before the function body ran (and before callers set the status to
  `success`). The guard now lives at the enclosing function's scope; the
  enabled check is captured once at BEGIN and re-used by the guard. Affects
  every DEBUG-level `DuckDBStatement::*` / `DuckDBFlightSqlServer::*` scope
  log, which previously looked like every call failed instantly.

### Changed
- CI: build jobs normalize the mtimes of `third_party/` and `scripts/` right
  after checkout. git does not preserve mtimes, so a fresh checkout made
  `third_party/duckdb_extensions.cmake` look newer than the DuckDB build
  tree restored from cache; DuckDB's generated `build.ninja` lists it as a
  configure input, so ninja re-ran CMake and rebuilt ~600 DuckDB objects on
  a fully warm cache (stable channel, ~14 min per Linux job — the lts
  channel's DuckDB 1.4 build does not track that input). Diagnosed with a
  one-off `ninja -d explain` run against the restored cache.
- Build: the third-party superbuilds (Arrow, DuckDB, OpenTelemetry, jwt-cpp,
  cpp-httplib, replxx) are skipped entirely when their ExternalProject
  "done" stamp exists and the hash of their inputs (generated superbuild
  `CMakeLists.txt`, patch/config files, build type, generator) matches the
  hash recorded when the tree was built. ExternalProject otherwise re-drives
  update → configure → build → install on every configure, and DuckDB 1.5's
  configure regenerates sources that forced a ~600-object partial rebuild on
  a warm cache. A warm re-configure now takes under a second;
  `-DGIZMOSQL_FORCE_SUPERBUILDS=ON` bypasses the guard.
- CI: OpenTelemetry and cpp-httplib build trees (which live outside
  `build/third_party` because of their superbuild `PREFIX`) are now cached
  on Linux and macOS; OpenTelemetry was re-downloaded and rebuilt on every
  job before.

## [1.38.1] - 2026-09-02

### Changed
- `-adbc` image variants now bundle
  [gizmosql-adbc](https://github.com/gizmodata/gizmosql-adbc) v2.0.10
  (was v2.0.9): `Bind`/`BindStream` now auto-prepare, so driver managers
  without a prepare step (e.g. the Node.js `@apache-arrow/adbc-driver-manager`)
  can bind parameters; `dbapi.connect()` gained `catalog=` / `db_schema=`.
- CI: the third-party superbuilds (Arrow, DuckDB, OpenTelemetry, jwt-cpp,
  replxx, cpp-httplib, gflags) now set `UPDATE_DISCONNECTED` on their
  `ExternalProject_Add`. Without it CMake treats a git ExternalProject's
  update step as always out of date, so every configure re-ran
  update → patch → configure → build → install for each dependency even
  when the third-party caches were restored — the Linux jobs spent 20+
  minutes re-driving Arrow's configure inside the manylinux container on
  a fully warm cache. A restored cache is now a true no-op.

### Fixed
- **Bulk ingest of a typeless (Arrow `null`) column no longer fails table
  creation.** pandas produces an Arrow `null` column for an object column
  whose values are all `None` in the ingested chunk (typical when loading a
  sparse DataFrame in chunks with `mode="replace"` on the first one). The
  generated `CREATE TABLE` rendered it as a `"NULL"` column type, which
  DuckLake catalogs reject with `Failed to convert DuckDB type to DuckLake -
  unsupported type "NULL"` (plain DuckDB silently made it INTEGER, breaking
  later appends of strings). Such columns are now created as VARCHAR, so
  subsequent chunks carrying real values append cleanly. An empty Arrow
  struct column now fails with a clear message instead of a parser error.
- **Prepared-statement bind parameters are now converted with their types.**
  Bound Arrow values were stringified (`Scalar::ToString()`) before being
  handed to DuckDB, which caused three bugs reported from the Node.js ADBC
  driver: a **NULL parameter was stored as the string `'null'`**, a
  **dictionary-encoded string** (what Arrow JS `tableFromArrays` produces
  for string columns) was stored as a dump of the whole dictionary, and a
  **multi-row parameter batch** was flattened into one positional parameter
  list and rejected by DuckDB with `Parameter argument/count mismatch`.
  Bound values now become typed DuckDB values (NULLs, booleans, integers,
  floats, strings, binary, dates, times, timestamps, decimals; dictionaries
  are unwrapped; other types still fall back to text), and a multi-row
  batch on a prepared **update** executes once per row and reports the
  total affected count, per Flight SQL semantics. A multi-row batch on a
  prepared **query** is rejected with a clear error instead of a DuckDB
  parameter-count mismatch.
- **Preparing a query with an untyped placeholder (`SELECT ? AS x`) no
  longer fails** with `Unexpected error in RPC handling`. DuckDB only
  resolves such types at execution, and the Arrow schema conversion threw on
  the unresolved type. The prepare response now advertises VARCHAR for
  unresolved result and parameter columns; the `FlightInfo` returned after
  binding omits the schema (clients take it from the `DoGet` stream), and the
  stream carries the real types resolved from the bound values.


## [1.38.0] - 2026-08-27

### Added
- **Queries are interrupted when their client goes away.** The statement
  execute-wait loop now polls the Flight call's `is_cancelled()` and calls
  DuckDB `Interrupt()` when gRPC reports the peer gone — a killed client
  process (`kill -9`, OOM), a dropped connection, a cancelled `DoGet`, or a
  client-side deadline. Previously such a query ran to completion (or until
  `--query-timeout`) with nobody left to receive the result. Logged under
  `--print-queries` as `status=canceled reason=client_disconnected`,
  recorded as `cancelled` in instrumentation, and counted as `CANCELED` in
  the query metrics. Complements the explicit `CancelFlightInfo` path that
  gizmosql-jdbc and gizmosql-adbc ≥ 2.0.9 use for graceful cancels.
- **`-adbc` image variants now bundle GizmoData's Oracle, Db2 and Quack ADBC
  drivers** ([adbc-driver-oracle](https://github.com/gizmodata/adbc-driver-oracle)
  v0.4.2, [adbc-driver-db2](https://github.com/gizmodata/adbc-driver-db2)
  v0.1.11, [adbc-driver-quack](https://github.com/gizmodata/adbc-driver-quack)
  v0.1.0-alpha.11 for DuckDB's remote protocol) — pure Go, no Oracle Instant
  Client or IBM CLI required — installed to `/usr/local/lib` with driver
  manifests in `/etc/adbc/drivers` so they load by name (`oracle`, `db2`,
  `quack`) from any ADBC driver manager, DuckDB's ADBC
  extension, or a connection profile. The bundled gizmosql-adbc driver is
  bumped to v2.0.9 (server-side query cancellation).
- Integration tests for `--memory-limit` / `GIZMOSQL_MEMORY_LIMIT` plumbing
  and startup validation (contributed by @EmmS21 in #187).

### Changed
- **CI: warm third-party caches across releases.** GitHub Actions caches are
  only restorable from the run's own ref or the default branch, so with
  main's runs cancelled every release tag rebuilt Arrow (with bundled gRPC/
  protobuf/abseil), DuckDB + extensions and the portable OpenSSL/Boost from
  source on all 11 build jobs (~800 job-minutes for v1.37.1). Branch pushes
  now run the build jobs only when a dependency input changes (so `main`
  saves a fresh cache the next tag restores), the Arrow-and-friends cache is
  shared between the stable and LTS DuckDB channels with DuckDB cached
  separately per channel/version, the Windows vcpkg cache no longer keys on
  the workflow file, and superseded runs on the same branch are cancelled.
  `workflow_dispatch` (`force_build`) still builds unconditionally.
- **CI: third-party cache split now actually excludes DuckDB.** actions/cache
  archives a matched directory whole and ignores negations of its children,
  so the 1.38.0 "Arrow & friends" cache still contained DuckDB and the set
  blew past the 10 GB repo limit (evicting the macOS and Linux-arm64
  entries). The shared cache now globs `build/third_party/*` children
  individually so `!…/duckdb` applies, and tag runs no longer save caches
  (tag-scoped caches are unrestorable by any other ref and only evict
  main's).

### Fixed
- **`PRINT_QUERIES` env var is now honoured by `gizmosql_server` itself.** It
  was documented and mapped by the Docker start scripts, but the binary only
  read `--print-queries`. Follows the library-owned `std::optional<bool>`
  fallback pattern; an explicit CLI flag still wins.

## [1.37.1] - 2026-08-24

### Fixed
- **`-adbc` / `-slim-adbc` Docker images now bundle `gizmosql-adbc` v2.0.8**
  (was v2.0.6). Required alongside the 1.37.0 server: the driver's earlier
  geometry-aware ingest path re-typed interim columns with `ST_GeomFromWKB`
  unconditionally and failed against 1.37.0's server-side `GEOMETRY`
  handling (`No function matches 'st_geomfromwkb(GEOMETRY)'`); v2.0.8 only
  converts columns that actually landed as `BLOB`, so it works against both
  old and new servers. If you use `adbc-driver-gizmosql` outside these
  images, upgrade it to ≥ 2.0.8 for geometry ingest against GizmoSQL ≥ 1.37.0.

## [1.37.0] - 2026-08-24

### Changed
- **Bulk ingest (Flight SQL `DoPut` / ADBC `adbc_ingest`) is now streamed
  through DuckDB's Arrow scanner.** The incoming Arrow stream is exposed to
  DuckDB as an `arrow_scan` over a session-temporary view and loaded with a
  single `INSERT INTO <target> BY NAME SELECT * FROM <view>`, replacing the
  previous per-cell `duckdb::Value` conversion through an `Appender` and the
  interim temp table used for append mode. DuckDB's own vectorized
  Arrow→DuckDB conversion now applies to every type (nested types, decimals,
  timestamps with time zones, dictionaries), `BY NAME` fills defaults for
  columns the client didn't send in every mode, and row counts are verified
  against what the client streamed. Measured on TPC-H `lineitem` SF2
  (11,997,996 rows, 50k-row batches, Python ADBC over localhost): 36.0 s →
  5.0 s (0.33 → 2.39 M rows/s), identical checksums. Also documented the
  16 MB gRPC message cap for batch sizing in `docs/bulk_ingestion.md`.

### Fixed
- **Geometry columns now bulk-ingest as `GEOMETRY`, not `BLOB`, server-side**
  ([adbc-driver-gizmosql#5](https://github.com/gizmodata/adbc-driver-gizmosql/issues/5)).
  Arrow fields tagged with a `geoarrow.*` extension (what GizmoSQL itself
  emits for `GEOMETRY` columns) are created as `GEOMETRY` and materialized by
  DuckDB's Arrow scanner directly, so create-mode ingests get a real
  `GEOMETRY` column and append-mode ingests into an existing `GEOMETRY`
  column no longer fail on a blob→geometry cast. This fixes the behaviour for
  every client (JDBC, Go/C++/Python ADBC, `dbc`), not just the GizmoSQL ADBC
  driver's 2.0.1 client-side workaround, which is now redundant against this
  server version. Regression test covers create / append / replace with WKB
  round-trip.

## [1.36.1] - 2026-08-24

### Added
- **Special (pinned-DuckDB) releases.** A tag whose name contains `-duckdb`
  (e.g. `v1.36.1-duckdb1.5.4`) is built and published like a normal release
  but never displaces the regular one: no Docker `latest` retag, GitHub
  release marked non-latest pre-release, and the Homebrew tap, PyPI trigger
  and TestFlight upload are skipped. The Windows version resource
  (`FILEVERSION`) now tolerates the non-numeric tag suffix. See
  `docs/special_releases.md`.

### Fixed
- **`USE <catalog>` no longer fans out across every attached DuckLake catalog.**
  Before dispatching a `USE` (or a `SetSessionOptions` catalog change) to the
  catalog-permission check, GizmoSQL probed whether the catalog exists with
  `information_schema.schemata`, which enumerates the schemas of *every*
  attached catalog — opening one metadata-store connection per attached
  DuckLake/PostgreSQL catalog even though the statement names exactly one
  (400 attached catalogs → 400 PostgreSQL connections and ~8s per `USE`).
  The probe now uses `duckdb_databases()`, which is answered in-process and
  opens no remote connections. The two duplicated copies of the probe were
  merged into a single `CatalogExistsOnConnection()` helper. The Flight SQL
  `GetCatalogs` RPC had the same fan-out (it listed catalog names via
  `information_schema.schemata`) and now also uses `duckdb_databases()`.
- **Flight SQL `GetDbSchemas` / `GetTables` no longer fan out either.** These
  RPCs (what JDBC/ADBC clients such as DBeaver call to browse a catalog) went
  through `information_schema.schemata` / `information_schema.tables`, which
  DuckDB answers by enumerating *every* attached catalog regardless of the
  catalog filter. GizmoSQL now walks DuckDB's C++ catalog API on only the
  catalog(s) the request resolves to and hands the rows to the same SQL
  filters/ordering as before, so a `GetDbSchemas("x")` or `GetTables("x")`
  touches only catalog `x`. The internal table-existence check used by
  `CREATE TABLE ... IF NOT EXISTS` ingestion (`DoPut`) got the same treatment.
  The regression test also covers these RPCs.
- **Flight SQL `GetDbSchemas` with the catalog omitted now lists every
  attached catalog's schemas**, per the Flight SQL spec ("if omitted the
  catalog name should not be used to narrow the search"), instead of only the
  session's current database. This fixes ADBC `GetObjects(depth=db_schemas,
  catalog_filter=X)` — arrow-adbc's Flight SQL driver calls `GetDbSchemas`
  without a catalog and filters client-side, so non-current catalogs came
  back empty unless preceded by `USE X`. Named-catalog requests stay scoped
  to that one catalog. The GizmoSQL system catalog is excluded from the
  unfiltered listing, matching `GetTables`. New regression
  test `test_ducklake_catalog_fanout.cpp` (local-path and MinIO/S3 data
  variants) asserts the PostgreSQL session count for `USE` stays bounded.
- Docs: the component-version tables in `README.md` and `docs/index.md` now
  reflect the v1.36.0 dependency bumps (SQLite 3.53.4, OpenTelemetry C++
  1.28.0) — the Arrow row had been updated but these two rows were missed.
- Docker images: the bundled DuckDB CLI (`DUCKDB_VERSION` build-arg, for
  ad-hoc shell use inside the container) was still 1.5.4 on the stable
  channel after the v1.5.5 bump; now 1.5.5, matching the linked DuckDB.

## [1.36.0] - 2026-08-18

### Added
- **`--max-sessions` / `GIZMOSQL_MAX_SESSIONS`.** Launch-time cap on concurrent non-admin client sessions (DuckDB backend). `0` = unlimited (default). When the limit is reached, new non-admin sessions are rejected with a retriable Flight `UNAVAILABLE` error at session create (same pattern as graceful-drain rejects); existing sessions keep working. Admin-role sessions skip the cap so an operator can still connect (e.g. to `KILL SESSION`). Counts sessions/connections, not people. Closes [#108](https://github.com/gizmodata/gizmosql/issues/108).
- **`--session-idle-timeout` / `GIZMOSQL_SESSION_IDLE_TIMEOUT`.** Evict idle client sessions after N seconds without user SQL (DuckDB backend). `0` = off (default). Background sweeper reuses the existing session-removal path (client sees `Unauthenticated` / session not found — evicted). If an idle session is evicted, any work that was started but not committed is undone. Same audience as DuckDB Core session management. Closes [#141](https://github.com/gizmodata/gizmosql/issues/141).
- **`-adbc` images now bundle the native GizmoSQL ADBC driver**: the
  `-adbc` / `-slim-adbc` Docker image variants install
  [`gizmosql-adbc`](https://github.com/gizmodata/gizmosql-adbc)'s prebuilt
  shared library (from its GitHub release artifacts — the driver isn't in
  the `dbc` registry yet) with a driver manifest in `/etc/adbc/drivers`,
  so any ADBC driver manager in the container — including a GizmoSQL
  server's embedded DuckDB — can load it by name (`driver 'gizmosql'`).
  Pinned via the `GIZMOSQL_ADBC_VERSION` build arg (currently v2.0.6).
- New doc [`docs/adbc_duckdb_extension.md`](docs/adbc_duckdb_extension.md):
  querying GizmoSQL from DuckDB with Columnar's profile-based `adbc`
  community extension (reads *and* writes), using the native `gizmosql`
  driver — including a GizmoSQL-to-GizmoSQL example.

### Changed
- **Apache Arrow 25.0.1**: bumped the vendored Arrow from 25.0.0 to
  25.0.1 (patch release), including CI build-cache keys and version
  mentions in the docs.
- **Vendored dependency bumps**: OpenTelemetry C++ 1.25.0 → 1.28.0,
  cpp-httplib 0.37.0 → 0.53.1, SQLite 3.53.1 → 3.53.4, and gflags
  2.3.0 → 2.3.1. (Already current: nlohmann/json 3.12.0, jwt-cpp 0.7.2,
  replxx 0.0.4, DuckDB v1.5.5 stable / v1.4.5 LTS.)
- The [ADBC Scanner guide](docs/adbc_scanner_duckdb.md) now uses the
  native `gizmosql` ADBC driver (with `gizmosql://` URIs, TLS by default)
  instead of the generic `flightsql` driver, documents installing the
  driver from the `gizmosql-adbc` release artifacts, and adds a tested
  GizmoSQL-to-GizmoSQL federation example (ADBC Scanner running *inside*
  a GizmoSQL server).
- CI: the `ci` workflow now also runs on `pull_request`, so fork PRs get
  build + integration-test coverage before merge. Fork PR runs execute
  build/test only — signing, notarization, Docker registry logins, MSI
  packaging, and the iOS build are skipped on `pull_request` events (fork
  runs have no secrets). Same-repo PRs are skipped entirely since the
  existing push trigger already covers every branch. The repository's
  Actions policy now requires a maintainer (write access) to approve
  workflow runs for all outside collaborators.
- Docs/README: the Metabase integration now points to GizmoData's own
  [`metabase-gizmosql-driver`](https://github.com/gizmodata/metabase-gizmosql-driver)
  (v1.0.0, built on the GizmoSQL JDBC driver) instead of the upstream
  community Arrow Flight SQL driver.
- CI: bumped `actions/checkout` to v7, `actions/setup-python` to v7,
  `actions/cache` (incl. restore/save) to v6, and
  `docker/setup-qemu-action` to v4 — retiring Node 20-era action majors
  across all workflows.
- **ADBC driver 2.0**: docs, examples, and the integration-test
  `requirements.txt` now use [`adbc-driver-gizmosql`](https://pypi.org/project/adbc-driver-gizmosql/)
  2.x (the `<2.0.0` cap was removed), which is powered by the
  [native Go GizmoSQL ADBC driver](https://github.com/gizmodata/gizmosql-adbc)
  — same Python API, with DDL/DML immediate execution, `RETURNING`
  support, `gizmosql://` URIs (TLS by default), and OAuth/SSO provided by
  a shared driver library that also serves Go, C/C++, R, and any ADBC
  driver manager. Python examples updated to the `gizmosql://` scheme.

## [1.35.1] - 2026-07-23

### Fixed

- **`-adbc` images: bundled ADBC drivers are now discoverable by path-resolving consumers such as the DuckDB `snowflake` extension.** `dbc` installs drivers into versioned per-arch directories under `/etc/adbc/drivers/` that the extension's search paths (`/usr/local/lib`, `/usr/lib`, `~/.duckdb/extensions/...`) never see, so `snowflake_query()` failed with "ADBC Snowflake driver (libadbc_driver_snowflake.so) not found" even though the driver was present. Every bundled driver `.so` is now symlinked to a stable, version-independent path in `/usr/local/lib/`, and `SNOWFLAKE_ADBC_DRIVER_PATH=/usr/local/lib/libadbc_driver_snowflake.so` is baked into the image (some orchestrators cannot set container env vars at provision time).

## [1.35.0] - 2026-07-23

### Changed

- **Upgraded DuckDB (stable channel) from v1.5.4 to [v1.5.5](https://github.com/duckdb/duckdb/releases/tag/v1.5.5).** The iOS out-of-tree extension pins for `ducklake` and `httpfs` were re-synced to DuckDB v1.5.5's own pins; the iOS `postgres_scanner` pin remains intentionally decoupled (upstream's pin still requires an externally cross-compiled libpq). The LTS channel stays on DuckDB v1.4.5.

### Added

- **`--allow-unsigned-extensions` / `GIZMOSQL_ALLOW_UNSIGNED_EXTENSIONS`: allow loading unsigned DuckDB extensions** ([#184](https://github.com/gizmodata/gizmosql/issues/184)). DuckDB's `allow_unsigned_extensions` setting is GLOBAL_ONLY — it cannot be changed via `SET` or `INIT_SQL_COMMANDS` after the database is open — so it is now applied to DuckDB's `DBConfig` at startup, enabling e.g. locally mounted extension release bundles (`LOAD '/opt/paimon/paimon.duckdb_extension'`) on Linux/Docker. Also a new trailing `allow_unsigned_extensions` parameter on the `RunFlightSQLServer()` C API. The secure default remains **off**; enabling logs a startup WARNING, and an explicit CLI `false` overrides the env var. DuckDB backend only.

## [1.34.1] - 2026-07-22

### Fixed

- **Windows MSI: same-version rebuilds now upgrade in place.** `<MajorUpgrade>` now sets `AllowSameVersionUpgrades="yes"`, so reinstalling an MSI built from the same release version replaces the existing install instead of failing to trigger the upgrade logic. (`ProductVersion` itself was already correct here — it binds to the server exe's `VERSIONINFO` resource, which CMake stamps from the release git tag.)
- **Windows MSI: installer artwork no longer stretched.** The CI-generated WixUI banner and dialog bitmaps drew the square 1024x1024 GizmoSQL logo into hardcoded 4:1 boxes, squishing it, and placed the banner logo under the wizard page title. The logo is now drawn aspect-ratio-preserved — small on the right of the banner (clear of the title text) and in the left strip of the welcome dialog (clear of the text column).
- **Docs: Homebrew install instructions updated for Homebrew 6.0's tap-trust requirement.** Since June 2026, Homebrew requires third-party taps to be explicitly trusted (`brew trust gizmodata/tap`) before formulae can be installed from them; the README, install docs, and LTS-channel docs now include the trust step (with a note that older Homebrew versions can skip it).

## [1.34.0] - 2026-07-22

### Changed

- **Upgraded Apache Arrow from 23.0.1 to 25.0.0** (two releases: [24.0.0](https://arrow.apache.org/blog/2026/04/21/24.0.0-release/) and [25.0.0](https://arrow.apache.org/blog/2026/07/10/25.0.0-release/)). Highlights that matter to GizmoSQL users:
  - **Flight SQL protocol groundwork for retiring client-side DML/DDL detection.** The protocol now lets servers declare at prepare time whether a statement returns a result set (`is_update` on `ActionCreatePreparedStatementResult`, [apache/arrow#49498](https://github.com/apache/arrow/pull/49498)) — the first step toward GizmoSQL client drivers dropping query-vs-update text sniffing for prepared statements. Adoption lands as the ecosystem catches up: the field is protobuf-only in Arrow 25's C++ release (not yet exposed in the C++ Flight SQL server API, so GizmoSQL cannot populate it yet), while Arrow Java has already merged client support.
  - **Stricter Arrow IPC validation**: the IPC reader now rejects malformed streams and files it previously tolerated — a hardening win for a network-facing server. Note that a non-conforming client producing sloppy IPC could newly see rejections.
  - **A formal Arrow security model**: the Arrow project published project-wide and C++-specific security documentation covering guarantees when handling untrusted Arrow data — relevant to GizmoSQL since Arrow is our entire wire format.
  - **Refreshed bundled gRPC/protobuf stack**, bringing the server's network layer up to current security patch levels.
  - **ARM64 SVE runtime dispatch**: Arrow's vectorized routines now use SVE on capable ARM CPUs (e.g. AWS Graviton 3/4) — a modest boost for GizmoSQL's arm64 builds on the Flight data path.

  Build notes: two of the three local Arrow source patches (the macOS c-ares `set_target_properties` fix and the `cctools_ld` libtool-detection regex) were fixed upstream and now no-op; the MSVC SSE-defines guard still applies.

### Added

- **Full per-execution timeline in instrumentation: `sql_executions` now records five timestamps and two durations.** New columns `fetch_start_time` (first result batch delivered to the client; NULL if none; can precede `execution_end_time` since results stream), `fetch_end_time` (last batch delivered), `cursor_close_time` (client released the statement/stream), and `total_duration_ms` (`fetch_end_time - execution_start_time`, i.e. execution through result delivery) join the existing `enqueue_time`/`execution_start_time`/`execution_end_time`/`duration_ms`, so queue wait, engine time, time-to-first-row, fetch phase, and idle-open-cursor time are all derivable by subtraction. Added via `ADD COLUMN IF NOT EXISTS` migrations on all backends (file, PostgreSQL, DuckLake); exposed in the `session_activity` and `execution_details` views, with `avg_total_duration_ms`/`max_total_duration_ms` added to `session_stats`.
- **`cluster_id` is now exposed in the instrumentation `session_activity` and `active_sessions` views.** Both views carry the owning instance's `cluster_id` (from `--cluster-id` / `GIZMOSQL_CLUSTER_ID`; NULL when unset), so activity can be filtered or grouped per cluster in multi-instance deployments. New view columns are appended at the end of each view's column list so existing PostgreSQL-backed catalogs upgrade in place via `CREATE OR REPLACE VIEW`.

### Fixed

- **Instrumentation `sql_executions.execution_end_time` was wildly inconsistent with `duration_ms` (e.g. `duration_ms = 5` for a start→end span of over an hour).** The two columns measured different events: `duration_ms` was stamped when the engine finished executing, while `execution_end_time` was stamped when the statement was finally closed or re-executed — for a client holding the statement open, hours after the query finished (that moment is still recorded, now under its honest name: `cursor_close_time`). `execution_end_time` now marks when the **engine** finished and is derived as `execution_start_time + duration_ms`, so `end - start` always equals `duration_ms` exactly; the result-delivery phase is tracked separately by `fetch_end_time`/`total_duration_ms`. Timestamps are computed from wall-clock offsets captured synchronously, so instrumentation write-queue latency can no longer skew them.

## [1.33.0] - 2026-07-07

### Added

- **Health checks now detect a *hung* health-check query, not just a failing one.** Previously the background health checker ran the configured query (`--health-check-query`, default `SELECT 1`) with no timeout: if the query hung — e.g. `SHOW DATABASES` against a wedged attached catalog — the checker thread blocked forever, the cached status froze at its last value (usually `SERVING`), and Kubernetes kept probing a healthy-looking but wedged instance. Health status is now **staleness-aware**: if no health check has *completed* within the staleness threshold, `Check`/`Watch` report `NOT_SERVING` (with a one-time warning log per stall), and status recovers automatically if the query eventually completes successfully. Two new knobs tune this: `--health-check-interval-seconds` / `GIZMOSQL_HEALTH_CHECK_INTERVAL_SECONDS` (seconds between checks, default `5`) and `--health-check-staleness-seconds` / `GIZMOSQL_HEALTH_CHECK_STALENESS_SECONDS` (the hung-check grace period, default `3 ×` the interval, i.e. `15s`); both are also new trailing parameters on the `RunFlightSQLServer()` C API. Also: each health-check execution is now logged at `DEBUG` with its duration and result; a *successful* check that takes longer than the staleness threshold logs a `WARNING` (the effective status would flap SERVING ↔ NOT_SERVING — raise the threshold or use a faster query); a health query hung **at startup** no longer blocks server start (the server starts `NOT_SERVING` after the staleness window and logs a warning); and shutdown no longer hangs waiting on a stuck checker thread (it is detached after a short grace). Watch streams push the staleness-driven `NOT_SERVING` transition to subscribers as well.

### Fixed

- **Docs: the server-options table rendered the wrong defaults for `--log-level`, `--log-format`, and `--access-log`.** Unescaped `|` characters inside the Description cells (`text|json`, `debug|info|…`, `on|off`) split those rows into extra Markdown columns, shifting e.g. `json` into `--log-format`'s Default column on the rendered docs site. The actual defaults were always `info` / `text` / `off`; the pipes are now escaped so the table renders correctly.

## [1.32.0] - 2026-06-19

### Added

- **Graceful shutdown is now live-adjustable — no restart required.** Both knobs are exposed in the `gizmosql_settings()` view and can be changed at runtime with `SET GLOBAL` (admin only), matching how `gizmosql.query_timeout` and the statement-queue settings already work: `SET GLOBAL gizmosql.graceful_shutdown = true|false` toggles drain-on-signal, and `SET GLOBAL gizmosql.shutdown_grace_period_seconds = <n>` changes the drain cap. The `--graceful-shutdown` / `--shutdown-grace-period-seconds` CLI flags (and their env vars) still set the boot-time values. The grace cap is re-read on every drain-loop iteration, so it can be raised or lowered **mid-drain**; the enable flag is latched at the moment the first SIGINT/SIGTERM arrives. To support live enabling, the drain watcher + signal handlers are now installed unconditionally at startup (a disabled flag stops the server immediately on signal, as before, so default behavior is unchanged). See [Graceful Shutdown](https://docs.gizmosql.com/graceful_shutdown.md).

### Fixed

- **Graceful shutdown now actually triggers on a real `SIGINT`/`SIGTERM`.** In v1.31.0 the drain was only ever reached via the programmatic `RequestGracefulShutdown()` C-API entry point (the only path the tests exercised). On a genuine Ctrl-C / `SIGTERM`, Arrow Flight's `Serve()` re-installed its own signal handlers (clobbering GizmoSQL's) and shut the gRPC transport down directly, which **blocked until the in-flight query finished** and bypassed the drain entirely — new statements were not rejected with the `"shutting down"` error and no drain progress was logged. GizmoSQL now clears Arrow's shutdown-on-signal list before `Serve()`, so its own always-on drain watcher owns every shutdown path (graceful and immediate). Adds a regression test that drives the drain with a real `SIGTERM` rather than the programmatic call.
- **Forced shutdown (grace-period elapsed / second signal) now actually stops the server promptly.** Previously a "force" only called gRPC's `Shutdown()`, which **waits** for synchronous query handlers to finish rather than preempting them — so the server still blocked until the straggler query completed (defeating the whole point of the grace cap). The forced path now **interrupts every in-flight query** (the same mechanism as `KILL SESSION`) before shutting the transport down, so normal queries abort within a fraction of a second and the server stops at the cap. (Operations that ignore DuckDB's interrupt flag, such as `sleep_ms()`, still run to completion — only `SIGKILL` stops those.) Adds regression tests for both the grace-period-elapsed and second-signal force paths.

## [1.31.1] - 2026-06-18

### Added

- **`gizmosql_server --print-duckdb-version`** — prints the version of the linked DuckDB library (e.g. `v1.5.4`) and exits. Handy for scripts/CI and for telling the stable and LTS channels apart at a glance (they pin different DuckDB releases). See [LTS Channel](https://docs.gizmosql.com/lts_channel.md).

### Fixed

- **Outbound HTTPS (JWKS / OAuth) now verifies TLS against the system CA bundle — fixes `SSL server verification failed` on the portable/Docker builds.** Since v1.30.0 (the portable-Linux / `manylinux_2_28` migration), the release binaries statically link a self-built OpenSSL whose compiled-in default CA directory (`OPENSSLDIR`) is a build-time path that does not exist at runtime. As a result, every outbound HTTPS request from the server-side **JWKS/OIDC discovery + key fetch** and **OAuth token exchange**, and the **client's OAuth login flow**, failed certificate verification — e.g. `Failed to auto-discover JWKS from issuer …: SSL server verification failed`. (`curl` inside the same container worked because it uses the distro's OpenSSL.) All three cpp-httplib clients now explicitly load the system CA bundle (`/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/tls/certs/ca-bundle.crt`, …, honoring `$SSL_CERT_FILE`), so TLS verification works on Debian/Ubuntu, RHEL/Amazon Linux, SUSE, and macOS regardless of the static OpenSSL's `OPENSSLDIR`. The Docker images also set `SSL_CERT_FILE`/`SSL_CERT_DIR` as defense-in-depth. Adds a `gizmosql_server --verify-tls <url>` diagnostic (a verified HTTPS GET via the same path), now exercised against a real public OIDC endpoint in the Debian + Amazon Linux portable-binary smoke tests so a CA-trust regression turns CI red.

## [1.31.0] - 2026-06-17

### Added

- **New `-adbc` Docker image tags: GizmoSQL with a curated set of public ADBC drivers bundled in.** Each release now also publishes ADBC-bundled variants of the stable image as additional tags on the existing `gizmodata/gizmosql` repos (Docker Hub + GHCR): `:latest-adbc` / `:<version>-adbc` (on the full base) and `:latest-slim-adbc` / `:<version>-slim-adbc` (on the slim base). The drivers are installed system-wide to `/etc/adbc/drivers` via [`dbc`](https://columnar.tech/dbc/) and cover the publicly available connectors — `bigquery`, `databricks`, `exasol`, `flightsql`, `mssql`, `mysql`, `postgresql`, `redshift`, `snowflake`, and `trino` (intentionally excluding `datafusion`/`sqlite`/`duckdb`, which GizmoSQL already speaks natively, and the private-registry `oracle`/`teradata` drivers). Built multi-arch (`linux/amd64`, `linux/arm64`) with SLSA provenance + SBOM attestations, layered on top of the just-released base tags. See `Dockerfile-adbc.ci`.
- **Graceful shutdown: drain in-flight queries on SIGINT/SIGTERM (`--graceful-shutdown`).** Opt-in via `--graceful-shutdown` / `GIZMOSQL_GRACEFUL_SHUTDOWN`. When enabled, the first SIGINT/SIGTERM no longer stops the server immediately; instead it enters a **draining** state: already-running queries and their in-progress result fetches are allowed to finish (or hit their per-query timeout), while **new sessions and new statements are rejected** with a retriable `UNAVAILABLE` error (`"GizmoSQL instance is shutting down"`). Once all in-flight work drains, the server stops on its own. A second signal forces an immediate stop. The maximum drain time is capped by `--shutdown-grace-period-seconds` / `GIZMOSQL_SHUTDOWN_GRACE_PERIOD_SECONDS` (default **300s**; `0` = wait indefinitely), after which any stragglers are interrupted and the server stops. This is primarily for Kubernetes/container deployments — set the pod's `terminationGracePeriodSeconds` ≥ the grace period so the orchestrator's SIGKILL does not preempt the drain. The library C API gains a matching `RequestGracefulShutdown()` entry point. Default behavior is unchanged when the flag is not set (immediate shutdown). See [Graceful Shutdown](https://docs.gizmosql.com/graceful_shutdown.md).

### Security

- **Admin-command gating: dangerous instance-level commands now require the `admin` role.** A rudimentary, always-on guardrail ahead of the full GizmoSQL 2.0 RBAC model. For **non-admin** sessions, the server now rejects (with a permission error) `ATTACH`/`DETACH`, `SET GLOBAL`/`RESET GLOBAL` (and dangerous bare `SET` of global-only settings like `memory_limit`/`threads`/`enable_external_access`), `INSTALL`/`LOAD` extensions, `CHECKPOINT`, `EXPORT DATABASE`/`IMPORT DATABASE` (any destination — full-database egress/ingress), `COPY` to/from the **local** filesystem, the `read_*`/`glob`/`sniff_csv` table functions reading the **local** filesystem (at any nesting), local-path replacement scans (`SELECT * FROM '/path'`), `CREATE SECRET`/`DROP SECRET` (all variants — secrets hold credentials), and `duckdb_secrets()`. Remote object-storage/HTTP paths (`s3://`, `gs://`, `https://`, …) remain allowed for `read_*`/`COPY` (bounded reads/writes), but **not** for `EXPORT`/`IMPORT DATABASE`. Detection is parser-based (robust to whitespace/comments/case/nesting). **Basic-auth (username/password) users are unaffected — they are always `admin`** — so this only impacts token/SSO deployments that mint non-admin roles. Without it, a non-admin token user could detach a DuckLake catalog, read arbitrary local files, or change global server settings. See [Admin Command Gating](https://docs.gizmosql.com/admin_command_gating.md).

## [1.30.2] - 2026-06-17

### Fixed

- **AWS CLI on the default `PATH` is no longer broken in the full Docker image.** `aws --version` failed with `Failed to load Python shared library '/usr/local/bin/libpython3.14.so.1.0'` on both `amd64` and `arm64`. The multi-stage `Dockerfile.ci` (introduced in v1.27.0 for Docker Scout hardening) copied `/usr/local/bin/aws` and `/usr/local/bin/aws_completer` from the builder stage with `COPY --from`, which **dereferences symlinks** — landing the 8.9 MB standalone PyInstaller launcher in `/usr/local/bin` as a regular file, detached from the `libpython` bundled under `/usr/local/aws-cli/v2/current/dist/`. The launcher then looked for its shared library next to itself (where it does not exist). The final stage now recreates these as symlinks into `/usr/local/aws-cli/v2/current/bin` (exactly as the aws-cli v2 installer lays them out), so `aws` works on the default `PATH` again. `azcopy`, `az`, and the `duckdb` CLI were unaffected (genuine standalone binaries). Regression affected v1.27.0 through v1.30.1.

### Changed

- **CI: cleared Node-20-runtime deprecation warnings where an upgrade exists.** Bumped `actions/download-artifact@v7` → `@v8` (a straggler; the other five uses were already on v8), `docker/setup-buildx-action@v3` → `@v4`, and `softprops/action-gh-release@v2` → `@v3` — all now run on Node 24. Two third-party actions (`ilammy/msvc-dev-cmd`, `threeal/cmake-action`) still emit the warning because their latest releases (v1.13.0 and v2.1.0, both 2024) target Node 20 and no Node-24 release exists upstream yet; these will clear once those maintainers update.

## [1.30.1] - 2026-06-17

### Changed

- **Upgraded DuckDB to v1.5.4 (stable channel) and v1.4.5 (LTS channel).** Both are upstream bugfix releases shipped on 2026-06-17 (DuckDB v1.5.3 → v1.5.4, v1.4.4 → v1.4.5). The iOS extension pins (`ducklake`, `httpfs`) were re-synced to match DuckDB's own pins for the v1.5.4 release; `postgres_scanner` remains intentionally pinned to the v1.5.2-era commit (it links cleanly against v1.5.4, since these are ABI-compatible patch releases).
- **Documentation site migrated from Docsify to MkDocs Material for SEO/AEO.** [docs.gizmosql.com](https://docs.gizmosql.com) is now pre-rendered static HTML built with [MkDocs Material](https://squidfunk.github.io/mkdocs-material/) instead of client-side-rendered Docsify. Every page now has a real URL (`/quickstart/` instead of `/#/quickstart`) with full HTML content, a per-page `<title>`, and a generated `sitemap.xml` — so search engines can index individual pages and AI crawlers (which don't execute JavaScript) can read the docs at all. The raw Markdown sources are also published alongside the HTML (e.g. `/quickstart.md`) and indexed in a new [`llms.txt`](https://docs.gizmosql.com/llms.txt) for answer engines. Legacy `/#/page` links are redirected client-side to the new URLs. The docs CI build now runs `mkdocs build --strict`, which fails on broken internal links and anchors.

## [1.30.0] - 2026-06-12

### Added

- **Windows ARM64 builds** — native `arm64` Windows binaries (for Snapdragon X-class and other Windows-on-Arm machines) now ship alongside the existing `amd64` ones, in both the stable and LTS channels: signed CLI zips (`gizmosql_cli_windows_arm64.zip`, `gizmosql_cli_windows_arm64_lts.zip`) and signed MSI installers (`GizmoSQL-arm64.msi`, `GizmoSQL-arm64-lts.msi`), all with build-provenance attestations. Built natively on GitHub's `windows-11-arm` hosted runners (no cross-compilation), with the integration test suite running on ARM64 in CI. The MSI now packages the VC++ runtime DLLs captured from the build runner's VC redist (matching the binary architecture) instead of the MSI runner's x64 `System32` copies.

### Fixed

- **Linux release binaries now run out of the box on Raspberry Pi OS, Amazon Linux 2023, Ubuntu 20.04+, and Debian 11+.** The Linux CLI binaries (both arches, both channels) are now compiled in a `manylinux_2_28` container (AlmaLinux 8, glibc 2.28 baseline, gcc-toolset-14) instead of directly on the Ubuntu 24.04 runners — previously they required `GLIBC_2.38` / `GLIBCXX_3.4.32`, which made them fail on any distro older than ~mid-2024 (e.g. Raspberry Pi OS bookworm, Amazon Linux 2023) with "GLIBC_2.38 not found". No performance impact: the same gcc 14 code generation is used, and glibc selects its optimized routines at runtime on the target machine (IFUNC). CI now enforces the glibc 2.28 ceiling on every build (symbol-version check in `scripts/build_portable_linux.sh`) and smoke-tests the produced binaries in `debian:bookworm` (the Raspberry Pi OS userland) and `amazonlinux:2023` containers, so a portability regression can never ship silently.

### Changed

- **Quick Start version auto-sync now happens at docs-publish time instead of via a commit to `main`.** The `deploy-docs` workflow runs `scripts/update_docs_version.sh` against the latest release tag right before publishing GitHub Pages, and is triggered after a successful release via `workflow_run`. This replaces the `sync-docs-version` CI job, which tried to push the version bump to `main` and was rejected by the branch-protection ruleset (`github-actions[bot]` is not exempt). The live docs always reflect the newest release with no secrets and no push to the protected branch.

## [1.29.0] - 2026-06-09

### Added

- **`--license-key` / `GIZMOSQL_LICENSE_KEY` — supply the Enterprise license as an inline JWT value.** *[Enterprise]* Operators can now pass the literal license JWT directly instead of a file path, which is convenient for container/secret-manager deployments that inject secrets as environment variables. The existing `--license-key-file` / `GIZMOSQL_LICENSE_KEY_FILE` continues to work unchanged; when both are provided the inline key takes precedence and a warning is logged that the file is ignored. Available via the CLI flag, env var, and the `RunFlightSQLServer()` library API (new `license_key` parameter, defaulted for backward compatibility). Implemented as `LicenseManager::LoadLicenseFromString()` + a second argument to `EnterpriseFeatures::Initialize()`.
- **Quick Start docs now auto-track the latest release.** The example server-startup banner and `GIZMOSQL_VERSION()` output in `docs/quickstart.md` are rewritten to the released version by `scripts/update_docs_version.sh` at docs-publish time. The Quick Start also now notes that starting a second server on the default port `31337` fails with an "address already in use" error, and how to pick a different `--port`.

### Changed

- Updated the Quick Start example version strings from `v1.25.1` to `v1.29.0`.

## [1.28.0] - 2026-06-03

### Added

- **Catalog logging — fork server logs to an attached catalog** [Enterprise]. Server logs can now be written to a `logs` table in an attached catalog (**file-based DuckDB**, **PostgreSQL**, or **DuckLake**) **in addition to** stdout/file — the same log stream, forked. Because logs are append-only, DuckLake is a fine fit here (no concurrent-UPDATE hazard, unlike instrumentation). The `logs` table mirrors the JSON log shape: the popular/queryable fields are promoted to typed columns (`log_time TIMESTAMPTZ`, `level`, `instance_id`, `cluster_id`, `session_id`, `username`, `role`, `peer`, `component`, `trace_id`, `span_id`, `pid`, `tid`, `source_file`, `source_line`, `func`, `message`) and everything else rides along in a `fields` JSON catch-all. There is no primary key (append-only); file-based DuckDB and PostgreSQL also get indexes on `log_time` and the common filter columns so time-range queries and time-based retention deletes stay fast. Writes happen on a dedicated connection + writer thread off the session path (bounded, drop-and-count queue; each batch in an explicit transaction — never auto-commit), so a slow/unreachable log catalog can never block or fail a client query. Like the instrumentation catalog, **the log catalog is system-managed: readable only by admins, never client-writable, and cannot be `DETACH`ed**. Backend is auto-detected (`duckdb_databases().type`). Gated on the `instrumentation` Enterprise license feature.
  - `--enable-catalog-logging` / `GIZMOSQL_ENABLE_CATALOG_LOGGING` — turn it on.
  - `--log-catalog` / `GIZMOSQL_LOG_CATALOG` — name of a pre-attached catalog (attach it via `--init-sql-commands`); empty selects a file-based default catalog (`_gizmosql_logs`) the server attaches itself.
  - `--log-schema` / `GIZMOSQL_LOG_SCHEMA` — schema within the catalog (default `main`).
  - `--log-catalog-db-path` / `GIZMOSQL_LOG_DB_PATH` — file path for the file-based default log database (defaults to `gizmosql_logs.db` beside the main database).
- **Cluster grouping ID** [Enterprise]. A new optional `--cluster-id` / `GIZMOSQL_CLUSTER_ID` (must be a UUID) tags a server as part of a logical cluster. When set, it is recorded on the instrumentation `instances` row (new nullable `cluster_id UUID` column), injected into **every** log entry (stdout/file and the catalog `logs` table), and exposed to SQL via a new **`GIZMOSQL_CURRENT_CLUSTER()`** pseudo-function (returns the cluster UUID, or `NULL` when unset) — the cluster analog of `GIZMOSQL_CURRENT_INSTANCE()`. This lets logs and instrumentation across all instances of a cluster be filtered and correlated together.
- **PostgreSQL-backed instrumentation** [Enterprise]. Instrumentation can now target a plain **PostgreSQL** database as its catalog — the recommended store for multi-instance deployments where several GizmoSQL servers share one instrumentation catalog. Attach a PostgreSQL database in `--init-sql-commands` (e.g. `ATTACH 'host=… dbname=… user=…' AS instr (TYPE postgres)`) and point `--instrumentation-catalog` at it; GizmoSQL **auto-detects** the backend (via `duckdb_databases().type`) and builds a full relational schema. Unlike DuckLake, PostgreSQL has row-level MVCC: each instance writes its own (disjoint) rows, so concurrent instances don't conflict and finalize/stop updates aren't lost to cross-instance contention (the DuckLake failure mode). The schema adds:
  - **Primary keys** on every table and **foreign keys with `ON DELETE CASCADE`**, so time-based retention pruning is a single delete on the parent — `DELETE FROM <catalog>.<schema>.instances WHERE stop_time < <cutoff>` cascades to that instance's sessions, statements, and executions.
  - **`CHECK` constraints** on the status columns (instance/session/execution status).
  - **Indexes** on every foreign-key column and every `TIMESTAMPTZ` lifecycle column (start/stop/created/execution/enqueue times), so time-range queries and time-based deletes stay fast.
  - PostgreSQL objects are created with native SQL via `postgres_execute()` (bypassing DuckDB's DDL translation), and the convenience views (`session_activity`, `active_sessions`, `session_stats`, `execution_details`) use portable SQL. JSON-valued columns (tags, query profile) are stored as `VARCHAR` on PostgreSQL — they hold JSON strings; query them with a `::json` cast.
- **Constraints and indexes restored for file-based instrumentation** [Enterprise]. The default file-based (DuckDB) instrumentation database now also gets primary keys, `CHECK` constraints on status columns, and indexes on foreign-key and `TIMESTAMPTZ` columns — all of which had been removed for DuckLake compatibility. (Foreign keys are added on PostgreSQL but **not** on DuckDB, which implements UPDATE as delete+insert and so rejects updates to a still-referenced parent row, which the instrumentation lifecycle performs.) New constraints apply to newly-created instrumentation databases; existing databases keep working and pick up the indexes.

### Deprecated

- **DuckLake-backed instrumentation** [Enterprise]. Using a DuckLake catalog as the instrumentation store is **deprecated**. DuckLake's table-level optimistic concurrency cannot reliably absorb concurrent UPDATEs from multiple GizmoSQL instances sharing one catalog: a finalize/stop UPDATE that loses a commit conflict is silently dropped, leaving records **permanently stuck** (e.g. an execution stuck at `status='executing'`, never cleaned up in shared-catalog mode). The server now logs a startup **WARNING** when instrumentation resolves to a DuckLake catalog. Use the default **file-based** instrumentation (single instance) or a plain **PostgreSQL** catalog (multiple instances) instead. DuckLake support remains until the upstream concurrent-UPDATE issue is resolved — data loss is not acceptable for observability.

### Fixed

- **Instrumentation writes are now explicitly transactional** [Enterprise]. The dedicated instrumentation writer thread previously executed each queued write under DuckDB's implicit auto-commit. It now wraps each write in an **explicit transaction** with a guaranteed `COMMIT` on success and `ROLLBACK` on error (RAII-guarded), giving a deterministic commit boundary so the writer connection is never left parked inside an open transaction between writes. This matters when instrumentation targets an external **DuckLake catalog backed by PostgreSQL**: a writer connection sitting on an unclosed catalog transaction across its idle wait can surface as a long-lived **`idle in transaction`** session on the PostgreSQL catalog. A failed write is isolated to its own transaction and never affects the writes queued around it.

## [1.27.1] - 2026-06-02

### Changed

- **Statement queuing now hard-errors at startup when configured without a license** [Enterprise]. Previously, setting `--max-concurrent-statements` (or `--max-queued-statements` / `--max-queue-wait`, or their `GIZMOSQL_*` env vars) on a server without the `statement_queue` Enterprise feature was **silently ignored** — the cap was unenforced (fail-open), so an operator who set a concurrency limit *for protection* was unknowingly running with unlimited concurrency, and could be taken down by exactly the overload the limit was meant to prevent. The server now **refuses to start with a clear error** in that case, consistent with the existing instrumentation / `--instance-tag` startup checks and with the runtime `SET GLOBAL gizmosql.max_concurrent_statements` license check (which already rejected unlicensed use). The per-statement admission path still fails open as a defensive backstop, so a license issue never *rejects an in-flight query*. **Upgrade note:** if you were running an unlicensed server with a statement-queue flag set (relying on the old silent fail-open), it will now fail to start — unset those flag(s) to run with unlimited concurrency, or use a license that includes the `statement_queue` feature.

## [1.27.0] - 2026-06-02

### Added

- **Query profile capture** [Enterprise]. Optionally persists DuckDB's per-query profile (operator tree, timings, cardinalities, memory) into the instrumentation `sql_executions.query_profile` column as **DuckDB's native profiling JSON** (verbatim `QueryProfiler::ToJSON()`), suitable for a future graphical query-plan viewer. DuckDB's profiler is per-connection and last-write-wins, but because GizmoSQL runs exactly one statement at a time per connection and never shares a session across users, the profile is harvested synchronously right after execution — before the next statement clobbers it. Opt-in and controllable at server / session / global scope, mirroring `query_log_level`:
  - `--capture-query-profile` / `GIZMOSQL_CAPTURE_QUERY_PROFILE` — server default: `off` (default), `standard` (per-operator profile), or `detailed` (also times each expression). Library parameter `capture_query_profile` on `RunFlightSQLServer()`.
  - `SET [SESSION|GLOBAL] gizmosql.capture_query_profile = 'off'|'standard'|'detailed'` — per-session override (any user) or live server-wide change (`SET GLOBAL`, admin only).
  - Overhead is opt-in: `off` adds nothing; `standard` is negligible on real workloads; `detailed` adds ~15–20% only on expression-heavy queries. Requires instrumentation + a valid Enterprise license (the `instrumentation` feature). The `query_profile` column is added via an additive `ALTER TABLE … ADD COLUMN IF NOT EXISTS` migration and surfaced in the `session_activity` and `execution_details` views. Works on both the stable (DuckDB v1.5) and LTS (v1.4) channels.
- **Statement queuing** [Enterprise]. Caps the number of SQL statements executing concurrently; statements beyond the limit queue (block) until a slot frees. Queued statements are admitted in strict **FIFO** order — when a slot opens it goes to the longest-waiting statement and fresh arrivals never barge ahead, so no statement is starved under sustained load. To JDBC/ADBC/ODBC clients a queued statement is indistinguishable from a slow-executing one, so no client changes are needed. Internal/metadata introspection queries are exempt (they never consume a slot). Enforcement requires a valid Enterprise license with the `statement_queue` feature; without it the limits are unenforced — the feature **fails open**, so a missing or expired license never blocks queries. All knobs are available as CLI flags, env vars (for container deployments), and `RunFlightSQLServer()` library parameters:
  - `--max-concurrent-statements` / `GIZMOSQL_MAX_CONCURRENT_STATEMENTS` — execution slots. `0` = unlimited (default; queue disabled).
  - `--max-queued-statements` / `GIZMOSQL_MAX_QUEUED_STATEMENTS` — waiter bound; statements beyond it are rejected with a retriable Flight `UNAVAILABLE` rather than queued. `-1` (default) auto-sizes to 8× the concurrency limit; `0` = unbounded.
  - `--max-queue-wait` / `GIZMOSQL_MAX_QUEUE_WAIT` — seconds a statement may wait before being rejected. `-1` (default) = 300s; `0` = wait indefinitely.
  - `--admin-bypass-queue-default` / `GIZMOSQL_ADMIN_BYPASS_QUEUE_DEFAULT` (default `true`) — admin-role sessions bypass the queue by default so diagnostics and `KILL SESSION` are never stranded behind a saturated queue. Any session can run `SET SESSION gizmosql.bypass_queue = <bool>` (only admins may enable it).
  - `KILL SESSION` interrupts a **queued** statement immediately: the admission wait is interruptible, so a killed statement abandons the queue at once (without waiting for a slot it will never use) and is recorded as `cancelled`, rather than running to completion once a slot frees.
- **`--memory-limit` / `GIZMOSQL_MEMORY_LIMIT`.** Passthrough to DuckDB's `memory_limit` setting (e.g. `8GB`, `75%`), now a first-class server flag/env var instead of only reachable via `--init-sql-commands`. Empty (the default) leaves DuckDB's built-in default in place (80% of physical RAM). Global/instance-wide; ignored for the SQLite backend. Pairs with statement queuing — set the memory budget, then size concurrency to fit it.
- **gRPC server keepalive.** The Flight gRPC server now sends periodic keepalive pings and is permissive about client-initiated pings, so long-lived or queued streams aren't dropped by a load-balancer/proxy idle timeout (AWS NLB ~350s, Azure ~4min).
- **`SET gizmosql.*` accepts unquoted boolean keywords.** `SET ... = true` / `= false` now work (DuckDB's grammar represents these as a cast expression rather than a constant); previously only quoted/integer constants were accepted.
- **Runtime `SET GLOBAL` for the statement-queue limits.** Admins can tune `gizmosql.max_concurrent_statements`, `gizmosql.max_queued_statements`, and `gizmosql.max_queue_wait` on a live server (no restart) via `SET GLOBAL` — plus `SET SESSION gizmosql.max_queue_wait` for a per-session override. Changes are in-memory and revert to the configured/env value on restart. Internally, all `SET gizmosql.*` handling now dispatches through a single settings registry (one descriptor per setting; centralized license/scope/admin checks).
- **`gizmosql_settings()` table function.** Lists every `gizmosql.*` setting with its current effective value, session/global values, scope, input type, default, env var, enterprise flag, and description — the GizmoSQL analog of DuckDB's `duckdb_settings()`. Composable like any relation (`SELECT … FROM gizmosql_settings() WHERE …`); the row values are passed as bound parameters rather than interpolated into SQL.
- **Statement-queue observability in instrumentation** [Enterprise]. `sql_executions` now records the queued lifecycle: a statement that waits for a slot is written with `status='queued'` and an `enqueue_time`, then transitions to `executing` once admitted. The `execution_details` view exposes `enqueue_time` and a computed `queue_wait_ms`. Statements interrupted by `KILL SESSION` are recorded as `cancelled` (distinct from `error`). The schema change is an additive `ALTER TABLE … ADD COLUMN IF NOT EXISTS` migration, and stale-instance recovery now also resolves orphaned `queued` rows. This is the data backbone for an Oracle-style SQL-monitor view of in-flight / queued / completed queries.
- **Wildcard catalog patterns in catalog-level access control** [Enterprise]. The `catalog` field of each `catalog_access` token rule now supports AWS IAM-style glob matching: `*` matches any sequence of characters (including none) and `?` matches exactly one character. A pattern with no wildcards still matches exactly (case-sensitive), so existing literal-name rules and the bare `*` wildcard are unchanged. This lets a single rule cover a family of catalogs that share a naming convention — e.g. `{"catalog": "prod_*", "access": "write"}` grants write to `prod_sales`, `prod_finance`, etc. Patterns apply everywhere catalog access is evaluated, including metadata visibility filtering (`SHOW DATABASES`, `information_schema.*`, `duckdb_*()` functions, and Flight SQL metadata RPCs). No token-generator or client changes are required — wildcards are ordinary strings in the existing `catalog_access` claim.

### Changed

- **Hardened the Docker images to reduce vulnerability surface (Docker Scout grade).** The full ("fat") image (`Dockerfile.ci`) is now multi-stage and based on `python:3.12-slim-bookworm` instead of the full `python:3.12.11` image. The C/C++ build toolchain that was previously installed at runtime but never used (`build-essential`, `gcc`, `git`, `cmake`, `ninja-build`, `automake`, `libboost-all-dev`, `vim`, etc. — the server/client binaries are prebuilt in CI and copied in) has been removed. The AWS CLI v2, azcopy, and DuckDB CLI convenience utilities are now installed in a throwaway builder stage and copied into the final image, so their download tooling never ships. The slim image (`Dockerfile-slim.ci`) drops the unused `zip` package, adds `ca-certificates`, and uses `--no-install-recommends`. Convenience utilities (Python, AWS CLI, Azure CLI, azcopy, DuckDB CLI, TLS cert generation) remain available in the full image.

### Fixed

- **`KILL SESSION` is now idempotent across Flight's two-phase execution.** A Flight SQL statement is created twice — once when `GetFlightInfo` computes the result schema and again when `DoGet` streams the result — so the `KILL SESSION` side effect ran twice. The first pass removed the target session; the second pass then failed with a spurious `Session not found`, surfacing to any client that *reads* the kill result (`Execute` followed by `DoGet`) as a `KeyError`. The handler now treats an already-killed target as a successful no-op (distinguished from a never-existed session via the killed-session set), so killing a session — including one with a statement waiting in the [statement queue](statement_queuing.md) — completes cleanly. Killing a genuinely unknown session id still returns `Session not found`.
- **`GetSessionOptions` no longer lazily creates a session, so it can be used as a liveness probe.** GizmoSQL sessions are created on demand by whichever Flight SQL RPC arrives first for a given JWT `session_id`; the catalog is only applied when the client sends `SetSessionOptions` (`USE "<catalog>"`), which drivers do exactly once right after the Handshake. If a pooled connection's server-side session disappeared (e.g. the connection re-routed to a replica that never saw the session), the next RPC would silently create a *new* session in the default (`memory`) catalog and every query would fail with a catalog error (`Table ... does not exist` / `expected catalog X but got memory`). `GetSessionOptions` now performs a **non-creating** lookup and returns an `Unauthenticated` Flight error for an evicted/unknown session instead of materialising one in the wrong catalog. This lets a client's `Connection.isValid()` probe the session and recycle a stale pooled connection, forcing a fresh Handshake + `SetSessionOptions` that lands the replacement session in the correct catalog. All data-plane RPCs keep their existing lazy-create behavior, so clients that never send `SetSessionOptions` (e.g. ADBC using the default catalog) are unaffected. Added `tests/integration/test_session_options_probe.cpp` as a regression guard.

### Security

- **Docker images now ship SLSA provenance + SBOM attestations.** The CI image build switched from per-platform tag pushes merged with `Noelware/docker-manifest-action` to the canonical Buildx digest-merge pattern: each platform is built `push-by-digest` with `provenance: mode=max` and `sbom: true`, then the per-platform digests are combined into the multi-arch manifest via `docker buildx imagetools create` (which preserves the attestations as referrers). This satisfies Docker Scout's supply-chain attestation policy for the `latest`/`latest-slim` (and versioned, plus LTS) tags on both Docker Hub and GHCR. (Previously the build set `provenance: false` because the old manifest-merge tool could not carry attestations.)

## [1.26.3] - 2026-05-26

### Changed

- **Instrumentation timing columns are now `TIMESTAMP WITH TIME ZONE` (TIMESTAMPTZ)** instead of naive `TIMESTAMP`. This affects `instances.start_time`/`stop_time`, `sessions.start_time`/`stop_time`, `sql_statements.created_time`, and `sql_executions.execution_start_time`/`execution_end_time`. Filters like `WHERE start_time > now() - INTERVAL '1 hour'` now work without an explicit cast, since DuckDB's `now()` is itself tz-aware. **Migration is automatic** for both file-based DuckDB and DuckLake-backed instrumentation: on startup, GizmoSQL drops the dependent views, stages each legacy table into a TEMP table with timing columns cast `<col> AT TIME ZONE 'UTC'`, drops the legacy tables, lets `InitializeSchema` recreate fresh tz-aware tables and views, and then restores the staged rows via `INSERT INTO ... BY NAME`. Historical rows are preserved and interpreted as UTC, which matches how `now()` produced them when the prior server stripped tz info on insert. (We use stage/drop/restore rather than `ALTER COLUMN SET DATA TYPE ... USING` because DuckLake does not support type changes that use an expression.)

## [1.26.2] - 2026-05-20

### Changed

- **Upgraded DuckDB from v1.5.2 to v1.5.3** (stable channel). DuckDB 1.5.3 is a bugfix release with 120+ fixes for issues discovered after v1.5.2. The iOS extension pins (`ducklake`, `httpfs`, `postgres_scanner`) were re-synced to match DuckDB's own pins for the v1.5.3 release.
- **Upgraded SQLite from 3.52.0 to 3.53.1.** Upstream SQLite 3.52.0 was withdrawn and superseded by 3.53.0 (major release, 2026-04-09) and the follow-up bugfix 3.53.1 (2026-05-05).

## [1.26.0] - 2026-05-09

### Added

- **`--storage-version` / `GIZMOSQL_STORAGE_VERSION`.** New server option that pins the DuckDB storage format version (e.g. `latest`, `v1.4.0`, `v1.2.0`) for newly created database files, mirroring `duckdb -storage_version <ver>`. Maps directly onto DuckDB's `serialization_compatibility` `DBConfig` option (`SerializationCompatibility::FromString`). Useful for forcing a newer on-disk format so newer DuckDB clients can attach at their newest level, or capping at an older version for cross-version compatibility. Available via the CLI flag, the env var (handy for container deployments), and the `RunFlightSQLServer()` library API. Ignored for the SQLite backend. Default: empty (DuckDB's built-in default applies).

## [1.25.2] - 2026-05-08

### Fixed

- **Server now starts in read-only mode (`--readonly` / `-O`).** Previously, startup failed with `Catalog Error: Cannot launch in-memory database in read-only mode!` because the system-catalog `ATTACH ':memory:' AS _gizmosql_system` inherited the parent database's `READ_ONLY` access mode. Both the system-catalog attach and the (Enterprise) instrumentation database attach now specify `(READ_WRITE)` explicitly, so server-managed metadata and instrumentation continue to work even when the user's main database is opened read-only. Added `tests/integration/test_read_only_mode.cpp` as a regression guard.

## [1.25.1] - 2026-05-07

### Fixed

- **`GIZMOSQL_VERSION()` SQL function and `gizmosql_client` `--version` / `.about` / `.info` / interactive shell banner now reflect the `-LTS` suffix on LTS builds.** All four sites still used the raw `PROJECT_VERSION` git tag and silently dropped the channel marker. Switched to `GIZMOSQL_SERVER_VERSION`, which already had the channel-aware suffix logic. Stable builds are unchanged. Updated the LTS Channel docs to enumerate all four reporting surfaces.

## [1.25.0] - 2026-05-07

### Changed

- **Client now also accepts `GIZMOSQL_USERNAME` (the server's env var) as a username fallback.** The client previously only honored `GIZMOSQL_USER` while the server only honored `GIZMOSQL_USERNAME`, forcing operators who export both to set two near-identical names. The client still prefers `GIZMOSQL_USER` when both are defined (preserves prior behavior), and an explicit `--username` still wins over both.

### Added

- **GizmoSQL LTS channel.** New CMake option `GIZMOSQL_DUCKDB_CHANNEL=stable|lts` builds GizmoSQL against either the latest DuckDB release (stable, default — currently `v1.5.2`) or the most recent DuckDB LTS release (currently `v1.4.4`). The LTS channel produces parallel artifacts that coexist with stable: executables `gizmosql_server_lts` / `gizmosql_client_lts`, ZIP/MSI files suffixed `-lts` / `_lts`, Docker image `gizmodata/gizmosql-lts:<ver>` (full + slim, both architectures), and a `gizmosql-lts` Homebrew formula in the existing `gizmodata/tap`. The server's startup banner identifies the channel (`with engine: DuckDB (LTS channel — DuckDB v1.4.4)`), and `GIZMOSQL_SERVER_VERSION` carries a `-LTS` suffix on LTS builds. Stable artifacts and image tags are unchanged. iOS builds remain stable-only. CI exercises the matrix on Linux (amd64/arm64), macOS (arm64), and Windows (x64).

## [1.24.0] - 2026-05-06

### Added

- **`--session-log-level` / `GIZMOSQL_SESSION_LOG_LEVEL`.** New server option that controls the severity threshold for client session lifecycle messages (`session_create`, `session_close`). Mirrors `--auth-log-level`: server-wide, set at startup, defers to the global `--log-level`. Lets operators silence per-session create/close chatter (set to `warn`) without losing other INFO logs, or surface them only when running at `--log-level debug`. Available via the CLI flag, the env var, and the `RunFlightSQLServer()` library API. Default: `info`.

## [1.23.0] - 2026-05-06

### Added

- **`--max-metadata-size` / `GIZMOSQL_MAX_METADATA_SIZE`.** New server option exposing gRPC's `GRPC_ARG_MAX_METADATA_SIZE`. gRPC's default of ~8 KB rejects calls whose total HTTP/2 header list exceeds the limit, surfacing as `Http2Exception$HeaderListSizeException: Header size exceeded max allowed size (8192)` on Apache Arrow Flight SQL JDBC clients that forward unrecognized JDBC URL parameters as gRPC headers. SQL itself is unaffected (it's sent in the request body), so the symptom was misleading. Default is `0` (= keep gRPC's default); set to e.g. `65536` if your clients legitimately ship large per-call metadata (extra JDBC URL parameters, large bearer tokens, accumulated cookies, proxy-injected trace headers).

### Fixed

- **`GetTables(include_schema=true)` now emits `ARROW:FLIGHT:SQL:TYPE_NAME` per column.** ADBC Flight SQL clients (e.g. the Apache `libadbc_driver_flightsql` driver used by Power BI's `Adbc.DataSource()` M function) populate `xdbc_type_name` from this Flight SQL standard metadata key. Previously it was unset, so `adbc_get_objects(depth='columns')` returned `xdbc_type_name=None` for every column, breaking type resolution in Power BI's Power Query connector. The value is taken verbatim from DuckDB's `duckdb_columns().data_type`, with parameter / decoration suffixes stripped (`DECIMAL(18,3)` → `DECIMAL`, `INTEGER[]` → `INTEGER`, `STRUCT(...)` → `STRUCT`).

## [1.22.5] - 2026-05-04

### Changed

- **Client now refuses `--tls-skip-verify` together with `--mtls-cert`/`--mtls-key`.** Arrow Flight's gRPC transport silently drops the client certificate when `disable_server_verification` is set (it routes through `TlsChannelCredentialsOptions`, which doesn't read `cert_chain`/`private_key`), so the server rejected the handshake with a cryptic `peer did not return a certificate`. The client now errors out up-front with an actionable message pointing users at `--tls-roots`.

### Documentation

- **`docs/security.md` and `docs/client.md`**: documented the `--tls-skip-verify` + mTLS incompatibility, including the self-signed-cert workaround (`--tls-roots cert.pem` works because the cert is its own CA).

## [1.22.4] - 2026-04-27

### Fixed

- **iOS app: Browser screen now correctly previews tables in non-default catalogs.** `loadPreview`, `loadColumns`, and `dropTable` in `BrowserView.swift` were building 2-part identifiers `"schema"."table"`, which only resolve against the current/default catalog. DuckDB returned `Catalog Error: Table with name "..." does not exist` for any other attached catalog (e.g. an additional ATTACHed DuckLake or DuckDB file). The three sites now build fully-qualified 3-part `"catalog"."schema"."table"` identifiers with proper double-quote escaping for each part.
- **iOS app: `_gizmosql_system` catalog is now hidden from the catalog/table browser and `.tables` / `.catalogs` dot-commands.** It's a server-managed in-memory catalog with metadata helper views (`gizmosql_index_info`, `gizmosql_view_definition`), not user data — same rationale as hiding `information_schema`. The Browser screen filters it out of `duckdb_databases()`; the Query screen's `.tables` and `.catalogs` add `table_catalog != '_gizmosql_system'` to their `WHERE`.

### Changed

- **Server-side Flight SQL `GetTables` now returns tables from every attached catalog when the caller doesn't specify one.** Previously, an absent `catalog` filter implicitly restricted results to `CURRENT_DATABASE()`, which hid tables in any other ATTACHed catalog — surprising users who came from DuckDB's CLI (whose `.tables` shows all attached catalogs by default). The CLI client's `.tables`, JDBC `DatabaseMetaData.getTables(null, ...)`, and any other Flight SQL client all benefit. `_gizmosql_system` is still excluded server-side regardless, since it's not user data. Explicit catalog filters are unchanged — `LIKE` still scopes to whatever the caller asked for.

## [1.22.3] - 2026-04-27

### Fixed

- **iOS CI now builds against the iOS 26 SDK.** The v1.22.2 TestFlight upload triggered Apple warning ITMS-90725 because it was compiled with Xcode 16.2 / iOS 18.2 SDK; Apple requires the iOS 26 SDK for all App Store Connect uploads starting 2026-04-28. The `build-ios` job now runs on `macos-26` with `xcode-version: latest-stable` (resolves to Xcode 26.x), and the deps cache is bumped to v5 so existing iOS 18.2-compiled artifacts aren't reused. iOS deployment target stays at 17.0 — that's min-supported OS, not SDK version.

### Added

- **`create-release` now also depends on `build-ios`.** A failing iOS build now blocks the GitHub release from being cut, just like the existing macOS / Linux / Windows / MSI gates.

## [1.22.2] - 2026-04-27

### Security

- **`_gizmosql_system` views now respect per-catalog read permissions (Enterprise).** When a token's `catalog_access` rules deny a catalog, queries against `_gizmosql_system.main.gizmosql_index_info` and `_gizmosql_system.main.gizmosql_view_definition` no longer leak rows for that catalog. The visibility filter that already rewrites `information_schema.*` and `duckdb_*()` references now also wraps the system-catalog views with a `WHERE "TABLE_CAT" IN (...)` filter, mirroring the existing JDBC-shaped column name. Users with no `catalog_access` rules (or a wildcard read) are unaffected.
- **`_gizmosql_system` catalog is now write-protected.** The system catalog hosts server-managed metadata helper views (`gizmosql_index_info`, `gizmosql_view_definition`); previously a client could `CREATE`/`DROP`/`ALTER` inside it. A new check in `DuckDBStatement` rejects any statement that would modify `_gizmosql_system` with `Access denied: The GizmoSQL system catalog '_gizmosql_system' is read-only.` Enforced in both Core and Enterprise builds, regardless of role or `catalog_access` token claims. Read access is unchanged — every authenticated user can still query the helper views. Mirrors the existing `_gizmosql_instr` pattern.

### Changed

- **`_gizmosql_system` init SQL extracted to `src/common/system_catalog.cpp`** so it can grow over time without bloating `gizmosql_library.cpp`. Public catalog name and `IsSystemCatalog()` helper now live in `src/common/include/system_catalog.h`.

### Fixed

- **iOS builds now report `os_platform="ios"` and `os_name="iOS X.Y"` in instrumentation/logs.** `uname()` returns `Darwin` as `sysname` on both macOS and iOS (same XNU kernel), so iOS builds were previously identifying themselves as `darwin` / `macOS`. `GetSystemInfo()` now branches on `TARGET_OS_IOS` from `<TargetConditionals.h>` to emit the correct platform string.

### Added

- **CI: iOS build & sign job in `.github/workflows/ci.yml`.** Cross-compiles iOS dependencies via `ios/scripts/build-ios-libs.sh` (with caching keyed on the DuckDB pin, extension pins, and build script), generates the Xcode project with `xcodegen`, signs with an imported Apple Distribution certificate + provisioning profile, and exports an app-store IPA. TestFlight upload via `xcrun altool` is gated on `refs/tags/v*` pushes; the rest of the pipeline currently runs on every push so the signing setup can be exercised between releases.

## [1.22.1] - 2026-04-24

### Added

- **`gizmosql_index_info` catalog view now unions `PRIMARY KEY` + `UNIQUE` constraints.** DuckDB stores PK/UNIQUE constraints in `duckdb_constraints()` but not `duckdb_indexes()`, so the previous version of the view only exposed user-created `CREATE INDEX` indexes. This broke DBeaver's Data Editor — it needs a visible unique index to enable row-level editing — and hid unique constraints from the Indexes folder. The view now `UNION ALL`s both sources with `NON_UNIQUE=false` for PK-backed and UNIQUE-backed indexes.
- **`GetTables` schema now carries real per-column metadata.** The Arrow schema returned via Flight SQL `GetTables` with `include_schema=true` previously came straight from `SELECT * FROM t LIMIT 0`, which marks every field nullable and carries no DDL metadata. `DuckDBTablesWithSchemaBatchReader` now also queries `duckdb_columns()` per table (with proper `?` parameter binding) and applies:
  - `Field.nullable` ← real NOT NULL constraint (fixes DBeaver's column-browser Nullable checkbox).
  - Metadata `ARROW:FLIGHT:SQL:REMARKS` ← column comment (populates JDBC `REMARKS`).
  - Metadata `ARROW:FLIGHT:SQL:IS_AUTO_INCREMENT` ← `"1"` when the default starts with `nextval(`, else `"0"` (populates JDBC `IS_AUTOINCREMENT`).
  - Metadata `GIZMOSQL:COLUMN_DEFAULT` ← the column's default expression, exposed through the GizmoSQL JDBC driver v1.6.1+ as JDBC `COLUMN_DEF`.
  Fully backward-compatible: all three metadata keys are ignored by old clients; the standard Flight SQL JDBC driver picks up `REMARKS` + `IS_AUTO_INCREMENT` for free (they are upstream Apache Arrow Flight SQL spec keys).
- **README: QGIS Plugin (qgizmosql) listed in Extensions & Integrations.**

### Testing

- New `tests/test_v1_22_1_features.py` (wired into CI alongside the existing Python integration suite) covers the two server-level changes end-to-end via the ADBC driver: `gizmosql_index_info` now contains PK + UNIQUE rows; the Flight SQL table schema carries the new nullable/remarks/auto-increment/default metadata.
- JDBC-side regression coverage lives in the gizmosql-jdbc-driver repo (`GizmoSqlIntegrationIT.testGetColumnsEnrichment` and `testDecimalBindWithNonBigDecimalInput`), exercised against `gizmodata/gizmosql:latest` on every JDBC CI run.

## [1.22.0] - 2026-04-24

### Added

- **`_gizmosql_system` system catalog (DuckDB backend).** Server init SQL now `ATTACH ':memory:' AS _gizmosql_system` and creates two JDBC-shaped metadata helper views inside it, so Flight SQL clients can recover metadata that the Flight SQL protocol itself does not expose:
  - `_gizmosql_system.main.gizmosql_index_info` — one row per `(index, column)`, columns exactly match JDBC `DatabaseMetaData.getIndexInfo()` (`TABLE_CAT`, `TABLE_SCHEM`, `TABLE_NAME`, `NON_UNIQUE`, `INDEX_QUALIFIER`, `INDEX_NAME`, `TYPE`, `ORDINAL_POSITION`, `COLUMN_NAME`, `ASC_OR_DESC`, `CARDINALITY`, `PAGES`, `FILTER_CONDITION`). Wraps DuckDB's `duckdb_indexes()` and unrolls the `expressions` list into one row per column.
  - `_gizmosql_system.main.gizmosql_view_definition` — `(TABLE_CAT, TABLE_SCHEM, TABLE_NAME, VIEW_DEFINITION)` keyed view over `duckdb_views()` for retrieving CREATE VIEW DDL text.
  Works for stock Flight SQL clients (plain SQL over either view), and is the backend for the matching overrides shipped in the GizmoSQL JDBC driver v1.6.0 (`DatabaseMetaData.getIndexInfo()`, `ArrowFlightConnection.getViewDefinition(...)`) and for DBeaver's GizmoSQL MetaModel. SQLite backend is currently unaffected — the views are DuckDB-specific.

### Fixed

- **DECIMAL prepared-statement parameter binding aborts the server process.** Prior to v1.22.0, executing a prepared `INSERT` / `UPDATE` bound to a DuckDB `DECIMAL` column could trigger Arrow's `ValidateDecimalPrecision` check and SIGABRT the `gizmosql_server` process (exit 134). Surface symptom on the client was a raw `UNAVAILABLE: Network closed for unknown reason` / gRPC channel termination — the server process just disappeared mid-query. Three distinct bugs in `duckdb_statement.cpp::GetDataTypeFromDuckDbType` were fixed together: the DECIMAL arm never populated `width`/`scale` from the DuckDB type (hardcoded 0), the `arrow::smallest_decimal(...)` call had its arguments flipped (`(scale, width)` instead of `(width, scale)`), and returning a `Decimal32`/`Decimal64` type is not accepted by the Arrow Java JDBC client (which only supports `Decimal128` / `Decimal256`). The server now emits `Decimal128(width, scale)` for precisions 1–38, `Decimal256(width, scale)` for precision > 38, and falls back to `Decimal256(38, scale)` when DuckDB reports `width == 0` (unresolved parameter placeholders in statements like `INSERT INTO t(decimal_col) VALUES (?)`). Regression coverage lives in the GizmoSQL JDBC driver repo's `GizmoSqlIntegrationIT.testDecimalParameterRoundTrip`, exercised against `gizmodata/gizmosql:latest` on every JDBC CI run.

## [1.21.3] - 2026-04-22

### Fixed

- **Bulk ingest with `temporary=True` (issue [#158](https://github.com/gizmodata/gizmosql/issues/158))**: Repeated `adbc_ingest(..., temporary=True)` calls (or any Flight SQL `CommandStatementIngest` with `temporary=true`) no longer fail with `Catalog Error: Table with name "..." already exists!` (for `create_append`/`replace`) or `Table: "..." does not exist` (for `create` then `append`). The server's table-existence check previously only consulted the current database catalog, so temporary tables — which DuckDB stores in the implicit `temp.main` catalog — were invisible to the lookup. `TableExists()` now scopes to `temp.main` when the ingest is temporary. Thanks again to @fromm1990 for the report and reproducer.

## [1.21.2] - 2026-04-21

### Fixed

- **Bulk ingest inside an open transaction (issue [#155](https://github.com/gizmodata/gizmosql/issues/155))**: `adbc_ingest()` (and any Flight SQL `CommandStatementIngest`) now works when the client has an open transaction (e.g. `autocommit=False`). Previously the server unconditionally opened a nested transaction, which DuckDB rejects, surfacing as `Unexpected error in RPC handling (Unknown; ExecuteIngest)`. The server now honors `CommandStatementIngest.transaction_id` when present, and falls back to detecting `HasActiveTransaction()` on the session's connection to handle clients (e.g. the Go ADBC FlightSQL driver) that don't populate that field. Thanks to @fromm1990 for the detailed report and reproducer.

### Added

- **Active session count API**: New `GetActiveSessionCount()` function in the C library API returns the number of currently active client sessions. Thread-safe and callable while the server is running. Useful for monitoring and embedding (e.g., iOS app).
- **iOS/iPadOS app scaffold**: Initial project structure for a GizmoSQL iOS edition under `ios/`. Includes SwiftUI app with server start/stop controls, log viewer, settings UI, self-signed TLS certificate generation, and WiFi network status display. Cross-compilation support via CMake iOS toolchain.
- **iOS app: SQL client and data browser**: Added Query tab with terminal-style SQL client (syntax highlighting, box-drawing table output, query history, automatic 500-row limit) and Browser tab for navigating catalogs/schemas/tables/columns with data preview and drop-table confirmation. Both connect to the local server via embedded Arrow Flight SQL client over loopback. Includes splash screen with logo, privacy manifest, file sharing for database export, background task handling, and iPad layout support.
- **GizmoSQL on the Apple App Store**: The iOS edition is now available for download on the [Apple App Store](https://apps.apple.com/us/app/gizmosql/id6761951280). README and documentation updated with App Store badges and a new "iOS App" installation option.
- **iOS: DuckDB postgres extension statically linked**: On the iOS build only, the `postgres_scanner` extension is statically linked into the binary. iOS is compiled with `DISABLE_EXTENSION_LOAD` for App Store compliance (Guideline 2.5.2), so extensions must be static to be usable. Enables querying remote PostgreSQL databases from iOS via `ATTACH 'postgresql://...' AS pg`. On Linux/macOS/Windows this remains a normal runtime-loadable extension (`INSTALL postgres_scanner; LOAD postgres_scanner;`).
- **iOS: DuckDB ducklake extension statically linked**: On the iOS build only, the `ducklake` extension is statically linked into the binary (same App Store rationale as postgres_scanner above). Combined with the iOS app, this enables a "lakehouse in your pocket" experience. On Linux/macOS/Windows, `ducklake` remains a runtime-loadable extension.

### Changed

- **Decoupled Boost program_options from library target**: The `gizmosqlserver` static library no longer links `Boost::program_options` (only the CLI executables do). The library uses only header-only Boost components (uuid, algorithm/string). This enables embedding the library in environments where Boost compiled libraries are unavailable (e.g., iOS).

## [1.21.1] - 2026-04-13

### Changed

- **Upgraded DuckDB from v1.5.1 to v1.5.2**

## [1.21.0] - 2026-04-06

### Added

- **[Enterprise] Instance, session, and query tagging for instrumentation**: Users can attach arbitrary JSON metadata to instrumentation records for cost attribution, multi-tenant identification, and observability. Instance tags are set at startup via `--instance-tag` CLI flag or `GIZMOSQL_INSTANCE_TAG` env var. Session tags are set dynamically via `SET gizmosql.session_tag = '<json>'`. Query tags are set via `SET gizmosql.query_tag = '<json>'` and apply to all subsequent SQL statements until changed. All tags are validated as JSON and stored in the instrumentation schema (`instances.instance_tag`, `sessions.session_tag`, `sql_statements.query_tag`). Existing instrumentation databases are automatically migrated with the new columns. Fixes [#152](https://github.com/gizmodata/gizmosql/issues/152).
- **Client tag support**: `gizmosql_client` now supports `--session-tag` and `--query-tag` CLI flags (and `GIZMOSQL_SESSION_TAG` / `GIZMOSQL_QUERY_TAG` env vars) to automatically set tags after connecting. Tags can be overridden during the session via `SET gizmosql.*` commands.

## [1.20.3] - 2026-04-04

### Fixed

- **Client: verify connection before reporting success**: The client now performs a lightweight Flight SQL call (`GetSqlInfo`) after connecting to confirm authentication is valid. Previously, connecting without credentials (e.g., omitting `--username`) would report "Connected" but fail on the first query with a cryptic auth error.

## [1.20.2] - 2026-04-02

### Fixed

- **ArrowSchema leak in FetchResult()**: Added RAII guard to release exported `ArrowSchema` C structs on error and null-chunk paths in `DuckDBStatement::FetchResult()`. Previously, three early-return paths leaked the schema's release callbacks, which under concurrent load caused heap corruption and double-free crashes due to stale callbacks across allocator boundaries (DuckDB jemalloc vs glibc malloc). Fixes [#150](https://github.com/gizmodata/gizmosql/issues/150).

## [1.20.1] - 2026-03-31

### Fixed

- **Pager Page Down on macOS Terminal.app**: Fn+Down was intercepted by Terminal.app's own scroll buffer instead of reaching the pager. Now uses the alternate screen buffer (`ESC[?1049h`) — the same approach used by `less`, `vim`, and `top` — so all pager keys work correctly. Previous terminal content is also restored cleanly when exiting the pager.

## [1.20.0] - 2026-03-31

### Added

- **SQL syntax highlighting**: The GizmoSQL client now highlights SQL input as you type — keywords (green), strings (yellow), numbers (magenta), comments (gray), functions (cyan), and unclosed quotes/brackets (red). Toggle with `.highlight on|off`. Inspired by [DuckDB v1.5](https://duckdb.org/2026/03/09/announcing-duckdb-150).
- **Dynamic prompting**: The prompt now shows the current `catalog.schema>` context in DuckDB's orange color, updating automatically after DDL, `USE`, `ATTACH`/`DETACH`, `CALL`, and `.connect` commands.
- **`.describe TABLE` command**: Quickly inspect a table's column names and types without writing a full DESCRIBE query.
- **Hierarchical `.tables` view**: `.tables` now displays DuckDB-style side-by-side boxes with column names, types, and row counts. Catalog headers in orange, schema headers in blue, box borders and types in gray — matching DuckDB's color palette. Use `.tables --flat` for the previous flat listing.
- **Last result reference (`_`)**: Query results are cached in memory. Reference `_` as a table name in subsequent queries (e.g., `SELECT * FROM _ WHERE col > 5`) — the client uploads the cached result to the server as a temporary table via bulk ingest for full SQL support including joins and aggregations. Use `.last` to re-display and `.export_last [FILE]` to save as Arrow IPC.
- **Built-in pager**: Large result sets (50+ rows by default) are automatically paged with keyboard navigation — Page Up/Down, j/k for line scroll, g/G for home/end, q to quit. Configure with `.pager on|off|N`.
- **`.about` command**: Show client version, GizmoData LLC copyright, and project links.
- **Red error messages**: All error output styled in bold red, matching DuckDB's error styling.
- **Security Guide**: New comprehensive documentation (`docs/security.md`) covering TLS, mTLS, authentication, authorization, and audit logging — written for users unfamiliar with these concepts.
- **CLI doc example tests**: 16 integration tests that run `gizmosql_client` as a subprocess to verify documentation examples work correctly.

### Fixed

- **`_` (last result) works in non-interactive mode**: The underscore table reference now works in `--command`, `--file`, and pipe modes — not just interactive mode.
- **MSVC regex stack overflow**: Replaced `std::regex` usage in init SQL command splitter and underscore detection with simple string scanning to avoid MSVC's `regex_error(error_stack)` crash on Windows.
- **Arrow libtool detection on newer macOS**: Patched Arrow's `BuildUtils.cmake` to handle the `cctools_ld` format reported by newer Xcode versions.

## [1.19.7] - 2026-03-24

### Fixed

- **`query_log_level` now independent of `--log-level`**: `SET gizmosql.query_log_level = DEBUG` (or `--query-log-level debug`) now correctly emits DEBUG query logs even when the global `--log-level` is `info`. Previously, the global logger threshold acted as an additional gate that suppressed query logs below its level.
- **`SET GLOBAL` propagates immediately to existing sessions**: `SET GLOBAL gizmosql.query_log_level` and `SET GLOBAL gizmosql.query_timeout` now take effect immediately for all existing sessions that haven't set a session-level override. Previously, the server's default was baked into each session at creation time, requiring a reconnect to pick up global changes.
- **Auth log level threshold for bearer token validation**: Bearer token validation logs now correctly use `auth_log_level` as the threshold. Previously, repeat token validations could bypass the threshold because `GetTokenLogLevel()` was used as both the threshold and display severity.

### Added

- **`docs/set_commands.md`**: New documentation for `SET gizmosql.*` commands covering `query_log_level` and `query_timeout` with session/global scope, valid values, and admin restrictions.

## [1.19.6] - 2026-03-24

### Fixed

- **Internal query log level filtering**: Internal queries (e.g., `DoGetTables`, `GetFlightInfoStatement`) now correctly use the session/server `query_log_level` as the threshold and the statement's own log level as the display severity. Previously the arguments were effectively swapped, causing internal queries marked as `ARROW_DEBUG` to leak into `INFO`-level logs. With this fix, internal queries are properly suppressed at the default `INFO` threshold and only appear when `query_log_level` is set to `DEBUG`.

### Added

- **`is_internal` and `flight_method` attributes in query logs**: Query log entries now include `is_internal` (`true`/`false`) indicating whether the SQL statement originated from an internal Flight SQL endpoint, and `flight_method` (e.g., `DoGetTables`, `GetFlightInfoStatement`) identifying the originating RPC. These aid in log filtering and debugging.

## [1.19.5] - 2026-03-23

### Changed

- **Upgraded DuckDB from v1.5.0 to v1.5.1**

## [1.19.4] - 2026-03-16

### Added

- **`--oauth-redirect-uri` / `GIZMOSQL_OAUTH_REDIRECT_URI`** *(Enterprise)*: Override the OAuth redirect URI independently of `--oauth-base-url`. When set, takes precedence over the redirect URI derived from the base URL (`<base-url>/oauth/callback`). Useful when the redirect URI differs from the base URL, e.g., separate proxy endpoints. If not set, the redirect URI is derived from `--oauth-base-url` as before (backward compatible).

- **Catalog visibility filtering** *(Enterprise)*: When `catalog_access` rules are present in a JWT token, metadata queries now automatically hide unauthorized catalogs. This applies to `SHOW DATABASES`, `SHOW ALL TABLES`, `information_schema.*` views, `duckdb_*()` table functions, and all Flight SQL metadata RPCs (`GetCatalogs`, `GetDbSchemas`, `GetTables`). The `system` and `temp` catalogs are always visible. Tokens without `catalog_access` rules are unaffected (backward compatible).

### Fixed

- **Multi-statement fallback now preserves SQL rewrites**: The fallback path for statements that cannot be prepared (e.g., `PIVOT`) now uses the rewritten SQL instead of the original, ensuring that `GIZMOSQL_*()` pseudo-function replacements and catalog visibility filters are applied correctly.
- **`--init-sql-commands-file` path validation skipped when passed via CLI**: When the init SQL commands file was provided via the CLI flag (not the `INIT_SQL_COMMANDS_FILE` env var), the path resolution and existence check were accidentally nested inside the env var fallback block and never executed. The file path is now always validated regardless of how it was provided.

## [1.19.3] - 2026-03-11

### Added

- **DuckDB connection tracking metric** (`gizmosql.duckdb.connections.open`): New OpenTelemetry up/down counter that tracks open DuckDB connection objects, including session connections and internal utility/instrumentation connections. Complements the existing `gizmosql.connections.active` metric which tracks GizmoSQL sessions.

### Changed

- **RAII-based DuckDB connection lifecycle**: DuckDB connections are now wrapped in a `TrackedDuckDBConnection` class that automatically increments/decrements the open connection counter. Session cleanup (interrupt in-flight queries, release prepared statements, decrement counters) is now handled by the `ClientSession` destructor instead of being scattered across multiple removal paths.
- **Session-owned prepared statements**: Prepared statements are now owned by their parent `ClientSession` instead of a global server-level map. This establishes a clear ownership hierarchy (Server → Sessions → Statements) with consistent `weak_ptr` back-references at each level, matching the existing `ClientSession` → `DuckDBFlightSqlServer` pattern.

## [1.19.2] - 2026-03-10

### Fixed

- **Query and auth log levels now act as visibility thresholds**: When `--query-log-level` or `--auth-log-level` is set to `error`, routine INFO-level messages (e.g., "SQL command execution succeeded", "Successfully authenticated") are now properly suppressed instead of being promoted to ERROR severity. The component log level controls whether a message appears at all; the display severity always reflects the message's true nature ([#136](https://github.com/gizmodata/gizmosql/issues/136)).

## [1.19.1] - 2026-03-09

### Added

- **Multi-instance OAuth proxy routing** (`--oauth-instance-id` / `GIZMOSQL_OAUTH_INSTANCE_ID`): Optional instance identifier that is embedded in the OAuth `state` parameter as `<instance-id>.<session-hash>`. This allows a shared OAuth callback proxy to extract the instance ID from the state and route the callback to the correct GizmoSQL server, enabling a single registered redirect URI (e.g., `https://oauth.example.com/oauth/callback`) to serve many dynamically provisioned instances. Fully backward-compatible — when unset, behavior is identical to before.

### Fixed

- **Authentication log level misreporting severity**: When `--auth-log-level` was set to a level like `error`, successful authentication messages were logged with ERROR severity instead of INFO. The auth log level now acts as a visibility threshold — success messages always display at INFO severity, and the auth log level controls whether they appear at all ([#136](https://github.com/gizmodata/gizmosql/issues/136)).

## [1.19.0] - 2026-03-09

### Added

- **Python ADBC connectivity guide**: New documentation page (`docs/python_adbc.md`) explaining GizmoSQL's lazy execution model and why `adbc-driver-gizmosql` is the recommended Python driver. Covers automatic DDL/DML handling, OAuth/SSO authentication, bulk ingestion, and Pandas integration. Also documents the pitfall when using `adbc-driver-flightsql` directly, where DDL/DML via `cursor.execute()` silently does nothing without an explicit fetch ([#134](https://github.com/gizmodata/gizmosql/issues/134)).

### Changed

- **Upgraded DuckDB from v1.4.4 to v1.5.0**: Includes native VARIANT data type support and built-in GeoArrow export for GEOMETRY columns (the `register_geoarrow_extensions()` call has been removed as it is no longer needed). Note: DuckDB's Arrow exporter does not yet support VARIANT natively — clients should cast VARIANT columns to VARCHAR or JSON before querying.
- **Upgraded SQLite from 3.51.1 to 3.52.0**
- **Upgraded jwt-cpp from v0.7.1 to v0.7.2**
- **Upgraded cpp-httplib from v0.18.3 to v0.37.0**
- **Upgraded OpenTelemetry C++ from v1.18.0 to v1.25.0**
- **`--otel-enabled` flag changed from string to boolean**: The `--otel-enabled` CLI flag now uses a boolean value (`true`/`false`) instead of string (`on`/`off`), consistent with all other boolean CLI flags. The `GIZMOSQL_OTEL_ENABLED` environment variable accepts `1`/`true` to enable.
- **Python ADBC docs updated for v1.1.0**: All documentation examples now use `cursor.execute()` for DDL/DML statements instead of `cursor.execute_update()`, reflecting the new auto-detection in `adbc-driver-gizmosql` v1.1.0. The `execute_update()` method remains available for when the rows-affected count is needed.
- **Environment variable handling consolidated in library**: All boolean env var fallbacks (`GIZMOSQL_ENABLE_INSTRUMENTATION`, `GIZMOSQL_ALLOW_CROSS_INSTANCE_TOKENS`, `GIZMOSQL_OAUTH_DISABLE_TLS`, `GIZMOSQL_OTEL_ENABLED`) are now resolved in `RunFlightSQLServer()` in the library, ensuring consistent behavior for both the CLI executable and direct C API users. These parameters use `std::optional<bool>` so explicit CLI values (`--flag true` or `--flag false`) always take precedence over environment variables.

### Fixed

- **Duplicate OpenTelemetry initialization**: Removed a duplicate OTel initialization block in `RunFlightSQLServer` that was introduced during the merge of PR #97.
- **OpenTelemetry build protobuf path**: Fixed `ARROW_PROTOBUF_DIR` to point to Arrow's install tree (`third_party/arrow`) instead of the internal build directory (`protobuf_ep-install`), fixing the OTel CMake configure step on CI.

## [1.18.5] - 2026-02-26

### Added

- **Limit row fetching for large result sets** (`gizmosql_client`): In interactive mode, the client now fetches only the rows needed for display (default 40) instead of streaming the entire result set. The real total row count is obtained from `FlightInfo::total_records()` or a `SELECT COUNT(*)` fallback, and displayed in the footer (e.g., "6001215 rows (40 shown)"). Three dot rows (`·`) appear after the data to visually indicate truncation. Non-interactive modes (CSV, JSON, etc.) continue to fetch all rows.

### Fixed

- **TLS system CA certificate loading** (`gizmosql_client`): When TLS is enabled without an explicit `--tls-roots` path, the client now automatically loads system root CA certificates (macOS, Linux, and Windows Certificate Store) so server certificates can be verified without requiring a manual CA bundle.
- **GetTables catalog filter**: The `GetTables` RPC now uses `LIKE` for catalog pattern matching instead of exact equality, allowing wildcard patterns (e.g., `%`) to match across catalogs.

## [1.18.4] - 2026-02-21

### Fixed

- **MSI install directory**: MSI installer now correctly installs to `C:\Program Files\GizmoSQL` instead of `C:\Program Files (x86)\GizmoSQL` by building a 64-bit MSI package (`-arch x64`).

## [1.18.3] - 2026-02-21

### Added

- **Query cancellation** (`gizmosql_client`): Pressing Ctrl+C during a running query now cancels the query on the server via `CancelFlightInfo` RPC and returns to the prompt. Uses a dedicated `sigwait()` thread (same approach as the JVM) for safe gRPC calls, with a separate cancel client connection for thread safety.
- **Clean session disconnect**: The client now sends `CloseSession` RPC on exit (`.quit`, Ctrl+D, SIGTERM) so the server can clean up session state immediately.
- **Windows x64 support**: Native MSVC builds for Windows x64 with full test coverage. Includes DigiCert EV code signing via Azure Key Vault for both executables and the MSI installer.
- **Windows MSI installer**: WiX v4-based MSI installer that installs `gizmosql_server.exe` and `gizmosql_client.exe` to `Program Files\GizmoSQL` and adds the install directory to the system PATH. Includes application icon and Add/Remove Programs integration.
- **Bundled VC++ runtime DLLs**: `vcruntime140.dll`, `vcruntime140_1.dll`, and `msvcp140.dll` are bundled with both the CLI zip and MSI installer, so DuckDB extensions (ICU, Spatial, etc.) load correctly on clean Windows installs without requiring the VC++ Redistributable.
- **Windows version resources**: Executables include VERSIONINFO resources with version, company, and product metadata visible in Windows file properties.
- **Dynamic terminal width** (`gizmosql_client`): Output width now automatically adapts when the terminal window is resized — each query re-reads the terminal dimensions before rendering. Explicit `.maxwidth N` overrides auto-detection; `.maxwidth 0` re-enables it.

### Changed

- **ADBC driver migration**: All Python examples, docs, tests, and CI now use [`adbc-driver-gizmosql`](https://pypi.org/project/adbc-driver-gizmosql/) instead of `adbc-driver-flightsql`. The new driver provides a simplified connection API (no `db_kwargs`/`DatabaseOptions`), `execute_update()` for DDL/DML statements (avoids lazy execution pitfalls), and OAuth/SSO support for Enterprise users.
- **Default username**: Changed the default username from `gizmosql_username` to `gizmosql_user` for brevity. If you were relying on the old default (without explicitly setting `--username` or `GIZMOSQL_USERNAME`), update your client connections accordingly.
- **Cross-platform CMake build**: Library paths, linker flags, and third-party build scripts now use platform-conditional logic for Windows, macOS, and Linux. Arrow patch command replaced with a portable CMake script (no more `sed`).
- **C++20**: Upgraded from C++17 to C++20 for MSVC designated initializer compatibility.

### Fixed

- **Case-insensitive URI boolean parameters**: Connection URI boolean parameters (`useEncryption`, `disableCertificateVerification`) now accept any case (`true`, `True`, `TRUE`, `1`).
- **Unicode box-drawing on Windows**: Client output renderer now correctly displays Unicode box-drawing characters on Windows by setting the MSVC execution charset to UTF-8 and configuring the console output code page.

## [1.18.0] - 2026-02-17

### Added

#### Result Rendering Improvements (`gizmosql_client`)
- **Split display**: When row truncation is active, box/table renderers show the first and last rows with 3 dot indicator rows (`·`) in between (DuckDB-style), e.g. top 20 rows + `···` + bottom 20 rows for a 40-row limit
- **In-table footer**: Row/column counts are rendered inside the box border with a merged footer row (e.g., `│ 60175 rows (40 shown)  16 columns │`), matching DuckDB's output style
- **Row truncation**: Interactive box/table mode shows 40 rows by default; configurable via `.maxrows N` dot command (0 = unlimited)
- **Column truncation**: Box/table output fits to terminal width by capping column widths and omitting rightmost columns that don't fit; configurable via `.maxwidth N` dot command (0 = auto-detect terminal)
- **Column data types**: Box and table renderers show DuckDB-friendly type names (e.g., `bigint`, `varchar`, `double`, `date`) in a centered row below column names
- **Centered column headers**: Column names are now centered in box and table output modes (matching DuckDB style)
- **DuckDB-friendly type names**: Arrow types are displayed as familiar names (`varchar` instead of `string`, `bigint` instead of `int64`, `date` instead of `date32[day]`, `decimal(P,S)` instead of `decimal128(P, S)`, etc.)
- **Right-aligned numbers**: Numeric columns (integer, float, decimal) are right-aligned in box and table output modes
- New `.maxrows [N]` dot command to show or set maximum rows displayed
- New `.maxwidth [N]` dot command to show or set maximum display width

#### Tab Completion (`gizmosql_client`)
- **Context-aware tab completion**: DuckDB-style tab completion using FlightSQL metadata endpoints for schema introspection
- **Table name completion**: `select * from line<TAB>` completes to `lineitem` (uses `GetTables()` RPC)
- **SQL keyword completion**: ~100 common SQL keywords with case preservation (lowercase prefix → lowercase, uppercase → uppercase)
- **Dot command completion**: All dot commands (`.tables`, `.schema`, etc.) with green highlighting
- **Schema-qualified completion**: `main.line<TAB>` completes `main.lineitem`
- **Inline hints**: Single-match completions appear as gray inline hints
- **Lazy schema cache**: First TAB press populates the cache; auto-invalidated after DDL statements (`CREATE`/`DROP`/`ALTER`/`ATTACH`/`DETACH`) and `.connect`
- New `.refresh` dot command to manually refresh the tab-completion schema cache

#### `.show` Improvements (`gizmosql_client`)
- **Sectioned output**: `.show` now organizes information into three sections: **Server** (version, edition, instance, engine, Arrow version), **Session** (connection details, session ID, role, catalog, schema), and **Settings** (client-configurable options)
- **Server metadata via FlightSQL**: Engine version and Arrow version are fetched from the FlightSQL `GetSqlInfo` metadata endpoint (`FLIGHT_SQL_SERVER_VERSION`, `FLIGHT_SQL_SERVER_ARROW_VERSION`)
- **Session info**: Shows session ID, role, current catalog, and current schema from server-side pseudo-functions

#### Interactive Client Shell (`gizmosql_client`)
- New interactive SQL shell replacing the old single-shot client, modeled after psql and DuckDB CLI
- **Line editing**: replxx-based input with persistent history (`~/.gizmosql_history`), cursor navigation, and multi-line SQL accumulation
- **15 output modes**: `box` (default, Unicode), `table` (ASCII), `csv`, `tabs`, `json`, `jsonlines`, `markdown`, `line`, `list`, `html`, `latex`, `insert`, `quote`, `ascii`, `trash` — selectable via `--csv`, `--json`, `--table`, `--box`, `--markdown` CLI flags or `.mode` dot command
- **Dot commands**: `.tables`, `.schema`, `.catalogs`, `.mode`, `.headers`, `.timer`, `.output`, `.once`, `.nullvalue`, `.separator`, `.show`, `.echo`, `.bail`, `.read`, `.shell`, `.cd`, `.prompt`, `.help`, `.quit`
- **Non-interactive modes**: `-c "SQL"` for single commands, `-f FILE` for script files, stdin pipe/heredoc for scripted workflows
- **Init file support**: Automatically loads `~/.gizmosqlrc` on startup (override with `--init FILE`, disable with `--no-init`)
- **Output redirection**: `-o FILE` flag and `.output FILE` / `.once FILE` dot commands
- **OAuth/SSO browser login**: `--auth-type external` initiates browser-based OAuth flow using the server's `/oauth/initiate` and `/oauth/token` endpoints (via cpp-httplib)
- **TLS support**: `--tls`, `--tls-roots`, `--tls-skip-verify`, `--mtls-cert`, `--mtls-key`
- **Environment variables**: `GIZMOSQL_HOST`, `GIZMOSQL_PORT`, `GIZMOSQL_USER`, `GIZMOSQL_PASSWORD`, `GIZMOSQL_TLS`, `GIZMOSQL_TLS_ROOTS`, `GIZMOSQL_OAUTH_PORT`
- **Password prompt**: Secure interactive password entry with `-W` when connected to a terminal (password cannot be passed as a CLI argument, like psql)
- **Timer**: `--timer` flag or `.timer on` to display query execution time
- **Disconnected mode**: Start the client without connection parameters and use `.connect` to connect interactively
- **`.connect` dot command**: Connect (or reconnect) to a server from within the interactive shell, supports both positional args (`.connect HOST PORT USERNAME`) and URI format (`.connect gizmosql://host:port?params`)
- **Connection URI**: `--uri` flag and positional argument support for `gizmosql://HOST:PORT[?username=X&useEncryption=true&authType=external]` connection strings

### Fixed

- **OAuth discovery** (`gizmosql_client`): The client now discovers the OAuth endpoint URL from the server via a discovery handshake (`username="__discover__"`), instead of constructing it from the gRPC connection's TLS setting. This fixes OAuth login when the server's OAuth HTTP port uses a different TLS configuration than the gRPC port (e.g., `--oauth-disable-tls`). Falls back to the previous behavior for older servers that don't support discovery.

### Changed

- **Apache Arrow** updated from 23.0.0 to **23.0.1**
- CLI parsing switched from gflags to Boost.ProgramOptions (with short options: `-h`, `-p`, `-u`, `-c`, `-f`, `-o`, `-q`, `-e`, `-v`)
- **`--password`/`-W` no longer accepts a value** — like `psql`, the flag only forces an interactive prompt. Use the `GIZMOSQL_PASSWORD` environment variable for non-interactive password auth

### Removed

- Old single-shot `gizmosql_client` based on gflags (replaced by the new interactive shell)

## [1.17.4] - 2026-02-13

### Added

- `--oauth-base-url` CLI flag (and `GIZMOSQL_OAUTH_BASE_URL` env var) to override the base URL for the OAuth HTTP server (e.g., `https://my-proxy:443`). Both the redirect URI (`/oauth/callback`) and the discovery URL advertised to clients are derived from this, replacing the previous `--oauth-redirect-uri` flag
- ICU extension is now loaded by default on server startup, enabling `TIMESTAMPTZ` support and timezone-aware timestamp operations
- Arrow type mapping for `LIST`, `LARGE_LIST`, `FIXED_SIZE_LIST`, `STRUCT`, and `MAP` types in both `GetDuckDBTypeFromArrowType` and `GetDataTypeFromDuckDbType`
- Arrow value conversion for `LIST`, `LARGE_LIST`, `STRUCT`, and `MAP` types in `ConvertArrowCellToDuckDBValue`, enabling ADBC bulk ingest of complex/nested types

### Changed

- `--oauth-redirect-uri` / `GIZMOSQL_OAUTH_REDIRECT_URI` replaced by `--oauth-base-url` / `GIZMOSQL_OAUTH_BASE_URL` — the redirect URI is now automatically derived as `<base-url>/oauth/callback`

### Fixed

- `TIMESTAMP_TZ` now correctly maps to `arrow::timestamp(MICRO, "UTC")` instead of `arrow::decimal128(38, 0)` in parameter schemas
- `TIME_TZ` now correctly maps to `arrow::time64(MICRO)` instead of `arrow::decimal128(38, 0)` in parameter schemas
- `HUGEINT` now maps to `arrow::decimal128(38, 0)` in its own case, separated from null/unknown types which now correctly map to `arrow::null()`
- `LARGE_STRING` and `LARGE_BINARY` Arrow types are now handled with their correct array types (`LargeStringArray`, `LargeBinaryArray`) instead of being combined with `STRING`/`BINARY`
- Arrow timestamps with timezone info now correctly map to `TIMESTAMP_TZ` in DuckDB (via timezone detection in `GetDuckDBTypeFromArrowType`)

## [1.17.2] - 2026-02-12

### Fixed

- Docker entrypoint scripts (`start_gizmosql.sh`, `start_gizmosql_slim.sh`) no longer pass `--database-filename=""` when the filename is empty, which caused Boost.ProgramOptions to reject the argument — in-memory mode now works correctly with `DATABASE_FILENAME=":memory:"` or when unset

## [1.17.0] - 2026-02-11

### Added

#### Server-Side OAuth Code Exchange (Enterprise)
- New server-side OAuth authorization code exchange flow — the GizmoSQL server becomes a confidential OAuth client, handling browser redirects, code exchange, ID token validation, and GizmoSQL JWT issuance
- New `GET /oauth/initiate` API endpoint — generates a session UUID and returns the IdP authorization URL as JSON, eliminating the need for clients to know the server's secret key
- New `--oauth-client-id` / `GIZMOSQL_OAUTH_CLIENT_ID` — enables the OAuth HTTP server when set
- New `--oauth-client-secret` / `GIZMOSQL_OAUTH_CLIENT_SECRET` — OAuth client secret (stays on server)
- New `--oauth-scopes` / `GIZMOSQL_OAUTH_SCOPES` — scopes to request (default: `openid profile email`)
- New `--oauth-port` / `GIZMOSQL_OAUTH_PORT` — port for the OAuth HTTP(S) server (default: `31339`)
- New `--oauth-redirect-uri` / `GIZMOSQL_OAUTH_REDIRECT_URI` — override redirect URI for reverse proxy setups
- New `--oauth-disable-tls` / `GIZMOSQL_OAUTH_DISABLE_TLS` — disable TLS on the OAuth callback server for localhost development/testing (WARNING: should never be used on network-exposed servers)
- Clients only need `authType=external` in their connection string — no client-side secrets required
- Security: browser URLs contain a session hash (HMAC-SHA256); the raw UUID is only known to the polling client
- Pending sessions auto-expire after 15 minutes
- Requires `--token-allowed-issuer`, `--token-allowed-audience`, and a valid Enterprise license with `external_auth` feature

#### SSO/OAuth Authentication via JWKS Auto-Discovery (Enterprise)
- New `--token-authorized-emails` CLI flag / `GIZMOSQL_TOKEN_AUTHORIZED_EMAILS` env var to restrict which OIDC-authenticated users can connect
- Supports comma-separated patterns with wildcards (e.g., `*@company.com,admin@partner.com`)
- Default is `*` (all authenticated users allowed) for backward compatibility
- New `--token-jwks-uri` CLI flag / `GIZMOSQL_TOKEN_JWKS_URI` env var to specify a direct JWKS endpoint URL for token signature verification
- Automatic JWKS discovery from `--token-allowed-issuer` via OIDC `.well-known/openid-configuration` when no static cert path is provided
- Thread-safe JWKS key cache with configurable TTL and automatic refresh on key rotation (kid miss)
- Support for RSA (RS256/RS384/RS512) and EC (ES256/ES384/ES512) key types from JWKS
- New `--token-default-role` CLI flag / `GIZMOSQL_TOKEN_DEFAULT_ROLE` env var to assign a default role when IdP tokens lack a `role` claim
- Enterprise gating: JWKS-based external auth requires a valid Enterprise license; static cert path verification remains available in Core edition
- See [Token Authentication docs](https://gizmodata.github.io/gizmosql/#/token_authentication) for details

#### Instrumentation Discovery
- SQL functions for instrumentation metadata discovery: `GIZMOSQL_INSTRUMENTATION_ENABLED()`, `GIZMOSQL_INSTRUMENTATION_CATALOG()`, `GIZMOSQL_INSTRUMENTATION_SCHEMA()` — allows clients to dynamically discover instrumentation availability and catalog/schema configuration via standard SQL queries

#### Entrypoint & Configuration
- `GIZMOSQL_EXTRA_ARGS` env var for passing additional CLI flags to `gizmosql_server` in entrypoint scripts
- `MTLS_CA_CERT_FILENAME` and `HEALTH_PORT` env vars in entrypoint scripts
- `:memory:` as an explicit value for `DATABASE_FILENAME` to request in-memory mode
- Comprehensive env var documentation in entrypoint script headers

### Changed

- Docker entrypoint scripts now default to in-memory database when `DATABASE_FILENAME` is not set

### Fixed

- Catalog permissions handler no longer hardcodes `_gizmosql_instr` — now uses the actual configured instrumentation catalog name, supporting custom catalogs (e.g., DuckLake)

## [1.16.1] - 2026-02-05

### Added

#### Cross-Instance Token Acceptance
- New `--allow-cross-instance-tokens` CLI flag to relax instance_id validation during bearer token authentication
- New `GIZMOSQL_ALLOW_CROSS_INSTANCE_TOKENS` environment variable (set to `1` or `true` to enable)
- Useful for load-balanced deployments where multiple GizmoSQL server instances share the same secret key
- When enabled, tokens issued by other server instances (with valid signatures) are accepted
- Default behavior unchanged - strict mode rejects tokens from other instances
- See [Token Authentication docs](https://gizmodata.github.io/gizmosql/#/token_authentication) for details

## [1.16.0] - 2026-01-28

### Added

#### DuckLake-Backed Instrumentation (Enterprise)
- Instrumentation can now use a DuckLake catalog instead of a local DuckDB file
- Enables centralized, multi-instance instrumentation with transactional isolation
- New configuration parameters:
  - `--instrumentation-catalog` / `GIZMOSQL_INSTRUMENTATION_CATALOG`: Pre-attached catalog name
  - `--instrumentation-schema` / `GIZMOSQL_INSTRUMENTATION_SCHEMA`: Schema within the catalog (default: `main`)
- Works with persistent or session secrets for DuckLake setup
- Instrumentation catalog is protected as read-only for all clients (admins can read, no one can write)
- See [Session Instrumentation docs](https://gizmodata.github.io/gizmosql/#/session_instrumentation) for setup examples

### Changed

- Instrumentation catalog protection now applies to external catalogs (DuckLake), not just the default `_gizmosql_instr`
- DETACH protection extended to cover external instrumentation catalogs

### Fixed

- Fixed `catalog_access` propagation from token claims to client session

## [1.15.3] - 2026-01-26

### Changed

- Upgraded DuckDB from v1.4.3 to v1.4.4

## [1.15.1] - 2025-01-23

### Added

#### GeoArrow Support for GEOMETRY Types
- DuckDB's SPATIAL extension is now loaded by default at server startup
- GEOMETRY columns export with proper GeoArrow Arrow extension metadata
- Enables seamless integration with GeoArrow-aware clients like GeoPandas
- No manual setup required - spatial functions and GeoArrow export work out of the box
- Example Python workflow with ADBC and GeoPandas:
  ```python
  from adbc_driver_flightsql import dbapi as gizmosql, DatabaseOptions
  import geopandas as gpd

  with gizmosql.connect(uri="grpc+tls://localhost:31337",
                        db_kwargs={"username": "gizmosql_user",
                                   "password": "gizmosql_password",
                                   DatabaseOptions.TLS_SKIP_VERIFY.value: "true"},
                        autocommit=True) as conn:
      with conn.cursor() as cur:
          cur.execute("SELECT ST_Point(1.0, 2.0) AS geom")
          arrow_table = cur.fetch_arrow_table()
          # GeoPandas reads GeoArrow format directly - no WKB conversion needed!
          gdf = gpd.GeoDataFrame.from_arrow(arrow_table)
  ```

## [1.15.0] - 2025-01-22

### Highlights

This release introduces **GizmoSQL Enterprise Edition** with commercial features for production deployments, alongside significant updates to core dependencies.

### Added

#### GizmoSQL Enterprise Edition

GizmoSQL is now available in two editions:

| Feature | Core | Enterprise |
|---------|:----:|:----------:|
| DuckDB & SQLite backends | Yes | Yes |
| Arrow Flight SQL protocol | Yes | Yes |
| TLS & mTLS authentication | Yes | Yes |
| JWT token authentication | Yes | Yes |
| Query timeout | Yes | Yes |
| **Session Instrumentation** | No | Yes |
| **KILL SESSION** | No | Yes |

#### Session Instrumentation (Enterprise)
- Track server instances, client sessions, SQL statements, and query executions
- Records stored in a DuckDB database for analysis and auditing
- Views: `active_sessions`, `session_activity`, `session_stats`
- Enable via `--enable-instrumentation` or `GIZMOSQL_ENABLE_INSTRUMENTATION=1`

#### KILL SESSION Command (Enterprise)
- Terminate active client sessions via SQL: `KILL SESSION '<session-id>'`
- Requires admin role
- Useful for terminating runaway queries or rogue connections

#### New SQL Functions
- `GIZMOSQL_CURRENT_SESSION()` - Returns the current session UUID
- `GIZMOSQL_CURRENT_INSTANCE()` - Returns the current server instance UUID
- `GIZMOSQL_VERSION()` - Returns the GizmoSQL version string
- `GIZMOSQL_USER()` - Returns the current username
- `GIZMOSQL_ROLE()` - Returns the current user's role
- `GIZMOSQL_EDITION()` - Returns `'Core'` or `'Enterprise'` based on license status

#### Catalog-Level Permissions (Token Auth)
- Fine-grained access control per catalog/database via JWT `catalog_access` claim
- Supports `read`, `write`, or `none` access levels per catalog
- Example JWT claim:
  ```json
  "catalog_access": [
    {"catalog": "main", "access": "write"},
    {"catalog": "analytics", "access": "read"}
  ]
  ```

#### License Management
- JWT-based license keys signed with RS256
- Configure via `--license-key-file` or `GIZMOSQL_LICENSE_KEY_FILE` environment variable

#### Other Additions
- `GIZMOSQL_PORT` environment variable support
- Configurable health check query (`--health-check-query`)

### Changed

#### Component Updates

| Component | Version |
|-----------|---------|
| Apache Arrow | **23.0.1** |
| DuckDB | v1.5.1 |
| SQLite | 3.52.0 |
| jwt-cpp | v0.7.2 |
| OpenTelemetry C++ | v1.25.0 |

#### Improvements
- Graceful shutdown now properly closes instrumentation records
- Instance ID included in JWT tokens and log entries for correlation

### Fixed

- Connection mutex issue that prevented multiple cursors per connection (#105)

### Documentation

- New documentation site: [docs.gizmosql.com](https://docs.gizmosql.com)
- Added [Editions Guide](https://docs.gizmosql.com/#/editions) with feature comparison
- Updated README with editions section and license information

### Ecosystem

- Added [SQLMesh Adapter](https://github.com/gizmodata/sqlmesh-gizmosql)
- Added [PySpark SQLFrame Adapter](https://github.com/gizmodata/sqlframe-gizmosql)

### Enterprise Licensing

Contact **sales@gizmodata.com** to obtain an enterprise license.
