# Claude Code Guidelines for GizmoSQL

This file provides context and reminders for Claude Code sessions working on the GizmoSQL codebase.

## Pre-Commit Checklist

Before committing any change, ensure you have completed ALL of the following:

### 1. Tests
- [ ] Add integration tests for new features in `tests/integration/`
- [ ] Follow existing test patterns - see `test_server_fixture.h` for the CRTP-based fixture pattern
- [ ] Register new test files in `tests/CMakeLists.txt`
- [ ] Run tests with: `cd build && ninja gizmosql_integration_tests && ./tests/gizmosql_integration_tests --gtest_filter="*YourTestName*"`

### 2. Documentation
- [ ] Update relevant docs in `docs/` directory
- [ ] For new CLI flags/options, document in both:
  - The relevant feature doc (e.g., `docs/token_authentication.md`)
  - The CLI help text in `src/gizmosql_server.cpp`
- [ ] For new or changed environment variables, keep these in sync:
  - `src/common/gizmosql_library.cpp` — env var fallback handling in `RunFlightSQLServer()` (see design note below)
  - `scripts/start_gizmosql.sh` and `scripts/start_gizmosql_slim.sh` — header comment env var tables
  - The relevant feature doc in `docs/` (e.g., `docs/token_authentication.md`)
- [ ] For library API changes, update docstrings in `src/common/include/gizmosql_library.h`

### 3. Changelog
- [ ] **ALWAYS** update `CHANGELOG.md` for every user-facing change
- [ ] Add entries under `## [Unreleased]` section
- [ ] Follow [Keep a Changelog](https://keepachangelog.com/) format:
  - `### Added` - new features
  - `### Changed` - changes in existing functionality
  - `### Deprecated` - soon-to-be removed features
  - `### Removed` - removed features
  - `### Fixed` - bug fixes
  - `### Security` - vulnerability fixes

## Project Architecture

### Key Directories
- `src/common/` - Shared code (security, logging, library API)
- `src/duckdb/` - DuckDB backend implementation
- `src/sqlite/` - SQLite backend implementation
- `src/enterprise/` - Enterprise-only features (instrumentation, kill session, catalog permissions, catalog logging)
- `tests/integration/` - Integration tests
- `docs/` - Documentation (served via Docsify)

### Important Files
- `src/common/include/gizmosql_library.h` - Public C API for the library
- `src/common/gizmosql_library.cpp` - Library implementation with `RunFlightSQLServer` and `CreateFlightSQLServer`
- `src/gizmosql_server.cpp` - CLI entry point with Boost.ProgramOptions
- `src/common/include/detail/gizmosql_security.h` - Authentication middleware
- `tests/integration/test_server_fixture.h` - Test fixture template for integration tests
- `src/enterprise/catalog_backend.h` - **Shared** catalog backend helpers used by BOTH the instrumentation manager and the catalog log sink: `CatalogBackend` enum, `DetectCatalogBackend()` (resolves duckdb/postgres/ducklake from `duckdb_databases().type`), `CatalogTxnGuard` (RAII BEGIN/COMMIT/ROLLBACK — never auto-commit), `RunPostgresDDL()` (native PG DDL via `postgres_execute()`). DRY: change schema-dialect logic here, not per-feature.
- `src/enterprise/catalog_logging/catalog_log_sink.{h,cpp}` - `CatalogLogSink`: forks server logs to a `logs` table in an attached catalog (own connection + writer thread + bounded drop-and-count queue + batched transactional append-only INSERTs). Registered via `gizmosql::RegisterLogSink`.

### System-managed catalogs (admin-only)
The instrumentation catalog AND the catalog-logging catalog are **system-managed**: admin-read-only, never client-writable, hidden from non-admins, non-`DETACH`able. This is enforced in `src/enterprise/catalog_permissions/catalog_permissions_handler.cpp` via `IsSystemManagedCatalog(catalog_name, instrumentation_manager, log_catalog)` — one helper covering both. The log catalog name reaches the handler through `DuckDBFlightSqlServer::GetLogCatalog()` (set at startup), threaded as the trailing `log_catalog` param of the handler functions. When adding another system-managed catalog, extend `IsSystemManagedCatalog` rather than duplicating the special-case.

### Secondary log sinks (the "fork")
`gizmosql_logging.{h,cpp}` exposes a sink hook: `RegisterLogSink(LogSink)`, `ClearLogSinks()`, the assembled `LogRecord` struct, and `ScopedLogSinkGuard` (suppresses re-dispatch of logs emitted on a sink's own writer thread). Every record that reaches `GizmoSQLLogger::Log()` is forked to registered sinks after the primary stdout/file write. **Gotcha:** `InitLogging()` (which installs `GizmoSQLLogger`) is called only by `RunFlightSQLServer()`, NOT `CreateFlightSQLServer()`. Integration tests that build the server via the fixture (`CreateFlightSQLServer`) must call `gizmosql::InitLogging()` themselves (e.g. in `SetUp()`) to exercise sink forking — otherwise the default Arrow logger is active and `Log()` (hence dispatch) never runs.

### Environment Variable Handling — Design Principle
**All environment variable fallback logic belongs in the library** (`src/common/gizmosql_library.cpp`), NOT in the CLI executable (`src/gizmosql_server.cpp`). The executable should only parse CLI flags via Boost.ProgramOptions and pass them through to `RunFlightSQLServer()`. This ensures that anyone using the C API (`RunFlightSQLServer()`) directly gets the same env var fallback behavior as the CLI.

- **String params**: Use the `pick(cli_val, "ENV_NAME", "default")` lambda in `RunFlightSQLServer()`
- **Boolean params with env var fallback**: Use `std::optional<bool>` in the `RunFlightSQLServer()` signature (default `std::nullopt`). In the CLI, pass `std::nullopt` when the flag is defaulted (`vm["flag"].defaulted()`), and the explicit value otherwise. In the library, `resolve_bool_env(val, "ENV_NAME")` checks the env var only when `nullopt`, so explicit CLI `true`/`false` always wins. The `parse_bool` helper accepts `on/off/yes/no/true/false/1/0`.
- **Never** add `std::getenv()` calls in `gizmosql_server.cpp`

### Code Flow for New Parameters
When adding a new configuration parameter, update these locations in order:
1. `src/common/include/gizmosql_library.h` - Add to `RunFlightSQLServer()` signature and docstring
2. `src/gizmosql_server.cpp` - Add CLI option (Boost.ProgramOptions only — no env var handling here)
3. `src/common/gizmosql_library.cpp` - Update:
   - `RunFlightSQLServer()` — add env var fallback (using `pick` for strings or `resolve_bool_env` for booleans)
   - `CreateFlightSQLServer()` signature and call to builder
   - `RunFlightSQLServer()` call to `CreateFlightSQLServer()`
4. `tests/integration/test_server_fixture.h` - Add to `TestServerConfig` and forward declaration

**Gotcha — `RunFlightSQLServer()` has FOUR positional callers.** If you add or reorder a parameter (not just append a defaulted one), every positional call site must be updated in lockstep or the build breaks with `no matching function for call to 'RunFlightSQLServer'`. The callers are:
1. `src/gizmosql_server.cpp` (the CLI)
2. `ios/GizmoSQL/GizmoSQL/Bridging/gizmosql_ios_bridge.cpp` (the iOS app — **Core build, not in the local enterprise `build/`, so a mismatch here only surfaces in iOS CI**)
3. `tests/integration/test_enterprise_gating.cpp`
4. `tests/integration/test_max_metadata_size.cpp`

Also: any param used only inside the `#ifdef GIZMOSQL_ENTERPRISE` block needs a `(void)param;` in the `#else` branch of `RunFlightSQLServer()` (next to `(void)license_key_file;`), or Core/iOS builds fail `-Werror=unused-parameter`.

### Bumping DuckDB (iOS extension sync)
When upgrading DuckDB in `third_party/DuckDB_CMakeLists.txt.in`, the out-of-tree extensions pinned in `third_party/duckdb_extensions.cmake` for the iOS build (inside the `if(GIZMOSQL_IOS)` block) **must** be re-synced to DuckDB's own pins for the new version. DuckDB ships those pins in `<duckdb_repo>/.github/config/extensions/<name>.cmake`. Cross-check **every** extension we pin (ducklake, httpfs, postgres_scanner, and any added later) — not just the one that motivated the bump — and carry over any new clauses like `SUBMODULES`, since the extension's own build may now depend on them. Mismatched pins fail to link at build time (`ld: library 'X_extension' not found`) or, worse, produce a silently broken binary. After bumping, delete `ios/build/ios-arm64/third_party/src/duckdb_project*` and `ios/build/ios-arm64/duckdb/` and re-run `ios/scripts/build-ios-libs.sh` so the ExternalProject re-clones at the new tag (git-shallow clones can't simply `git fetch` new tags). Also re-validate the Phase 2.5 patches in `ios/scripts/build-ios-libs.sh`: if upstream has subsumed something we used to patch in (e.g. postgres_scanner now ships its own `build_static_extension` call), our patch will collide with `add_library cannot create target ... already exists` — drop it from Phase 2.5.

### Release channels: stable / lts / edge, and DuckDB 2.x specifics
- **Channels:** `GIZMOSQL_DUCKDB_CHANNEL` = `stable` (DuckDB 1.5.x), `lts` (1.4.x) or `edge` (newest DuckDB major, today 2.0.1 — **experimental, not for production**; edge builds log a startup warning and carry a `-EDGE` version suffix). `lts`/`edge` artifacts get `_lts`/`_edge` suffixes, their own Docker repos and Homebrew formulas (`gizmosql-lts`, `gizmosql-edge`); iOS is stable-only. Each channel's MSI is its own Windows product (`installer/GizmoSQL.wxs`, `-d Channel=...`): the per-channel UpgradeCode and component GUIDs there are permanent — never change or share them. CI matrices build all three; a channel change touches `ci.yml` (matrices, Docker args/repos, manifest loop, attestations).
- **Version macro:** CMake defines `GIZMOSQL_DUCKDB_MAJOR_VERSION` from the DuckDB tag. Bridge 1.x/2.x C++ API differences through `src/duckdb/duckdb_compat.h` (prepared-statement/result accessors, `Identifier` ↔ `std::string`, `StatementResult` streaming) instead of `#if`-ing call sites. After a change, check all three channels compile; CI builds all three.
- **Pre-release pins (edge):** edge is on the tagged DuckDB `v2.0.1` (`DUCKDB_EDGE_GIT_REF` empty). When it next tracks an untagged pre-release, the version is pinned by commit via `DUCKDB_EDGE_GIT_REF`, while `DUCKDB_EDGE_VERSION` must be the exact version string DuckDB published that build as (`v2.0.0-alphaNNNNN`) — it is the runtime extension folder, so any other string 404s `INSTALL`. Get the pair from `https://duckdb-staging.duckdb.org/latest_alpha_version.txt`; keep `ci.yml`'s `DUCKDB_CLI_STAGED` docker build arg in sync.
- **Static extensions are NOT auto-registered in 2.x:** `src/duckdb/duckdb_static_extensions.cpp` registers each linked extension's `duckdb_extension_<name>_describe` before the `duckdb::DuckDB` is created. Linking a new extension statically means adding it there too (iOS ones under `GIZMOSQL_IOS_STATIC_EXTENSIONS`). Since `v2.0.0-alpha46057` the same goes for DuckDB's "capability" archives `libduckdb_loadable_extensions.a` (runtime INSTALL/LOAD) and `libduckdb_httplib.a` (the HTTP client INSTALL downloads with), under `GIZMOSQL_DUCKDB_LOADABLE_EXTENSIONS`; without them every `INSTALL` fails ("this build does not link the loadable_extensions library") and no test server starts. After an edge bump, `ls third_party/duckdb/lib` and compare with the previous build for new archives.
- **`PreparedStatement::Execute()` materializes in 2.x.** Use `compat::StatementResult::Execute()` (Submit + `QueryResultStream`, driven to the first chunk so cancel/timeout polling still covers execution) for client result sets, and `compat::ExecuteMaterialized()` where a fully-run result is wanted.
- **Parse-tree walks (admin_command_guard):** 2.x parses DML and `COPY TO` as query nodes that can sit in CTEs; the guard's `CheckNodeTree` follows node edges the DuckDB iterator does not report. Dotted `SET x.y` only parses quoted in 2.x — use `compat::QuoteDottedSettingName()` before parsing.
- **2.x reports `temp`-catalog writes** (since `v2.0.0-alpha46057`; 1.x reports none), so PIVOT's `CREATE TEMPORARY TYPE __pivot_enum_<uuid>` helper looks like a write to the per-statement access check (`CheckPlannedStatementAccess`); `IsPivotEnumHelper()` (`duckdb_statement.cpp`) exempts it by its physical plan (`unbound_statement` is still null in `OnFinalizePrepare`).
- **No default-constructed `duckdb::Parser` in 2.x** (since `v2.0.0-alpha46057`): get a standalone parser from `compat::StandaloneParser()` (`Parser::GetBuiltinParser()` on 2.x).
- **One open result per connection in 2.0.0:** DuckDB refuses any statement (prepare included) while an earlier result is open on the connection ("connection has an open result"); 1.x closed the earlier result itself. `compat::StatementResult` registers its stream per connection, and `TrackedDuckDBConnection::ForStatement()` (→ `compat::EndOpenResult()`) closes it: use `ForStatement()` wherever a session connection runs SQL, but `Get()` for `Interrupt()` and other calls that must not wait for a fetch in progress. A `Submit()`ted result that does not stream must be `Complete()`d, or it holds the connection too.
- DuckDB 2.0's installed headers need its vendored `fmt` (copied into the install by `DuckDB_CMakeLists.txt.in`).

### Statement access checks cover every statement (security invariant)
`CheckStatementAccess()` (`duckdb_statement.cpp`: system-catalog writes, Enterprise per-catalog grants, readonly role) runs on the prepared statement in `DuckDBStatement::Create()`. DuckDB also plans statements `Create()` never sees in that form, and those are checked as DuckDB plans them: every session connection carries one `PreparedStatementGuard` (`prepared_statement_guard.h`, a `ClientContextState` registered when the session is created), whose `OnFinalizePrepare` hands each planned statement to `CheckPlannedStatementAccess()`. That function reads the calling thread's `RunningStatement` (`statement_access_scope.h`; DuckDB plans on the calling thread, and several requests of one session can be in flight on its connection at once, so nothing registered per request on the connection can be relied on) and applies `CheckStatementAccess()` to: a prepared statement DuckDB bound again; every statement of SQL that runs as text (multi-statement batches, on 1.x PIVOT); every statement that a prepared statement DuckDB 2.x "kept as written" (`compat::RunsAsWritten`) turns into when it runs; every statement bulk ingest makes from the client's request. **A statement planned with no `RunningStatement` on the thread is checked like a client's statement.** So: code that hands DuckDB SQL made from a client's request sets a `RunningStatement` with `Phase::kExecutingDirect` (and calls `RequireStatementGuard()` first, as `Create()`/`ExecuteImpl()`/ingest do); SQL that GizmoSQL runs on a session connection for its own purposes (metadata lookups, its own temporary objects) is wrapped in an `InternalStatementScope`, or it is refused for sessions whose rules it breaks. The checks run only on session connections; connections GizmoSQL opens for itself (instrumentation writer, init SQL, health check) carry no guard. A prepared handle on the direct-execution path runs its text on every execute and not at prepare; text made of queries only is run once at prepare to learn its result schema, and the first execution takes that result (`schema_run_pending_`). An ad-hoc direct statement runs once, at GetFlightInfo (completed-execution ticket), and not again on DoGet.

### The admin command gate fails closed on calls it did not inspect (security invariant)
`admin_command_guard.cpp` walks the statement forms it knows (SELECT, INSERT, CTAS, views, macro bodies, COPY, CALL, and on 2.x UPDATE/DELETE/MERGE). SQL has more places a call can sit (DESCRIBE/SUMMARIZE, PIVOT, SET VARIABLE, CREATE TYPE ... AS ENUM (SELECT ...), 1.x DML), so every call of a function the gate cares about (`AuditedCallKey`) is counted twice: when the walker inspects it (`NoteInspectedCall`) and from the statement's tokens (`ScanCallTokens`). `UninspectedCallViolation` refuses a statement that names more than the walker saw, except file readers whose every call reads a literal object-storage path. When gating a new function, add it to `AuditedCallKey` too, or it is only checked where the walker reaches. Any new check on a call must run from `CheckFunctionCall` / `CheckTableFunctionCall` so `CALL f(...)` and macro bodies get it as well.

### Object storage is enforced in the file system, not in SQL text (security invariant)
A token user must not read or write another catalog's object-storage prefix with the server's own credentials. Text checks cannot guarantee that (`query('…')`, macros, computed paths), so for a **catalog-scoped session** (non-admin, token has `catalog_access` rules, Enterprise) `SensitivePathGuardFileSystem` refuses any remote path outside the `data_path` of a DuckLake catalog the token may read (write, for writes), via a `RemotePathScope` registered on the session's connection (`duckdb_server.cpp`) and refreshed before each statement (`RefreshRemotePathScope`, called from `DuckDBStatement::CreateImpl`). A scope starts empty, so it fails closed. The wrapper is installed on Enterprise builds even with `--block-sensitive-paths false`. The text gate in `admin_command_guard.cpp` deliberately leaves `s3://`/`gs://` alone (non-scoped sessions keep them) and only gates local paths and network URLs. When adding an extension or code path that reads remote storage, check that it goes through DuckDB's file system.

### Build Commands
```bash
# Configure (from repo root)
mkdir -p build && cd build && cmake .. -DCMAKE_BUILD_TYPE=Debug

# Build everything
ninja

# Build just the tests
ninja gizmosql_integration_tests

# Run specific tests
./tests/gizmosql_integration_tests --gtest_filter="*TestName*"

# Run all tests
./tests/gizmosql_integration_tests
```

### Enterprise vs Core
- Enterprise features are guarded by `#ifdef GIZMOSQL_ENTERPRISE`
- Enterprise source is in `src/enterprise/`
- Tests that need enterprise features should check license availability

## Coding Conventions

### Naming
- Classes: `PascalCase`
- Functions/Methods: `PascalCase` for public API, `snake_case` for internal
- Variables: `snake_case`
- Constants: `kPascalCase` or `SCREAMING_SNAKE_CASE`
- Member variables: `trailing_underscore_`

### Logging
- Use `GIZMOSQL_LOG(level)` for simple messages
- Use `GIZMOSQL_LOGKV(level, message, ...)` for structured key-value logging
- Levels: `DEBUG`, `INFO`, `WARNING`, `ERROR`, `FATAL`

### Component Log Level Architecture (CRITICAL — Do Not Regress)

GizmoSQL has **three independent log level controls**. Each uses a **threshold** (minimum severity to emit) and a **display severity** (the level the message is logged at). These must remain independent:

| Control | CLI flag | Env var | Scope | What it gates |
|---------|----------|---------|-------|---------------|
| **Global log level** | `--log-level` | `GIZMOSQL_LOG_LEVEL` | Process-wide | All non-component log messages |
| **Query log level** | `--query-log-level` | `GIZMOSQL_QUERY_LOG_LEVEL` | Server default; overridable per-session via `SET gizmosql.query_log_level` | Query execution logs (attempt/success/failure) |
| **Auth log level** | `--auth-log-level` | `GIZMOSQL_AUTH_LOG_LEVEL` | Server-wide | Authentication/token validation logs |

#### Macro usage rules

| Macro | Threshold check | Used by |
|-------|----------------|---------|
| `GIZMOSQL_LOGKV(SEV, ...)` | Global logger `severity_threshold()` | General logging |
| `GIZMOSQL_LOGKV_SESSION(SEV, ...)` | Global logger `severity_threshold()` | Session-aware general logging |
| `GIZMOSQL_LOGKV_DYNAMIC_AT(THRESHOLD, DISPLAY_SEV, ...)` | `DISPLAY_SEV >= THRESHOLD` **AND** `DISPLAY_SEV >= global severity_threshold()` | **Auth logging** (`gizmosql_security.cpp`) |
| `GIZMOSQL_LOGKV_SESSION_DYNAMIC_AT(THRESHOLD, DISPLAY_SEV, ...)` | `DISPLAY_SEV >= THRESHOLD` **only** (bypasses global logger via `LogWithFieldsUnchecked`) | **Query logging** (`duckdb_statement.cpp`) |

**Why the asymmetry?** `query_log_level` is settable per-session at runtime via `SET gizmosql.query_log_level = DEBUG`, so it must be able to independently override the global log level. Auth log level is server-wide and set at startup, so it correctly defers to the global logger threshold as an additional gate.

#### Key invariants (regression tests exist for all of these):

1. **`query_log_level` is independent of `--log-level`**: Setting `query_log_level = DEBUG` (via SET or CLI) must emit DEBUG query logs even when `--log-level` is `info`. This is achieved by `GIZMOSQL_LOGKV_SESSION_DYNAMIC_AT` calling `LogWithFieldsUnchecked()` which skips the global `severity_threshold()` check.

2. **`auth_log_level` respects `--log-level`**: Auth logs use `GIZMOSQL_LOGKV_DYNAMIC_AT` which checks **both** the component threshold AND the global logger threshold. A DEBUG auth message is suppressed when `--log-level` is `info`.

3. **Bearer token display severity**: `GetTokenLogLevel()` in `gizmosql_security.cpp` returns the **display severity** only — `ARROW_INFO` for first-seen tokens, `ARROW_DEBUG` for repeat tokens. It must **never** return `auth_log_level_`. The threshold argument to the macro must always be `auth_log_level_`.

4. **Internal query display severity**: Internal queries (DoGetTables, GetDbSchemas, etc.) pass `ARROW_DEBUG` as their display severity in `DuckDBStatement::Create()`. At the default `query_log_level = INFO`, these are suppressed (`DEBUG < INFO`). At `query_log_level = DEBUG`, they appear.

5. **Session vs server fallback for `query_log_level`**: `GetSessionOrServerLogLevel()` checks `session->query_log_level` first (set via session-level SET), then falls back to the server's global value (set via `--query-log-level`, env var, or `SET GLOBAL`).

#### Test coverage

- `test_log_level_filtering.cpp` — Unit tests for macro threshold behavior
- `test_internal_query_log_level.cpp` — Internal query suppression at INFO / emission at DEBUG
- `test_set_query_log_level.cpp` — Session-level SET dynamically changes threshold
- `test_auth_log_level.cpp` — Repeat bearer tokens suppressed at INFO, first-seen logged at INFO

### Error Handling
- Use Arrow's `Status` and `Result<T>` types
- Use `ARROW_RETURN_NOT_OK()` and `ARROW_ASSIGN_OR_RAISE()` macros
- For Flight errors, use `MakeFlightError(FlightStatusCode, message)`

## Common Patterns

### Adding a New Boolean CLI Flag (with env var fallback)
```cpp
// In gizmosql_server.cpp, add to options:
("my-new-flag", po::value<bool>()->default_value(false),
  "Description of what this flag does. "
  "If not set, uses env var MY_NEW_FLAG (1/true to enable).")

// In gizmosql_server.cpp, parse as std::optional<bool>:
std::optional<bool> my_flag =
    vm["my-new-flag"].defaulted() ? std::nullopt
                                  : std::optional(vm["my-new-flag"].as<bool>());

// In gizmosql_library.h signature: std::optional<bool> my_flag = std::nullopt
// In gizmosql_library.cpp, env var resolution is automatic via resolve_bool_env:
resolve_bool_env(my_flag, "MY_NEW_FLAG");
// After resolve_bool_env, my_flag is guaranteed to have a value — use .value()
```

### Adding a Test Fixture
```cpp
class MyFeatureFixture
    : public gizmosql::testing::ServerTestFixture<MyFeatureFixture> {
 public:
  static gizmosql::testing::TestServerConfig GetConfig() {
    return {
        .database_filename = "my_feature_test.db",
        .port = 31XXX,  // Use unique port
        .health_port = 31XXY,
        .username = "testuser",
        .password = "testpassword",
        // ... other config options
    };
  }
};

// Required static member definitions:
template <>
std::shared_ptr<arrow::flight::sql::FlightSqlServerBase>
    gizmosql::testing::ServerTestFixture<MyFeatureFixture>::server_{};
template <>
std::thread gizmosql::testing::ServerTestFixture<MyFeatureFixture>::server_thread_{};
template <>
std::atomic<bool>
    gizmosql::testing::ServerTestFixture<MyFeatureFixture>::server_ready_{false};
template <>
gizmosql::testing::TestServerConfig
    gizmosql::testing::ServerTestFixture<MyFeatureFixture>::config_{};
```

## OAuth/SSO Token Flow (Important Design Decision)

GizmoSQL uses **Basic Auth** (not Bearer auth) for external/OAuth identity tokens. Clients must send:
- **Username**: `token`
- **Password**: `<identity_token>` (the JWT from the IdP, e.g., Google)

This is an intentional design choice for **client compatibility**. While the Arrow Flight protocol technically allows the server to send a replacement Bearer token in response headers, **not all client libraries reliably pick it up**:
- **Go ADBC**: Picks up replacement tokens automatically (`bearerAuthMiddleware.HeadersReceived`)
- **C++ client**: Only extracts new Bearer tokens in `AuthenticateBasicToken` — does NOT update from server responses on regular Bearer calls
- **Java client**: Token update behavior via `ClientIncomingAuthHeaderMiddleware` is inconsistent

The `AuthenticateBasicToken` / `Handshake` RPC is a well-defined exchange point that **every** Flight client implements consistently. By using Basic Auth for the token exchange, the GizmoSQL server can:
1. Verify the external token (via JWKS, signature, issuer/audience checks, email filtering)
2. Issue its **own** JWT Bearer token that includes server-managed claims (session ID, instance ID, role, etc.)
3. Return this server-issued Bearer token to the client for all subsequent requests

This simplifies session management — the server controls the Bearer token contents and can embed session tracking data. All clients (JDBC, ADBC, Node.js, UI) must follow this pattern when using OAuth/SSO.

The verification happens in `BasicAuthServerMiddlewareFactory::VerifyAndDecodeBootstrapToken()` in `gizmosql_security.cpp`.

## Reminders

- The test server uses `"test_secret_key_for_testing"` as the secret key
- Always use unique ports for test fixtures to avoid conflicts
- Clean up database files in test teardown
- JWT tokens use HS256 algorithm with the server's secret key
- Instance IDs are UUIDs generated at server startup
