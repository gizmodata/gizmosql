// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

// Which statements DuckDB plans on a session's connection are checked against
// the session's access rules, and on whose behalf.
//
// Every session connection carries a PreparedStatementGuard
// (prepared_statement_guard.h). DuckDB hands it each statement it plans there,
// and CheckPlannedStatementAccess (duckdb_statement.h) decides from the
// RunningStatement of the calling thread what to do with it. DuckDB plans a
// statement on the thread that calls it, so the context is per thread: several
// requests of one session can be in flight on its connection at once.
//
// Code that runs SQL on a session's connection says what the SQL is:
//  - DuckDBStatement sets a RunningStatement around its own DuckDB calls;
//  - other code that runs SQL made from a client's request (bulk ingest) sets a
//    RunningStatement with Phase::kExecutingDirect: every statement is checked;
//  - SQL that GizmoSQL runs for its own purposes (metadata lookups, its own
//    temporary objects) is wrapped in an InternalStatementScope: not checked.
// A statement planned with no RunningStatement on the thread is checked like a
// client's statement, so code that forgets to say is refused what the session
// may not do, instead of being let through.

#include <string>

#include <arrow/status.h>

namespace duckdb {
class Connection;
}

namespace gizmosql::ddb {

struct RunningStatement {
  enum class Phase {
    // DuckDBStatement::Create is preparing it, and checks it itself.
    kPreparing,
    // Its prepared plan is being executed.
    kExecutingPrepared,
    // DuckDB has no plan of it: SQL that could not be prepared as one
    // statement (several statements, or one DuckDB 1.x expands into several,
    // like PIVOT) and is handed to DuckDB as text, a prepared statement DuckDB
    // 2.x kept as written (compat::RunsAsWritten), or SQL built from a client's
    // request outside DuckDBStatement. DuckDB plans each statement in it as it
    // runs, and each one is checked.
    kExecutingDirect,
    // GizmoSQL's own SQL (InternalStatementScope).
    kInternal,
  };
  Phase phase;
  // What a refusal is recorded under.
  const std::string& handle;
  const std::string& logged_sql;
  const std::string& flight_method;
  bool is_internal;
  // Set by CheckPlannedStatementAccess when it refuses a statement; the code
  // that set this RunningStatement returns it.
  arrow::Status refused;
  // The SQL reads a temporary view that GizmoSQL created for it (the stream of
  // a bulk ingest). That read is GizmoSQL's, not the session's.
  bool reads_own_temp_view = false;
};

// The RunningStatement of the calling thread, or null.
RunningStatement*& CurrentRunningStatement();

class RunningStatementScope {
 public:
  explicit RunningStatementScope(RunningStatement& running)
      : previous_(CurrentRunningStatement()) {
    CurrentRunningStatement() = &running;
  }
  ~RunningStatementScope() { CurrentRunningStatement() = previous_; }
  RunningStatementScope(const RunningStatementScope&) = delete;
  RunningStatementScope& operator=(const RunningStatementScope&) = delete;

 private:
  RunningStatement* previous_;
};

// Marks the SQL the calling thread runs on a session's connection, for the
// life of the object, as GizmoSQL's own: SQL text the server wrote itself, for
// its own bookkeeping, never text or object names taken from a request without
// the request having been checked.
class InternalStatementScope {
 public:
  InternalStatementScope();
  InternalStatementScope(const InternalStatementScope&) = delete;
  InternalStatementScope& operator=(const InternalStatementScope&) = delete;

 private:
  RunningStatement running_;
  RunningStatementScope scope_;
};

// The checks above depend on the session's PreparedStatementGuard being
// registered on its connection. Returns an error when it is not: nothing made
// from a client's request may run then.
arrow::Status RequireStatementGuard(duckdb::Connection& connection);

}  // namespace gizmosql::ddb
