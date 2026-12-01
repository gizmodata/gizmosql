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

// What GizmoSQL asks of a prepared statement each time it runs.
//
// GizmoSQL prepares a statement in one transaction (DuckDBStatement::Create)
// and executes it in a later one, and a client may keep a prepared statement
// and run it many times. DuckDB reuses the prepared plan, or binds the
// statement again from its parse tree when it finds the plan out of date (a
// catalog it touches changed, a parameter arrived with another type, ...).
// PreparedStatementGuard is registered on every session connection and does
// two things at that point.
//
// 1. It keeps a plan that points into freed DuckLake catalog entries from
//    running.
//
// DuckDB reuses the prepared plan as long as each catalog it touches reports
// the catalog version it had when the plan was bound. DuckLake reports the
// schema version of the transaction's snapshot, but the catalog entries a plan
// points to belong to one *load* of that schema version: DuckLake keeps them
// in DuckDB's object cache, pinned only while the transaction that looked them
// up is open. The cached load is dropped by a schema-changing commit of any
// session (CREATE/DROP TABLE, ALTER TABLE ...), and also without any schema
// change: by ducklake_expire_snapshots(), by the cleanup after flushing
// inlined data, and by the buffer pool under memory pressure. The version
// number DuckDB compares does not change with any of those (a transaction
// that took its snapshot just before a schema change still sees the old
// number), so DuckDB hands the statement its old plan, whose table entries
// are freed: the server dies with SIGSEGV or SIGBUS, or the statement fails
// in odd ways (duckdb/duckdb#28326, duckdb/ducklake#1911).
//
// Whether the load a plan was bound to is still alive cannot be told from
// outside the extension, so the rule here does not depend on it. DuckDB asks
// every registered ClientContextState whether a prepared statement must be
// re-bound before it runs. This one answers yes for a statement that touches a
// DuckLake catalog, unless it was bound in the transaction that is still open
// (DuckLake's pin covers that one). DuckDB then binds and plans the statement
// again from its parse tree (no parsing) inside the executing transaction,
// which pins the schema it resolves until that transaction ends; the old plan
// is not used. The re-bind looks the tables up in DuckLake's cached schema; it
// sends no additional query to the metadata catalog.
//
// Statements prepared with SQL (PREPARE p AS ...) are not tracked per
// transaction: EXECUTE p is re-bound whenever p touches a DuckLake catalog.
//
// 2. It holds every statement that was bound again to what a newly prepared
//    statement is held to, whoever asked for the re-bind (DuckDB or rule 1).
//
// A re-bind resolves unqualified names against the session's catalog and
// search path as they are now, so the statement that runs can differ from the
// one that was prepared and checked.
//  - The session's access rules are applied to the statement as re-bound
//    (CheckPlannedStatementAccess, the rules of DuckDBStatement::Create).
//  - A statement on a DuckLake catalog must still resolve to catalogs it used
//    when it was prepared; otherwise it is refused and has to be prepared
//    again, instead of quietly running against another catalog.
// Nothing is checked, and nothing more is done, when the plan is reused.
//
// 3. It is where the statements DuckDB plans by itself meet the session's
//    access rules.
//
// DuckDBStatement::Create checks the statement it prepares. DuckDB also plans
// statements Create never sees in that form: each statement of SQL text that
// cannot be prepared as one statement, the statements a prepared one expands
// into when it runs, and the statements other code makes from a client's
// request (bulk ingest). Every statement planned on the connection passes
// through OnFinalizePrepare here, and CheckPlannedStatementAccess decides from
// what the calling thread says it is running (statement_access_scope.h)
// whether to check it; a statement nothing was said about is checked. The
// guard is registered once, for the life of the session, so several requests
// of one session in flight at once are each checked.
//
// DuckDB calls OnFinalizePrepare once per planning. When a registered state
// answers ATTEMPT_TO_REBIND from OnFinalizePrepare or OnPlanningError, DuckDB
// plans the statement a second time and does NOT call OnFinalizePrepare for
// that plan. No state registered by GizmoSQL does (this one never asks there);
// a state that starts to would let its second plan run unchecked.

#include <duckdb.hpp>

#include "duckdb_compat.h"
#include "duckdb_statement.h"
#include "session_context.h"

#include <memory>
#include <mutex>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/exception/binder_exception.hpp>
#include <duckdb/main/attached_database.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/main/prepared_statement_data.hpp>
#if GIZMOSQL_DUCKDB_MAJOR_VERSION >= 2
#include <duckdb/execution/operator/helper/physical_prepare.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#endif

namespace gizmosql::ddb {

class PreparedStatementGuard : public duckdb::ClientContextState {
 public:
  static constexpr const char* kStateName = "gizmosql_prepared_statement_guard";

  explicit PreparedStatementGuard(std::weak_ptr<ClientSession> session)
      : session_(std::move(session)) {}

  // DuckDB only calls OnFinalizePrepare when a registered state says so.
  bool CanRequestRebind() override { return true; }

  // Called as DuckDB finishes planning a statement on the connection.
  duckdb::RebindQueryInfo OnFinalizePrepare(duckdb::ClientContext&,
                                            duckdb::PreparedStatementData& planned,
                                            duckdb::PreparedStatementMode mode) override {
    std::vector<Rebind> rebinds;
    {
      std::lock_guard<std::mutex> guard(mutex_);
#if GIZMOSQL_DUCKDB_MAJOR_VERSION >= 2
      // 2.x prepares through a PREPARE statement and runs through an EXECUTE
      // statement, which carries the properties of the statement as re-bound.
      (void)mode;
      const bool is_rebound =
          planned.statement_type == duckdb::StatementType::EXECUTE_STATEMENT;
      const duckdb::PreparedStatementData* prepared = nullptr;
      if (planned.statement_type == duckdb::StatementType::PREPARE_STATEMENT &&
          planned.physical_plan) {
        auto& root = planned.physical_plan->Root();
        if (root.type == duckdb::PhysicalOperatorType::PREPARE) {
          prepared = root.Cast<duckdb::PhysicalPrepare>().prepared.get();
        }
      }
#else
      // 1.x plans the statement itself, when it is prepared and again when it
      // is re-bound. Whatever was asked for while this statement was being
      // bound belongs to it: nothing is left pending once a statement is
      // planned, and a statement that fails to plan clears the list below.
      const bool is_rebound = !rebinds_.empty();
      const duckdb::PreparedStatementData* prepared =
          mode == duckdb::PreparedStatementMode::PREPARE_ONLY ? &planned : nullptr;
#endif
      if (is_rebound) {
        rebinds.swap(rebinds_);
      }
      if (prepared) {
        // Bound in the transaction that is open now.
        bound_in_transaction_.insert(prepared);
      }
    }
    CheckPlannedStatementAccess(session_, planned, /*is_rebound=*/!rebinds.empty());
    // One statement can answer for several re-binds: re-binding a statement
    // whose text is EXECUTE p re-binds p as well.
    for (const auto& rebind : rebinds) {
      if (!rebind.must_keep_catalogs) continue;
      for (const auto& entry : planned.properties.read_databases) {
        RequirePreparedCatalog(rebind.read, compat::Str(entry.first));
      }
      for (const auto& entry : planned.properties.modified_databases) {
        RequirePreparedCatalog(rebind.modified, compat::Str(entry.first));
      }
    }
    return duckdb::RebindQueryInfo::DO_NOT_REBIND;
  }

  // Called each time a prepared statement is about to run, before its plan is
  // used, inside the transaction that will run it; `current_rebind` says
  // whether DuckDB already wants to bind it again. On every DuckDB version
  // this is the hook for EXECUTE p (a statement prepared with SQL); on 2.x it
  // is also the hook for the client API's prepared statements.
  duckdb::RebindQueryInfo OnRebindPreparedStatement(
      duckdb::ClientContext& context, duckdb::BindPreparedStatementCallbackInfo& info,
      duckdb::RebindQueryInfo current_rebind) override {
    return BeforeRun(context, info.prepared_statement, current_rebind);
  }
#if GIZMOSQL_DUCKDB_MAJOR_VERSION < 2
  // 1.x runs the client API's prepared statements through this hook instead.
  duckdb::RebindQueryInfo OnExecutePrepared(
      duckdb::ClientContext& context, duckdb::PreparedStatementCallbackInfo& info,
      duckdb::RebindQueryInfo current_rebind) override {
    return BeforeRun(context, info.prepared_statement, current_rebind);
  }
#endif

  // Re-binds belong to the statement being bound when they were asked for. A
  // statement that never gets as far as OnFinalizePrepare must not leave them
  // for the next one, so they are forgotten when its planning fails (DuckDB
  // 1.x prepares a statement outside any query, so QueryEnd alone would miss
  // that), when its query ends, and when its transaction ends.
  duckdb::RebindQueryInfo OnPlanningError(duckdb::ClientContext&, duckdb::SQLStatement&,
                                          duckdb::ErrorData&) override {
    ForgetRebinds();
    return duckdb::RebindQueryInfo::DO_NOT_REBIND;
  }
  void QueryEnd(duckdb::ClientContext&) override { ForgetRebinds(); }

  void TransactionBegin(duckdb::MetaTransaction&, duckdb::ClientContext&) override {
    ForgetTransaction();
  }
  void TransactionCommit(duckdb::MetaTransaction&, duckdb::ClientContext&) override {
    ForgetTransaction();
    ForgetRebinds();
  }
  void TransactionRollback(duckdb::MetaTransaction&, duckdb::ClientContext&) override {
    ForgetTransaction();
    ForgetRebinds();
  }

 private:
  // A re-bind in the running query, with what the statement was when prepared.
  struct Rebind {
    // The statement touched a DuckLake catalog and was bound completely when
    // it was prepared, so the catalogs below are all it could reach.
    bool must_keep_catalogs = false;
    std::unordered_set<std::string> read;
    std::unordered_set<std::string> modified;
  };

  duckdb::RebindQueryInfo BeforeRun(duckdb::ClientContext& context,
                                    duckdb::PreparedStatementData& prepared,
                                    duckdb::RebindQueryInfo current_rebind) {
    std::lock_guard<std::mutex> guard(mutex_);
    const bool duckdb_rebinds =
        current_rebind == duckdb::RebindQueryInfo::ATTEMPT_TO_REBIND;
    if (!duckdb_rebinds && bound_in_transaction_.count(&prepared) != 0) {
      return duckdb::RebindQueryInfo::DO_NOT_REBIND;
    }
    bool touches_ducklake = false;
    Rebind rebind;
    for (const auto& entry : prepared.properties.read_databases) {
      touches_ducklake = touches_ducklake || IsDuckLake(context, entry.first);
      rebind.read.insert(compat::Str(entry.first));
    }
    for (const auto& entry : prepared.properties.modified_databases) {
      touches_ducklake = touches_ducklake || IsDuckLake(context, entry.first);
      rebind.modified.insert(compat::Str(entry.first));
    }
    if (!duckdb_rebinds && !touches_ducklake) {
      return duckdb::RebindQueryInfo::DO_NOT_REBIND;
    }
    rebind.must_keep_catalogs =
        touches_ducklake && prepared.properties.bound_all_parameters;
    rebinds_.push_back(std::move(rebind));
    return duckdb::RebindQueryInfo::ATTEMPT_TO_REBIND;
  }

  // `name` is a std::string on DuckDB 1.x and a duckdb::Identifier on 2.x.
  template <class NAME>
  static bool IsDuckLake(duckdb::ClientContext& context, const NAME& name) {
    auto database = duckdb::DatabaseManager::Get(context).GetDatabase(context, name);
    // A detached database is DuckDB's error to report.
    return database && database->GetCatalog().GetCatalogType() == "ducklake";
  }

  static void RequirePreparedCatalog(const std::unordered_set<std::string>& prepared_for,
                                     const std::string& name) {
    if (prepared_for.count(name) == 0) {
      throw duckdb::BinderException(
          "This prepared statement now resolves to catalog \"%s\", which it did not use "
          "when it was prepared (the session's catalog or search path changed, or an "
          "object it names was replaced). Prepare the statement again.",
          name);
    }
  }

  void ForgetRebinds() {
    std::lock_guard<std::mutex> guard(mutex_);
    rebinds_.clear();
  }

  void ForgetTransaction() {
    std::lock_guard<std::mutex> guard(mutex_);
    bound_in_transaction_.clear();
  }

  std::weak_ptr<ClientSession> session_;
  // DuckDB calls these hooks under the connection's context lock; the mutex
  // only makes that assumption harmless.
  std::mutex mutex_;
  // Prepared statements bound since the open transaction began. Only compared
  // by address, never dereferenced.
  std::unordered_set<const duckdb::PreparedStatementData*> bound_in_transaction_;
  // The re-binds asked for while the current statement is being bound, until
  // OnFinalizePrepare has looked at them.
  std::vector<Rebind> rebinds_;
};

// Whether a session's guard is registered on `context`. The access checks on
// statements DuckDB plans by itself depend on it.
inline bool IsPreparedStatementGuardRegistered(duckdb::ClientContext& context) {
  return context.registered_state->Get<PreparedStatementGuard>(
             PreparedStatementGuard::kStateName) != nullptr;
}

// Registers the guard on a session's connection.
inline void RegisterPreparedStatementGuard(
    const std::shared_ptr<ClientSession>& session) {
  session->connection->Get().context->registered_state->Insert(
      PreparedStatementGuard::kStateName,
      duckdb::make_shared_ptr<PreparedStatementGuard>(session));
}

}  // namespace gizmosql::ddb
