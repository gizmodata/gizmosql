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

// Keeps a prepared statement from running a plan that points into freed
// DuckLake catalog entries.
//
// GizmoSQL prepares a statement in one transaction (DuckDBStatement::Create)
// and executes it in a later one. DuckDB reuses the prepared plan as long as
// each catalog it touches reports the catalog version it had when the plan was
// bound. DuckLake reports the schema version of the transaction's snapshot,
// but the catalog entries a plan points to belong to one *load* of that schema
// version: DuckLake keeps them in DuckDB's object cache, pinned only while the
// transaction that looked them up is open. The cached load is dropped by a
// schema-changing commit of any session (CREATE/DROP TABLE, ALTER TABLE ...),
// and also without any schema change: by ducklake_expire_snapshots(), by the
// cleanup after flushing inlined data, and by the buffer pool under memory
// pressure. The version number DuckDB compares does not change with any of
// those (a transaction that took its snapshot just before a schema change
// still sees the old number), so DuckDB hands the statement its old plan,
// whose table entries are freed: the server dies with SIGSEGV or SIGBUS, or
// the statement fails in odd ways (duckdb/duckdb#28326, duckdb/ducklake#1911).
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
// A re-bind resolves unqualified names against the session's catalog and
// search path as they are now, while GizmoSQL checked the statement's access
// (CheckStatementAccess) against the catalogs it resolved to when it was
// prepared. So a statement this guard re-binds may only touch catalogs it
// touched then; otherwise it is refused and has to be prepared again.

#include <duckdb.hpp>

#include "duckdb_compat.h"

#include <mutex>
#include <optional>
#include <string>
#include <unordered_set>

#include <duckdb/catalog/catalog.hpp>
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

class DuckLakePlanGuard : public duckdb::ClientContextState {
 public:
  static constexpr const char* kStateName = "gizmosql_ducklake_plan_guard";

  // DuckDB only calls OnFinalizePrepare when a registered state says so.
  bool CanRequestRebind() override { return true; }

  // Called as DuckDB finishes planning a statement on the connection.
  duckdb::RebindQueryInfo OnFinalizePrepare(duckdb::ClientContext&,
                                            duckdb::PreparedStatementData& planned,
                                            duckdb::PreparedStatementMode mode) override {
    std::lock_guard<std::mutex> guard(mutex_);
#if GIZMOSQL_DUCKDB_MAJOR_VERSION >= 2
    // 2.x prepares through a PREPARE statement and runs through an EXECUTE
    // statement, which carries the properties of the statement as re-bound.
    (void)mode;
    const bool is_rebind =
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
    // 1.x plans the statement itself, when it is prepared and again when it is
    // re-bound; a re-bind this guard asked for follows directly on the request.
    const bool is_rebind = forced_rebind_.has_value();
    const duckdb::PreparedStatementData* prepared =
        mode == duckdb::PreparedStatementMode::PREPARE_ONLY ? &planned : nullptr;
#endif
    if (is_rebind && forced_rebind_) {
      const auto checked = std::move(*forced_rebind_);
      forced_rebind_.reset();
      for (const auto& entry : planned.properties.read_databases) {
        RequireCheckedCatalog(checked.read, compat::Str(entry.first));
      }
      for (const auto& entry : planned.properties.modified_databases) {
        RequireCheckedCatalog(checked.modified, compat::Str(entry.first));
      }
    } else if (prepared) {
      // Bound in the transaction that is open now.
      bound_in_transaction_.insert(prepared);
    }
    return duckdb::RebindQueryInfo::DO_NOT_REBIND;
  }

  // Called each time a prepared statement is about to run, before its plan is
  // used, inside the transaction that will run it.
#if GIZMOSQL_DUCKDB_MAJOR_VERSION >= 2
  duckdb::RebindQueryInfo OnRebindPreparedStatement(
      duckdb::ClientContext& context, duckdb::BindPreparedStatementCallbackInfo& info,
      duckdb::RebindQueryInfo current_rebind) override {
    return RebindUnlessPinned(context, info.prepared_statement, current_rebind);
  }
#else
  duckdb::RebindQueryInfo OnExecutePrepared(
      duckdb::ClientContext& context, duckdb::PreparedStatementCallbackInfo& info,
      duckdb::RebindQueryInfo current_rebind) override {
    return RebindUnlessPinned(context, info.prepared_statement, current_rebind);
  }
#endif

  // A requested re-bind belongs to the query that asked for it, also when that
  // query failed before the re-bind was checked.
  void QueryEnd(duckdb::ClientContext&) override {
    std::lock_guard<std::mutex> guard(mutex_);
    forced_rebind_.reset();
  }

  void TransactionBegin(duckdb::MetaTransaction&, duckdb::ClientContext&) override {
    ForgetTransaction();
  }
  void TransactionCommit(duckdb::MetaTransaction&, duckdb::ClientContext&) override {
    ForgetTransaction();
  }
  void TransactionRollback(duckdb::MetaTransaction&, duckdb::ClientContext&) override {
    ForgetTransaction();
  }

 private:
  // The catalogs a prepared statement read and modified when it was prepared.
  struct CheckedCatalogs {
    std::unordered_set<std::string> read;
    std::unordered_set<std::string> modified;
  };

  duckdb::RebindQueryInfo RebindUnlessPinned(duckdb::ClientContext& context,
                                             duckdb::PreparedStatementData& prepared,
                                             duckdb::RebindQueryInfo current_rebind) {
    std::lock_guard<std::mutex> guard(mutex_);
    forced_rebind_.reset();
    if (current_rebind == duckdb::RebindQueryInfo::ATTEMPT_TO_REBIND) {
      return current_rebind;
    }
    if (bound_in_transaction_.count(&prepared) != 0) {
      return duckdb::RebindQueryInfo::DO_NOT_REBIND;
    }
    bool touches_ducklake = false;
    CheckedCatalogs checked;
    for (const auto& entry : prepared.properties.read_databases) {
      touches_ducklake = touches_ducklake || IsDuckLake(context, entry.first);
      checked.read.insert(compat::Str(entry.first));
    }
    for (const auto& entry : prepared.properties.modified_databases) {
      touches_ducklake = touches_ducklake || IsDuckLake(context, entry.first);
      checked.modified.insert(compat::Str(entry.first));
    }
    if (!touches_ducklake) {
      return duckdb::RebindQueryInfo::DO_NOT_REBIND;
    }
    forced_rebind_ = std::move(checked);
    return duckdb::RebindQueryInfo::ATTEMPT_TO_REBIND;
  }

  // `name` is a std::string on DuckDB 1.x and a duckdb::Identifier on 2.x.
  template <class NAME>
  static bool IsDuckLake(duckdb::ClientContext& context, const NAME& name) {
    auto database = duckdb::DatabaseManager::Get(context).GetDatabase(context, name);
    // A detached database is DuckDB's error to report.
    return database && database->GetCatalog().GetCatalogType() == "ducklake";
  }

  static void RequireCheckedCatalog(const std::unordered_set<std::string>& checked,
                                    const std::string& name) {
    if (checked.count(name) == 0) {
      throw duckdb::BinderException(
          "This prepared statement now resolves to catalog \"%s\", which it did not use "
          "when it was prepared (the session's catalog or search path changed, or an "
          "object it names was replaced). Prepare the statement again.",
          name);
    }
  }

  void ForgetTransaction() {
    std::lock_guard<std::mutex> guard(mutex_);
    bound_in_transaction_.clear();
  }

  // DuckDB calls these hooks under the connection's context lock; the mutex
  // only makes that assumption harmless.
  std::mutex mutex_;
  // Prepared statements bound since the open transaction began. Only compared
  // by address, never dereferenced.
  std::unordered_set<const duckdb::PreparedStatementData*> bound_in_transaction_;
  // Set while DuckDB re-binds a statement because this guard asked for it.
  std::optional<CheckedCatalogs> forced_rebind_;
};

// Registers the guard on a connection that runs client statements.
inline void RegisterDuckLakePlanGuard(duckdb::Connection& connection) {
  connection.context->registered_state->Insert(
      DuckLakePlanGuard::kStateName, duckdb::make_shared_ptr<DuckLakePlanGuard>());
}

}  // namespace gizmosql::ddb
