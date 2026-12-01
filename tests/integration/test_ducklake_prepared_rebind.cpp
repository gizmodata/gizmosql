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

// Prepared statements on a DuckLake catalog while other sessions change its
// schema.
//
// GizmoSQL prepares a statement in one transaction and executes it in a later
// one. DuckLake keeps the catalog entries a prepared plan points to only while
// the transaction that bound it is open; a schema-changing commit by another
// session (CREATE/DROP TABLE, ALTER TABLE ADD COLUMN) in between frees them,
// while DuckDB still sees the same catalog version and reuses the plan. The
// statement then runs on freed memory: the server dies with SIGSEGV or SIGBUS,
// or the statement fails in odd ways (duckdb/duckdb#28326,
// duckdb/ducklake#1911). GizmoSQL therefore has DuckDB bind such a statement
// again in the transaction that executes it (PreparedStatementGuard). Without that,
// the tests here crash the test binary or fail (which ones depends on the
// DuckDB version; each test says what it needs the guard for).
//
// The catalog is a local DuckLake (DuckDB file metadata, local Parquet data):
// no PostgreSQL or object storage needed, only the ducklake extension.

#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "arrow/api.h"
#include "arrow/flight/sql/client.h"
#include "arrow/flight/sql/types.h"
#include "arrow/testing/gtest_util.h"
#include "test_server_fixture.h"
#include "test_util.h"

using arrow::flight::sql::FlightSqlClient;

namespace {

namespace fs = std::filesystem;

const char* const kLake = "rebind_lake";

// True when built with ThreadSanitizer (GCC and Clang spellings).
constexpr bool UnderThreadSanitizer() {
#if defined(__SANITIZE_THREAD__)
  return true;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
  return true;
#else
  return false;
#endif
#else
  return false;
#endif
}

// Relative to the working directory, like the other DuckLake tests' data.
fs::path LakeDir() { return fs::path("data") / "ducklake_prepared_rebind_test"; }

// One Flight SQL session: its own connection and bearer token, so its own
// DuckDB connection on the server.
struct Session {
  std::unique_ptr<FlightSqlClient> client;
  arrow::flight::FlightCallOptions options;

  arrow::Status Update(const std::string& sql) {
    return client->ExecuteUpdate(options, sql).status();
  }

  arrow::Result<std::shared_ptr<arrow::Table>> Query(const std::string& sql) {
    ARROW_ASSIGN_OR_RAISE(auto info, client->Execute(options, sql));
    ARROW_ASSIGN_OR_RAISE(auto stream,
                          client->DoGet(options, info->endpoints()[0].ticket));
    return stream->ToTable();
  }

  // The first column of the first row, as an int64.
  arrow::Result<int64_t> Int(const std::string& sql) {
    ARROW_ASSIGN_OR_RAISE(auto table, Query("SELECT CAST((" + sql + ") AS BIGINT)"));
    if (table->num_rows() != 1) {
      return arrow::Status::Invalid("expected one row from: ", sql);
    }
    ARROW_ASSIGN_OR_RAISE(auto scalar, table->column(0)->GetScalar(0));
    return std::static_pointer_cast<arrow::Int64Scalar>(scalar)->value;
  }
};

class DuckLakePreparedRebindFixture
    : public gizmosql::testing::ServerTestFixture<DuckLakePreparedRebindFixture> {
 public:
  static gizmosql::testing::TestServerConfig GetConfig() {
    return {
        .database_filename = "ducklake_prepared_rebind_test.db",
        .port = 31680,
        .health_port = 31681,
        .username = "rebind_tester",
        .password = "rebind_tester",
    };
  }

  static void TearDownTestSuite() {
    // Detach the test catalogs while the server is still up, so the server's
    // database closes with nothing of theirs left in it (on Windows the next
    // fixture cannot open the shared instrumentation database otherwise).
    if (lake_attached_) {
      auto session = Connect();
      EXPECT_TRUE(session.ok()) << session.status().ToString();
      if (session.ok()) {
        auto detached = session->Update(std::string("DETACH ") + kLake);
        EXPECT_TRUE(detached.ok()) << detached.ToString();
        detached = session->Update("DETACH DATABASE IF EXISTS rebind_other");
        EXPECT_TRUE(detached.ok()) << detached.ToString();
      }
      lake_attached_ = false;
    }
    gizmosql::testing::ServerTestFixture<
        DuckLakePreparedRebindFixture>::TearDownTestSuite();
    std::error_code ec;
    fs::remove_all(LakeDir(), ec);
  }

 protected:
  void SetUp() override {
    if (UnderThreadSanitizer()) {
      GTEST_SKIP() << "the DuckLake extension is a prebuilt, uninstrumented binary: "
                      "ThreadSanitizer reports false races in it";
    }
  }

  static arrow::Result<Session> Connect() {
    const auto config = GetConfig();
    ARROW_ASSIGN_OR_RAISE(auto location,
                          arrow::flight::Location::ForGrpcTcp("localhost", config.port));
    ARROW_ASSIGN_OR_RAISE(auto client,
                          arrow::flight::FlightClient::Connect(
                              location, arrow::flight::FlightClientOptions{}));
    Session session;
    ARROW_ASSIGN_OR_RAISE(auto bearer, client->AuthenticateBasicToken({}, config.username,
                                                                      config.password));
    session.options.headers.push_back(bearer);
    session.client = std::make_unique<FlightSqlClient>(std::move(client));
    return session;
  }

  // Attaches a fresh local DuckLake once per test suite; later calls are no-ops.
  void EnsureLake(Session& session) {
    if (!lake_attached_) {
      arrow::Status status;
      std::error_code ec;
      fs::remove_all(LakeDir(), ec);
      fs::create_directories(LakeDir() / "data", ec);
      const std::string metadata = (LakeDir() / "meta.ducklake").generic_string();
      const std::string data = (LakeDir() / "data").generic_string() + "/";
      for (const std::string& sql : {
               std::string("INSTALL ducklake"),
               std::string("LOAD ducklake"),
               "ATTACH 'ducklake:" + metadata + "' AS " + kLake + " (DATA_PATH '" + data +
                   "')",
               // Write Parquet files, as production catalogs with inlining off do:
               // the crash was in the insert operator's file-writing sink.
               std::string("CALL ") + kLake +
                   ".set_option('data_inlining_row_limit', '0')",
           }) {
        status = session.Update(sql);
        ASSERT_ARROW_OK(status);
      }
      lake_attached_ = true;
    }
  }

  // The schema version of the catalog's newest snapshot.
  int64_t SchemaVersion(Session& session) {
    auto version = session.Int(std::string("SELECT max(schema_version) FROM ") + kLake +
                               ".snapshots()");
    EXPECT_TRUE(version.ok()) << version.status().ToString();
    return version.ok() ? *version : -1;
  }

 private:
  static inline bool lake_attached_ = false;
};

}  // namespace

template <>
std::shared_ptr<arrow::flight::sql::FlightSqlServerBase>
    gizmosql::testing::ServerTestFixture<DuckLakePreparedRebindFixture>::server_{};
template <>
std::thread
    gizmosql::testing::ServerTestFixture<DuckLakePreparedRebindFixture>::server_thread_{};
template <>
std::atomic<bool>
    gizmosql::testing::ServerTestFixture<DuckLakePreparedRebindFixture>::server_ready_{
        false};
template <>
gizmosql::testing::TestServerConfig
    gizmosql::testing::ServerTestFixture<DuckLakePreparedRebindFixture>::config_{};

// The exact interleaving of duckdb/ducklake#1911: a statement prepared at schema
// version V is executed by a transaction that also reads version V, after
// another session's schema change dropped version V from DuckLake's cache.
// DuckDB sees an unchanged catalog version, so without a forced re-bind the
// insert runs on the freed table entry.
TEST_F(DuckLakePreparedRebindFixture, PreparedInsertAfterSchemaVersionIsEvicted) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto writer, Connect());
  ASSERT_ARROW_OK_AND_ASSIGN(auto other, Connect());
  EnsureLake(writer);

  const std::string lake = kLake;
  ASSERT_ARROW_OK(
      writer.Update("CREATE OR REPLACE TABLE " + lake + ".main.evict_t (i INTEGER)"));

  const int kRounds = 10;
  for (int round = 0; round < kRounds; ++round) {
    SCOPED_TRACE("round " + std::to_string(round));
    const std::string scratch = lake + ".main.evict_scratch_" + std::to_string(round);

    // Bound in its own (autocommit) transaction, at the current schema version.
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto prepared,
        writer.client->Prepare(writer.options,
                               "INSERT INTO " + lake + ".main.evict_t VALUES (42)"));
    const int64_t version_at_prepare = SchemaVersion(other);

    // The executing transaction takes its snapshot (same schema version) before
    // the other session's commit, without loading the schema.
    ASSERT_ARROW_OK(writer.Update("BEGIN TRANSACTION"));
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto snapshot, writer.Query("FROM ducklake_current_snapshot('" + lake + "')"));
    ASSERT_EQ(snapshot->num_rows(), 1);

    // Another session's schema change: evicts the cached schema the prepared
    // plan points into, and loads the new version (reusing the freed memory).
    ASSERT_ARROW_OK(other.Update("CREATE TABLE " + scratch + " (i INTEGER, s VARCHAR)"));
    ASSERT_ARROW_OK_AND_ASSIGN(auto scratch_rows,
                               other.Int("SELECT count(*) FROM " + scratch));
    ASSERT_EQ(scratch_rows, 0);
    // The forcing step worked: a schema change was committed after the prepare.
    ASSERT_EQ(SchemaVersion(other), version_at_prepare + 1);

    ASSERT_ARROW_OK_AND_ASSIGN(auto inserted, prepared->ExecuteUpdate(writer.options));
    ASSERT_EQ(inserted, 1);
    ASSERT_ARROW_OK(writer.Update("COMMIT"));
    ASSERT_ARROW_OK(prepared->Close(writer.options));

    ASSERT_ARROW_OK(other.Update("DROP TABLE " + scratch));
  }

  ASSERT_ARROW_OK_AND_ASSIGN(auto rows, other.Int("SELECT count(*) FROM " + lake +
                                                  ".main.evict_t WHERE i = 42"));
  ASSERT_EQ(rows, kRounds);
  ASSERT_ARROW_OK(other.Update("DROP TABLE " + lake + ".main.evict_t"));
}

// The same interleaving for a statement prepared with SQL (PREPARE p AS ...) and
// run with EXECUTE p. DuckDB asks about such a statement through another hook
// than for the client API's prepared statements. Without the guard the insert
// runs on the freed table entry: it crashes, fails with a nonsense binder
// error, or reports its row and writes it into the table the other session
// just created. Each round also runs EXECUTE p as part of a multi-statement
// batch, which GizmoSQL hands to DuckDB as text instead of preparing it.
TEST_F(DuckLakePreparedRebindFixture, SqlPrepareExecuteAfterSchemaVersionIsEvicted) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto writer, Connect());
  ASSERT_ARROW_OK_AND_ASSIGN(auto other, Connect());
  EnsureLake(writer);

  const std::string lake = kLake;
  ASSERT_ARROW_OK(
      writer.Update("CREATE OR REPLACE TABLE " + lake + ".main.sqlp_t (i INTEGER)"));

  const int kRounds = 10;
  for (int round = 0; round < kRounds; ++round) {
    SCOPED_TRACE("round " + std::to_string(round));
    const std::string scratch = lake + ".main.sqlp_scratch_" + std::to_string(round);

    ASSERT_ARROW_OK(writer.Update("PREPARE sqlp AS INSERT INTO " + lake +
                                  ".main.sqlp_t VALUES (42)"));
    const int64_t version_at_prepare = SchemaVersion(other);

    ASSERT_ARROW_OK(writer.Update("BEGIN TRANSACTION"));
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto snapshot, writer.Query("FROM ducklake_current_snapshot('" + lake + "')"));
    ASSERT_EQ(snapshot->num_rows(), 1);

    ASSERT_ARROW_OK(other.Update("CREATE TABLE " + scratch + " (i INTEGER, s VARCHAR)"));
    ASSERT_ARROW_OK_AND_ASSIGN(auto scratch_rows,
                               other.Int("SELECT count(*) FROM " + scratch));
    ASSERT_EQ(scratch_rows, 0);
    ASSERT_EQ(SchemaVersion(other), version_at_prepare + 1);

    ASSERT_ARROW_OK_AND_ASSIGN(
        auto inserted, writer.client->ExecuteUpdate(writer.options, "EXECUTE sqlp"));
    ASSERT_EQ(inserted, 1);
    ASSERT_ARROW_OK(writer.Update("COMMIT"));

    // The row went where the statement said, not into the table whose entry
    // took the freed one's place.
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto in_target, other.Int("SELECT count(*) FROM " + lake + ".main.sqlp_t"));
    ASSERT_EQ(in_target, 2 * round + 1);
    ASSERT_ARROW_OK_AND_ASSIGN(auto in_scratch,
                               other.Int("SELECT count(*) FROM " + scratch));
    ASSERT_EQ(in_scratch, 0);

    // In a batch (autocommit: a batch inside an explicit transaction is a
    // different matter on DuckDB 2.x).
    ASSERT_ARROW_OK(writer.Update("EXECUTE sqlp; SELECT 1"));
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto after_batch, other.Int("SELECT count(*) FROM " + lake + ".main.sqlp_t"));
    ASSERT_EQ(after_batch, 2 * round + 2);
    ASSERT_ARROW_OK(writer.Update("DEALLOCATE sqlp"));
    ASSERT_ARROW_OK(other.Update("DROP TABLE " + scratch));
  }
  ASSERT_ARROW_OK(other.Update("DROP TABLE " + lake + ".main.sqlp_t"));
}

// No schema change at all: client-side prepared statements with parameters are
// kept while another session commits data and expires old snapshots. Expiring
// a snapshot drops the cached schema of its schema version, which is the
// current one here, so the version DuckDB compares never changes while the
// entries the prepared plans point to are freed (DuckDB 2.0's DuckLake).
// Also checks what a kept statement owes its client: parameters still bind,
// and a query with a fixed select list keeps the result schema it reported
// when it was prepared.
TEST_F(DuckLakePreparedRebindFixture, PreparedStatementsOutliveSnapshotExpiry) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto writer, Connect());
  ASSERT_ARROW_OK_AND_ASSIGN(auto other, Connect());
  EnsureLake(writer);

  const std::string lake = kLake;
  const std::string table = lake + ".main.expire_t";
  ASSERT_ARROW_OK(
      writer.Update("CREATE OR REPLACE TABLE " + table + " (id INTEGER, name VARCHAR)"));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto insert,
      writer.client->Prepare(writer.options,
                             "INSERT INTO " + table + " (id, name) VALUES (?, ?)"));
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto select, writer.client->Prepare(writer.options, "SELECT id, name FROM " +
                                                              table + " WHERE id = ?"));
  const auto select_schema = select->dataset_schema();
  ASSERT_NE(select_schema, nullptr);
  ASSERT_EQ(select_schema->num_fields(), 2);

  auto params_schema = arrow::schema(
      {arrow::field("id", arrow::int32()), arrow::field("name", arrow::utf8())});
  auto id_schema = arrow::schema({arrow::field("id", arrow::int32())});
  const int64_t schema_version = SchemaVersion(other);

  const int kRounds = 12;
  for (int round = 0; round < kRounds; ++round) {
    SCOPED_TRACE("round " + std::to_string(round));
    // Another session: a data commit, then expire every older snapshot, then
    // read (which loads the schema again, into the memory just freed).
    ASSERT_ARROW_OK(other.Update("INSERT INTO " + table + " VALUES (" +
                                 std::to_string(1000 + round) + ", 'other')"));
    ASSERT_ARROW_OK(other.Update("CALL ducklake_expire_snapshots('" + lake +
                                 "', older_than => now())"));
    ASSERT_ARROW_OK_AND_ASSIGN(auto seen, other.Int("SELECT count(*) FROM " + table));
    ASSERT_EQ(seen, 2 * round + 1);
    // The forcing step is what it claims to be: no schema change happened.
    ASSERT_EQ(SchemaVersion(other), schema_version);

    arrow::Int32Builder ids;
    arrow::StringBuilder names;
    ASSERT_ARROW_OK(ids.Append(round));
    ASSERT_ARROW_OK(names.Append("name-" + std::to_string(round)));
    std::shared_ptr<arrow::Array> id_array, name_array;
    ASSERT_ARROW_OK(ids.Finish(&id_array));
    ASSERT_ARROW_OK(names.Finish(&name_array));
    ASSERT_ARROW_OK(insert->SetParameters(
        arrow::RecordBatch::Make(params_schema, 1, {id_array, name_array})));
    ASSERT_ARROW_OK_AND_ASSIGN(auto inserted, insert->ExecuteUpdate(writer.options));
    ASSERT_EQ(inserted, 1);

    ASSERT_ARROW_OK(
        select->SetParameters(arrow::RecordBatch::Make(id_schema, 1, {id_array})));
    ASSERT_ARROW_OK_AND_ASSIGN(auto info, select->Execute(writer.options));
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto stream, writer.client->DoGet(writer.options, info->endpoints()[0].ticket));
    ASSERT_ARROW_OK_AND_ASSIGN(auto result, stream->ToTable());
    ASSERT_TRUE(result->schema()->Equals(*select_schema, /*check_metadata=*/false))
        << result->schema()->ToString() << " vs " << select_schema->ToString();
    ASSERT_EQ(result->num_rows(), 1);
    ASSERT_ARROW_OK_AND_ASSIGN(auto name, result->column(1)->GetScalar(0));
    ASSERT_EQ(name->ToString(), "name-" + std::to_string(round));
  }

  ASSERT_ARROW_OK_AND_ASSIGN(auto rows, other.Int("SELECT count(*) FROM " + table));
  ASSERT_EQ(rows, 2 * kRounds);
  ASSERT_ARROW_OK(insert->Close(writer.options));
  ASSERT_ARROW_OK(select->Close(writer.options));
  ASSERT_ARROW_OK(other.Update("DROP TABLE " + table));
}

// A statement prepared and executed inside one explicit transaction keeps the
// plan it was prepared with: DuckLake pins the schema for the transaction, so
// nothing needs to be re-bound, and the statement still targets the table its
// name resolved to when it was prepared.
TEST_F(DuckLakePreparedRebindFixture, StatementPreparedInOpenTransactionKeepsItsPlan) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto writer, Connect());
  ASSERT_ARROW_OK_AND_ASSIGN(auto other, Connect());
  EnsureLake(writer);

  const std::string lake = kLake;
  for (const std::string& sql : {
           "CREATE SCHEMA IF NOT EXISTS " + lake + ".keep_s1",
           "CREATE SCHEMA IF NOT EXISTS " + lake + ".keep_s2",
           "CREATE OR REPLACE TABLE " + lake + ".keep_s1.t (i INTEGER)",
           "CREATE OR REPLACE TABLE " + lake + ".keep_s2.t (i INTEGER)",
           "USE " + lake + ".keep_s1",
           std::string("BEGIN TRANSACTION"),
       }) {
    ASSERT_ARROW_OK(writer.Update(sql));
  }
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto prepared, writer.client->Prepare(writer.options, "INSERT INTO t VALUES (42)"));
  // Another session's schema change evicts the schema version the plan uses,
  // and the session moves to a schema where the same name means another table.
  ASSERT_ARROW_OK(
      other.Update("CREATE OR REPLACE TABLE " + lake + ".main.keep_scratch (i INTEGER)"));
  ASSERT_ARROW_OK(writer.Update("USE " + lake + ".keep_s2"));
  ASSERT_ARROW_OK_AND_ASSIGN(auto inserted, prepared->ExecuteUpdate(writer.options));
  ASSERT_EQ(inserted, 1);
  ASSERT_ARROW_OK(writer.Update("COMMIT"));
  ASSERT_ARROW_OK(prepared->Close(writer.options));

  ASSERT_ARROW_OK_AND_ASSIGN(auto in_s1,
                             other.Int("SELECT count(*) FROM " + lake + ".keep_s1.t"));
  ASSERT_ARROW_OK_AND_ASSIGN(auto in_s2,
                             other.Int("SELECT count(*) FROM " + lake + ".keep_s2.t"));
  EXPECT_EQ(in_s1, 1);
  EXPECT_EQ(in_s2, 0);
  for (const std::string& sql : {
           "DROP TABLE " + lake + ".keep_s1.t",
           "DROP TABLE " + lake + ".keep_s2.t",
           "DROP TABLE " + lake + ".main.keep_scratch",
       }) {
    ASSERT_ARROW_OK(other.Update(sql));
  }
}

// A re-bind resolves unqualified names against the session's current catalog,
// which may not be the one the statement was prepared under. A statement on a
// DuckLake catalog that would now reach another catalog is refused instead of
// being run there, whoever asked for the re-bind.
TEST_F(DuckLakePreparedRebindFixture, RebindIsRefusedWhenItWouldReachAnotherCatalog) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto writer, Connect());
  ASSERT_ARROW_OK_AND_ASSIGN(auto other, Connect());
  EnsureLake(writer);

  const std::string lake = kLake;
  for (const std::string& sql : {
           std::string("ATTACH IF NOT EXISTS ':memory:' AS rebind_other"),
           "CREATE OR REPLACE TABLE " + lake + ".main.switch_t (i INTEGER)",
           std::string("CREATE OR REPLACE TABLE rebind_other.main.switch_t (i INTEGER)"),
           "USE " + lake,
       }) {
    ASSERT_ARROW_OK(writer.Update(sql));
  }
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto prepared,
      writer.client->Prepare(writer.options, "INSERT INTO switch_t VALUES (42)"));

  // Same catalog as when it was prepared: runs.
  ASSERT_ARROW_OK_AND_ASSIGN(auto inserted, prepared->ExecuteUpdate(writer.options));
  ASSERT_EQ(inserted, 1);

  // The name now resolves to a table in another catalog: refused, nothing written.
  ASSERT_ARROW_OK(writer.Update("USE rebind_other"));
  auto refused = prepared->ExecuteUpdate(writer.options);
  ASSERT_FALSE(refused.ok());
  EXPECT_NE(refused.status().ToString().find(
                "now resolves to catalog \"rebind_other\", which it did not use when it "
                "was prepared"),
            std::string::npos)
      << refused.status().ToString();
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto in_other, other.Int("SELECT count(*) FROM rebind_other.main.switch_t"));
  EXPECT_EQ(in_other, 0);

  // Back in the catalog it was prepared for, the same handle runs again.
  ASSERT_ARROW_OK(writer.Update("USE " + lake));
  ASSERT_ARROW_OK_AND_ASSIGN(auto inserted_again,
                             prepared->ExecuteUpdate(writer.options));
  ASSERT_EQ(inserted_again, 1);

  // The same when DuckDB binds the statement again of its own accord, here
  // because another session changed the schema of the catalog it was prepared
  // for.
  ASSERT_ARROW_OK(other.Update("CREATE OR REPLACE TABLE " + lake +
                               ".main.switch_marker (i INTEGER)"));
  ASSERT_ARROW_OK(writer.Update("USE rebind_other"));
  auto refused_again = prepared->ExecuteUpdate(writer.options);
  ASSERT_FALSE(refused_again.ok());
  EXPECT_NE(refused_again.status().ToString().find(
                "now resolves to catalog \"rebind_other\", which it did not use when it "
                "was prepared"),
            std::string::npos)
      << refused_again.status().ToString();
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto still_none, other.Int("SELECT count(*) FROM rebind_other.main.switch_t"));
  EXPECT_EQ(still_none, 0);
  ASSERT_ARROW_OK(writer.Update("USE " + lake));
  ASSERT_ARROW_OK_AND_ASSIGN(auto inserted_third,
                             prepared->ExecuteUpdate(writer.options));
  ASSERT_EQ(inserted_third, 1);
  ASSERT_ARROW_OK(prepared->Close(writer.options));
  ASSERT_ARROW_OK(other.Update("DROP TABLE " + lake + ".main.switch_marker"));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto in_lake, other.Int("SELECT count(*) FROM " + lake + ".main.switch_t"));
  EXPECT_EQ(in_lake, 3);
  ASSERT_ARROW_OK(other.Update("DROP TABLE " + lake + ".main.switch_t"));
  ASSERT_ARROW_OK(other.Update("DROP TABLE rebind_other.main.switch_t"));
}
// The same refusal when the kept statement is an EXECUTE of a statement prepared
// with SQL. Re-binding it asks about the inner statement too (here DuckDB wants
// to re-bind that one by itself, because the argument's type differs from the
// parameter's), and the outer statement's check must survive that.
TEST_F(DuckLakePreparedRebindFixture, RefusalSurvivesANestedExecute) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto writer, Connect());
  ASSERT_ARROW_OK_AND_ASSIGN(auto other, Connect());
  EnsureLake(writer);

  const std::string lake = kLake;
  for (const std::string& sql : {
           std::string("ATTACH IF NOT EXISTS ':memory:' AS rebind_other"),
           "CREATE OR REPLACE TABLE " + lake + ".main.nested_t (i INTEGER)",
           std::string("CREATE OR REPLACE TABLE rebind_other.main.nested_t (i INTEGER)"),
           "USE " + lake,
           std::string("PREPARE nested_p AS INSERT INTO nested_t VALUES ($1)"),
       }) {
    ASSERT_ARROW_OK(writer.Update(sql));
  }
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto prepared,
      writer.client->Prepare(writer.options, "EXECUTE nested_p(CAST(7 AS BIGINT))"));

  ASSERT_ARROW_OK_AND_ASSIGN(auto inserted, prepared->ExecuteUpdate(writer.options));
  ASSERT_EQ(inserted, 1);

  ASSERT_ARROW_OK(writer.Update("USE rebind_other"));
  auto refused = prepared->ExecuteUpdate(writer.options);
  ASSERT_FALSE(refused.ok());
  EXPECT_NE(refused.status().ToString().find(
                "now resolves to catalog \"rebind_other\", which it did not use when it "
                "was prepared"),
            std::string::npos)
      << refused.status().ToString();
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto in_other, other.Int("SELECT count(*) FROM rebind_other.main.nested_t"));
  EXPECT_EQ(in_other, 0);

  ASSERT_ARROW_OK(writer.Update("USE " + lake));
  ASSERT_ARROW_OK_AND_ASSIGN(auto inserted_again,
                             prepared->ExecuteUpdate(writer.options));
  ASSERT_EQ(inserted_again, 1);
  ASSERT_ARROW_OK(prepared->Close(writer.options));
  ASSERT_ARROW_OK(writer.Update("DEALLOCATE nested_p"));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto in_lake, other.Int("SELECT count(*) FROM " + lake + ".main.nested_t"));
  EXPECT_EQ(in_lake, 2);
  ASSERT_ARROW_OK(other.Update("DROP TABLE " + lake + ".main.nested_t"));
  ASSERT_ARROW_OK(other.Update("DROP TABLE rebind_other.main.nested_t"));
}

// A statement whose re-bind fails (its table is gone) must fail by itself: the
// session's next statement, which has nothing to do with it, runs. On DuckDB
// 1.x the failing re-bind happens while the EXECUTE is being prepared, outside
// any query.
TEST_F(DuckLakePreparedRebindFixture, FailedRebindLeavesNothingForTheNextStatement) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto writer, Connect());
  ASSERT_ARROW_OK_AND_ASSIGN(auto other, Connect());
  EnsureLake(writer);

  const std::string lake = kLake;
  for (const std::string& sql : {
           std::string("ATTACH IF NOT EXISTS ':memory:' AS rebind_other"),
           "CREATE OR REPLACE TABLE " + lake + ".main.gone_t (i INTEGER)",
           "CREATE OR REPLACE TABLE " + lake + ".main.gone_t2 (i INTEGER)",
           std::string("CREATE OR REPLACE TABLE rebind_other.main.next_t (i INTEGER)"),
           std::string("INSERT INTO rebind_other.main.next_t VALUES (1)"),
           "PREPARE gone_p AS INSERT INTO " + lake + ".main.gone_t VALUES (1)",
           "PREPARE gone_p2 AS INSERT INTO " + lake + ".main.gone_t2 VALUES (1)",
       }) {
    ASSERT_ARROW_OK(writer.Update(sql));
  }

  // Executed as a statement.
  ASSERT_ARROW_OK(other.Update("DROP TABLE " + lake + ".main.gone_t"));
  auto failed = writer.Update("EXECUTE gone_p");
  ASSERT_FALSE(failed.ok());
  EXPECT_NE(failed.ToString().find("gone_t"), std::string::npos) << failed.ToString();
  ASSERT_ARROW_OK_AND_ASSIGN(auto next,
                             writer.Int("SELECT count(*) FROM rebind_other.main.next_t"));
  EXPECT_EQ(next, 1);

  // Only prepared as a handle, never executed.
  ASSERT_ARROW_OK(other.Update("DROP TABLE " + lake + ".main.gone_t2"));
  auto handle = writer.client->Prepare(writer.options, "EXECUTE gone_p2");
  if (handle.ok()) {
    // DuckDB 2.x binds the EXECUTE when the handle runs.
    ASSERT_FALSE((*handle)->ExecuteUpdate(writer.options).ok());
    ASSERT_ARROW_OK((*handle)->Close(writer.options));
  }
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto next_handle,
      writer.client->Prepare(writer.options,
                             "INSERT INTO rebind_other.main.next_t VALUES (2)"));
  ASSERT_ARROW_OK_AND_ASSIGN(auto inserted, next_handle->ExecuteUpdate(writer.options));
  EXPECT_EQ(inserted, 1);
  ASSERT_ARROW_OK(next_handle->Close(writer.options));

  ASSERT_ARROW_OK_AND_ASSIGN(auto rows,
                             other.Int("SELECT count(*) FROM rebind_other.main.next_t"));
  EXPECT_EQ(rows, 2);
  ASSERT_ARROW_OK(writer.Update("DEALLOCATE gone_p"));
  ASSERT_ARROW_OK(writer.Update("DEALLOCATE gone_p2"));
  ASSERT_ARROW_OK(other.Update("DROP TABLE rebind_other.main.next_t"));
}

// The shape that crashed in production: several sessions, each in autocommit,
// creating, altering, loading and dropping their own tables in one DuckLake
// catalog. Every statement is prepared and then executed in a later
// transaction, so each one races the other sessions' schema commits.
//
// Not on the LTS channel: the DuckLake build for DuckDB 1.4 keeps every schema
// version loaded for as long as the catalog is attached, so this race does not
// exist there, and it keeps a transaction whose commit hit a conflict (with its
// metadata connection) alive in the catalog's transaction manager, which this
// test would provoke for nothing.
#if !GIZMOSQL_DUCKDB_CHANNEL_LTS
TEST_F(DuckLakePreparedRebindFixture, ConcurrentWritesAndSchemaChanges) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto setup, Connect());
  EnsureLake(setup);

  const int kWorkers = 4;
  const int kIterations = 15;
  std::atomic<int> completed{0};
  std::mutex failures_mutex;
  std::vector<std::string> failures;
  auto fail = [&](const std::string& what, const arrow::Status& status) {
    std::lock_guard<std::mutex> guard(failures_mutex);
    failures.push_back(what + ": " + status.ToString());
  };
  // DuckLake reports concurrent commits it cannot reconcile as a transaction
  // conflict; that is an answer, not the bug under test. Retried a few times.
  auto run = [&](Session& session, const std::string& sql) {
    arrow::Status status;
    for (int attempt = 0; attempt < 20; ++attempt) {
      status = session.Update(sql);
      if (status.ok()) return status;
      const auto message = status.ToString();
      if (message.find("onflict") == std::string::npos &&
          message.find("Failed to commit") == std::string::npos) {
        return status;
      }
    }
    return status;
  };

  std::vector<std::thread> threads;
  for (int worker = 0; worker < kWorkers; ++worker) {
    threads.emplace_back([&, worker] {
      auto session_result = Connect();
      if (!session_result.ok()) return fail("connect", session_result.status());
      auto session = std::move(*session_result);
      for (int k = 0; k < kIterations; ++k) {
        const std::string table = std::string(kLake) + ".main.stage_" +
                                  std::to_string(worker) + "_" + std::to_string(k);
        std::string values;
        for (int row = 0; row < 60; ++row) {
          values += (row ? ", " : "") + std::string("('key-") + std::to_string(row) +
                    "', " + std::to_string(4994948184064830045LL - row) + ")";
        }
        for (const std::string& sql : {
                 "CREATE OR REPLACE TABLE " + table +
                     " AS SELECT range AS id, 'c' || range AS customer_id FROM "
                     "range(200)",
                 "ALTER TABLE " + table + " ADD COLUMN system_id BIGINT",
                 "CREATE TABLE " + table + "_ids (key_0 VARCHAR, system_id BIGINT)",
             }) {
          auto status = run(session, sql);
          if (!status.ok()) return fail(sql, status);
        }
        {
          // The insert goes through a new session, as in the failing workload.
          auto insert_session = Connect();
          if (!insert_session.ok()) return fail("connect", insert_session.status());
          const std::string sql =
              "INSERT INTO " + table + "_ids (key_0, system_id) VALUES " + values;
          auto status = run(*insert_session, sql);
          if (!status.ok()) return fail(sql.substr(0, 80), status);
        }
        auto rows = session.Int("SELECT count(*) FROM " + table + "_ids");
        if (!rows.ok()) return fail("count", rows.status());
        if (*rows != 60) {
          return fail("count", arrow::Status::Invalid("expected 60 rows, got ", *rows));
        }
        for (const std::string& sql :
             {"DROP TABLE " + table + "_ids", "DROP TABLE " + table}) {
          auto status = run(session, sql);
          if (!status.ok()) return fail(sql, status);
        }
        completed.fetch_add(1);
      }
    });
  }
  for (auto& thread : threads) thread.join();

  for (const auto& failure : failures) ADD_FAILURE() << failure;
  ASSERT_EQ(completed.load(), kWorkers * kIterations);
  // The server is still there and the catalog is consistent.
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto leftovers,
      setup.Int(
          std::string("SELECT count(*) FROM duckdb_tables() WHERE database_name = '") +
          kLake + "' AND table_name LIKE 'stage_%'"));
  ASSERT_EQ(leftovers, 0);
}
#endif  // !GIZMOSQL_DUCKDB_CHANNEL_LTS
