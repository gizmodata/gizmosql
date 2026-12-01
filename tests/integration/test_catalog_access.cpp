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

#include <gtest/gtest.h>

#include <filesystem>
#include <optional>
#include <tuple>
#include <utility>
#include <algorithm>
#include <atomic>
#include <set>
#include <thread>
#include <chrono>
#include <random>
#include <sstream>

#include <jwt-cpp/jwt.h>

#include "arrow/flight/types.h"
#include "arrow/flight/sql/types.h"
#include "system_catalog.h"
#include "arrow/flight/sql/client.h"
#include "arrow/api.h"
#include "arrow/testing/gtest_util.h"
#include "test_util.h"
#include "test_server_fixture.h"
#ifdef GIZMOSQL_ENTERPRISE
#include "enterprise/enterprise_features.h"
#endif

using arrow::flight::sql::FlightSqlClient;

// Helper to check if enterprise license is available for catalog_permissions tests
bool HasEnterpriseLicense() {
#ifdef GIZMOSQL_ENTERPRISE
  return gizmosql::enterprise::EnterpriseFeatures::Instance()
      .IsCatalogPermissionsAvailable();
#else
  return false;
#endif
}

bool HasInstrumentationLicense() {
#ifdef GIZMOSQL_ENTERPRISE
  return gizmosql::enterprise::EnterpriseFeatures::Instance()
      .IsInstrumentationAvailable();
#else
  return false;
#endif
}

// Macro to skip tests that require enterprise catalog_permissions feature
#define SKIP_WITHOUT_LICENSE() \
  if (!HasEnterpriseLicense()) { \
    GTEST_SKIP() << "Catalog permissions is an enterprise feature. " \
                 << "Set GIZMOSQL_LICENSE_KEY_FILE environment variable."; \
  }

// Test secret key - must match the one used by the test server fixture
const std::string kTestSecretKey = "test_secret_key_for_testing";
const std::string kServerJWTIssuer = "gizmosql";
// The catalog name comes from the database filename without .db extension
const std::string kDefaultCatalog = "catalog_access_test";

// Helper to execute a statement and consume the result (required for DDL/DML to actually run)
arrow::Status ExecuteAndConsume(FlightSqlClient& client,
                                 const arrow::flight::FlightCallOptions& call_options,
                                 const std::string& query) {
  ARROW_ASSIGN_OR_RAISE(auto info, client.Execute(call_options, query));
  for (const auto& endpoint : info->endpoints()) {
    ARROW_ASSIGN_OR_RAISE(auto reader, client.DoGet(call_options, endpoint.ticket));
    ARROW_RETURN_NOT_OK(reader->ToTable().status());
  }
  return arrow::Status::OK();
}

// Simple UUID generation for tests (avoids Boost dependency issues)
std::string GenerateTestUUID() {
  static std::random_device rd;
  static std::mt19937 gen(rd());
  static std::uniform_int_distribution<> dis(0, 15);
  static std::uniform_int_distribution<> dis2(8, 11);

  std::stringstream ss;
  ss << std::hex;
  for (int i = 0; i < 8; i++) ss << dis(gen);
  ss << "-";
  for (int i = 0; i < 4; i++) ss << dis(gen);
  ss << "-4";  // Version 4
  for (int i = 0; i < 3; i++) ss << dis(gen);
  ss << "-";
  ss << dis2(gen);  // Variant
  for (int i = 0; i < 3; i++) ss << dis(gen);
  ss << "-";
  for (int i = 0; i < 12; i++) ss << dis(gen);

  return ss.str();
}

// Helper to create a JWT token with catalog_access claims
std::string CreateTestJWT(const std::string& username, const std::string& role,
                          const std::string& catalog_access_json = "") {
  auto builder = jwt::create()
                     .set_issuer(kServerJWTIssuer)
                     .set_type("JWT")
                     .set_id("test-" + GenerateTestUUID())
                     .set_issued_at(std::chrono::system_clock::now())
                     .set_expires_at(std::chrono::system_clock::now() + std::chrono::hours{24})
                     .set_payload_claim("sub", jwt::claim(username))
                     .set_payload_claim("role", jwt::claim(role))
                     .set_payload_claim("auth_method", jwt::claim(std::string("TestToken")))
                     .set_payload_claim("session_id", jwt::claim(GenerateTestUUID()));

  // Add catalog_access claim if provided
  if (!catalog_access_json.empty()) {
    // Parse the JSON and add as claim
    picojson::value v;
    std::string err = picojson::parse(v, catalog_access_json);
    if (err.empty()) {
      builder = builder.set_payload_claim("catalog_access", jwt::claim(v));
    }
  }

  return builder.sign(jwt::algorithm::hs256{kTestSecretKey});
}

// ============================================================================
// Test Fixture for Catalog Access Control Tests
// ============================================================================

class CatalogAccessServerFixture
    : public gizmosql::testing::ServerTestFixture<CatalogAccessServerFixture> {
 public:
  static gizmosql::testing::TestServerConfig GetConfig() {
    return {
        .database_filename = "catalog_access_test.db",
        .port = 31345,
        .health_port = 31346,
        .username = "tester",
        .password = "tester",
    };
  }

 protected:
  // Helper to create a FlightSqlClient with a custom JWT token
  arrow::Result<std::unique_ptr<FlightSqlClient>> CreateClientWithToken(
      const std::string& token) {
    arrow::flight::FlightClientOptions options;
    ARROW_ASSIGN_OR_RAISE(auto location,
                          arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ARROW_ASSIGN_OR_RAISE(auto client,
                          arrow::flight::FlightClient::Connect(location, options));
    return std::make_unique<FlightSqlClient>(std::move(client));
  }

  // Helper to get call options with a Bearer token
  arrow::flight::FlightCallOptions GetCallOptionsWithToken(const std::string& token) {
    arrow::flight::FlightCallOptions call_options;
    call_options.headers.push_back({"authorization", "Bearer " + token});
    return call_options;
  }
};

// Static member definitions required by the template
template <>
std::shared_ptr<arrow::flight::sql::FlightSqlServerBase>
    gizmosql::testing::ServerTestFixture<CatalogAccessServerFixture>::server_{};
template <>
std::thread gizmosql::testing::ServerTestFixture<CatalogAccessServerFixture>::server_thread_{};
template <>
std::atomic<bool>
    gizmosql::testing::ServerTestFixture<CatalogAccessServerFixture>::server_ready_{false};
template <>
gizmosql::testing::TestServerConfig
    gizmosql::testing::ServerTestFixture<CatalogAccessServerFixture>::config_{};

// ============================================================================
// System User Full Access Tests (Backward Compatibility)
// Users authenticated with system user/password have full access
// ============================================================================

TEST_F(CatalogAccessServerFixture, SystemUserHasFullAccess) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  arrow::flight::FlightClientOptions options;
  ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                             arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
  ASSERT_ARROW_OK_AND_ASSIGN(auto client,
                             arrow::flight::FlightClient::Connect(location, options));

  arrow::flight::FlightCallOptions call_options;
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto bearer, client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
  call_options.headers.push_back(bearer);

  FlightSqlClient sql_client(std::move(client));

  // System user should be able to create and write to any catalog
  ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, call_options, "CREATE TABLE sys_test_table (id INTEGER)"));
  // System user should be able to read
  ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, call_options, "SELECT * FROM sys_test_table"));
  // Clean up
  ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, call_options, "DROP TABLE sys_test_table"));
}

TEST_F(CatalogAccessServerFixture, SystemUserCanReadInstrumentation) {
  if (!HasInstrumentationLicense()) GTEST_SKIP() << "Requires licensed instrumentation";
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  arrow::flight::FlightClientOptions options;
  ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                             arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
  ASSERT_ARROW_OK_AND_ASSIGN(auto client,
                             arrow::flight::FlightClient::Connect(location, options));

  arrow::flight::FlightCallOptions call_options;
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto bearer, client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
  call_options.headers.push_back(bearer);

  FlightSqlClient sql_client(std::move(client));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // System user (admin) should be able to read instrumentation
  ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, call_options, "SELECT * FROM _gizmosql_instr.sessions LIMIT 1"));
}

TEST_F(CatalogAccessServerFixture, SystemUserCannotWriteInstrumentation) {
  if (!HasInstrumentationLicense()) GTEST_SKIP() << "Requires licensed instrumentation";
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  arrow::flight::FlightClientOptions options;
  ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                             arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
  ASSERT_ARROW_OK_AND_ASSIGN(auto client,
                             arrow::flight::FlightClient::Connect(location, options));

  arrow::flight::FlightCallOptions call_options;
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto bearer, client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
  call_options.headers.push_back(bearer);

  FlightSqlClient sql_client(std::move(client));

  // Even system user (admin) should not be able to write to instrumentation
  auto result = sql_client.Execute(call_options, "DELETE FROM _gizmosql_instr.sessions WHERE 1=0");
  ASSERT_FALSE(result.ok()) << "Admin should not be able to modify instrumentation";
}

// ============================================================================
// Token with No catalog_access Claim (Backward Compatibility)
// ============================================================================

TEST_F(CatalogAccessServerFixture, TokenWithoutCatalogAccessHasFullAccess) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string token = CreateTestJWT("test_user", "user");
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // User should have full access when no catalog_access rules are defined
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "CREATE TABLE test_no_rules (id INTEGER)"));
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "SELECT * FROM test_no_rules"));
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "DROP TABLE test_no_rules"));
}

// ============================================================================
// Token with catalog_access Rules - Basic Enforcement
// ============================================================================

TEST_F(CatalogAccessServerFixture, TokenWithReadOnlyAccessCannotWrite) {
  SKIP_WITHOUT_LICENSE();  // Token-based catalog permissions require enterprise license
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // First, create a table using system credentials
  {
    arrow::flight::FlightClientOptions options;
    ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                               arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ASSERT_ARROW_OK_AND_ASSIGN(auto client,
                               arrow::flight::FlightClient::Connect(location, options));
    arrow::flight::FlightCallOptions call_options;
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto bearer, client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
    call_options.headers.push_back(bearer);
    FlightSqlClient sql_client(std::move(client));
    ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, call_options, "CREATE TABLE IF NOT EXISTS readonly_test (id INTEGER)"));
  }

  // Create a token with read-only access to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}])";
  std::string token = CreateTestJWT("readonly_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Should be able to read
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "SELECT * FROM readonly_test"));

  // Should NOT be able to write
  auto write_result = client->Execute(call_options, "INSERT INTO readonly_test VALUES (1)");
  ASSERT_FALSE(write_result.ok()) << "Read-only user should not be able to write";
  ASSERT_TRUE(write_result.status().ToString().find("Access denied") != std::string::npos)
      << "Expected access denied error: " << write_result.status().ToString();
}

TEST_F(CatalogAccessServerFixture, TokenWithNoAccessCannotRead) {
  SKIP_WITHOUT_LICENSE();  // Token-based catalog permissions require enterprise license
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // First, create a table using system credentials
  {
    arrow::flight::FlightClientOptions options;
    ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                               arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ASSERT_ARROW_OK_AND_ASSIGN(auto client,
                               arrow::flight::FlightClient::Connect(location, options));
    arrow::flight::FlightCallOptions call_options;
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto bearer, client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
    call_options.headers.push_back(bearer);
    FlightSqlClient sql_client(std::move(client));
    ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, call_options, "CREATE TABLE IF NOT EXISTS noaccess_test (id INTEGER)"));
  }

  // Create a token with no access to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "none"}])";
  std::string token = CreateTestJWT("noaccess_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Should NOT be able to read
  auto read_result = client->Execute(call_options, "SELECT * FROM noaccess_test");
  ASSERT_FALSE(read_result.ok()) << "No-access user should not be able to read";
  ASSERT_TRUE(read_result.status().ToString().find("Access denied") != std::string::npos)
      << "Expected access denied error: " << read_result.status().ToString();
}

TEST_F(CatalogAccessServerFixture, TokenWithWriteAccessCanReadAndWrite) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with write access to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "write"}])";
  std::string token = CreateTestJWT("write_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Should be able to write
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "CREATE TABLE write_access_test (id INTEGER)"));
  // Should be able to read
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "SELECT * FROM write_access_test"));
  // Clean up
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "DROP TABLE write_access_test"));
}

// ============================================================================
// Wildcard Rules Tests
// ============================================================================

TEST_F(CatalogAccessServerFixture, WildcardReadOnlyAccessDeniesWrite) {
  SKIP_WITHOUT_LICENSE();  // Token-based catalog permissions require enterprise license
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with wildcard read-only access
  std::string catalog_access = R"([{"catalog": "*", "access": "read"}])";
  std::string token = CreateTestJWT("wildcard_readonly", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Should NOT be able to write anywhere
  auto result = client->Execute(call_options, "CREATE TABLE wildcard_test (id INTEGER)");
  ASSERT_FALSE(result.ok()) << "Wildcard read-only user should not be able to create tables";
  ASSERT_TRUE(result.status().ToString().find("Access denied") != std::string::npos)
      << "Expected access denied error: " << result.status().ToString();
}

TEST_F(CatalogAccessServerFixture, WildcardWriteAccessAllowsAll) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with wildcard write access
  std::string catalog_access = R"([{"catalog": "*", "access": "write"}])";
  std::string token = CreateTestJWT("wildcard_write", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Should be able to write
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "CREATE TABLE wildcard_write_test (id INTEGER)"));
  // Should be able to read
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "SELECT * FROM wildcard_write_test"));
  // Clean up
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "DROP TABLE wildcard_write_test"));
}

// ============================================================================
// First-Match-Wins Semantics Tests
// ============================================================================

TEST_F(CatalogAccessServerFixture, FirstMatchWinsSpecificBeforeWildcard) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with specific catalog override before wildcard
  std::string catalog_access = R"([
    {"catalog": ")" + kDefaultCatalog + R"(", "access": "write"},
    {"catalog": "*", "access": "read"}
  ])";
  std::string token = CreateTestJWT("first_match_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Should be able to write to default catalog (first match is default_catalog=write)
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "CREATE TABLE first_match_test (id INTEGER)"));
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "DROP TABLE first_match_test"));
}

TEST_F(CatalogAccessServerFixture, FirstMatchWinsWildcardDeniesSpecificAfter) {
  SKIP_WITHOUT_LICENSE();  // Token-based catalog permissions require enterprise license
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with wildcard before specific (wildcard wins)
  std::string catalog_access = R"([
    {"catalog": "*", "access": "read"},
    {"catalog": ")" + kDefaultCatalog + R"(", "access": "write"}
  ])";
  std::string token = CreateTestJWT("wildcard_first_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Should NOT be able to write (wildcard read matches first)
  auto result = client->Execute(call_options, "CREATE TABLE wildcard_first_test (id INTEGER)");
  ASSERT_FALSE(result.ok()) << "Wildcard should match first and deny write";
  ASSERT_TRUE(result.status().ToString().find("Access denied") != std::string::npos)
      << "Expected access denied error: " << result.status().ToString();
}

// ============================================================================
// Instrumentation Database Protection Tests
// ============================================================================

TEST_F(CatalogAccessServerFixture, NonAdminCannotReadInstrumentation) {
  if (!HasInstrumentationLicense()) GTEST_SKIP() << "Requires licensed instrumentation";
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with user role (non-admin) and full wildcard access
  std::string catalog_access = R"([{"catalog": "*", "access": "write"}])";
  std::string token = CreateTestJWT("non_admin_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // Non-admin should NOT be able to read instrumentation even with wildcard
  auto result = client->Execute(call_options, "SELECT * FROM _gizmosql_instr.sessions LIMIT 1");
  ASSERT_FALSE(result.ok()) << "Non-admin should not be able to read instrumentation";
  ASSERT_TRUE(result.status().ToString().find("Access denied") != std::string::npos)
      << "Expected access denied error: " << result.status().ToString();
}

TEST_F(CatalogAccessServerFixture, AdminCanReadInstrumentationWithToken) {
  if (!HasInstrumentationLicense()) GTEST_SKIP() << "Requires licensed instrumentation";
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with admin role
  std::string catalog_access = R"([{"catalog": "*", "access": "write"}])";
  std::string token = CreateTestJWT("admin_user", "admin", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // Admin should be able to read instrumentation
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "SELECT * FROM _gizmosql_instr.sessions LIMIT 1"));
}

TEST_F(CatalogAccessServerFixture, AdminCannotWriteInstrumentationWithToken) {
  if (!HasInstrumentationLicense()) GTEST_SKIP() << "Requires licensed instrumentation";
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with admin role and full wildcard write access
  std::string catalog_access = R"([{"catalog": "*", "access": "write"}])";
  std::string token = CreateTestJWT("admin_writer", "admin", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Even admin should NOT be able to write to instrumentation
  auto result = client->Execute(call_options, "DELETE FROM _gizmosql_instr.sessions WHERE 1=0");
  ASSERT_FALSE(result.ok()) << "Admin should not be able to modify instrumentation";
  ASSERT_TRUE(result.status().ToString().find("Access denied") != std::string::npos)
      << "Expected access denied error: " << result.status().ToString();
}

TEST_F(CatalogAccessServerFixture, InstrumentationProtectionIgnoresTokenRules) {
  if (!HasInstrumentationLicense()) GTEST_SKIP() << "Requires licensed instrumentation";
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with explicit write access to instrumentation catalog
  std::string catalog_access = R"([{"catalog": "_gizmosql_instr", "access": "write"}])";
  std::string token = CreateTestJWT("instr_hacker", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Should NOT be able to read (non-admin)
  auto read_result = client->Execute(call_options, "SELECT * FROM _gizmosql_instr.sessions LIMIT 1");
  ASSERT_FALSE(read_result.ok())
      << "Non-admin should not be able to read instrumentation even with explicit token rule";

  // Should NOT be able to write
  auto write_result = client->Execute(call_options, "DELETE FROM _gizmosql_instr.sessions WHERE 1=0");
  ASSERT_FALSE(write_result.ok())
      << "Should not be able to modify instrumentation even with explicit token rule";
}

// ============================================================================
// Catalog Visibility Filtering Tests (Metadata Row Filtering)
// These tests verify that metadata queries only show authorized catalogs.
// ============================================================================

// Helper to execute a query and return the result as a Table
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteToTable(
    FlightSqlClient& client,
    const arrow::flight::FlightCallOptions& call_options,
    const std::string& query) {
  ARROW_ASSIGN_OR_RAISE(auto info, client.Execute(call_options, query));
  std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
  for (const auto& endpoint : info->endpoints()) {
    ARROW_ASSIGN_OR_RAISE(auto reader, client.DoGet(call_options, endpoint.ticket));
    ARROW_ASSIGN_OR_RAISE(auto table, reader->ToTable());
    for (int i = 0; i < table->num_columns(); ++i) {
      // Collect all batches
    }
    // Return the first endpoint's table (typically there's only one)
    return table;
  }
  return arrow::Status::Invalid("No endpoints in result");
}

// Helper to get column values as strings from a table
std::vector<std::string> GetColumnValues(const std::shared_ptr<arrow::Table>& table,
                                          int column_index) {
  std::vector<std::string> values;
  auto chunked = table->column(column_index);
  for (int chunk = 0; chunk < chunked->num_chunks(); ++chunk) {
    auto array = std::static_pointer_cast<arrow::StringArray>(chunked->chunk(chunk));
    for (int64_t i = 0; i < array->length(); ++i) {
      if (!array->IsNull(i)) {
        values.push_back(array->GetString(i));
      }
    }
  }
  return values;
}

TEST_F(CatalogAccessServerFixture, ShowDatabasesFiltersUnauthorizedCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with access only to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("visibility_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // SHOW DATABASES should only return allowed catalogs + system/temp
  ASSERT_ARROW_OK_AND_ASSIGN(auto table, ExecuteToTable(*client, call_options, "SHOW DATABASES"));
  auto db_names = GetColumnValues(table, 0);

  // Should contain the default catalog
  ASSERT_TRUE(std::find(db_names.begin(), db_names.end(), kDefaultCatalog) != db_names.end())
      << "Should see the authorized catalog";

  // Should contain system and temp
  ASSERT_TRUE(std::find(db_names.begin(), db_names.end(), "system") != db_names.end())
      << "Should always see 'system' catalog";
  ASSERT_TRUE(std::find(db_names.begin(), db_names.end(), "temp") != db_names.end())
      << "Should always see 'temp' catalog";
}

TEST_F(CatalogAccessServerFixture, ShowSchemasFiltersUnauthorizedCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with access only to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("show_schemas_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // SHOW SCHEMAS should only return schemas from allowed catalogs + system/temp
  ASSERT_ARROW_OK_AND_ASSIGN(auto table, ExecuteToTable(*client, call_options, "SHOW SCHEMAS"));
  // Column 0 is database_name
  auto db_names = GetColumnValues(table, 0);

  // _gizmosql_system is always readable for every authenticated user — it's
  // a server-managed in-memory catalog with metadata helper views, so it
  // legitimately appears in catalog/schema listings even when token rules
  // would otherwise filter it out.
  std::set<std::string> allowed_set = {
      kDefaultCatalog, "system", "temp", gizmosql::kSystemCatalogName};
  for (const auto& db : db_names) {
    ASSERT_TRUE(allowed_set.count(db) > 0)
        << "Unexpected catalog '" << db << "' in SHOW SCHEMAS result";
  }
}

TEST_F(CatalogAccessServerFixture, UseUnauthorizedCatalogIsDenied) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("use_denied_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  auto result = client->Execute(call_options, "USE _gizmosql_instr");
  ASSERT_FALSE(result.ok());
  ASSERT_TRUE(result.status().ToString().find("Access denied") != std::string::npos)
      << result.status().ToString();
}

TEST_F(CatalogAccessServerFixture, UseUnauthorizedRegularCatalogIsDenied) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access = R"([{"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("use_regular_denied_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  auto result = client->Execute(call_options, "USE " + kDefaultCatalog);
  ASSERT_FALSE(result.ok());
  ASSERT_TRUE(result.status().ToString().find("read access to catalog") != std::string::npos)
      << result.status().ToString();
}

TEST_F(CatalogAccessServerFixture, UseQuotedUnauthorizedCatalogIsDenied) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access = R"([{"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("use_quoted_denied_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  auto result = client->Execute(call_options, "USE \"" + kDefaultCatalog + "\"");
  ASSERT_FALSE(result.ok());
  ASSERT_TRUE(result.status().ToString().find("read access to catalog") != std::string::npos)
      << result.status().ToString();
}

// ============================================================================
// Wildcard (AWS IAM-style) catalog pattern matching — end-to-end
// Proves that a glob pattern in a catalog_access rule flows through the token,
// the server, and the access decision (write enforcement + visibility), not
// just the isolated matcher (see test_catalog_wildcards.cpp for the matcher).
// ============================================================================
TEST_F(CatalogAccessServerFixture, WildcardPrefixGrantsAndDeniesByPattern) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // As the full-access system user, attach two catalogs that share a naming
  // convention so a single "prod_*" rule can cover the prod family.
  {
    arrow::flight::FlightClientOptions options;
    ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                               arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ASSERT_ARROW_OK_AND_ASSIGN(auto admin_client,
                               arrow::flight::FlightClient::Connect(location, options));
    arrow::flight::FlightCallOptions admin_opts;
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto bearer, admin_client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
    admin_opts.headers.push_back(bearer);
    FlightSqlClient admin(std::move(admin_client));
    ASSERT_ARROW_OK(
        ExecuteAndConsume(admin, admin_opts, "ATTACH IF NOT EXISTS ':memory:' AS prod_alpha"));
    ASSERT_ARROW_OK(
        ExecuteAndConsume(admin, admin_opts, "ATTACH IF NOT EXISTS ':memory:' AS staging_beta"));
  }

  // Token: write to anything matching prod_*, deny everything else.
  std::string catalog_access =
      R"([{"catalog": "prod_*", "access": "write"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("wildcard_prefix_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // A catalog matching prod_* is writable.
  ASSERT_ARROW_OK(ExecuteAndConsume(
      *client, call_options, "CREATE TABLE prod_alpha.wildcard_t (id INTEGER)"));

  // A non-matching catalog is denied (covered only by the "*": none rule).
  auto denied = ExecuteAndConsume(
      *client, call_options, "CREATE TABLE staging_beta.wildcard_t (id INTEGER)");
  ASSERT_FALSE(denied.ok());
  EXPECT_TRUE(denied.ToString().find("Access denied") != std::string::npos)
      << denied.ToString();

  // Visibility filtering follows the same pattern: prod_alpha is visible,
  // staging_beta is hidden.
  ASSERT_ARROW_OK_AND_ASSIGN(auto table,
                             ExecuteToTable(*client, call_options, "SHOW DATABASES"));
  auto db_names = GetColumnValues(table, 0);
  EXPECT_NE(std::find(db_names.begin(), db_names.end(), "prod_alpha"), db_names.end())
      << "prod_alpha should be visible (matches prod_*)";
  EXPECT_EQ(std::find(db_names.begin(), db_names.end(), "staging_beta"), db_names.end())
      << "staging_beta should be hidden (no matching allow rule)";
}

TEST_F(CatalogAccessServerFixture, SetSessionOptionsUnauthorizedCatalogIsDenied) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access = R"([{"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("set_catalog_denied_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "SELECT 1"));

  arrow::flight::SetSessionOptionsRequest request(
      {{"catalog", std::string("\"" + kDefaultCatalog + "\"")}});
  auto result = client->SetSessionOptions(call_options, request);
  ASSERT_FALSE(result.ok());
  ASSERT_TRUE(result.status().ToString().find("read access to catalog") != std::string::npos)
      << result.status().ToString();
}

TEST_F(CatalogAccessServerFixture, InformationSchemaTablesFiltersUnauthorizedCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // First, create a table using system credentials so there's something to see
  {
    arrow::flight::FlightClientOptions options;
    ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                               arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ASSERT_ARROW_OK_AND_ASSIGN(auto client,
                               arrow::flight::FlightClient::Connect(location, options));
    arrow::flight::FlightCallOptions sys_call_options;
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto bearer, client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
    sys_call_options.headers.push_back(bearer);
    FlightSqlClient sql_client(std::move(client));
    ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, sys_call_options, "CREATE TABLE IF NOT EXISTS visibility_test (id INTEGER)"));
  }

  // Create a token with access only to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("visibility_user2", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Query information_schema.tables — should only show tables from authorized catalogs
  ASSERT_ARROW_OK_AND_ASSIGN(auto table,
      ExecuteToTable(*client, call_options, "SELECT table_catalog, table_name FROM information_schema.tables"));

  // All returned rows should have table_catalog in the allowed set
  auto catalogs = GetColumnValues(table, 0);
  // _gizmosql_system is always readable for every authenticated user — it's
  // a server-managed in-memory catalog with metadata helper views, so it
  // legitimately appears in catalog/schema listings even when token rules
  // would otherwise filter it out.
  std::set<std::string> allowed_set = {
      kDefaultCatalog, "system", "temp", gizmosql::kSystemCatalogName};
  for (const auto& cat : catalogs) {
    ASSERT_TRUE(allowed_set.count(cat) > 0)
        << "Unexpected catalog '" << cat << "' in information_schema.tables result";
  }
}

TEST_F(CatalogAccessServerFixture, CatalogQualifiedInformationSchemaFilters) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with access only to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("catalog_qualified_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Query with catalog-qualified reference: system.information_schema.tables
  // This should still be filtered, not break the SQL
  ASSERT_ARROW_OK_AND_ASSIGN(auto table,
      ExecuteToTable(*client, call_options,
                     "SELECT table_catalog, table_name FROM system.information_schema.tables"));

  auto catalogs = GetColumnValues(table, 0);
  // _gizmosql_system is always readable for every authenticated user — it's
  // a server-managed in-memory catalog with metadata helper views, so it
  // legitimately appears in catalog/schema listings even when token rules
  // would otherwise filter it out.
  std::set<std::string> allowed_set = {
      kDefaultCatalog, "system", "temp", gizmosql::kSystemCatalogName};
  for (const auto& cat : catalogs) {
    ASSERT_TRUE(allowed_set.count(cat) > 0)
        << "Unexpected catalog '" << cat << "' in system.information_schema.tables result";
  }
}

TEST_F(CatalogAccessServerFixture, QuotedInformationSchemaFiltersUnauthorizedCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("quoted_visibility_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto table,
      ExecuteToTable(*client, call_options,
                     "SELECT table_catalog, table_name FROM "
                     "\"information_schema\".\"tables\""));

  auto catalogs = GetColumnValues(table, 0);
  // _gizmosql_system is always readable for every authenticated user — it's
  // a server-managed in-memory catalog with metadata helper views, so it
  // legitimately appears in catalog/schema listings even when token rules
  // would otherwise filter it out.
  std::set<std::string> allowed_set = {
      kDefaultCatalog, "system", "temp", gizmosql::kSystemCatalogName};
  for (const auto& cat : catalogs) {
    ASSERT_TRUE(allowed_set.count(cat) > 0)
        << "Unexpected catalog '" << cat
        << "' in quoted information_schema.tables result";
  }
}

TEST_F(CatalogAccessServerFixture,
       QuotedInformationSchemaOrderByFiltersUnauthorizedCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog +
                               R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token =
      CreateTestJWT("quoted_visibility_order_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto table,
      ExecuteToTable(*client, call_options,
                     "SELECT DISTINCT table_catalog FROM "
                     "\"information_schema\".\"tables\" ORDER BY 1"));

  auto catalogs = GetColumnValues(table, 0);
  // _gizmosql_system is always readable for every authenticated user — it's
  // a server-managed in-memory catalog with metadata helper views, so it
  // legitimately appears in catalog/schema listings even when token rules
  // would otherwise filter it out.
  std::set<std::string> allowed_set = {
      kDefaultCatalog, "system", "temp", gizmosql::kSystemCatalogName};
  for (const auto& cat : catalogs) {
    ASSERT_TRUE(allowed_set.count(cat) > 0)
        << "Unexpected catalog '" << cat
        << "' in quoted information_schema.tables ORDER BY result";
  }
}

TEST_F(CatalogAccessServerFixture, QuotedCatalogQualifiedInformationSchemaFilters) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("quoted_catalog_visibility_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto table,
      ExecuteToTable(*client, call_options,
                     "SELECT table_catalog, table_name FROM "
                     "\"system\".\"information_schema\".\"tables\""));

  auto catalogs = GetColumnValues(table, 0);
  // _gizmosql_system is always readable for every authenticated user — it's
  // a server-managed in-memory catalog with metadata helper views, so it
  // legitimately appears in catalog/schema listings even when token rules
  // would otherwise filter it out.
  std::set<std::string> allowed_set = {
      kDefaultCatalog, "system", "temp", gizmosql::kSystemCatalogName};
  for (const auto& cat : catalogs) {
    ASSERT_TRUE(allowed_set.count(cat) > 0)
        << "Unexpected catalog '" << cat
        << "' in quoted system.information_schema.tables result";
  }
}

TEST_F(CatalogAccessServerFixture,
       QuotedCatalogQualifiedInformationSchemaOrderByFilters) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog +
                               R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("quoted_catalog_visibility_order_user", "user",
                                    catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto table,
      ExecuteToTable(*client, call_options,
                     "SELECT DISTINCT table_catalog FROM "
                     "\"system\".\"information_schema\".\"tables\" ORDER BY 1"));

  auto catalogs = GetColumnValues(table, 0);
  // _gizmosql_system is always readable for every authenticated user — it's
  // a server-managed in-memory catalog with metadata helper views, so it
  // legitimately appears in catalog/schema listings even when token rules
  // would otherwise filter it out.
  std::set<std::string> allowed_set = {
      kDefaultCatalog, "system", "temp", gizmosql::kSystemCatalogName};
  for (const auto& cat : catalogs) {
    ASSERT_TRUE(allowed_set.count(cat) > 0)
        << "Unexpected catalog '" << cat
        << "' in quoted system.information_schema.tables ORDER BY result";
  }
}

TEST_F(CatalogAccessServerFixture, DuckdbTablesFiltersByAuthorizedCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with access only to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("visibility_user3", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Query duckdb_tables() — should only show tables from authorized catalogs
  ASSERT_ARROW_OK_AND_ASSIGN(auto table,
      ExecuteToTable(*client, call_options, "SELECT database_name, table_name FROM duckdb_tables()"));

  auto db_names = GetColumnValues(table, 0);
  // _gizmosql_system is always readable for every authenticated user — it's
  // a server-managed in-memory catalog with metadata helper views, so it
  // legitimately appears in catalog/schema listings even when token rules
  // would otherwise filter it out.
  std::set<std::string> allowed_set = {
      kDefaultCatalog, "system", "temp", gizmosql::kSystemCatalogName};
  for (const auto& db : db_names) {
    ASSERT_TRUE(allowed_set.count(db) > 0)
        << "Unexpected database '" << db << "' in duckdb_tables() result";
  }
}

TEST_F(CatalogAccessServerFixture, GizmosqlIndexInfoFiltersByAuthorizedCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Token grants access only to the default catalog. The user must NOT see
  // index rows for catalogs they cannot read — even though the
  // _gizmosql_system catalog itself is always readable.
  std::string catalog_access =
      R"([{"catalog": ")" + kDefaultCatalog +
      R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("idx_visibility_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto table,
      ExecuteToTable(*client, call_options,
                     "SELECT \"TABLE_CAT\" FROM "
                     "_gizmosql_system.main.gizmosql_index_info"));

  auto catalogs = GetColumnValues(table, 0);
  std::set<std::string> allowed_set = {kDefaultCatalog, "system", "temp",
                                       gizmosql::kSystemCatalogName};
  for (const auto& cat : catalogs) {
    ASSERT_TRUE(allowed_set.count(cat) > 0)
        << "Unexpected catalog '" << cat
        << "' leaked through gizmosql_index_info";
  }
}

TEST_F(CatalogAccessServerFixture, GizmosqlViewDefinitionFiltersByAuthorizedCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access =
      R"([{"catalog": ")" + kDefaultCatalog +
      R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("view_visibility_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  ASSERT_ARROW_OK_AND_ASSIGN(
      auto table,
      ExecuteToTable(*client, call_options,
                     "SELECT \"TABLE_CAT\" FROM "
                     "_gizmosql_system.main.gizmosql_view_definition"));

  auto catalogs = GetColumnValues(table, 0);
  std::set<std::string> allowed_set = {kDefaultCatalog, "system", "temp",
                                       gizmosql::kSystemCatalogName};
  for (const auto& cat : catalogs) {
    ASSERT_TRUE(allowed_set.count(cat) > 0)
        << "Unexpected catalog '" << cat
        << "' leaked through gizmosql_view_definition";
  }
}

TEST_F(CatalogAccessServerFixture, WildcardNoneOnlyShowsSystemAndTemp) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with wildcard none access — only system/temp should be visible
  std::string catalog_access = R"([{"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("none_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // SHOW DATABASES should only return system and temp
  ASSERT_ARROW_OK_AND_ASSIGN(auto table, ExecuteToTable(*client, call_options, "SHOW DATABASES"));
  auto db_names = GetColumnValues(table, 0);

  // _gizmosql_system is always readable (server-managed metadata catalog),
  // so it's expected to appear alongside system/temp even under a wildcard
  // none rule.
  std::set<std::string> allowed_set = {"system", "temp",
                                       gizmosql::kSystemCatalogName};
  for (const auto& db : db_names) {
    ASSERT_TRUE(allowed_set.count(db) > 0)
        << "Unexpected catalog '" << db << "' visible with wildcard none access";
  }
}

TEST_F(CatalogAccessServerFixture, WildcardReadShowsAllCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with wildcard read access — all catalogs should be visible
  std::string catalog_access = R"([{"catalog": "*", "access": "read"}])";
  std::string token = CreateTestJWT("read_all_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // SHOW DATABASES should show the default catalog (at minimum)
  ASSERT_ARROW_OK_AND_ASSIGN(auto table, ExecuteToTable(*client, call_options, "SHOW DATABASES"));
  auto db_names = GetColumnValues(table, 0);

  ASSERT_TRUE(std::find(db_names.begin(), db_names.end(), kDefaultCatalog) != db_names.end())
      << "Wildcard read should show the default catalog";
  ASSERT_TRUE(std::find(db_names.begin(), db_names.end(), "system") != db_names.end())
      << "Wildcard read should show system catalog";
}

TEST_F(CatalogAccessServerFixture, NoCatalogAccessMeansNoFiltering) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token WITHOUT catalog_access — backward compat, no filtering
  std::string token = CreateTestJWT("no_rules_user", "user");
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // SHOW DATABASES should show the default catalog (no filtering applied)
  ASSERT_ARROW_OK_AND_ASSIGN(auto table, ExecuteToTable(*client, call_options, "SHOW DATABASES"));
  auto db_names = GetColumnValues(table, 0);

  ASSERT_TRUE(std::find(db_names.begin(), db_names.end(), kDefaultCatalog) != db_names.end())
      << "Without catalog_access rules, all catalogs should be visible";
}

TEST_F(CatalogAccessServerFixture, CatalogAccessRulesIgnoredWithoutEnterpriseLicense) {
  // NOTE: No SKIP_WITHOUT_LICENSE() — this test is important for Core edition
  // and Enterprise builds without a license. Even if a token has catalog_access
  // rules, they should be ignored when the enterprise feature is not licensed,
  // so all catalogs remain visible (backward compatible behavior).
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token WITH catalog_access rules that would deny access to the default catalog
  std::string catalog_access = R"([{"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("core_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  if (!HasEnterpriseLicense()) {
    // Without enterprise license: catalog_access rules should be ignored entirely,
    // so the default catalog should still be visible in SHOW DATABASES
    ASSERT_ARROW_OK_AND_ASSIGN(auto table, ExecuteToTable(*client, call_options, "SHOW DATABASES"));
    auto db_names = GetColumnValues(table, 0);
    ASSERT_TRUE(std::find(db_names.begin(), db_names.end(), kDefaultCatalog) != db_names.end())
        << "Without enterprise license, catalog_access rules should be ignored";
  } else {
    // With enterprise license: catalog_access rules ARE enforced, so wildcard none
    // means only system/temp are visible — the default catalog should NOT appear
    ASSERT_ARROW_OK_AND_ASSIGN(auto table, ExecuteToTable(*client, call_options, "SHOW DATABASES"));
    auto db_names = GetColumnValues(table, 0);
    ASSERT_TRUE(std::find(db_names.begin(), db_names.end(), kDefaultCatalog) == db_names.end())
        << "With enterprise license, wildcard none should hide the default catalog";
  }
}

// GetDbSchemas / GetTables walk DuckDB's catalog API directly (not the SQL
// rewrite path), so the catalog-visibility filter is applied explicitly on
// their rows. Verify a hidden catalog never leaks through either RPC.
TEST_F(CatalogAccessServerFixture, GetDbSchemasAndGetTablesRPCsRespectFiltering) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // As the full-access system user, attach a catalog the test user must not see
  // and put a table in it.
  {
    arrow::flight::FlightClientOptions options;
    ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                               arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ASSERT_ARROW_OK_AND_ASSIGN(auto admin_client,
                               arrow::flight::FlightClient::Connect(location, options));
    arrow::flight::FlightCallOptions admin_opts;
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto bearer, admin_client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
    admin_opts.headers.push_back(bearer);
    FlightSqlClient admin(std::move(admin_client));
    ASSERT_ARROW_OK(ExecuteAndConsume(admin, admin_opts,
                                      "ATTACH IF NOT EXISTS ':memory:' AS hidden_meta_cat"));
    ASSERT_ARROW_OK(ExecuteAndConsume(
        admin, admin_opts,
        "CREATE TABLE IF NOT EXISTS hidden_meta_cat.main.secret_t (id INTEGER)"));
  }

  // Token: read on the default catalog only; everything else hidden.
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog +
                               R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("meta_rpc_filter_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  auto collect = [&](std::unique_ptr<arrow::flight::FlightInfo>& info,
                     const std::string& column) -> std::vector<std::string> {
    std::vector<std::string> out;
    for (const auto& endpoint : info->endpoints()) {
      auto reader = client->DoGet(call_options, endpoint.ticket).ValueOrDie();
      auto table = reader->ToTable().ValueOrDie();
      auto idx = table->schema()->GetFieldIndex(column);
      auto vals = GetColumnValues(table, idx);
      out.insert(out.end(), vals.begin(), vals.end());
    }
    return out;
  };
  const std::string hidden = "hidden_meta_cat";

  // GetDbSchemas(hidden) -> nothing; GetDbSchemas(default) -> something.
  {
    ASSERT_ARROW_OK_AND_ASSIGN(auto info, client->GetDbSchemas(call_options, &hidden, nullptr));
    EXPECT_TRUE(collect(info, "catalog_name").empty())
        << "GetDbSchemas must not list schemas of a hidden catalog";
    ASSERT_ARROW_OK_AND_ASSIGN(auto info2,
                               client->GetDbSchemas(call_options, &kDefaultCatalog, nullptr));
    EXPECT_FALSE(collect(info2, "catalog_name").empty())
        << "GetDbSchemas should list schemas of an authorized catalog";
  }

  // GetTables(hidden) -> nothing; GetTables(all catalogs) -> no hidden rows.
  {
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto info, client->GetTables(call_options, &hidden, nullptr, nullptr, false, nullptr));
    EXPECT_TRUE(collect(info, "table_name").empty())
        << "GetTables must not list tables of a hidden catalog";
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto info2, client->GetTables(call_options, nullptr, nullptr, nullptr, false, nullptr));
    auto cats = collect(info2, "catalog_name");
    EXPECT_TRUE(std::find(cats.begin(), cats.end(), hidden) == cats.end())
        << "unfiltered GetTables leaked a hidden catalog";
    auto tabs = collect(info2, "table_name");
    EXPECT_TRUE(std::find(tabs.begin(), tabs.end(), "secret_t") == tabs.end())
        << "unfiltered GetTables leaked a hidden catalog's table";
  }
}

// Flight SQL: GetDbSchemas with the catalog omitted must not narrow to the
// session's current database — every (visible) attached catalog is listed.
TEST_F(CatalogAccessServerFixture, GetDbSchemasOmittedCatalogListsAllCatalogs) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  arrow::flight::FlightClientOptions options;
  ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                             arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
  ASSERT_ARROW_OK_AND_ASSIGN(auto flight_client,
                             arrow::flight::FlightClient::Connect(location, options));
  arrow::flight::FlightCallOptions opts;
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto bearer, flight_client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
  opts.headers.push_back(bearer);
  FlightSqlClient client(std::move(flight_client));

  ASSERT_ARROW_OK(ExecuteAndConsume(client, opts, "ATTACH IF NOT EXISTS ':memory:' AS other_cat"));
  ASSERT_ARROW_OK(ExecuteAndConsume(client, opts, "CREATE SCHEMA IF NOT EXISTS other_cat.s1"));
  // Current database stays the default catalog — other_cat is NOT current.
  ASSERT_ARROW_OK(ExecuteAndConsume(client, opts, "USE " + kDefaultCatalog));

  ASSERT_ARROW_OK_AND_ASSIGN(auto info, client.GetDbSchemas(opts, nullptr, nullptr));
  std::vector<std::pair<std::string, std::string>> pairs;
  for (const auto& endpoint : info->endpoints()) {
    ASSERT_ARROW_OK_AND_ASSIGN(auto reader, client.DoGet(opts, endpoint.ticket));
    ASSERT_ARROW_OK_AND_ASSIGN(auto table, reader->ToTable());
    auto cats = GetColumnValues(table, table->schema()->GetFieldIndex("catalog_name"));
    auto schemas = GetColumnValues(table, table->schema()->GetFieldIndex("db_schema_name"));
    for (size_t i = 0; i < cats.size(); ++i) pairs.emplace_back(cats[i], schemas[i]);
  }
  auto has = [&](const std::string& c, const std::string& s) {
    return std::find(pairs.begin(), pairs.end(), std::make_pair(c, s)) != pairs.end();
  };
  EXPECT_TRUE(has("other_cat", "s1")) << "non-current catalog's schema missing";
  EXPECT_TRUE(has("other_cat", "main")) << "non-current catalog's main schema missing";
  EXPECT_TRUE(has(kDefaultCatalog, "main")) << "current catalog's schema missing";
  for (const auto& [c, s] : pairs) {
    EXPECT_NE(c, gizmosql::kSystemCatalogName) << "system catalog leaked";
  }

  // A named catalog still scopes to exactly that catalog.
  const std::string other = "other_cat";
  ASSERT_ARROW_OK_AND_ASSIGN(auto info2, client.GetDbSchemas(opts, &other, nullptr));
  for (const auto& endpoint : info2->endpoints()) {
    ASSERT_ARROW_OK_AND_ASSIGN(auto reader, client.DoGet(opts, endpoint.ticket));
    ASSERT_ARROW_OK_AND_ASSIGN(auto table, reader->ToTable());
    for (auto& c : GetColumnValues(table, table->schema()->GetFieldIndex("catalog_name"))) {
      EXPECT_EQ(c, other);
    }
  }
}

TEST_F(CatalogAccessServerFixture, GetCatalogsRPCRespectsFiltering) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  // Create a token with access only to the default catalog
  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("rpc_filter_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);

  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // GetCatalogs RPC goes through DuckDBStatement::Create, so filtering applies
  ASSERT_ARROW_OK_AND_ASSIGN(auto info, client->GetCatalogs(call_options));
  std::vector<std::string> catalog_names;
  for (const auto& endpoint : info->endpoints()) {
    ASSERT_ARROW_OK_AND_ASSIGN(auto reader, client->DoGet(call_options, endpoint.ticket));
    ASSERT_ARROW_OK_AND_ASSIGN(auto table, reader->ToTable());
    auto names = GetColumnValues(table, 0);
    catalog_names.insert(catalog_names.end(), names.begin(), names.end());
  }

  // Should contain the authorized catalog
  ASSERT_TRUE(std::find(catalog_names.begin(), catalog_names.end(), kDefaultCatalog) != catalog_names.end())
      << "GetCatalogs should include authorized catalog";

  // Should contain system and temp
  ASSERT_TRUE(std::find(catalog_names.begin(), catalog_names.end(), "system") != catalog_names.end())
      << "GetCatalogs should always include 'system'";
  ASSERT_TRUE(std::find(catalog_names.begin(), catalog_names.end(), "temp") != catalog_names.end())
      << "GetCatalogs should always include 'temp'";
}

// ---------------------------------------------------------------------------
// Multi-statement SQL (the direct-execution fallback)
// ---------------------------------------------------------------------------
// SQL that DuckDB cannot prepare as one statement runs as a plain query. Each
// statement in it must get the same access checks as a single statement, and
// the batch must run exactly once.

// ducklake_*() functions name their catalog as an argument (or qualifier), which
// DuckDB does not report as a catalog read. A token confined to one catalog must
// not be able to inspect or maintain another through them. The check runs before
// the function is bound, so the ducklake extension need not be installed: a call
// on the token's own catalog gets past the access check and fails later, for
// lack of the function, with a different error.
TEST_F(CatalogAccessServerFixture, DuckLakeFunctionsRespectCatalogAccess) {
  SKIP_WITHOUT_LICENSE();  // Token-based catalog permissions require enterprise license
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  std::string catalog_access =
      R"([{"catalog": ")" + kDefaultCatalog +
      R"(", "access": "write"}, {"catalog": "*", "access": "none"}])";
  std::string token = CreateTestJWT("app_a", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Another catalog: reads (inspection) and writes (maintenance) are refused.
  // (`other_catalog.snapshots()` only addresses DuckLake when other_catalog is an
  // attached DuckLake catalog; RemotePathScopeFixture covers that spelling.)
  for (const std::string sql :
       {"SELECT * FROM ducklake_list_files('other_catalog', 'secret_b')",
        "SELECT * FROM ducklake_snapshots('other_catalog')",
        "SELECT * FROM ducklake_table_info('other_catalog')",
        "CALL ducklake_expire_snapshots('other_catalog')",
        "SELECT * FROM ducklake_snapshots((SELECT 'other_catalog'))"}) {
    auto status = ExecuteAndConsume(*client, call_options, sql);
    ASSERT_FALSE(status.ok()) << "token reached another catalog via: " << sql;
    EXPECT_NE(status.ToString().find("Access denied"), std::string::npos)
        << sql << " -> " << status.ToString();
  }

  // Its own catalog passes the access check (and then fails for lack of the
  // extension, not for access).
  auto own =
      ExecuteAndConsume(*client, call_options,
                        "SELECT * FROM ducklake_snapshots('" + kDefaultCatalog + "')");
  EXPECT_EQ(own.ToString().find("Access denied"), std::string::npos) << own.ToString();

  // Read-only on a catalog is enough to inspect it but not to maintain it.
  std::string ro_access =
      R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}])";
  std::string ro_token = CreateTestJWT("app_ro", "user", ro_access);
  auto ro_options = GetCallOptionsWithToken(ro_token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto ro_client, CreateClientWithToken(ro_token));
  auto inspect =
      ExecuteAndConsume(*ro_client, ro_options,
                        "SELECT * FROM ducklake_snapshots('" + kDefaultCatalog + "')");
  EXPECT_EQ(inspect.ToString().find("Access denied"), std::string::npos)
      << inspect.ToString();
  auto maintain =
      ExecuteAndConsume(*ro_client, ro_options,
                        "CALL ducklake_expire_snapshots('" + kDefaultCatalog + "')");
  ASSERT_FALSE(maintain.ok());
  EXPECT_NE(maintain.ToString().find("do not have write access"), std::string::npos)
      << maintain.ToString();
}

namespace {
// Row count of `table` as seen by the admin (system) user.
int64_t AdminCountRows(int port, const std::string& username, const std::string& password,
                       const std::string& table) {
  auto location = arrow::flight::Location::ForGrpcTcp("localhost", port).ValueOrDie();
  auto client = arrow::flight::FlightClient::Connect(location).ValueOrDie();
  arrow::flight::FlightCallOptions call_options;
  call_options.headers.push_back(
      client->AuthenticateBasicToken({}, username, password).ValueOrDie());
  FlightSqlClient sql_client(std::move(client));
  auto info = sql_client.Execute(call_options, "SELECT count(*) FROM " + table).ValueOrDie();
  auto reader = sql_client.DoGet(call_options, info->endpoints()[0].ticket).ValueOrDie();
  auto table_result = reader->ToTable().ValueOrDie();
  return std::static_pointer_cast<arrow::Int64Scalar>(
             table_result->column(0)->GetScalar(0).ValueOrDie())
      ->value;
}

void AdminExecute(int port, const std::string& username, const std::string& password,
                  const std::string& sql) {
  auto location = arrow::flight::Location::ForGrpcTcp("localhost", port).ValueOrDie();
  auto client = arrow::flight::FlightClient::Connect(location).ValueOrDie();
  arrow::flight::FlightCallOptions call_options;
  call_options.headers.push_back(
      client->AuthenticateBasicToken({}, username, password).ValueOrDie());
  FlightSqlClient sql_client(std::move(client));
  ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, call_options, sql));
}

// The server's part of a client-side error: gRPC appends its own context, with
// a timestamp, after it.
std::string ServerError(const arrow::Status& status) {
  const auto text = status.ToString();
  return text.substr(0, text.find(" gRPC client debug context"));
}
}  // namespace

TEST_F(CatalogAccessServerFixture, MultiStatementBatchCannotBypassReadOnlyCatalogAccess) {
  SKIP_WITHOUT_LICENSE();  // Token-based catalog permissions require enterprise license
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  AdminExecute(GetPort(), GetUsername(), GetPassword(),
               "CREATE OR REPLACE TABLE ro_multi (id INTEGER)");

  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}])";
  std::string token = CreateTestJWT("readonly_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // Positive twin: a read-only batch still runs for a read-only token.
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "SELECT 1; SELECT count(*) FROM ro_multi"));

  for (const std::string sql : {"SELECT 1; INSERT INTO ro_multi VALUES (2)",
                                "INSERT INTO ro_multi VALUES (3); SELECT 1"}) {
    auto status = ExecuteAndConsume(*client, call_options, sql);
    ASSERT_FALSE(status.ok()) << "read-only token wrote through: " << sql;
    EXPECT_NE(status.ToString().find("You do not have write access to catalog"),
              std::string::npos)
        << sql << " -> " << status.ToString();
  }
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "ro_multi"), 0);
}

TEST_F(CatalogAccessServerFixture, MultiStatementBatchCannotBypassReadonlyRole) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  AdminExecute(GetPort(), GetUsername(), GetPassword(),
               "CREATE OR REPLACE TABLE ro_role_multi (id INTEGER)");

  std::string token = CreateTestJWT("readonly_role_user", "readonly");
  auto call_options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "SELECT 1; SELECT 2"));
  auto status =
      ExecuteAndConsume(*client, call_options, "SELECT 1; INSERT INTO ro_role_multi VALUES (1)");
  ASSERT_FALSE(status.ok()) << "readonly role wrote through a multi-statement batch";
  EXPECT_NE(status.ToString().find("has a readonly session and cannot run statements that "
                                   "modify state"),
            std::string::npos)
      << status.ToString();
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "ro_role_multi"), 0);
}

TEST_F(CatalogAccessServerFixture, MultiStatementBatchRunsExactlyOnce) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  AdminExecute(GetPort(), GetUsername(), GetPassword(),
               "CREATE OR REPLACE TABLE once_multi (id INTEGER)");
  // GetFlightInfo + DoGet of one batch: the INSERT must land once, not twice.
  AdminExecute(GetPort(), GetUsername(), GetPassword(),
               "SELECT 1; INSERT INTO once_multi VALUES (1)");
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "once_multi"), 1);
  // The result of the batch's last statement is still returned.
  AdminExecute(GetPort(), GetUsername(), GetPassword(),
               "INSERT INTO once_multi VALUES (2); SELECT count(*) FROM once_multi");
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "once_multi"), 2);
}

// Several batches of one session can be in flight at once (two connections
// presenting the same token share the session). Each one's statements are
// checked, whatever the others are doing and whenever they end.
TEST_F(CatalogAccessServerFixture, ConcurrentBatchesOnOneSessionAreEachChecked) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  const std::string token = CreateTestJWT("concurrent_batches_user", "admin");
  const std::string system_catalog = gizmosql::kSystemCatalogName;
  const std::string created = "duckdb_tables() WHERE database_name = '" + system_catalog +
                              "' AND table_name LIKE 'concurrent_batch_%'";
  ASSERT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), created), 0);

  std::atomic<bool> stop{false};
  std::atomic<int64_t> allowed_batches{0};
  std::atomic<int64_t> refused{0};
  std::atomic<int64_t> accepted{0};
  std::atomic<int64_t> other_errors{0};
  std::string first_other_error;

  // Batches the session may run, one after the other.
  std::thread allowed([&] {
    auto call_options = GetCallOptionsWithToken(token);
    auto client = CreateClientWithToken(token).ValueOrDie();
    while (!stop.load()) {
      if (ExecuteAndConsume(*client, call_options,
                            "SELECT 1; SELECT count(*) FROM range(2000000)")
              .ok()) {
        ++allowed_batches;
      }
    }
  });
  // Batches it may not run, at the same time.
  std::thread forbidden([&] {
    auto call_options = GetCallOptionsWithToken(token);
    auto client = CreateClientWithToken(token).ValueOrDie();
    for (int64_t i = 0; !stop.load(); ++i) {
      auto status = ExecuteAndConsume(*client, call_options,
                                      "SELECT 1; CREATE TABLE " + system_catalog +
                                          ".main.concurrent_batch_" + std::to_string(i) +
                                          " AS SELECT " + std::to_string(i) + " AS i");
      if (status.ok()) {
        ++accepted;
      } else if (status.ToString().find("is read-only") != std::string::npos) {
        ++refused;
      } else if (other_errors++ == 0) {
        first_other_error = status.ToString();
      }
    }
  });
  std::this_thread::sleep_for(std::chrono::seconds(8));
  stop = true;
  allowed.join();
  forbidden.join();

  EXPECT_EQ(accepted.load(), 0);
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), created), 0);
  EXPECT_EQ(other_errors.load(), 0) << first_other_error;
  // The two kinds of batch did run side by side.
  EXPECT_GT(refused.load(), 50);
  EXPECT_GT(allowed_batches.load(), 50);
}

// A statement DuckDB expands into several (here a PIVOT whose columns come
// from the data, inside CREATE TABLE AS and INSERT) is held to the session's
// access rules in each statement it becomes, sent as a statement and run from
// a prepared handle.
TEST_F(CatalogAccessServerFixture, ExpandedStatementsAreChecked) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  const std::string pivot = "PIVOT (SELECT 'a' AS k, 1 AS v) ON k USING sum(v)";
  const std::string system_catalog = gizmosql::kSystemCatalogName;
  for (const std::string sql :
       {std::string("CREATE OR REPLACE TABLE expanded_t (a INTEGER)"),
        std::string("DROP TABLE IF EXISTS expanded_ok"),
        std::string("DROP TABLE IF EXISTS expanded_readonly")}) {
    AdminExecute(GetPort(), GetUsername(), GetPassword(), sql);
  }

  // Runs `sql` from a prepared handle `runs` times; the first failure, if any.
  const auto run_prepared = [](FlightSqlClient& client,
                               const arrow::flight::FlightCallOptions& call_options,
                               const std::string& sql, int runs) -> arrow::Status {
    ARROW_ASSIGN_OR_RAISE(auto prepared, client.Prepare(call_options, sql));
    arrow::Status result;
    for (int run = 0; run < runs && result.ok(); ++run) {
      result = prepared->ExecuteUpdate(call_options).status();
    }
    ARROW_UNUSED(prepared->Close(call_options));
    return result;
  };

  const std::string admin_token = CreateTestJWT("expanded_admin_user", "admin");
  auto admin_options = GetCallOptionsWithToken(admin_token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto admin, CreateClientWithToken(admin_token));
  const std::string readonly_token = CreateTestJWT("expanded_readonly_user", "readonly");
  auto readonly_options = GetCallOptionsWithToken(readonly_token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto readonly, CreateClientWithToken(readonly_token));

  // The system catalog is read-only for everyone.
  const std::string into_system =
      "CREATE TABLE " + system_catalog + ".main.expanded_system AS " + pivot;
  for (const auto& status :
       {ExecuteAndConsume(*admin, admin_options, into_system),
        run_prepared(*admin, admin_options, into_system, 1),
        ExecuteAndConsume(*admin, admin_options, "SELECT 1; " + into_system)}) {
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.ToString().find("is read-only"), std::string::npos)
        << status.ToString();
  }
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "duckdb_tables() WHERE table_name = 'expanded_system'"),
            0);

  // A readonly session writes nothing.
  for (const std::string sql : {"INSERT INTO expanded_t SELECT a FROM (" + pivot + ")",
                                "CREATE TABLE expanded_readonly AS " + pivot}) {
    for (const auto& status : {ExecuteAndConsume(*readonly, readonly_options, sql),
                               run_prepared(*readonly, readonly_options, sql, 1)}) {
      ASSERT_FALSE(status.ok()) << sql;
      EXPECT_NE(status.ToString().find("has a readonly session"), std::string::npos)
          << sql << ": " << status.ToString();
    }
  }
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "expanded_t"), 0);
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "duckdb_tables() WHERE table_name = 'expanded_readonly'"),
            0);

  // Positive twins: what each session may do with such a statement still works.
  ASSERT_ARROW_OK(ExecuteAndConsume(*readonly, readonly_options, pivot));
  ASSERT_ARROW_OK(
      ExecuteAndConsume(*admin, admin_options, "CREATE TABLE expanded_ok AS " + pivot));
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "expanded_ok"), 1);
#if GIZMOSQL_DUCKDB_MAJOR_VERSION >= 2
  // DuckDB 2.x runs it from a prepared handle, each time the handle runs.
  ASSERT_ARROW_OK(run_prepared(
      *admin, admin_options, "INSERT INTO expanded_t SELECT a FROM (" + pivot + ")", 2));
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "expanded_t"), 2);
#endif
  AdminExecute(GetPort(), GetUsername(), GetPassword(), "DROP TABLE expanded_ok");
  AdminExecute(GetPort(), GetUsername(), GetPassword(), "DROP TABLE expanded_t");
}

namespace {
using arrow::flight::sql::TableDefinitionOptions;
using arrow::flight::sql::TableDefinitionOptionsTableExistsOption;
using arrow::flight::sql::TableDefinitionOptionsTableNotExistOption;

// Bulk-ingests three rows (i = 7, 8, 9) into `table`.
arrow::Result<int64_t> IngestThreeRows(
    FlightSqlClient& client, const arrow::flight::FlightCallOptions& call_options,
    const std::string& table, const std::optional<std::string>& catalog,
    TableDefinitionOptionsTableExistsOption if_exists) {
  arrow::Int64Builder builder;
  ARROW_RETURN_NOT_OK(builder.AppendValues({7, 8, 9}));
  std::shared_ptr<arrow::Array> values;
  ARROW_RETURN_NOT_OK(builder.Finish(&values));
  auto batch = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("i", arrow::int64())}), 3, {values});
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::RecordBatchReader::Make({batch}));
  TableDefinitionOptions options;
  options.if_not_exist = TableDefinitionOptionsTableNotExistOption::kCreate;
  options.if_exists = if_exists;
  return client.ExecuteIngest(call_options, reader, options, table, std::nullopt, catalog,
                              /*temporary=*/false, arrow::flight::sql::no_transaction(),
                              {});
}
}  // namespace

// Bulk ingestion creates, replaces and fills tables for a client. It is held
// to the session's access rules like the statements that would do the same.
TEST_F(CatalogAccessServerFixture, BulkIngestIsHeldToSessionAccessRules) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  using Exists = TableDefinitionOptionsTableExistsOption;
  for (const std::string sql :
       {std::string("CREATE OR REPLACE TABLE ingest_append (i BIGINT)"),
        std::string("INSERT INTO ingest_append VALUES (1)"),
        std::string("CREATE OR REPLACE TABLE ingest_replace (i BIGINT)"),
        std::string("INSERT INTO ingest_replace VALUES (42)"),
        std::string("DROP TABLE IF EXISTS ingest_create")}) {
    AdminExecute(GetPort(), GetUsername(), GetPassword(), sql);
  }
  const std::string readonly_token = CreateTestJWT("ingest_readonly_user", "readonly");
  auto readonly_options = GetCallOptionsWithToken(readonly_token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto readonly, CreateClientWithToken(readonly_token));
  const std::string admin_token = CreateTestJWT("ingest_admin_user", "admin");
  auto admin_options = GetCallOptionsWithToken(admin_token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto admin, CreateClientWithToken(admin_token));

  // A readonly session appends to, creates and replaces nothing.
  for (const auto& [table, if_exists] :
       {std::pair<std::string, Exists>{"ingest_append", Exists::kAppend},
        {"ingest_create", Exists::kAppend},
        {"ingest_replace", Exists::kReplace}}) {
    auto refused =
        IngestThreeRows(*readonly, readonly_options, table, std::nullopt, if_exists);
    ASSERT_FALSE(refused.ok()) << table;
    EXPECT_NE(refused.status().ToString().find("has a readonly session"),
              std::string::npos)
        << table << ": " << refused.status().ToString();
  }
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "ingest_append"), 1);
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "ingest_replace WHERE i = 42"),
            1);
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "duckdb_tables() WHERE table_name = 'ingest_create'"),
            0);

  // The system catalog is read-only for everyone.
  auto into_system =
      IngestThreeRows(*admin, admin_options, "ingest_system",
                      std::string(gizmosql::kSystemCatalogName), Exists::kAppend);
  ASSERT_FALSE(into_system.ok());
  EXPECT_NE(into_system.status().ToString().find("is read-only"), std::string::npos)
      << into_system.status().ToString();
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "duckdb_tables() WHERE table_name = 'ingest_system'"),
            0);

  // Positive twins: a session that may write does all three.
  for (const auto& [table, if_exists, rows_after] :
       {std::tuple<std::string, Exists, int64_t>{"ingest_append", Exists::kAppend, 4},
        {"ingest_create", Exists::kAppend, 3},
        {"ingest_replace", Exists::kReplace, 3}}) {
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto ingested,
        IngestThreeRows(*admin, admin_options, table, std::nullopt, if_exists));
    EXPECT_EQ(ingested, 3) << table;
    EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), table), rows_after)
        << table;
  }
  for (const std::string table : {"ingest_append", "ingest_create", "ingest_replace"}) {
    AdminExecute(GetPort(), GetUsername(), GetPassword(), "DROP TABLE " + table);
  }
}

TEST_F(CatalogAccessServerFixture, BulkIngestIsHeldToCatalogAccessRules) {
  SKIP_WITHOUT_LICENSE();  // Token-based catalog permissions require enterprise license
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  using Exists = TableDefinitionOptionsTableExistsOption;
  AdminExecute(GetPort(), GetUsername(), GetPassword(),
               "CREATE OR REPLACE TABLE ingest_scoped (i BIGINT)");

  // Read access to the catalog: nothing is ingested, created or replaced.
  std::string read_only =
      R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}])";
  std::string reader_token = CreateTestJWT("ingest_scoped_reader", "user", read_only);
  auto reader_options = GetCallOptionsWithToken(reader_token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto reader, CreateClientWithToken(reader_token));
  for (const auto& [table, if_exists] :
       {std::pair<std::string, Exists>{"ingest_scoped", Exists::kAppend},
        {"ingest_scoped_new", Exists::kAppend},
        {"ingest_scoped", Exists::kReplace}}) {
    auto refused =
        IngestThreeRows(*reader, reader_options, table, std::nullopt, if_exists);
    ASSERT_FALSE(refused.ok()) << table;
    EXPECT_NE(refused.status().ToString().find("You do not have write access to catalog"),
              std::string::npos)
        << table << ": " << refused.status().ToString();
  }
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "ingest_scoped"), 0);
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "duckdb_tables() WHERE table_name = 'ingest_scoped_new'"),
            0);

  // Positive twin: write access to the catalog, and to nothing else.
  std::string read_write =
      R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "write"}])";
  std::string writer_token = CreateTestJWT("ingest_scoped_writer", "user", read_write);
  auto writer_options = GetCallOptionsWithToken(writer_token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto writer, CreateClientWithToken(writer_token));
  ASSERT_ARROW_OK_AND_ASSIGN(auto ingested,
                             IngestThreeRows(*writer, writer_options, "ingest_scoped",
                                             std::nullopt, Exists::kAppend));
  EXPECT_EQ(ingested, 3);
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "ingest_scoped"), 3);
  AdminExecute(GetPort(), GetUsername(), GetPassword(), "DROP TABLE ingest_scoped");
}

// SQL that DuckDB cannot prepare as one statement (several statements; on
// DuckDB 1.x also an INSERT fed by a PIVOT) can still be given to a client as a
// prepared handle. Preparing it changes nothing, and each execution runs it.
TEST_F(CatalogAccessServerFixture, PreparedTextRunsWhenExecutedAndNotBefore) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                             arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
  ASSERT_ARROW_OK_AND_ASSIGN(auto flight_client,
                             arrow::flight::FlightClient::Connect(
                                 location, arrow::flight::FlightClientOptions{}));
  arrow::flight::FlightCallOptions call_options;
  ASSERT_ARROW_OK_AND_ASSIGN(auto bearer, flight_client->AuthenticateBasicToken(
                                              {}, GetUsername(), GetPassword()));
  call_options.headers.push_back(bearer);
  FlightSqlClient client(std::move(flight_client));

  struct Case {
    std::string table;
    std::string sql;
    int64_t rows_per_run;
  };
  const std::string pivot = "PIVOT (SELECT 'a' AS k, 1 AS v) ON k USING sum(v)";
  for (const Case& test :
       {Case{"prepared_text_pivot",
             "INSERT INTO prepared_text_pivot SELECT a FROM (" + pivot + ")", 1},
        Case{"prepared_text_two",
             "INSERT INTO prepared_text_two VALUES (1); "
             "INSERT INTO prepared_text_two VALUES (2)",
             2},
        // Control: a statement DuckDB prepares.
        Case{"prepared_text_plain", "INSERT INTO prepared_text_plain VALUES (9)", 1}}) {
    ASSERT_ARROW_OK(ExecuteAndConsume(
        client, call_options, "CREATE OR REPLACE TABLE " + test.table + " (i BIGINT)"));
    ASSERT_ARROW_OK_AND_ASSIGN(auto prepared, client.Prepare(call_options, test.sql));
    EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), test.table), 0)
        << "after prepare: " << test.sql;
    for (int64_t run = 1; run <= 3; ++run) {
      ASSERT_ARROW_OK(prepared->ExecuteUpdate(call_options).status());
      EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), test.table),
                run * test.rows_per_run)
          << "after execute " << run << ": " << test.sql;
    }
    ASSERT_ARROW_OK(prepared->Close(call_options));
    ASSERT_ARROW_OK(ExecuteAndConsume(client, call_options, "DROP TABLE " + test.table));
  }

  // Text made of queries only keeps its result schema at prepare time, and
  // each execution returns its rows.
  for (const std::string sql : {std::string("SELECT 1 AS first; SELECT 42 AS x"), pivot,
                                // Control: a query DuckDB prepares.
                                std::string("SELECT 42 AS x")}) {
    ASSERT_ARROW_OK_AND_ASSIGN(auto prepared, client.Prepare(call_options, sql));
    ASSERT_NE(prepared->dataset_schema(), nullptr) << sql;
    EXPECT_EQ(prepared->dataset_schema()->num_fields(), 1) << sql;
    for (int run = 0; run < 2; ++run) {
      ASSERT_ARROW_OK_AND_ASSIGN(auto info, prepared->Execute(call_options));
      ASSERT_ARROW_OK_AND_ASSIGN(auto reader,
                                 client.DoGet(call_options, info->endpoints()[0].ticket));
      ASSERT_ARROW_OK_AND_ASSIGN(auto table, reader->ToTable());
      EXPECT_EQ(table->num_rows(), 1) << sql << ", run " << run;
      EXPECT_EQ(table->num_columns(), 1) << sql << ", run " << run;
    }
    ASSERT_ARROW_OK(prepared->Close(call_options));
  }
}

// PIVOT is also run through the direct-execution fallback (DuckDB expands it
// into several statements). It only reads user data, so read-only principals
// must still be able to run it under the per-statement checks.
TEST_F(CatalogAccessServerFixture, ReadOnlyPrincipalsCanRunPivot) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  AdminExecute(GetPort(), GetUsername(), GetPassword(),
               "CREATE OR REPLACE TABLE pivot_src AS "
               "SELECT * FROM (VALUES ('a', 1), ('b', 2), ('a', 3)) t(k, v)");

  std::string catalog_access = R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "read"}])";
  for (const auto& token : {CreateTestJWT("readonly_user", "user", catalog_access),
                            CreateTestJWT("readonly_role_user", "readonly")}) {
    auto call_options = GetCallOptionsWithToken(token);
    ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
    auto status = ExecuteAndConsume(*client, call_options,
                                    "PIVOT pivot_src ON k USING sum(v)");
    EXPECT_TRUE(status.ok()) << status.ToString();

#if GIZMOSQL_DUCKDB_MAJOR_VERSION >= 2
    // Only DuckDB's own PIVOT enum helper is exempt from the temp-catalog write
    // check: other temp writes in a batch are still refused. (DuckDB 1.x does
    // not report temp-catalog writes at all, so this holds on 2.x only.)
    for (const std::string sql :
         {"SELECT 1; CREATE TEMPORARY TABLE pivot_tmp AS SELECT 1 AS x",
          "SELECT 1; CREATE TEMPORARY TYPE pivot_mood AS ENUM ('a', 'b')"}) {
      auto refused = ExecuteAndConsume(*client, call_options, sql);
      ASSERT_FALSE(refused.ok()) << sql;
      EXPECT_TRUE(refused.message().find("cannot run statements that modify state") !=
                      std::string::npos ||
                  refused.message().find("do not have write access to catalog 'temp'") !=
                      std::string::npos)
          << sql << ": " << refused.ToString();
    }
#endif
  }
}

// ============================================================================
// Enumeration: a catalog-scoped token must not learn other catalogs' names
// through any metadata surface, not only SHOW DATABASES / duckdb_databases().
// ============================================================================

TEST_F(CatalogAccessServerFixture, ScopedTokenCannotEnumerateOtherCatalogs) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady()) << "Server not ready";

  const std::string kOther = "other_tenant_lake";
  {
    arrow::flight::FlightClientOptions options;
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto location, arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ASSERT_ARROW_OK_AND_ASSIGN(auto client,
                               arrow::flight::FlightClient::Connect(location, options));
    arrow::flight::FlightCallOptions sys_call_options;
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto bearer, client->AuthenticateBasicToken({}, GetUsername(), GetPassword()));
    sys_call_options.headers.push_back(bearer);
    FlightSqlClient sql_client(std::move(client));
    ASSERT_ARROW_OK(ExecuteAndConsume(sql_client, sys_call_options,
                                      "ATTACH IF NOT EXISTS ':memory:' AS " + kOther));
  }

  std::string catalog_access =
      R"([{"catalog": ")" + kDefaultCatalog + R"(", "access": "write"}])";
  std::string token = CreateTestJWT("enumeration_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  const std::vector<std::string> queries = {
      "SELECT database_name FROM duckdb_databases()",
      "SELECT * FROM duckdb_databases()",
      "SELECT * FROM duckdb_databases() d",
      "WITH d AS (SELECT * FROM duckdb_databases()) SELECT * FROM d",
      "SELECT * FROM pragma_database_list",
      "SELECT * FROM pragma_database_list()",
      "PRAGMA database_list",
      "SELECT * FROM pragma_database_size()",
      "PRAGMA database_size",
      "SELECT * FROM (SHOW DATABASES)",
      "SHOW DATABASES",
      "SHOW ALL TABLES",
      "SELECT catalog_name FROM information_schema.schemata",
      "SELECT database_name, schema_name FROM duckdb_schemas()",
      "SELECT database_name FROM duckdb_tables()",
      "SELECT database_name FROM duckdb_settings() WHERE false UNION ALL "
      "SELECT database_name FROM duckdb_databases()",
      "SELECT current_database()",
      "SELECT * FROM duckdb_dependencies()",
      "SELECT * FROM duckdb_temporary_files()",
      "SELECT * FROM duckdb_memory()",
  };
  for (const auto& q : queries) {
    auto table_result = ExecuteToTable(*client, call_options, q);
    if (!table_result.ok()) continue;  // refused is fine
    auto table = *table_result;
    for (int c = 0; c < table->num_columns(); ++c) {
      if (table->column(c)->type()->id() != arrow::Type::STRING) continue;
      for (const auto& v : GetColumnValues(table, c)) {
        EXPECT_EQ(v.find(kOther), std::string::npos)
            << "'" << kOther << "' leaked via: " << q << " (value: " << v << ")";
      }
    }
  }
}

// ============================================================================
// A prepared statement that DuckDB binds again before running it (after a
// schema change, a catalog switch, a parameter of another type) is held to the
// session's access rules like a newly prepared one.
// ============================================================================

TEST_F(CatalogAccessServerFixture, ReboundStatementIsHeldToSystemCatalogRule) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  ASSERT_ARROW_OK_AND_ASSIGN(auto location,
                             arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
  ASSERT_ARROW_OK_AND_ASSIGN(auto flight_client,
                             arrow::flight::FlightClient::Connect(
                                 location, arrow::flight::FlightClientOptions{}));
  arrow::flight::FlightCallOptions call_options;
  ASSERT_ARROW_OK_AND_ASSIGN(auto bearer, flight_client->AuthenticateBasicToken(
                                              {}, GetUsername(), GetPassword()));
  call_options.headers.push_back(bearer);
  FlightSqlClient client(std::move(flight_client));

  ASSERT_ARROW_OK(ExecuteAndConsume(client, call_options, "USE " + kDefaultCatalog));
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto prepared,
      client.Prepare(call_options, "CREATE TABLE rebound_probe (i INTEGER)"));
  // A schema change in the catalog it was prepared for makes DuckDB bind it again.
  ASSERT_ARROW_OK(ExecuteAndConsume(
      client, call_options, "CREATE OR REPLACE TABLE rebound_marker (i INTEGER)"));
  ASSERT_ARROW_OK(ExecuteAndConsume(client, call_options,
                                    std::string("USE ") + gizmosql::kSystemCatalogName));

  auto result = prepared->ExecuteUpdate(call_options);
  ASSERT_FALSE(result.ok());
  // The error a newly prepared statement gets.
  auto fresh = client.Execute(call_options, "CREATE TABLE rebound_probe (i INTEGER)");
  ASSERT_FALSE(fresh.ok());
  EXPECT_NE(fresh.status().ToString().find("is read-only"), std::string::npos)
      << fresh.status().ToString();
  EXPECT_NE(result.status().ToString().find("is read-only"), std::string::npos)
      << result.status().ToString();
  EXPECT_EQ(result.status().code(), fresh.status().code());

  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "duckdb_tables() WHERE table_name = 'rebound_probe'"),
            0);

  // Positive twin: bound again where the session may write, the same statement runs.
  ASSERT_ARROW_OK(ExecuteAndConsume(client, call_options, "USE " + kDefaultCatalog));
  ASSERT_ARROW_OK(prepared->ExecuteUpdate(call_options).status());
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "duckdb_tables() WHERE table_name = 'rebound_probe' AND "
                           "database_name = '" +
                               kDefaultCatalog + "'"),
            1);
  ASSERT_ARROW_OK(prepared->Close(call_options));
  ASSERT_ARROW_OK(ExecuteAndConsume(client, call_options, "DROP TABLE rebound_probe"));
  ASSERT_ARROW_OK(ExecuteAndConsume(client, call_options, "DROP TABLE rebound_marker"));
}

#if GIZMOSQL_DUCKDB_MAJOR_VERSION < 2
// DuckDB 1.x only: 2.x counts a temporary table as a write, so a readonly
// session cannot get as far as the statement prepared here.
TEST_F(CatalogAccessServerFixture, ReboundStatementIsHeldToSessionRole) {
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  AdminExecute(GetPort(), GetUsername(), GetPassword(),
               "CREATE OR REPLACE TABLE rebound_role (i INTEGER)");

  std::string token = CreateTestJWT("rebound_readonly_user", "readonly");
  auto call_options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // What a newly prepared statement gets.
  auto fresh = client->Execute(call_options, "INSERT INTO rebound_role VALUES (1)");
  ASSERT_FALSE(fresh.ok());
  ASSERT_NE(fresh.status().ToString().find("has a readonly session"), std::string::npos)
      << fresh.status().ToString();

  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "USE " + kDefaultCatalog));
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options,
                                    "CREATE TEMP TABLE rebound_role (i INTEGER)"));
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto prepared,
      client->Prepare(call_options, "INSERT INTO rebound_role VALUES (?)"));
  ASSERT_ARROW_OK(
      ExecuteAndConsume(*client, call_options, "DROP TABLE temp.main.rebound_role"));

  // A BIGINT for the INTEGER parameter makes DuckDB bind the statement again.
  arrow::Int64Builder builder;
  ASSERT_ARROW_OK(builder.Append(666));
  std::shared_ptr<arrow::Array> values;
  ASSERT_ARROW_OK(builder.Finish(&values));
  ASSERT_ARROW_OK(prepared->SetParameters(arrow::RecordBatch::Make(
      arrow::schema({arrow::field("i", arrow::int64())}), 1, {values})));
  auto result = prepared->ExecuteUpdate(call_options);
  ASSERT_FALSE(result.ok());
  EXPECT_NE(result.status().ToString().find("has a readonly session"), std::string::npos)
      << result.status().ToString();
  EXPECT_EQ(result.status().code(), fresh.status().code());

  // The same through SQL PREPARE and EXECUTE.
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options,
                                    "CREATE TEMP TABLE rebound_role (i INTEGER)"));
  ASSERT_ARROW_OK(ExecuteAndConsume(
      *client, call_options,
      "PREPARE rebound_role_p AS INSERT INTO rebound_role VALUES ($1)"));
  ASSERT_ARROW_OK(
      ExecuteAndConsume(*client, call_options, "DROP TABLE temp.main.rebound_role"));
  auto sql_result = client->Execute(call_options, "EXECUTE rebound_role_p(667::BIGINT)");
  ASSERT_FALSE(sql_result.ok());
  EXPECT_EQ(ServerError(sql_result.status()), ServerError(fresh.status()));

  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(), "rebound_role"), 0);
}
#endif  // GIZMOSQL_DUCKDB_MAJOR_VERSION < 2

TEST_F(CatalogAccessServerFixture, ReboundStatementIsHeldToCatalogAccessRules) {
  SKIP_WITHOUT_LICENSE();  // Token-based catalog permissions require enterprise license
  ASSERT_TRUE(IsServerReady()) << "Server not ready";
  for (const std::string sql :
       {std::string("ATTACH IF NOT EXISTS ':memory:' AS rebound_other"),
        std::string(
            "CREATE OR REPLACE TABLE rebound_other.main.rebound_scoped (i INTEGER)"),
        "CREATE OR REPLACE TABLE " + kDefaultCatalog +
            ".main.rebound_scoped (i INTEGER)"}) {
    AdminExecute(GetPort(), GetUsername(), GetPassword(), sql);
  }

  std::string catalog_access = R"([
    {"catalog": ")" + kDefaultCatalog +
                               R"(", "access": "write"},
    {"catalog": "rebound_other", "access": "read"},
    {"catalog": "*", "access": "read"}
  ])";
  std::string token = CreateTestJWT("rebound_scoped_user", "user", catalog_access);
  auto call_options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // What a newly prepared statement gets.
  auto fresh = client->Execute(
      call_options, "INSERT INTO rebound_other.main.rebound_scoped VALUES (1)");
  ASSERT_FALSE(fresh.ok());
  ASSERT_NE(fresh.status().ToString().find("You do not have write access to catalog"),
            std::string::npos)
      << fresh.status().ToString();

  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "USE " + kDefaultCatalog));
  ASSERT_ARROW_OK_AND_ASSIGN(
      auto prepared,
      client->Prepare(call_options, "INSERT INTO rebound_scoped VALUES (1)"));
  ASSERT_ARROW_OK_AND_ASSIGN(auto inserted, prepared->ExecuteUpdate(call_options));
  EXPECT_EQ(inserted, 1);

  // A schema change in the catalog it was prepared for makes DuckDB bind it again.
  ASSERT_ARROW_OK(
      ExecuteAndConsume(*client, call_options,
                        "CREATE OR REPLACE TABLE rebound_scoped_marker (i INTEGER)"));
  ASSERT_ARROW_OK(ExecuteAndConsume(*client, call_options, "USE rebound_other"));
  auto result = prepared->ExecuteUpdate(call_options);
  ASSERT_FALSE(result.ok());
  EXPECT_NE(result.status().ToString().find("You do not have write access to catalog"),
            std::string::npos)
      << result.status().ToString();
  ASSERT_ARROW_OK(prepared->Close(call_options));

  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           "rebound_other.main.rebound_scoped"),
            0);
  EXPECT_EQ(AdminCountRows(GetPort(), GetUsername(), GetPassword(),
                           kDefaultCatalog + ".main.rebound_scoped"),
            1);
  for (const std::string sql :
       {"DROP TABLE " + kDefaultCatalog + ".main.rebound_scoped",
        "DROP TABLE " + kDefaultCatalog + ".main.rebound_scoped_marker",
        std::string("DETACH rebound_other")}) {
    AdminExecute(GetPort(), GetUsername(), GetPassword(), sql);
  }
}

// ============================================================================
// Remote storage: a catalog-scoped session reaches object storage only under the
// data path of a catalog its token grants access to. The file system enforces it,
// so it does not matter which SQL names the path.
// ============================================================================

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

class RemotePathScopeFixture
    : public gizmosql::testing::ServerTestFixture<RemotePathScopeFixture> {
 public:
  static gizmosql::testing::TestServerConfig GetConfig() {
    return {
        .database_filename = "remote_scope_test.db",
        .port = 31678,
        .health_port = 31679,
        .username = "tester",
        .password = "tester",
    };
  }

 protected:
  static constexpr const char* kOwnLake = "scope_own";
  static constexpr const char* kOtherLake = "scope_other";
  static constexpr const char* kOwnPrefix = "s3://scope-bucket/own/";
  static constexpr const char* kOtherPrefix = "s3://scope-bucket/other/";

  arrow::Result<std::unique_ptr<FlightSqlClient>> CreateClientWithToken(
      const std::string&) {
    arrow::flight::FlightClientOptions options;
    ARROW_ASSIGN_OR_RAISE(auto location,
                          arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ARROW_ASSIGN_OR_RAISE(auto client,
                          arrow::flight::FlightClient::Connect(location, options));
    return std::make_unique<FlightSqlClient>(std::move(client));
  }

  arrow::flight::FlightCallOptions GetCallOptionsWithToken(const std::string& token) {
    arrow::flight::FlightCallOptions call_options;
    call_options.headers.push_back({"authorization", "Bearer " + token});
    return call_options;
  }

  // Where the DuckLake metadata files live: unique per run (a random suffix, which
  // needs no OS-specific process-id call), and removed afterwards (a file written
  // by one DuckDB version cannot be opened by an older one).
  static const std::filesystem::path& MetadataDir() {
    struct Dir {
      std::filesystem::path path =
          std::filesystem::temp_directory_path() /
          ("gizmosql_remote_scope_" + std::to_string(std::random_device{}()));
      Dir() {
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path);
      }
      ~Dir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
      }
    };
    static const Dir dir;
    return dir.path;
  }

  // Two DuckLake catalogs with data paths on object storage, attached by an admin.
  // Returns why not (the test is then skipped) if the setup cannot be done here,
  // e.g. the ducklake extension cannot be installed; "" on success.
  std::string AttachLakes() {
    if (UnderThreadSanitizer()) {
      return "the DuckLake extension is a prebuilt, uninstrumented binary: "
             "ThreadSanitizer reports false races in it";
    }
    arrow::flight::FlightClientOptions options;
    auto location = arrow::flight::Location::ForGrpcTcp("localhost", GetPort());
    auto client = arrow::flight::FlightClient::Connect(*location, options);
    auto bearer = (*client)->AuthenticateBasicToken({}, GetUsername(), GetPassword());
    arrow::flight::FlightCallOptions admin;
    admin.headers.push_back(*bearer);
    FlightSqlClient sql(std::move(*client));
    std::vector<std::string> steps = {"INSTALL ducklake", "LOAD ducklake"};
    const auto& dir = MetadataDir();
    for (const auto& [name, prefix] :
         {std::pair{kOwnLake, kOwnPrefix}, std::pair{kOtherLake, kOtherPrefix}}) {
      steps.push_back(std::string("ATTACH IF NOT EXISTS 'ducklake:") +
                      (dir / (std::string(name) + ".ducklake")).string() + "' AS " +
                      name + " (DATA_PATH '" + prefix + "')");
    }
    // Keep any request that does pass the guard on this machine.
    for (const char* setting :
         {"SET GLOBAL s3_endpoint = '127.0.0.1:1'", "SET GLOBAL s3_use_ssl = false",
          "SET GLOBAL s3_url_style = 'path'"}) {
      steps.push_back(setting);
    }
    for (const auto& step : steps) {
      if (auto status = ExecuteAndConsume(sql, admin, step); !status.ok()) {
        return step + " -> " + status.ToString();
      }
    }
    return "";
  }

  std::string ScopedToken(const std::string& user, const std::string& access) {
    return CreateTestJWT(user, "user",
                         std::string(R"([{"catalog": ")") + kOwnLake +
                             R"(", "access": ")" + access +
                             R"("}, {"catalog": "*", "access": "none"}])");
  }

  // Own lake plus the server's default catalog, where a view, schema or macro lives.
  std::string ScopedTokenWithDefaultCatalog(const std::string& user) {
    return CreateTestJWT(
        user, "user",
        std::string(R"([{"catalog": ")") + kOwnLake +
            R"(", "access": "write"}, {"catalog": "remote_scope_test", "access": "write"}, )" +
            R"({"catalog": "*", "access": "none"}])");
  }

  // The statement's error text, or "" if it succeeded.
  std::string Error(FlightSqlClient& client,
                    const arrow::flight::FlightCallOptions& options,
                    const std::string& sql) {
    auto status = ExecuteAndConsume(client, options, sql);
    return status.ok() ? "" : status.ToString();
  }
};

template <>
std::shared_ptr<arrow::flight::sql::FlightSqlServerBase>
    gizmosql::testing::ServerTestFixture<RemotePathScopeFixture>::server_{};
template <>
std::thread
    gizmosql::testing::ServerTestFixture<RemotePathScopeFixture>::server_thread_{};
template <>
std::atomic<bool>
    gizmosql::testing::ServerTestFixture<RemotePathScopeFixture>::server_ready_{false};
template <>
gizmosql::testing::TestServerConfig
    gizmosql::testing::ServerTestFixture<RemotePathScopeFixture>::config_{};

// The file system's refusal ("blocked access to") or, for a path DuckDB computes
// from a function, the text gate's refusal ("blocked read_parquet() ...").
constexpr const char* kBlocked = "GizmoSQL blocked";

// Every way of naming another catalog's data prefix is refused, because the file
// system sees the path whatever SQL produced it.
TEST_F(RemotePathScopeFixture, ScopedTokenCannotReadAnotherCatalogsStorage) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady());
  if (const auto why = AttachLakes(); !why.empty()) GTEST_SKIP() << why;

  const auto token = ScopedToken("scoped_reader", "read");
  auto options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
  const std::string other = std::string(kOtherPrefix) + "x.parquet";

  const std::vector<std::string> attempts = {
      "SELECT * FROM read_parquet('" + other + "')",
      "SELECT * FROM glob('" + std::string(kOtherPrefix) + "*')",
      "SELECT * FROM read_csv('" + std::string(kOtherPrefix) + "x.csv')",
      "SELECT * FROM '" + other + "'",
      "COPY (SELECT 1 AS a) TO '" + std::string(kOtherPrefix) +
          "x.parquet' (FORMAT parquet)",
      // Indirect: the text of the statement does not contain the path at all.
      "SELECT * FROM query('SELECT * FROM read_parquet(''" + other + "'')')",
      "SELECT * FROM read_parquet(concat('s3', '://scope-bucket/other/x.parquet'))",
      "SELECT * FROM read_parquet(chr(115) || '3://scope-bucket/other/x.parquet')",
      // Not under the data path on a segment boundary, or leaving it through "..".
      "SELECT * FROM read_parquet('s3://scope-bucket/own_other/x.parquet')",
      "SELECT * FROM read_parquet('s3://scope-bucket/own/../other/x.parquet')",
      "SELECT * FROM read_parquet('S3://SCOPE-BUCKET/own/x.parquet')",
  };
  for (const auto& sql : attempts) {
    const auto error = Error(*client, options, sql);
    EXPECT_NE(error.find(kBlocked), std::string::npos)
        << "not refused by the file system: " << sql << " -> " << error;
  }

  // A macro hides the path from the statement that uses it. DuckDB binds the body
  // when the macro is created, so the refusal may already come then; either way
  // the macro cannot be used to read the other catalog.
  const auto created = Error(
      *client, options,
      "CREATE TEMP MACRO scope_m() AS TABLE SELECT * FROM read_parquet('" + other + "')");
  const auto used =
      created.empty() ? Error(*client, options, "SELECT * FROM scope_m()") : created;
  EXPECT_NE(used.find(kBlocked), std::string::npos) << used;
}

// The token's own catalog still works: its data path is allowed (the request then
// fails for want of an object store, not because GizmoSQL refused it).
TEST_F(RemotePathScopeFixture, ScopedTokenKeepsItsOwnCatalogsStorage) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady());
  if (const auto why = AttachLakes(); !why.empty()) GTEST_SKIP() << why;

  const auto token = ScopedToken("scoped_owner", "write");
  auto options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  for (const std::string sql :
       {"SELECT * FROM read_parquet('" + std::string(kOwnPrefix) + "x.parquet')",
        "SELECT * FROM glob('" + std::string(kOwnPrefix) + "*')",
        "COPY (SELECT 1 AS a) TO '" + std::string(kOwnPrefix) +
            "x.parquet' (FORMAT parquet)"}) {
    const auto error = Error(*client, options, sql);
    EXPECT_EQ(error.find(kBlocked), std::string::npos) << sql << " -> " << error;
  }
}

// Reading only grants reading: writing into the catalog's prefix needs write access.
TEST_F(RemotePathScopeFixture, ReadAccessDoesNotAllowWritingToTheCatalogsStorage) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady());
  if (const auto why = AttachLakes(); !why.empty()) GTEST_SKIP() << why;

  const auto token = ScopedToken("scoped_read_only", "read");
  auto options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  EXPECT_EQ(
      Error(*client, options,
            "SELECT * FROM read_parquet('" + std::string(kOwnPrefix) + "x.parquet')")
          .find(kBlocked),
      std::string::npos);
  const auto write = Error(*client, options,
                           "COPY (SELECT 1 AS a) TO '" + std::string(kOwnPrefix) +
                               "x.parquet' (FORMAT parquet)");
  EXPECT_NE(write.find(kBlocked), std::string::npos) << write;
}

// The restriction is for sessions the token scopes. A non-admin token without
// catalog_access rules (a single-tenant server) keeps object-storage access, and
// so does an admin.
TEST_F(RemotePathScopeFixture, UnscopedSessionsKeepObjectStorage) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady());
  if (const auto why = AttachLakes(); !why.empty()) GTEST_SKIP() << why;

  const auto token = CreateTestJWT("unscoped_user", "user");
  auto options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
  for (const std::string sql :
       {"SELECT * FROM read_parquet('" + std::string(kOtherPrefix) + "x.parquet')",
        "COPY (SELECT 1 AS a) TO '" + std::string(kOtherPrefix) +
            "x.parquet' (FORMAT parquet)"}) {
    const auto error = Error(*client, options, sql);
    EXPECT_EQ(error.find(kBlocked), std::string::npos) << sql << " -> " << error;
  }
}

// A view runs with the access of whoever selects from it, not of its creator, so a
// scoped user may not create one around a DuckLake call; a plain view is fine.
TEST_F(RemotePathScopeFixture, ViewCannotWrapADuckLakeCall) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady());
  if (const auto why = AttachLakes(); !why.empty()) GTEST_SKIP() << why;

  const auto token = ScopedTokenWithDefaultCatalog("scoped_view_user");
  auto options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
  const auto error = Error(*client, options,
                           std::string("CREATE OR REPLACE VIEW scope_v AS SELECT * FROM "
                                       "ducklake_snapshots('") +
                               kOwnLake + "')");
  EXPECT_NE(error.find("cannot wrap"), std::string::npos) << error;
  EXPECT_EQ(
      Error(*client, options, "CREATE OR REPLACE VIEW scope_plain AS SELECT 1 AS x"), "");
}

// delta/iceberg read object storage through their own client, outside the file
// system scope, so a catalog-scoped session may not call them (directly, through
// query(), or in a macro). Refused before binding, so no extension is loaded.
TEST_F(RemotePathScopeFixture, OwnStorageClientFunctionsAreRefusedWhenScoped) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady());
  if (const auto why = AttachLakes(); !why.empty()) GTEST_SKIP() << why;

  const auto token = ScopedTokenWithDefaultCatalog("scoped_delta_user");
  auto options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
  for (const char* sql :
       {"SELECT * FROM delta_scan('s3://scope-bucket/other/t')",
        "SELECT * FROM iceberg_scan('s3://scope-bucket/other/t')",
        "SELECT * FROM query('SELECT * FROM delta_scan(''s3://scope-bucket/other/t'')')",
        "CREATE OR REPLACE MACRO scope_d() AS TABLE SELECT * FROM "
        "delta_scan('s3://scope-bucket/other/t')"}) {
    const auto error = Error(*client, options, sql);
    EXPECT_NE(error.find("its own client"), std::string::npos) << sql << ": " << error;
  }
  // (The unscoped case is deliberately not run here: it would auto-load the delta
  // extension and reach the network. IsCatalogScopedSession() gates the refusal.)
}

// `schema.settings()` is a user function when the qualifier is not a DuckLake
// catalog: it is not refused as a DuckLake call on a catalog the token cannot see.
TEST_F(RemotePathScopeFixture, QualifiedUserFunctionIsNotTreatedAsDuckLake) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady());
  if (const auto why = AttachLakes(); !why.empty()) GTEST_SKIP() << why;

  const auto token = ScopedTokenWithDefaultCatalog("scoped_macro_user");
  auto options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));
  ASSERT_EQ(Error(*client, options, "CREATE SCHEMA IF NOT EXISTS myschema"), "");
  EXPECT_EQ(Error(*client, options, "CREATE OR REPLACE MACRO myschema.settings() AS 42"),
            "");
  const auto error = Error(*client, options, "SELECT myschema.settings()");
  EXPECT_EQ(error.find("Access denied"), std::string::npos) << error;
  // A real DuckLake catalog of another tenant still is refused.
  const auto other = Error(*client, options,
                           std::string("SELECT * FROM ") + kOtherLake + ".snapshots()");
  EXPECT_NE(other.find("Access denied"), std::string::npos) << other;
  const auto other_write = Error(
      *client, options, std::string("CALL ") + kOtherLake + ".set_option('x', 'y')");
  EXPECT_NE(other_write.find("Access denied"), std::string::npos) << other_write;
}

// The checks on DuckLake and delta/iceberg calls also hold when the call is
// handed to a table macro as SQL text, or sits in a statement form the parser
// walk does not reach. The macro is created by an admin, so the refusal has to
// come from the scoped user's own statement.
TEST_F(RemotePathScopeFixture, IndirectRoutesAreRefusedWhenScoped) {
  SKIP_WITHOUT_LICENSE();
  ASSERT_TRUE(IsServerReady());
  if (const auto why = AttachLakes(); !why.empty()) GTEST_SKIP() << why;

  {
    arrow::flight::FlightClientOptions client_options;
    ASSERT_ARROW_OK_AND_ASSIGN(
        auto location, arrow::flight::Location::ForGrpcTcp("localhost", GetPort()));
    ASSERT_ARROW_OK_AND_ASSIGN(auto admin_client, arrow::flight::FlightClient::Connect(
                                                      location, client_options));
    ASSERT_ARROW_OK_AND_ASSIGN(auto bearer, admin_client->AuthenticateBasicToken(
                                                {}, GetUsername(), GetPassword()));
    arrow::flight::FlightCallOptions admin;
    admin.headers.push_back(bearer);
    FlightSqlClient admin_sql(std::move(admin_client));
    ASSERT_ARROW_OK(ExecuteAndConsume(
        admin_sql, admin,
        "CREATE OR REPLACE MACRO scope_route(s) AS TABLE SELECT * FROM query(s)"));
  }

  const auto token = ScopedTokenWithDefaultCatalog("scoped_route_user");
  auto options = GetCallOptionsWithToken(token);
  ASSERT_ARROW_OK_AND_ASSIGN(auto client, CreateClientWithToken(token));

  // The macro itself is usable.
  EXPECT_EQ(Error(*client, options, "SELECT * FROM scope_route('SELECT 42 AS answer')"),
            "");

  const auto other_lake = Error(
      *client, options,
      std::string("SELECT * FROM scope_route('SELECT * FROM ducklake_snapshots(''") +
          kOtherLake + "'')')");
  EXPECT_NE(other_lake.find("Access denied"), std::string::npos) << other_lake;

  const auto own_client = Error(*client, options,
                                "SELECT * FROM scope_route('SELECT * FROM "
                                "delta_scan(''s3://scope-bucket/other/t'')')");
  EXPECT_NE(own_client.find("its own client"), std::string::npos) << own_client;

  const auto described_delta = Error(
      *client, options, "DESCRIBE SELECT * FROM delta_scan('s3://scope-bucket/other/t')");
  EXPECT_NE(described_delta.find("its own client"), std::string::npos) << described_delta;

  // Refused outright on DuckDB 1.x (a statement form the walk does not reach), by
  // the token's catalog access on 2.x (which walks DESCRIBE / SUMMARIZE).
  for (const std::string sql :
       {std::string("DESCRIBE SELECT * FROM ") + kOtherLake + ".snapshots()",
        std::string("SUMMARIZE SELECT * FROM ducklake_snapshots('") + kOtherLake +
            "')"}) {
    const auto error = Error(*client, options, sql);
    EXPECT_TRUE(error.find("requires the 'admin' role") != std::string::npos ||
                error.find("Access denied") != std::string::npos)
        << sql << " -> " << error;
  }
  for (const std::string sql :
       {std::string(
            "CREATE OR REPLACE TEMP MACRO mine(s) AS TABLE SELECT * FROM query(s)"),
        std::string("CALL query('SELECT * FROM ducklake_add_data_files(''") + kOwnLake +
            "'', ''t'', ''s3://scope-bucket/other/x.parquet'')')"}) {
    const auto error = Error(*client, options, sql);
    EXPECT_NE(error.find("requires the 'admin' role"), std::string::npos)
        << sql << " -> " << error;
  }
}
