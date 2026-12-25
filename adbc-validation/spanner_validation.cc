// Runs Apache Arrow ADBC's C++ validation suite against the driver, loaded through the driver
// manager. scripts/run-adbc-validation.sh sets ADBC_SPANNER_LIBRARY and ADBC_SPANNER_URI.

#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <arrow-adbc/adbc.h>
#include <gtest/gtest.h>

#include "validation/adbc_validation.h"
#include "validation/adbc_validation_util.h"

namespace {

// Tells the suite what the driver supports, and rewrites its SQL to GoogleSQL.
class SpannerQuirks : public adbc_validation::DriverQuirks {
 public:
  AdbcStatusCode SetupDatabase(struct AdbcDatabase* database,
                               struct AdbcError* error) const override {
    RAISE_ADBC(AdbcDatabaseSetOption(database, "driver",
                                     std::getenv("ADBC_SPANNER_LIBRARY"), error));
    RAISE_ADBC(AdbcDatabaseSetOption(database, "entrypoint", "AdbcSpannerInit", error));
    return AdbcDatabaseSetOption(database, "uri", std::getenv("ADBC_SPANNER_URI"), error);
  }

  AdbcStatusCode DropTable(struct AdbcConnection* connection, const std::string& name,
                           struct AdbcError* error) const override {
    return DropTable(connection, name, "", error);
  }

  AdbcStatusCode DropTable(struct AdbcConnection* connection, const std::string& name,
                           const std::string& schema,
                           struct AdbcError* error) const override {
    // Without IF EXISTS, which takes Omni as long as a real change when there is no such table.
    const AdbcStatusCode status =
        Execute(connection, "DROP TABLE " + Quote(name, schema), error);
    if (status != ADBC_STATUS_NOT_FOUND) return status;
    error->release(error);
    return ADBC_STATUS_OK;
  }

  AdbcStatusCode EnsureDbSchema(struct AdbcConnection* connection,
                                const std::string& name,
                                struct AdbcError* error) const override {
    return Execute(connection, "CREATE SCHEMA IF NOT EXISTS " + QuoteIdentifier(name),
                   error);
  }

  AdbcStatusCode CreateSampleTable(struct AdbcConnection* connection,
                                   const std::string& name,
                                   struct AdbcError* error) const override {
    return CreateSampleTable(connection, name, "", error);
  }

  AdbcStatusCode CreateSampleTable(struct AdbcConnection* connection,
                                   const std::string& name, const std::string& schema,
                                   struct AdbcError* error) const override {
    const std::string table = Quote(name, schema);
    // The suite expects exactly these columns. Without a primary key, Spanner adds a hidden one.
    RAISE_ADBC(Execute(connection,
                       "CREATE TABLE " + table + " (int64s INT64, strings STRING(MAX))",
                       error));
    return Execute(connection,
                   "INSERT INTO " + table +
                       " (int64s, strings) VALUES (42, 'foo'), (-42, NULL), (NULL, '')",
                   error);
  }

  std::optional<std::string> PrimaryKeyTableDdl(std::string_view name) const override {
    return "CREATE TABLE " + QuoteIdentifier(name) + " (id INT64) PRIMARY KEY (id)";
  }

  std::optional<std::string> CompositePrimaryKeyTableDdl(
      std::string_view name) const override {
    return "CREATE TABLE " + QuoteIdentifier(name) +
           " (id_primary_col1 INT64, id_primary_col2 INT64)"
           " PRIMARY KEY (id_primary_col1, id_primary_col2)";
  }

  std::optional<std::string> ForeignKeyChildTableDdl(
      std::string_view child, std::string_view parent_1,
      std::string_view parent_2) const override {
    return "CREATE TABLE " + QuoteIdentifier(child) +
           " (id_child_col1 INT64, id_child_col2 INT64, id_child_col3 INT64,"
           " FOREIGN KEY (id_child_col3) REFERENCES " +
           QuoteIdentifier(parent_1) +
           " (id),"
           " FOREIGN KEY (id_child_col1, id_child_col2) REFERENCES " +
           QuoteIdentifier(parent_2) +
           " (id_primary_col1, id_primary_col2)) PRIMARY KEY (id_child_col1)";
  }

  // The driver binds a column named `pN` to @pN.
  std::string BindParameter(int index) const override {
    return "@p" + std::to_string(index);
  }

  std::string QuoteIdentifier(std::string_view name) const override {
    return "`" + std::string(name) + "`";
  }

  std::string RewriteSql(std::string_view query_id, std::string sql) const override {
    struct Rewrite {
      std::string_view query;  // The end of a query id, or empty for every query.
      std::string_view from;
      std::string_view to;
    };
    static constexpr Rewrite kRewrites[] = {
        {"", " INT)", " INT64)"},
        {"", " INTEGER,", " INT64,"},
        {"", " FLOAT)", " FLOAT64)"},
        {"", " TEXT)", " STRING(MAX))"},
        // GoogleSQL has no syntax for these, which are its defaults for ASC and DESC.
        {"", " NULLS FIRST", ""},
        {"", " NULLS LAST", ""},
        // INSERT needs a column list.
        {"::TestSqlBind::insert-bindtest", " VALUES", " (col1, col2) VALUES"},
        {"::TestSqlPrepareUpdate::insert-bulk-ingest", " VALUES", " (int64s) VALUES"},
        {"::TestSqlPrepareUpdateStream::insert-bulk-ingest", " VALUES", " (ints) VALUES"},
        // The suite expects the rows in this order.
        {"::TestSqlIngestAppend::select-bulk-ingest", "`bulk_ingest`",
         "`bulk_ingest` ORDER BY int64s DESC"},
        // Spanner can't order by an array. Its first element gives the expected order.
        {"::TestSqlIngestType::select-bulk-ingest::list", " `col` ",
         " `col`[SAFE_OFFSET(0)] "},
    };
    for (const Rewrite& rewrite : kRewrites) {
      if (!query_id.ends_with(rewrite.query)) continue;
      const size_t start = sql.find(rewrite.from);
      if (start != std::string::npos) {
        sql.replace(start, rewrite.from.size(), rewrite.to);
      } else if (!rewrite.query.empty()) {
        ADD_FAILURE() << query_id << " has changed upstream, review its rewrite: " << sql;
      }
    }
    return sql;
  }

  // The type of the column that ingest creates, as `spanner_column_type` in src/bind.rs maps it.
  ArrowType IngestSelectRoundTripType(ArrowType ingest_type) const override {
    switch (ingest_type) {
      case NANOARROW_TYPE_INT8:
      case NANOARROW_TYPE_INT16:
      case NANOARROW_TYPE_INT32:
      case NANOARROW_TYPE_UINT8:
      case NANOARROW_TYPE_UINT16:
      case NANOARROW_TYPE_UINT32:
        return NANOARROW_TYPE_INT64;
      case NANOARROW_TYPE_HALF_FLOAT:
        return NANOARROW_TYPE_FLOAT;
      case NANOARROW_TYPE_LARGE_STRING:
      case NANOARROW_TYPE_STRING_VIEW:
        return NANOARROW_TYPE_STRING;
      case NANOARROW_TYPE_LARGE_BINARY:
      case NANOARROW_TYPE_BINARY_VIEW:
      case NANOARROW_TYPE_FIXED_SIZE_BINARY:
        return NANOARROW_TYPE_BINARY;
      default:
        return ingest_type;
    }
  }

  bool supports_bulk_ingest_catalog() const override { return true; }
  bool supports_bulk_ingest_db_schema() const override { return true; }
  bool supports_cancel() const override { return true; }
  bool supports_concurrent_statements() const override { return true; }
  bool supports_execute_schema() const override { return true; }
  bool supports_metadata_current_catalog() const override { return true; }
  bool supports_metadata_current_db_schema() const override { return true; }
  bool supports_partitioned_data() const override { return true; }
  bool supports_statistics() const override { return true; }
  // DDL can't be rolled back. This skips the suite's transaction case, which also expects a
  // transaction to see its own writes, while the driver buffers them until the commit.
  bool ddl_implicit_commit_txn() const override { return true; }

  // The database id.
  std::string catalog() const override {
    const std::string uri = std::getenv("ADBC_SPANNER_URI");
    const std::string path = uri.substr(0, uri.find('?'));
    return path.substr(path.rfind('/') + 1);
  }

 private:
  std::string Quote(const std::string& name, const std::string& schema) const {
    return (schema.empty() ? "" : QuoteIdentifier(schema) + ".") + QuoteIdentifier(name);
  }

  static AdbcStatusCode Execute(struct AdbcConnection* connection, const std::string& sql,
                                struct AdbcError* error) {
    adbc_validation::Handle<struct AdbcStatement> statement;
    RAISE_ADBC(AdbcStatementNew(connection, &statement.value, error));
    RAISE_ADBC(AdbcStatementSetSqlQuery(&statement.value, sql.c_str(), error));
    RAISE_ADBC(AdbcStatementExecuteQuery(&statement.value, nullptr, nullptr, error));
    return AdbcStatementRelease(&statement.value, error);
  }
};

template <typename Suite>
class SpannerTest : public ::testing::Test, public Suite {
 public:
  const adbc_validation::DriverQuirks* quirks() const override { return &quirks_; }
  void SetUp() override { ASSERT_NO_FATAL_FAILURE(this->SetUpTest()); }
  void TearDown() override { ASSERT_NO_FATAL_FAILURE(this->TearDownTest()); }

 private:
  SpannerQuirks quirks_;
};

class SpannerDatabaseTest : public SpannerTest<adbc_validation::DatabaseTest> {};
ADBCV_TEST_DATABASE(SpannerDatabaseTest)

class SpannerConnectionTest : public SpannerTest<adbc_validation::ConnectionTest> {};
ADBCV_TEST_CONNECTION(SpannerConnectionTest)

class SpannerStatementTest : public SpannerTest<adbc_validation::StatementTest> {
  // The suite ingests timestamps of NULL, -42, 0 and 42 in each unit. They read back as
  // nanoseconds.
  void ValidateIngestedTemporalData(struct ArrowArrayView* values, ArrowType type,
                                    enum ArrowTimeUnit unit, const char*) override {
    ASSERT_EQ(type, NANOARROW_TYPE_TIMESTAMP);
    int64_t factor = 1;
    switch (unit) {
      case NANOARROW_TIME_UNIT_SECOND:
        factor = 1'000'000'000;
        break;
      case NANOARROW_TIME_UNIT_MILLI:
        factor = 1'000'000;
        break;
      case NANOARROW_TIME_UNIT_MICRO:
        factor = 1'000;
        break;
      case NANOARROW_TIME_UNIT_NANO:
        break;
    }
    ASSERT_NO_FATAL_FAILURE(adbc_validation::CompareArray<int64_t>(
        values, {std::nullopt, -42 * factor, 0, 42 * factor}));
  }
};
ADBCV_TEST_STATEMENT(SpannerStatementTest)

}  // namespace
