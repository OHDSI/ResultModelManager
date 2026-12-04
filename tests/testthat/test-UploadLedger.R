# Copyright 2025 Observational Health Data Sciences and Informatics
#
# This file is part of ResultModelManager
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

test_that("normalizeUploadStatus accepts canonical values case-insensitively", {
  expect_equal(normalizeUploadStatus("uploading"), "uploading")
  expect_equal(normalizeUploadStatus("COMPLETED"), "completed")
  expect_equal(normalizeUploadStatus(" Failed "), "failed")
})

test_that("normalizeUploadStatus rejects unknown values", {
  expect_error(normalizeUploadStatus("bogus"), "Invalid upload status")
  expect_error(normalizeUploadStatus(1), "string")
})

test_that("getUploadLedgerTableName applies the table prefix", {
  expect_equal(getUploadLedgerTableName(""), "upload_ledger")
  expect_equal(getUploadLedgerTableName("cd_"), "cd_upload_ledger")
})

test_that("ensureLedgerTable creates the ledger with the expected columns", {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))

  ensureLedgerTable(connection, databaseSchema = "main", tablePrefix = "")

  expect_true(DatabaseConnector::existsTable(connection, "main", "upload_ledger"))

  columns <- DatabaseConnector::querySql(
    connection,
    "SELECT name FROM pragma_table_info('upload_ledger')"
  )
  expected <- c(
    "database_id", "table_name", "file_name", "checksum",
    "row_count_expected", "row_count_actual", "status", "error_message",
    "started_at", "uploaded_at"
  )
  expect_true(all(expected %in% tolower(columns[[1]])))
})

test_that("ensureLedgerTable is idempotent", {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))

  expect_silent(ensureLedgerTable(connection, databaseSchema = "main"))
  expect_silent(ensureLedgerTable(connection, databaseSchema = "main"))
  expect_true(DatabaseConnector::existsTable(connection, "main", "upload_ledger"))
})

test_that("ensureLedgerTable honours the table prefix", {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))

  ensureLedgerTable(connection, databaseSchema = "main", tablePrefix = "pfx_")
  expect_true(DatabaseConnector::existsTable(connection, "main", "pfx_upload_ledger"))
})

test_that("ledger primary key prevents duplicate (database_id, table_name, checksum)", {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))

  ensureLedgerTable(connection, databaseSchema = "main")

  insertLedgerRow <- function(databaseId, checksum) {
    DatabaseConnector::insertTable(
      connection = connection,
      tableName = "upload_ledger",
      databaseSchema = "main",
      data = data.frame(
        database_id = databaseId,
        table_name = "some_table",
        file_name = "some_table.csv",
        checksum = checksum,
        status = "completed"
      ),
      createTable = FALSE,
      dropTableIfExists = FALSE,
      tempTable = FALSE,
      progressBar = FALSE
    )
  }

  insertLedgerRow("db1", "abc123")

  # Same database_id + table + checksum must be rejected
  expect_error(insertLedgerRow("db1", "abc123"))

  # Same checksum under a different database_id is a separate ledger entry
  expect_no_error(insertLedgerRow("db2", "abc123"))

  rows <- DatabaseConnector::querySql(
    connection,
    "SELECT database_id FROM main.upload_ledger"
  )[[1]]
  expect_equal(sort(rows), c("db1", "db2"))
})

test_that("validateResultsSchema requires the namespaced physical tables", {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))

  specification <- data.frame(
    namespacePrefix = "scc_",
    tableName = c("result", "stat"),
    columnName = "id",
    dataType = "int",
    primaryKey = "yes",
    stringsAsFactors = FALSE
  )

  # Nothing created yet
  expect_error(
    validateResultsSchema(connection, "main", specification),
    "Missing tables"
  )

  # Legacy unprefixed tables do not satisfy the check
  DatabaseConnector::executeSql(
    connection,
    "CREATE TABLE main.result (id INT); CREATE TABLE main.stat (id INT);",
    progressBar = FALSE,
    reportOverallTime = FALSE
  )
  expect_error(
    validateResultsSchema(connection, "main", specification),
    "Missing tables"
  )

  # Namespaced tables satisfy it
  DatabaseConnector::executeSql(
    connection,
    "CREATE TABLE main.scc_result (id INT); CREATE TABLE main.scc_stat (id INT);",
    progressBar = FALSE,
    reportOverallTime = FALSE
  )
  expect_true(validateResultsSchema(connection, "main", specification))
})
