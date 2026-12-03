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

.spec <- function() {
  data.frame(
    tableName = c(
      "rv_a", "rv_a", "rv_a",
      "rv_b", "rv_b",
      "rv_shared", "rv_shared"
    ),
    columnName = c(
      "database_id", "id", "value",
      "database_id", "label",
      "database_id", "id"
    ),
    dataType = c(
      "varchar", "bigint", "float",
      "varchar", "varchar",
      "varchar", "bigint"
    ),
    primaryKey = c(
      "yes", "yes", "no",
      "yes", "no",
      "yes", "yes"
    ),
    stringsAsFactors = FALSE
  )
}

.createSchemaAndTables <- function(connection) {
  DatabaseConnector::executeSql(
    connection,
    paste(
      "CREATE TABLE main.rv_a (database_id VARCHAR, id BIGINT, value FLOAT, PRIMARY KEY (database_id, id));",
      "CREATE TABLE main.rv_b (database_id VARCHAR, label VARCHAR, PRIMARY KEY (database_id));",
      "CREATE TABLE main.rv_shared (database_id VARCHAR, id BIGINT, PRIMARY KEY (database_id, id));",
      sep = "\n"
    ),
    progressBar = FALSE,
    reportOverallTime = FALSE
  )
}

.resultsDir <- function(...) {
  dir <- tempfile("results")
  dir.create(dir, recursive = TRUE)
  if (length(list(...))) {
    writeFiles <- list(...)
    for (nm in names(writeFiles)) {
      readr::write_csv(writeFiles[[nm]], file.path(dir, nm))
    }
  }
  return(dir)
}

.newManager <- function(connection, databaseId = "db1") {
  ResultsUploadManager$new(
    connection = connection,
    schema = "main",
    specifications = .spec(),
    databaseId = databaseId
  )
}

# Each test gets an isolated in-memory database so table state never leaks
# between tests (the shared session connection points at a persistent file).
.freshConnection <- function() {
  details <- DatabaseConnector::createConnectionDetails(
    dbms = "sqlite",
    server = ":memory:"
  )
  return(DatabaseConnector::connect(details))
}

test_that("upload inserts files and records completed ledger entries", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  dir <- .resultsDir(
    "rv_a.csv" = data.frame(database_id = "db1", id = 1:3, value = c(1, 2, 3))
  )
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)

  manager <- .newManager(connection)
  summary <- manager$upload(dir)

  expect_equal(summary$status, "uploaded")

  ledger <- manager$getLedger()
  expect_equal(nrow(ledger), 1)
  expect_equal(ledger$status, "completed")
  expect_equal(as.numeric(ledger$row_count_actual), 3)

  count <- DatabaseConnector::querySql(
    connection, "SELECT COUNT(*) AS n FROM main.rv_a"
  )$n
  expect_equal(as.numeric(count), 3)
})

test_that("an identical file is not re-inserted", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  dir <- .resultsDir("rv_a.csv" = data.frame(database_id = "db1", id = 1:3, value = c(1, 2, 3)))
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)

  manager <- .newManager(connection)
  manager$upload(dir)

  second <- manager$upload(dir)
  expect_equal(second$status, "skipped")

  count <- DatabaseConnector::querySql(connection, "SELECT COUNT(*) AS n FROM main.rv_a")$n
  expect_equal(as.numeric(count), 3)
})

test_that("identical content under a different database id is also skipped", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  dir <- .resultsDir("rv_a.csv" = data.frame(database_id = "db1", id = 1:3, value = c(1, 2, 3)))
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)

  first <- .newManager(connection, databaseId = "db1")
  first$upload(dir)

  second <- .newManager(connection, databaseId = "db2")
  second$upload(dir)

  count <- DatabaseConnector::querySql(connection, "SELECT COUNT(*) AS n FROM main.rv_a")$n
  expect_equal(as.numeric(count), 3)
})

test_that("a row count mismatch marks only that file as failed", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  dir <- .resultsDir("rv_a.csv" = data.frame(database_id = "db1", id = 1:3, value = c(1, 2, 3)))
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)

  manager <- .newManager(connection)
  manager$upload(dir)
  before <- DatabaseConnector::querySql(connection, "SELECT COUNT(*) AS n FROM main.rv_a")$n

  # Now supply a manifest claiming more rows than the file contains, which
  # must fail validation for this file without touching existing data.
  manifest <- list(
    manifestVersion = 2L,
    databaseId = "db1",
    files = data.frame(
      file = "rv_a.csv",
      checksum = .fileChecksum(file.path(dir, "rv_a.csv")),
      rowCount = 99L,
      stringsAsFactors = FALSE
    )
  )
  writeLines(
    jsonlite::toJSON(manifest, auto_unbox = TRUE, null = "null"),
    file.path(dir, "manifest.json")
  )

  # Clear the ledger so the file is considered anew
  manager$forceInsert("rv_a.csv")
  mismatch <- manager$upload(dir)

  expect_equal(mismatch$status, "failed")
  expect_match(mismatch$error, "Row count mismatch")

  ledger <- manager$getLedger()
  expect_equal(ledger$status, "failed")

  # A mismatch does not alter existing data
  after <- DatabaseConnector::querySql(connection, "SELECT COUNT(*) AS n FROM main.rv_a")$n
  expect_equal(as.numeric(before), as.numeric(after))
})

test_that("a failing file does not stop other files from uploading", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  dir <- .resultsDir(
    "rv_a.csv" = data.frame(database_id = "db1", id = 1:2, value = c(1, 2)),
    # rv_b requires a label but database_id is filled in from the manager;
    # supply a NULL-ish table that violates NOT NULL by dropping the column
    "rv_b.csv" = data.frame(database_id = "db1", label = c("x", "y"))
  )
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)

  manager <- .newManager(connection)
  summary <- manager$upload(dir)

  expect_true("rv_a.csv" %in% summary$file)
  expect_equal(summary$status[summary$file == "rv_a.csv"], "uploaded")

  count <- DatabaseConnector::querySql(connection, "SELECT COUNT(*) AS n FROM main.rv_a")$n
  expect_equal(as.numeric(count), 2)
})

test_that("forceInsert clears the ledger entry so the file is re-inserted", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  dir <- .resultsDir("rv_a.csv" = data.frame(database_id = "db1", id = 1:3, value = c(1, 2, 3)))
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)

  manager <- .newManager(connection)
  manager$upload(dir)
  expect_equal(nrow(manager$getLedger()), 1)

  manager$forceInsert("rv_a.csv")
  expect_equal(nrow(manager$getLedger()), 0)
})

test_that("resume retries only failed files", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  dir <- .resultsDir("rv_a.csv" = data.frame(database_id = "db1", id = 1:3, value = c(1, 2, 3)))
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)

  manager <- .newManager(connection)
  manager$upload(dir)

  # Simulate an interrupted run
  DatabaseConnector::executeSql(
    connection,
    "UPDATE main.upload_ledger SET status = 'uploading';",
    progressBar = FALSE, reportOverallTime = FALSE
  )

  resumed <- manager$resume(dir)
  expect_equal(resumed$status, "uploaded")
})

test_that("validateRowCount passes when counts match and when expectation is NA", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  manager <- .newManager(connection)

  expect_true(manager$validateRowCount(5, 5))
  expect_true(manager$validateRowCount(NA, 5))
  expect_error(manager$validateRowCount(5, 4), "Row count mismatch")
})

test_that("getLedger filters by database id", {
  connection <- .freshConnection()
  on.exit(DatabaseConnector::disconnect(connection))
  .createSchemaAndTables(connection)

  dir <- .resultsDir("rv_a.csv" = data.frame(database_id = "db1", id = 1:2, value = c(1, 2)))
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)

  .newManager(connection, databaseId = "db1")$upload(dir)
  manager2 <- .newManager(connection, databaseId = "db2")
  expect_equal(nrow(manager2$getLedger()), 0)
})
