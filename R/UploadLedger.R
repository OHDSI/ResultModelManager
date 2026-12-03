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

#' @keywords internal
.uploadStatusUploading <- "uploading"
#' @keywords internal
.uploadStatusCompleted <- "completed"
#' @keywords internal
.uploadStatusFailed <- "failed"

#' All valid upload ledger statuses
#' @keywords internal
#' @noRd
.uploadStatuses <- c(.uploadStatusUploading, .uploadStatusCompleted, .uploadStatusFailed)

#' Default name of the upload ledger table (before any table prefix)
#' @keywords internal
#' @noRd
.uploadLedgerTableName <- "upload_ledger"

#' Normalise an upload status to one of the canonical values
#' @description
#' Accepts the canonical values (case insensitive) and returns the canonical
#' lower case form. Errors on an unrecognised value.
#' @param status Status string
#' @return Canonical status string
#' @keywords internal
#' @noRd
normalizeUploadStatus <- function(status) {
  checkmate::assertString(status)
  normalised <- tolower(trimws(status))
  if (!normalised %in% .uploadStatuses) {
    stop(
      "Invalid upload status '", status, "'. Must be one of: ",
      paste(.uploadStatuses, collapse = ", ")
    )
  }
  return(normalised)
}

#' Get the upload ledger table name for a table prefix
#' @param tablePrefix Optional table prefix
#' @return Fully qualified (unquoted) table name
#' @keywords internal
#' @noRd
getUploadLedgerTableName <- function(tablePrefix = "") {
  checkmate::assertString(tablePrefix)
  return(paste0(tablePrefix, .uploadLedgerTableName))
}

#' Ensure the upload ledger table exists
#' @description
#' Creates the RMM-owned upload ledger table if it does not already exist.
#' This is idempotent and safe to call on every upload.
#'
#' The ledger records, per (database_id, table_name, checksum), when a file was
#' uploaded, the expected and actual row counts, and whether the upload
#' completed, failed, or is still in progress. The primary key on the checksum
#' means that an identical file is only ever recorded once, which is what allows
#' identical files to be skipped rather than re-inserted.
#'
#' @param connection      DatabaseConnector connection instance
#' @param databaseSchema  Schema containing the results tables
#' @param tablePrefix     Optional table prefix for the ledger table
#' @param logLevel        Level to log table creation at ("debug" or "info")
#' @return Invisibly returns TRUE
#' @export
ensureLedgerTable <- function(connection,
                              databaseSchema,
                              tablePrefix = "",
                              logLevel = "debug") {
  checkmate::assertTRUE(DatabaseConnector::dbIsValid(connection))
  checkmate::assertString(databaseSchema)
  checkmate::assertString(tablePrefix)
  checkmate::assertChoice(logLevel, c("debug", "info"))

  tableName <- getUploadLedgerTableName(tablePrefix)
  dbms <- DatabaseConnector::dbms(connection)

  if (dbms == "sqlite" && databaseSchema != "main") {
    stop("Invalid schema for sqlite, use databaseSchema = 'main'")
  }

  if (DatabaseConnector::existsTable(
    connection = connection,
    databaseSchema = databaseSchema,
    tableName = tableName
  )) {
    return(invisible(TRUE))
  }

  if (identical(logLevel, "info")) {
    ParallelLogger::logInfo("Creating upload ledger table ", tableName)
  } else {
    ParallelLogger::logDebug("Creating upload ledger table ", tableName)
  }

  # CREATE TABLE IF NOT EXISTS is not portable enough for SqlRender to
  # translate reliably for every supported platform, so guard by existence
  # check above and use a plain CREATE TABLE.
  sql <- "CREATE TABLE @database_schema.@table_prefix@ledger_table (
  database_id VARCHAR(255),
  table_name VARCHAR(255),
  file_name VARCHAR(255),
  checksum VARCHAR(64),
  row_count_expected BIGINT,
  row_count_actual BIGINT,
  status VARCHAR(32),
  error_message VARCHAR,
  started_at TIMESTAMP,
  uploaded_at TIMESTAMP,
  PRIMARY KEY (database_id, table_name, checksum)
);
"

  sql <- SqlRender::render(
    sql,
    database_schema = databaseSchema,
    table_prefix = tablePrefix,
    ledger_table = .uploadLedgerTableName
  )

  DatabaseConnector::executeSql(connection, sql, progressBar = FALSE, reportOverallTime = FALSE)
  return(invisible(TRUE))
}
