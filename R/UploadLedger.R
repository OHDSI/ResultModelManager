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

  # The DDL lives in the shipped migration so the ledger has a single source
  # of truth and packages can also create it through their own migration
  # sequence if they prefer explicit schema ownership.
  sql <- .loadRenderLedgerSql(
    dbms = dbms,
    databaseSchema = databaseSchema,
    tablePrefix = tablePrefix
  )

  DatabaseConnector::executeSql(connection, sql, progressBar = FALSE, reportOverallTime = FALSE)
  return(invisible(TRUE))
}

#' Load and render the upload ledger migration SQL
#' @description
#' Resolves the encrypted SQL from either the development source tree (when the
#' package is loaded with `pkgload::load_all()`) or the installed package.
#' @keywords internal
#' @noRd
.loadRenderLedgerSql <- function(dbms, databaseSchema, tablePrefix) {
  fileName <- "Migration_1-CreateUploadLedger.sql"
  # Databases use different folder names than the DatabaseConnector dbms value
  dbmsFolder <- gsub(" ", "_", dbms)

  candidates <- c(
    # installed package, platform specific then the sql_server fallback
    system.file("sql", dbmsFolder, "migrations", fileName, package = "ResultModelManager"),
    system.file("sql", "sql_server", "migrations", fileName, package = "ResultModelManager"),
    # development source tree
    file.path("inst", "sql", dbmsFolder, "migrations", fileName),
    file.path("inst", "sql", "sql_server", "migrations", fileName),
    file.path("..", "..", "inst", "sql", dbmsFolder, "migrations", fileName),
    file.path("..", "..", "inst", "sql", "sql_server", "migrations", fileName)
  )
  candidates <- candidates[nzchar(candidates)]
  found <- candidates[file.exists(candidates)]

  if (length(found) == 0) {
    stop(
      "Cannot find upload ledger SQL ", fileName,
      " in the installed ResultModelManager package"
    )
  }

  sql <- SqlRender::readSql(found[1])
  sql <- SqlRender::render(
    sql,
    database_schema = databaseSchema,
    table_prefix = tablePrefix
  )
  sql <- SqlRender::translate(sql, targetDialect = dbms)
  return(sql)
}

#' Check that a results schema matches the specification
#' @description
#' Verifies that the tables described by the specification exist in the schema.
#' Used to stop an upload into a schema that predates a breaking change, rather
#' than silently writing a mix of old and new tables.
#'
#' The check only looks for the physical table names implied by the namespace
#' prefix, so a schema that has not been migrated is reported clearly.
#'
#' @param connection       DatabaseConnector connection
#' @param databaseSchema   Schema to check
#' @param specifications   Specification data frame
#' @param tablePrefix      User supplied table prefix
#' @return Invisibly TRUE when all expected tables exist, otherwise throws
#' @export
validateResultsSchema <- function(connection,
                                  databaseSchema,
                                  specifications,
                                  tablePrefix = "") {
  expected <- .expectedTableNames(specifications, tablePrefix)

  if (length(expected) == 0) {
    return(invisible(TRUE))
  }

  present <- DatabaseConnector::getTableNames(connection, databaseSchema)
  missing <- setdiff(tolower(expected), tolower(present))

  if (length(missing) > 0) {
    stop(
      "The results schema does not match the results data model expected by ",
      "this version.\n  Missing tables: ", paste(missing, collapse = ", "),
      "\n\nIf this schema was created by an earlier version of the package, ",
      "run the package's migration scripts before uploading, or recreate the ",
      "schema and re-upload the results.",
      call. = FALSE
    )
  }

  return(invisible(TRUE))
}

#' Physical table names implied by a specification
#' @keywords internal
#' @noRd
.expectedTableNames <- function(specifications, tablePrefix = "") {
  hasNamespace <- all(c("namespacePrefix", "tableName") %in% colnames(specifications))

  if (hasNamespace) {
    prefixes <- specifications$namespacePrefix
    prefixes[is.na(prefixes)] <- ""
    names <- paste0(tablePrefix, prefixes, specifications$tableName)
  } else {
    names <- paste0(tablePrefix, specifications$tableName)
  }

  return(unique(names))
}
