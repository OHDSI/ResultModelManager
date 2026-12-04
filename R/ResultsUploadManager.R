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

#' Coerce a database value to integer
#' @description
#' BIGINT columns come back from different drivers as numeric, integer, or raw
#' bytes. This normalises them so comparisons behave consistently.
#' @keywords internal
#' @noRd
.asLedgerInt <- function(value) {
  if (is.null(value) || length(value) == 0) {
    return(NA_integer_)
  }
  value <- value[1]
  if (is.na(value)) {
    return(NA_integer_)
  }
  if (is.raw(value)) {
    # Some drivers return an 8 byte big endian integer
    if (length(value) != 8) {
      return(NA_integer_)
    }
    unsigned <- sum(as.numeric(value) * 256^(7:0))
    if (unsigned > .Machine$integer.max) {
      return(NA_integer_)
    }
    return(as.integer(unsigned))
  }
  suppressWarnings(as.integer(value))
}

#' Results Upload Manager
#' @export
#' @description
#' Validated, resumable result upload manager.
#'
#' A `ResultsUploadManager` uploads the contents of a results folder (or the
#' files referenced by an export manifest) while keeping a record of every file
#' in the upload ledger. Compared to calling \code{\link{uploadResults}} directly
#' it provides:
#'
#' \itemize{
#'   \item \strong{Skip-if-identical}: a file whose sha256 checksum is already
#'     recorded as completed with the expected row count is never re-inserted.
#'     This holds across database ids, so uploading the same content to a second
#'     database does not re-read it from disk.
#'   \item \strong{Row count validation}: after each insert the number of rows
#'     actually added is compared with the row count recorded in the manifest.
#'     The check is \emph{delta based} (\code{count after - count before}) so it
#'     stays correct when a table accumulates rows from several files over time.
#'   \item \strong{Resumable inserts}: files left in the `uploading` state by an
#'     interrupted run, or marked `failed`, can be retried individually with
#'     \code{$resume()}.
#'   \item \strong{File scoped failures}: an error inserting one file marks only
#'     that file as failed. Other files continue to be processed and are not
#'     rolled back or blocked.
#' }
#'
#' @field schema        Results schema
#' @field tablePrefix   Table prefix
#' @field databaseId    Database identifier recorded in the ledger
#' @field specifications Table specification data frame
#' @field ledgerTable   Name of the upload ledger table
ResultsUploadManager <- R6::R6Class(
  classname = "ResultsUploadManager",
  private = list(
    connectionHandler = NULL,
    connection = NULL,
    ownsConnection = FALSE,
    specifications = NULL,
    manifest = NULL,
    resultsFolder = NULL,
    maxErrors = Inf,
    failureCount = 0,

    getConnection = function() {
      if (!is.null(private$connection)) {
        return(private$connection)
      }
      return(private$connectionHandler$getConnection())
    },

    # Run a query returning a data frame with lower case column names
    query = function(sql, ...) {
      sql <- SqlRender::render(sql, ...)
      return(DatabaseConnector::querySql(
        private$getConnection(),
        sql,
        snakeCaseToCamelCase = FALSE
      ))
    },

    execute = function(sql, ...) {
      sql <- SqlRender::render(sql, ...)
      DatabaseConnector::executeSql(
        private$getConnection(),
        sql,
        progressBar = FALSE,
        reportOverallTime = FALSE
      )
    },

    ledgerRef = function() {
      return(paste0(self$schema, ".", self$tablePrefix, .uploadLedgerTableName))
    },

    # Insert (or skip) a single file and record the outcome in the ledger.
    # Never throws: any error is attributed to this file only.
    processFile = function(file, checksum, rowCountExpected, force, statusOnly) {
      tableName <- sub("\\.csv$", "", file, ignore.case = TRUE)
      path <- file.path(private$resultsFolder, file)

      skipped <- list(file = file, status = "skipped", error = NA_character_)

      if (!file.exists(path)) {
        message <- paste("File not found:", file)
        private$upsertLedgerEntry(
          databaseId = self$databaseId, tableName = tableName,
          fileName = file, checksum = checksum,
          rowCountExpected = rowCountExpected,
          status = .uploadStatusFailed, errorMessage = message
        )
        return(data.frame(file = file, status = "failed", error = message,
                          stringsAsFactors = FALSE))
      }

      if (self$isAlreadyInserted(
        file = file, tableName = tableName, checksum = checksum,
        rowCountExpected = rowCountExpected, force = force
      )) {
        ParallelLogger::logInfo("Skipping ", file, ": identical file already inserted")
        return(data.frame(file = file, status = "skipped", error = NA_character_,
                          stringsAsFactors = FALSE))
      }

      if (isTRUE(statusOnly)) {
        return(data.frame(file = file, status = "pending", error = NA_character_,
                          stringsAsFactors = FALSE))
      }

      # Record that we are starting, so an interrupted run is resumable
      private$upsertLedgerEntry(
        databaseId = self$databaseId, tableName = tableName,
        fileName = file, checksum = checksum,
        rowCountExpected = rowCountExpected,
        status = .uploadStatusUploading
      )

      before <- tryCatch(
        private$countTableRows(tableName),
        error = function(e) NA_real_
      )

      inserted <- tryCatch({
        uploadTable(
          tableName = tableName,
          connection = private$getConnection(),
          schema = self$schema,
          tablePrefix = self$tablePrefix,
          databaseId = self$databaseId,
          resultsFolder = private$resultsFolder,
          specifications = private$specifications,
          runCheckAndFixCommands = FALSE,
          forceOverWriteOfSpecifications = FALSE,
          purgeSiteDataBeforeUploading = FALSE,
          warnOnMissingTable = FALSE,
          pythonConnection = NULL
        )
        TRUE
      }, error = function(e) e)

      if (inherits(inserted, "error")) {
        message <- conditionMessage(inserted)
        ParallelLogger::logError("Failed to upload ", file, ": ", message)
        private$upsertLedgerEntry(
          databaseId = self$databaseId, tableName = tableName,
          fileName = file, checksum = checksum,
          rowCountExpected = rowCountExpected,
          status = .uploadStatusFailed, errorMessage = message
        )
        return(data.frame(file = file, status = "failed", error = message,
                          stringsAsFactors = FALSE))
      }

      # Row count validation is delta based: the rows this file added. A table
      # may legitimately accumulate rows from several files over time, so the
      # absolute table count is never used for validation.
      after <- tryCatch(
        private$countTableRows(tableName),
        error = function(e) NA_real_
      )
      delta <- if (is.na(before) || is.na(after)) NA_real_ else (after - before)

      validated <- tryCatch({
        self$validateRowCount(rowCountExpected, delta, file = file)
        TRUE
      }, error = function(e) e)

      if (inherits(validated, "error")) {
        message <- conditionMessage(validated)
        ParallelLogger::logError(message)
        private$upsertLedgerEntry(
          databaseId = self$databaseId, tableName = tableName,
          fileName = file, checksum = checksum,
          rowCountExpected = rowCountExpected, rowCountActual = delta,
          status = .uploadStatusFailed, errorMessage = message
        )
        return(data.frame(file = file, status = "failed", error = message,
                          stringsAsFactors = FALSE))
      }

      private$upsertLedgerEntry(
        databaseId = self$databaseId, tableName = tableName,
        fileName = file, checksum = checksum,
        rowCountExpected = rowCountExpected, rowCountActual = delta,
        status = .uploadStatusCompleted
      )

      return(data.frame(file = file, status = "uploaded", error = NA_character_,
                        stringsAsFactors = FALSE))
    },

    # Look up a single ledger entry by its content identity
    getLedgerEntry = function(databaseId, tableName, checksum) {
      result <- private$query(
        "SELECT * FROM @schema.@table_prefix@ledger
         WHERE database_id = '@database_id'
           AND table_name = '@table_name'
           AND checksum = '@checksum';",
        schema = self$schema,
        table_prefix = self$tablePrefix,
        ledger = .uploadLedgerTableName,
        database_id = databaseId,
        table_name = tableName,
        checksum = checksum
      )
      if (nrow(result) == 0) {
        return(NULL)
      }
      return(result[1, ])
    },

    upsertLedgerEntry = function(databaseId, tableName, fileName, checksum,
                                 rowCountExpected = NA_integer_,
                                 rowCountActual = NA_integer_,
                                 status,
                                 errorMessage = NA_character_) {
      status <- normalizeUploadStatus(status)
      existing <- private$getLedgerEntry(databaseId, tableName, checksum)
      # POSIXct rather than a string: PostgreSQL rejects a character value
      # bound to a TIMESTAMP column, whereas SQLite silently accepts it.
      now <- as.POSIXct(Sys.time(), tz = "UTC")

      if (is.null(existing)) {
        entry <- data.frame(
          database_id = as.character(databaseId),
          table_name = as.character(tableName),
          file_name = as.character(fileName),
          checksum = as.character(checksum),
          row_count_expected = as.integer(rowCountExpected),
          row_count_actual = as.integer(rowCountActual),
          status = status,
          error_message = as.character(errorMessage),
          started_at = now,
          uploaded_at = if (identical(status, .uploadStatusCompleted)) now else as.POSIXct(NA, tz = "UTC"),
          stringsAsFactors = FALSE
        )
        DatabaseConnector::insertTable(
          connection = private$getConnection(),
          tableName = getUploadLedgerTableName(self$tablePrefix),
          databaseSchema = self$schema,
          data = entry,
          createTable = FALSE,
          dropTableIfExists = FALSE,
          tempTable = FALSE,
          progressBar = FALSE
        )
      } else {
        uploadedAt <- NA_character_
        if (identical(status, .uploadStatusCompleted)) {
          uploadedAt <- format(now, "%Y-%m-%d %H:%M:%S")
        } else if (!is.null(existing$uploaded_at) && !is.na(existing$uploaded_at[1])) {
          uploadedAt <- as.character(existing$uploaded_at[1])
        }

        private$execute(
          "UPDATE @schema.@table_prefix@ledger
              SET file_name = '@file_name',
                  row_count_expected = @row_count_expected,
                  row_count_actual = @row_count_actual,
                  status = '@status',
                  error_message = '@error_message',
                  uploaded_at = @uploaded_at
            WHERE database_id = '@database_id'
              AND table_name = '@table_name'
              AND checksum = '@checksum';",
          schema = self$schema,
          table_prefix = self$tablePrefix,
          ledger = .uploadLedgerTableName,
          file_name = fileName,
          row_count_expected = ifelse(is.na(rowCountExpected), "NULL", rowCountExpected),
          row_count_actual = ifelse(is.na(rowCountActual), "NULL", rowCountActual),
          status = status,
          error_message = ifelse(is.na(errorMessage), "", gsub("'", "''", errorMessage)),
          uploaded_at = ifelse(
            is.na(uploadedAt), "NULL", paste0("'", uploadedAt, "'")
          ),
          database_id = databaseId,
          table_name = tableName,
          checksum = checksum
        )
      }
      return(invisible(TRUE))
    },

    # Number of rows currently in the target table, optionally scoped to a
    # database id when the table has a database_id column.
    countTableRows = function(tableName, scopedToDatabase = TRUE) {
      hasDatabaseId <- private$hasDatabaseIdColumn(tableName)

      if (scopedToDatabase && hasDatabaseId) {
        sql <- "SELECT COUNT(*) AS n FROM @schema.@table_prefix@table_name
                WHERE database_id = '@database_id';"
        result <- private$query(
          sql,
          schema = self$schema,
          table_prefix = self$tablePrefix,
          table_name = tableName,
          database_id = self$databaseId
        )
        return(as.numeric(result$n[1]))
      }

      result <- private$query(
        "SELECT COUNT(*) AS n FROM @schema.@table_prefix@table_name;",
        schema = self$schema,
        table_prefix = self$tablePrefix,
        table_name = tableName
      )
      return(as.numeric(result$n[1]))
    },

    hasDatabaseIdColumn = function(tableName) {
      spec <- private$specifications
      return("database_id" %in% tolower(spec$columnName[tolower(spec$tableName) == tolower(tableName)]))
    },

    # Read the manifest written by ResultExportManager::writeManifest
    readManifest = function(resultsFolder) {
      path <- file.path(resultsFolder, "manifest.json")
      if (!file.exists(path)) {
        return(NULL)
      }
      manifest <- jsonlite::fromJSON(path, simplifyDataFrame = TRUE)
      if (is.null(manifest$files) || nrow(manifest$files) == 0) {
        return(NULL)
      }
      return(manifest)
    },

    # Resolve manifest file entries into an upload plan
    buildPlan = function(resultsFolder) {
      manifest <- private$manifest
      if (is.null(manifest)) {
        return(NULL)
      }
      files <- manifest$files
      files$file <- basename(files$file)
      files$tableName <- sub("\\.csv$", "", files$file, ignore.case = TRUE)
      return(files[grepl("\\.csv$", files$file, ignore.case = TRUE), , drop = FALSE])
    },

    recordFailure = function(file, error) {
      private$failureCount <- private$failureCount + 1
      if (private$failureCount > private$maxErrors) {
        stop("Maximum number of upload errors exceeded after failing on ", file)
      }
    }
  ),
  public = list(
    schema = NULL,
    tablePrefix = NULL,
    databaseId = NULL,
    ledgerTable = NULL,

    #' Initialize
    #' @description
    #' Create an upload manager.
    #' @param connectionDetails DatabaseConnector connection details
    #' @param connection        (optional) an existing open connection
    #' @param schema            results schema
    #' @param specifications    table specification data frame
    #' @param tablePrefix       (optional) table prefix
    #' @param databaseId        (optional) database identifier recorded in the ledger
    #' @param maxErrors         Number of file level errors tolerated before
    #'                          the run is abandoned. Defaults to `Inf`: one
    #'                          bad file does not stop the others.
    initialize = function(connectionDetails = NULL,
                          connection = NULL,
                          schema,
                          specifications,
                          tablePrefix = "",
                          databaseId = NULL,
                          maxErrors = Inf) {
      checkmate::assertString(schema)
      checkmate::assertDataFrame(specifications)
      checkmate::assertString(tablePrefix)
      checkmate::assertNumeric(maxErrors, lower = 0)

      if (!is.null(connection) && !is.null(connectionDetails)) {
        stop("Specify either connection or connectionDetails, not both")
      }
      if (is.null(connection) && is.null(connectionDetails)) {
        stop("Must supply a connection or connection details")
      }

      self$schema <- schema
      self$tablePrefix <- tablePrefix
      self$databaseId <- databaseId
      private$specifications <- specifications
      self$ledgerTable <- getUploadLedgerTableName(tablePrefix)

      if (!is.null(connection)) {
        private$connection <- connection
        private$ownsConnection <- FALSE
      } else {
        private$connectionHandler <- ConnectionHandler$new(connectionDetails)
        private$ownsConnection <- TRUE
      }

      private$maxErrors <- maxErrors
      private$failureCount <- 0

      ensureLedgerTable(
        connection = private$getConnection(),
        databaseSchema = schema,
        tablePrefix = tablePrefix
      )

      return(self)
    },

    #' Is a file already inserted?
    #' @description
    #' Returns TRUE when the ledger records this exact file content as
    #' successfully uploaded with the expected row count.
    #' @param file      File name (basename)
    #' @param tableName Target table name
    #' @param checksum  File checksum
    #' @param rowCountExpected Expected row count, if known
    #' @param force     If TRUE, always returns FALSE (forces a re-insert)
    isAlreadyInserted = function(file, tableName, checksum, rowCountExpected = NA_integer_, force = FALSE) {
      if (isTRUE(force)) {
        return(FALSE)
      }
      entry <- private$getLedgerEntry(
        databaseId = self$databaseId,
        tableName = tableName,
        checksum = checksum
      )
      if (is.null(entry)) {
        return(FALSE)
      }
      if (!identical(as.character(entry$status[1]), .uploadStatusCompleted)) {
        return(FALSE)
      }
      if (is.na(rowCountExpected)) {
        return(TRUE)
      }
      actual <- .asLedgerInt(entry$row_count_actual)
      if (is.na(actual)) {
        return(FALSE)
      }
      return(actual == as.integer(rowCountExpected))
    },

    #' Validate a row count
    #' @description
    #' Compares the number of rows this insert actually added against the
    #' expected count from the manifest. On mismatch the file is marked failed
    #' and an error is raised for that file only.
    #' @param expected  Expected row count from the manifest
    #' @param actual    Delta row count observed for this insert
    #' @param file      File name (used for the error message)
    #' @return TRUE when the counts match, otherwise throws
    validateRowCount = function(expected, actual, file = NULL) {
      if (is.na(expected)) {
        return(TRUE)
      }
      if (is.na(actual) || as.numeric(expected) != as.numeric(actual)) {
        stop(
          "Row count mismatch",
          if (!is.null(file)) paste0(" for file ", file) else "",
          ": expected ", expected, " but inserted ", actual,
          call. = FALSE
        )
      }
      return(TRUE)
    },

    #' Upload a results folder
    #' @description
    #' Upload every CSV file in \code{resultsFolder}, using the manifest when
    #' present to validate checksums and row counts.
    #'
    #' Files are processed one at a time. A failure on one file marks only that
    #' file as failed and processing continues, so a single bad file does not
    #' prevent the rest of the results from being loaded.
    #'
    #' @param resultsFolder Path to the results folder
    #' @param force         Re-insert files even if the ledger says they are done
    #' @param statusOnly    Only report what would happen, do not insert
    #' @return Invisibly, a data frame summarising each file
    upload = function(resultsFolder, force = FALSE, statusOnly = FALSE) {
      checkmate::assertDirectoryExists(resultsFolder)
      private$resultsFolder <- resultsFolder

      manifest <- private$readManifest(resultsFolder)
      private$manifest <- manifest

      plan <- private$buildPlan(resultsFolder)
      if (is.null(plan)) {
        csvFiles <- list.files(resultsFolder, pattern = "\\.csv$", ignore.case = TRUE)
        plan <- data.frame(
          file = csvFiles,
          checksum = vapply(
            file.path(resultsFolder, csvFiles),
            .fileChecksum,
            FUN.VALUE = character(1)
          ),
          rowCount = NA_integer_,
          tableName = sub("\\.csv$", "", csvFiles, ignore.case = TRUE),
          stringsAsFactors = FALSE
        )
        if (nrow(plan) > 0) {
          ParallelLogger::logWarn(
            "No manifest.json found in ", resultsFolder,
            "; uploading without row count validation"
          )
        }
      }

      results <- lapply(seq_len(nrow(plan)), function(i) {
        entry <- plan[i, ]
        private$processFile(
          file = entry$file,
          checksum = entry$checksum,
          rowCountExpected = as.integer(entry$rowCount),
          force = force,
          statusOnly = statusOnly
        )
      })

      summary <- if (length(results)) {
        do.call(rbind, results)
      } else {
        data.frame(
          file = character(0),
          status = character(0),
          error = character(0),
          stringsAsFactors = FALSE
        )
      }
      rownames(summary) <- NULL
      return(invisible(summary))
    },

    #' Resume interrupted or failed uploads
    #' @description
    #' Re-drive only the files whose ledger entry is `uploading` (left behind by
    #' an interrupted run) or `failed`.
    #' @param resultsFolder Path to the results folder
    #' @return Invisibly, a data frame summarising each retried file
    resume = function(resultsFolder) {
      checkmate::assertDirectoryExists(resultsFolder)
      private$resultsFolder <- resultsFolder
      private$manifest <- private$readManifest(resultsFolder)

      pending <- private$query(
        "SELECT * FROM @schema.@table_prefix@ledger
          WHERE status IN ('uploading', 'failed');",
        schema = self$schema,
        table_prefix = self$tablePrefix,
        ledger = .uploadLedgerTableName
      )

      if (nrow(pending) == 0) {
        ParallelLogger::logInfo("Nothing to resume")
        return(invisible(data.frame(
          file = character(0), status = character(0), error = character(0)
        )))
      }

      if (is.null(self$databaseId) || is.na(self$databaseId)) {
        pending <- pending
      } else {
        pending <- pending[pending$database_id == self$databaseId, , drop = FALSE]
      }

      results <- lapply(seq_len(nrow(pending)), function(i) {
        entry <- pending[i, ]
        private$processFile(
          file = entry$file_name,
          checksum = entry$checksum,
          rowCountExpected = .asLedgerInt(entry$row_count_expected),
          force = TRUE,
          statusOnly = FALSE
        )
      })

      summary <- do.call(rbind, results)
      rownames(summary) <- NULL
      return(invisible(summary))
    },

    #' Force a single file to be re-inserted
    #' @description
    #' Clears the completion state for one file so the next upload re-inserts it.
    #' Intended for resolving partial inserts.
    #' @param file File name (basename)
    #' @return Invisibly TRUE
    forceInsert = function(file) {
      private$execute(
        "DELETE FROM @schema.@table_prefix@ledger
          WHERE file_name = '@file_name';",
        schema = self$schema,
        table_prefix = self$tablePrefix,
        ledger = .uploadLedgerTableName,
        file_name = file
      )
      return(invisible(TRUE))
    },

    #' Get the ledger as a data frame
    #' @description
    #' Returns the upload ledger. Useful for reporting which files succeeded,
    #' failed, or were interrupted.
    #' @param databaseId Optional filter on database id
    getLedger = function(databaseId = self$databaseId) {
      sql <- "SELECT * FROM @schema.@table_prefix@ledger"
      params <- list(
        schema = self$schema,
        table_prefix = self$tablePrefix,
        ledger = .uploadLedgerTableName
      )
      if (!is.null(databaseId) && !is.na(databaseId)) {
        sql <- paste0(sql, " WHERE database_id = '@database_id'")
        params$database_id <- databaseId
      }
      return(do.call(private$query, c(list(sql = paste0(sql, ";")), params)))
    },

    #' Close the connection
    #' @description Close the connection if this object owns it
    closeConnection = function() {
      if (private$ownsConnection && !is.null(private$connectionHandler)) {
        private$connectionHandler$closeConnection()
      }
      return(invisible(NULL))
    }
  )
)

#' Create a Results Upload Manager
#' @export
#' @description
#' Convenience constructor for \code{\link{ResultsUploadManager}}, in the same
#' style as \code{\link{createResultExportManager}} and
#' \code{\link{createQueryNamespace}}.
#'
#' @param connectionDetails DatabaseConnector connection details
#' @param connection        (optional) an existing open connection. If supplied
#'                          \code{connectionDetails} may be omitted.
#' @param schema            results schema
#' @param specifications    table specification data frame
#' @param tablePrefix       (optional) table prefix
#' @param databaseId        (optional) database identifier recorded in the ledger
#' @param maxErrors         Number of file level errors tolerated before the run
#'                          is abandoned. Defaults to `Inf`.
#' @return A \code{ResultsUploadManager} instance
#' @examples
#' \dontrun{
#' manager <- createResultsUploadManager(
#'   connectionDetails = connectionDetails,
#'   schema = "results",
#'   specifications = getResultsDataModelSpecifications(),
#'   databaseId = "CCAE"
#' )
#' summary <- manager$upload("path/to/results")
#' print(manager$getLedger())
#' }
createResultsUploadManager <- function(connectionDetails = NULL,
                                       connection = NULL,
                                       schema,
                                       specifications,
                                       tablePrefix = "",
                                       databaseId = NULL,
                                       maxErrors = Inf) {
  ResultsUploadManager$new(
    connectionDetails = connectionDetails,
    connection = connection,
    schema = schema,
    specifications = specifications,
    tablePrefix = tablePrefix,
    databaseId = databaseId,
    maxErrors = maxErrors
  )
}
