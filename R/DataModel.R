# Copyright 2025 Observational Health Data Sciences and Informatics
#
# This file is part of OHdsiSharing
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
#


#' Check and fix column names
#'
#' @param table             Data table
#' @param tableName         Database table name
#' @param resultsFolder     The results folder location
#' @param specifications    Specifications data table
#'
#' @return
#' table
#'
#' @noRd
checkAndFixColumnNames <-
  function(table,
           tableName,
           resultsFolder,
           specifications) {
    observeredNames <- tolower(colnames(table)[order(colnames(table))])

    tableSpecs <- specifications |>
      dplyr::filter(.data$tableName == !!tableName)

    # Set all fields to requried if optional isn't specified
    if (!"optional" %in% colnames(tableSpecs)) {
      tableSpecs$optional <- "no"
    }

    optionalNames <- tableSpecs |>
      dplyr::filter(tolower(.data$optional) == "yes") |>
      dplyr::select("columnName")

    expectedNames <- tableSpecs |>
      dplyr::select("columnName") |>
      dplyr::anti_join(
        dplyr::filter(optionalNames, !.data$columnName %in% observeredNames),
        by = "columnName"
      ) |>
      dplyr::arrange("columnName") |>
      dplyr::pull()

    if (!(all(expectedNames %in% observeredNames))) {
      stop(
        sprintf(
          "Column names of table %s in results folder %s do not match specifications.\n- Observed columns: %s\n- Expected columns: %s",
          tableName,
          resultsFolder,
          paste(observeredNames, collapse = ", "),
          paste(expectedNames, collapse = ", ")
        )
      )
    }

    colnames(table) <- tolower(colnames(table))
    return(table[, expectedNames])
  }

#' Check and fix data types
#'
#' @param table             Data table
#' @param tableName         Database table name
#' @param resultsFolder     The results folder location
#' @param specifications    Specifications data table
#'
#' @return
#' table
#'
#' @noRd
checkAndFixDataTypes <-
  function(table,
           tableName,
           resultsFolder,
           specifications) {
    tableSpecs <- specifications |>
      dplyr::filter(tableName == !!tableName)

    observedTypes <- sapply(table, class)
    for (i in seq_len(length(observedTypes))) {
      columnName <- names(observedTypes)[i]
      expectedType <-
        gsub("\\(.*\\)", "", tolower(tableSpecs$dataType[tableSpecs$columnName == columnName]))

      if (expectedType == "bigint" || expectedType == "float") {
        if (observedTypes[i] != "numeric" && observedTypes[i] != "double") {
          ParallelLogger::logDebug(
            sprintf(
              "Column %s in table %s in results folder %s is of type %s, but was expecting %s. Attempting to convert.",
              columnName,
              tableName,
              resultsFolder,
              observedTypes[i],
              expectedType
            )
          )
          table <- dplyr::mutate_at(table, i, as.numeric)
        }
      } else if (expectedType == "int") {
        if (!observedTypes[i] %in% c("integer", "numeric")) {
          ParallelLogger::logDebug(
            sprintf(
              "Column %s in table %s in results folder %s is of type %s, but was expecting %s. Attempting to convert.",
              columnName,
              tableName,
              resultsFolder,
              observedTypes[i],
              expectedType
            )
          )
          table <- dplyr::mutate_at(table, i, as.numeric)
        }
      } else if (expectedType == "varchar") {
        if (observedTypes[i] != "character") {
          ParallelLogger::logDebug(
            sprintf(
              "Column %s in table %s in results folder %s is of type %s, but was expecting %s. Attempting to convert.",
              columnName,
              tableName,
              resultsFolder,
              observedTypes[i],
              expectedType
            )
          )
          table <- dplyr::mutate_at(table, i, as.character)
        }
      } else if (expectedType == "date") {
        if (observedTypes[i] != "Date") {
          ParallelLogger::logDebug(
            sprintf(
              "Column %s in table %s in results folder %s is of type %s, but was expecting %s. Attempting to convert.",
              columnName,
              tableName,
              resultsFolder,
              observedTypes[i],
              expectedType
            )
          )

          dateFunc <- as.Date
          if (is.numeric(table[, i])) {
            dateFunc <- as.Date.POSIXct
          }

          table <- dplyr::mutate_at(table, i, dateFunc)
        }
      }
    }
    return(table)
  }


#' Check and fix duplicate rows
#'
#' @param table             Data table
#' @param tableName         Database table name
#' @param resultsFolder     The results folder location
#' @param specifications    Specifications data table
#'
#' @return
#' table
#'
#' @noRd
checkAndFixDuplicateRows <-
  function(table,
           tableName,
           resultsFolder,
           specifications) {
    primaryKeys <- specifications |>
      dplyr::filter(.data$tableName == !!tableName &
        tolower(.data$primaryKey) == "yes") |>
      dplyr::select("columnName") |>
      dplyr::pull()
    duplicatedRows <- duplicated(table[, primaryKeys])
    if (any(duplicatedRows)) {
      warning(
        sprintf(
          "Table %s in zip file %s has duplicate rows. Removing %s records.",
          tableName,
          resultsFolder,
          sum(duplicatedRows)
        )
      )
      return(table[!duplicatedRows, ])
    } else {
      return(table)
    }
  }

#' Append new data rows to existing data rows using primary keys
#'
#' @param data              Data table
#' @param newData           Data table to append
#' @param tableName         Database table name
#' @param specifications    Specifications data table
#'
#' @return
#' table of combined data rows
#'
#' @noRd
#'
appendNewRows <-
  function(data,
           newData,
           tableName,
           specifications) {
    if (nrow(data) > 0) {
      primaryKeys <- specifications |>
        dplyr::filter(.data$tableName == !!tableName &
          tolower(.data$primaryKey) == "yes") |>
        dplyr::select("columnName") |>
        dplyr::pull()
      newData <- newData |>
        dplyr::anti_join(data, by = primaryKeys)
    }
    return(dplyr::bind_rows(data, newData))
  }

naToEmpty <- function(x) {
  x[is.na(x)] <- ""
  return(x)
}

naToZero <- function(x) {
  x[is.na(x)] <- 0
  return(x)
}

# Aims to handle infinite values by replacing
# as NaN
formatDouble <- function(x) {
  val <- as.character(x)
  val[tolower(val) == "inf" | tolower(val) == "-inf"] <- "NaN"
  val <- as.numeric(val)
  return(val)
}

.truncateTable <- function(tableName, connection, schema, tablePrefix) {
  DatabaseConnector::renderTranslateExecuteSql(connection,
    "TRUNCATE TABLE @schema.@table_prefix@table;",
    table_prefix = tablePrefix,
    schema = schema,
    table = tableName
  )
  invisible(NULL)
}


.removeDataUserCheck <- function(inp = readline(prompt = "Warning - this will delete all data in this model, would you like to proceed? [y/N] ")) {
  userInput <- tolower(inp)
  while (!userInput %in% c("y", "n", "")) {
    userInput <- tolower(readline(prompt = "Please enter Y or N "))
  }

  if (userInput %in% c("n", "")) {
    message("stopping")
    return(FALSE)
  }
  return(TRUE)
}


uploadChunk <- function(chunk, pos, env, specifications, resultsFolder, connection, pythonConnection, runCheckAndFixCommands, forceOverWriteOfSpecifications) {
  ParallelLogger::logInfo(
    "- Preparing to upload rows ",
    pos,
    " through ",
    pos + nrow(chunk) - 1
  )

  # Ensure all column names are in lowercase
  colnames(chunk) <- tolower(colnames(chunk))

  if (runCheckAndFixCommands) {
    chunk <- checkAndFixColumnNames(
      table = chunk,
      tableName = env$specTableName,
      resultsFolder = resultsFolder,
      specifications = specifications
    )
    chunk <- checkAndFixDataTypes(
      table = chunk,
      tableName = env$specTableName,
      resultsFolder = resultsFolder,
      specifications = specifications
    )

    chunk <- checkAndFixDuplicateRows(
      table = chunk,
      tableName = env$specTableName,
      resultsFolder = resultsFolder,
      specifications = specifications
    )
  }

  # Ensure dates are formatted properly
  toDate <- specifications |>
    dplyr::filter(
      .data$tableName == env$tableName &
        tolower(.data$dataType) == "date"
    ) |>
    dplyr::select("columnName") |>
    dplyr::pull()

  if (length(toDate) > 0) {
    chunk <- chunk |>
      dplyr::mutate_at(toDate, lubridate::as_date)
  }

  toTimestamp <- specifications |>
    dplyr::filter(
      .data$tableName == env$tableName &
        grepl("timestamp", tolower(.data$dataType))
    ) |>
    dplyr::select("columnName") |>
    dplyr::pull()
  if (length(toTimestamp) > 0) {
    chunk <- chunk |>
      dplyr::mutate_at(toTimestamp, lubridate::as_datetime)
  }

  toDouble <- specifications |>
    dplyr::filter(
      .data$tableName == env$tableName &
        tolower(.data$dataType) %in% c("decimal", "numeric", "float")
    ) |>
    dplyr::select("columnName") |>
    dplyr::pull()
  if (length(toDouble) > 0) {
    chunk <- chunk |>
      dplyr::mutate_at(toDouble, formatDouble)
  }


  # Check if inserting data would violate primary key constraints:
  if (!is.null(env$primaryKeyValuesInDb)) {
    chunk <- formatChunk(
      pkValuesInDb = env$primaryKeyValuesInDb,
      chunk = chunk
    )
    primaryKeyValuesInChunk <- unique(chunk[env$primaryKey])
    duplicates <-
      dplyr::inner_join(env$primaryKeyValuesInDb,
        primaryKeyValuesInChunk,
        by = env$primaryKey
      )

    if (nrow(duplicates) != 0) {
      if ("database_id" %in% env$primaryKey ||
        forceOverWriteOfSpecifications) {
        ParallelLogger::logInfo(
          "- Found ",
          nrow(duplicates),
          " rows in database with the same primary key ",
          "as the data to insert. Deleting from database before inserting."
        )
        deleteAllRowsForPrimaryKey(
          connection = connection,
          schema = env$schema,
          tableName = env$tableName,
          keyValues = duplicates
        )
      } else {
        ParallelLogger::logInfo(
          "- Found ",
          nrow(duplicates),
          " rows in database with the same primary key ",
          "as the data to insert. Removing from data to insert."
        )
        chunk <- chunk |>
          dplyr::anti_join(duplicates, by = env$primaryKey)
      }
      # Remove duplicates we already dealt with:
      env$primaryKeyValuesInDb <-
        env$primaryKeyValuesInDb |>
        dplyr::anti_join(duplicates, by = env$primaryKey)
    }
  }
  if (nrow(chunk) == 0) {
    ParallelLogger::logInfo("- No data left to insert")
  } else {
    # Create any missing partitions before inserting. Skipping this would make
    # the insert fail with "no partition of relation found for row" once the
    # table has been declared as partitioned in the schema.
    if (!is.null(env$partitionBy)) {
      ensurePartitionsForChunk(
        connection = connection,
        schema = env$schema,
        tableName = env$tableName,
        partitionBy = env$partitionBy,
        subPartitionBy = env$subPartitionBy,
        chunk = chunk,
        partitionRangeSize = env$partitionRangeSize
      )
    }

    insertTableStatus <- tryCatch(expr = {
      if (!is.null(pythonConnection)) {
        tryCatch(
          {
            .pgWriteDataFrame(chunk, pyConnection = pythonConnection, table = env$tableName, schema = env$schema)
          },
          error = function(error) {
            # rollback write of data
            pythonConnection$rollback()
            stop(error)
          }
        )
      } else {
        DatabaseConnector::insertTable(
          connection = connection,
          tableName = env$tableName,
          databaseSchema = env$schema,
          data = chunk,
          dropTableIfExists = FALSE,
          createTable = FALSE,
          tempTable = FALSE,
          progressBar = interactive()
        )
      }
    }, error = function(e) e)
    if (inherits(insertTableStatus, "error")) {
      stop(insertTableStatus$message)
    }
  }
}


uploadTable <- function(tableName,
                        connection,
                        schema,
                        tablePrefix,
                        databaseId,
                        resultsFolder,
                        specifications,
                        runCheckAndFixCommands,
                        forceOverWriteOfSpecifications,
                        purgeSiteDataBeforeUploading,
                        warnOnMissingTable,
                        pythonConnection,
                        partitionSpecification = NULL) {
  csvFileName <- paste0(tableName, ".csv")
  specifications <- specifications |>
    dplyr::filter(.data$tableName == !!tableName)

  if (csvFileName %in% list.files(resultsFolder)) {
    rlang::inform(paste0("Uploading file: ", csvFileName, " to table: ", tableName))

    primaryKey <- specifications |>
      dplyr::filter(tolower(.data$primaryKey) == "yes") |>
      dplyr::select("columnName") |>
      dplyr::pull()

    # Create an environment variable to hold
    # the information about the target table for
    # uploading the data
    env <- new.env()
    env$schema <- schema
    env$tableName <- paste0(tablePrefix, tableName)
    env$specTableName <- tableName
    env$primaryKey <- primaryKey
    env$purgeSiteDataBeforeUploading <- purgeSiteDataBeforeUploading
    # Partitioning is only acted on for PostgreSQL; other platforms ignore it.
    env$partitionBy <- NULL
    env$subPartitionBy <- NULL
    env$partitionRangeSize <- NULL
    if (!is.null(partitionSpecification) &&
      tableName %in% names(partitionSpecification)) {
      env$partitionBy <- partitionSpecification[[tableName]]$partition_by
      env$subPartitionBy <- partitionSpecification[[tableName]]$sub_partition_by
      env$partitionRangeSize <- partitionSpecification[[tableName]]$partition_range_size
    }
    if (!is.null(env$partitionBy) &&
      DatabaseConnector::dbms(connection) != "postgresql") {
      env$partitionBy <- NULL
      env$subPartitionBy <- NULL
      env$partitionRangeSize <- NULL
    }
    if (purgeSiteDataBeforeUploading && "database_id" %in% primaryKey) {
      type <- specifications |>
        dplyr::filter(.data$columnName == "database_id") |>
        dplyr::select("dataType") |>
        dplyr::pull()
      # Remove the existing data for the databaseId
      deleteAllRowsForDatabaseId(
        connection = connection,
        schema = schema,
        tableName = paste0(tablePrefix, tableName),
        databaseId = databaseId,
        idIsInt = type %in% c("int", "bigint")
      )

      # Set primaryKeyValuesInDb to NULL
      # to indicate that the primary key
      # value need not be checked since we've
      # purged the database data ahead of loading
      # results from the file
      env$primaryKeyValuesInDb <- NULL
    } else if (length(primaryKey) > 0) {
      sql <- "SELECT DISTINCT @primary_key FROM @schema.@table_name;"
      sql <- SqlRender::render(
        sql = sql,
        primary_key = primaryKey,
        schema = schema,
        table_name = env$tableName
      )
      primaryKeyValuesInDb <-
        DatabaseConnector::querySql(connection, sql, integer64AsNumeric = TRUE)
      colnames(primaryKeyValuesInDb) <-
        tolower(colnames(primaryKeyValuesInDb))
      env$primaryKeyValuesInDb <- primaryKeyValuesInDb
    }

    # Remove data size or types
    types <- sub(" ", "", sub("\\(.*\\)", "", specifications$dataType))

    # Convert the types to readr's col_types format
    convertType <- Vectorize(
      function(type) {
        switch(type,
          varchar = "c",
          bigint = "n",
          int = "n",
          date = "D",
          "?"
        ) # default to guess if type not matched
      }
    )

    types <- convertType(types)
    # Create a named vector of column types
    names(types) <- specifications$columnName
    colTypes <- do.call(readr::cols, as.list(types))

    readr::read_csv_chunked(
      file = file.path(resultsFolder, csvFileName),
      callback = function(chunk, pos) uploadChunk(chunk, pos, env, specifications, resultsFolder, connection, pythonConnection, runCheckAndFixCommands, forceOverWriteOfSpecifications),
      chunk_size = 1e7,
      col_types = colTypes,
      guess_max = 1e6,
      progress = FALSE
    )
  } else if (warnOnMissingTable) {
    warning(paste(csvFileName, "not found"))
  }
}

#' Upload results to the database server.
#'
#' @description
#' Requires the results data model tables have been created using following the specifications, generateSqlSchema function.
#'
#' Results files should be in the snake_case format for table headers and not camelCase
#'
#' Set the POSTGRES_PATH environmental variable to the path to the folder containing the psql executable to enable
#' bulk upload (recommended).
#' @param connection          An object of type \code{connection} as created using the
#'                            \code{\link[DatabaseConnector]{connect}} function in the
#'                            DatabaseConnector package. Can be left NULL if \code{connectionDetails}
#'                            is provided, in which case a new connection will be opened at the start
#'                            of the function, and closed when the function finishes.
#' @param connectionDetails   An object of type \code{connectionDetails} as created using the
#'                            \code{\link[DatabaseConnector]{createConnectionDetails}} function in the
#'                            DatabaseConnector package.
#' @param schema         The schema on the postgres server where the tables have been created.
#' @param resultsFolder  The path to the folder containing the results to upload.
#'                       See \code{unzipResults} for more information.
#' @param tablePrefix    String to prefix table names with - default is empty string
#' @param forceOverWriteOfSpecifications  If TRUE, specifications of the phenotypes, cohort definitions, and analysis
#'                       will be overwritten if they already exist on the database. Only use this if these specifications
#'                       have changed since the last upload.
#' @param purgeSiteDataBeforeUploading If TRUE, before inserting data for a specific databaseId all the data for
#'                       that site will be dropped. This assumes the results folder contains the full data for that
#'                       data site.
#' @param runCheckAndFixCommands If TRUE, the upload code will attempt to fix column names, data types and
#'                       duplicate rows. This parameter is kept for legacy reasons - it is strongly recommended
#'                       that you correct errors in your results where those results are assembled instead of
#'                       relying on this option to try and fix it during upload.
#' @param databaseIdentifierFile  File contained that references databaseId field (used when purgeSiteDataBeforeUploading == TRUE). You may
#'                       specify a relative path for the cdmSourceFile and the function will assume it resides in the resultsFolder.
#'                       Alternatively, you can provide a path outside of the resultsFolder for this file.
#'
#' @param purgeDataModel  This function will purge all data from the tables in the specification prior to upload.
#'                              Use with care. If interactive this will require further input.
#' @param specifications A tibble data frame object with specifications.
#' @param warnOnMissingTable Boolean, print a warning if a table file is missing.
#' @param validateSchema When TRUE (default) the upload stops if the results
#'                       schema does not match the data model, for example
#'                       because it predates a breaking table naming change.
#'                       Set FALSE only if you know the schema is correct.
#' @param partitionSpecification (optional) Partition configuration from the
#'                       schema's platforms block, keyed by table name and
#'                       holding `partition_by`, `sub_partition_by` and
#'                       `partition_range_size`. When specifications are loaded
#'                       from a YAML file this is taken from the specification
#'                       automatically. Missing PostgreSQL partitions are
#'                       created during upload.
#' @param useUploadLedger When TRUE (default) and the results folder contains a
#'                       \code{manifest.json}, uploads go through
#'                       \code{\link{ResultsUploadManager}}: files whose checksum is
#'                       already recorded as complete are skipped, and the inserted
#'                       row count is validated against the manifest. Without a
#'                       manifest the original behaviour is used unchanged.
#'
#' @export
uploadResults <- function(connection = NULL,
                          connectionDetails = NULL,
                          schema,
                          resultsFolder,
                          tablePrefix = "",
                          forceOverWriteOfSpecifications = FALSE,
                          purgeSiteDataBeforeUploading = TRUE,
                          databaseIdentifierFile = "cdm_source_info.csv",
                          runCheckAndFixCommands = FALSE,
                          warnOnMissingTable = TRUE,
                          purgeDataModel = FALSE,
                          useUploadLedger = TRUE,
                          partitionSpecification = NULL,
                          validateSchema = TRUE,
                          specifications) {
  if (is.null(connection)) {
    if (!is.null(connectionDetails)) {
      connection <- DatabaseConnector::connect(connectionDetails)
      on.exit(DatabaseConnector::disconnect(connection))
    } else {
      stop("No connection or connectionDetails provided.")
    }
  }

  if (DatabaseConnector::dbms(connection) == "sqlite" & schema != "main") {
    stop("Invalid schema for sqlite, use schema = 'main'")
  }

  # Check specifications for required columns
  assertSpecificationColumns(colnames(specifications))

  # Partitioning is declared in the schema's platforms block. When the
  # specification was loaded from a YAML file the caller can pass the parsed
  # platforms configuration so that missing partitions are created on demand.
  if (is.null(partitionSpecification) && "platformPartitions" %in% names(attributes(specifications))) {
    partitionSpecification <- attr(specifications, "platformPartitions")
  }

  # Refuse to write into a schema that does not match this data model, which
  # would otherwise silently mix old and new tables after a breaking change.
  if (isTRUE(validateSchema)) {
    validateResultsSchema(
      connection = connection,
      databaseSchema = schema,
      specifications = specifications,
      tablePrefix = tablePrefix
    )
  }

  start <- Sys.time()

  if (purgeDataModel) {
    if (rlang::is_interactive()) {
      if (!.removeDataUserCheck()) {
        return(invisible(NULL))
      }
    }

    ParallelLogger::logInfo("Removing all records for tables within specification")

    invisible(lapply(unique(specifications$tableName),
      .truncateTable,
      connection = connection,
      schema = schema,
      tablePrefix = tablePrefix
    ))
  }

  # Retrieve the databaseId from the identifier file. This is needed both for
  # purging site data and for the upload ledger, which is keyed on database_id.
  resolvedIdentifierFile <- databaseIdentifierFile
  if (!(grepl(pattern = "/", x = resolvedIdentifierFile) || grepl(pattern = "\\\\", x = resolvedIdentifierFile))) {
    resolvedIdentifierFile <- file.path(resultsFolder, resolvedIdentifierFile)
  }
  if (file.exists(resolvedIdentifierFile)) {
    database <-
      readr::read_csv(
        file = resolvedIdentifierFile,
        col_types = readr::cols()
      )
    colnames(database) <-
      SqlRender::snakeCaseToCamelCase(colnames(database))
    databaseId <- database$databaseId
  } else if (purgeSiteDataBeforeUploading) {
    stop(
      sprintf(
        "databaseIdentifierFile %s not found. This file location must be specified when purgeSiteDataBeforeUploading == TRUE",
        resolvedIdentifierFile
      )
    )
  } else {
    databaseId <- NULL
  }
  # When the results folder contains a manifest produced by the export manager
  # use the validated upload path: files are skipped if their checksum is
  # already recorded as complete, and the inserted row count is checked against
  # the manifest. Without a manifest the original primary key scan is used.
  manifestFile <- file.path(resultsFolder, "manifest.json")
  if (isTRUE(useUploadLedger) && file.exists(manifestFile)) {
    ParallelLogger::logInfo("Found manifest, using validated upload path")

    uploadManager <- ResultsUploadManager$new(
      connection = connection,
      schema = schema,
      specifications = specifications,
      tablePrefix = tablePrefix,
      databaseId = databaseId
    )

    uploadSummary <- uploadManager$upload(resultsFolder)

    failed <- uploadSummary[uploadSummary$status == "failed", , drop = FALSE]
    if (nrow(failed) > 0) {
      failureMessages <- paste0(
        failed$file, ": ", failed$error,
        collapse = "\n"
      )
      ParallelLogger::logError(
        nrow(failed), " file(s) failed to upload:\n", failureMessages
      )
      warning(
        nrow(failed), " file(s) failed to upload. See the upload ledger for details:\n",
        failureMessages,
        call. = FALSE
      )
    }

    delta <- Sys.time() - start
    writeLines(paste("Uploading data took", signif(delta, 3), attr(delta, "units")))
    return(invisible(uploadSummary))
  }

  pythonConnection <- NULL
  if (DatabaseConnector::dbms(connection) == "postgresql" && pyPgUploadEnabled()) {
    pythonConnection <- .createPyConnection(connection)
    on.exit(pythonConnection$close(), add = TRUE)
  }
  for (tableName in unique(specifications$tableName)) {
    uploadTable(
      tableName,
      connection,
      schema,
      tablePrefix,
      databaseId,
      resultsFolder,
      specifications,
      runCheckAndFixCommands,
      forceOverWriteOfSpecifications,
      purgeSiteDataBeforeUploading,
      warnOnMissingTable,
      pythonConnection = pythonConnection,
      partitionSpecification = partitionSpecification
    )

    if (!is.null(pythonConnection)) {
      pythonConnection$commit()
    }
  }

  delta <- Sys.time() - start
  writeLines(paste("Uploading data took", signif(delta, 3), attr(delta, "units")))
}


#' Delete results rows for primary key values from database server tables
#'
#' @details
#' Only PostgreSQL servers are supported.
#'
#' @param connection        DatabaseConnector connection instance
#' @param schema            The schema on the postgres server where the results table exists
#' @param tableName         Database table name
#' @param keyValues         Key values of results rows to be deleted
#'
#' @export
deleteAllRowsForPrimaryKey <-
  function(connection, schema, tableName, keyValues) {
    if (nrow(keyValues) == 0) {
      return(NULL)
    }

    refTable <- paste0("temp_", tableName, "_del")
    DatabaseConnector::insertTable(
      connection = connection,
      tableName = refTable,
      tempTable = TRUE,
      data = keyValues,
      createTable = TRUE,
      dropTableIfExists = TRUE
    )

    joinKeys <- "@table_name.@key_ref = @ref_table.@key_ref"
    joinKeys <- sapply(colnames(keyValues), function(keyRef) {
      SqlRender::render(joinKeys, key_ref = keyRef, ref_table = refTable, table_name = tableName)
    }) |>
      paste(collapse = " AND ")

    dbms <- DatabaseConnector::dbms(connection)

    if (dbms == "sqlite") {
      deleteSql <- SqlRender::render(
        "DELETE FROM @schema.@table_name
        WHERE EXISTS (
            SELECT *
            FROM @ref_table
            WHERE @join_keys
        );",
        schema = schema,
        join_keys = joinKeys,
        table_name = tableName,
        ref_table = refTable
      )
    } else if (dbms == "postgresql") {
      deleteSql <- SqlRender::render(
        "DELETE FROM @schema.@table_name
        USING @ref_table
        WHERE @join_keys",
        schema = schema,
        join_keys = joinKeys,
        table_name = tableName,
        ref_table = refTable
      )
    } else {
      # Not supported but will let user do it anyway
      deleteSql <- SqlRender::render(
        "DELETE t
        FROM @schema.@table_name
        INNER JOIN #@ref_table ON @join_keys;",
        join_keys = joinKeys,
        schema = schema,
        table_name = tableName,
        ref_table = refTable
      ) |>
        SqlRender::translate(targetDialect = dbms)
    }

    DatabaseConnector::executeSql(connection, deleteSql)
  }


#' Delete all rows for database id
#'
#' @details
#' Only PostgreSQL servers are supported.
#'
#' @param connection                                     DatabaseConnector connection instance
#' @param schema            The schema on the postgres server where the results table exists
#' @param tableName         Database table name
#' @param databaseId        Results source database identifier
#' @param idIsInt           Identified is a numeric type? If not character is used
#'
#' @export
deleteAllRowsForDatabaseId <-
  function(connection,
           schema,
           tableName,
           databaseId,
           idIsInt = TRUE) {
    sql <-
      "SELECT COUNT(*) FROM @schema.@table_name WHERE database_id IN (@database_id);"

    if (!idIsInt) {
      databaseId <- paste0("'", databaseId, "'")
    }

    sql <- SqlRender::render(
      sql = sql,
      schema = schema,
      table_name = tableName,
      database_id = databaseId
    )
    databaseIdCount <-
      DatabaseConnector::querySql(connection, sql)[, 1]
    if (databaseIdCount != 0) {
      ParallelLogger::logInfo(
        sprintf(
          "- Found %s rows in  database with database ID '%s'. Deleting all before inserting.",
          databaseIdCount,
          databaseId
        )
      )

      sql <-
        "DELETE FROM @schema.@table_name WHERE database_id IN (@database_id);"

      sql <- SqlRender::render(
        sql = sql,
        schema = schema,
        table_name = tableName,
        database_id = databaseId
      )
      DatabaseConnector::executeSql(connection,
        sql,
        progressBar = FALSE,
        reportOverallTime = FALSE
      )
    }
  }

#' Unzips a results.zip file and enforces standards required by
#' \code{uploadResults}
#'
#' @description
#' This function will unzip the zipFile to the resultsFolder and assert
#' that the file resultsDataModelSpecification.csv exists in the resultsFolder
#' to ensure that it will work with \code{uploadResults}
#'
#' @param zipFile   The location of the .zip file that holds the results to upload
#'
#' @param resultsFolder The folder to use when unzipping the .zip file. If this folder
#'                    does not exist, this function will attempt to create the folder.
#'
#' @export
unzipResults <- function(zipFile,
                         resultsFolder) {
  checkmate::assert_file_exists(zipFile)
  if (!dir.exists(resultsFolder)) {
    dir.create(path = resultsFolder, recursive = TRUE)
  }
  rlang::inform(paste0("Unzipping ", basename(zipFile), " to ", resultsFolder))
  zip::unzip(zipFile, exdir = resultsFolder)
}

#' Custom checkmate assertion for ensuring the specification columns are properly
#' specified
#'
#' @description
#' This function is used to provide a more informative message when ensuring
#' that the columns in the results data model specification are properly specified.
#' This function is then bootstrapped upon package initialization (code in
#' ResultModelManager.R) to allow for it to work with the other checkmate
#' assertions as described in: https://mllg.github.io/checkmate/articles/checkmate.html.
#' The assertion function is called assertSpecificationColumns.
#'
#' @param columnNames The name of the columns found in the results data model specification
#'
#' @return
#' Returns TRUE if all required columns are found otherwise it returns an error
#' @noRd
#' @keywords internal
checkSpecificationColumns <- function(columnNames) {
  requiredFields <- c("tableName", "columnName", "dataType", "primaryKey")
  res <- all(requiredFields %in% columnNames)
  if (!isTRUE(res)) {
    errorMessage <- paste0("The results data model specification requires the following columns: ", paste(shQuote(requiredFields), collapse = ", "), ". The following columns were found: ", paste(shQuote(columnNames), collapse = ", "))
    return(errorMessage)
  } else {
    return(TRUE)
  }
}


.yamlColDefaults <- list(
  primaryKey = "No",
  nullable = "No",
  isRequired = "Yes",
  optional = "No",
  minCellCount = "No",
  emptyIsNa = "Yes",
  references = NA_character_,
  description = NA_character_,
  tableDescription = NA_character_,
  namespacePrefix = NA_character_
)

.yamlSpecToDataFrame <- function(yamlContent) {
  if (!"namespace" %in% names(yamlContent)) {
    stop("YAML specification must contain a 'namespace' key")
  }

  rows <- list()

  for (nsName in names(yamlContent$namespace)) {
    nsDef <- yamlContent$namespace[[nsName]]

    nsPrefix <- nsDef$prefix
    if (is.null(nsPrefix)) {
      nsPrefix <- paste0(nsName, "_")
    }
    nsDescription <- nsDef$description %||% NA_character_

    if (!"tables" %in% names(nsDef)) {
      stop(sprintf("Namespace '%s' must contain a 'tables' key", nsName))
    }

    for (tableName in names(nsDef$tables)) {
      tableDef <- nsDef$tables[[tableName]]
      if (!"columns" %in% names(tableDef)) {
        stop(sprintf("Table '%s' in namespace '%s' must contain a 'columns' key", tableName, nsName))
      }

      tblDescription <- tableDef$description %||% .yamlColDefaults$tableDescription

      for (col in tableDef$columns) {
        if (is.null(col$name)) {
          stop(sprintf("Column in table '%s' (namespace '%s') must have a 'name'", tableName, nsName))
        }
        if (is.null(col$type)) {
          stop(sprintf("Column '%s' in table '%s' (namespace '%s') must have a 'type'", col$name, tableName, nsName))
        }

        colNullable <- FALSE
        if (!is.null(col$nullable)) {
          colNullable <- isTRUE(col$nullable)
        } else if (isTRUE(col$optional)) {
          colNullable <- TRUE
        } else if (isFALSE(col$required)) {
          colNullable <- TRUE
        }

        colReferences <- col$references %||% .yamlColDefaults$references

        row <- list(
          namespace = nsName,
          namespacePrefix = nsPrefix,
          tableName = tableName,
          tableDescription = tblDescription,
          columnName = col$name,
          dataType = col$type,
          primaryKey = ifelse(isTRUE(col$primary_key), "Yes", .yamlColDefaults$primaryKey),
          nullable = ifelse(colNullable, "Yes", "No"),
          isRequired = ifelse(colNullable, "No", "Yes"),
          optional = ifelse(colNullable, "Yes", "No"),
          minCellCount = ifelse(isTRUE(col$min_cell_count), "Yes", .yamlColDefaults$minCellCount),
          emptyIsNa = ifelse(isFALSE(col$empty_is_na), "No", .yamlColDefaults$emptyIsNa),
          references = colReferences,
          description = col$description %||% .yamlColDefaults$description
        )

        # Preserve any additional per-column properties so package specific
        # flags survive the round trip (e.g. CohortDiagnostics'
        # is_vocabulary_table and never_incremental). Keys are converted from
        # snake_case to camelCase to match the specification column naming.
        handledKeys <- c(
          "name", "type", "primary_key", "nullable", "optional", "required",
          "min_cell_count", "empty_is_na", "references", "description"
        )
        extraKeys <- setdiff(names(col), handledKeys)
        for (key in extraKeys) {
          value <- col[[key]]
          if (is.null(value) || length(value) != 1) next
          row[[SqlRender::snakeCaseToCamelCase(key)]] <- as.character(value)
        }

        rows[[length(rows) + 1]] <- row
      }
    }
  }

  spec <- dplyr::bind_rows(rows)
  return(spec)
}

#' Extract partition configuration from a platforms block
#' @description
#' Flattens `platforms.<dbms>.namespace.<ns>.tables.<table>` into a named list
#' keyed on table name, holding `partition_by` and `sub_partition_by`.
#' @keywords internal
#' @noRd
.platformPartitions <- function(platforms, specification) {
  if (is.null(platforms) || length(platforms) == 0) {
    return(NULL)
  }

  # Namespaces present in the specification
  namespaces <- unique(specification$namespace)
  namespaces <- namespaces[!is.na(namespaces)]

  partitions <- list()
  for (platformName in names(platforms)) {
    nsList <- platforms[[platformName]]$namespace
    if (is.null(nsList)) next
    for (nsName in names(nsList)) {
      if (!nsName %in% namespaces) next
      tables <- nsList[[nsName]]$tables
      if (is.null(tables)) next
      for (tableName in names(tables)) {
        spec <- tables[[tableName]]
        if (is.null(spec$partition_by)) next
        partitions[[tableName]] <- list(
          platform = platformName,
          namespace = nsName,
          partition_by = spec$partition_by,
          sub_partition_by = spec$sub_partition_by,
          partition_range_size = spec$partition_range_size
        )
      }
    }
  }

  if (length(partitions) == 0) {
    return(NULL)
  }
  return(partitions)
}

#' Load results data model from YAML file
#'
#' @description
#' Load a YAML results data model specification file. Returns a list containing
#' the flattened specification data frame and optional platform-specific configuration.
#'
#' Each HADES package should ship its own \code{resultsDataModelSpecification.yaml} in
#' its \code{inst/settings/} directory. A package's YAML defines only the tables
#' produced by that package.
#'
#' Combining multiple YAML specifications (e.g. from different packages) into a
#' unified HADES results schema is the responsibility of a higher-level
#' orchestrator such as Strategus or a future \code{OhdsiResultsManager} package.
#' This package provides per-spec loading only, to avoid circular dependencies
#' between packages that share no direct relationship at install time.
#'
#' @param filePath Path to a valid YAML file
#' @return A list with elements:
#'   \item{specification}{A tibble data frame with columns: namespace, namespacePrefix,
#'     tableName, tableDescription, columnName, dataType, primaryKey, nullable,
#'     isRequired, optional, minCellCount, emptyIsNa, references, description}
#'   \item{platforms}{Platform-specific configuration (postgresql, sql_server, duckdb, sqlite) or NULL}
#'
#' @export
loadResultsDataModelFromYaml <- function(filePath) {
  checkmate::assertFileExists(filePath)
  yamlContent <- yaml::read_yaml(filePath)
  spec <- .yamlSpecToDataFrame(yamlContent)
  assertSpecificationColumns(colnames(spec))

  platforms <- yamlContent$platforms %||% NULL

  list(
    specification = spec,
    platforms = platforms
  )
}


#' Get specifications from a given file path
#' @param filePath path to a valid csv or yaml file
#' @return
#' A tibble data frame object with specifications
#'
#' @export
loadResultsDataModelSpecifications <- function(filePath) {
  checkmate::assertFileExists(filePath)
  if (grepl("\\.ya?ml$", filePath, ignore.case = TRUE)) {
    result <- loadResultsDataModelFromYaml(filePath)
    spec <- result$specification
    # Carry the platform partition configuration with the specification so
    # uploadResults can create missing partitions without further arguments.
    partitions <- .platformPartitions(result$platforms, spec)
    attr(spec, "platformPartitions") <- partitions
    return(spec)
  }
  warning(
    "CSV-based results data model specifications are deprecated. ",
    "Use the namespaced YAML format instead. ",
    "See vignette('UploadFunctionality') and the csvToYaml() function to migrate.",
    call. = FALSE
  )
  spec <- readr::read_csv(file = filePath, col_types = readr::cols())
  colnames(spec) <- SqlRender::snakeCaseToCamelCase(colnames(spec))
  assertSpecificationColumns(colnames(spec))
  return(spec)
}

#' Convert a CSV specification to YAML format
#'
#' @description
#' Reads a CSV results data model specification file and writes the equivalent
#' YAML file. This is a migration helper to transition from the legacy CSV format
#' to the namespaced YAML format.
#'
#' @param csvFilepath    Path to the CSV specification file
#' @param yamlOutputPath Path to write the YAML output file
#' @param namespace      Namespace name to use for all tables in the output.
#'                       Defaults to "default".
#' @param overwrite      Boolean - overwrite existing output file?
#'
#' @return Invisibly returns the YAML content as a string
#' @export
csvToYaml <- function(csvFilepath,
                      yamlOutputPath,
                      namespace = "default",
                      overwrite = FALSE) {
  checkmate::assertFileExists(csvFilepath)
  checkmate::assertString(namespace, min.chars = 1)

  if (file.exists(yamlOutputPath) && !overwrite) {
    stop("Output file ", yamlOutputPath, " already exists. Set overwrite = TRUE to continue")
  }

  # csvToYaml is the intended entry point for CSV input, so suppress the
  # deprecation warning emitted by loadResultsDataModelSpecifications().
  spec <- suppressWarnings(loadResultsDataModelSpecifications(csvFilepath))

  tables <- list()
  for (tbl in unique(spec$tableName)) {
    tblSpec <- spec[spec$tableName == tbl, ]
    columns <- list()
    for (i in seq_len(nrow(tblSpec))) {
      col <- list(
        name = tblSpec$columnName[i],
        type = tblSpec$dataType[i]
      )

      pk <- tolower(tblSpec$primaryKey[i])
      if (pk == "yes") {
        col$primary_key <- TRUE
      } else {
        col$primary_key <- FALSE
      }

      colNullable <- FALSE
      if ("optional" %in% colnames(tblSpec)) {
        opt <- tolower(tblSpec$optional[i])
        if (opt == "yes") {
          colNullable <- TRUE
        }
      }
      if ("isRequired" %in% colnames(tblSpec)) {
        req <- tolower(tblSpec$isRequired[i])
        if (req == "no") {
          colNullable <- TRUE
        }
      }
      if (colNullable) {
        col$nullable <- TRUE
      } else {
        col$nullable <- FALSE
      }

      if ("minCellCount" %in% colnames(tblSpec)) {
        mcc <- tolower(tblSpec$minCellCount[i])
        if (mcc == "yes") {
          col$min_cell_count <- TRUE
        } else {
          col$min_cell_count <- FALSE
        }
      }

      if ("emptyIsNa" %in% colnames(tblSpec)) {
        ein <- tolower(tblSpec$emptyIsNa[i])
        if (ein == "no") {
          col$empty_is_na <- FALSE
        } else {
          col$empty_is_na <- TRUE
        }
      }

      if ("description" %in% colnames(tblSpec) && !is.na(tblSpec$description[i])) {
        col$description <- tblSpec$description[i]
      }

      # Preserve any additional columns from the CSV that are not explicitly
      # modelled above. This keeps package-specific fields (e.g. CohortDiagnostics'
      # is_vocabulary_table, never_incremental) from being silently dropped, and
      # future-proofs the migration against new specification columns. Keys are
      # normalized to snake_case to match the YAML convention used elsewhere.
      mappedCols <- c(
        "tableName", "columnName", "dataType", "primaryKey", "optional",
        "isRequired", "minCellCount", "emptyIsNa", "description"
      )
      extraCols <- setdiff(colnames(tblSpec), mappedCols)
      for (ec in extraCols) {
        val <- tblSpec[[ec]][i]
        if (length(val) == 1 && !is.na(val)) {
          snakeKey <- gsub("([a-z0-9])([A-Z])", "\\1_\\2", ec)
          snakeKey <- tolower(snakeKey)
          col[[snakeKey]] <- val
        }
      }

      columns[[i]] <- col
    }

    tables[[tbl]] <- list(columns = columns)
  }

  nsConfig <- list(tables = tables)
  nsConfig$prefix <- paste0(namespace, "_")

  yamlContent <- list(
    version = "1.0",
    namespace = list()
  )
  yamlContent$namespace[[namespace]] <- nsConfig

  yamlStr <- yaml::as.yaml(yamlContent, indent.mapping.sequence = TRUE)

  writeLines(yamlStr, yamlOutputPath)

  invisible(yamlStr)
}


#' This helper function will convert the data in the
#' primary key values in the `chunk` which is read from
#' the csv file to the format of the primary key data
#' retrieved from the database (`pkValuesInDb`). The assumption made
#' by this function is that the `pkValuesInDb` reflect the proper data
#' types while `chunk` is the best guess from the readr
#' package. In the future, if we adopt strongly-types data.frames
#' this will no longer be necessary.
#'
#' Another assumption of this function is that we're only attempting to
#' recast to a character data type and not try to handle different type
#' conversions.
#' @noRd
formatChunk <- function(pkValuesInDb, chunk) {
  for (columnName in names(pkValuesInDb)) {
    if (inherits(pkValuesInDb[[columnName]], "integer")) {
      pkValuesInDb[[columnName]] <- as.numeric(pkValuesInDb[[columnName]])
    }

    if (inherits(chunk[[columnName]], "integer")) {
      chunk[[columnName]] <- as.numeric(chunk[[columnName]])
    }


    if (class(pkValuesInDb[[columnName]]) != class(chunk[[columnName]])) {
      if (inherits(pkValuesInDb[[columnName]], "character")) {
        chunk <- chunk |> dplyr::mutate_at(columnName, as.character)
      } else {
        errorMsg <- paste0(
          columnName,
          " is of type ",
          class(pkValuesInDb[[columnName]]),
          " which cannot be converted between data frames pkValuesInDb and chunk"
        )
        stop(errorMsg)
      }
    }
  }

  return(chunk)
}
