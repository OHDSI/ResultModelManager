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

#' Build a partition table name
#' @keywords internal
#' @noRd
.partitionTableName <- function(tableName, column, value) {
  paste0(tableName, "_p_", .partitionNameValue(column), "_", .partitionNameValue(value))
}

#' Compute a RANGE partition bucket for a value
#' @description
#' RANGE partitions need boundaries rather than single values. The bucket for a
#' value is \code{floor(value / rangeSize) * rangeSize}, so 250 with a range
#' size of 100 falls in the bucket [200, 300).
#' @param value     Value to place
#' @param rangeSize Width of each partition
#' @return list(from, to) or NULL when the value cannot be bucketed
#' @keywords internal
#' @noRd
.partitionRangeBucket <- function(value, rangeSize) {
  if (!is.numeric(rangeSize) || length(rangeSize) != 1 || is.na(rangeSize) || rangeSize <= 0) {
    return(NULL)
  }
  numericValue <- suppressWarnings(as.numeric(value))
  if (is.na(numericValue)) {
    return(NULL)
  }
  from <- floor(numericValue / rangeSize) * rangeSize
  return(list(from = from, to = from + rangeSize))
}

#' Sanitise a value for use in a partition table name
#' @keywords internal
#' @noRd
.partitionNameValue <- function(value) {
  name <- gsub("[^A-Za-z0-9_]", "_", as.character(value))
  # Table names cannot start with a digit
  if (grepl("^[0-9]", name)) {
    name <- paste0("v", name)
  }
  return(name)
}

#' Quote a value for use in a partition bound
#' @keywords internal
#' @noRd
.partitionQuote <- function(value) {
  if (is.numeric(value)) {
    return(as.character(value))
  }
  paste0("'", gsub("'", "''", as.character(value)), "'")
}

#' Parse a partition definition such as "LIST (database_id)"
#' @description
#' Returns a list with the strategy and the partition key column names.
#' @param partitionBy Partition definition string from the YAML schema
#' @return list(strategy, columns)
#' @keywords internal
#' @noRd
parsePartitionDefinition <- function(partitionBy) {
  checkmate::assertString(partitionBy)
  strategy <- toupper(trimws(sub("\\s*\\(.*$", "", partitionBy)))
  if (!strategy %in% c("RANGE", "LIST")) {
    stop(
      "Unsupported partition strategy '", strategy,
      "'. Only RANGE and LIST partitioning support automatic partition creation."
    )
  }
  columns <- .partitionColumns(partitionBy)
  if (length(columns) == 0) {
    stop("Could not determine the partition columns from '", partitionBy, "'")
  }
  return(list(strategy = strategy, columns = columns))
}

#' Determine whether a table is partitioned
#' @description
#' Asks PostgreSQL whether the table is a partitioned parent.
#' @param connection  DatabaseConnector connection
#' @param schema      Schema of the table
#' @param tableName   Table name
#' @return list(isPartitioned, partitionKey or NULL)
#' @keywords internal
#' @noRd
.getTablePartitionInfo <- function(connection, schema, tableName) {
  sql <- SqlRender::render(
    "SELECT c.relkind, pg_get_partkeydef(c.oid) AS partkey
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = '@schema'
        AND c.relname = '@table_name';",
    schema = schema,
    table_name = tableName
  )
  info <- DatabaseConnector::querySql(connection, sql)

  if (nrow(info) == 0) {
    return(list(isPartitioned = FALSE, partitionKey = NULL))
  }

  # relkind 'p' is a partitioned table
  isPartitioned <- identical(as.character(info$RELKIND[1]), "p")
  partitionKey <- if (isPartitioned) info$PARTKEY[1] else NULL

  return(list(isPartitioned = isPartitioned, partitionKey = partitionKey))
}

#' Ensure a partition exists for a value
#' @description
#' Creates a partition of \code{tableName} for the given LIST key value if one
#' does not already exist. Partition names are derived from the parent table
#' name and the value, so repeated uploads are safe.
#'
#' @param connection      DatabaseConnector connection
#' @param schema          Schema
#' @param tableName       Partitioned parent table
#' @param column          Partition key column
#' @param value           Partition key value
#' @param subPartitionBy  (optional) second level partition definition
#' @param subPartitionValues (optional) values for the second level
#' @param rangeFrom  (RANGE only) inclusive lower bound of the partition
#' @param rangeTo    (RANGE only) exclusive upper bound of the partition
#' @return TRUE if a partition was created, FALSE if it already existed
#' @export
ensurePartition <- function(connection,
                            schema,
                            tableName,
                            column,
                            value,
                            subPartitionBy = NULL,
                            subPartitionValues = NULL,
                            rangeFrom = NULL,
                            rangeTo = NULL) {
  checkmate::assertTRUE(DatabaseConnector::dbIsValid(connection))
  checkmate::assertString(schema)
  checkmate::assertString(tableName)
  checkmate::assertString(column)

  if (DatabaseConnector::dbms(connection) != "postgresql") {
    stop("Automatic partition creation is only supported on PostgreSQL")
  }

  isRange <- !is.null(rangeFrom) && !is.null(rangeTo)

  if (isRange) {
    partitionName <- .partitionTableName(tableName, column, paste0(rangeFrom, "_", rangeTo))
    boundSql <- paste0("FOR VALUES FROM (", .partitionQuote(rangeFrom),
                       ") TO (", .partitionQuote(rangeTo), ")")
    boundLabel <- paste0("[", rangeFrom, ", ", rangeTo, ")")
  } else {
    partitionName <- .partitionTableName(tableName, column, value)
    boundSql <- paste0("FOR VALUES IN (", .partitionQuote(value), ")")
    boundLabel <- as.character(value)
  }

  exists <- DatabaseConnector::existsTable(
    connection = connection,
    databaseSchema = schema,
    tableName = partitionName
  )
  if (exists) {
    return(invisible(FALSE))
  }

  subPartitionSql <- ""
  if (!is.null(subPartitionBy)) {
    subPartitionSql <- paste0(" PARTITION BY ", subPartitionBy)
  }

  sql <- SqlRender::render(
    "CREATE TABLE @schema.@partition_name PARTITION OF @schema.@table_name @bounds@sub_partition;",
    schema = schema,
    partition_name = partitionName,
    table_name = tableName,
    bounds = boundSql,
    sub_partition = subPartitionSql
  )

  ParallelLogger::logInfo(
    "Creating partition ", partitionName, " for ", column, " ", boundLabel
  )
  DatabaseConnector::executeSql(
    connection = connection,
    sql = sql,
    progressBar = FALSE,
    reportOverallTime = FALSE
  )

  return(invisible(TRUE))
}

#' Ensure partitions exist for all values in a data chunk
#' @description
#' Called before inserting a chunk of rows into a partitioned table. Creates any
#' missing partitions so that the insert cannot fail with
#' "no partition of relation found for row".
#'
#' @param connection      DatabaseConnector connection
#' @param schema          Schema
#' @param tableName       Partitioned parent table
#' @param partitionBy     Partition definition from the schema (e.g. "LIST (database_id)")
#' @param subPartitionBy  (optional) second level partition definition
#' @param chunk           data.frame about to be inserted
#' @param partitionRangeSize Width of each RANGE partition. Required for RANGE
#'                           partitioning, ignored for LIST.
#' @return Invisibly, a character vector of partitions that were created
#' @export
ensurePartitionsForChunk <- function(connection,
                                     schema,
                                     tableName,
                                     partitionBy,
                                     subPartitionBy = NULL,
                                     chunk,
                                     partitionRangeSize = NULL) {
  checkmate::assertDataFrame(chunk)
  if (is.null(partitionBy)) {
    return(invisible(character(0)))
  }

  if (DatabaseConnector::dbms(connection) != "postgresql") {
    return(invisible(character(0)))
  }

  definition <- parsePartitionDefinition(partitionBy)
  columns <- tolower(definition$columns)

  if (length(columns) != 1) {
    return(invisible(character(0)))
  }

  column <- columns[1]
  if (!column %in% tolower(colnames(chunk))) {
    return(invisible(character(0)))
  }

  chunkColumn <- colnames(chunk)[tolower(colnames(chunk)) == column][1]
  values <- unique(chunk[[chunkColumn]])
  values <- values[!is.na(values)]

  # RANGE partitions are bucketed by a fixed width. LIST partitions are
  # created per distinct value.
  isRange <- identical(definition$strategy, "RANGE")
  if (isRange && is.null(partitionRangeSize)) {
    warning(
      "Table ", tableName, " is partitioned by RANGE but no partition_range_size ",
      "was supplied in the schema. Missing partitions will not be created ",
      "automatically and inserts may fail.",
      call. = FALSE
    )
    return(invisible(character(0)))
  }

  # Work out the second level columns once
  subColumn <- NULL
  if (!is.null(subPartitionBy)) {
    subDefinition <- parsePartitionDefinition(subPartitionBy)
    subColumns <- tolower(subDefinition$columns)
    if (length(subColumns) == 1 && subColumns[1] %in% tolower(colnames(chunk))) {
      subColumn <- colnames(chunk)[tolower(colnames(chunk)) == subColumns[1]][1]
    }
  }

  created <- character(0)
  for (value in values) {
    rangeFrom <- NULL
    rangeTo <- NULL
    if (isRange) {
      bucket <- .partitionRangeBucket(value, partitionRangeSize)
      if (is.null(bucket)) {
        next
      }
      rangeFrom <- bucket$from
      rangeTo <- bucket$to
    }

    # Create the first level partition. When there is a second level this
    # partition is itself a partitioned table, so it is created with its own
    # PARTITION BY.
    wasCreated <- ensurePartition(
      connection = connection,
      schema = schema,
      tableName = tableName,
      column = column,
      value = value,
      subPartitionBy = if (!is.null(subColumn)) subPartitionBy else NULL,
      rangeFrom = rangeFrom,
      rangeTo = rangeTo
    )

    parentName <- if (isRange) {
      .partitionTableName(tableName, column, paste0(rangeFrom, "_", rangeTo))
    } else {
      .partitionTableName(tableName, column, value)
    }

    if (isTRUE(wasCreated)) {
      created <- c(created, parentName)
    }

    # Create the second level partitions using only the rows belonging to
    # this first level partition.
    if (!is.null(subColumn)) {
      inPartition <- if (isRange) {
        chunkNumeric <- suppressWarnings(as.numeric(chunk[[chunkColumn]]))
        !is.na(chunkNumeric) & chunkNumeric >= rangeFrom & chunkNumeric < rangeTo
      } else {
        chunk[[chunkColumn]] == value
      }
      subValues <- unique(chunk[[subColumn]][inPartition])
      subValues <- subValues[!is.na(subValues)]

      for (subValue in subValues) {
        ensurePartition(
          connection = connection,
          schema = schema,
          tableName = parentName,
          column = subColumns[1],
          value = subValue
        )
      }
    }
  }

  return(invisible(created))
}
