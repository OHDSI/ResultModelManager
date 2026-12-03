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

test_that("parsePartitionDefinition handles LIST and RANGE", {
  listDef <- parsePartitionDefinition("LIST (database_id)")
  expect_equal(listDef$strategy, "LIST")
  expect_equal(listDef$columns, "database_id")

  rangeDef <- parsePartitionDefinition("RANGE (analysis_id)")
  expect_equal(rangeDef$strategy, "RANGE")
  expect_equal(rangeDef$columns, "analysis_id")

  multiDef <- parsePartitionDefinition("LIST (database_id, source_id)")
  expect_equal(multiDef$columns, c("database_id", "source_id"))
})

test_that("parsePartitionDefinition rejects unsupported strategies", {
  expect_error(parsePartitionDefinition("HASH (id)"), "Unsupported partition strategy")
})

test_that(".partitionNameValue produces safe identifiers", {
  expect_equal(.partitionNameValue("database_id"), "database_id")
  expect_equal(.partitionNameValue("SYNPUF1"), "SYNPUF1")
  expect_equal(.partitionNameValue(123), "v123")
  expect_equal(.partitionNameValue("a-b c"), "a_b_c")
})

test_that(".partitionQuote escapes values correctly", {
  expect_equal(.partitionQuote(42), "42")
  expect_equal(.partitionQuote("abc"), "'abc'")
  expect_equal(.partitionQuote("O'Brien"), "'O''Brien'")
})

test_that("partition config is attached when loading a yaml specification", {
  yamlFile <- tempfile(fileext = ".yaml")
  on.exit(unlink(yamlFile))

  writeLines(c(
    "version: \"1.0\"",
    "namespace:",
    "  part:",
    "    prefix: \"\"",
    "    tables:",
    "      part_tbl:",
    "        columns:",
    "          - name: database_id",
    "            type: varchar",
    "            primary_key: true",
    "          - name: analysis_id",
    "            type: bigint",
    "            primary_key: true",
    "          - name: val",
    "            type: float",
    "            nullable: true",
    "platforms:",
    "  postgresql:",
    "    namespace:",
    "      part:",
    "        tables:",
    "          part_tbl:",
    "            partition_by: LIST (database_id)",
    "            sub_partition_by: LIST (analysis_id)"
  ), yamlFile)

  spec <- loadResultsDataModelSpecifications(yamlFile)
  partitions <- attr(spec, "platformPartitions")

  expect_true(!is.null(partitions))
  expect_true("part_tbl" %in% names(partitions))
  expect_equal(partitions$part_tbl$partition_by, "LIST (database_id)")
  expect_equal(partitions$part_tbl$sub_partition_by, "LIST (analysis_id)")
})

test_that("generateSqlSchema emits LIST partitioning with sub-partitions", {
  yamlFile <- tempfile(fileext = ".yaml")
  on.exit(unlink(yamlFile))

  writeLines(c(
    "version: \"1.0\"",
    "namespace:",
    "  part:",
    "    prefix: \"\"",
    "    tables:",
    "      part_tbl:",
    "        columns:",
    "          - name: database_id",
    "            type: varchar",
    "            primary_key: true",
    "          - name: analysis_id",
    "            type: bigint",
    "            primary_key: true",
    "platforms:",
    "  postgresql:",
    "    namespace:",
    "      part:",
    "        tables:",
    "          part_tbl:",
    "            partition_by: LIST (database_id)",
    "            sub_partition_by: LIST (analysis_id)"
  ), yamlFile)

  sql <- generateSqlSchema(csvFilepath = yamlFile, platform = "postgresql")
  expect_true(grepl("PARTITION BY LIST (database_id)", sql, fixed = TRUE))
  # PostgreSQL only allows one PARTITION BY per CREATE TABLE. The second level
  # is applied when each level one partition is created, not on the parent.
  expect_equal(length(gregexpr("PARTITION BY", sql)[[1]]), 1)
})

test_that("generateSqlSchema rejects a partition key that is not in the primary key", {
  yamlFile <- tempfile(fileext = ".yaml")
  on.exit(unlink(yamlFile))

  writeLines(c(
    "version: \"1.0\"",
    "namespace:",
    "  part:",
    "    prefix: \"\"",
    "    tables:",
    "      bad_tbl:",
    "        columns:",
    "          - name: id",
    "            type: bigint",
    "            primary_key: true",
    "          - name: source_id",
    "            type: int",
    "platforms:",
    "  postgresql:",
    "    namespace:",
    "      part:",
    "        tables:",
    "          bad_tbl:",
    "            partition_by: LIST (source_id)"
  ), yamlFile)

  expect_error(
    generateSqlSchema(csvFilepath = yamlFile, platform = "postgresql"),
    "partition key to be part of the primary key"
  )
})

test_that("ensurePartitionsForChunk is a no-op on non-postgres platforms", {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))

  created <- ensurePartitionsForChunk(
    connection = connection,
    schema = "main",
    tableName = "some_table",
    partitionBy = "LIST (database_id)",
    chunk = data.frame(database_id = c("a", "b"), stringsAsFactors = FALSE)
  )
  expect_equal(length(created), 0)
})

test_that("ensurePartitionsForChunk ignores tables with no partition definition", {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))

  created <- ensurePartitionsForChunk(
    connection = connection,
    schema = "main",
    tableName = "some_table",
    partitionBy = NULL,
    chunk = data.frame(database_id = "a", stringsAsFactors = FALSE)
  )
  expect_equal(length(created), 0)
})

# RANGE partition creation itself is PostgreSQL only, and the chunk handler
# returns early on other platforms, so it is exercised against PostgreSQL in
# CI rather than here. The bucketing maths is covered below.

test_that(".partitionRangeBucket buckets values correctly", {
  expect_equal(.partitionRangeBucket(50, 100)$from, 0)
  expect_equal(.partitionRangeBucket(50, 100)$to, 100)

  expect_equal(.partitionRangeBucket(150, 100)$from, 100)
  expect_equal(.partitionRangeBucket(250, 100)$from, 200)
  expect_equal(.partitionRangeBucket(99, 100)$from, 0)
  expect_equal(.partitionRangeBucket(100, 100)$from, 100)

  # negative values bucket downwards
  expect_equal(.partitionRangeBucket(-5, 100)$from, -100)

  # unusable inputs return NULL rather than creating nonsense partitions
  expect_null(.partitionRangeBucket("abc", 100))
  expect_null(.partitionRangeBucket(5, 0))
  expect_null(.partitionRangeBucket(5, NA))
})

test_that("range size is carried through the yaml partition config", {
  yamlFile <- tempfile(fileext = ".yaml")
  on.exit(unlink(yamlFile))

  writeLines(c(
    "version: \"1.0\"",
    "namespace:",
    "  part:",
    "    prefix: \"\"",
    "    tables:",
    "      rng_tbl:",
    "        columns:",
    "          - name: analysis_id",
    "            type: bigint",
    "            primary_key: true",
    "platforms:",
    "  postgresql:",
    "    namespace:",
    "      part:",
    "        tables:",
    "          rng_tbl:",
    "            partition_by: RANGE (analysis_id)",
    "            partition_range_size: 100"
  ), yamlFile)

  spec <- loadResultsDataModelSpecifications(yamlFile)
  partitions <- attr(spec, "platformPartitions")
  expect_equal(partitions$rng_tbl$partition_by, "RANGE (analysis_id)")
  expect_equal(partitions$rng_tbl$partition_range_size, 100)
})

test_that(".partitionTableName builds consistent names", {
  expect_equal(
    .partitionTableName("scc_result", "database_id", "SYNPUF1"),
    "scc_result_p_database_id_SYNPUF1"
  )
})
