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

test_that("csvToYaml preserves package-specific columns not modelled explicitly", {
  csv <- tempfile(fileext = ".csv")
  yamlOut <- tempfile(fileext = ".yaml")
  on.exit(unlink(c(csv, yamlOut)))

  writeLines(
    paste(
      "table_name,column_name,data_type,is_required,primary_key,optional,empty_is_na,min_cell_count,is_vocabulary_table,never_incremental,description",
      "cohort,cohort_definition_id,bigint,Yes,Yes,No,Yes,No,No,No,Cohort definition id",
      "cohort,covariate_id,bigint,Yes,No,No,Yes,No,No,No,Covariate id",
      sep = "\n"
    ),
    csv
  )

  csvToYaml(csvFilepath = csv, yamlOutputPath = yamlOut, namespace = "cd")

  yamlContent <- yaml::read_yaml(yamlOut)
  columns <- yamlContent$namespace$cd$tables$cohort$columns

  # The modelled columns round-trip correctly
  first <- columns[[1]]
  expect_equal(first$name, "cohort_definition_id")
  expect_true(isTRUE(first$primary_key))

  # The package-specific column is preserved (snake_cased), not dropped.
  # The CSV value is passed through verbatim, so it remains the literal
  # "No" rather than being coerced to a logical.
  expect_true("is_vocabulary_table" %in% names(first))
  expect_equal(as.character(first$is_vocabulary_table), "No")

  second <- columns[[2]]
  expect_true("never_incremental" %in% names(second))
  expect_equal(as.character(second$never_incremental), "No")
})

test_that("csvToYaml writes primary_key FALSE explicitly for non-key columns", {
  csv <- tempfile(fileext = ".csv")
  yamlOut <- tempfile(fileext = ".yaml")
  on.exit(unlink(c(csv, yamlOut)))

  writeLines(
    paste(
      "table_name,column_name,data_type,is_required,primary_key",
      "tbl,id,bigint,Yes,Yes",
      "tbl,val,varchar,Yes,No",
      sep = "\n"
    ),
    csv
  )

  csvToYaml(csvFilepath = csv, yamlOutputPath = yamlOut, namespace = "test")

  yamlContent <- yaml::read_yaml(yamlOut)
  columns <- yamlContent$namespace$test$tables$tbl$columns
  expect_true(isTRUE(columns[[1]]$primary_key))
  expect_true(isFALSE(columns[[2]]$primary_key))
})

test_that("yaml round trip preserves package specific column properties", {
  csv <- tempfile(fileext = ".csv")
  yamlOut <- tempfile(fileext = ".yaml")
  on.exit(unlink(c(csv, yamlOut)))

  writeLines(
    paste(
      "table_name,column_name,data_type,is_required,primary_key,is_vocabulary_table,never_incremental",
      "concept,concept_id,bigint,Yes,Yes,Yes,No",
      "concept,concept_name,varchar,Yes,No,Yes,No",
      "cohort,cohort_id,bigint,Yes,Yes,No,Yes",
      sep = "\n"
    ),
    csv
  )

  suppressWarnings(csvToYaml(csvFilepath = csv, yamlOutputPath = yamlOut, namespace = "cd"))
  spec <- suppressWarnings(loadResultsDataModelSpecifications(yamlOut))

  expect_true("isVocabularyTable" %in% colnames(spec))
  expect_true("neverIncremental" %in% colnames(spec))
  expect_equal(nrow(spec), 3)

  vocabTables <- unique(spec$tableName[tolower(spec$isVocabularyTable) == "yes"])
  expect_equal(vocabTables, "concept")

  neverTables <- unique(spec$tableName[tolower(spec$neverIncremental) == "yes"])
  expect_equal(neverTables, "cohort")
})
