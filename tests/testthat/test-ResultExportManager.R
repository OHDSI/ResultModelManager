test_that("Test result export manager methods", {
  skip_on_cran()
  # Create a dummy table specification and set the export directory
  table_spec <- dplyr::tibble(
    tableName = c("table1", "table1"),
    columnName = c("col1", "col2"),
    primaryKey = c("yes", "no"),
    optional = c("no", "yes"),
    dataType = c("int", "varchar")
  )
  export_dir <- tempfile()
  on.exit(unlink(export_dir, recursive = TRUE, force = TRUE))

  # Initialize the ResultExportManager
  exportManager <- createResultExportManager(tableSpecification = table_spec, exportDir = export_dir)

  # Test that the properties are set correctly
  expect_equal(exportManager$getTableSpec("table1"), table_spec)
  expect_equal(exportManager$exportDir, export_dir)

  expect_false(exportManager$checkPrimaryKeys(data.frame(col1 = NA, col2 = "foo"), "table1"))
  expect_false(exportManager$checkPrimaryKeys(data.frame(col1 = c(1, 2, 1), col2 = "foo"), "table1"))

  checkmate::expect_list(exportManager$getManifestList())
  exportManager$writeManifest()
  checkmate::expect_file_exists(file.path(export_dir, "manifest.json"))
})

# Test exporting a data frame
test_that("exportDataFrame method exports data frame correctly", {
  skip_on_cran()
  skip_if(.Platform$OS.type == "unix" && Sys.info()["sysname"] == "Darwin", "skipping on osx")
  # Create a dummy data frame
  df <- dplyr::tibble(
    col1 = c(1, 2, 3),
    col2 = c("A", "B", "C")
  )

  # Create a dummy table specification and set the export directory
  table_spec <- dplyr::tibble(
    tableName = "table1",
    columnName = c("col1", "col2"),
    primaryKey = c("yes", "no"),
    optional = c("no", "no"),
    dataType = c("int", "varchar"),
    minCellCount = c("No", "No")
  )
  export_dir <- tempfile()
  on.exit(unlink(export_dir, recursive = TRUE, force = TRUE))
  # Initialize the ResultExportManager
  exportManager <- createResultExportManager(tableSpecification = table_spec, exportDir = export_dir)

  # Export the data frame
  exportManager$exportDataFrame(df, "table1")

  # Check that the file is created and contains the correct data
  output_file <- file.path(export_dir, "table1.csv")
  expect_true(file.exists(output_file))
  dfR <- readr::read_csv(output_file, , show_col_types = FALSE)
  expect_equal(dfR, df)

  df2 <- dplyr::tibble(
    col1 = c(4, 5, 6),
    col2 = c("D", "E", "F")
  )

  exportManager$exportDataFrame(df2, "table1", append = TRUE)

  dfR <- readr::read_csv(output_file, show_col_types = FALSE)

  expect_equal(dfR, rbind(df, df2))
  expect_error(exportManager$exportDataFrame(df2, "table999", append = TRUE))
  exportManager$writeManifest()
  checkmate::expect_file_exists(file.path(export_dir, "manifest.json"))
})


testDbExport <- function(connectionDetails, schema, n = 100) {
  ch <- ConnectionHandler$new(connectionDetails)
  on.exit(ch$closeConnection())
  # 1 million random rows

  table_spec <- dplyr::tibble(
    tableName = "big_table",
    columnName = c("row_id", "value", "p_count"),
    primaryKey = c("yes", "no", "no"),
    optional = c("no", "no", "no"),
    dataType = c("int", "float", "int"),
    minCellCount = c("No", "No", "yes")
  )

  bigData <- data.frame(row_id = 1:n, value = stats::runif(n), p_count = 3)
  conn <- ch$getConnection()
  DatabaseConnector::insertTable(conn, data = bigData, tableName = "big_table", databaseSchema = schema)

  exportDir <- tempfile()
  on.exit(unlink(exportDir, recursive = TRUE, force = TRUE))

  exportManager <- createResultExportManager(tableSpecification = table_spec, exportDir = exportDir, minCellCount = 5)

  transformFunc <- function(rows, pos, test) {
    checkmate::expect_data_frame(rows)
    checkmate::expect_integerish(pos)
    expect_equal(test, 1234)
    return(rows)
  }

  transformFuncArgs <- list(test = 1234)
  exportManager$exportQuery(
    connection = conn,
    sql = "SELECT * FROM @schema.big_table",
    exportTableName = "big_table",
    schema = schema,
    transformFunction = transformFunc,
    transformFunctionArgs = transformFuncArgs
  )

  # Test min cell count
  output_file <- file.path(exportDir, "big_table.csv")
  result <- readr::read_csv(output_file, show_col_types = FALSE)
  expect_true(all(result$p_count == -5))
}

test_that("export via sql", {
  skip_on_cran()
  testDbC <- DatabaseConnector::createConnectionDetails(dbms = "sqlite", server = ":memory:")
  testDbExport(testDbC, schema = "main", n = 1e5)
})


test_that("export from postgres", {
  skip_if_results_db_not_available()
  testDbExport(testDatabaseConnectionDetails, schema = testSchema)
})

test_that(".countCsvDataRows counts data rows ignoring embedded newlines", {
  file <- tempfile(fileext = ".csv")
  on.exit(unlink(file))

  # The JSON field on row 2 contains an embedded newline. A line count would
  # report 4 rows; the parser-aware count must report 3.
  data <- data.frame(
    id = 1:3,
    json = c("{\"a\": 1}", "{\"b\":\n2}", "plain"),
    stringsAsFactors = FALSE
  )
  readr::write_csv(data, file)

  expect_equal(.countCsvDataRows(file), 3L)
  expect_equal(.countCsvDataRows(file, chunkSize = 1), 3L)
  expect_equal(.countCsvDataRows(file, chunkSize = 2), 3L)
})

test_that(".countCsvDataRows returns zero for a header only file", {
  file <- tempfile(fileext = ".csv")
  on.exit(unlink(file))
  writeLines("id,value", file)
  expect_equal(.countCsvDataRows(file), 0L)
})

test_that(".fileChecksum produces a stable sha256 digest", {
  file <- tempfile(fileext = ".csv")
  on.exit(unlink(file))
  writeLines("id,value\n1,a", file)

  checksum <- .fileChecksum(file)
  expect_type(checksum, "character")
  expect_equal(nchar(checksum), 64L)
  # stable across calls
  expect_identical(.fileChecksum(file), checksum)

  writeLines("id,value\n1,b", file)
  expect_false(identical(.fileChecksum(file), checksum))
})

test_that("manifest includes row counts and checksums per file", {
  exportDir <- tempfile()
  dir.create(exportDir)
  on.exit(unlink(exportDir, recursive = TRUE))

  specification <- data.frame(
    tableName = c("my_table", "my_table"),
    columnName = c("database_id", "value"),
    dataType = c("varchar", "float"),
    primaryKey = c("yes", "no"),
    stringsAsFactors = FALSE
  )

  exportManager <- ResultExportManager$new(
    tableSpecification = specification,
    exportDir = exportDir,
    databaseId = "test_db"
  )
  exportManager$exportDataFrame(data.frame(value = c(1.0, 2.0, 3.0)), "my_table")
  exportManager$writeManifest()

  manifest <- jsonlite::fromJSON(file.path(exportDir, "manifest.json"))

  expect_equal(manifest$manifestVersion, 2)
  expect_equal(manifest$databaseId, "test_db")
  expect_true("files" %in% names(manifest))
  expect_true("checksum" %in% names(manifest$files))
  expect_true("rowCount" %in% names(manifest$files))

  myTable <- manifest$files[basename(manifest$files$file) == "my_table.csv", ]
  expect_equal(myTable$rowCount, 3)
  expect_equal(nchar(myTable$checksum), 64L)
})
