-- Upload ledger for validated, resumable uploads.
--
-- Records, per (database_id, table_name, checksum), when a file was uploaded,
-- the expected and actual row counts, and whether the upload completed,
-- failed, or is still in progress.
--
-- The primary key includes the file checksum. This is deliberate: the same
-- content is recorded once per (database_id, table_name), which is what allows
-- an identical file to be recognised and skipped rather than re-inserted. The
-- same content under a different database_id is allowed as a separate row.
CREATE TABLE @database_schema.@table_prefixupload_ledger (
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
