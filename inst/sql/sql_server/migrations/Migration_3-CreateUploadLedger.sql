-- Upload ledger for resumable, validated uploads.
-- Records, per (database_id, table_name, checksum), the upload time, expected
-- and actual row counts, and upload status so that identical files are never
-- re-inserted and interrupted uploads can be resumed.
--
-- NOTE: the primary key includes the file checksum. This is deliberate: the
-- same content is recorded once per (database_id, table_name), and an
-- identical file under a different database_id is allowed as a separate row.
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
