-- Upload ledger for validated, resumable uploads (sqlite variant).
--
-- SQLite has no VARCHAR length enforcement and uses INTEGER for whole numbers,
-- so the column types are simplified. The primary key is unchanged.
CREATE TABLE @database_schema.@table_prefixupload_ledger (
  database_id VARCHAR(255),
  table_name VARCHAR(255),
  file_name VARCHAR(255),
  checksum VARCHAR(64),
  row_count_expected INTEGER,
  row_count_actual INTEGER,
  status VARCHAR(32),
  error_message TEXT,
  started_at TIMESTAMP,
  uploaded_at TIMESTAMP,
  PRIMARY KEY (database_id, table_name, checksum)
);
