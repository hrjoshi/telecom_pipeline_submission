-- Iceberg-style DDL for the bronze table (generated from real output)
CREATE TABLE telecom.bronze (
    tower_id INT,
    region STRING,
    timestamp BIGINT,
    signal_strength DOUBLE,
    data_volume_mb DOUBLE,
    ingestion_ts TIMESTAMP,
    source_file STRING
)
USING iceberg;
