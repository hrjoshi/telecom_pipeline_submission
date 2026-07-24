-- Iceberg-style DDL for the silver table (generated from real output)
CREATE TABLE telecom.silver (
    tower_id INT,
    timestamp BIGINT,
    event_ts TIMESTAMP,
    event_hour TIMESTAMP,
    signal_strength DOUBLE,
    data_volume_mb DOUBLE,
    ingestion_ts TIMESTAMP,
    source_file STRING,
    event_date STRING,
    region STRING
)
USING iceberg;
