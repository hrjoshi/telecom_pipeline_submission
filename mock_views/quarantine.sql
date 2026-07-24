-- Iceberg-style DDL for the quarantine table (generated from real output)
CREATE TABLE telecom.quarantine (
    region STRING,
    tower_id DOUBLE,
    timestamp BIGINT,
    signal_strength DOUBLE,
    data_volume_mb DOUBLE,
    ingestion_ts TIMESTAMP,
    source_file STRING,
    event_ts TIMESTAMP,
    event_hour TIMESTAMP,
    dq_reason STRING,
    event_date STRING
)
USING iceberg;
