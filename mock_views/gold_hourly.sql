-- Iceberg-style DDL for the gold_hourly table (generated from real output)
CREATE TABLE telecom.gold_hourly (
    region STRING,
    event_hour TIMESTAMP,
    total_data_volume_mb DOUBLE,
    avg_signal_strength DOUBLE,
    record_count BIGINT,
    event_date STRING
)
USING iceberg;
