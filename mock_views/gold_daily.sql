-- Iceberg-style DDL for the gold_daily table (generated from real output)
CREATE TABLE telecom.gold_daily (
    region STRING,
    total_data_volume_mb DOUBLE,
    avg_signal_strength DOUBLE,
    record_count BIGINT,
    event_date STRING
)
USING iceberg;
