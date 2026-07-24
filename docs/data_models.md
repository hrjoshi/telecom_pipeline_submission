# Data Models Across the Medallion Layers

The guiding principle: **each layer has one job**, and the model is the simplest
one that lets the next layer trust its input. Raw stays replayable, silver is the
one clean table everything reads, gold is shaped for the questions the ops team asks.

## Bronze — raw landing (`bronze/network_metrics_<date>`)

| column | type | notes |
|---|---|---|
| tower_id | INT | as received |
| region | STRING | as received |
| timestamp | BIGINT | Unix seconds, as received |
| signal_strength | DOUBLE | as received |
| data_volume_mb | DOUBLE | as received |
| ingestion_ts | TIMESTAMP | **lineage** — derived from run date, not `now()` |
| source_file | STRING | **lineage** — which file this row came from |

* **Grain:** one row per raw CSV record (1:1 with source).
* **Model:** append-only, immutable, schema-on-read. No cleaning, no dedup.
* **Why:** bronze is the replay point. If a silver/gold bug is found, we can
  reprocess history from bronze without re-pulling from the source system. Lineage
  columns make every downstream row traceable back to a file and a load.
* **Partitioning:** by ingest date (one object per day). Cheap append, cheap expiry.

## Silver — cleaned fact table (`silver/network_metrics`, partitioned by `event_date, region`)

| column | type | notes |
|---|---|---|
| tower_id | INT | not null (enforced) |
| region | STRING | in known set (enforced) |
| timestamp | BIGINT | original Unix ts (kept for lineage) |
| event_ts | TIMESTAMP | human-readable UTC datetime |
| event_date | DATE | partition key |
| event_hour | TIMESTAMP | truncated to the hour (for hourly roll-ups) |
| signal_strength | DOUBLE | in [-120, 0] (enforced) |
| data_volume_mb | DOUBLE | in [0, cap] (enforced) |
| ingestion_ts, source_file | | lineage carried through |

* **Grain:** one row per validated tower reading (deduped on `tower_id, timestamp`).
* **Model:** a single wide **fact table** — the trustworthy base every consumer reads.
* **Why:** this is where the Unix→datetime conversion and all cleaning happen exactly
  once, so no downstream job re-implements it. Rejected rows are diverted to the
  quarantine table rather than dropped, preserving auditability.
* **Partitioning:** `event_date, region` — the two columns every gold query filters on,
  so reads prune to a single day/region instead of scanning the table.

### Quarantine — rejected rows (`quarantine/network_metrics`, partitioned by run date)
Same columns as silver **plus `dq_reason`**: `null_key`, `out_of_expected_date`,
`unknown_region`, `signal_out_of_range`, `volume_out_of_range`, `volume_anomaly`.
This is the audit trail for "how bad data was handled".

`out_of_expected_date` deserves a note: a day-D file must only publish day-D events.
A row whose event time falls on a neighbouring day is **quarantined, not moved** into
that day's partition. This keeps every date partition owned by exactly one file (so a
later run can't overwrite and lose it) while preserving the row for a backfill/late-data
process. It is a boundary/contract concern, not corrupt data — hence quarantined rather
than dropped.

## Gold — business marts (partitioned by `event_date`)

**`gold/hourly_region_summary`** — grain: one row per `region × hour`.
**`gold/daily_region_summary`** — grain: one row per `region × day` (the daily operations report).

| column | type |
|---|---|
| region | STRING |
| event_hour / event_date | TIMESTAMP / DATE |
| total_data_volume_mb | DOUBLE (exact sum) |
| avg_signal_strength | DOUBLE (rounded) |
| record_count | BIGINT (supports reconciliation) |

* **Model:** pre-aggregated marts keyed by the region dimension. Small, wide, and
  cheap for BI tools to scan — no joins, no window functions at query time.
* **Why this shape:** the ops team asks "per region, per hour/day" questions. Modeling
  gold to *match the question* means dashboards read one partition and return instantly.
  `record_count` is carried so hourly totals can be reconciled against the daily total.
* **Iceberg mapping:** in production each of these is an Iceberg table with the same
  partition spec; the local Parquet directories simulate exactly that layout, so the
  jobs are unchanged when `LAKE_ROOT` points at `s3a://...`.
