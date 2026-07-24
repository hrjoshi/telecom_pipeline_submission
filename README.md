# Telecom Network Ingestion Pipeline

An end-to-end medallion (bronze → silver → gold) pipeline that ingests daily cell-tower
metrics, validates and cleans them, and publishes region-level hourly and daily
summaries for the operations team — with data-quality gates and alerting built in.

**PySpark** for processing · **Great Expectations** for data quality · **Airflow 3.x**
for orchestration · **S3 / Iceberg**-shaped storage · runnable end-to-end **locally in one command**.

```
                       ┌──────────── on_failure_callback ───────────┐
                       │          (MS Teams / ServiceNow)          │
   S3: raw-telecom-network-data/network_metrics_YYYYMMDD.csv        │
                       │                                            │
   [S3KeySensor] → [BRONZE] → (DQ) → [SILVER] → (DQ) → [GOLD] → (DQ + reconcile)
                    raw copy   ▲    clean fact    ▲   hourly+daily     ▲
                    +lineage   │    +quarantine   │   region marts     │
                               └── GX contract enforced at every layer ┘
```

Every arrow marked `(DQ)` is a Great Expectations gate. If it fails, the task fails, the
pipeline halts, and an incident notification fires — bad data never reaches gold.

---

## Quickstart (runs the whole pipeline locally, no Airflow/Docker)

**Prerequisites:** Python 3.10+, a **Java 11 or 17 runtime** (Spark needs a JVM).

```bash
# macOS: brew install openjdk@17 && export JAVA_HOME=/opt/homebrew/opt/openjdk@17
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python run_local.py                       # happy path — the sample day
python run_local.py 20250724 --keep-going # bad-row demo — 5 rows quarantined
python run_local.py 20250725              # hard-fail demo — stale file halts the run
```

`run_local.py` executes the exact same job and validation functions the Airflow DAG
calls, so what you see locally is what runs in production. Outputs land under `./data/`
(bronze/silver/gold/quarantine), validation logs under `./logs/`, and mock table views
under `./mock_views/`.

---

## Configuration (environment variables)

**Every variable is optional** — with none set, the pipeline runs fully locally against
`./data` and logs alerts instead of sending them. Set them to point at S3 and real
notification channels in production. Secrets are read from the environment, never
committed.

| Variable | Default | Purpose |
|---|---|---|
| `LAKE_ROOT` | `./data` | Root of the curated lake (bronze/silver/gold/quarantine). Prod: `s3a://<lake-bucket>`. |
| `RAW_ROOT` | `<LAKE_ROOT>/raw` | Raw landing zone the S3 sensor watches and bronze reads. Prod: `s3a://raw-telecom-network-data`. |
| `SPARK_MASTER` | `local[*]` | Spark master URL. Prod: cluster/YARN/K8s master, or use `SparkSubmitOperator`. |
| `TEAMS_WEBHOOK_URL` | *(unset → log only)* | MS Teams incoming-webhook URL for **warning** alerts (transform/infra failures). |
| `SERVICENOW_INSTANCE` | *(unset → log only)* | ServiceNow instance name (e.g. `dev12345`) for **critical** DQ-breach incidents. |
| `SERVICENOW_USER` | *(unset)* | ServiceNow Table API user (all three ServiceNow vars required together). |
| `SERVICENOW_PASSWORD` | *(unset)* | ServiceNow Table API password. |

`JAVA_HOME` must point at a Java 11/17 runtime (Spark needs a JVM) — see Quickstart.
AWS credentials for `s3a://` come from an **IAM role** on the workers, not from config.

---

## Repository layout

```
config.py                     # single source of truth: paths, thresholds, schema, S3 mapping
jobs/
  common.py                   # Spark session + explicit source schema
  ingest_bronze.py            # BRONZE: raw→parquet + lineage (deterministic, replayable)
  process_silver.py           # SILVER: type/clean/partition + quarantine split
  process_gold.py             # GOLD:   hourly + daily region aggregates
dq/
  suites.py                   # Great Expectations 1.x contracts per layer
  quarantine.py               # rule-based valid/reject split (shares thresholds w/ suites)
  gx_validate.py              # runs a suite, writes logs, reconciles gold
dags/telecom_network_dag.py   # Airflow 3.x DAG (S3 sensor, GX gates, failure callback)
alerts.py                     # incident notifications (MS Teams / ServiceNow), env-guarded
run_local.py                  # one-command local driver (mirrors the DAG)
mock_views/                   # CSV + Iceberg DDL for each layer
logs/validation_*.log         # validation + quarantine logs
docs/data_models.md           # the data model for each layer, and why
data/raw/…20250723.csv        # sample input, committed so the repo runs as-is
```

---

## Pipeline task breakdown

The DAG runs these tasks in order (locally, `run_local.py` executes the same functions):

| # | Task | What it does | On failure |
|---|---|---|---|
| 1 | `wait_for_daily_csv` | S3 sensor for `network_metrics_<ds>.csv`; 6h timeout = freshness SLA | timeout → alert (SLA miss) |
| 2 | `process_bronze` | land raw CSV as parquet with explicit schema + lineage columns | 2 retries → Teams alert |
| 3 | `dq_bronze` | GX gate: column contract, row count > 0, file freshness | halt pipeline → **page** |
| 4 | `process_silver` | type/derive time columns, quarantine bad rows with `dq_reason`, dedup, publish partitioned | 2 retries → Teams alert |
| 5 | `dq_silver` | GX gate: nulls, region set, signal/volume ranges on published data | halt pipeline → **page** |
| 6 | `process_gold` | hourly + daily region aggregates | 2 retries → Teams alert |
| 7 | `dq_gold` | GX gate: non-null, non-negative totals, signal bounds | halt pipeline → **page** |
| 8 | `dq_gold_reconciliation` | per-region hourly totals must sum to the daily total | halt pipeline → **page** |

## Transformations

* **Unix → datetime:** `timestamp` (Unix seconds) → `event_ts` (UTC), with derived
  `event_date` and `event_hour` (via `date_trunc('hour', …)`).
* **Hourly aggregation (gold):** total `data_volume_mb` and average `signal_strength`
  per region per hour.
* **Daily summary report (gold):** total `data_volume_mb` and average `signal_strength`
  per region per day — the daily operations report.

The session timezone is pinned to UTC so time conversion is deterministic anywhere.
Data is partitioned on `event_date`/`region` — the columns queries filter on.

**Visualization is not included here (mentioned as optional in the assignment):** the gold datasets are already pre-aggregated and
partitioned to match the dashboard questions, so a BI tool (e.g. Superset/Power BI) can
read one partition per query with no further modeling or transformations required.

## Data quality — where, what, and why

DQ is enforced **between every layer** (a write-audit-publish pattern), so a problem is
caught at the earliest layer it can be and never propagates.

| Layer | Checks | Rationale |
|---|---|---|
| **Bronze** | column set & order, row-count > 0, **freshness** (≥90% of timestamps within the file's day) | catches wrong/empty/grossly stale files *before* any compute is spent |
| **Silver** | non-null keys, **event date == file's day**, `region` in known set, `signal_strength ∈ [-120,0]`, `data_volume_mb ∈ [0,cap]`, **IQR anomaly** on volume | this is the table everyone trusts, so the contract is strictest here |
| **Gold** | non-null region, non-negative totals, signal bounds, **hourly↔daily reconciliation** | guarantees the published report is internally consistent |

Two complementary mechanisms (see `dq/`):
1. **Quarantine (Spark, `quarantine.py`)** — silver splits rows into *valid* vs *reject*.
   Bad rows are written to a quarantine table with a `dq_reason` instead of being
   silently dropped. This is "how errors are handled."
2. **Great Expectations contract (`suites.py` + `gx_validate.py`)** — the *published*
   data is then validated against the layer's suite. It should pass because quarantine
   already removed violators; if it ever fails, a rule and its contract have drifted —
   exactly the drift we want a gate to catch. GX writes machine-readable results
   (`logs/validation_<layer>_<date>.json`) and a human summary (`logs/validation_<date>.log`).

**Why this set of checks:** file/schema/freshness are the cheapest checks with the
highest catch rate for the most common failure (a bad or late upload); null/range checks
protect the metrics the report is built on; anomaly + reconciliation catch the subtle
"the numbers look wrong" class that schema checks miss. Thresholds live once in
`config.py`, so the quarantine rules and the GX contracts can never disagree.

**Monitoring the checks:** every run already emits the raw signals — `rows_in /
published / quarantined` counts, per-reason reject breakdowns, and a per-expectation
pass/fail log (JSON + human-readable). In production these are published as metrics
(quarantine rate, freshness lag, per-layer gate pass/fail, reject count by `dq_reason`)
to CloudWatch/Grafana, with two alert tiers: a hard alert when a gate fails, and a
trend alert on a rising quarantine rate — upstream schema drift shows up as a spike in
one `dq_reason` days before anyone eyeballs a dashboard.

## Monitoring & Alerting

* **Incident notifications:** a single `on_failure_callback` (`alerts.py`) is attached to
  every task via `default_args`, so *any* task failure raises an alert. It formats the
  DAG/task/run context and routes it by severity. It's env-guarded — with no channel
  configured it logs the alert instead of erroring, so the alerting path never cascades
  a failure.
* **Alerting strategy (by failure type):**
  * **DQ gate failure** (`dq_*` task) → **ServiceNow incident, severity=critical** (plus a
    Teams heads-up). Bad data must never reach gold, so it opens a tracked, on-call-visible
    ticket (Table API, urgency/impact = 1).
  * **Transform / infra failure** (a job raises) → **MS Teams, severity=warning**, after
    task `retries` (2×, 5-min backoff) are exhausted — transient issues self-heal.
  * **Freshness SLA miss** (file never lands) → the `S3KeySensor` times out after 6h and
    trips the same callback.
  Channels are set via env vars (`TEAMS_WEBHOOK_URL`; `SERVICENOW_INSTANCE` / `_USER` /
  `_PASSWORD`) so secrets stay out of the repo. You can see the routing locally:
  `run_local.py 20250725` fails the freshness gate and emits the alert
  (`[alerts] … would raise/notify`).

  Note: MS Teams and ServiceNow integrations are untested due to an unavailability of test tenants.
  The payloads follow each product's documented API + AI (aka vibe coding) and should work (fingers crossed) with valid credentials, but verify them in a test environment before production use.

## Storage: S3 + Iceberg

Storage is configured by two env vars, and nothing else changes between local and prod:

* **`RAW_ROOT`** — the raw landing zone where daily CSVs arrive. Local default
  `./data/raw`; production `s3a://raw-telecom-network-data` (the ingestion bucket).
  Both the bronze read (`config.raw_csv_path`) and the Airflow `S3KeySensor`
  (`config.raw_s3_location`) derive from this one value, so they can never watch/read
  different objects.
* **`LAKE_ROOT`** — the curated lake for bronze/silver/gold. Local default `./data`;
  production `s3a://<your-lake-bucket>`. The identical code writes `.../bronze`,
  `.../silver`, `.../gold` prefixes, each mapping 1:1 onto an **Iceberg** table with the
  same partition spec (`event_date, region`) — ACID appends, schema evolution, snapshot
  isolation and time-travel for backfills, with **no code change**.

Raw and lake are separate because they have different lifecycles: raw is a transient
drop-off (expire after N days), the lake is curated and retained. Bucket *credentials*
come from an IAM role on the workers, never from config.

## Improvements & scalable-design choices

* **Idempotency:** `ingestion_ts` is derived from the run date (not `now()`), and writes
  use dynamic partition overwrite — re-running a date replaces only that date's partitions
  and produces identical output. Safe backfills and retries.
* **Partition pruning:** partitioning on `event_date, region` means gold and BI queries
  scan one day/region, not the whole table — the main cost lever at volume.
* **Cost:** bronze can expire to expiry after N days (silver is the replay point);
  gold marts are tiny and hot. 
* **Scale-out:** transforms are already PySpark. Swap the DAG's PythonOperator transform
  tasks for `SparkSubmitOperator`/EMR/Glue (the jobs expose `run(spark, date)` and a
  `spark-submit` `__main__`); point GX at a Spark datasource for very large layers.

## Assumptions

* One file per day, named `network_metrics_YYYYMMDD.csv`; the date in the name is the
  logical partition date. Events are timestamped in UTC.
* A day-D file should contain day-D events. Cross-day edge rows are **quarantined**
  (`out_of_expected_date`) rather than moved into a neighbouring day's partition — this
  keeps each partition owned by one file (no overwrite/loss) and preserves the rows for a
  backfill. The bronze freshness gate tolerates a few such rows (≥90% in-day) but fails a
  grossly stale/mislabelled file.
* `signal_strength` is dBm (physically negative, ≥ -120); `data_volume_mb` is non-negative.
  Regions are a known, small set. These are encoded as the DQ thresholds in `config.py`.
* Daily volume is modest, so GX validates via a pandas datasource for simplicity; the swap
  to a Spark datasource is a one-line change for high-volume days.

## Where to find things

| Looking for | Where |
|---|---|
| Airflow DAG / PySpark pipeline | `dags/telecom_network_dag.py`, `jobs/`, `dq/` |
| Table views (bronze/silver/gold) | `mock_views/*.csv` + `*.sql` (Iceberg DDL) |
| Validation logs (errors & handling) | `logs/validation_20250724.log` (quarantine), `logs/validation_20250725.log` (hard fail) |
| Data models per layer | `docs/data_models.md` |
