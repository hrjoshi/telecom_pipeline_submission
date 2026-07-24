"""Run a layer's GX suite against its parquet output and log the results.

This is the audit gate the DAG calls after each layer job. It writes machine-
readable results (logs/validation_<layer>_<date>.json) plus a human summary
(logs/validation_<date>.log) and returns success so the caller can halt the
pipeline. Layers are read into pandas — daily volume is small; for large layers
swap in a Spark datasource, the suites are identical.
"""
import json
import os

import pandas as pd
import great_expectations as gx

from dq.suites import get_suite
import config

LOGS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs")


def _read_layer(parquet_path: str, date_str: str) -> pd.DataFrame:
    df = pd.read_parquet(parquet_path)
    if "event_date" in df.columns and date_str:
        want = pd.to_datetime(date_str, format="%Y%m%d").date()
        df = df[df["event_date"].astype(str) == str(want)]
    return df


def _human_summary(layer: str, date_str: str, result) -> str:
    lines = [f"[{layer}] validation for {date_str}: {'PASS' if result.success else 'FAIL'}"]
    for r in result.results:
        cfg = r.expectation_config
        unexpected = r.result.get("unexpected_count")
        sample = r.result.get("partial_unexpected_list")
        lines.append(f"    [{'ok' if r.success else 'FAIL'}] {cfg.type}"
                     f"(col={cfg.kwargs.get('column', '-')})"
                     + (f" unexpected={unexpected}" if unexpected else "")
                     + (f" e.g.={sample[:5]}" if sample else ""))
    return "\n".join(lines)


def _append_log(date_str: str, text: str):
    os.makedirs(LOGS_DIR, exist_ok=True)
    with open(os.path.join(LOGS_DIR, f"validation_{date_str}.log"), "a") as f:
        f.write(text + "\n")


def validate(layer: str, date_str: str, parquet_path: str) -> bool:
    df = _read_layer(parquet_path, date_str)

    ctx = gx.get_context(mode="ephemeral")
    asset = ctx.data_sources.add_pandas(f"{layer}_ds").add_dataframe_asset(f"{layer}_asset")
    batch_def = asset.add_batch_definition_whole_dataframe("batch")
    suite = ctx.suites.add(get_suite(layer, date_str))
    vdef = ctx.validation_definitions.add(
        gx.ValidationDefinition(name=f"{layer}_vd", data=batch_def, suite=suite))
    result = vdef.run(batch_parameters={"dataframe": df})

    os.makedirs(LOGS_DIR, exist_ok=True)
    with open(os.path.join(LOGS_DIR, f"validation_{layer}_{date_str}.json"), "w") as f:
        json.dump(result.to_json_dict(), f, indent=2, default=str)
    summary = _human_summary(layer, date_str, result)
    _append_log(date_str, summary)
    print(summary)
    return bool(result.success)


def reconcile_gold(date_str: str, tolerance: float = 0.1) -> bool:
    """Cross-check: per-region hourly totals must sum to the daily total."""
    event_date = pd.to_datetime(date_str, format="%Y%m%d").strftime("%Y-%m-%d")
    hourly = pd.read_parquet(config.gold_hourly_path())
    daily = pd.read_parquet(config.gold_daily_path())
    hourly = hourly[hourly["event_date"].astype(str) == event_date]
    daily = daily[daily["event_date"].astype(str) == event_date]

    h = hourly.groupby("region")["total_data_volume_mb"].sum().round(2)
    d = daily.set_index("region")["total_data_volume_mb"].round(2)
    joined = h.to_frame("hourly").join(d.to_frame("daily"), how="outer").fillna(0)
    diff = (joined["hourly"] - joined["daily"]).abs()
    ok = bool((diff <= tolerance).all())

    line = (f"[gold] reconciliation for {date_str}: {'PASS' if ok else 'FAIL'} "
            f"(max diff={diff.max():.2f})")
    _append_log(date_str, line)
    print(line)
    return ok
