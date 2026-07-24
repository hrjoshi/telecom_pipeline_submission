"""Great Expectations suites — the data-quality contract for each layer.

Bronze is validated structurally only (columns, row count, freshness); it is raw
by definition, so value checks would always fail there. Silver carries the full
cleanliness contract — it should always pass because quarantine already removed
violators; a failure means a rule and its expectation have drifted. Gold checks
the published aggregates; hourly/daily totals reconcile separately (gx_validate).
"""
import great_expectations as gx
import great_expectations.expectations as gxe

import config


def bronze_suite(date_str: str) -> gx.ExpectationSuite:
    start, end = config.day_unix_bounds(date_str)
    suite = gx.ExpectationSuite(name="bronze_suite")
    suite.add_expectation(
        gxe.ExpectTableColumnsToMatchOrderedList(column_list=config.BRONZE_COLUMNS))
    suite.add_expectation(gxe.ExpectTableRowCountToBeBetween(min_value=1))
    # Freshness: most of a day-D file must fall within day D. `mostly` tolerates
    # cross-day edge rows (quarantined at silver) but fails a grossly stale file.
    suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(
        column="timestamp", min_value=start, max_value=end - 1,
        mostly=config.FRESHNESS_MOSTLY))
    return suite


def silver_suite() -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name="silver_suite")
    for col in ("tower_id", "timestamp", "region", "event_ts"):
        suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column=col))
    suite.add_expectation(gxe.ExpectColumnValuesToBeInSet(
        column="region", value_set=config.KNOWN_REGIONS))
    suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(
        column="signal_strength", min_value=config.SIGNAL_MIN, max_value=config.SIGNAL_MAX))
    suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(
        column="data_volume_mb", min_value=config.VOLUME_MIN, max_value=config.VOLUME_MAX))
    return suite


def gold_suite() -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name="gold_suite")
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="region"))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="total_data_volume_mb"))
    suite.add_expectation(gxe.ExpectColumnValuesToBeInSet(
        column="region", value_set=config.KNOWN_REGIONS))
    suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(
        column="total_data_volume_mb", min_value=0.0))
    suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(
        column="avg_signal_strength", min_value=config.SIGNAL_MIN, max_value=config.SIGNAL_MAX))
    return suite


def get_suite(layer: str, date_str: str = None) -> gx.ExpectationSuite:
    suites = {"bronze": lambda: bronze_suite(date_str),
              "silver": silver_suite, "gold": gold_suite}
    if layer not in suites:
        raise ValueError(f"unknown layer: {layer}")
    return suites[layer]()
