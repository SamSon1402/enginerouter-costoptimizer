"""Unit tests for the router decision and cost model."""
import math

from enginerouter.router import (
    route,
    savings_vs_spark,
    DUCKDB,
    POLARS,
    SPARK,
)

GB = 1_000_000_000


def test_tiny_job_routes_to_duckdb():
    assert route(50 * 1_000_000).engine == DUCKDB  # 50 MB


def test_midsize_job_routes_to_polars():
    assert route(40 * GB).engine == POLARS


def test_large_job_routes_to_spark():
    assert route(800 * GB).engine == SPARK


def test_duckdb_not_chosen_beyond_capacity():
    # 60 GB exceeds DuckDB's single-node cap, so it must not be selected.
    assert route(60 * GB).engine != DUCKDB


def test_small_jobs_save_money_vs_spark():
    s = savings_vs_spark(8 * GB)
    assert s["engine"] == DUCKDB
    assert s["cost_saved_pct"] > 50


def test_spark_has_no_savings_against_itself():
    s = savings_vs_spark(3000 * GB)
    assert s["engine"] == SPARK
    assert math.isclose(s["cost_saved_pct"], 0.0, abs_tol=1e-6)


def test_job_shape_increases_cost():
    base = route(40 * GB, "aggregation").est_cost_eur
    heavy = route(40 * GB, "feature_prep").est_cost_eur
    assert heavy > base
