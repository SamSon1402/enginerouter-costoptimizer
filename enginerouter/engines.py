"""Engine adapters.

Each adapter runs the *same* aggregation over a parquet file and returns the
result as a sorted list of (sport_category, units_sold, gross_revenue) rows plus
the wall-clock time. Keeping the output identical lets the benchmark assert that
every engine computes the same numbers — the correctness parity check.
"""
from __future__ import annotations

import time
from typing import Callable

Row = tuple[str, int, float]
Result = tuple[list[Row], float]


def _timed(fn: Callable[[], list[Row]]) -> Result:
    start = time.perf_counter()
    rows = fn()
    return rows, time.perf_counter() - start


def run_duckdb(path: str) -> Result:
    import duckdb

    def _q() -> list[Row]:
        sql = f"""
            select sport_category,
                   sum(units_sold)   as units_sold,
                   sum(gross_amount) as gross_revenue
            from read_parquet('{path}')
            group by sport_category
            order by sport_category
        """
        return [tuple(r) for r in duckdb.sql(sql).fetchall()]

    return _timed(_q)


def run_polars(path: str) -> Result:
    import polars as pl

    def _q() -> list[Row]:
        df = (
            pl.scan_parquet(path)  # lazy + streaming, single node
            .group_by("sport_category")
            .agg(
                pl.col("units_sold").sum().alias("units_sold"),
                pl.col("gross_amount").sum().alias("gross_revenue"),
            )
            .sort("sport_category")
            .collect(streaming=True)
        )
        return [tuple(r) for r in df.iter_rows()]

    return _timed(_q)


def run_spark(path: str) -> Result:
    # Optional — needs a JVM. Guarded so the rest of the benchmark runs without it.
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    def _q() -> list[Row]:
        spark = SparkSession.builder.appName("enginerouter").getOrCreate()
        df = (
            spark.read.parquet(path)
            .groupBy("sport_category")
            .agg(
                F.sum("units_sold").alias("units_sold"),
                F.sum("gross_amount").alias("gross_revenue"),
            )
            .orderBy("sport_category")
        )
        return [(r.sport_category, r.units_sold, r.gross_revenue) for r in df.collect()]

    return _timed(_q)


ADAPTERS = {"duckdb": run_duckdb, "polars": run_polars, "spark": run_spark}
