"""Engine router and cost model.

Given a job's input size and shape, picks the cheapest engine that can run it:
DuckDB in-process for small data, Polars on a single streaming pod for mid-size,
Spark on a cluster only when the data is genuinely big.

The model numbers are illustrative; the structure is what matters — every job
is priced as (cold_start + runtime) * rate, and the router returns the cheapest
feasible engine plus a rationale.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

DUCKDB = "duckdb"
POLARS = "polars"
SPARK = "spark"
ENGINES = (DUCKDB, POLARS, SPARK)

# Fixed startup cost per engine (seconds).
COLD_START_S = {DUCKDB: 3, POLARS: 120, SPARK: 480}
# Blended compute cost (EUR per second). Spark pays for a whole cluster.
EUR_PER_S = {DUCKDB: 0.0002, POLARS: 0.0005, SPARK: 0.0037}
# Largest input each engine can take on (GB). DuckDB/Polars are single-node.
CAP_GB = {DUCKDB: 25, POLARS: 300, SPARK: math.inf}
# Relative cost of the job shape.
SHAPE_MULT = {"aggregation": 1.0, "join": 1.45, "feature_prep": 1.7}


@dataclass
class RoutingDecision:
    engine: str
    est_runtime_s: float
    est_cold_start_s: float
    est_cost_eur: float
    rationale: str

    @property
    def est_total_s(self) -> float:
        return self.est_runtime_s + self.est_cold_start_s


def _runtime_s(engine: str, gb: float, mult: float) -> float:
    if engine == DUCKDB:
        return gb * 21.0 * (1 + (gb / 25) ** 2 * 2) * mult
    if engine == POLARS:
        return gb * 9.6 * (1 + (gb / 300) ** 2 * 1.5) * mult
    return (gb * 3.0 + 90.0) * mult  # spark: low per-GB, high fixed overhead


def _cost(engine: str, gb: float, mult: float) -> float:
    total = _runtime_s(engine, gb, mult) + COLD_START_S[engine]
    return total * EUR_PER_S[engine]


def _feasible(engine: str, gb: float) -> bool:
    return gb <= CAP_GB[engine]


_RATIONALE = {
    DUCKDB: "Fits in memory in-process — near-zero startup, no cluster to pay for.",
    POLARS: "Too big for in-process, small enough for one streaming pod — skips cluster overhead.",
    SPARK: "Genuinely large — distribution finally beats single-node despite the cold start.",
}


def route(size_bytes: int, shape: str = "aggregation") -> RoutingDecision:
    """Return the cheapest feasible engine for a job of this size and shape."""
    if shape not in SHAPE_MULT:
        raise ValueError(f"unknown shape '{shape}', expected one of {list(SHAPE_MULT)}")
    gb = size_bytes / 1e9
    mult = SHAPE_MULT[shape]

    feasible = [e for e in ENGINES if _feasible(e, gb)]
    winner = min(feasible, key=lambda e: _cost(e, gb, mult))

    return RoutingDecision(
        engine=winner,
        est_runtime_s=_runtime_s(winner, gb, mult),
        est_cold_start_s=COLD_START_S[winner],
        est_cost_eur=_cost(winner, gb, mult),
        rationale=_RATIONALE[winner],
    )


def savings_vs_spark(size_bytes: int, shape: str = "aggregation") -> dict:
    """How much the routed engine saves over always running Spark."""
    gb = size_bytes / 1e9
    mult = SHAPE_MULT[shape]
    chosen = route(size_bytes, shape)
    spark_cost = _cost(SPARK, gb, mult)
    spark_total = _runtime_s(SPARK, gb, mult) + COLD_START_S[SPARK]
    return {
        "engine": chosen.engine,
        "cost_saved_pct": max(0.0, (1 - chosen.est_cost_eur / spark_cost) * 100),
        "time_saved_pct": max(0.0, (1 - chosen.est_total_s / spark_total) * 100),
    }
