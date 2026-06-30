"""Command-line entry point.

    python -m enginerouter.cli route --size 12GB --shape aggregation
    python -m enginerouter.cli bench --path data/sport_events.parquet --engines duckdb,polars
"""
from __future__ import annotations

import argparse

from enginerouter.router import route, savings_vs_spark
from enginerouter.benchmark import benchmark, print_table

_UNITS = {"B": 1, "KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12}


def parse_size(text: str) -> int:
    text = text.strip().upper()
    for unit, factor in sorted(_UNITS.items(), key=lambda kv: -len(kv[0])):
        if text.endswith(unit):
            return int(float(text[: -len(unit)]) * factor)
    return int(text)


def cmd_route(args) -> None:
    size = parse_size(args.size)
    d = route(size, args.shape)
    s = savings_vs_spark(size, args.shape)
    print(f"engine     : {d.engine}")
    print(f"runtime    : {d.est_runtime_s:.0f}s  (+ {d.est_cold_start_s:.0f}s cold start)")
    print(f"cost       : EUR {d.est_cost_eur:.2f}")
    print(f"why        : {d.rationale}")
    print(f"vs spark   : {s['cost_saved_pct']:.0f}% cheaper, {s['time_saved_pct']:.0f}% faster")


def cmd_bench(args) -> None:
    engines = [e.strip() for e in args.engines.split(",")]
    results = benchmark(args.path, engines)
    print_table(args.path, results)


def main() -> None:
    p = argparse.ArgumentParser(prog="enginerouter")
    sub = p.add_subparsers(required=True)

    r = sub.add_parser("route", help="pick an engine for a job size")
    r.add_argument("--size", required=True, help="e.g. 12GB, 500MB")
    r.add_argument("--shape", default="aggregation")
    r.set_defaults(func=cmd_route)

    b = sub.add_parser("bench", help="benchmark engines on a parquet file")
    b.add_argument("--path", required=True)
    b.add_argument("--engines", default="duckdb,polars")
    b.set_defaults(func=cmd_bench)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
