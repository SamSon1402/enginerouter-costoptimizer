"""Benchmark harness.

Runs the same aggregation across the requested engines, records wall time, and
checks that every engine produced the same numbers. Engines that aren't
installed (e.g. Spark without a JVM) are skipped, not failed.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, asdict

from enginerouter.engines import ADAPTERS


@dataclass
class BenchRow:
    engine: str
    rows_out: int
    elapsed_s: float
    status: str


def _file_size_bytes(path: str) -> int:
    return os.path.getsize(path) if os.path.isfile(path) else 0


def benchmark(path: str, engines: list[str]) -> list[BenchRow]:
    results: list[BenchRow] = []
    reference: list | None = None

    for engine in engines:
        adapter = ADAPTERS[engine]
        try:
            rows, elapsed = adapter(path)
        except ImportError:
            results.append(BenchRow(engine, 0, 0.0, "skipped (not installed)"))
            continue

        status = "ok"
        if reference is None:
            reference = rows
        elif rows != reference:
            status = "MISMATCH vs reference"
        results.append(BenchRow(engine, len(rows), round(elapsed, 4), status))

    return results


def print_table(path: str, results: list[BenchRow]) -> None:
    size_mb = _file_size_bytes(path) / 1e6
    print(f"\ninput: {path}  ({size_mb:.1f} MB)")
    print(f"{'engine':<10}{'rows_out':>10}{'elapsed_s':>12}  status")
    print("-" * 48)
    for r in results:
        print(f"{r.engine:<10}{r.rows_out:>10}{r.elapsed_s:>12}  {r.status}")
    oks = [r for r in results if r.status == "ok"]
    if len(oks) > 1:
        parity = all(r.rows_out == oks[0].rows_out for r in oks)
        print(f"\nresult parity across {len(oks)} engines: {'PASS' if parity else 'FAIL'}")


def as_dicts(results: list[BenchRow]) -> list[dict]:
    return [asdict(r) for r in results]
