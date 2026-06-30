"""Generate a synthetic Sport-domain parquet for benchmarking.

Usage:
    python data/gen.py --rows 1000000 --out data/sport_events.parquet
"""
from __future__ import annotations

import argparse

import numpy as np
import polars as pl

CATEGORIES = ["Cycling", "Running", "Hiking", "Fitness", "Water Sports", "Team Sports", "Winter Sports"]


def generate(rows: int, seed: int = 42) -> pl.DataFrame:
    rng = np.random.default_rng(seed)
    return pl.DataFrame(
        {
            "product_id": rng.integers(1000, 9999, rows),
            "sport_category": rng.choice(CATEGORIES, rows),
            "units_sold": rng.integers(1, 50, rows),
            "gross_amount": np.round(rng.uniform(5, 400, rows), 2),
        }
    )


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=1_000_000)
    p.add_argument("--out", default="data/sport_events.parquet")
    args = p.parse_args()
    df = generate(args.rows)
    df.write_parquet(args.out)
    print(f"wrote {args.rows:,} rows -> {args.out}")


if __name__ == "__main__":
    main()
