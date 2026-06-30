# EngineRouter-CostOptimizer

Route each transformation job to the **cheapest engine that fits**: DuckDB
in-process for small data, Polars on a single streaming pod for mid-size, Spark
on a cluster only when the data is genuinely big. Mirrors the pattern behind
Decathlon Digital's public Spark → Polars migration — most jobs don't need a
cluster, and paying cluster cold-start for a few GB is wasted money.

> Concept project for the *Analytics Engineer (Digital Sport — Quality)* role.
> The router cost model is illustrative; the benchmark is real — it runs the
> same aggregation on DuckDB and Polars and checks they agree.

## Two parts

**1. The router** (`enginerouter/router.py`) — pure Python, no heavy deps.
Prices every job as `(cold_start + runtime) * rate` per engine and returns the
cheapest feasible one with a rationale.

```
$ python -m enginerouter.cli route --size 40GB
engine     : polars
runtime    : 394s  (+ 120s cold start)
cost       : EUR 0.26
why        : Too big for in-process, small enough for one streaming pod — skips cluster overhead.
vs spark   : 90% cheaper, 25% faster
```

| Input size | Routed engine | Why |
|-----------|---------------|-----|
| ≤ ~25 GB  | DuckDB        | in-process, ~3s startup |
| ~25–300 GB| Polars        | one streaming pod, no cluster |
| > ~300 GB | Spark         | distribution finally pays off |

**2. The benchmark** (`enginerouter/benchmark.py`) — runs the identical
aggregation across engines, times it, and asserts result parity:

```
$ python data/gen.py --rows 2000000 --out data/sport_events.parquet
$ python -m enginerouter.cli bench --path data/sport_events.parquet --engines duckdb,polars

input: data/sport_events.parquet  (12.4 MB)
engine      rows_out   elapsed_s  status
------------------------------------------------
duckdb             7      0.0483  ok
polars             7      0.0897  ok

result parity across 2 engines: PASS
```

## Layout

```
.
|-- enginerouter/
|   |-- router.py      # cost model + route() decision  (pure Python)
|   |-- engines.py     # DuckDB / Polars / Spark adapters, same aggregation
|   |-- benchmark.py   # time engines + verify they agree
|   `-- cli.py         # `route` and `bench` commands
|-- sql/aggregation.sql  # the canonical transform every engine runs
|-- data/gen.py        # synthetic Sport parquet generator
|-- benchmarks/results_sample.csv
|-- tests/test_router.py
`-- .github/workflows/ci.yml
```

## Design note

All three engine adapters run the **same** group-by aggregation and return an
identically-shaped, sorted result. That's what makes the parity check meaningful:
switching engines for cost must never change the numbers. Spark is guarded behind
an optional `pyspark` import — the benchmark skips it cleanly if there's no JVM,
rather than failing.

## Run it

```bash
pip install -r requirements.txt
pytest -q                                  # router decisions + cost ordering
python data/gen.py --rows 1000000          # make a dataset
python -m enginerouter.cli bench --path data/sport_events.parquet --engines duckdb,polars
```
