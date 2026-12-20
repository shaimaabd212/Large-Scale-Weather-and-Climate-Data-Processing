# BD05 — Large-Scale Weather and Climate Data Processing

## Problem

Process a multi-year, multi-station weather observation extract to produce
climate summaries, extremes counts, seasonal patterns, and spatial
(station) aggregates using **multi-node PySpark** (course lab: 3-node
Spark standalone on Codespaces). Solo/CI default remains `local[n]` until
`BD05_ALLOW_CLUSTER=1` + `BD05_SPARK_MASTER=spark://…` are set.

## Scope

- Source: NOAA GHCN-Daily `by_year` CSV.gz + station inventory
- Teaching subset: 25 US stations × years 2020–2024 (configurable)
- Harmonise units (tenths °C → °C; tenths mm → mm) and QC flags
- Monthly/annual/seasonal aggregates; percentiles; threshold counts
- Pandas/DuckDB baseline parity on a bounded sample
- **Descriptive climate only — no causal attribution**

## Honest scale

Full GHCN-Daily is planetary and multi-decade. This package downloads
multi-year global `by_year` files (large on disk) then filters to a
documented station/element subset before Spark aggregations. Course
projects apply the data on a **multi-node Spark standalone** cluster;
measure real executor usage and never invent speedups.

## Minimum outputs

Spark pipeline, curated Parquet, climate aggregates, benchmarks, tests,
academic report with real run numbers.
