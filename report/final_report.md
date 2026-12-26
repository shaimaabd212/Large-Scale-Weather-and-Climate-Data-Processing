# BD05 — Large-Scale Weather and Climate Data Processing on a 3-Node Spark Cluster

**Team:** _Student A_ (Master + Driver) · _Student B_ (Worker 1) · _Student C_ (Worker 2)
**Institution / course:** _…_ · **Date:** _…_

> Descriptive climate statistics only — no causal climate attribution. Missing ≠ zero.

## 1. Problem and data
- NOAA GHCN-Daily `by_year`, years 2020–2024, 25 US stations (all found in the inventory), elements TMAX/TMIN/TAVG/PRCP/SNOW/SNWD.
- Volume: 5 files, 883,859,980 bytes compressed; 190,233,913 lines scanned; 202,497 bronze rows kept
  (missing `-9999` values dropped, never set to zero). Downloaded 2026-12-21 (`data_manifest.json`).

## 2. Architecture (A)
- 3 nodes (laptop WSL2 Ubuntu / Codespace — state which) on Tailscale; Spark 4.3.0 standalone; HDFS 3.4.2 shared lake.
- MASTER_URL `spark://…:7077`, Alive Workers = 2, 2 cores / 2 GB per worker.
- Diagram: ingest (Python on A) → bronze → HDFS → Spark clean → silver (partitioned year/station) → gold.

## 3. Ingestion and cleaning (B)
- Unit harmonisation; QC flag and plausibility rules; accounting table
  (bronze = accepted + rejected; rejected by `qflag` vs `implausible`).

## 4. Results (C)
- Figures from `report/figures/`; KPIs from `climate_kpis.json`; station table.

## 5. Multi-node evidence and performance (A + C)
| Run | Master | Executors on workers | Tasks on workers | clean→silver s | gold s | total s |
|---|---|---|---|---|---|---|
| local (2026-12-26) | local[2] | 0 | 0 | 17.2 | 4.9 | 55.8 |
| cluster (2026-12-26) | spark://100.84.124.125:7077 | 2 | 116 (B 49, C 67; 0 failed) | 130.1 | 54.1 | 292.1 |

(from `outputs/benchmarks/runs.csv`; screenshots of Executors/Stages tabs)

The cluster was slower: 292.1 s against 55.8 s locally, about 5.2 times, with one run of each. The
Spark input is small (202,497 rows, about 0.3 MB of Parquet), so there is little work to share out.
The cluster also pays for traffic between machines (about 60 ms pings) and for writing to HDFS. We
did not measure how much each of these contributes. The setups also differ: local[2] has 2 task
slots on A's laptop, while the cluster has 4 slots on two Codespaces.

## 6. Validation
- Baseline parity vs pandas / DuckDB (`baseline_parity.json`).
- `validate_data.py` PASS and `pytest -q` green with cluster env unset.

## 7. Operations drill (B)
Run on 2026-12-26 during a full pipeline run (`app-20261226140348-0002`; times are A's local time, UTC+2).

| Time | Event |
|---|---|
| 14:06:29 | B's worker stopped during the gold aggregates; Alive Workers 2 → 1 |
| 14:06:25 to 14:07:39 | C kept working; 7 of its HDFS read tasks failed and were retried |
| 14:07:42 | B's DataNode registered again |
| 14:07:45 | B's worker registered again (Alive Workers 2) and received a new executor |
| 14:09:33 | Pipeline finished |

- The KPIs and row accounting were identical to the undisturbed cluster run.
- Total time was 375.2 s against 292.1 s; the gold stage took 144.3 s against 54.1 s (one run of each).
- The failed reads show a limit of our setup. HDFS kept one copy of each block, and B's DataNode was
  also restarted, so files stored only on B could not be read until it returned. Spark's retries
  covered the gap. Two copies (replication 2) should avoid this, at the cost of more network traffic.

## 8. Limitations and ethics
- Teaching subset; ingest filter is single-node Python; descriptive only; missing ≠ zero.

## References
Menne, M.J. et al. (2012) *Global Historical Climatology Network – Daily (GHCN-Daily), Version 3*. NOAA NCDC.
