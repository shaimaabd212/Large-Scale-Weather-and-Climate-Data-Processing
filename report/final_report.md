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
| local | local[2] | 0 | 0 | | | |
| cluster | spark://…:7077 | 2 | | | | |

(from `outputs/benchmarks/runs.csv`; screenshots of Executors/Stages tabs)

Interpretation — measured, not invented. If the cluster was slower on this small subset, say why.

## 6. Validation
- Baseline parity vs pandas / DuckDB (`baseline_parity.json`).
- `validate_data.py` PASS and `pytest -q` green with cluster env unset.

## 7. Operations drill (B)
- Worker stopped at _time_; Alive Workers 2 → 1 → 2; what Spark did with lost tasks.

## 8. Limitations and ethics
- Teaching subset; ingest filter is single-node Python; descriptive only; missing ≠ zero.

## References
Menne, M.J. et al. (2012) *Global Historical Climatology Network – Daily (GHCN-Daily), Version 3*. NOAA NCDC.
