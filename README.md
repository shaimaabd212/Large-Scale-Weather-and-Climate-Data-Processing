# BD05 — Large-Scale Weather and Climate Data Processing

PySpark processing of NOAA **GHCN-Daily** multi-year observations on a **3-node Spark standalone
cluster**: laptops (WSL2 Ubuntu) and/or GitHub Codespaces, connected by Tailscale, with an HDFS shared lake.

```
        A — Shaima (laptop, WSL)         B — Heba (Codespace)  C — Yasmina (Codespace)
 ┌──────────────────────────────┐      ┌───────────────────┐   ┌───────────────────┐
 │ Spark Master :7077  UI :8080 │◄─────┤ Spark Worker      │   │ Spark Worker      │
 │ HDFS NameNode :9000 UI :9870 │◄─────┤ HDFS DataNode     │   │ HDFS DataNode     │
 │ Driver: run_project.py :4040 │      └───────────────────┘   └───────────────────┘
 └──────────────────────────────┘            ▲  Tailscale private network (100.x)  ▲
```

**👉 Start here: [docs/STEP_BY_STEP.md](docs/STEP_BY_STEP.md)**. It covers all five milestones and says who runs what.

## Team

| Node | Student | Machine | Tailscale IP | Runs |
|---|---|---|---|---|
| A | Shaima | Laptop, WSL2 Ubuntu 24.04 | 100.84.124.125 | Spark Master, HDFS NameNode, driver (`run_project.py`) |
| B | Heba | GitHub Codespace | 100.98.219.87 | Spark Worker, HDFS DataNode |
| C | Yasmina | GitHub Codespace | 100.90.232.105 | Spark Worker, HDFS DataNode |

Status updates between the three of us (and our agents): [docs/TEAM_LOG.md](docs/TEAM_LOG.md).

## Pipeline

| Step | Code | Output |
|---|---|---|
| Download + bronze filter (Python, on A) | `scripts/download_data.py` → `src/bd05/ingest.py` | `/opt/bdcache/ghcn`, bronze Parquet, `outputs/tables/data_manifest.json` |
| Clean: units, Q-flags, plausibility | `src/bd05/clean.py` | silver `observations_long`, `rejected`, `daily` (partitioned year/station) |
| Aggregates + Spark SQL KPIs | `src/bd05/aggregates.py` | gold monthly / annual / seasonal / station, `climate_kpis.json` |
| Benchmarks | `src/bd05/benchmark.py` | `outputs/benchmarks/*` |
| pandas / DuckDB parity | `src/bd05/baseline.py` | `baseline_parity.json` |
| Figures | `src/bd05/viz.py` | `outputs/figures/`, `report/figures/` |
| Shared lake + executor evidence | `src/bd05/lake.py` | `cluster_evidence_*.json`, `runs.csv` |

## Run

```bash
source .venv/bin/activate

# local[2] (default — tests, solo work)
python scripts/download_data.py && python scripts/validate_data.py
python scripts/run_project.py
pytest -q

# 3-node cluster (on A, after Milestone 3)
source scripts/cluster/driver_env.sh   # BD05_ALLOW_CLUSTER=1, BD05_SPARK_MASTER, BD05_DRIVER_HOST, BD05_LAKE_URI
python scripts/run_project.py
```

## Layout

```
.devcontainer/   Codespace setup for B/C if they don't use a laptop
config/          config.yaml (analysis) · cluster.env (node IPs, versions, resources)
src/bd05/        PySpark package
scripts/         download/validate/run_project.py · setup/ · cluster/ · data/
tests/           pytest (local mode only)
docs/            STEP_BY_STEP.md · lab_roles · lab_station_list · lab_data_protocol · lab_cluster
outputs/         tables/ figures/ benchmarks/ (committed evidence) · logs/ (ignored)
report/          final_report.md · figures/
```

## Ground rules (from the course guide)
- Descriptive climate statistics only. No causal attribution. **Missing ≠ zero.**
- Never invent speedups. Report measured wall time, even when the cluster is slower.

Data: NOAA NCEI GHCN-Daily, public domain. Menne, M.J. et al. (2012), *GHCN-Daily, Version 3*.
