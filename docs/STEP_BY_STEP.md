# BD05 — Step-by-step plan for the 3-node lab

Follows `BD05_5_Milestone_Student_Project_Guide.docx`. Each step says **who** runs it.

| Node | Student | Runs |
|---|---|---|
| **CS-A** | A | Spark Master · HDFS NameNode · Python driver (`run_project.py`) |
| **CS-B** | B | Spark Worker 1 · HDFS DataNode |
| **CS-C** | C | Spark Worker 2 · HDFS DataNode |

## Two choices, already made in this repo

1. **Each node is a GitHub Codespace** (2-core / 8 GB), as the guide assumes. Your own laptop
   only runs a browser or VS Code, so a 4 GB laptop is fine for A.
2. **The Codespaces reach each other over Tailscale.** Codespaces cannot open raw TCP ports to
   each other, and Spark needs 7077 plus random executor and driver ports. Tailscale gives every
   Codespace a private `100.x.y.z` address that the other two can reach on any port.
3. **The Spark lake is in HDFS** (`hdfs://HOST_A:9000/bd05`). Copying the input files to every
   node (guide step 2.3) only makes *reads* work. On a multi-node cluster, the executors on B and
   C also *write* silver and gold to their own disks. The driver on A then can't read them back,
   so the run fails. A small HDFS (NameNode on A, DataNodes on B and C) gives all three nodes one
   shared path. In local mode (tests), nothing changes: the lake stays in `~/bdcache`.

---

## Milestone 1: Codespaces, roles, scaffold (60–90 min)

**A**
1. Push this repo, then go to GitHub → *Settings → Collaborators* and add B and C with **Write** access.
2. Create a free account at <https://tailscale.com>, then go to *Settings → Keys → Generate auth key*
   (Reusable: on). Send the `tskey-auth-…` key to B and C **privately** (it must never go in git).

**A, B, C** (each from their own GitHub account)
1. On the repo page: *Code → Codespaces → Create codespace on main*. Rename it
   `bd05-cs-a` / `bd05-cs-b` / `bd05-cs-c`.
   The devcontainer installs JDK 17 + 11, creates `.venv` and installs `requirements.txt`
   automatically (`scripts/setup/node_setup.sh`). Wait for it to finish.
2. Set *GitHub → Settings → Codespaces → Default idle timeout* to **120 min**. Otherwise the
   cluster dies when a node goes idle.
3. In a terminal:
   ```bash
   uname -a
   source .venv/bin/activate
   java -version; python -c "import pyspark; print(pyspark.__version__)"   # must be 4.3.0 on all three
   python -c "from bd05.spark_session import build_spark; print('ok')"
   pytest -q                                                                # local gateway check
   sudo tailscale up --authkey=tskey-auth-XXXX --hostname=bd05-cs-a          # -b / -c on the others
   tailscale ip -4                                                          # send this IP to A
   ```

**A**: put the three IPs into [config/cluster.env](../config/cluster.env) (`HOST_A`, `HOST_B`, `HOST_C`),
then commit and push. **B, C**: run `git pull`.

**C**: fill in [docs/lab_roles.md](lab_roles.md) with names, IPs and the version lines printed by
`node_setup.sh`.

✅ Exit: three Codespaces show the same `JAVA_HOME` and pyspark 4.3.0, `tailscale ping <other IP>` works,
and `lab_roles.md` is committed.

---

## Milestone 2: Download GHCN and share it (90–120 min)

**A**
```bash
source .venv/bin/activate
python scripts/download_data.py     # ~1 GB download, then a pure-Python filter of ~185M lines (20–40 min)
python scripts/validate_data.py     # must print "status": "PASS"
bash scripts/data/serve_raw_cache.sh   # writes SHA256SUMS and serves ~/bdcache/ghcn over Tailscale
```
Fill in [docs/lab_station_list.md](lab_station_list.md) (years, 25 stations, elements, QC policy).

**B and C** (while A is serving)
```bash
bash scripts/data/fetch_raw_from_master.sh   # copies to the SAME path ~/bdcache/ghcn and checks sha256
```
Every line must say `OK`. Commit `outputs/tables/ghcn_checksum_verify_<host>.txt`.

**C**: write [docs/lab_data_protocol.md](lab_data_protocol.md) (paths, checksums, and the HDFS reason).

✅ Exit: `validate_data.py` passes, the checksums match on A, B and C, and
`outputs/tables/data_manifest.json` is committed.

---

## Milestone 3: Spark standalone cluster (90–120 min)

**A, B, C** (all three)
```bash
bash scripts/cluster/install_spark.sh    # Spark 4.3.0 = same version as pyspark; writes spark-env.sh
bash scripts/cluster/install_hadoop.sh   # HDFS for the shared lake
source ~/.bashrc
spark-submit --version
```

**A**
```bash
bash scripts/cluster/start_master.sh     # NameNode (formats once) + Spark Master
```
Open the **Ports** tab → 8080 (Master UI). It shows *Alive Workers: 0* until B and C start.

**B and C**
```bash
bash scripts/cluster/start_worker.sh     # DataNode + Worker; must print "Successfully registered with master"
```

**Anyone**: run `bash scripts/cluster/status.sh`. It must show **aliveworkers: 2** and **Live datanodes (2)**.

**A**
```bash
bash scripts/cluster/run_pi.sh           # "Pi is roughly 3.14…"; executors appear on B and C in the UI
```
Take screenshots of the Master UI (2 workers) and the Pi app's executors and save them in `report/figures/`.
Fill in [docs/lab_cluster.md](lab_cluster.md).

✅ Exit: Alive Workers = 2, Pi succeeded, `lab_cluster.md` committed.

---

## Milestone 4: Run BD05 on the cluster (90–120 min)

**A** (B and C keep their workers running)
```bash
source .venv/bin/activate
source scripts/cluster/driver_env.sh     # BD05_ALLOW_CLUSTER=1, BD05_SPARK_MASTER, BD05_DRIVER_HOST, BD05_LAKE_URI
python scripts/run_project.py
```
The run ends by printing every executor with its task count. B's and C's IPs must have `tasks > 0`.

While it runs:
- **A**: Master UI :8080 shows workers busy and cores in use.
- **B**: `tail -f ~/bdcache/spark-work/app-*/*/stderr` shows tasks arriving on the worker.
- **C**: Application UI :4040 → **Executors** and **Stages** tabs. Screenshot both and save them in `report/figures/`.

Then for an honest comparison, **A** runs the same job in local mode:
```bash
unset BD05_ALLOW_CLUSTER BD05_SPARK_MASTER BD05_DRIVER_HOST BD05_LAKE_URI
python scripts/run_project.py
```

Evidence to commit (all written by the pipeline):

| File | Shows |
|---|---|
| `outputs/benchmarks/runs.csv` | one row per run: master, executors, tasks on workers, stage wall times |
| `outputs/benchmarks/cluster_evidence_cluster.json` | executors on B/C with completed task counts |
| `outputs/benchmarks/partition_benchmark_{cluster,local}.json` | measured benchmark timings |
| `outputs/tables/*.csv`, `climate_kpis.json`, `baseline_parity.json` | domain outputs |
| `outputs/figures/*.png` (also in `report/figures/`) | figures |

> If the cluster is slower than local, that is a valid result. The data is small (25 stations),
> so network and scheduling overhead dominate. Write down the real numbers. The `ingest_bronze_python`
> stage is single-node Python on A in both modes, so report it separately.

✅ Exit: the pipeline completed with `spark://HOST_A:7077`, executors on B and C ran tasks, and the
outputs and timings are committed.

---

## Milestone 5: Failure drill, tests, report, demo (90–120 min)

**Failure drill** (the instructor chooses whether the job is idle or mid-run)
1. **A**: start `python scripts/run_project.py` with the cluster env set.
2. **B**: `bash scripts/cluster/stop_worker.sh --spark-only` (the DataNode stays up, so HDFS keeps working).
3. Everyone: Master UI → Alive Workers drops to 1, and the lost tasks are re-run on C.
4. **B**: `bash scripts/cluster/start_worker.sh` → Alive Workers = 2 again. B saves the worker log lines.

**Validate and test with the cluster env unset** (A)
```bash
unset BD05_ALLOW_CLUSTER BD05_SPARK_MASTER BD05_DRIVER_HOST BD05_LAKE_URI
python scripts/validate_data.py
pytest -q
```

**Report**: fill in [report/final_report.md](../report/final_report.md) with names, MASTER_URL, worker
count, measured timings, data volume and multi-node evidence. A writes the architecture and cluster
sections, B the data and cleaning sections, and C the results, ethics and demo.

**8-minute demo** (C keeps time)

| Time | Who | What |
|---|---|---|
| 0:00–1:00 | A | multi-node climate goal; descriptive-only disclaimer |
| 1:00–3:00 | A | Master UI with 2 workers; Pi or a previous job |
| 3:00–5:30 | A + B | cluster run (`driver_env.sh` + `run_project.py`); B narrates worker activity |
| 5:30–7:00 | C | aggregates, figures, `runs.csv` measured timings |
| 7:00–8:00 | all | missing ≠ zero; no causal claims; what multi-node showed |

---

## Every session (Codespaces stop when idle)

1. Start all three Codespaces. If `tailscale ip -4` fails, run `sudo tailscale up` again (the IP usually stays the same).
2. **A**: `bash scripts/cluster/start_master.sh`. **B and C**: `bash scripts/cluster/start_worker.sh`.
3. Anyone: `bash scripts/cluster/status.sh`.
4. When finished: **B and C** run `stop_worker.sh` and **A** runs `stop_master.sh`. Then stop the Codespaces to save quota.

## Troubleshooting

| Symptom | Fix |
|---|---|
| Worker log: `Failed to connect to master` | `tailscale ping $HOST_A`; is `start_master.sh` running? Are the IPs in `cluster.env` current and pulled? |
| App hangs at *Initial job has not accepted any resources* | Workers are busy or have too little memory. Check Alive Workers and cores in the UI. Lower `BD05_EXECUTOR_MEMORY` to `512m` |
| Executors start then die: `Failed to connect to <A>:<port>` | Driver host is wrong. Run `source scripts/cluster/driver_env.sh` again (`BD05_DRIVER_HOST` = A's Tailscale IP) |
| `InvalidClassException` / serialVersionUID errors | Version mismatch. pyspark and `/opt/spark` must both be 4.3.0 on every node |
| `Live datanodes (0)` | Run `start_worker.sh` on B/C. If you re-formatted the NameNode, delete `~/bdcache/hdfs/data` on B and C (clusterID mismatch) |
| Warning `Cluster master ... with a LOCAL lake` | You forgot `source scripts/cluster/driver_env.sh` (`BD05_LAKE_URI` is unset) |
| `tailscale ping` works but `nc -vz HOST_A 7077` fails | Tailscale is in userspace mode (no `/dev/net/tun`). Rebuild the Codespace (*Command Palette → Codespaces: Rebuild Container*) so `runArgs` applies, then `sudo tailscale up` again |
| Codespace RAM is full on A | `export BD05_DRIVER_MEMORY=1g` before the run |

## Not using Codespaces?

The same scripts work on Ubuntu 24.04, either in WSL2 or in a VM. The rules:
- Use the same Linux user on all three machines and clone the repo to the **same absolute path**.
  The executors use `<repo>/.venv/bin/python`.
- Install Tailscale inside each Linux environment.
- On a 4 GB master, use `export BD05_DRIVER_MEMORY=1g` and close other programs.
