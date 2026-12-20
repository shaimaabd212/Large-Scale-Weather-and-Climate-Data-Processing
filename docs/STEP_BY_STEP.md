# BD05 — Step-by-step plan for the 3-node lab

Follows `BD05_5_Milestone_Student_Project_Guide.docx`. Each step says **who** runs it.

| Node | Student | Runs |
|---|---|---|
| **A** (A's laptop, WSL) | A | Spark Master · HDFS NameNode · Python driver (`run_project.py`) |
| **B** (laptop *or* Codespace) | B | Spark Worker 1 · HDFS DataNode |
| **C** (laptop *or* Codespace) | C | Spark Worker 2 · HDFS DataNode |

> The guide assumes three Codespaces (CS-A/B/C). A uses a laptop; B and C may each pick a
> laptop **or** a Codespace — any mix works, because every node joins the same Tailscale network
> and sees the repo at `/opt/bd05`. Wherever the guide says CS-A, read "A's node".

## Decisions already made in this repo

1. **Each node is WSL2 Ubuntu 24.04 on a Windows laptop.** All commands run *inside WSL*.
   The repo is cloned to **`/opt/bd05`** and the data lives in **`/opt/bdcache`** on all three
   laptops. Spark needs identical absolute paths, and putting them under `/opt` makes that
   independent of each student's Linux username.
2. **The laptops reach each other over Tailscale, installed inside WSL.** WSL sits behind its
   own NAT and Spark uses many random ports, so plain Wi-Fi IPs don't work reliably. Tailscale
   gives each WSL a private `100.x.y.z` address that the other two can reach on any port, even
   on different networks.
3. **The Spark lake is in HDFS** (`hdfs://HOST_A:9000/bd05`). Copying the input files to every
   node (guide step 2.3) only makes *reads* work. On a multi-node cluster, the executors on B and
   C also *write* silver and gold to their own disks. The driver on A then can't read them back,
   so the run fails. A small HDFS (NameNode on A, DataNodes on B and C) gives all three nodes one
   shared path. In local mode (tests), nothing changes.

---

## Milestone 1: Laptops, roles, scaffold (60–90 min)

**A** (once)
1. Push this repo, then go to GitHub → *Settings → Collaborators* and add B and C with **Write** access.
2. Create a free account at <https://tailscale.com>, then go to *Settings → Keys → Generate auth key*
   (Reusable: on). Send the `tskey-auth-…` key to B and C **privately** (it must never go in git).

**Students on a Codespace (B and/or C)**
1. On the GitHub repo page: *Code → Codespaces → Create codespace on main*. Wait for the setup to
   finish. It runs `scripts/setup/node_setup.sh` automatically (JDK, Tailscale, `.venv`, and the
   `/opt/bd05` → repo link).
2. Go to *GitHub → Settings → Codespaces → Default idle timeout* and set **120 min**. Otherwise the
   worker disappears mid-session. The free quota is about 60 hours a month on a 2-core machine, so
   **stop the Codespace** after each session.
3. In the Codespace terminal:
   ```bash
   source .venv/bin/activate
   python -c "import pyspark; print(pyspark.__version__)"    # must be 4.3.0
   readlink -f /opt/bd05                                      # must print /workspaces/<repo>
   pytest -q
   sudo tailscale up --authkey=tskey-auth-XXXX --hostname=bd05-b   # or bd05-c
   tailscale ip -4                                            # send this IP to A
   ```
   Then skip to "**A**: put the three IPs…" below.

**Students on a laptop (A, and B/C if not on a Codespace)**
1. Make sure WSL Ubuntu is installed. In Windows PowerShell: `wsl --install -d Ubuntu-24.04`
   (skip this if you already have it). Then open the **Ubuntu** terminal. *Everything below runs there.*
2. Make sure systemd is on, which Tailscale needs: `cat /etc/wsl.conf` must contain
   `[boot]` and `systemd=true`. If it doesn't, add those lines, run `wsl --shutdown` in PowerShell
   and reopen Ubuntu.
3. If the laptop has **4 GB RAM**: in Windows, create `C:\Users\<you>\.wslconfig` with
   `[wsl2]` and `memory=3GB` on separate lines, then run `wsl --shutdown`. (By default WSL gets only half of the RAM.)
4. Clone to the shared path and set up:
   ```bash
   sudo mkdir -p /opt/bd05 && sudo chown $USER /opt/bd05
   git clone https://github.com/shaimaabd212/Large-Scale-Weather-and-Climate-Data-Processing.git /opt/bd05
   cd /opt/bd05
   bash scripts/setup/node_setup.sh        # JDK 17 + 11, Tailscale, /opt/bdcache, .venv, pip install
   source ~/.bashrc && source .venv/bin/activate
   python -c "import pyspark; print(pyspark.__version__)"   # must be 4.3.0 on all three
   pytest -q                                                 # local gateway check
   sudo tailscale up --authkey=tskey-auth-XXXX --hostname=bd05-a   # bd05-b / bd05-c on the others
   tailscale ip -4                                           # send this IP to A
   ```
   To edit code from Windows, run `code /opt/bd05` inside Ubuntu. That opens VS Code in WSL mode.

   **Or keep your existing Windows clone and VS Code window.** In the VS Code terminal, type `wsl`.
   The prompt changes to `you@pc:/mnt/c/...$`. Then run `bash scripts/setup/node_setup.sh`, which
   links `/opt/bd05` to that folder, and work from `cd /opt/bd05`. This is a bit slower (files are on
   the Windows disk), but you keep the Windows VS Code and git you already use.

**A**: put the three IPs into [config/cluster.env](../config/cluster.env) (`HOST_A`, `HOST_B`, `HOST_C`).
If B's or C's laptop has 4 GB, also set `WORKER_MEMORY=1g`. Commit and push. **B, C**: run `git pull`.

**C**: fill in [docs/lab_roles.md](lab_roles.md) with names, IPs and the version lines printed by
`node_setup.sh`.

✅ Exit: all three laptops show the same `JAVA_HOME`, pyspark 4.3.0 and repo path `/opt/bd05`,
`tailscale ping <other IP>` works, and `lab_roles.md` is committed.

---

## Milestone 2: Download GHCN and share it (90–120 min)

**A**
```bash
source .venv/bin/activate
python scripts/download_data.py     # ~1 GB download, then a pure-Python filter of ~185M lines (20–40 min)
python scripts/validate_data.py     # must print "status": "PASS"
bash scripts/data/serve_raw_cache.sh   # writes SHA256SUMS and serves /opt/bdcache/ghcn over Tailscale
```
Fill in [docs/lab_station_list.md](lab_station_list.md) (years, 25 stations, elements, QC policy).

**B and C** (while A is serving)
```bash
bash scripts/data/fetch_raw_from_master.sh   # copies to the SAME path /opt/bdcache/ghcn and checks sha256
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
Open <http://localhost:8080> in the Windows browser on A's laptop (Master UI). It shows *Alive Workers: 0* until B and C start.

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
- **B**: `tail -f /opt/bdcache/spark-work/app-*/*/stderr` shows tasks arriving on the worker.
- **C**: Application UI <http://localhost:4040> (on A's screen) → **Executors** and **Stages** tabs. Screenshot both and save them in `report/figures/`.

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

## Every cluster session

1. Laptops: plugged in, **sleep disabled**, and an **Ubuntu terminal kept open** (WSL shuts
   down when no terminal is open). Codespaces: start them from github.com/codespaces.
   On every node, check `tailscale ip -4`; if it fails, run `sudo tailscale up`. The IP usually stays
   the same; if it changes, update `cluster.env`.
2. **A**: `bash scripts/cluster/start_master.sh`. **B and C**: `bash scripts/cluster/start_worker.sh`.
3. Anyone: `bash scripts/cluster/status.sh`.
4. When finished: **B and C** run `stop_worker.sh`, then **A** runs `stop_master.sh`. Codespace users then **stop their Codespace**.

## Troubleshooting

| Symptom | Fix |
|---|---|
| Worker log: `Failed to connect to master` | `tailscale ping $HOST_A`; is `start_master.sh` running? Are the IPs in `cluster.env` current and pulled? |
| App hangs at *Initial job has not accepted any resources* | Workers are busy or have too little memory. Check Alive Workers and cores in the UI. Lower `BD05_EXECUTOR_MEMORY` to `512m` |
| Executors start then die: `Failed to connect to <A>:<port>` | Driver host is wrong. Run `source scripts/cluster/driver_env.sh` again (`BD05_DRIVER_HOST` = A's Tailscale IP) |
| `InvalidClassException` / serialVersionUID errors | Version mismatch. pyspark and `/opt/spark` must both be 4.3.0 on every node |
| `Live datanodes (0)` | Run `start_worker.sh` on B/C. If you re-formatted the NameNode, delete `/opt/bdcache/hdfs/data` on B and C (clusterID mismatch) |
| Warning `Cluster master ... with a LOCAL lake` | You forgot `source scripts/cluster/driver_env.sh` (`BD05_LAKE_URI` is unset) |
| Codespace: `tailscale ping` works but `nc -vz HOST_A 7077` fails | Tailscale is in userspace mode. *Command Palette → Codespaces: Rebuild Container*, then `sudo tailscale up` again |
| Codespace: `readlink -f /opt/bd05` prints nothing | Run `bash scripts/setup/node_setup.sh` again |
| `tailscale up`: *failed to connect to local tailscaled* | systemd is off in WSL. Add `[boot]` and `systemd=true` to `/etc/wsl.conf`, run `wsl --shutdown`, reopen Ubuntu |
| Cluster dies after a while | A laptop slept or its WSL shut down. Keep an Ubuntu terminal open and disable sleep |
| Tailscale also installed on Windows itself | Fine, but use the **WSL** IP (`tailscale ip -4` inside Ubuntu) in `cluster.env` |
| A runs out of RAM (`free -m`) | `export BD05_DRIVER_MEMORY=1g` before the run; raise `memory=` in `.wslconfig` |

## Mixing laptops and Codespaces: why it works

- **Network:** Tailscale runs inside WSL on laptops and inside the Codespace (devcontainer feature
  plus `/dev/net/tun`). All nodes share one tailnet through A's auth key.
- **Same Python path:** executors start `/opt/bd05/.venv/bin/python`. On a laptop that is the
  clone, and on a Codespace `node_setup.sh` makes `/opt/bd05` a link to `/workspaces/<repo>`.
  Both use Ubuntu 24.04 and Python 3.12.
- **Same data path:** `/opt/bdcache` exists on every node.
- **UIs:** A opens <http://localhost:8080> / `:4040` / `:9870` in the browser. Codespace users
  can open the same pages at `http://<HOST_A>:8080` only if Tailscale is also installed on their
  own computer; otherwise A shares their screen.
