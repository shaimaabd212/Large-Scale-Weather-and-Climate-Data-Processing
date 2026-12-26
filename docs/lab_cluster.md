# Cluster record (owner: Student A)

| Item | Value |
|---|---|
| HOST_A (Tailscale IP) | 100.84.124.125 |
| MASTER_URL | spark://100.84.124.125:7077 |
| Master UI | http://localhost:8080 on A's laptop |
| Application UI | http://localhost:4040 on A's laptop (while a job runs) |
| HDFS | hdfs://100.84.124.125:9000 · UI http://localhost:9870 on A's laptop |
| Spark version (A/B/C) | 4.3.0 / 4.3.0 / _C_ |
| Hadoop version | 3.4.2 |
| Java | Spark: 17 · HDFS daemons: 11 |
| Worker resources | 2 cores · 2 GB each (`config/cluster.env`) |
| Nodes | A: laptop (WSL2 Ubuntu 24.04) · B: GitHub Codespace · C: GitHub Codespace |
| Network | Tailscale inside WSL / Codespace. A↔B goes through the DERP relay in Frankfurt (~125 ms) and A↔C through Amsterdam (~110–130 ms), not direct paths — expect extra latency in cluster timings |

## Proofs (Milestone 3, 2026-12-23)
- [x] `status.sh` → **aliveworkers: 2** (B 100.98.219.87, C 100.90.232.105; 4 cores, 4 GB total), **Live datanodes (2)**
- [x] Pi job (`scripts/cluster/run_pi.sh`, 10 partitions): **Pi is roughly 3.141080**. Executors granted on
      both workers (2 cores, 1 GB each); tasks finished: **4 on B, 6 on C**; job took **26.1 s**
      (log: `outputs/benchmarks/pi_cluster.log`, app `app-20261223180535-0001`)
- [x] Screenshot: Master UI with 2 workers → `report/figures/master_ui_2_workers.png`
      (taken during the 2-worker Pi run: Workers 2 Alive, Cores 4 Total / 4 Used, app-20261223180535-0001 RUNNING)
- Observation: an earlier Pi run with only one worker connected (`app-20261223175848-0000`, 2 cores)
  took 18 s; the 2-worker run (4 cores) took ~26 s. On a tiny job, scheduling + relay latency
  (DERP, ~110–130 ms) outweigh the extra parallelism — reported as measured.
- [ ] Screenshot: Pi executors on B and C → `report/figures/pi_executors.png`

Note: the `DEAD` entry for 100.98.219.87 is B's previous worker registration from before A's WSL
restarted the master (the master keeps dead workers listed for a while). The `ALIVE` one is current.
Lesson: if A's WSL shuts down, the Master and NameNode stop with it → restart with `start_master.sh`
and have both workers run `stop_worker.sh` + `start_worker.sh`.

```
This node: 100.84.124.125   MASTER_URL=spark://100.84.124.125:7077   HDFS=hdfs://100.84.124.125:9000
-- Reachability
  100.84.124.125  ping: ok (this node)
  100.98.219.87   ping: ok via DERP(ams)
  100.90.232.105  ping: ok via DERP(ams)
  100.84.124.125:7077 Connection to 100.84.124.125 7077 port [tcp/*] succeeded!
open
  100.84.124.125:9000 Connection to 100.84.124.125 9000 port [tcp/*] succeeded!
open
-- Spark Master (Alive Workers must be 2)
  status: ALIVE | aliveworkers: 2 | cores: 4 | memory MB: 4096
   worker 100.98.219.87 ALIVE cores 2 mem 2048 
   worker 100.98.219.87 DEAD cores 2 mem 2048    (old registration from before a restart; harmless)
   worker 100.90.232.105 ALIVE cores 2 mem 2048 
-- HDFS (Live datanodes must be 2)
DFS Remaining: 46497361920 (43.30 GB)
Live datanodes (2):
Name: 100.90.232.105:9866 (100.90.232.105)
DFS Remaining: 22401777664 (20.86 GB)
Name: 100.98.219.87:9866 (100.98.219.87)
DFS Remaining: 24095584256 (22.44 GB)
-- Java daemons on this node
614 NameNode
669 Master
```

## Milestone 4: BD05 on the cluster (2026-12-26)
- App `app-20261226135105-0001`, master `spark://100.84.124.125:7077`, lake `hdfs://100.84.124.125:9000/bd05`
- Tasks completed: **B 49, C 67** (116 total, 0 failed); the driver on A ran 0
- 202,497 bronze rows = 202,490 accepted + 7 rejected (Q-flag); 45,638 station-days, 25 stations
- Baseline parity with pandas and DuckDB: see `outputs/tables/baseline_parity.json`
- Stage seconds: clean to silver 130.1, gold 54.1, KPIs 22.4, benchmark 37.2, total 292.1
- Evidence: `outputs/benchmarks/cluster_evidence_cluster.json`, `outputs/benchmarks/runs.csv`,
  `outputs/tables/e2e_results_cluster.json`

**Timing caveat.** The stage timer (monotonic clock) and the log timestamps on A's WSL disagree:
292 s against about 276 s for the whole run, and 3.38 s against about 1.6 s for `count_year_eq_2022`.
Treat single short timings, including the 2.573 full-scan / one-year ratio, as rough. That ratio
measures partition pruning, not cluster speedup.

**Network effect.** On 2026-12-23 all traffic went through a Tailscale relay: copying bronze to HDFS
took 58 to 73 s, workers were lost repeatedly, and no run finished. On 2026-12-26 the links were
direct and the same copy took 4.4 s. Timeouts and HDFS replication (2 to 1) were also changed
between those runs, so the network is not the only difference.

## Milestone 5: worker failure drill (2026-12-26)
- B's worker was stopped mid-job at 14:06:29 and was back at 14:07:45 (76 s); the job finished with
  the same KPIs. Timeline and discussion: `report/final_report.md`, section 7.
- 118 tasks completed (C 52; B 28 before the stop and 38 after); 7 failed reads were retried.
- An earlier stop/start at 14:03:04 to 14:03:21 happened before the job started (idle drill).
- Evidence: `outputs/benchmarks/cluster_evidence_drill.json`, `outputs/tables/e2e_results_drill.json`,
  third row of `outputs/benchmarks/runs.csv`.
