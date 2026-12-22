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

## Proofs
- [ ] `status.sh` → aliveworkers: 2, Live datanodes (2) (paste output below)
- [ ] Pi job: `Pi is roughly …` (outputs/benchmarks/pi_cluster.log)
- [ ] Screenshot: Master UI with 2 workers → `report/figures/master_ui_2_workers.png`
- [ ] Screenshot: Pi executors on B and C → `report/figures/pi_executors.png`

```
(paste status.sh output)
```
