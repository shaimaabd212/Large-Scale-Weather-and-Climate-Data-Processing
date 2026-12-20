# Cluster record (owner: Student A)

| Item | Value |
|---|---|
| HOST_A (Tailscale IP) | 100.… |
| MASTER_URL | spark://100.…:7077 |
| Master UI | http://localhost:8080 on A's laptop |
| Application UI | http://localhost:4040 on A's laptop (while a job runs) |
| HDFS | hdfs://100.…:9000 · UI :9870 |
| Spark version (A/B/C) | 4.3.0 / 4.3.0 / 4.3.0 |
| Hadoop version | 3.4.2 |
| Java | Spark: 17 · HDFS daemons: 11 |
| Worker resources | 2 cores · 2 GB each |
| Nodes | 3 Windows laptops, WSL2 Ubuntu 24.04, repo at /opt/bd05 |
| Network | Tailscale inside WSL (WSL NAT + Spark random ports rule out plain LAN IPs) |

## Proofs
- [ ] `status.sh` → aliveworkers: 2, Live datanodes (2) (paste output below)
- [ ] Pi job: `Pi is roughly …` (outputs/benchmarks/pi_cluster.log)
- [ ] Screenshot: Master UI with 2 workers → `report/figures/master_ui_2_workers.png`
- [ ] Screenshot: Pi executors on B and C → `report/figures/pi_executors.png`

```
(paste status.sh output)
```
