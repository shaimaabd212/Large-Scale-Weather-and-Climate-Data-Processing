# Lab roles (owner: Student C)

| Node | Student | Role | Tailscale IP | Machine |
|---|---|---|---|---|
| bd05-a | _name_ (GitHub `shaimaabd212`) | Spark Master + HDFS NameNode + Driver | 100.84.124.125 | Laptop, Windows 11 + WSL2 Ubuntu 24.04.3, 16 threads, WSL RAM 7.8 GB |
| bd05-b | _name_ | Spark Worker 1 + HDFS DataNode | 100.98.219.87 | GitHub Codespace (Ubuntu 24.04 devcontainer) |
| bd05-c | _name_ | Spark Worker 2 + HDFS DataNode | 100.90.232.105 | GitHub Codespace (Ubuntu 24.04 devcontainer) |

## Environment parity (lines printed by `scripts/setup/node_setup.sh`)

| | A | B | C |
|---|---|---|---|
| OS / kernel | Ubuntu 24.04.3 LTS · Linux 6.6.87.2-microsoft-standard-WSL2 x86_64 | Linux 6.8.0-1073-azure x86_64 | |
| JAVA_HOME | /usr/lib/jvm/java-17-openjdk-amd64 |/usr/lib/jvm/java-17-openjdk-amd64 | |
| Python | 3.12.3 | Python 3.12.3 | |
| venv path | /opt/bd05/.venv | /opt/bd05/.venv (via link) | |
| pyspark | 4.3.0 | 4.3.0 | |
| Spark binary (`spark-submit --version`) | _A: after install_spark.sh_ | 4.3.0 | |
| Hadoop | _A: after install_hadoop.sh_ | 3.4.2 | |

## Network checks
- [x] A ↔ B: `tailscale ping 100.98.219.87` from A → pong via DERP(fra), 125 ms (no direct path)
- [x] B → A TCP on Spark port: `curl http://100.84.124.125:7077/` from B → `200` (test HTTP listener on A)
- [x] B: Tailscale in kernel mode (`tailscale0` interface present with 100.98.219.87)
- [x] A ↔ C: `tailscale ping 100.90.232.105` from A → pong via DERP(ams), 108–129 ms (no direct path)

## Worker checklist (Student B)
- [x] Repo at `/opt/bd05` (link to the Codespace workspace)
- [x] pyspark version matches A (4.3.0)
- [x] `tailscale ping 100.84.124.125` works
- [ ] `nc -vz 100.84.124.125 7077` open (after A starts the master)
