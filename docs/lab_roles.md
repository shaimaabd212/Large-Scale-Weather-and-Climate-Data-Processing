# Lab roles (owner: Student C)

| Codespace | Student | Role | Tailscale IP | GitHub user |
|---|---|---|---|---|
| bd05-cs-a | _name_ | Spark Master + HDFS NameNode + Driver | 100.… | … |
| bd05-cs-b | _name_ | Spark Worker 1 + HDFS DataNode | 100.… | … |
| bd05-cs-c | _name_ | Spark Worker 2 + HDFS DataNode | 100.… | … |

## Environment parity (paste the lines printed by `scripts/setup/node_setup.sh`)

| | CS-A | CS-B | CS-C |
|---|---|---|---|
| `uname -a` | | | |
| JAVA_HOME | | | |
| Python | | | |
| venv path | | | |
| pyspark | 4.3.0 | 4.3.0 | 4.3.0 |
| Spark binary (`spark-submit --version`) | | | |

## Worker checklist (Student B)
- [ ] Repo cloned, `.venv` at the same absolute path as A
- [ ] pyspark version matches A
- [ ] `tailscale ping <HOST_A>` works
- [ ] `nc -vz <HOST_A> 7077` open (after A starts the master)
