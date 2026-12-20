# Shared-data protocol (owner: Student C)

## Rule
Every executor must see the same absolute paths as the driver.

## What we do
| Data | Where | Same on A/B/C? | How |
|---|---|---|---|
| Raw GHCN `by_year/*.csv.gz` + `ghcnd-stations.txt` | `/opt/bdcache/ghcn` | yes | A downloads; B/C copy with `scripts/data/fetch_raw_from_master.sh` and verify SHA-256 |
| Bronze / silver / gold Parquet lake | `hdfs://HOST_A:9000/bd05/...` | yes (one shared namespace) | HDFS: NameNode on A, DataNodes on B and C, replication 2 |
| Python for executors | `/opt/bd05/.venv/bin/python` | yes | laptops clone to /opt/bd05; Codespaces link /opt/bd05 → /workspaces/<repo> |

## Why HDFS and not only copied files
Copying inputs makes **reads** identical everywhere. But Spark executors on B and C **write**
silver/gold partitions to their own disk when the output path is local, and the driver on A can
then not list or read them (only `_SUCCESS` appears on A). A shared filesystem fixes both reads
and writes. In local mode (`BD05_LAKE_URI` unset) the lake stays in `/opt/bdcache/bd05/workdir`.

## Checksum evidence (Milestone 2.3)
| File | SHA-256 on A | B matches? | C matches? |
|---|---|---|---|
| 2024.csv.gz | | | |

Full files: `outputs/tables/ghcn_SHA256SUMS_A.txt`, `outputs/tables/ghcn_checksum_verify_<host>.txt`.

## Provenance
`outputs/tables/data_manifest.json`: URLs, byte sizes, SHA-256, access time, rows scanned/kept per year.
