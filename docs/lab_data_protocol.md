# Shared-data protocol (owner: Student C)

## Rule
Every executor must see the same absolute paths as the driver.

## What we do
| Data | Where | Same on A/B/C? | How |
|---|---|---|---|
| Raw GHCN `by_year/*.csv.gz` + `ghcnd-stations.txt` | `/opt/bdcache/ghcn` | yes | A downloads with `scripts/download_data.py`; B/C verify with `scripts/data/fetch_raw_from_master.sh` (SHA-256 against A) |
| Bronze / silver / gold Parquet lake | `hdfs://100.84.124.125:9000/bd05/...` | yes (one shared namespace) | HDFS: NameNode on A, DataNodes on B and C, replication 2 |
| Project + Python for executors | `/opt/bd05` → `/opt/bd05/.venv/bin/python` | yes | A (laptop, WSL): link to the Windows clone. B (Codespace): link to `/workspaces/Large-Scale-Weather-and-Climate-Data-Processing` |

## Why HDFS and not only copied files
Copying inputs makes **reads** identical everywhere. But Spark executors on B and C **write**
silver/gold partitions to their own disk when the output path is local, and the driver on A can
then not list or read them (only `_SUCCESS` appears on A). A shared filesystem fixes both reads
and writes. In local mode (`BD05_LAKE_URI` unset) the lake stays in `/opt/bdcache/bd05/workdir`.

## How the copies were made
- **A** downloaded from NOAA on 2026-12-21 (13:23–13:43 UTC) with `scripts/download_data.py`.
- **B** (Codespace, fast network) downloaded the same five year files directly from NOAA into
  `/opt/bdcache/ghcn` to avoid pushing ~880 MB through the Tailscale relay (A↔B traffic goes via
  DERP Frankfurt, ~125 ms). `fetch_raw_from_master.sh` then checks every file against A's
  `SHA256SUMS` and re-copies from A only a file that differs.
- **B result (2026-12-21, node `codespaces-a262f3`):** all six files already present and
  identical to A's — `sha256sum -c` printed `OK` for 2020–2024 and `ghcnd-stations.txt`;
  nothing had to be copied from A. Evidence: `outputs/tables/ghcn_checksum_verify_codespaces-a262f3.txt`.
- **C result (2026-12-22, node `codespaces-85474a`, Codespace):** downloaded the five year files
  and the station list directly from NOAA, then `fetch_raw_from_master.sh` → all six files identical
  to A's (`OK`); nothing copied from A. Evidence: `outputs/tables/ghcn_checksum_verify_codespaces-85474a.txt`.

**Milestone 2 complete:** identical raw data at `/opt/bdcache/ghcn` on A, B and C.

## Checksum evidence (Milestone 2.3)
SHA-256 on A (`/opt/bdcache/ghcn`, also in `outputs/tables/ghcn_SHA256SUMS_A.txt` after `serve_raw_cache.sh`):

| File | Bytes | SHA-256 on A | B matches? | C matches? |
|---|---|---|---|---|
| 2020.csv.gz | 173,924,662 | `bac1d6ba080ed666e69fce6266f56a9c0c90252514d391c57776fa935b88d333` | ✅ OK | ✅ OK |
| 2021.csv.gz | 176,931,875 | `1cc515e41c24fa50e965eb5028b15956d23f9f0fa25c3a1f18507700bee88d55` | ✅ OK | ✅ OK |
| 2022.csv.gz | 177,274,980 | `4794ed980ce156d93f0fc86195bef1a370e562ab7db92154db1719eb7a5fdf85` | ✅ OK | ✅ OK |
| 2023.csv.gz | 177,641,623 | `ec177e3947a33bbbbb8e8d165e13de0a3cf339f5231a748c185000b552975b04` | ✅ OK | ✅ OK |
| 2024.csv.gz | 178,086,840 | `09277ff2993b6964906dc87c2a549b9a148fc0e6651c94c1cdf9f41826b9ba89` | ✅ OK | ✅ OK |
| ghcnd-stations.txt | — | `c0269123866a93632092b211a78aa8263a48ebcf8636e361b80351d1b6822056` | ✅ OK | ✅ OK |

Fill B/C from `outputs/tables/ghcn_checksum_verify_<host>.txt` (every line must say `OK`).

## Provenance
`outputs/tables/data_manifest.json`: URLs, byte sizes, SHA-256, access time, rows scanned/kept per year
(190,233,913 lines scanned → 202,497 bronze rows for 25 stations).
