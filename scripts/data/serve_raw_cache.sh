#!/usr/bin/env bash
# Milestone 2, Step 2.3 — run on CS-A AFTER `python scripts/download_data.py`.
# Writes SHA256SUMS for the GHCN cache and serves it over the Tailscale network
# so B and C can copy it to the SAME absolute path. Ctrl+C when both are done.
source "$(dirname "${BASH_SOURCE[0]}")/../cluster/common.sh"
require_placeholders_filled
CACHE="$BDCACHE/ghcn"
[[ -d "$CACHE" ]] || die "$CACHE not found — run python scripts/download_data.py first"
cd "$CACHE"
sha256sum ./*.csv.gz ghcnd-stations.txt > SHA256SUMS
cp SHA256SUMS "$REPO_ROOT/outputs/tables/ghcn_SHA256SUMS_A.txt"
log "Checksums (also saved to outputs/tables/ghcn_SHA256SUMS_A.txt):"; cat SHA256SUMS
log "Serving $CACHE on http://$HOST_A:8000 — tell B and C to run scripts/data/fetch_raw_from_master.sh"
"$VENV_PY" -m http.server 8000 --bind "$HOST_A" --directory "$CACHE"
