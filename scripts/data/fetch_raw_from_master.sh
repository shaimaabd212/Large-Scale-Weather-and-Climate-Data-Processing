#!/usr/bin/env bash
# Milestone 2, Step 2.3 — run on CS-B and CS-C while A runs serve_raw_cache.sh.
# Copies A's GHCN cache to the SAME absolute path ($HOME/bdcache/ghcn) and
# verifies every file against A's SHA256SUMS.
source "$(dirname "${BASH_SOURCE[0]}")/../cluster/common.sh"
require_placeholders_filled
CACHE="$BDCACHE/ghcn"; mkdir -p "$CACHE"; cd "$CACHE"
NODE="$(hostname)"
curl -fsS -o SHA256SUMS "http://$HOST_A:8000/SHA256SUMS" || die "A is not serving — run serve_raw_cache.sh on CS-A"
while read -r _sum file; do
  f="${file#./}"
  if [[ -f "$f" ]] && sha256sum --status -c <(grep -F " $file" SHA256SUMS); then
    log "already have $f"; continue
  fi
  log "fetching $f"; curl -fS -o "$f" "http://$HOST_A:8000/$f"
done < SHA256SUMS
log "Verifying checksums on $NODE"
sha256sum -c SHA256SUMS | tee "$REPO_ROOT/outputs/tables/ghcn_checksum_verify_${NODE}.txt"
log "Absolute path on this node: $CACHE   (must equal CS-A's)"
log "Saved outputs/tables/ghcn_checksum_verify_${NODE}.txt — commit it as Milestone 2 evidence."
