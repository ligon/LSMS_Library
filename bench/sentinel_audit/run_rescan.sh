#!/bin/bash
# Issue 1983 phase 1: fetch every opened blob into this step's PRIVATE data
# root, scan in N shards, merge with containers and label text.
# Runs from the clone (cwd) under step.sh, which sets LSMS_DATA_DIR, TMPDIR, SUE_OUT.
set -uo pipefail
N=${N:-22}
PARTS=$TMPDIR/parts
mkdir -p "$PARTS" "$SUE_OUT/logs"
echo "driver: start $(date -Is) N=$N data=$LSMS_DATA_DIR commit=$(git log -1 --format=%h)"
for ((k=0; k<N; k++)); do
  python -m bench.sentinel_audit.fetch --out-dir "$SUE_OUT/fetch/part-$k" --shard $k/$N \
    > "$SUE_OUT/logs/fetch-$k.log" 2>&1 &
done
wait
echo "driver: fetch done $(date -Is) data_bytes=$(du -sb "$LSMS_DATA_DIR" | cut -f1)"
for ((k=0; k<N; k++)); do
  /usr/bin/time -v python -m bench.sentinel_audit.scan --out-dir "$PARTS/part-$k" \
    --shard $k/$N --label-text > "$SUE_OUT/logs/scan-$k.log" 2>&1 &
done
wait
echo "driver: scan done $(date -Is)"
ls -d "$PARTS"/part-*/summary.json | wc -l
/usr/bin/time -v python -m bench.sentinel_audit.scan --out-dir "$SUE_OUT/native-fields" \
  --containers --merge $(for ((k=0; k<N; k++)); do echo "$PARTS/part-$k"; done) \
  > "$SUE_OUT/logs/merge.log" 2>&1
echo "driver: merge rc=$? $(date -Is)"
