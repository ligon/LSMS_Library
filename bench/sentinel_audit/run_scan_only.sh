#!/bin/bash
# Re-scan the already fetched private L1 with xlrd available (old binary
# workbooks), N shards, merge with containers and label text.
set -uo pipefail
N=${N:-22}
TAG=${TAG:-v2}
export PYTHONPATH=$PYTHONPATH:/local/job$SLURM_JOB_ID/sue1983-site
PARTS=$TMPDIR/parts-$TAG
mkdir -p "$PARTS" "$SUE_OUT/logs-$TAG"
python -c "import xlrd, bench.sentinel_audit.scan as s; print('driver: xlrd', xlrd.__version__, s.__file__)"
echo "driver: start $(date -Is) N=$N data=$LSMS_DATA_DIR commit=$(git log -1 --format=%h)"
for ((k=0; k<N; k++)); do
  /usr/bin/time -v python -m bench.sentinel_audit.scan --out-dir "$PARTS/part-$k" \
    --shard $k/$N --label-text > "$SUE_OUT/logs-$TAG/scan-$k.log" 2>&1 &
done
wait
echo "driver: scan done $(date -Is)"
/usr/bin/time -v python -m bench.sentinel_audit.scan --out-dir "$SUE_OUT/native-fields-$TAG" \
  --containers --merge $(for ((k=0; k<N; k++)); do echo "$PARTS/part-$k"; done) \
  > "$SUE_OUT/logs-$TAG/merge.log" 2>&1
echo "driver: merge rc=$? $(date -Is)"
