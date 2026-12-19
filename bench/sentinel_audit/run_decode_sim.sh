#!/bin/bash
# Issue 1983, phase 2: build the tables a tier-A decode could reach, three
# arms, cold, each in its own data root sharing the fetched private L1.
#   base  no decode
#   b     rule (b): variables whose every value label is nonresponse
#   r     (b) plus every variable feeding a YAML output declared int/float
# Run under step.sh.  SETS names the private decode-set directory written by
# `decode_sim.py sets`; L1ROOT the data root holding the fetched dvc-cache.
set -uo pipefail
P=${P:-12}
SETS=${SETS:?decode-set directory}
L1ROOT=${L1ROOT:?data root holding dvc-cache}
W=$PWD
J=/local/job$SLURM_JOB_ID
echo "driver: start $(date -Is) commit=$(git log -1 --format=%h) P=$P"
[ -d "$L1ROOT/dvc-cache" ] || { echo "driver: no $L1ROOT/dvc-cache" >&2; exit 2; }
for arm in base b r; do
  root=$J/data/$(basename "$SUE_OUT")-$arm
  rm -rf "$root"; mkdir -p "$root" "$SUE_OUT/$arm" "$SUE_OUT/log-$arm" "$SUE_OUT/decoded-$arm"
  ln -s "$L1ROOT/dvc-cache" "$root/dvc-cache"
done
jobs=$TMPDIR/jobs.txt
: > "$jobs"
for arm in base b r; do
  while IFS=$'\t' read -r country tables; do
    printf '%s\t%s\t%s\n' "$arm" "$country" "$tables" >> "$jobs"
  done < "$SETS/tasks.txt"
done
run_one() {
  arm=$1; country=$2; tables=$3
  root=/local/job$SLURM_JOB_ID/data/$(basename "$SUE_OUT")-$arm
  set_env=()
  [ "$arm" != base ] && set_env=(SUE_DECODE_SET="$SETS/$arm.json")
  env LSMS_DATA_DIR="$root" "${set_env[@]}" SUE_DECODE_LOG="$SUE_OUT/decoded-$arm" \
      PYTHONPATH="$PWD/bench/sentinel_audit/sim:$PWD" \
      /usr/bin/time -v python bench/sentinel_audit/decode_sim.py build "$country" "$tables" "$SUE_OUT/$arm" \
      > "$SUE_OUT/log-$arm/$country.log" 2>&1
  echo "driver: $arm $country rc=$? $(date -Is)"
}
export -f run_one
export SETS
# Interleave arms so that a slow country does not leave one arm behind.
sort -t$'\t' -k2,2 -k1,1 "$jobs" | \
  xargs -d '\n' -P "$P" -n 1 bash -c 'IFS=$'"'"'\t'"'"' read -r a c t <<< "$0"; run_one "$a" "$c" "$t"'
for arm in b r; do
  python bench/sentinel_audit/decode_sim.py compare "$SUE_OUT/base" "$SUE_OUT/$arm" "$SUE_OUT/compare-$arm.json" \
    > "$SUE_OUT/compare-$arm.log" 2>&1
  echo "driver: compare $arm rc=$?"
done
echo "driver: done $(date -Is)"
