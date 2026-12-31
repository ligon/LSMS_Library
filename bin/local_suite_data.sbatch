#!/bin/bash
#SBATCH --nodes=1
#SBATCH --exclusive
#SBATCH --time=03:00:00
#SBATCH --requeue
# Every survey-file (`requires_s3`) test on ONE commit, offline: no credentials
# and no network (`unshare -rn`), source files read from a local L1 blob cache,
# and a fresh, empty data root, so every table is built by the commit under
# test.  It runs CI's two prebuild steps first (Uganda through make, then the
# shocks cache), as the PR data workflow does.
#
#   sbatch -A ACCOUNT -p PARTITION [-q QOS] -J data-TAG bin/local_suite_data.sbatch TAG SHA [pytest args]
#
# Site settings: as bin/local_suite.sbatch, plus
#   LSMS_CI_L1       the L1 blob cache to read (default ~/.local/share/lsms_library/dvc-cache);
#                    it is linked into the private data root and only read
#   LSMS_CI_WORKERS  xdist workers (default 12)
#
# The result file is one line:
#   TAG SHA rc=N scope=full|partial prebuild make rc=N prebuild shocks rc=N <pytest's last line>
# `scope=partial` means extra pytest arguments narrowed the run; such a result
# is for debugging and scripts/certify_local.py refuses it (GH #2846).
#
# What this run is NOT: tests/conftest.py is not loaded (`--noconftest`, so its
# credential gate cannot skip the selection), and the shard plugin's skip
# accounting (scripts/pr_data_shards.py) does not apply.  A test whose source
# file is not in the L1 cache fails or skips by its own logic; the skipped
# count is in the result line and in the certificate.
set -euo pipefail
TAG=$1; SHA=$2; shift 2
[[ "$TAG" =~ ^[A-Za-z0-9._-]+$ && "$SHA" =~ ^[0-9a-f]{40}$ ]]
[ $# -eq 0 ] && SCOPE=full || SCOPE=partial
C=${LSMS_CI_RESULTS:?set LSMS_CI_RESULTS}; SRC=${LSMS_CI_SOURCE:?set LSMS_CI_SOURCE}
L1=${LSMS_CI_L1:-$HOME/.local/share/lsms_library/dvc-cache}; test -d "$L1"
B=/local/job${SLURM_JOB_ID:-$$}; [ -d "$B" ] || { B=${TMPDIR:-/tmp}/lsms-${SLURM_JOB_ID:-$$}; mkdir -p "$B"; }
W=$B/src; rm -rf "$W"; mkdir -p "$B"/rt/{home,config,data,cache,state,tmp,mpl,dvc}
ln -sfn "$L1" "$B/rt/data/dvc-cache"
git clone -q --no-checkout "$SRC" "$W"
# shellcheck disable=SC2086
[ -z "${LSMS_CI_REFSPECS:-}" ] || git -C "$W" fetch -q origin $LSMS_CI_REFSPECS
git -C "$W" checkout -q --detach "$SHA"
test "$(git -C "$W" rev-parse HEAD)" = "$SHA"
cd "$W"
if [ -n "${LSMS_CI_PYTHON:-}" ]; then P=$LSMS_CI_PYTHON
else bash bin/savio_venv.sh mount > "$B/mount.log" 2>&1 || { cat "$B/mount.log"; exit 9; }; P=$(readlink -f "$W/.venv")/bin/python; fi
N=${LSMS_CI_WORKERS:-12}; echo "$TAG $SHA $(hostname) n=$N"
E0=(env -i PATH="$(dirname "$P")":/usr/local/bin:/usr/bin:/bin HOME="$B/rt/home" USER="$USER" LC_ALL=C.UTF-8 LANG=C.UTF-8 PYTHONPATH="$W" PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
 LSMS_COUNTRIES_ROOT="$W/lsms_library/countries" LSMS_CONFIG_DIR="$B/rt/config" LSMS_DATA_DIR="$B/rt/data" LSMS_SKIP_AUTH=1 AWS_EC2_METADATA_DISABLED=true LSMS_S3_CREDS="$B/rt/config/none"
 XDG_CONFIG_HOME="$B/rt/config" XDG_CACHE_HOME="$B/rt/cache" XDG_STATE_HOME="$B/rt/state" MPLCONFIGDIR="$B/rt/mpl" MPLBACKEND=Agg TMPDIR="$B/rt/tmp" DVC_SITE_CACHE_DIR="$B/rt/dvc"
 LSMS_ISSUES_LOG="$B/rt/issues.log" OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 LSMS_BUILD_WORKERS=1 /usr/bin/unshare -rn)
set +e
# CI's prebuild: Uganda tables through make, then the shocks cache.
( cd lsms_library/countries/Uganda/_ && "${E0[@]}" make -j4 > "$B/prebuild.log" 2>&1; echo "prebuild make rc=$?"
  "${E0[@]}" "$P" -c "import lsms_library as ll; ll.Country('Uganda').shocks()" >> "$B/prebuild.log" 2>&1; echo "prebuild shocks rc=$?" ) | tee "$B/pre.rc"
"${E0[@]}" "$P" -m pytest -p no:cacheprovider --noconftest -m requires_s3 -n "$N" --dist=loadfile --timeout=900 --timeout-method=thread -q -rfE --tb=short --disable-warnings --durations=25 "$@" > "$B/out.log" 2>&1
rc=$?; cp "$B/out.log" "$C/data-$TAG.log"; cp "$B/prebuild.log" "$C/data-$TAG.prebuild.log"
echo "$TAG $SHA rc=$rc scope=$SCOPE $(tr '\n' ' ' < "$B/pre.rc") $(tail -1 "$B/out.log")" | tee "$C/data-$TAG.result"
[ -n "${LSMS_CI_PYTHON:-}" ] || bash bin/savio_venv.sh umount >/dev/null 2>&1; rm -rf "$W" "$B/rt"; exit $rc
