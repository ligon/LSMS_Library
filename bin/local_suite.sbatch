#!/bin/bash
#SBATCH --nodes=1
#SBATCH --exclusive
#SBATCH --time=01:15:00
#SBATCH --requeue
# The ordinary suite on ONE commit, offline: the command of CI's `unit-tests`
# job (ci.yml), in a fresh clone with a private, empty data root and no
# credentials, so every `requires_s3` test skips, as it does on GitHub.
# A quick pre-check only: it is no part of a `local-certified` certificate,
# which rests on bin/local_suite_full.sbatch alone (GH #2846).
#
#   sbatch -A ACCOUNT -p PARTITION [-q QOS] -J suite-TAG bin/local_suite.sbatch TAG SHA
#
# Site settings (environment; sbatch passes the submitting shell's on):
#   LSMS_CI_RESULTS  directory that receives suite-TAG.result and suite-TAG.log   (required)
#   LSMS_CI_SOURCE   git repository to clone the commit from: a path or a URL     (required)
#   LSMS_CI_REFSPECS extra refspecs to fetch, space separated (default: none)
#   LSMS_VENV_SHARE  where bin/savio_venv.sh finds the shared venv image (Savio)
#   LSMS_CI_PYTHON   an interpreter to use INSTEAD of mounting that image
#
# The result file is one line:  TAG SHA rc=N scope=full <pytest's last line>
# scripts/certify_local.py reads it (GH #2846).  Together with the survey-file
# run (bin/local_suite_data.sbatch) it is what a `local-certified` status means.
# Run it on the commit whose tree is the merge to be certified: the pull
# request's head once development is merged into it, or a local merge commit.
set -euo pipefail
TAG=$1; SHA=$2
[[ "$TAG" =~ ^[A-Za-z0-9._-]+$ && "$SHA" =~ ^[0-9a-f]{40}$ ]]
C=${LSMS_CI_RESULTS:?set LSMS_CI_RESULTS}; SRC=${LSMS_CI_SOURCE:?set LSMS_CI_SOURCE}
B=/local/job${SLURM_JOB_ID:-$$}; [ -d "$B" ] || { B=${TMPDIR:-/tmp}/lsms-${SLURM_JOB_ID:-$$}; mkdir -p "$B"; }
W=$B/src; rm -rf "$W"; mkdir -p "$B"/rt/{home,config,data,cache,state,tmp,mpl,dvc}
git clone -q --no-checkout "$SRC" "$W"
# shellcheck disable=SC2086
[ -z "${LSMS_CI_REFSPECS:-}" ] || git -C "$W" fetch -q origin $LSMS_CI_REFSPECS
git -C "$W" checkout -q --detach "$SHA"
test "$(git -C "$W" rev-parse HEAD)" = "$SHA"
cd "$W"
if [ -n "${LSMS_CI_PYTHON:-}" ]; then P=$LSMS_CI_PYTHON
else bash bin/savio_venv.sh mount > "$B/mount.log" 2>&1 || { cat "$B/mount.log"; exit 9; }; P=$(readlink -f "$W/.venv")/bin/python; fi
N=${LSMS_CI_WORKERS:-$(nproc)}; echo "$TAG $SHA $(hostname) n=$N"
set +e
env -i PATH="$(dirname "$P")":/usr/local/bin:/usr/bin:/bin HOME="$B/rt/home" USER="$USER" LC_ALL=C.UTF-8 LANG=C.UTF-8 PYTHONPATH="$W" PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1 \
 LSMS_COUNTRIES_ROOT="$W/lsms_library/countries" LSMS_CONFIG_DIR="$B/rt/config" LSMS_DATA_DIR="$B/rt/data" LSMS_SKIP_AUTH=1 AWS_EC2_METADATA_DISABLED=true LSMS_S3_CREDS="$B/rt/config/none" \
 XDG_CONFIG_HOME="$B/rt/config" XDG_CACHE_HOME="$B/rt/cache" XDG_STATE_HOME="$B/rt/state" MPLCONFIGDIR="$B/rt/mpl" MPLBACKEND=Agg TMPDIR="$B/rt/tmp" DVC_SITE_CACHE_DIR="$B/rt/dvc" \
 LSMS_ISSUES_LOG="$B/rt/issues.log" OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 LSMS_BUILD_WORKERS=1 \
 "$P" -m pytest -p no:cacheprovider -n "$N" --dist=loadfile --timeout=600 --timeout-method=thread -q -rfE --tb=short --durations=10 > "$B/out.log" 2>&1
rc=$?; cp "$B/out.log" "$C/suite-$TAG.log"; echo "$TAG $SHA rc=$rc scope=full $(tail -1 "$B/out.log")" | tee "$C/suite-$TAG.result"
[ -n "${LSMS_CI_PYTHON:-}" ] || bash bin/savio_venv.sh umount >/dev/null 2>&1; rm -rf "$W" "$B/rt"; exit $rc
