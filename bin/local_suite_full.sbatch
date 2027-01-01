#!/bin/bash
#SBATCH --nodes=1
#SBATCH --exclusive
#SBATCH --time=03:00:00
#SBATCH --requeue
# The WHOLE suite on ONE commit, as the `full` route of pr-data-validation.yml
# runs it on GitHub, in one leg instead of four (GH #2846).  This is the run a
# `local-certified` commit status attests; scripts/certify_local.py reads its
# result and refuses anything that is not complete.
#
#   sbatch -A ACCOUNT -p PARTITION [-q QOS] -J full-TAG bin/local_suite_full.sbatch TAG SHA [--no-nightly] [pytest args]
#
# SHA is normally the merge commit `scripts/certify_local.py PR --prepare`
# builds: the pull request's head merged with a named development commit, i.e.
# the tree GitHub tests.  For a train (`certify_local.py --train`) it is the
# commit of the train's LAST tree, whose first parent is the development commit
# the train starts from: the trees between are not run.
#
# The same as GitHub's full route:
#   - tests/conftest.py and the root conftest.py are loaded, and the S3 reader
#     credentials are present, so no `requires_s3` test and no credential
#     `skipif` skips;
#   - the network is on: a source file not in the blob cache is fetched;
#   - a fresh, empty data root: every table is built by the commit under test;
#   - the two prebuild steps (Uganda through make, then the shocks cache);
#   - scripts/pr_data_shards.py as shard 1 of 1: it builds the tables some files
#     read warm (`builds` in .github/pr_data_shards.json) and writes the receipt
#     from which the certifier applies GitHub's own skip accounting;
#   - one BLAS thread, LSMS_BUILD_WORKERS=1, --dist=loadfile, a 600 s limit
#     per test unless the site sets a longer one (below).
#   - no LSMS_* variable but LSMS_BUILD_WORKERS, as in GitHub's test step, and
#     LSMS_RUN_NIGHTLY (below).
#     Measured 2026-12-31: with LSMS_SKIP_AUTH set, 95 tests in 11 files skip
#     themselves (the certifier refused that run by GitHub's per-file skip
#     limits); with the credentials named by LSMS_S3_CREDS instead of sitting
#     at the default place, tests that start a child process without the
#     LSMS_* variables fail (tests/test_gh2354_site_q_aggregate_text.py).
# Different from GitHub (stated in CONTRIBUTING.org):
#   - THE TESTS MARKED `nightly` RUN HERE (conftest.py: `runs_nightly`), in the
#     run and in both collection records, through LSMS_RUN_NIGHTLY=1.  GitHub's
#     pull-request shards deselect them and its nightly shards run them, but
#     the night is read from the default branch's workflow file, so this job,
#     run on development after every merge and before a release, is where they
#     are sure to finish.  `--no-nightly`, given first after SHA, leaves them
#     out as a pull-request shard does (LSMS_RUN_NIGHTLY=0); the run is still
#     scope=full, the receipt counts what was left out (`nightly_deselected`)
#     and the certifier prints it.  The variable, not pytest's --run-nightly,
#     so that collecting a parent commit older than the rule still works;
#   - the interpreter and packages are the site's venv image, not a fresh
#     `poetry install` from the commit's poetry.lock.  The workflow therefore
#     refuses to certify a merge that changes the lock or pyproject.toml;
#   - LSMS_CI_WORKERS xdist workers (default 24) where a GitHub leg has 2, and
#     pytest's assertion rewriting is on;
#   - blobs already in the shared L1 cache are read from it, not from S3;
#   - the per-test time limit is LSMS_CI_TIMEOUT seconds where the site sets
#     it (GitHub: 600).  Measured 2026-12-31 on one cluster: the module fixture
#     `ghanalss_audit_report` of tests/test_gh1073_ghanalss_egg_units_nokg.py
#     takes 550-875 s here and passes on GitHub's runners, so at 600 s the
#     thread method killed its worker in every whole-suite run.  A longer limit
#     cannot turn a failing assertion into a pass, but it can pass a test that
#     GitHub's full route would kill at 600 s; the site accepts that where its
#     machine is the slower one.  The result line records the limit, and the
#     certifier refuses a run whose limit was below 600 or is not named.
#
# Site settings (environment; sbatch passes the submitting shell's on):
#   LSMS_CI_RESULTS   directory for full-TAG.{result,log,prebuild.log,receipt.json,collection.json}  (required)
#   LSMS_CI_SOURCE    git repository to clone the commit from: a path or a URL      (required)
#   LSMS_CI_REFSPECS  extra refspecs to fetch (default '+refs/ci/*:refs/ci/*')
#   LSMS_CI_S3_CREDS  S3 READER credentials file (default ~/.config/lsms_library/s3_creds);
#                     a private copy is made for the run; no other credential is used
#   LSMS_CI_L1        L1 blob cache shared with the run (default ~/.local/share/lsms_library/dvc-cache)
#   LSMS_VENV_SHARE   where bin/savio_venv.sh finds the venv image (Savio)
#   LSMS_CI_PYTHON    an interpreter to use INSTEAD of mounting that image
#   LSMS_CI_WORKERS   xdist workers (default 24)
#   LSMS_CI_TIMEOUT   per-test time limit in seconds (default 600, GitHub's; a run with less is not certified)
#
# The result file is one line:
#   TAG SHA rc=N scope=full|partial tree=TREE timeout=N prebuild make rc=N prebuild shocks rc=N <pytest's last line>
# After the run the job collects (no test runs) this commit and its first parent,
# the development commit of a prepared merge, and writes the tests per file of
# both to full-TAG.collection.json: the certifier refuses a merge in which a
# test file it does not change collects fewer tests than on development.
# `scope=partial` means extra pytest arguments narrowed the run: for debugging,
# never certified.
set -euo pipefail
TAG=$1; SHA=$2; shift 2
[[ "$TAG" =~ ^[A-Za-z0-9._-]+$ && "$SHA" =~ ^[0-9a-f]{40}$ ]]
NIGHTLY=1; if [ "${1:-}" = --no-nightly ]; then NIGHTLY=0; shift; fi
if [ $# -eq 0 ]; then SCOPE=full; else SCOPE=partial; fi
LIMIT=${LSMS_CI_TIMEOUT:-600}; [[ "$LIMIT" =~ ^[1-9][0-9]{0,5}$ ]]
C=${LSMS_CI_RESULTS:?set LSMS_CI_RESULTS}; SRC=${LSMS_CI_SOURCE:?set LSMS_CI_SOURCE}
CREDS=${LSMS_CI_S3_CREDS:-$HOME/.config/lsms_library/s3_creds}; test -s "$CREDS"
L1=${LSMS_CI_L1:-$HOME/.local/share/lsms_library/dvc-cache}; test -d "$L1"
B=/local/job${SLURM_JOB_ID:-$$}; [ -d "$B" ] || { B=${TMPDIR:-/tmp}/lsms-${SLURM_JOB_ID:-$$}; mkdir -p "$B"; }
# As on a GitHub runner, the library finds everything at its DEFAULT places
# under a private HOME: the data root at ~/.local/share/lsms_library and the
# reader credentials at <user config>/lsms_library/s3_creds.
DATA=$B/rt/home/.local/share/lsms_library; CONFIG=$B/rt/config/lsms_library
W=$B/src; rm -rf "$W" "$B/rt"; mkdir -p "$B"/rt/{home,config,cache,state,tmp,mpl,dvc} "$DATA" "$CONFIG"
ln -sfn "$L1" "$DATA/dvc-cache"
git clone -q --no-checkout "$SRC" "$W"
# shellcheck disable=SC2086
git -C "$W" fetch -q origin ${LSMS_CI_REFSPECS-+refs/ci/*:refs/ci/*} || true
git -C "$W" checkout -q --detach "$SHA"
test "$(git -C "$W" rev-parse HEAD)" = "$SHA"
TREE=$(git -C "$W" rev-parse 'HEAD^{tree}')
cd "$W"
if [ -n "${LSMS_CI_PYTHON:-}" ]; then P=$LSMS_CI_PYTHON
else bash bin/savio_venv.sh mount > "$B/mount.log" 2>&1 || { cat "$B/mount.log"; exit 9; }; P=$(readlink -f "$W/.venv")/bin/python; fi
N=${LSMS_CI_WORKERS:-24}; echo "$TAG $SHA $(hostname) n=$N"
install -m 600 "$CREDS" "$CONFIG/s3_creds"
E0=(env -i PATH="$(dirname "$P")":/usr/local/bin:/usr/bin:/bin HOME="$B/rt/home" USER="$USER" LC_ALL=C.UTF-8 LANG=C.UTF-8 PYTHONPATH="$W" PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
 XDG_CONFIG_HOME="$B/rt/config" XDG_CACHE_HOME="$B/rt/cache" XDG_STATE_HOME="$B/rt/state" MPLCONFIGDIR="$B/rt/mpl" MPLBACKEND=Agg TMPDIR="$B/rt/tmp" DVC_SITE_CACHE_DIR="$B/rt/dvc"
 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 LSMS_BUILD_WORKERS=1 LSMS_RUN_NIGHTLY=$NIGHTLY)
set +e
# CI's prebuild: Uganda tables through make, then the shocks cache.
( cd lsms_library/countries/Uganda/_ && "${E0[@]}" make -j4 > "$B/prebuild.log" 2>&1; echo "prebuild make rc=$?"
  "${E0[@]}" "$P" -c "import lsms_library as ll; ll.Country('Uganda').shocks()" >> "$B/prebuild.log" 2>&1; echo "prebuild shocks rc=$?" ) | tee "$B/pre.rc"
rm -f "$B/receipt.json"
"${E0[@]}" "$P" -m pytest -p no:cacheprovider -p scripts.pr_data_shards --data-shard 1/1 --data-shard-receipt="$B/receipt.json" \
  -n "$N" --dist=loadfile --timeout="$LIMIT" --timeout-method=thread -q -rfEs --tb=short --disable-warnings --durations=25 "$@" > "$B/out.log" 2>&1
rc=$?; cp "$B/out.log" "$C/full-$TAG.log"; cp "$B/prebuild.log" "$C/full-$TAG.prebuild.log"
rm -f "$C/full-$TAG.receipt.json"; [ ! -s "$B/receipt.json" ] || cp "$B/receipt.json" "$C/full-$TAG.receipt.json"
collect() { ( cd "$1" && "${E0[@]}" PYTHONPATH="$1" "$P" -m pytest -p no:cacheprovider --collect-only -q ) > "$2" 2> "$2.err"; echo $?; }
rm -f "$C/full-$TAG.collection.json" "$B/collection.json"
if PARENT=$(git -C "$W" rev-parse -q --verify "$SHA^1^{commit}") && git -C "$W" worktree add -q --detach "$B/parent" "$PARENT"; then
  crc=$(collect "$W" "$B/collect.tested"); prc=$(collect "$B/parent" "$B/collect.parent")
  [ "$crc $prc" != "0 0" ] || "$P" -I - "$SHA" "$PARENT" "$B/collect.tested" "$B/collect.parent" > "$B/collection.json" <<'PY' || rm -f "$B/collection.json"
import json, re, sys
def per_file(path):
    counts, total = {}, None
    for line in open(path, encoding='utf-8', errors='replace'):
        found = re.match(r'(tests/[^:\s]+\.py)::', line)
        if found:
            counts[found[1]] = counts.get(found[1], 0) + 1
        # "N tests collected in", or "N/M tests collected (K deselected) in" where
        # the nightly-only rule (conftest.py) left K out (--no-nightly): N is what ran.
        elif (end := re.match(r'(\d+)(?:/\d+)? tests? collected (?:\(\d+ deselected\) )?in ', line)):
            total = int(end[1])
    if total is None or total != sum(counts.values()):
        raise SystemExit(f'{path}: the lines do not add up to the total')
    return dict(sorted(counts.items()))
json.dump({'commit': sys.argv[1], 'parent': sys.argv[2], 'tested': per_file(sys.argv[3]),
           'parent_tests': per_file(sys.argv[4])}, sys.stdout)
PY
  [ ! -s "$B/collection.json" ] || cp "$B/collection.json" "$C/full-$TAG.collection.json"
  echo "collection rc=$crc parent rc=$prc"
fi
echo "$TAG $SHA rc=$rc scope=$SCOPE tree=$TREE timeout=$LIMIT $(tr '\n' ' ' < "$B/pre.rc") $(tail -1 "$B/out.log")" | tee "$C/full-$TAG.result"
[ -n "${LSMS_CI_PYTHON:-}" ] || bash bin/savio_venv.sh umount >/dev/null 2>&1; rm -rf "$W" "$B/rt" "$B/parent"; exit $rc
