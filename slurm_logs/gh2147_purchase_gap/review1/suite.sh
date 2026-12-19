#!/bin/bash
# suite.sh N -- every test file that touches the changed surface, synthetic
# tests only, the Makefile's way, on a cold private root (L1 symlinked).
set -u
J=/local/job$SLURM_JOB_ID
root=$J/data/sue2147r1-suite
mkdir -p $root; [ -e $root/dvc-cache ] || ln -s $J/data/sue2147-shared/dvc-cache $root/dvc-cache
export LSMS_DATA_DIR=$root
files=$(grep -l "food_expenditures\|_valuation_geo\|derivations\|call_inputs\|_finalize_result\|valuation" tests/test_*.py)
echo "head $(git log -1 --format=%h) files $(echo $files | wc -w)"
python -m pytest -q -p no:cacheprovider -n $1 --dist=loadfile $files -m "not requires_s3 and not slow" > $SUE_OUT/suite.log 2>&1
echo "suite exit $?: $(tail -n 1 $SUE_OUT/suite.log)"
