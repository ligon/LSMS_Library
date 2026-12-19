#!/bin/bash
# par.sh ARM COUNTRIES... -- EMPTIES...   (run inside step.sh; cwd = the clone)
# A cold private root per step, with the lane's L1 (dvc-cache) symlinked.
set -u
arm=$1; shift
J=/local/job$SLURM_JOB_ID
OUT=$J/tmp/sue2147r1-par
root=$J/data/sue2147r1-par-$arm-$SLURM_STEP_ID
mkdir -p $root $OUT; [ -e $root/dvc-cache ] || ln -s $J/data/sue2147-shared/dvc-cache $root/dvc-cache
export LSMS_DATA_DIR=$root REV_CHECKOUT=$PWD
S=/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1
par=(); emp=(); seen=0
for x in "$@"; do if [ "$x" = "--" ]; then seen=1; elif [ $seen = 0 ]; then par+=("$x"); else emp+=("$x"); fi; done
echo "arm $arm head $(git log -1 --format=%h) root $root parity ${par[*]} empties ${emp[*]}"
for c in "${par[@]}"; do
  python -W ignore $S/parity_calls.py $c $OUT/$arm-$c $arm > $SUE_OUT/parity-$arm-$c.log 2>&1; echo "exit $?" >> $SUE_OUT/parity-$arm-$c.log
  echo "$(date +%T) parity $c done"
done
for c in "${emp[@]}"; do
  python -W ignore $S/empties.py $arm $OUT/emp-$arm-$c.pkl $c > $SUE_OUT/emp-$arm-$c.log 2>&1; echo "exit $?" >> $SUE_OUT/emp-$arm-$c.log
  echo "$(date +%T) empties $c done"
done
