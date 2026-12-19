#!/bin/bash
# runner.sh -- second-round parity worker pool (run inside step.sh at the HEAD ref).
# Shares the first round's job namespace through claim directories, so a job runs
# once whichever step reaches it first.  Workers are pinned to this step's CPUs
# other than CPU 0, where every 1-CPU step on the node is bound.
set -u
J=/local/job$SLURM_JOB_ID; S=/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1
OUT=$J/tmp/sue2147r1-par; mkdir -p $OUT/claims
MIRROR=/global/home/users/ligon/mirrors/LSMS_Library
HEADW=$PWD; BASEW=$J/work/sue2147-r1xbase
if [ ! -d $BASEW/.git ]; then
  git clone -q --no-checkout $MIRROR $BASEW && git -C $BASEW checkout -q --detach 25622443850dfedb6b4efb553a120543ced2fad9
fi
$S/preclaim.sh
for arm in base head; do
  W=$HEADW; [ $arm = base ] && W=$BASEW
  root=$J/data/sue2147r1-x-$arm; mkdir -p $root; [ -e $root/dvc-cache ] || ln -s $J/data/sue2147-shared/dvc-cache $root/dvc-cache
  (cd $W && PYTHONPATH=$W LSMS_COUNTRIES_ROOT=$W/lsms_library/countries python - <<'P'
import lsms_library, os, subprocess
top = subprocess.check_output(['git', 'rev-parse', '--show-toplevel'], text=True).strip()
assert os.path.realpath(lsms_library.__file__).startswith(os.path.realpath(top) + os.sep), lsms_library.__file__
print('runner: import ok', lsms_library.__file__, subprocess.check_output(['git', 'log', '-1', '--format=%h'], text=True).strip())
P
  ) || exit 3
done
cpus=$(python -c "
import os; print(' '.join(str(c) for c in sorted(os.sched_getaffinity(0)) if c != 0))")
echo "runner: cpus $cpus"
JOBS=$SUE_OUT/jobs.txt
: > $JOBS
for c in Mali Niger Ethiopia Uganda EthiopiaRHS; do for arm in base head; do echo "emp $arm $c" >> $JOBS; done; done
for c in Tanzania GhanaSPS Senegal Ethiopia Panama EthiopiaRHS Uganda; do for arm in base head; do echo "parity $arm $c" >> $JOBS; done; done
worker() {
  cpu=$1
  while read kind arm c; do
    name=$kind-$arm-$c
    mkdir $OUT/claims/$name 2>/dev/null || continue
    W=$HEADW; [ $arm = base ] && W=$BASEW
    mkdir -p $J/xdg/r1x-$cpu $J/tmp/r1x-$cpu $J/mpl/r1x-$cpu
    (
      cd $W
      export PYTHONPATH=$W LSMS_COUNTRIES_ROOT=$W/lsms_library/countries REV_CHECKOUT=$W
      export LSMS_DATA_DIR=$J/data/sue2147r1-x-$arm SUE_CLAIMED=$name
      export XDG_CACHE_HOME=$J/xdg/r1x-$cpu TMPDIR=$J/tmp/r1x-$cpu MPLCONFIGDIR=$J/mpl/r1x-$cpu
      if [ $kind = parity ]; then
        taskset -c $cpu python -W ignore $S/parity_calls.py $c $OUT/$arm-$c $arm > $SUE_OUT/$name.log 2>&1 < /dev/null
      else
        taskset -c $cpu python -W ignore $S/empties.py $arm $OUT/emp-$arm-$c.pkl $c > $SUE_OUT/$name.log 2>&1 < /dev/null
      fi
      echo "exit $?" >> $SUE_OUT/$name.log
    )
    echo "$(date +%T) cpu$cpu $name done"
  done < $JOBS
}
n=0
for cpu in $cpus; do [ $n -ge 3 ] && break; worker $cpu & n=$((n+1)); done
wait
echo "runner done"
