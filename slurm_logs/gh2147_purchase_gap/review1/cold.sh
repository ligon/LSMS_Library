#!/bin/bash
# cold.sh -- rerun parity for Ethiopia, Uganda, EthiopiaRHS in FRESH roots (one per arm x country),
# using the runner's clones (base 256224438 at work/sue2147-r1xbase, head 69648c7b0 at work/sue2147-r1x),
# workers pinned to this step's CPUs other than 0.  Pickles under tmp/sue2147r1-cold/.
set -u
J=/local/job$SLURM_JOB_ID; S=/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1
OUT=$J/tmp/sue2147r1-cold; mkdir -p $OUT/claims
HEADW=$J/work/sue2147-r1x; BASEW=$J/work/sue2147-r1xbase
for arm in base head; do
  W=$HEADW; [ $arm = base ] && W=$BASEW
  (cd $W && PYTHONPATH=$W LSMS_COUNTRIES_ROOT=$W/lsms_library/countries python - <<'P'
import lsms_library, os, subprocess
top = subprocess.check_output(['git', 'rev-parse', '--show-toplevel'], text=True).strip()
assert os.path.realpath(lsms_library.__file__).startswith(os.path.realpath(top) + os.sep), lsms_library.__file__
print('cold: import ok', lsms_library.__file__, subprocess.check_output(['git', 'log', '-1', '--format=%h'], text=True).strip())
P
  ) || exit 3
done
cpus=$(python -c "
import os; print(' '.join(str(c) for c in sorted(os.sched_getaffinity(0)) if c != 0))")
echo "cold: cpus $cpus"
JOBS=$SUE_OUT/jobs.txt; : > $JOBS
n=900
for c in Ethiopia Uganda EthiopiaRHS; do n=$((n+1)); for arm in base head; do echo "$arm $c $n" >> $JOBS; done; done
worker() {
  cpu=$1
  while read arm c n; do
    name=parity-$arm-$c
    mkdir $OUT/claims/$name 2>/dev/null || continue
    W=$HEADW; [ $arm = base ] && W=$BASEW
    root=$J/data/sue2147r1-par-$arm-$n
    [ -e $root ] && { echo "root exists $root"; continue; }
    mkdir -p $root && ln -s $J/data/sue2147-shared/dvc-cache $root/dvc-cache
    mkdir -p $J/xdg/r1x-$cpu $J/tmp/r1x-$cpu $J/mpl/r1x-$cpu
    (
      cd $W
      export PYTHONPATH=$W LSMS_COUNTRIES_ROOT=$W/lsms_library/countries REV_CHECKOUT=$W
      export LSMS_DATA_DIR=$root SUE_CLAIMED=$name
      export XDG_CACHE_HOME=$J/xdg/r1x-$cpu TMPDIR=$J/tmp/r1x-$cpu MPLCONFIGDIR=$J/mpl/r1x-$cpu
      taskset -c $cpu python -W ignore $S/parity_calls.py $c $OUT/$arm-$c $arm > $SUE_OUT/$name.log 2>&1 < /dev/null
      echo "exit $?" >> $SUE_OUT/$name.log
    )
    echo "$(date +%T) cpu$cpu $name done root $root"
  done < $JOBS
}
k=0
for cpu in $cpus; do [ $k -ge 3 ] && break; worker $cpu & k=$((k+1)); done
wait
python $S/compare.py $OUT/ Ethiopia Uganda EthiopiaRHS > $SUE_OUT/parity-compare.txt 2>&1; echo "compare exit $?"
echo "cold done"
