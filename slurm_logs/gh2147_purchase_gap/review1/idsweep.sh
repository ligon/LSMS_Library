#!/bin/bash
J=/local/job$SLURM_JOB_ID; S=/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1
ls -d $J/data/sue2147r1-val* $J/data/sue2147-shared 2>&1
for r in $J/data/sue2147r1-val; do python $S/idsweep.py $r > $SUE_OUT/idsweep.txt 2>&1; echo "sweep $r exit $?"; done
