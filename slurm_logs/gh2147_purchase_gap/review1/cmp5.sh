#!/bin/bash
J=/local/job$SLURM_JOB_ID; S=/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1
python $S/errlist.py $J/tmp/sue2147r1-par Mali Niger Ethiopia Uganda EthiopiaRHS > $SUE_OUT/errlist.txt 2>&1; echo "errlist exit $?"
