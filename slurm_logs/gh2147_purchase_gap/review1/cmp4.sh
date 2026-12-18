#!/bin/bash
J=/local/job$SLURM_JOB_ID; S=/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1
python $S/empties_cmp.py $J/tmp/sue2147r1-par Mali Niger Ethiopia Uganda EthiopiaRHS > $SUE_OUT/empties-compare.txt 2>&1; echo "empties exit $?"
MASK_BLOB=1 python $S/empties_cmp.py $J/tmp/sue2147r1-par Mali Niger Ethiopia Uganda EthiopiaRHS > $SUE_OUT/empties-compare-masked.txt 2>&1; echo "masked exit $?"
