#!/bin/bash
J=/local/job$SLURM_JOB_ID; S=/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1; P=$J/tmp/sue2147r1-par
for d in $P/base-* $P/head-*; do echo "pickles $(basename $d) $(ls $d/*.pkl | wc -l)"; done > $SUE_OUT/pickle_counts.txt
python $S/compare.py $P/ Burkina_Faso Ethiopia EthiopiaRHS GhanaSPS Malawi Mali Niger Nigeria Panama Senegal Tanzania Uganda > $SUE_OUT/parity-compare.txt 2>&1; echo "compare exit $?"
