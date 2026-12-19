#!/bin/bash
# cmp.sh -- compare the parity and per-wave pickles (node-local), count them,
# then the Tanzania Mbozi check in the warm validation root.  Counts only.
set -u
J=/local/job$SLURM_JOB_ID; S=/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1
P=$J/tmp/sue2147r1-par
for d in $P/base-* $P/head-*; do echo "pickles $(basename $d) $(ls $d/*.pkl | wc -l)"; done > $SUE_OUT/pickle_counts.txt
ls -la $P/emp-*.pkl >> $SUE_OUT/pickle_counts.txt
python $S/compare.py $P/ ${PARITY_COUNTRIES:-Malawi Burkina_Faso Uganda EthiopiaRHS Nigeria Niger Mali Panama Ethiopia Senegal GhanaSPS Tanzania} > $SUE_OUT/parity-compare.txt 2>&1
echo "compare exit $?"
python $S/empties_cmp.py $P Mali Niger Ethiopia Uganda EthiopiaRHS > $SUE_OUT/empties-compare.txt 2>&1
echo "empties exit $?"
LSMS_DATA_DIR=$J/data/sue2147r1-val python -W ignore $S/tz_mbozi.py > $SUE_OUT/tz_mbozi.txt 2>&1
echo "mbozi exit $?"
