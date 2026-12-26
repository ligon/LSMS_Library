#!/bin/bash
# val.sh WORKERS -- validate.py (V2/V4/V5 + coverage) then district_arms.py, on a
# private root: the shared root's L2 country dirs COPIED (cp -a, no hardlinks),
# its L1 dvc-cache symlinked (read).
set -u
J=/local/job$SLURM_JOB_ID
root=$J/data/sue2147r1-val
SH=$J/data/sue2147-shared
mkdir -p $root; [ -e $root/dvc-cache ] || ln -s $SH/dvc-cache $root/dvc-cache
for d in $SH/*; do b=$(basename $d); [ "$b" = dvc-cache ] && continue; [ -e $root/$b ] || cp -a $d $root/$b; done
export LSMS_DATA_DIR=$root
echo "head $(git log -1 --format=%h) root $root"
python -W ignore slurm_logs/gh2147_purchase_gap/validate.py --tag head10 --out $SUE_OUT --workers $1
echo "$(date +%T) validate done"
python -W ignore /global/scratch/users/ligon/tmp/sue-compute/scripts2147r1/district_arms.py $SUE_OUT/district_arms.json \
  Ethiopia Tanzania Malawi Nigeria Uganda Niger Burkina_Faso Mali
echo "$(date +%T) district arms done"
