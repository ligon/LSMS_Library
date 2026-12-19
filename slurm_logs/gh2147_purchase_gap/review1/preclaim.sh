#!/bin/bash
# Claim, on behalf of the first-round steps, every job they have already started
# (its log exists) so that a later claimant skips it.
J=/local/job$SLURM_JOB_ID; OUT=$J/tmp/sue2147r1-par; mkdir -p $OUT/claims
O=/global/scratch/users/ligon/tmp/sue-compute/out
for d in sue2147-r1pbA sue2147-r1phA sue2147-r1pbB sue2147-r1phB; do
  for f in $O/$d/parity-*.log $O/$d/emp-*.log; do
    [ -e "$f" ] || continue
    b=$(basename $f .log)
    mkdir $OUT/claims/$b 2>/dev/null && echo "claimed $b (started by $d)"
  done
done
ls $OUT/claims
