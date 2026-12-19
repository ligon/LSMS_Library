#!/bin/bash
# tests.sh -- the purchase-gap file's cache-gated tests on a private root (the
# shared root's L2 copied, L1 symlinked), then the 0-row test against the
# unlisting_removed mutant, which must FAIL.
set -u
J=/local/job$SLURM_JOB_ID
root=$J/data/sue2147r1-tests
SH=$J/data/sue2147-shared
mkdir -p $root; [ -e $root/dvc-cache ] || ln -s $SH/dvc-cache $root/dvc-cache
for d in $SH/*; do b=$(basename $d); [ "$b" = dvc-cache ] && continue; [ -e $root/$b ] || cp -a $d $root/$b; done
export LSMS_DATA_DIR=$root
echo "head $(git log -1 --format=%h) root $root"
python -m pytest -q -p no:cacheprovider -rs tests/test_purchase_gap_valuation.py -m "requires_s3 or slow" > $SUE_OUT/cache_gated.log 2>&1
echo "cache-gated exit $?: $(tail -n 1 $SUE_OUT/cache_gated.log)"
python - <<'P'
p = 'lsms_library/country.py'; s = open(p).read()
old = "        _unlist_purchase_gap_entry(df, country, prior)\n"
assert s.count(old) == 1; open(p, 'w').write(s.replace(old, "        pass\n"))
P
python -m pytest -q -p no:cacheprovider tests/test_purchase_gap_valuation.py::test_a_wave_with_no_rows_does_not_list_the_entry > $SUE_OUT/mutant_unlisting_removed.log 2>&1
echo "mutant exit $? (1 = killed): $(tail -n 1 $SUE_OUT/mutant_unlisting_removed.log)"
git checkout -q -- lsms_library/country.py; git status --short | head
