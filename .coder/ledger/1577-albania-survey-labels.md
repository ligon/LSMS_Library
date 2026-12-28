# Prior-art ledger for the two Albanian SPSS samples (#1577)

Search tier used was ripgrep and Git at b5e5d9e1e (#2554), including
the earlier Albania and GhanaLSS ledger and its history. GitNexus was
unavailable. The geographic-proxy vocabulary is in the separate
sampling change e80d40a56.

## §1 Task

Keep the public 2008 and 2012 sample labels and all weights. Make
the five spelling changes explicit in Albania's strata table.
Describe the 2008 producer stratum and the 2012 region separately
from the sampling design.

## §2 Existing machinery

| Symbol | Source | Reuse and test |
|---|---|---|
| The two sample producers | Albania/{2008,2012}/_/sample.py | Leave the poverty file on the left of its weight join. Test the original labels, the preferred outputs and a second mapping pass. |
| _apply_build_categorical_mappings | country.py, shared with the India sample hook | Apply the preferred-label table to strata in both scripts. Test all five pairs and an unmatched label. |
| _normalise_sample_weights | country.py:14002 | Keep both raw weights and the existing read-time scaling. Compare all six waves. |
| SamplingRecord.strata_holds | sampling.py, STRATA_HOLDS under #1577 | Use native-label and geographic-proxy, preserving the existing 2008 design evidence. |
| _check_albania_script | tests/test_sampling.py:2622 | Extend the #2554 source and output check for these two producers. |

## §3 Definitions and conventions in force

See STANDING.md §§3–4, CLAUDE.md, the sample schema in data_info.yml
and Albania CONTENTS, “2008 -- NO STATEMENT FOUND” and “2012 -- NO
UNIVERSE STATEMENT FOUND”. A native stratum can have a spelling change
through the country table. A region in this column is a geographic
proxy. It does not identify a selection stratum.

## §4 Invariants

Only sample declares strata in Albania. The scripts read poverty.sav
on 3,599 households in 2008 and 6,671 in 2012. The extra 2008 weight
key stays outside the sample. Preserve missing values, 2003's 46 blank
strata, the 2004 absence and the 2008 not-stated design entry.

## §5 Reuse decision

The existing country mapper handles all five spellings. Direct
Wave reads bypass Country finalization. Deferring the map to that
point exposed the original 2008 and 2012 labels through Wave. The
two scripts now apply the country table before writing their cache.
The original labels remain available in `poverty.sav`. With the
geographic-proxy reader, all
21,357 household-wave records matched the original sources and public
values across 44 Country and Feature reads, including weights and
blanks. The five other mapping tables matched exactly. Focused tests
passed 471 checks. The refreshment test had no qualifying households.

The country mapping file enters every build key in Albania. Its 11
table and 66 wave fingerprints changed. All other countries, shared
transforms and framework imports retained their earlier fingerprints.

## §6 Open questions

The December 27 ruling covers both spellings. The 2012 regional proxy
needs the paired sampling reader. No design, membership or weight
decision is pending for this change.
