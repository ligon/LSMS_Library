# Côte d’Ivoire cluster coordinates, #2631

## §1 Task

Distinguish an absent coordinate question in the four early CILSS rounds
from data loss during assembly. Preserve the blank cells and keep the
later EHCVM coordinate requirement.

## §2 Prior art

The #592 inventory established release coverage. The #2631 Malawi and
Uganda tests cover strict reads, unexpected arrivals, unrelated losses
and the ordinary Feature warning path. The #2619 sampling entries explain
the separate five-domain and 33-region classifications.

## §3 Definitions

Use `absent_columns.yml` and `site_b_absent_columns` per
`2631-cluster-coordinate-coverage.md`. Household addresses and village
names are distinct from surveyed points. The rain stations in COTERAIN
do not identify household clusters.

## §4 Invariants

Under STANDING.md, retain the required columns in the scheme. All four
rounds must retain 100 clusters each. Check strict reads and require
unexplained rural blanks in the Albania control to remain visible.

## §5 Reuse

Extend the existing registry and regression. The rendered instruments
and dictionary checks in the country note add the missing evidence to #592.

## §6 Limits

Later village schedules were unavailable for two years. Their dictionaries
and common codebook supplement the household covers. No coordinate was
inferred from an address. Investigate Albania in its own right.
