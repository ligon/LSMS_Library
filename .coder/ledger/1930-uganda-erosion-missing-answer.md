# Issue 1930 | Uganda numeric erosion response missingness

Extend the same missing-answer repair to the numeric erosion flag, without
changing any recorded answer. Use the existing plot helper, nullable Boolean
dtype and declared physical 2015-16 AGSEC2A and AGSEC2B input roles. The stock
numeric code 8 explicitly reports no facility. Missing input is not a report.
The stock second predicate already leaves missing out of positive reports.

Keep omitted erosion fields missing, retain existing positive numeric and
legacy text interpretation, and do not add an out-of-menu code rule. Verify
missing, 8 and 1 in each real 2015-16 colmap, plus omitted-column and 2009-10
placeholder controls. The common Uganda module is already changed by the
other 1930 predicates. Measure the same cache cohort on the exact final
candidate rather than assume a separate rewarm. Generated-only verification.
