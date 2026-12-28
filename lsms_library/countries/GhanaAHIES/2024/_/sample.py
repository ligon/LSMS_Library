#!/usr/bin/env python
"""Sample (cluster identity, weights, strata) for GhanaAHIES 2024, all four
quarters (t = 2024Q1 .. 2024Q4) from the one person x quarter file.

Source: ../Data/2024 AHIES Q1-Q4_20250827.dta (188,500 x 838; person x
quarter, Sections 1-4 plus design variables).  Read once through
get_dataframe (~20 s, ~3 GB); every household-level attribute used here is
constant within a household-quarter (checked in build_sample), so the
script keeps one row per (cluster, HholdID, quarter).

Keys: i = "{cluster}-{HholdID}" (stable panel household id; the shipped
`hhid` is quarter-scoped and is NOT `i`); t = `quarter` ('2024Q1' ...).

Derivation names the region × locality construction on every row (GH #1577).

Columns: v = cluster (EA number 1-600, as a string); weight = panel_weight =
hh_weight RAW (the survey ships one household weight per quarter and no
separate longitudinal weight; the library normalises to within-wave mean 1 at
read -- the parquet keeps expansion weights, household-grain mean 901-928 in
2024, person-grain 833-854). The library builds strata as
"{region}-{Urban|Rural}" and takes Rural from urbrur ('Urban'/'Rural').
There are 304 urban and 296 rural EAs.

Idiosyncrasies: 600 clusters in every quarter; region and urbrur are constant
within a cluster (0 disagreements).  The 2023Q3 hh_weight half-scale anomaly
is a 2023-folder matter (see CONTENTS.org) and does not touch this file.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / '_'))
from ghanaahies import build_sample  # noqa: E402
from lsms_library.local_tools import get_dataframe, to_parquet  # noqa: E402

PERSON_FILE = '../Data/2024 AHIES Q1-Q4_20250827.dta'

sample = build_sample(get_dataframe(PERSON_FILE))

to_parquet(sample, 'sample.parquet')
