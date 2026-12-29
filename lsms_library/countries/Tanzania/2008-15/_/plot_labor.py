"""NPS rounds 1–4 including both 2014–15 samples and both rainy seasons."""
from lsms_library.countries.Tanzania._.tanzania_nps_labor import build_round_plot_labor
from lsms_library.local_tools import to_parquet

# The 2B roster identifies new plots. The year manifest includes the
# 3A and 3B labor members. Keep each literal path in the wave fingerprint.
to_parquet(build_round_plot_labor((
    "NPS-R1/SEC_2B.dta",
    "NPS-R2/AG_SEC2B.dta",
    "NPS-R3/AG_SEC_2B.dta",
    "NPS-R4/ag_sec_2b.dta",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_2b.DTA",
), "upd4_hh_a.dta", (
    # The household's short-rains year (issue 2284).
    "NPS-R1/SEC_3A.dta",
    "NPS-R1/SEC_3B.dta",
    "NPS-R2/AG_FILTERS.dta",
    "NPS-R2/AG_SEC3A.dta",
    "NPS-R2/AG_SEC3B.dta",
    "NPS-R3/FILTERS.dta",
    "NPS-R3/AG_SEC_3A.dta",
    "NPS-R3/AG_SEC_3B.dta",
    "NPS-R4/ag_filters.dta",
    "NPS-R4/ag_sec_3a.dta",
    "NPS-R4/ag_sec_3b.dta",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_filters.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_3a.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_3b.DTA",
)), "plot_labor.parquet")
