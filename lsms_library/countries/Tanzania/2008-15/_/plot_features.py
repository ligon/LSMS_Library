"""GH #2097: plot_features for NPS rounds 1-4 from the original releases.

Both seasons, one row per plot and season; see tanzania_nps_plots.py.
Round 4 has two samples: Refresh (WB 2862) in this folder's Data/,
Extended (WB 3455) in 2014-15-EXT/Data/.
"""
from lsms_library.countries.Tanzania._.tanzania_nps_plots import build_round_plot_features
from lsms_library.local_tools import to_parquet

# Literal Data/-relative names keep these source pointers in the existing
# wave fingerprint. The builder checks them against its sealed manifest.
to_parquet(build_round_plot_features((
    "NPS-R1/SEC_2A.dta",
    "NPS-R1/SEC_2B.dta",
    "NPS-R1/SEC_3A.dta",
    "NPS-R1/SEC_3B.dta",
    "NPS-R2/AG_SEC2A.dta",
    "NPS-R2/AG_SEC2B.dta",
    "NPS-R2/AG_SEC3A.dta",
    "NPS-R2/AG_SEC3B.dta",
    "NPS-R3/AG_SEC_2A.dta",
    "NPS-R3/AG_SEC_2B.dta",
    "NPS-R3/AG_SEC_3A.dta",
    "NPS-R3/AG_SEC_3B.dta",
    "NPS-R4/ag_sec_2a.dta",
    "NPS-R4/ag_sec_2b.dta",
    "NPS-R4/ag_sec_3a.dta",
    "NPS-R4/ag_sec_3b.dta",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_2a.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_2b.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_3a.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_3b.DTA",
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
)), "plot_features.parquet")
