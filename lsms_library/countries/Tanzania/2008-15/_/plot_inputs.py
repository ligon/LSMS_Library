"""Tanzania NPS 2008–15 plot inputs for both seasons in rounds 1–4.

The four original agriculture releases and the Extended sample share
this producer. Keep the literal data paths in the wave fingerprint.
"""
from lsms_library.countries.Tanzania._.tanzania_nps_inputs import build_round_plot_inputs
from lsms_library.local_tools import to_parquet

# Seed in 4A / 4B. The year manifest below already covers the plot
# questions in 3A / 3B, as well as the household filter members.
to_parquet(build_round_plot_inputs((
    "NPS-R1/SEC_4A.dta",
    "NPS-R1/SEC_4B.dta",
    "NPS-R2/AG_SEC4A.dta",
    "NPS-R2/AG_SEC4B.dta",
    "NPS-R3/AG_SEC_4A.dta",
    "NPS-R3/AG_SEC_4B.dta",
    "NPS-R4/ag_sec_4a.dta",
    "NPS-R4/ag_sec_4b.dta",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_4a.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_4b.DTA",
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
)), "plot_inputs.parquet")
