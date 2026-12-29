"""Original NPS Section 4 crop lines in both seasons and both round 4 samples."""
from lsms_library.countries.Tanzania._.tanzania_plantings import build_round_plantings
from lsms_library.local_tools import to_parquet

# Keep the crop files, cover and short-rains year inputs in the wave fingerprint.
to_parquet(build_round_plantings((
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
)), "plantings.parquet")
