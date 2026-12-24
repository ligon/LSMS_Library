"""GH #2097 stage 2: crop_production for NPS rounds 1-4 from the original releases.

Harvest sections 4A (long rains), 4B (short rains), 6A and 6B (12-month tree
crops) with their sale sections 5A, 5B, 7A and 7B; see tanzania_nps_crops.py.
Round 4 has two samples: Refresh (WB 2862) in this folder's Data/, Extended
(WB 3455) in 2014-15-EXT/Data/.
"""
from lsms_library.countries.Tanzania._.tanzania_nps_crops import build_round_crop_production
from lsms_library.datetime_parse import datetime_reports
from lsms_library.local_tools import to_parquet

# Literal Data/-relative names keep these source pointers in the existing
# wave fingerprint. The builder checks them against its sealed manifest.
to_parquet(build_round_crop_production((
    "NPS-R1/SEC_4A.dta",
    "NPS-R1/SEC_4B.dta",
    "NPS-R1/SEC_6A.dta",
    "NPS-R1/SEC_6B.dta",
    "NPS-R1/SEC_5A.dta",
    "NPS-R1/SEC_5B.dta",
    "NPS-R1/SEC_7A.dta",
    "NPS-R1/SEC_7B.dta",
    "NPS-R2/AG_SEC4A.dta",
    "NPS-R2/AG_SEC4B.dta",
    "NPS-R2/AG_SEC6A.dta",
    "NPS-R2/AG_SEC6B.dta",
    "NPS-R2/AG_SEC5A.dta",
    "NPS-R2/AG_SEC5B.dta",
    "NPS-R2/AG_SEC7A.dta",
    "NPS-R2/AG_SEC7B.dta",
    "NPS-R3/AG_SEC_4A.dta",
    "NPS-R3/AG_SEC_4B.dta",
    "NPS-R3/AG_SEC_6A.dta",
    "NPS-R3/AG_SEC_6B.dta",
    "NPS-R3/AG_SEC_5A.dta",
    "NPS-R3/AG_SEC_5B.dta",
    "NPS-R3/AG_SEC_7A.dta",
    "NPS-R3/AG_SEC_7B.dta",
    "NPS-R4/ag_sec_4a.dta",
    "NPS-R4/ag_sec_4b.dta",
    "NPS-R4/ag_sec_6a.dta",
    "NPS-R4/ag_sec_6b.dta",
    "NPS-R4/ag_sec_5a.dta",
    "NPS-R4/ag_sec_5b.dta",
    "NPS-R4/ag_sec_7a.dta",
    "NPS-R4/ag_sec_7b.dta",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_4a.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_4b.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_6a.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_6b.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_5a.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_5b.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_7a.DTA",
    "../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_sec_7b.DTA",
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
)), "crop_production.parquet",
           datetime_audit=datetime_reports("Tanzania", "crop_production"))
