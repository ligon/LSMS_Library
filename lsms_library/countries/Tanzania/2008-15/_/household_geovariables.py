"""GH #449 / #2290: exact source declarations for the 2008-15 household geovariables producer."""
from lsms_library.countries.Tanzania._.tanzania_geovariables import build_geovariables
from lsms_library.local_tools import to_parquet

# Literal Data/-relative names keep these source pointers in the existing
# wave fingerprint. The builder checks them against its sealed manifest.
to_parquet(build_geovariables(
    "household_geovariables", (
        "NPS-R1/HH.Geovariables_Y1.dta",
        "NPS-R2/HH.Geovariables_Y2.dta",
        "NPS-R3/HouseholdGeovars_Y3.dta",
        "NPS-R4/npsy4.ea.offset.dta",
    ), "upd4_hh_a.dta",
), "household_geovariables.parquet")
