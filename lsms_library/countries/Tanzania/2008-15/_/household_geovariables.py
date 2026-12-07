"""GH #449: exact source declarations for the household geovariables producer."""
from lsms_library.countries.Tanzania._.tanzania_geovariables import build_geovariables
from lsms_library.local_tools import to_parquet

# Literal Data/-relative names keep these source pointers in the existing
# wave fingerprint. The builder checks them against its sealed manifest.
to_parquet(build_geovariables(
    "household_geovariables", (
        "NPS-R1/HH.Geovariables_Y1.dta",
        "NPS-R2/HH.Geovariables_Y2.dta",
        "NPS-R3/HouseholdGeovars_Y3.dta",
    ), "upd4_hh_a.dta",
), "household_geovariables.parquet")
