"""GH #2290: 2019-20 household_geovariables via 2-step same-location carry-forward."""
from lsms_library.countries.Tanzania._.tanzania_geovariables import (
    build_household_geovariables_2019,
)
from lsms_library.local_tools import to_parquet

# Literal paths relative to 2019-20/Data/ keep all three source pointers in
# the wave cache fingerprint. Never touch any other 2019-20 module.
to_parquet(build_household_geovariables_2019(
    "HH_SEC_A.dta",
    "../../2008-15/Data/upd4_hh_a.dta",
    "../../2008-15/Data/NPS-R3/HouseholdGeovars_Y3.dta",
), "household_geovariables.parquet")
