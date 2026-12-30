"""GH #2290: 2020-21 household_geovariables via Refresh same-location carry-forward."""
from lsms_library.countries.Tanzania._.tanzania_geovariables import (
    build_household_geovariables_2020,
)
from lsms_library.local_tools import to_parquet

# Literal paths relative to 2020-21/Data/ keep all three source pointers in
# the wave cache fingerprint.
to_parquet(build_household_geovariables_2020(
    "hh_sec_a.dta",
    "../../2008-15/Data/upd4_hh_a.dta",
    "../../2008-15/Data/NPS-R4/npsy4.ea.offset.dta",
), "household_geovariables.parquet")
