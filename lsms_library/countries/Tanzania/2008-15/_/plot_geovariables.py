"""GH #449: exact source declarations for the plot geovariables producer."""
from lsms_library.countries.Tanzania._.tanzania_geovariables import build_geovariables
from lsms_library.local_tools import to_parquet

# Literal Data/-relative names keep these source pointers in the existing
# wave fingerprint. The builder checks them against its sealed manifest.
to_parquet(build_geovariables(
    "plot_geovariables", (
        "NPS-R1/Plot.Geovariables_Y1_revised2.dta",
        "NPS-R2/Plot.Geovariables_Y2.dta",
        "NPS-R3/PlotGeovars_Y3.dta",
    ), "upd4_hh_a.dta",
), "plot_geovariables.parquet")
