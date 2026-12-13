"""Build plot_features for Nigeria GHS-Panel wave 4 (2018-19; GH #167).

Post-planting block at t = 2018Q3.  Area (sect11a1) joined onto
plot detail (sect11b1) on (hhid, plotid).  A post-harvest block at
t = 2019Q1 follows (issue 1899): unlike W1-W3, which serve every
post-harvest plot record, it serves only the plots measured by GPS at
that visit, never the previous-visit preloads.

TRAP (recon): in W4 the AREA NUMBER is s11aq4aa.  s11aq4a is a GPS
yes/no FLAG (1/2), NOT the area -- do not use it.

PlotSlope from the plot-geovariables file (srtmslp_nga, percent), joined
on (hhid, plotid).
"""
import sys

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from nigeria import plot_features_for_wave, PP_QUARTER

t = PP_QUARTER['2018-19']

area = get_dataframe('../Data/sect11a1_plantingw4.dta',
                     convert_categoricals=False)
detail = get_dataframe('../Data/sect11b1_plantingw4.dta',
                       convert_categoricals=False)
geovar = get_dataframe('../Data/nga_plotgeovariables_y4.dta',
                       convert_categoricals=False)

colmap = dict(
    hhid='hhid', plot_id='plotid',
    area_est='s11aq4aa',        # NOT s11aq4a (that is a GPS yes/no flag)
    area_unit='s11aq4b', area_gps='s11aq4c',
    acquire='s11b1q4',          # tenure (7 codes)
    soil_type='s11b1q44',
    irrigated='s11b1q39',
    certificate='s11b1q7',      # land-ownership certificate
    erosion='s11b1q49',         # erosion-protection measure
    fallow='s11b1q28',          # main-use code 1 = fallow
    slope='srtmslp_nga',
)

df = plot_features_for_wave(t, area, detail, colmap, geovar=geovar)

assert df.index.is_unique, "Non-unique (t, i, plot_id) in plot_features 2018-19"
assert len(df) > 0, "plot_features 2018-19 produced no rows"

# GH587: own PH A1 records; issue 1899 keeps only those measured at this
# visit. The preceding PP block remains unchanged.
from nigeria_ph_plot_features import admit_ph_plot_source, append_ph_plot_features

admit_ph_plot_source('2018-19', '../Data/secta1_harvestw4.dta')
ph = get_dataframe('../Data/secta1_harvestw4.dta', convert_categoricals=False)
df = append_ph_plot_features(df, ph, '2018-19')

to_parquet(df, 'plot_features.parquet')
