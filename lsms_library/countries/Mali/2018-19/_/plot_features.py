"""Build plot_features for Mali EHCVM 2018-19 (GH #167; EHCVM cluster).

Single source file: s16a_me_mli2018.dta (agriculture-parcel module,
7,323 rows).  plot_id = "{field_no}_{parcel_no}" (s16aq02 _ s16aq03);
unique within each (grappe, menage).  See
lsms_library/countries/Mali/_/mali.py:plot_features_for_wave for the
harmonization shared across all EHCVM waves and the six sibling
countries.
"""
import importlib.util
from pathlib import Path

from lsms_library._parcel_operand import attach_wave
from lsms_library.local_tools import (_capture_dvc_l1_stata, _exec_declared_source_module,
                                      get_dataframe, to_parquet)

# The Wave key owns the configured country source, not a named module or pyc.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'mali.py'
_spec = importlib.util.spec_from_file_location('_mali_2018_plot_features_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
plot_features_for_wave = _country.plot_features_for_wave


# convert_categoricals=False keeps the integer s16a codes that the
# categorical_mapping.org harmonize_* tables key on.
with _capture_dvc_l1_stata('../Data/s16a_me_mli2018.dta') as source_receipt:
    src = get_dataframe('../Data/s16a_me_mli2018.dta', convert_categoricals=False)

colmap = dict(
    grappe        = 'grappe',
    menage        = 'menage',
    field_no      = 's16aq02',
    parcel_no     = 's16aq03',
    area_gps      = 's16aq47',
    gps_measured  = 's16aq45',
    area_est      = 's16aq09a',
    area_est_unit = 's16aq09b',
    tenure        = 's16aq10',
    tenure_system = 's16aq13',
    soil_type     = 's16aq18',
    water_source  = 's16aq17',
    topography    = 's16aq19',
    soil_fertility= 's16aq20',
)

df = plot_features_for_wave('2018-19', src, colmap)

assert df.index.is_unique, "Non-unique (t, i, plot_id) index in plot_features 2018-19"
assert len(df) > 0, "plot_features 2018-19 produced no rows"

# Area operand only (GH #1696 ledger §§3-5). Old parquets and other
# routes need not carry a positive receipt.
attach_wave(df, source_receipt, country='Mali', wave='2018-19', table='plot_features')

to_parquet(df, 'plot_features.parquet')
