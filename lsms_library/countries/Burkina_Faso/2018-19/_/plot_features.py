"""Build plot_features for Burkina Faso EHCVM 2018-19 (GH #167; EHCVM cluster).

Single source file: s16a_me_bfa2018.dta (agriculture-parcel module).
plot_id = "{field_no}_{parcel_no}" (s16aq02 _ s16aq03); unique within
each (grappe, menage).  See
lsms_library/countries/Burkina_Faso/_/burkina_faso.py:plot_features_for_wave
for the harmonization shared across both EHCVM waves (copied from the
Mali EHCVM reference, PR #284).

Household id (GH #460): the 2018-19 wave's mapping.py overrides i() to
the canonical EHCVM form (grappe + '0' + 2-digit menage), so sample() /
household_roster carry 7-char ids for 3-digit menage.  This script must
build plot_features' i with the SAME formatter, so it passes ehcvm_i.
The previous default (the country-level 3-digit i()) stranded ~30% of
2018-19 plot_features households off sample() (the #460 i-key bug).
"""
import importlib.util
from pathlib import Path

from lsms_library._parcel_operand import attach_wave, capture_wave
from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# Both exports come from the configured country source named by the build key.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'burkina_faso.py'
_spec = importlib.util.spec_from_file_location('_burkina_2018_plot_features_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
plot_features_for_wave = _country.plot_features_for_wave
ehcvm_i = _country.ehcvm_i


# convert_categoricals=False keeps the integer s16a codes that the
# categorical_mapping.org harmonize_* tables key on.
with capture_wave('../Data/s16a_me_bfa2018.dta', country='Burkina_Faso',
                  wave='2018-19', table='plot_features') as source_evidence:
    src = get_dataframe('../Data/s16a_me_bfa2018.dta', convert_categoricals=False)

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
)

df = plot_features_for_wave('2018-19', src, colmap, id_fn=ehcvm_i)

assert df.index.is_unique, "Non-unique (t, i, plot_id) index in plot_features 2018-19"
assert len(df) > 0, "plot_features 2018-19 produced no rows"

attach_wave(df, source_evidence, country='Burkina_Faso',
            wave='2018-19', table='plot_features')
to_parquet(df, 'plot_features.parquet')
