"""Build plot_inputs for Burkina Faso EHCVM 2018-19 (GAP 2, item-level).

Self-contained clone of Niger/2018-19/_/plot_inputs.py (no ``import
niger``): helpers inlined; the input / unit / seed-crop maps read from
Burkina's own categorical_mapping.org (harmonize_input, u,
harmonize_seed_crop — copied from Niger).

Household source: s16b_me_bfa2018.dta — the household agricultural-input
roster, one row per input-type the household was asked about.  Columns:
  s16bq01   input type (organic / inorganic fert / phyto / seeds-by-crop)
  s16bq02   USED this input? (1=Oui) — application gate (all Oui in 2018)
  s16bq03a / s16bq03b   quantity used + native unit
  s16bq05 / s16bq07a / s16bq07b   gift flag + quantity + own unit
  s16bq08 / s16bq09a / s16bq09b   purchase flag + quantity + own unit
  s16bq09c  "16B.09c. Montant (CFA)", the amount paid for the quantity bought:
            Value_purchased (GH #2214, Niger's ruling U11), as recorded

ENCODING: loaded with the DEFAULT (utf-8) encoding so the accented French
input / unit labels match the harmonize_input / u / harmonize_seed_crop keys.

The EHCVM roster has NO crop column — the seed's crop is embedded in the
input-type label ('Semences de petit mil'), resolved to the harmonize_food
crop label via harmonize_seed_crop.  Non-seed input rows carry the CROP_NA
sentinel.  i = EHCVM composite via burkina_faso.ehcvm_i (reconciles 100%
with sample()). The s16b grain has no parcel; the combined table stamps it
Farm-level and adds own reported s16a parcel rows (GH #1696).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.ehcvm import served_unit_labels
from lsms_library._parcel_operand import attach_wave, capture_wave
from lsms_library.local_tools import (get_dataframe, to_parquet,
                                       get_categorical_mapping)
from lsms_library.s16b_corrections import correct_s16b, stamp_s16b
from burkina_faso import (ehcvm_i, ehcvm_s16a_plot_inputs,
                          ehcvm_plot_inputs_with_parcels)


# Sentinel for the `crop` index level on input rows that are NOT
# crop-specific.  A non-null token keeps every reported row through the
# framework's groupby(level=...).first() de-dup (which drops NaN keys).
CROP_NA = '(not crop-specific)'
# A blank used-quantity unit is the corpus missing-unit sentinel `Unknown`
# (GH #1041 / #1118), never a minted label.  This used to write 'Manquant',
# which no table maps.
UNIT_NA = 'Unknown'


def _input_maps():
    input_map = get_categorical_mapping(
        tablename='harmonize_input', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    unit_map = get_categorical_mapping(
        tablename='u', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    seed_crop_map = get_categorical_mapping(
        tablename='harmonize_seed_crop', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    return input_map, unit_map, seed_crop_map


def _input_labels(source_labels, input_map):
    lab = source_labels.astype('string')
    return lab.map(lambda x: input_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _seed_crop_labels(source_labels, seed_crop_map):
    """Resolve the crop embedded in a seed-type label ('Semences de petit
    mil' -> 'Mil') via harmonize_seed_crop.  NA for non-seed input rows."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: seed_crop_map.get(x, pd.NA) if pd.notna(x) else pd.NA).astype('string')


def _unit_labels(unit_series, unit_map):
    u = unit_series.astype('string')
    return u.map(lambda x: unit_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _finish_plot_inputs(df, t):
    """Coerce numerics, fill the CROP_NA / UNIT_NA sentinels so the index
    is fully non-null, drop rows with no input identity, build
    (t, i, input, crop, u)."""
    for col in ['Quantity', 'Quantity_purchased', 'Quantity_received_as_gift',
                'Value_purchased']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
    for col in ['Purchased', 'Received_as_gift']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = df[col].astype('boolean')
    for col in ['Unit_purchased', 'Unit_received_as_gift']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = df[col].astype('string')
    df['t'] = t
    df['input'] = df['input'].astype('string')
    if 'crop' not in df.columns:
        df['crop'] = pd.NA
    df['crop'] = df['crop'].astype('string').fillna(CROP_NA)
    df['u'] = df['u'].astype('string').fillna(UNIT_NA)
    df = df[df['input'].notna()]
    keep = ['t', 'i', 'input', 'crop', 'u',
            'Quantity', 'Purchased', 'Quantity_purchased', 'Unit_purchased',
            'Value_purchased', 'Received_as_gift', 'Quantity_received_as_gift',
            'Unit_received_as_gift']
    df = df[[c for c in keep if c in df.columns]]
    df = df.set_index(['t', 'i', 'input', 'crop', 'u'])
    return df


src = get_dataframe('../Data/s16b_me_bfa2018.dta', convert_categoricals=True)
srcn = get_dataframe('../Data/s16b_me_bfa2018.dta', convert_categoricals=False)
# GH #2214. Check the reviewed source lines before mapping units.
srcn, src, reviewed = correct_s16b(srcn, src, country='Burkina_Faso', wave='2018-19')

input_map, unit_map, seed_crop_map = _input_maps()

# Keep only inputs the household actually applied (s16bq02 == 1 = Oui).
applied = srcn['s16bq02'] == 1
src = src[applied.values]
srcn = srcn[applied.values]

hh = srcn.apply(lambda r: ehcvm_i(r['grappe'], r['menage']), axis=1)

# Each flag and unit retains its own source variable's decoded labels.
# Acquisition units are payload columns; u still describes quantity USED.
purchased = src['s16bq08'].map({'Oui': True, 'Non': False})
received_as_gift = src['s16bq05'].map({'Oui': True, 'Non': False})

df = pd.DataFrame({
    'i':                  hh.values,
    'input':              _input_labels(src['s16bq01'], input_map).values,
    'crop':               _seed_crop_labels(src['s16bq01'], seed_crop_map).values,
    'u':                  _unit_labels(src['s16bq03b'], unit_map).values,
    'Quantity':           pd.to_numeric(srcn['s16bq03a'], errors='coerce').values,
    'Purchased':          purchased.values,
    'Quantity_purchased': pd.to_numeric(srcn['s16bq09a'], errors='coerce').values,
    'Unit_purchased':     _unit_labels(src['s16bq09b'], unit_map).values,
    # GH #2214: the amount paid, CFA, as recorded (monetary; currency._DEFAULT_MONETARY).
    'Value_purchased':    pd.to_numeric(srcn['s16bq09c'], errors='coerce').values,
    'Received_as_gift':    received_as_gift.values,
    'Quantity_received_as_gift': pd.to_numeric(srcn['s16bq07a'], errors='coerce').values,
    'Unit_received_as_gift': _unit_labels(src['s16bq07b'], unit_map).values,
})

df = _finish_plot_inputs(df, '2018-19')
# These payload columns do not meet the read-time table named 'u'. Align
# their own decoded labels to the served vocabulary without changing the key.
for column in ('Unit_purchased', 'Unit_received_as_gift'):
    labels = df[column].dropna().unique()
    df[column] = df[column].replace(dict(zip(
        labels, served_unit_labels('Burkina_Faso', labels))))

assert len(df) > 0, 'plot_inputs 2018-19 produced no rows'
# GH #1123: distinct native input slots must retain distinct declared keys,
# even when their measured payloads happen to be equal (ledger sections 2-4).
# Match the Benin/Togo pre-write guard; never let core select a row silently.
dups = df.index[df.index.duplicated()]
assert dups.empty, (
    f"Burkina_Faso plot_inputs 2018-19: {len(dups)} duplicate tuple(s) on "
    "(t, i, input, crop, u); distinct reported input identities collide"
)
with capture_wave('../Data/s16a_me_bfa2018.dta', country='Burkina_Faso',
                  wave='2018-19', table='plot_inputs') as source_evidence:
    parcel_source = get_dataframe('../Data/s16a_me_bfa2018.dta', convert_categoricals=False)
parcels = ehcvm_s16a_plot_inputs(parcel_source, '2018-19')
df = ehcvm_plot_inputs_with_parcels(df, parcels)
df = stamp_s16b(df, reviewed, country='Burkina_Faso', wave='2018-19')
attach_wave(df, source_evidence, country='Burkina_Faso',
            wave='2018-19', table='plot_inputs')
to_parquet(df, 'plot_inputs.parquet')
