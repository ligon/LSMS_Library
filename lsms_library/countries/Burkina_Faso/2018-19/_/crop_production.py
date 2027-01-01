"""Build crop_production for Burkina Faso EHCVM 2018-19 (GAP 1, item-level).

Self-contained clone of Niger/2018-19/_/crop_production.py (no
``import niger``): the helper logic is inlined and the crop / unit maps are
read from Burkina's own categorical_mapping.org (harmonize_food + u).

Single source file: s16c_me_bfa2018.dta (agriculture crop/harvest module).
One row per reported (field, parcel, crop) harvest record.  Harvest qty +
unit (s16cq12a / s16cq12b), sold qty + unit (s16cq16a / s16cq16b -> the
``Unit_sold`` column, GH #824), sale value (s16cq17), and the intercrop flag
(s16cq07) are ALL recorded at this plot-crop grain, so no cross-file join is
needed and no row is added, removed or re-keyed by the sold unit.

ENCODING: loaded with the DEFAULT (utf-8) encoding so the French crop / unit
labels keep their accents and match the harmonize_food / u table keys.

Index = (t, i, plot_id, crop, u, condition, production_obs); plot_id = "{s16cq02}_{s16cq03}"
aligns with plot_features' plot_id.  production_obs (GH #1436, the Niger #1360 level) is
`unresolved_observation` on every row: this wave is unique without it; 2021-22 needs
it.  i = EHCVM composite via burkina_faso.ehcvm_i (reconciles 100% with sample()).
Unmapped crop / unit labels pass through unchanged (kept visible; the GAP-1
reported-only rule).

``condition`` is the harvest's own "Etat du produit" (s16cq12c, GH #1436), read
by code and folded from five answers to three tokens; the column
``condition_native`` keeps the answer as recorded. The separate s16cq16c sold
answer uses that same own-wave fold in ``Condition_sold`` and remains literal in
``condition_sold_native`` (GH1528); a blank sold answer stays NA.

GH #1963 adds estimated kilograms on unit code 3, using the 2014 EMC crop
medians for the harvest and the sale independently. This wave records no
kilograms for either role. Its s16cq16c remains the sold state.

GH #2203: a line answering s16cq10 ("finished?") Non with a recorded s16cq12a is a
harvest so far, not the season's, and carries
``Burkina_Faso::crop_production::harvest-to-date`` (the #1437 key 2014 and 2021-22
already carry), through ``ehcvm.stamp_harvest_to_date``.  The value is unchanged.
"""
import sys

sys.path.append('../../_/')
import pandas as pd
from lsms_library.ehcvm import (crop_condition_codes, crop_condition_labels,
                                stamp_harvest_to_date, _serve_harvest_status)

from lsms_library.local_tools import (get_dataframe, to_parquet, format_id,
                                       get_categorical_mapping)
from burkina_faso import (add_emc_plate_kg, add_harvest_container_kg,
                          check_harvest_container_codes, check_plate_codes, ehcvm_i)
from mapping import KEY_HARVEST_TO_DATE


def _crop_maps():
    crop_map = get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    unit_map = get_categorical_mapping(
        tablename='u', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    return crop_map, unit_map


def _crop_labels(source_labels, crop_map):
    """Map a crop column (string labels) through harmonize_food.  Unmapped
    labels pass through unchanged."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: crop_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _unit_labels(unit_series, unit_map):
    """Map a unit column (string labels) through the u table.  Unmapped
    labels pass through unchanged."""
    u = unit_series.astype('string')
    return u.map(lambda x: unit_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _crop_conditions(codes):
    """Map raw "Etat du produit" codes (``convert_categoricals=False``) through
    ``harmonize_crop_condition_ehcvm1`` (GH #1436).  The table is read strictly:
    a missing table must not serve every row as the sentinel.  A blank or
    off-scheme code becomes ``unknown_condition``, a real value and never NA,
    because a null index key is deleted by the next ``groupby`` (GH #323 3b)."""
    table = get_categorical_mapping(
        tablename='harmonize_crop_condition_ehcvm1', idxvars='Code',
        **{'Preferred Label': 'Preferred Label'})
    table = {int(code): token for code, token in table.items()}
    assert sorted(table) == [1, 2, 3, 4, 5], f'harmonize_crop_condition_ehcvm1: {table}'
    return crop_condition_codes(pd.to_numeric(codes, errors='coerce'), table).fillna('unknown_condition')


def _crop_condition_labels(labels):
    """The state as the survey recorded it, for ``condition_native``: *labels* is
    the column read with ``convert_categoricals=True``.  A blank stays NA, never a
    sentinel, because a column has no NaN-key hazard (ruling @ligon 2026-11-04,
    GH #1436)."""
    return crop_condition_labels(labels)


def _crop_sold_conditions(codes):
    """Reuse the own-wave harvest fold, with NA for a column (ledger1528 §3)."""
    folded = _crop_conditions(codes)
    return folded.where(folded != 'unknown_condition', pd.NA)


def _finish_crop_production(df, t):
    """Tag t, build the (t, i, plot_id, crop, u, condition, production_obs) index,
    coerce numerics, drop rows with no crop recorded."""
    for col in ['Quantity', 'Quantity_sold', 'Value_sold']:
        df[col] = pd.to_numeric(df.get(col), errors='coerce').astype('Float64')
    if 'harvest_month' not in df.columns:
        df['harvest_month'] = pd.NA
    df['harvest_month'] = pd.to_numeric(df['harvest_month'], errors='coerce').astype('Float64')
    if 'intercropped' not in df.columns:
        df['intercropped'] = pd.NA
    df['intercropped'] = df['intercropped'].astype('boolean')
    df['t'] = t
    df['crop'] = df['crop'].astype('string')
    df['u'] = df['u'].astype('string')
    # Unit_sold (GH #824; mirrors Niger/_/niger.py:_finish_crop_production):
    # the unit the SALE was reported in, a per-row COLUMN beside the harvest
    # unit `u` (which is the index level), canonicalised through the same `u`
    # table at build time.  NA-bearing, never sentinel-filled (canonical
    # data_info.yml, Unit_sold note): NA says "no sale, or a sale whose unit
    # the survey did not record", which no unit label can say.  Burkina's `u`
    # table maps nothing to 'Unknown' today, so the fold below is a guard,
    # kept so the contract cannot drift from Niger's if the table gains a
    # missing-marker row.
    if 'Unit_sold' not in df.columns:
        df['Unit_sold'] = pd.NA
    df['Unit_sold'] = df['Unit_sold'].astype('string')
    df['Unit_sold'] = df['Unit_sold'].where(df['Unit_sold'] != 'Unknown', pd.NA)
    for col in ('Condition_sold', 'condition_sold_native'):
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = df[col].astype('string')
    df = df[df['crop'].notna()]
    keep = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'Quantity',
            'Quantity_sold', 'Value_sold', 'Unit_sold', 'harvest_month',
            'intercropped', 'condition_native', 'Condition_sold', 'condition_sold_native',
            'finished', 'HarvestStatusCode']
    df = df[[c for c in keep if c in df.columns]]
    df['condition'] = df['condition'].astype('string')
    df['condition_native'] = df['condition_native'].astype('string')
    # The canonical sentinel, spelled here: this wave is unique without the level
    # (GH #1436; Niger's 2018-19 carries the same).  2021-22 serves line tokens.
    df['production_obs'] = pd.Series('unresolved_observation', index=df.index, dtype='string')
    df = df.set_index(['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs'])
    return df


# convert_categoricals=True (default utf-8 encoding) so crop / unit value
# labels arrive as the accented strings harmonize_food / the u table key on.
src = get_dataframe('../Data/s16c_me_bfa2018.dta', convert_categoricals=True)
src_codes = get_dataframe('../Data/s16c_me_bfa2018.dta', convert_categoricals=False)

crop_map, unit_map = _crop_maps()

hh = src_codes.apply(lambda r: ehcvm_i(r['grappe'], r['menage']), axis=1)
field = src_codes['s16cq02'].apply(format_id)
parcel = src_codes['s16cq03'].apply(format_id)
plot = field.astype(str) + '_' + parcel.astype(str)

# intercrop: s16cq07 'Association de cultures' -> True, 'Pure' -> False
intercropped = src['s16cq07'].map({'Association de cultures': True, 'Pure': False})

# GH #2203: s16cq10 is this wave's "finished?" gate (2021-22 asks it at s16cq11).  Read
# by label, as 2021-22 and Mali read theirs, bound here to code 2.
finished = src['s16cq10'].astype('string').str.strip()
assert (finished.eq('Non').fillna(False).to_numpy(dtype=bool)
        == pd.to_numeric(src_codes['s16cq10'], errors='coerce').eq(2).to_numpy(dtype=bool)).all(), \
    'crop_production 2018-19: s16cq10 Non is not code 2'

df = pd.DataFrame({
    'i':             hh.values,
    'plot_id':          plot.values,
    'crop':          _crop_labels(src['s16cq04'], crop_map).values,
    'u':             _unit_labels(src['s16cq12b'], unit_map).values,
    # By code; the fold is ruled, see categorical_mapping.org (GH #1436).
    'condition':     _crop_conditions(src_codes['s16cq12c']).values,
    # What the fold cannot show: the answer as recorded, by label.
    'condition_native': _crop_condition_labels(src['s16cq12c']).values,
    'Quantity':      src['s16cq12a'].values,
    'Quantity_sold': src['s16cq16a'].values,
    'Value_sold':    src['s16cq17'].values,
    # The SOLD unit (s16cq16b), a second unit on the same line (GH #824);
    # identical 7-label set to the harvest unit s16cq12b, same `u` table.
    'Unit_sold':     _unit_labels(src['s16cq16b'], unit_map).values,
    # Own SOLD answer; s16cq12c describes the harvest, not this sale (GH1528).
    'Condition_sold': _crop_sold_conditions(src_codes['s16cq16c']).values,
    'condition_sold_native': _crop_condition_labels(src['s16cq16c']).values,
    'intercropped':  intercropped.values,
    'finished':      finished.values,
    'HarvestStatusCode': src_codes['s16cq10'].values,
})

check_plate_codes(src_codes['s16cq12b'], df['u'])
check_harvest_container_codes(src_codes['s16cq12b'], df['u'])
check_plate_codes(src_codes['s16cq16b'], df['Unit_sold'])
df = add_emc_plate_kg(_finish_crop_production(df, '2018-19'))
df = add_harvest_container_kg(df)  # GH #1976, harvest only
# After the tail and the plate kilograms, so the key rides on served rows and joins
# whatever the row already carries (derivations.MULTI_SEP, sorted).
df = stamp_harvest_to_date(df, KEY_HARVEST_TO_DATE)
df = _serve_harvest_status(df, labelled_three=False)

assert len(df) > 0, 'crop_production 2018-19 produced no rows'
to_parquet(df, 'crop_production.parquet')
