"""Build plot_inputs for Senegal EHCVM 2018-19 (GAP 2, item-level).

Cloned from the Niger EHCVM template (Niger/2018-19/_/plot_inputs.py).
Single source file: s16b_me_sen2018.dta — the household agricultural-input
roster, one row per input-type the household was asked about.  Columns:
  s16bq01   input type (organic / inorganic fert / phyto / seeds-by-crop)
  s16bq02   USED this input? (1=Oui) — application gate (all 1 in 2018)
  s16bq03a / s16bq03b   quantity used + native unit
  s16bq05 / s16bq07a / s16bq07b   GIFT: received as a gift or donation?
            (Oui / Non), the quantity received, and its own unit -- the file's
            label is "16B.05. Avez-vous obtenu [INTRANT] sous forme de cadeau ou
            de don?"
  s16bq08 / s16bq09a / s16bq09b   PURCHASE: "16B.08. Avez-vous acheté
            [INTRANT]?", the quantity bought, and its own unit

THE PURCHASE IS s16bq08 (ruling @ligon 2026-11-13, "Extend to all four now
(Recommended)", which extends "Fix all three now" to Senegal 2018-19; Togo's
408d02a24 is the template).  Until 2026-11-13 this script served the GIFT
answers under Purchased / Quantity_purchased; they now ride in
Received_as_gift / Quantity_received_as_gift, as Senegal 2021-22 (GH #1483)
serves them.  Each acquisition unit is decoded from its OWN value labels and
served in the vocabulary the API serves `u` in (ehcvm.served_unit_labels).
`u` still describes the quantity USED.
s16bq09c, the CFA paid for the quantity bought, is Value_purchased (GH #2214, on
Niger's ruling U11): as recorded, monetary, never masked with a quantity code, and
never a reason to serve a row.  See _/CONTENTS.org.

We keep s16bq02==1 (applied) rows.  The EHCVM roster has NO crop column —
the seed's crop is embedded in the input-type label ('Semences de petit
mil'), resolved to a crop label via harmonize_seed_crop: the labels
crop_production serves for the crop (GH #1119: 'Maïs', 'Niébé', 'Mil', ...),
or a catch-all ('Autre céréale', 'Autre tubercule', 'Autre crop').
Non-seed input rows carry the CROP_NA sentinel.  Grain (t, i, input, crop,
u); no plot column (EHCVM records inputs at the household x input grain).

This script is SELF-CONTAINED — it inlines the Senegal household-id
formatter (matching sample() / livestock.py: grappe + '0' + zero-padded
menage, NO 'E_' prefix), the input / seed-crop / unit label mappers, and
the finishing tail.  The harmonize_input / harmonize_seed_crop tables were
copied from Niger into Senegal's categorical_mapping.org (with the
Senegal-specific 'Semences d'arachide' -> Arachide seed slot added).

A SACK OF MINERAL FERTILISER IS STATED AT 50 KG (ruling @ligon 2026-12-31,
GH #2485).  The use card's sixth unit is an unsized `Sac`.  An applied line of
urea, phosphate, NPK or DAP and other inorganic fertiliser (s16bq01 3-6) with
a positive quantity in `Sac` is served with u = 'Sac (50 kg)' under
Senegal::plot_inputs::fertiliser-sack-stated-50kg.  Quantity stays the number
of sacks, and in this wave the label 'Sac (50 kg)' can only have been `Sac`
(u_native is a 2021-22 column; Country.derivation_inputs returns s16bq03b).
Seed, organic and phytosanitary sacks keep `Sac`.  The one shared step is in
_/s16b_2021.py, which 2021-22 uses too.  One such line (household 486004, 50
`Sac` of urea beside 50 Kg bought at 160 FCFA/kg) is probably kilograms and is
not stated: it keeps `Sac` under fertiliser-sack-probable-kilograms (guard
ruling of 2026-12-31).
"""
from pathlib import Path
import sys

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / '_'))

from s16b_2021 import (derive_fertiliser_sack_50kg, derive_sack_probable_kilograms,
                       kilogram_priced_equal_purchase, mineral_fertiliser_sacks)

import lsms_library.local_tools as tools
from lsms_library.ehcvm import served_unit_labels
from lsms_library.local_tools import get_dataframe, to_parquet
from lsms_library.s16b_corrections import correct_s16b, stamp_s16b


# See _finish_plot_inputs: a non-null token keeps non-crop-specific rows from
# being silently dropped by the framework's NaN-key duplicate collapse.
CROP_NA = '(not crop-specific)'


def i(value):
    """Senegal EHCVM household id from (grappe, menage): grappe + '0' +
    zero-padded (2-digit) menage.  Matches sample() / livestock.py (NO
    'E_' prefix).  Built positionally (``.iloc``)."""
    g = tools.format_id(value.iloc[0])
    m = tools.format_id(value.iloc[1], zeropadding=2)
    if g is None or m is None:
        return None
    return g + '0' + m


def _input_maps():
    """Load the harmonize_input (input-type) and u (unit) string->label maps,
    plus the harmonize_seed_crop map (EHCVM seed-label -> crop).  Keyed on
    Original Label."""
    input_map = tools.get_categorical_mapping(
        tablename='harmonize_input', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    unit_map = tools.get_categorical_mapping(
        tablename='u', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    seed_crop_map = tools.get_categorical_mapping(
        tablename='harmonize_seed_crop', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    return input_map, unit_map, seed_crop_map


def _input_labels(source_labels, input_map):
    """Map an input-type column through harmonize_input.  Unmapped labels
    pass through unchanged (kept visible, flagged by the sanity checker)."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: input_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _unit_labels(unit_series, unit_map):
    """Map a native-unit column through the ``u`` table.  Unmapped labels
    pass through unchanged."""
    u = unit_series.astype('string')
    return u.map(lambda x: unit_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _seed_crop_labels(source_labels, seed_crop_map):
    """Resolve the crop embedded in a seed-type label ('Semences de petit
    mil' -> 'Mil') via harmonize_seed_crop.  Returns NA for any label not in
    the seed-crop table (i.e. non-seed input rows)."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: seed_crop_map.get(x, pd.NA) if pd.notna(x) else pd.NA).astype('string')


def _served_units(series):
    """Each acquisition-unit label as the API serves `u` (Kilogramme -> Kg via
    the global u table); NA stays NA.  Same helper as Togo 2018 / 2021-22."""
    raw = series.astype('string').str.strip()
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('Senegal', known)))
    return raw.map(served).astype('string')


def _finish_plot_inputs(df, t):
    """Common tail: coerce numeric columns, guarantee the full schema column
    set, build the (t, i, input, crop, u) index.  Drops rows with no input
    identity.  The `crop` index level is filled with the CROP_NA sentinel
    wherever no crop applies; the native unit `u` with the corpus missing-unit
    sentinel 'Unknown' (GH #1118; it was the minted 'Manquant', and no applied
    2018-19 line lacks a unit, so the fill serves 0 rows today) — so neither
    index level is null and no row is lost to the framework's NaN-key
    duplicate collapse."""
    for col in ['Quantity', 'Quantity_purchased', 'Value_purchased', 'Quantity_received_as_gift']:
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
    df['u'] = df['u'].astype('string').fillna('Unknown')
    df = df[df['input'].notna()]
    keep = ['t', 'i', 'input', 'crop', 'u',
            'Quantity', 'Purchased', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased',
            'Received_as_gift', 'Quantity_received_as_gift',
            'Unit_received_as_gift']
    df = df[[c for c in keep if c in df.columns]]
    df = df.set_index(['t', 'i', 'input', 'crop', 'u'])
    return df


src = get_dataframe('../Data/s16b_me_sen2018.dta', convert_categoricals=True)
srcn = get_dataframe('../Data/s16b_me_sen2018.dta', convert_categoricals=False)
# GH #2214. Check the reviewed source lines before mapping units.
srcn, src, reviewed = correct_s16b(srcn, src, country='Senegal', wave='2018-19')

input_map, unit_map, seed_crop_map = _input_maps()

# Keep only inputs the household actually applied (s16bq02 == 1 = Oui).
applied = srcn['s16bq02'] == 1
src = src[applied.values]
srcn = srcn[applied.values]

hh = srcn.apply(lambda r: i(pd.Series([r['grappe'], r['menage']])), axis=1)

# The purchase is s16bq08 / s16bq09a / s16bq09b; the gift is s16bq05 /
# s16bq07a / s16bq07b (labels via convert_categoricals; see the docstring).
yes_no = {'Oui': True, 'Non': False}
purchased = src['s16bq08'].astype('string').map(yes_no)
received_as_gift = src['s16bq05'].astype('string').map(yes_no)

df = pd.DataFrame({
    'i':                  hh.values,
    'input':              _input_labels(src['s16bq01'], input_map).values,
    'crop':               _seed_crop_labels(src['s16bq01'], seed_crop_map).values,
    'u':                  _unit_labels(src['s16bq03b'], unit_map).values,
    'Quantity':           pd.to_numeric(srcn['s16bq03a'], errors='coerce').values,
    'Purchased':          purchased.values,
    'Quantity_purchased': pd.to_numeric(srcn['s16bq09a'], errors='coerce').values,
    'Unit_purchased':     _served_units(src['s16bq09b']).values,
    # GH #2214: 16B.09c, the CFA paid for the quantity bought, as recorded (monetary).
    'Value_purchased':    pd.to_numeric(srcn['s16bq09c'], errors='coerce').values,
    'Received_as_gift':   received_as_gift.values,
    'Quantity_received_as_gift': pd.to_numeric(srcn['s16bq07a'], errors='coerce').values,
    'Unit_received_as_gift': _served_units(src['s16bq07b']).values,
})

df = _finish_plot_inputs(df, '2018-19')

assert len(df) > 0, 'plot_inputs 2018-19 produced no rows'
# GH #1123: distinct native input slots must keep distinct declared keys,
# even when their payloads happen to be equal.  Until GH #1123 a
# non-injective harmonize_seed_crop pooled
#   slots 15+20 and 19+20 (the three catch-all seed slots)
# onto one 'Autre crop' key and core silently kept one row.  Same guard as
# Burkina_Faso/Benin/Togo; it reports a count only, never a source key.
dups = df.index[df.index.duplicated()]
assert dups.empty, (
    f"Senegal plot_inputs 2018-19: {len(dups)} duplicate tuple(s) on "
    "(t, i, input, crop, u); distinct reported input identities collide"
)
df = stamp_s16b(df, reviewed, country='Senegal', wave='2018-19')
# GH #2485.  The rows are still the applied source lines, in file order.
assert len(df) == len(srcn), 'Senegal plot_inputs 2018-19: a source line was dropped'
sacks = mineral_fertiliser_sacks(srcn['s16bq01'], df.index.get_level_values('u'),
                                 srcn['s16bq03a'], recorded_unit='Sac')
# Guard ruling of 2026-12-31: a sack line whose own purchase reads as kilograms
# (bought in Kg, in the same number, at a kilogram price) is probably kilograms.
# It keeps `Sac` and no weight, under fertiliser-sack-probable-kilograms.
doubt = sacks & kilogram_priced_equal_purchase(df, srcn['s16bq01'])
df = derive_sack_probable_kilograms(df, doubt, recorded_unit='Sac')
df = derive_fertiliser_sack_50kg(df, sacks & ~doubt, recorded_unit='Sac')
to_parquet(df, 'plot_inputs.parquet')
