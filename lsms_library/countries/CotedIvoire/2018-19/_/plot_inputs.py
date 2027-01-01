"""Build plot_inputs for CotedIvoire EHCVM 2018-19 (GAP 2, item-level).

Single source file: ../Data/Menage/s16b_me_CIV2018.dta — the household
agricultural-input roster, one row per input-type the household used.
Columns (verified identical to Niger's EHCVM 2018-19 s16b):
  s16bq01   input type (organic / inorganic fert / phyto / seeds-by-crop)
  s16bq02   USED this input? (1=Oui) — application gate (all 1 here)
  s16bq03a / s16bq03b   quantity used + native unit (`u`)
  s16bq05 / s16bq07a / s16bq07b   GIFT: received as a gift or donation?
            (Oui / Non), the quantity received, and its own unit
  s16bq08 / s16bq09a / s16bq09b   PURCHASE: bought? (Oui / Non), the
            quantity bought, and its own unit

THE PURCHASE IS s16bq08 (ruling @ligon 2026-11-13, "Extend to all four now
(Recommended)", which extends "Fix all three now" to Cote d'Ivoire 2018-19;
Togo's 408d02a24 is the template).  Until 2026-11-13 this script served the
GIFT answers (s16bq05 / s16bq07a) under Purchased / Quantity_purchased; they
now ride in Received_as_gift / Quantity_received_as_gift, as Cote d'Ivoire
2021-22 serves them.  Each acquisition unit is decoded from its OWN value
labels and served in the vocabulary the API serves `u` in
(ehcvm.served_unit_labels).  `u` still describes the quantity USED.
s16bq09c, the CFA paid for the quantity bought, is Value_purchased (GH #2214, on
Niger's ruling U11): monetary, never masked with a quantity code, and never a reason
to serve a row.  As recorded except on twelve pinned lines (maintainer, 2026-12-24),
two registered derivations of the country module: one herbicide purchase, quantity
bought and payment divided by 1,000, and eleven fertilizer payments divided by 50.

We keep s16bq02==1 (applied) rows.  The EHCVM roster has NO crop column —
the seed's crop is embedded in the input-type label ('Semences de riz'),
resolved to the crop label via harmonize_seed_crop (cloned from Niger into
CotedIvoire's categorical_mapping.org).  Non-seed input rows carry the
CROP_NA sentinel.  Grain (t, i, input, crop, u).

i is CotedIvoire's EHCVM composite id (grappe + zero-padded(3) menage; NO
'E_' prefix — CotedIvoire predates the standard EHCVM list), inlined here so
this wave script is self-contained.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from cotedivoire import (derive_fertilizer_payment_at_sack_price,
                         derive_herbicide_purchase_thousandfold)
from lsms_library.ehcvm import served_unit_labels
from lsms_library.local_tools import get_dataframe, to_parquet, format_id, get_categorical_mapping
from lsms_library.s16b_corrections import correct_s16b, stamp_s16b


# Sentinel for the `crop` index level on non-crop-specific input rows.  A
# partly-null index level would be silently dropped by the framework's
# canonical-index de-dup (groupby().first() drops NaN keys); a non-null token
# keeps every reported row.  Mirrors niger.py:CROP_NA.
CROP_NA = '(not crop-specific)'


def _i(grappe, menage):
    g = format_id(grappe)
    m = format_id(menage, zeropadding=3)
    if g is None or m is None:
        return None
    return g + m


def _label_map(tablename):
    """Load a {Original Label -> Preferred Label} dict, returning {} if the
    table is absent (pass-through)."""
    try:
        return get_categorical_mapping(
            tablename=tablename, idxvars='Original Label',
            **{'Preferred Label': 'Preferred Label'})
    except (FileNotFoundError, KeyError):
        return {}


def _input_labels(source_labels, input_map):
    """Map an input-type column through harmonize_input.  Unmapped labels
    pass through unchanged."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: input_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _seed_crop_labels(source_labels, seed_crop_map):
    """Resolve the crop embedded in a seed-type label ('Semences de riz' ->
    'Riz Paddy') via harmonize_seed_crop.  Returns NA for any non-seed label
    (not in the seed-crop table)."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: seed_crop_map.get(x, pd.NA) if pd.notna(x) else pd.NA).astype('string')


def _served_units(series):
    """Each acquisition-unit label as the API serves `u` (Kilogramme -> Kg via
    the global u table); NA stays NA.  Same helper as 2021-22."""
    raw = series.astype('string').str.strip()
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('CotedIvoire', known)))
    return raw.map(served).astype('string')


def _finish_plot_inputs(df, t):
    """Common tail: coerce numeric columns, guarantee the full schema set,
    fill the crop / u index levels with sentinels so no row is lost to the
    framework's NaN-key collapse, build the (t, i, input, crop, u) index.
    Mirrors niger.py:_finish_plot_inputs.  A blank used unit is the corpus
    missing-unit sentinel 'Unknown' (GH #1118; it was the minted 'Manquant',
    and no applied 2018-19 line lacks s16bq03b, so the fill serves 0 rows)."""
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
    df = df[df['input'].notna() & df['i'].notna()]
    keep = ['t', 'i', 'input', 'crop', 'u',
            'Quantity', 'Purchased', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased',
            'Received_as_gift', 'Quantity_received_as_gift',
            'Unit_received_as_gift', 'Derivation']
    df = df[[c for c in keep if c in df.columns]]
    df = df.set_index(['t', 'i', 'input', 'crop', 'u'])
    return df


src = get_dataframe('../Data/Menage/s16b_me_CIV2018.dta', convert_categoricals=True)
srcn = get_dataframe('../Data/Menage/s16b_me_CIV2018.dta', convert_categoricals=False)
# GH #2214. Check the reviewed source lines before mapping units.
srcn, src, reviewed = correct_s16b(srcn, src, country='CotedIvoire', wave='2018-19')

input_map = _label_map('harmonize_input')
unit_map = _label_map('u')
seed_crop_map = _label_map('harmonize_seed_crop')

# Keep only inputs the household actually applied (s16bq02 == 1 = Oui).
applied = srcn['s16bq02'] == 1
src = src[applied.values]
srcn = srcn[applied.values]

hh = srcn.apply(lambda r: _i(r['grappe'], r['menage']), axis=1)

# The purchase is s16bq08 / s16bq09a / s16bq09b; the gift is s16bq05 /
# s16bq07a / s16bq07b (labels with convert_categoricals; see the docstring).
yes_no = {'Oui': True, 'Non': False}
purchased = src['s16bq08'].astype('string').map(yes_no)
received_as_gift = src['s16bq05'].astype('string').map(yes_no)

df = pd.DataFrame({
    'i':                  hh.values,
    'input':              _input_labels(src['s16bq01'], input_map).values,
    'crop':               _seed_crop_labels(src['s16bq01'], seed_crop_map).values,
    'u':                  _input_labels(src['s16bq03b'], unit_map).values,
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

# GH #2214 (maintainer, 2026-12-24): the pinned purchase lines, each stamped with its key.
# Positional, so before the tail drops any row; the uniqueness assert below then holds for them.
df = derive_herbicide_purchase_thousandfold(df, srcn, '2018-19')
df = derive_fertilizer_payment_at_sack_price(df, srcn, '2018-19')

df = _finish_plot_inputs(df, '2018-19')

assert len(df) > 0, 'plot_inputs 2018-19 produced no rows'
# GH #1123: distinct native input slots must keep distinct declared keys,
# even when their payloads happen to be equal.  Until GH #1123 a
# non-injective harmonize_seed_crop pooled
#   slots 15+19 ("Semences d'autres céréales" + 'Autres semences')
# onto one 'Autre crop' key and core silently kept one row.  Same guard as
# Burkina_Faso/Benin/Togo; it reports a count only, never a source key.
dups = df.index[df.index.duplicated()]
assert dups.empty, (
    f"CotedIvoire plot_inputs 2018-19: {len(dups)} duplicate tuple(s) on "
    "(t, i, input, crop, u); distinct reported input identities collide"
)
df = stamp_s16b(df, reviewed, country='CotedIvoire', wave='2018-19')
# GH #2782: this file lists applied inputs only, so the 24-line check of 2021-22 cannot be made.
df['Input_code_compromised'] = pd.array([pd.NA] * len(df), dtype='boolean')
to_parquet(df, 'plot_inputs.parquet')
