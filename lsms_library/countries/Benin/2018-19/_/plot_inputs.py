"""Build plot_inputs for Benin EHCVM 2018-19 (GAP 2, item-level).

Single source file: s16b_me_ben2018.dta — the household agricultural-input
roster, one row per input-type the household was asked about.  Columns:
  s16bq01   input type (organic / inorganic fert / phyto / seeds-by-crop)
  s16bq02   USED this input? (Oui / Non) — application gate (all Oui in 2018)
  s16bq03a / s16bq03b   quantity used + native unit -> Quantity, index u
  s16bq05 / s16bq07a / s16bq07b   GIFT: "Avez-vous obtenu [INTRANT] sous forme
            de cadeau ou de don?", the quantity received, its unit
            -> Received_as_gift, Quantity_received_as_gift, Unit_received_as_gift
  s16bq08 / s16bq09a / s16bq09b   PURCHASE: "Avez-vous acheté [INTRANT]?", the
            quantity bought, its unit
            -> Purchased, Quantity_purchased, Unit_purchased
  s16bq09c   the CFA paid for the quantity bought -> Value_purchased (GH #2214),
            as recorded: monetary, never masked, never a reason to serve a row

THE PURCHASE IS s16bq08 (the Stata labels above, which are this file's own).
Until 2026-11-13 this script served the GIFT question s16bq05 / s16bq07a under
Purchased / Quantity_purchased: 383 "purchases" where the file records 4,719.
Fixed on the ruling "Fix all three now" (@ligon 2026-11-13; Togo 2018 and
Guinea-Bissau 2018-19 had the same defect), as Burkina Faso's 2018-19 script
was (GH #1188) and as this country's 2021-22 script already reads it.  Each
acquisition unit is decoded from its OWN variable's labels and left NA where
blank; only the index ``u`` takes the missing-unit sentinel.  The two unit
COLUMNS are spelled as the API serves ``u`` (``ehcvm.served_unit_labels``, as
2021-22 does): the read-time ``u`` table reaches only a level named ``u``, so
the country table alone left them 'Kilogramme' where ``u`` and 2021-22 say 'Kg'
(GH #1705 red team F2).

A blank unit of use (one row in this release: 100 of "Autres semences",
grappe 166, menage 133) is ``u = 'Unknown'``, the canonical missing-unit
sentinel of data_info.yml (GH #1118); it used to be the minted 'Manquant'.  No
raw s16bq03b label reads 'Manquant', so there is no raw answer to keep beside it.

We keep s16bq02==1 (applied) rows.  The EHCVM roster has NO crop column — the
seed's crop is embedded in the input-type label ('Semences de petit mil'),
resolved to the canonical crop label via harmonize_seed_crop.  Non-seed input
rows carry crop NaN (filled with the '(not crop-specific)' sentinel in the
tail).  ``i`` is the Benin EHCVM composite id via ``benin.i()`` (100% sample
intersection verified).  No plot column; grain is (t, i, input, crop, u).

This script is SELF-CONTAINED: the label mappers and the schema tail (cloned
from the Niger EHCVM reference) are inlined; only ``benin.i()`` is imported so
the household id cannot drift from ``sample()``.  harmonize_input and
harmonize_seed_crop were copied verbatim from Niger into Benin's
categorical_mapping.org (EHCVM s16b labels are standardized across EHCVM
countries; every Benin s16bq01 label is covered).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.ehcvm import served_unit_labels
from lsms_library.local_tools import get_dataframe, to_parquet
from lsms_library.s16b_corrections import correct_s16b, stamp_s16b
from benin import i as benin_i


# Sentinel for the `crop` index level on input rows that are NOT
# crop-specific (every fertilizer / pesticide row, and any seed row whose
# crop could not be resolved).  A non-null token keeps all reported rows and
# makes "no crop dimension" explicit; it is deliberately not a food/crop label
# so it never collides with the harmonize_food `crop` values seed rows carry.
CROP_NA = '(not crop-specific)'

# The canonical missing-unit sentinel for the `u` index level (data_info.yml,
# GH #842 / #1118).  Was the minted 'Manquant' until 2026-11-13.
UNIT_NA = 'Unknown'


def _label_map(tablename):
    """Load a ``{Original Label -> Preferred Label}`` dict; {} if absent."""
    try:
        return tools.get_categorical_mapping(
            tablename=tablename, idxvars='Original Label',
            **{'Preferred Label': 'Preferred Label'})
    except (FileNotFoundError, KeyError):   # absent only, as CotedIvoire/Togo (GH #1036 r1)
        return {}


def _input_labels(source_labels, input_map):
    """Map an input-type column (string labels) through harmonize_input.
    Unmapped labels pass through unchanged (kept visible, flagged)."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: input_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _seed_crop_labels(source_labels, seed_crop_map):
    """Resolve the crop embedded in a seed-type label ('Semences de maïs' ->
    'Maïs en grain') via harmonize_seed_crop.  Returns NA for any label not in
    the seed-crop table (i.e. non-seed input rows)."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: seed_crop_map.get(x, pd.NA) if pd.notna(x) else pd.NA).astype('string')


def _unit_labels(unit_series, unit_map):
    """Map a unit column (string labels) through the ``u`` table; passthrough
    for units not in the table."""
    u = unit_series.astype('string')
    return u.map(lambda x: unit_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _served_units(unit_series):
    """Each unit label as the Country API serves ``u`` (2021-22's ``_units``);
    NA stays NA.  For the payload unit COLUMNS, which the read-time ``u`` table
    does not reach."""
    raw = unit_series.astype('string').str.strip().str.replace(r'^(\d+)\.0$', r'\1', regex=True)
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('Benin', known)))
    return raw.map(served).astype('string')


def _finish_plot_inputs(df, t):
    """Common tail: coerce numeric columns, guarantee the full schema column
    set, build the (t, i, input, crop, u) index.  Drops rows with no input
    identity.  The `crop` and `u` index levels are filled with sentinels
    wherever absent so the index is fully non-null and no row is lost to the
    framework's NaN-key duplicate collapse."""
    for col in ['Quantity', 'Quantity_purchased', 'Value_purchased', 'Quantity_received_as_gift']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
    for col in ['Purchased', 'Received_as_gift']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = df[col].astype('boolean')
    # Acquisition units are payload columns: NA stays NA, never a sentinel.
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
            'Quantity', 'Purchased', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased',
            'Received_as_gift', 'Quantity_received_as_gift',
            'Unit_received_as_gift']
    df = df[[c for c in keep if c in df.columns]]
    df = df.set_index(['t', 'i', 'input', 'crop', 'u'])
    return df


src = get_dataframe('../Data/s16b_me_ben2018.dta', convert_categoricals=True)
srcn = get_dataframe('../Data/s16b_me_ben2018.dta', convert_categoricals=False)
# GH #2214. Check the reviewed source lines before mapping units.
srcn, src, reviewed = correct_s16b(srcn, src, country='Benin', wave='2018-19')

input_map = _label_map('harmonize_input')
seed_crop_map = _label_map('harmonize_seed_crop')
unit_map = _label_map('u')

# Keep only inputs the household actually applied (s16bq02 == 1 = Oui).
applied = srcn['s16bq02'] == 1
src = src[applied.values]
srcn = srcn[applied.values]

hh = srcn.apply(lambda r: benin_i(pd.Series([r['grappe'], r['menage']])),
                axis=1)

# The purchase is s16bq08 / s16bq09a / s16bq09b; the gift is s16bq05 / s16bq07a /
# s16bq07b (see the docstring).  Flags are labels (convert_categoricals=True).
yes_no = {'Oui': True, 'Non': False}
purchased = src['s16bq08'].astype('string').str.strip().map(yes_no)
received_as_gift = src['s16bq05'].astype('string').str.strip().map(yes_no)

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

# GH #323 -- ENFORCE the declared grain.  `crop` is an index level and
# harmonize_input collapses every seed label onto the single input 'Seed', so a
# NON-INJECTIVE harmonize_seed_crop makes two DISTINCT reported seed line-items
# land on one index tuple, whereupon the framework's groupby().first() silently
# discards one.  That is what happened until 2026-07-13: four labels shared an
# 'Autre crop' catch-all and 71 rows -- real reported quantities, e.g. the 6 kg
# of "Plants/boutures de tubercules" that grappe 133 / menage 53 reported
# alongside 9 kg of "Autres semences" -- vanished with no warning.  The CROP_NA
# sentinel above shows the author knew the framework drops rows on a duplicated
# index and guarded the NaN case; the catch-all bucket has the identical effect
# and was missed.
#
# A comment is not a guard.  This assertion is: if any future label (or a
# re-widened bucket) re-introduces a collision, the BUILD FAILS here, loudly,
# instead of quietly shipping short.
dups = df.index[df.index.duplicated()]
assert dups.empty, (
    f"plot_inputs 2018-19: {len(dups)} duplicate tuple(s) on the declared index "
    f"(t, i, input, crop, u) -- e.g. {list(dups[:3])}.  Two distinct reported "
    f"input line-items are colliding on one key; the framework would silently "
    f"drop one via groupby().first().  Most likely a non-injective "
    f"harmonize_seed_crop in _/categorical_mapping.org (see the note there). "
    f"Split the offending Preferred Label rather than letting a row disappear."
)

df = stamp_s16b(df, reviewed, country='Benin', wave='2018-19')
to_parquet(df, 'plot_inputs.parquet')
