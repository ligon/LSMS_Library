"""Build plot_inputs for Niger EHCVM 2021-22 (GAP 2, item-level).

Household source: s16b_me_ner2021.dta — the household agricultural-input
roster, one row per input-type the household was asked about.  Same layout
as 2018-19:
  s16bq01   input type (organic / inorganic fert / phyto / seeds-by-crop)
  s16bq02   USED this input? (Oui / Non) — application gate
  s16bq03a / s16bq03b   quantity used + native unit (`u`)
  s16bq05 / s16bq07a / s16bq07b   GIFT: "16B.05. Avez-vous obtenu [INTRANT]
            sous forme de cadeau ou de don?", the quantity received, its unit
  s16bq08 / s16bq09a / s16bq09b   PURCHASE: "16B.08. Avez-vous acheté
            [INTRANT]?", the quantity bought, its unit

THE PURCHASE IS s16bq08 (ruling @ligon 2026-11-13, "Extend to all four now
(Recommended)": Niger 2018-19 and 2021-22 join the "Fix all three now" fix;
Togo's 408d02a24 is the template).  Until 2026-11-13 this script served the
GIFT answers (s16bq05 / s16bq07a) under Purchased / Quantity_purchased; they
now ride in Received_as_gift / Quantity_received_as_gift, and each
acquisition unit, decoded from its OWN value labels, in Unit_purchased /
Unit_received_as_gift, served in the vocabulary of `u`
(ehcvm.served_unit_labels).  `u` still describes the quantity USED.
s16bq09c, "16B.09c", the CFA paid for the quantity bought, is Value_purchased
(GH #2214, ruling U11 2026-12-21; Uganda's column since PR #2206), as recorded:
monetary, never masked, and never a reason to serve a row.  See _/CONTENTS.org.

The 2021-22 release is not a complete input-type grid for every household.
Of 73,006 released rows, 12,439 have s16bq02 == 1, the application gate.
See _/CONTENTS.org for the distinction between CAPI detail and export rows.
As in 2018-19 the seed's crop is embedded in the input-type label
and resolved via harmonize_seed_crop (2021-22 adds 'Semences de coton',
'Plants/boutures de tubercules' etc.).  Non-seed rows carry crop NaN.
i is the EHCVM composite id via niger.i. These rows have
plot_id='Farm-level'. The own s16a source contributes separate parcel
use answers and amounts (GH #1696); no s16b payload is moved to a plot.
An organic total of 98 in a household with a parcel amount of 98 (the
16A.24 corralling code) is served with Quantity NA and the key
Niger::plot_inputs::organic-total-98-unknown (GH #2343).
"""
from pathlib import Path

import pandas as pd

from lsms_library.ehcvm import (derive_unknown_manure_total, served_unit_labels,
                                stamp_unknown_manure_total)
from lsms_library._parcel_operand import attach_wave, capture_wave
from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet

# Bind the country helper named by this Wave's cache key (ledger GH #1742).
_country = get_formatting_functions(
    Path(__file__).absolute().parents[2] / '_' / 'niger.py', 'niger')
niger_i = _country['i']
_input_maps = _country['_input_maps']
_input_labels = _country['_input_labels']
_seed_crop_labels = _country['_seed_crop_labels']
_unit_labels = _country['_unit_labels']
_finish_plot_inputs = _country['_finish_plot_inputs']
_na_exact = _country['_na_exact']
ehcvm_parcel_plot_inputs = _country['ehcvm_parcel_plot_inputs']
ehcvm_plot_inputs_with_parcels = _country['ehcvm_plot_inputs_with_parcels']

# "Don't know" code of s16bq03a, unlabelled in the .dta (GH #865): 9999 on
# exactly one applied Organic manure row with no unit (see CONTENTS).
# Exact value only for this household field, never an s16a rule.
QTY_SENTINELS = (9999,)


#: The acquisition columns niger._finish_plot_inputs does not keep.  They are
#: attached here, row for row, without adding EHCVM payload to ECVMA.
ACQUISITION = {'Unit_purchased': 'string', 'Value_purchased': 'Float64',
               'Received_as_gift': 'boolean',
               'Quantity_received_as_gift': 'Float64', 'Unit_received_as_gift': 'string',
               'Derivation': 'string'}


def _served_units(series):
    """Each acquisition-unit label as the API serves `u` (Kilogramme -> Kg via
    the global u table); NA stays NA.  Same helper as Togo / Senegal /
    Cote d'Ivoire."""
    raw = series.astype('string').str.strip()
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('Niger', known)))
    return raw.map(served).astype('string')


def _finish_with_acquisition(df, t):
    """niger._finish_plot_inputs, then the acquisition columns in line order.

    The shared tail drops lines with no input identity, so apply the same
    filter first. Check the surviving rows' order before reattaching the
    acquisition columns. Coerce gift quantity just as the tail coerces
    purchase quantity."""
    df = df[df['input'].astype('string').notna()].reset_index(drop=True)
    acq = df[list(ACQUISITION)].copy()
    acq['Quantity_received_as_gift'] = pd.to_numeric(acq['Quantity_received_as_gift'], errors='coerce')
    acq['Value_purchased'] = pd.to_numeric(acq['Value_purchased'], errors='coerce')
    # GH #1751: the tail already carries input_obs into the index. Use it
    # only here to distinguish lines even when normalized keys/payloads match.
    tail_input = df.drop(columns=list(ACQUISITION))
    if 'input_obs' in tail_input:
        raise AssertionError(f'plot_inputs {t}: expected no reported input_obs')
    positions = pd.RangeIndex(len(df)).astype('string')
    tail_input['input_obs'] = positions
    out = _finish_plot_inputs(tail_input, t)
    if len(out) != len(acq):
        raise AssertionError(f'plot_inputs {t}: shared tail changed the line count')
    if not out.index.get_level_values('input_obs').equals(positions):
        raise AssertionError(f'plot_inputs {t}: shared tail changed the line order')
    # Restore the original public level without changing any other index
    # axis or letting the temporary positions become observation identities.
    public_level = pd.Index(['unresolved_observation'] if len(out) else [], dtype='string')
    out.index = out.index.set_codes(pd.RangeIndex(len(out)) * 0, level='input_obs')
    out.index = out.index.set_levels(public_level, level='input_obs')
    for col, dtype in ACQUISITION.items():
        out[col] = acq[col].astype(dtype).array
    return out[['Quantity', 'Purchased', 'Quantity_purchased', 'Unit_purchased',
                'Value_purchased', 'Received_as_gift', 'Quantity_received_as_gift', 'Unit_received_as_gift',
                'Applied', 'Derivation']]


src = get_dataframe('../Data/s16b_me_ner2021.dta', convert_categoricals=True)
srcn = get_dataframe('../Data/s16b_me_ner2021.dta', convert_categoricals=False)

input_map, unit_map, seed_crop_map = _input_maps()

# Keep only inputs the household actually applied (s16bq02 == 1 = Oui).
applied = srcn['s16bq02'] == 1
src = src[applied.values]
srcn = srcn[applied.values]

# The parcel file is read here because GH #2343's rule needs it before the household lines
# are finished; its parcel rows are appended at the end, as before.
with capture_wave('../Data/s16a_me_ner2021.dta', country='Niger',
                  wave='2021-22', table='plot_inputs') as source_evidence:
    parcel_source = get_dataframe('../Data/s16a_me_ner2021.dta', convert_categoricals=False)

# GH #2343 (ruling @ligon 2026-12-23): an organic total of 98 is unknown where one of the
# household's own 16A.24 amounts is the corralling code 98.  The line and its unit stay.
blank = derive_unknown_manure_total(srcn, parcel_source)

hh = src.apply(lambda r: niger_i(pd.Series([r['grappe'], r['menage']],
                                           index=['grappe', 'menage'])), axis=1)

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
    'Quantity':           _na_exact(srcn['s16bq03a'], QTY_SENTINELS).values,
    'Purchased':          purchased.values,
    'Quantity_purchased': pd.to_numeric(srcn['s16bq09a'], errors='coerce').values,
    'Unit_purchased':     _served_units(src['s16bq09b']).values,
    # GH #2214: the amount paid, CFA, as recorded (monetary; currency._DEFAULT_MONETARY).
    'Value_purchased':    pd.to_numeric(srcn['s16bq09c'], errors='coerce').values,
    'Received_as_gift':   received_as_gift.values,
    'Quantity_received_as_gift': pd.to_numeric(srcn['s16bq07a'], errors='coerce').values,
    'Unit_received_as_gift': _served_units(src['s16bq07b']).values,
})
df = stamp_unknown_manure_total(df, blank, 'Niger')
if df.loc[blank.to_numpy(), 'input'].isna().any():
    raise AssertionError('plot_inputs 2021-22: an unknown organic total has no input')

df = _finish_with_acquisition(df, '2021-22')
if int(df['Derivation'].notna().sum()) != int(blank.sum()):
    raise AssertionError('plot_inputs 2021-22: the unknown organic totals did not all survive')

assert len(df) > 0, 'plot_inputs 2021-22 produced no rows'
# GH #1123: distinct native input slots must keep distinct declared keys,
# even when their payloads happen to be equal.  Until GH #1123 a
# non-injective harmonize_seed_crop pooled
#   slots 15+20 and 19+20 (the three catch-all seed slots)
# onto one 'Autre crop' key and core silently kept one row.  Same guard as
# Burkina_Faso/Benin/Togo; it reports a count only, never a source key.
dups = df.index[df.index.duplicated()]
assert dups.empty, (
    f"Niger plot_inputs 2021-22: {len(dups)} duplicate tuple(s) on "
    "the household input key; distinct reported input identities collide"
)
parcels = ehcvm_parcel_plot_inputs(parcel_source, '2021-22')
df = ehcvm_plot_inputs_with_parcels(df, parcels)
attach_wave(df, source_evidence, country='Niger',
            wave='2021-22', table='plot_inputs')
to_parquet(df, 'plot_inputs.parquet')
