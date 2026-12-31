"""Build plot_inputs for CotedIvoire EHCVM 2021-22 (GH #1697).

One source file, s16b_me_civ2021.dta: the grid of inputs, with s16bq02 = oui on 14,704
rows, and 5,396 rows of households with no field.  Keep the applied rows.

  s16bq03a/b                 the quantity used, and its unit: `u`
  s16bq05, s16bq07a/b        a gift or donation, its quantity and unit
  s16bq08, s16bq09a/b        a purchase, its quantity and unit
  s16bq09c                   the CFA paid for it, after reviewed corrections (GH #2214)

Both waves now read the purchase from s16bq08 (GH #1188). See the 2026-11-13
entry in _/CONTENTS.org. The gift remains a separate question.

The seed's crop sits in the input label, through harmonize_seed_crop.  Grain
(t, i, input, crop, u).

GH #2782. The 38 households with just two distinct codes across 24 positions
have unreliable input identities. Flag their applied rows even if the
served key never repeats. The older repeat check below still raises on
collisions in grids with 24 distinct codes.

A PAYMENT MUST NOT CHOOSE THE ROW (GH #2214).  Core keeps the most complete row of each
repeated key, ties by file order (country.most_complete_row).  A payment adds a cell, so on
its own it would make core keep a different row: on E2_887008's (Seed, Autre tubercule, Kg)
it kept the 50 kg purchase instead of the 1 kg gift, and seven other columns moved.  So on a
repeated key s16bq09c is served only on the row core keeps without it; the other rows'
payments are discarded with those rows, as their quantities are.

FIVE PAYMENTS ARE CORRECTED (maintainer, 2026-12-24): fertilizer paid at a 50 kg sack's price
per kilogram, four lines bought by the kilogram and 1021/11's 10 Sac(50kg) (500 kg used), divided
by 50 and stamped
`CotedIvoire::plot_inputs::fertilizer-payment-at-sack-price` (the country module's pinned list).
Applied last, so they choose no row; none is on a repeated key, and the function raises if one is.
"""
import sys

sys.path.append('../../_/')
import numpy as np
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.country import most_complete_row
from lsms_library.ehcvm import served_unit_labels
from lsms_library.local_tools import get_dataframe, to_parquet
from lsms_library.s16b_corrections import correct_s16b, stamp_s16b
from mapping import household_ids
from cotedivoire import derive_fertilizer_payment_at_sack_price

CROP_NA = '(not crop-specific)'
# A blank used unit s16bq03b (4 applied lines) is the corpus missing-unit
# sentinel (GH #1118), not the minted 'Manquant' this script first wrote;
# s16bq03b has no missing-marker label, so there is no raw answer to keep.
UNIT_NA = 'Unknown'


def _table(name):
    return tools.get_categorical_mapping(tablename=name, idxvars='Original Label',
                                         **{'Preferred Label': 'Preferred Label'})


def _units(series):
    """Each unit label as the API serves it; NA stays NA."""
    raw = series.astype('string').str.strip()
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('CotedIvoire', known)))
    return raw.map(served).astype('string')


def _input_code_compromised(codes):
    """Assess complete native 16B grids before the applied rows are selected."""
    # A grid with missing keys, a missing or unknown code, or an unexpected
    # size or diversity cannot establish either of the two known patterns.
    item = codes['s16bq01']
    groups = item.where(item.isin(range(1, 29))).groupby(
        [codes['grappe'], codes['menage']], sort=False)
    complete = groups.transform('size').eq(24) & groups.transform('count').eq(24)
    distinct = groups.transform('nunique')
    return distinct.eq(2).astype('boolean').where(complete & distinct.isin([2, 24]))


src = get_dataframe('../Data/s16b_me_civ2021.dta', convert_categoricals=True)
codes = get_dataframe('../Data/s16b_me_civ2021.dta', convert_categoricals=False)
compromised = _input_code_compromised(codes)
# GH #2214. Check the reviewed source lines before mapping units.
codes, src, reviewed = correct_s16b(codes, src, country='CotedIvoire', wave='2021-22')

distinct = codes[codes['s16bq01'].notna()].groupby(['grappe', 'menage'])['s16bq01'].transform('nunique')
damaged = codes.loc[distinct.index[distinct < 24], ['grappe', 'menage']].drop_duplicates()

applied = (codes['s16bq02'] == 1).values
src, codes = src[applied], codes[applied]

label = src['s16bq01'].astype('string').str.strip()
input_map = _table('harmonize_input')
unknown = sorted(set(label) - set(input_map))
assert not unknown, f'plot_inputs 2021-22: labels with no harmonize_input row: {unknown}'
seed_crop = _table('harmonize_seed_crop')

yes_no = {'Oui': True, 'Non': False}
df = pd.DataFrame({
    't': '2021-22',
    'i': household_ids(codes).astype('string').values,
    'input': label.map(input_map).astype('string').values,
    'crop': label.map(seed_crop).astype('string').fillna(CROP_NA).values,
    'u': _units(src['s16bq03b']).fillna(UNIT_NA).values,
    'Quantity': pd.to_numeric(codes['s16bq03a'], errors='coerce').astype('Float64').values,
    'Purchased': src['s16bq08'].astype('string').str.strip().map(yes_no).astype('boolean').values,
    'Quantity_purchased': pd.to_numeric(codes['s16bq09a'], errors='coerce').astype('Float64').values,
    'Unit_purchased': _units(src['s16bq09b']).values,
    # GH #2214: 16B.09c, the CFA paid for the quantity bought, as recorded (monetary).
    'Value_purchased': pd.to_numeric(codes['s16bq09c'], errors='coerce').astype('Float64').values,
    'Received_as_gift': src['s16bq05'].astype('string').str.strip().map(yes_no).astype('boolean').values,
    'Quantity_received_as_gift': pd.to_numeric(codes['s16bq07a'], errors='coerce').astype('Float64').values,
    'Unit_received_as_gift': _units(src['s16bq07b']).values,
}).set_index(['t', 'i', 'input', 'crop', 'u'])

assert len(df) > 0, 'plot_inputs 2021-22 produced no rows'
repeated = set(df.index[df.index.duplicated(keep=False)].get_level_values('i'))
allowed = set(household_ids(damaged).astype('string'))
assert repeated <= allowed, (
    f'plot_inputs 2021-22: {len(repeated - allowed)} households repeat (t, i, input, crop, u) '
    'with 24 distinct input codes: two lines collide on one key.  Split the bucket in '
    'harmonize_seed_crop rather than letting a row disappear.')
# GH #2214: on a repeated key, the payment stays only on the row core keeps without it.
collides = df.index.duplicated(keep=False)
probe = df.assign(_row=np.arange(len(df)))[collides]
kept = most_complete_row(probe, list(df.index.names), exclude=['Value_purchased', '_row'])['_row']
discarded = collides & ~np.isin(np.arange(len(df)), kept.to_numpy())
df['Value_purchased'] = df['Value_purchased'].mask(discarded)
# GH #2214 (maintainer, 2026-12-24): the pinned payments, after the masking above.
df = derive_fertilizer_payment_at_sack_price(df, codes, '2021-22')
df = stamp_s16b(df, reviewed, country='CotedIvoire', wave='2021-22')
# A household-constant flag adds the same completeness to all competing rows.
df['Input_code_compromised'] = compromised[applied].array
to_parquet(df, 'plot_inputs.parquet')
