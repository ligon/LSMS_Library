#!/usr/bin/env python
"""GhanaLSS 2012-13 food_acquired -> canonical long form.

Emits index (t, i, j, u, s, visit) with columns [Quantity, Expenditure, Price].

- s='purchased' from sec9b (food code = freqcd, decoded via harmonize_food Code_9b).
  2012-13 purchases are VALUE-ONLY (no quantity, no unit): per the food-acquired
  skill's LCU convention we emit u='Value', Expenditure=value, Quantity=Expenditure.
  No physical quantity is fabricated (Phase-3 price-imputation is out of scope).
- s='produced' from sec8h (food code = foodcd, decoded via harmonize_food Code_8h).
  Produced rows carry a real Quantity (s8hq3..s8hq8 = the 2nd..7th visits), a
  real unit u (s8hq9), and a farmgate Price (s8hq10).  Expenditure is
  DERIVED as Quantity * Price (key 8h-farmgate) -- no total is recorded.

visit is KEPT as its own index level (decision D1 -- do NOT fold into t).  The
derived tables sum it out at API time.

i = household id ('hid'), pre-composed "clust/nh" matching sample()'s HID.
"""
import sys
import numpy as np
import pandas as pd
# The country's own helpers, imported RELATIVE to this script (the house
# pattern).  Deliberately not `from lsms_library.countries.GhanaLSS._.ghanalss
# import ...`: that absolute PACKAGE import binds to whichever `lsms_library`
# won sys.path rather than to the config tree LSMS_COUNTRIES_ROOT selects
# (GH #948 / #436; CONTENTS.org Trap 6).  `../../_` is correct from this
# script's own directory, which is where the Makefile runs it
# (`cd $(@D) && python food_acquired.py`) and which every `../Data/...` read
# in this file already assumes.
sys.path.append('../../_')
# Third rung of the wave -> country -> cross-country cascade the sibling
# mapping.py modules spell out as `_dirs` (get_categorical_mapping returns the
# first hit, local_tools.py:1556).  `countries/_/` does not exist today, so the
# rung currently resolves to nothing; it is reserved, not dead.
sys.path.append('../../../_/')
from ghanalss import (decode_food_codes, derive_produced_farmgate_value,
                      to_country_food_labels, unrecorded_unit_to_count,
                      gallon_of_liquid_states_litres)
from lsms_library.local_tools import (get_categorical_mapping, df_data_grabber,
                                       format_id, _to_numeric, to_parquet,
                                       get_dataframe, df_from_orgfile)
from lsms_library.paths import countries_root

w = '2012-13'

# Food-item harmonization.
# Purchases (sec9b) carry NUMERIC food codes (freqcd) -> map via Code_9b.
purchase_food = get_categorical_mapping(tablename='harmonize_food',
                                        idxvars={'Code': ('Code_9b', format_id)},
                                        **{'Label': 'Preferred Label'})
# Section 8H foodcd is numeric. Some Stata spellings differ from Label_8h
# even on the same key (GH #2793, CONTENTS.org Trap 8). The table also
# contains purchase-only rows with a blank Code_8h.
food_8h = df_from_orgfile('./categorical_mapping.org', name='harmonize_food')
food_8h = food_8h.dropna(subset=['Code_8h'])
codes = pd.to_numeric(food_8h['Code_8h'], errors='coerce')
labels = food_8h['Preferred Label']
if (codes.empty or codes.isna().any() or not codes.mod(1).eq(0).all()
        or not codes.is_unique
        or labels.astype('string').fillna('').str.strip().eq('').any()):
    raise ValueError('GLSS6 requires unique integer Code_8h keys with preferred labels')
produced_food = dict(zip(codes, labels))

############################################################
# Purchases  (s = 'purchased')  -- value only, u = 'Value'
############################################################
idxvars = dict(i='hid',
               j=('freqcd', lambda x: purchase_food.get(format_id(x), '')))

myvars = {f"Expenditure_{i}": (f"s9bq{i}", _to_numeric) for i in range(1, 7)}

x = df_data_grabber('../Data/PARTB/sec9b.dta', idxvars,
                    convert_categoricals=False, **myvars)

purch_visits = []
for i in range(1, 7):
    di = x.loc[:, [f"Expenditure_{i}"]].copy()
    di.columns = ['Expenditure']
    di['visit'] = i + 1   # s9bq1 = '2nd visit', .. s9bq6 = '7th visit'
    di = di.reset_index().replace({r'': pd.NA, 0: np.nan})
    purch_visits.append(di)

purch = pd.concat(purch_visits, ignore_index=True)
# Drop non-food / unmapped purchase codes (j == '').  ~30% of the combined
# Section-9B module is the legitimate NON-FOOD part -- expected, not data loss.
purch = purch[(purch['j'] != '') & purch['j'].notna()]
# Collapse any multiple records for the same (i, j, visit).
purch = purch.groupby(['i', 'j', 'visit'], as_index=False)['Expenditure'].sum()
purch = purch[purch['Expenditure'].notna()]

purch['u'] = 'Value'
purch['s'] = 'purchased'
# LCU convention: no physical quantity, so Quantity == Expenditure.
purch['Quantity'] = purch['Expenditure']
purch['Price'] = np.nan

############################################################
# Home produced  (s = 'produced')  -- real Quantity, u, Price
############################################################
# Keep foodcd numeric. Decode the same labelled screener and unit as before
# from the Stata dictionaries, including the label on unit code zero.
prod = get_dataframe('../Data/PARTB/sec8h.dta', convert_categoricals=False)
cats = get_dataframe('../Data/PARTB/sec8h.dta', categories_only=True)
if 'yes' not in cats['s8hq1'].values():
    raise ValueError('GLSS6 s8hq1 dictionary lacks the affirmative label')
prod = prod[prod['s8hq1'].map(cats['s8hq1']) == 'yes'].copy()
prod['s8hq9'] = prod['s8hq9'].replace(cats['s8hq9'])
prod['j'] = decode_food_codes(prod['foodcd'], produced_food, '2012-13 Code_8h')

prod = prod.rename(columns={'hid': 'i', 's8hq9': 'u', 's8hq10': 'Price'})
# Source question numbers are NOT visit numbers.  This wave's own Stata
# variable labels give the mapping:
#   s8hq3 "..consumed at 2nd visit" .. s8hq8 "..at 7th visit"; s8hq1/s8hq2
#   are screeners, which is why the visit columns start at q3.
qty_cols = {f"s8hq{i}": f"Quantity_{i - 1}" for i in range(3, 9)}
prod = prod.rename(columns=qty_cols)

keep = ['i', 'j', 'u', 'Price'] + list(qty_cols.values())
prod = prod[keep].copy()
prod = prod.replace({r'': pd.NA, 0: np.nan})
# Non-string unit codes -> string (mirrors the legacy guard).
prod['u'] = prod['u'].astype(str)
# Collapse duplicate (i, j, u) records, summing visit quantities; Price = mean.
agg = {c: 'sum' for c in qty_cols.values()}
agg['Price'] = 'mean'
prod = prod.groupby(['i', 'j', 'u'], as_index=False).agg(agg)

# Wide visit columns -> long.
prod = pd.wide_to_long(prod, stubnames=['Quantity'], i=['i', 'j', 'u'],
                       j='visit', sep='_', suffix=r'\d+').reset_index()
prod = prod[prod['Quantity'].notna() & (prod['Quantity'] != 0)]

prod['s'] = 'produced'
prod['Expenditure'] = np.nan

############################################################
# Stack the two sources into the s index level.
############################################################
cols = ['i', 'j', 'u', 's', 'visit', 'Quantity', 'Expenditure', 'Price']
fa = pd.concat([purch[cols], prod[cols]], ignore_index=True)

fa['t'] = w
fa = fa.set_index(['t', 'i', 'j', 'u', 's', 'visit'])
fa = fa.reorder_levels(['t', 'i', 'j', 'u', 's', 'visit'])

# Drop all-empty rows.
fa = fa.replace(0, np.nan).dropna(how='all')

# --- canonical `u`: the country's `_/unit_labels.org` Preferred-Label axis ----
# RESTORED 2026-09-08.  The country-level `_/food_acquired.py` applied
# `df1['u'].replace(ulabelsd['u']['Preferred Label'])` until c345d317; GH #109
# Phase 2 (6de0ce37) rewrote that script without it and only 2016-17's wave
# script re-implemented it, so this wave has shipped the raw survey spellings
# ('american tin', 'bowl', 'litre', 'Maxi bag') as `u` ever since -- off the
# axis `community_prices` and every other consumer of `u` share.
#
# Two disciplines this country's CONTENTS.org requires:
#   * resolve the table through countries_root(), never a package-relative
#     path, so LSMS_COUNTRIES_ROOT is honoured (Trap 6 / GH #753);
#   * ASSERT the index stays unique.  `food_acquired` is in
#     `_ADDITIVE_MEASURE_COLUMNS`, so a duplicate makes core SUM
#     Quantity/Expenditure and blank the summed row's `Price` (ruling
#     Q-2104 (c), 2026-12-20; before it, core re-derived `Price =
#     Expenditure/Quantity` on the WHOLE frame) -- losing that row's
#     recorded farmgate prices (Trap 9).
#     Measured before this landed: 0 rows in duplicate groups on the delivered
#     5,259,320-row table under this exact map.
_ul = df_from_orgfile(countries_root() / 'GhanaLSS' / '_' / 'unit_labels.org',
                      name='unit_label').dropna()
_umap = dict(zip(_ul['u'].astype(str).str.strip(),
                 _ul['Preferred Label'].astype(str).str.strip()))
assert _umap, 'unit_labels.org: unit_label decoded to an EMPTY dict'
fa = fa.rename(index=lambda x: _umap.get(x, x), level='u')
assert not fa.index.duplicated().any(), (
    'unit canonicalisation collided on (t, i, j, u, s, visit) -- two raw unit '
    'spellings share a Preferred Label for one (household, item, visit); '
    'resolve it here, not in core (CONTENTS.org Trap 9)')

# ---- own-production value: DERIVED, not an answer (GH: 8h-farmgate) --------
# Section 8H reports a quantity and a farmgate price but never a total, so the
# served Expenditure is a CONSTRUCTION.  Registry: _/derivations.yml, key
# GhanaLSS::food_acquired::8h-farmgate; ledger .coder/ledger/ghanalss-produced-qp.md.
#
# Stamped AFTER the uniqueness assert (CLAUDE.md "Derived Values", step 3: core
# SUMs the additive measures and blanks a summed row's Price, so a string must
# not reach the .sum()), and ONLY where BOTH factors exist -- a produced row missing
# either keeps Expenditure NaN and carries NO key, so the labelled rows are
# exactly the computed ones.
DERIVATION_8H = 'GhanaLSS::food_acquired::8h-farmgate'
_prod = (fa.index.get_level_values('s') == 'produced')
_both = (_prod
         & pd.to_numeric(fa['Quantity'], errors='coerce').notna().to_numpy()
         & pd.to_numeric(fa['Price'], errors='coerce').notna().to_numpy())
_kept = pd.to_numeric(fa['Expenditure'], errors='coerce').to_numpy(dtype=float)
_qp = derive_produced_farmgate_value(fa['Quantity'], fa['Price'])
fa['Expenditure'] = pd.array(np.where(_both, _qp, _kept), dtype='Float64')
fa['Derivation'] = pd.Series(np.where(_both, DERIVATION_8H, None),
                                index=fa.index, dtype='string')
assert fa.loc[~_both, 'Derivation'].isna().all(), (
    'a row with no computed value carries the 8h-farmgate key')

if __name__ == '__main__':
    # Lcp: the wave vocabulary -> the COUNTRY harmonize_food axis.
    # Pure rename; an unmapped label raises rather than passing through.
    fa = to_country_food_labels(fa, '2012-13')
    # GH #1042: unit code 0 ('None' -> Unknown) on own-produced chicken, egg
    # and fresh coconut prices like one item -> the count unit 'Single'
    # (ghanalss.UNRECORDED_UNIT_IS_COUNT).
    fa = unrecorded_unit_to_count(fa, '2012-13')
    # GH #2793: a liquid by the gallon states its volume in the label.
    fa = gallon_of_liquid_states_litres(fa, '2012-13')
    to_parquet(fa, 'food_acquired.parquet')
