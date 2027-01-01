#!/usr/bin/env python
"""GhanaLSS 1998-99 food_acquired -> canonical long form.

Emits one row per (t, i, j, u, s, visit) stacking the two acquisition
modules into the `s` (source) index level:

- s='purchased'  : Section 9B (SEC9B.DTA).  GLSS4 records purchase VALUE
  only (s9bq1..s9bq6, visits 1-6) -- no physical quantity and no unit.
  Per the food-acquired LCU-only convention we emit u='Value' with
  Expenditure=value and Quantity=Expenditure (we do NOT fabricate a
  physical quantity; price-based imputation is a downstream Phase-3
  concern, out of scope here).
- s='produced'   : Section 8H (SEC8H.DTA).  Records produced QUANTITY
  (s8hq3..s8hq8 = the same 2nd..7th visits) in a native unit (s8hq9) plus a unit price
  (s8hq10).  We emit Quantity, the native u, and Price; Expenditure is
  DERIVED as Quantity * Price (key
  8h-farmgate) -- the survey records no total, so the value is a
  construction, not an answer.

The household id `i` is built with the SAME construction sample() and
household_roster() use (the wave mapping.py `i()` helper:
format_id(clust)+format_id(nh, zeropadding=2), NO separator) so the keys
match and the framework's _join_v_from_sample() finds them.  `v` is NOT
emitted -- the framework joins it at API time.
"""
import sys
from lsms_library.local_tools import to_parquet, get_dataframe, df_from_orgfile, format_id
from lsms_library.paths import countries_root
import numpy as np
import pandas as pd

# The country's own helpers, imported RELATIVE to this script (the house
# pattern -- 1987-88 and 1988-89 do the same).  Deliberately not
# `from lsms_library.countries.GhanaLSS._.ghanalss import ...`: that is an
# absolute PACKAGE import, so it binds to whichever `lsms_library` happens to
# be imported rather than to the config tree `LSMS_COUNTRIES_ROOT` selects --
# Trap 6's disease, which would silently verify a future change to
# `reduce_duplicate_food_rows` against the installed package's copy.  It also
# resolves only through PEP 420 namespace packages (there is no `__init__.py`
# under `countries/` or `GhanaLSS/_/`) and cannot survive a zipped import.
# `../../_` is correct from this script's own directory, which is where the
# Makefile runs it (`cd $(@D) && python food_acquired.py`) and which every
# `../Data/...` read in this file already assumes.
sys.path.append('../../_')
from ghanalss import (reduce_duplicate_food_rows, derive_produced_farmgate_value,
                      to_country_food_labels, reconcile_after_crosswalk,
                      decode_food_codes, gallon_of_liquid_states_litres)

t = '1998-99'

# ---------------------------------------------------------------------------
# Categorical mappings (food-code harmonization + production unit decode)
# ---------------------------------------------------------------------------
labels = df_from_orgfile('./categorical_mapping.org', name='harmonize_food',
                         encoding='ISO-8859-1')
food_9b = labels[['Preferred Label', 'Code_9b']].dropna(subset=['Code_9b'])
food_9b = food_9b.set_index('Code_9b')['Preferred Label'].to_dict()
food_8h = labels[['Preferred Label', 'Code_8h']].dropna(subset=['Code_8h'])
food_8h = food_8h.set_index('Code_8h')['Preferred Label'].to_dict()

units = df_from_orgfile('./categorical_mapping.org', name='s8hq9',
                        encoding='ISO-8859-1')
unitsd = units.set_index('Code')['Label'].to_dict()


def _hhid(df):
    """Canonical household id: format_id(clust)+format_id(nh, zeropadding=2).

    Identical construction to the wave mapping.py `i()` helper used by
    sample() / household_roster(), e.g. clust=4002, nh=1 -> '400201'.
    """
    return df.apply(
        lambda r: (format_id(r['clust'], zeropadding=0) or '')
        + (format_id(r['nh'], zeropadding=2) or ''),
        axis=1)


# ---------------------------------------------------------------------------
# PURCHASES (SEC9B): value-only, visits 1-6 -> s='purchased'
# ---------------------------------------------------------------------------
pur = get_dataframe('../Data/SEC9B.DTA', convert_categoricals=True)
pur['i'] = _hhid(pur)
# `Code_9b` is the FILE's numbering, one above the printed form's from 070 on
# (GH #2376; CONTENTS.org "GLSS4 Section 9B").  Every code in SEC9B is food,
# drink or tobacco, so a code without a label stops the build.  Until #2376
# such rows were dropped here without a word: codes 108-125, every purchase of
# meat and vegetables, 14.7% of the money in the section.
pur['j'] = decode_food_codes(pur['fdexpcd'], food_9b, '1998-99 Code_9b')

# Source question numbers are NOT visit numbers.  This wave's own Stata
# variable labels give the mapping:
#   s9bq1 '2nd visit amount spent' .. s9bq6 '7th visit amount spent'
visit_cols_pur = {f's9bq{v}': v + 1 for v in range(1, 7)}  # -> visits 2-7
pur = pur.rename(columns=visit_cols_pur)
pur_long = pur.melt(id_vars=['i', 'j'], value_vars=list(visit_cols_pur.values()),
                    var_name='visit', value_name='Expenditure')
pur_long['Expenditure'] = pur_long['Expenditure'].replace({'': np.nan, 0: np.nan})
pur_long = pur_long.dropna(subset=['Expenditure'])
# Sum any duplicate (i, j, visit) records (a HH can have several lines
# per food code per visit).
pur_long = pur_long.groupby(['i', 'j', 'visit'], as_index=False)['Expenditure'].sum()
pur_long['u'] = 'Value'
pur_long['s'] = 'purchased'
# LCU-only convention: carry the value as Quantity too (no physical qty).
pur_long['Quantity'] = pur_long['Expenditure']
pur_long['Price'] = np.nan

# ---------------------------------------------------------------------------
# PRODUCTION (SEC8H): quantity + native unit + price, visits 3-8 -> 'produced'
# ---------------------------------------------------------------------------
prod = get_dataframe('../Data/SEC8H.DTA', convert_categoricals=True)
prod = prod[prod['s8hq1'] == 1]  # only HHs that consumed own produce in past 12mo
prod['i'] = _hhid(prod)
prod['j'] = decode_food_codes(prod['homagrcd'], food_8h, '1998-99 Code_8h')
prod['u'] = prod['s8hq9'].replace(unitsd)
prod['Price'] = prod['s8hq10'].replace({'': np.nan, 0: np.nan})

#   s8hq3 '2nd visit units consumed' .. s8hq8 '7th visit units consumed'
#   (s8hq1/s8hq2 are screeners: 'HH consume any home produce', 'No. of months')
visit_cols_pro = {f's8hq{v}': v - 1 for v in range(3, 9)}  # -> visits 2-7
prod = prod.rename(columns=visit_cols_pro)
prod_long = prod.melt(id_vars=['i', 'j', 'u', 'Price'],
                      value_vars=list(visit_cols_pro.values()),
                      var_name='visit', value_name='Quantity')
prod_long['Quantity'] = prod_long['Quantity'].replace({'': np.nan, 0: np.nan})
prod_long = prod_long.dropna(subset=['Quantity'])
# Reduce duplicate (i, j, u, visit) records with the country's NAMED reducer:
# `Quantity` SUMS and `Price` becomes the QUANTITY-WEIGHTED MEAN (GH #936).
#
# This groupby used to carry `Price=('Price', 'first')`, which is GH #323's
# hazard and the reduction #871 removed from core -- and it was LIVE, not
# latent: this wave's own `harmonize_food` maps three `Code_8h` codes onto the
# single Preferred Label `Other Meat`, and `j` is assigned from that map above.
# Measured on the 8H path: 98,504 melted produced rows -> 98,497 groups, i.e.
# 7 duplicate groups (14 rows), every one of them `j='Other Meat'`, 6 of them
# with DISAGREEING farmgate prices.  ('437210', 'Other Meat', 'All', visit 7)
# held two rows priced 5,000 and 4,000 at one unit each; `first` served
# Quantity=2 at Price=5,000, so the derived Expenditure = Q*P was 10,000 where
# sum(q*p) is 9,000.  The weighted mean is the price OF THE HARMONISED
# COMMODITY and makes Q*P == sum(q*p) hold exactly across the merge, which is
# what this wave's 8h-farmgate derivation needs.
#
# The explicit `dropna(subset=['u'])` PRESERVES today's behaviour and makes it
# visible: `groupby` defaults to `dropna=True`, so the old call silently
# deleted the 22 melted rows whose unit code did not decode (GH #323 s3b's
# disease inside a wave script), while `reduce_duplicate_food_rows` passes
# `dropna=False` and would carry them through to a delivered `u` of 'nan'.
# Deleting them here is not a fix -- a sentinel like Niger's 'Unknown' (#842)
# is the country decision, and it is out of #936's scope.  See CONTENTS.org.
prod_long = prod_long.dropna(subset=['u'])
prod_long = reduce_duplicate_food_rows(prod_long, ['i', 'j', 'u', 'visit'])
assert not prod_long.duplicated(['i', 'j', 'u', 'visit']).any(), (
    'reduce_duplicate_food_rows left duplicates on (i, j, u, visit)')
prod_long['s'] = 'produced'
prod_long['Expenditure'] = np.nan

# ---------------------------------------------------------------------------
# Stack the two modules into rows under the `s` level, build canonical index.
# ---------------------------------------------------------------------------
cols = ['t', 'i', 'j', 'u', 's', 'visit', 'Quantity', 'Expenditure', 'Price']
pur_long['t'] = t
prod_long['t'] = t
fa = pd.concat([pur_long[cols], prod_long[cols]], ignore_index=True)

# `u` decodes to strings.  `visit` stays an INTEGER: it is a count, and until
# 2026-09-09 this script finished the cast with `.astype(str)`, which made this
# the one multi-visit wave whose `visit` level arrived as '2'..'7' while every
# other wave's arrived as 2..7.  Measured on the mixed level that produced:
# `food_acquired().xs(2, level='visit')` returned 752,970 rows and silently
# omitted this wave's 104,351 (a 12.2% undercount of visit-2 rows), and a left
# merge on an Int64 `visit` key left all 542,105 of this wave's rows unmatched
# with no error.  The `.astype(int)` is kept -- the melt can leave the column
# object-typed -- and the trailing `.astype(str)` is the bug.
fa['u'] = fa['u'].astype(str)
fa['visit'] = fa['visit'].astype(int)

fa = fa.set_index(['t', 'i', 'j', 'u', 's', 'visit']).sort_index()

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

# Lcp: the wave vocabulary -> the COUNTRY harmonize_food axis.
# Pure rename; an unmapped label raises rather than passing through.
fa = to_country_food_labels(fa, '1998-99')
# guinea corn + sorghum are one crop on two 8h lines -> one j; reduce
# here, on the canonical grain, not in core (Trap 9).
fa = reconcile_after_crosswalk(fa)
# GH #2793: a liquid by the gallon states its volume in the label.
fa = gallon_of_liquid_states_litres(fa, '1998-99')
to_parquet(fa, 'food_acquired.parquet')
