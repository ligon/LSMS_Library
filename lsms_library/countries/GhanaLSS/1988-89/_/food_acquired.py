#!/usr/bin/env python
"""GhanaLSS 1988-89 food_acquired (canonical).

MONEY-ONLY wave (design doc D3), structurally identical to 1987-88: the
expenditure module records monetary values only -- NO quantities, NO physical
units.  Every row therefore carries the synthetic unit ``u='Value'`` with
``Quantity == Expenditure == value`` (see the food-acquired skill, "LCU-only
goods: u='Value'").

Sources (read via the existing .DAT/.DCT get_dataframe path):
  - Y12A.DAT : purchases   (FOODCD == Code_12A) -> s='purchased'
  - Y12B.DAT : home produced (FOODCD == Code_12B) -> s='produced'

Section 12B asks NO recall question.  VFOODCPD is "How much would it cost to
buy the amount they ate each time?" -- the value of ONE EATING OCCASION --
beside MFOODCLY (months eaten of the last 12), TFOODC (times per unit) and
UTFOODC (unit code).  Serving VFOODCPD as the produced Expenditure (as this
script did until 2026-09-11) put one meal beside a fortnight of purchases:
the own-production share of food read 18% where a like-for-like window
gives ~33%.  The served produced value is therefore DERIVED --
ghanalss.derive_12b_fortnight_value(): the year-average fortnight,
VFOODCPD x TFOODC x (14 / days_per_unit) x MFOODCLY / 12 = GSS's own annual
EXPEND.HPFOOD / 26 -- and every produced row carries the registry key in
the `Derivation` column (_/derivations.yml; SkunkWorks/derived_values.org).
The raw answers come back by name from
Country('GhanaLSS').derivation_inputs(DERIVATION_12B).

Output:
  - index  : (t, i, j, u, s, visit)   -- NO v (framework would join from
             sample(), but this wave declares no sample, so v is unavailable;
             nothing to join).  visit is KEPT as its own index level (design
             doc D1): this 1980s wave has a single, degenerate "since my last
             visit" recall, but it is present, and it is written as the
             INTEGER 1 -- the library's single-recall convention (cf.
             build_transforms.add_visit_level).  See VISIT below.
  - columns: [Quantity, Expenditure, Derivation, Price]; Price is empty
  - i = household id (built via the wave's canonical mapping.i() helper so the
        keys match sample/roster), j = harmonized food item, u = 'Value',
        s in {purchased, produced}, t = '1988-89'.

Value-column choice: CFOODBLV (purchased_value, "amount spent since last
visit") for purchases -- NOT the annualized FOODBLV -- and for production the
DERIVED fortnight value above (NOT the raw VFOODCPD, and not an annualised
figure either).
"""
import sys
import numpy as np
import pandas as pd

sys.path.append('../../_')          # ghanalss.py (country-level helpers)
sys.path.append('.')                # mapping.py  (this wave's i() helper)
import mapping
from ghanalss import derive_12b_fortnight_value, to_country_food_labels
from lsms_library.local_tools import (df_from_orgfile, format_id, get_dataframe,
                                      to_parquet)

t = '1988-89'
# Single, degenerate recall window for this 1980s wave (design doc D3).
#
# INTEGER 1, not the English sentence 'since last visit' this script wrote
# until 2026-09-09.  `visit` is an index LEVEL, and a level whose Python type
# differs by wave is a silent-failure surface, not a labelling choice.  The
# country-level concat produced an object level of mixed int/str; measured on
# it, a left merge on an Int64 `visit` key left 614,754 rows (11.56% of the
# table) unmatched with no error -- 72,649 of them this wave, 542,105 of them
# 1998-99 -- and `.xs()` was worse for being inconsistent: `xs(2)` returned
# 752,970 rows while silently dropping 1998-99's 104,351, whereas `xs('1')`
# raised KeyError.  Silent partial or hard failure, depending only on how the
# caller happened to spell the key.  No numeric coercion recovers a sentence.
#
# 1 is the library convention for a single-recall wave (see
# build_transforms.add_visit_level, whose whole job is stamping `visit = 1` on
# waves that ask the module once).  It is unambiguous here: every multi-visit
# GLSS round numbers its consumption visits from 2, because visit 1 is intake
# (roster + diary training) and collects no consumption -- so `visit == 1`
# identifies exactly the two single-recall 1980s waves.  The recall WINDOW this
# wave used ("since my last visit") is prose about the instrument and belongs in
# CONTENTS.org, which carries it; it is not an index value.
VISIT = 1

# The registry key stamped on every produced row (_/derivations.yml).
DERIVATION_12B = 'GhanaLSS::food_acquired::12b-fortnight'

# ----------------------------------------------------------------------------
# Food-item harmonization: Code_12A / Code_12B -> canonical Preferred Label.
# ----------------------------------------------------------------------------
labels = df_from_orgfile('./categorical_mapping.org', name='harmonize_food',
                         encoding='ISO-8859-1')
labelsd = {}
for column in ['Code_12A', 'Code_12B']:
    labels[column] = labels[column].astype('Int64').astype('string')
    labelsd[column] = labels[['Preferred Label', column]].set_index(column).to_dict('dict')


def _load_side(fn, code_col, value_col, source, derive=None):
    """Read one money-only side and reshape to canonical long rows.

    Returns a DataFrame with columns [i, j, s, Quantity, Expenditure] (u/t/visit
    added by the caller after concatenation).  The value is the recorded
    `value_col`, or -- when `derive` is given -- a function of the source frame
    (12B: the derived fortnight value).  Rows are kept or dropped on the
    RECORDED value either way.
    """
    df = get_dataframe(fn)

    # Household id via the wave's canonical helper (matches sample/roster).
    df['i'] = df['HID'].apply(mapping.i)

    # Harmonized food item.
    #
    # Normalize via format_id, NOT .astype('string').  The label table's keys
    # are bare integer strings ('301'), and since GH #704 the .DAT reader
    # honours Stata's '.' missing marker, so FOODCD arrives as float64 --
    # .astype('string') would yield '301.0' and miss every code, shipping the
    # raw number as the food label.  format_id strips the '.0' (its documented
    # job) and returns None for NaN.
    df['j'] = (df['FOODCD'].apply(format_id).astype('string')
                           .replace(labelsd[code_col]['Preferred Label']))

    # Recorded monetary value; the served value is it, or the derivation of it.
    recorded = df[value_col].replace({'.': np.nan}).astype('float64')
    val = derive(df) if derive is not None else recorded

    out = pd.DataFrame({'i': df['i'], 'j': df['j'], 'value': val})
    out['s'] = source

    # Drop rows with no usable RECORDED value (missing / zero) and unmapped codes.
    out = out[recorded.notna() & (recorded != 0)]
    out = out[out['j'].notna() & (out['j'].astype('string') != '')]

    out['Quantity'] = out['value']
    out['Expenditure'] = out['value']
    return out[['i', 'j', 's', 'Quantity', 'Expenditure']]


# Purchases (Y12A): CFOODBLV == purchased_value ("amount spent since last visit").
x = _load_side('../Data/Y12A.DAT', 'Code_12A', 'CFOODBLV', 'purchased')

# Home produced (Y12B): VFOODCPD is the value of ONE EATING OCCASION; the served
# value is the derived year-average fortnight (module docstring).


def _fortnight_12b(df):
    return derive_12b_fortnight_value(df['MFOODCLY'], df['TFOODC'],
                                      df['UTFOODC'], df['VFOODCPD'])


y = _load_side('../Data/Y12B.DAT', 'Code_12B', 'VFOODCPD', 'produced',
               derive=_fortnight_12b)

f = pd.concat([x, y], ignore_index=True)

# Canonical unit / wave / visit levels.
f['u'] = 'Value'
f['t'] = t
f['visit'] = VISIT

f = f.set_index(['t', 'i', 'j', 'u', 's', 'visit'])[['Quantity', 'Expenditure']]

# Collapse within-grain duplicates: several raw food codes harmonize to one
# Preferred Label j (e.g. multiple "soup" codes -> "Soup") at the same
# (i, u, s, visit), so sum their value to keep the canonical (t,i,j,u,s,visit)
# index unique -- otherwise the API-layer canonical-shape guard would collapse
# them via groupby().first() and silently drop rows.
f = f.groupby(level=f.index.names).sum(min_count=1)
assert f.index.is_unique, 'non-unique (t, i, j, u, s, visit) after the collapse'

# Row label AFTER the collapse (a string must never reach the .sum()): every
# produced row is the derived value, every purchased row is a recorded answer.
produced_mask = f.index.get_level_values('s') == 'produced'
f['Derivation'] = pd.Series(np.where(produced_mask, DERIVATION_12B, None),
                            index=f.index, dtype='string')

# Neither section asks a price.  The column is there, empty, so that this round
# read on its own has the table's shape (issue 2471).
f['Price'] = np.nan

# Lcp: the wave vocabulary -> the COUNTRY harmonize_food axis.
# Pure rename; an unmapped label raises rather than passing through.
f = to_country_food_labels(f, '1988-89')
to_parquet(f, 'food_acquired.parquet')
