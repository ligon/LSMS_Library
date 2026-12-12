#!/usr/bin/env python
from lsms_library.local_tools import to_parquet
from lsms_library.transformations import U_UNKNOWN
import sys
sys.path.append('../../_/')
from tanzania import (food_acquired, new_harmonize_units, food_acquired_to_canonical,
                      harmonized_food_labels)
import numpy as np
import pandas as pd

# NPS 2020-21 fielded two consumption forms, and hh_sec_a.j1_selection
# records which one each household answered (GH #1972; Tanzania/_/CONTENTS.org,
# "2020-21 food: standard J1 against the alternate J1A").  The 419 'no'
# households answered the standard J1 (hh_sec_j1.dta), the 4,290 'yes'
# households the alternate J1A (hh_sec_ja1.dta); no household is in both.
# Both are read, J1 first and exactly as before.

# --- Standard form J1 -------------------------------------------------------
fn='../Data/hh_sec_j1.dta'

myvars = dict(item='itemcode',
              HHID='y5_hhid',
              #year ='round',
              quant_ttl_consume='hh_j02_2',
              unit_ttl_consume = 'hh_j02_1',
              quant_purchase = 'hh_j03_2',
              unit_purchase = 'hh_j03_1',
              value_purchase = 'hh_j04',
              #place_purchase = 'hj_05',
              quant_own = 'hh_j05_2',
              unit_own = 'hh_j05_1',
              quant_inkind = 'hh_j06_2',
              unit_inkind = 'hh_j06_1'
              )

d = food_acquired(fn, myvars)
d['t'] = '2020-21'
df = d.reset_index().set_index(['j','t','i'])

unit_conversion = {'kilogram': 1,
                   'gram': 0.001,
                   'litre': 1,
                   'mililitre': 0.001,
                   'piece': 'p'}
df = new_harmonize_units(df, unit_conversion)

# Canonical (t, i, j, u, s) long form (Phase 3 of GH #169).  See
# tanzania.food_acquired_to_canonical for the suffix-melt rules.
j1 = food_acquired_to_canonical(df)

# --- Alternate form J1A (GH #1972) ------------------------------------------
fn='../Data/hh_sec_ja1.dta'

# Q3-Q6 only.  Q2 (hh_ja02_*) is the TOTAL consumed, on its own 20-code unit
# list, with Q2a (size), Q2b (metric equivalent) and Q7-9 (weighing) around
# it; none of them describes a source, so none is read, and in particular J1A's
# Q2 never enters new_harmonize_units()'s total-consumption pair.  (J1's Q2 is
# read above only because that function expects the pair; the canonical
# reshape discards it.)
myvars = dict(item='itemcode',
              HHID='y5_hhid',
              quant_purchase = 'hh_ja03_2',
              unit_purchase = 'hh_ja03_1',
              value_purchase = 'hh_ja04',
              quant_own = 'hh_ja05_2',
              unit_own = 'hh_ja05_1',
              quant_inkind = 'hh_ja06_2',
              unit_inkind = 'hh_ja06_1'
              )

# The four codes J1A's Q3/Q5/Q6 value labels define (spelt in the plural),
# converted to kilograms with J1's factors above, so a metric J1A row is
# served exactly like a metric J1 row.
J1A_METRIC_UNITS = {'kilograms': 1, 'grams': 0.001, 'litres': 1, 'millilitres': 0.001}

# A DECODE (GH #1972; maintainer ruling 2026-12-12, option (a)).  Codes 5-20
# occur on hh_ja03_1 / hh_ja05_1 / hh_ja06_1 with NO value label, in the .dta
# and in DDI 5639; the questionnaire's "USE CODES FROM QUESTION 2B" would rule
# them out.  They are read here by the same form's LABELLED Q2 list
# (hh_ja02_1, codes 1-20), in Q2's own spellings.  Evidence: the code equals
# the row's own Q2 unit on 7,882 of 7,916 purchased rows, and where every
# source carries the row's Q2 code, Q3 + Q5 + Q6 equals the Q2 quantity on
# 7,847 of 7,878.  It borrows another variable's labels, so it is an
# inference of meaning; the measurements are in CONTENTS.org.  The decode is
# by the code LIST, never by a row's own hh_ja02_1 (34 purchased rows differ).
# 'piece' is J1's piece; the u table in _/categorical_mapping.org gives every
# other decoded unit a label of its own (code 20, OTHER (SPECIFY), released
# with no specify text, is 'Other unit').  A decoded unit is served in its own
# unit, quantity as recorded; no kilogram factor is set here.  At read time
# the kg ladder treats a decoded unit like any other native unit, except
# 'Other unit', whose cells _/no_kg_factor.yml declares: no kilograms.
J1A_UNIT_CODES = {5: 'piece', 6: 'heap', 7: 'bunch', 8: 'splinter', 9: 'spoon',
                  10: 'bowl', 11: 'cane', 12: 'jug', 13: 'tin', 14: 'bucket',
                  15: 'cup', 16: 'bottle', 17: 'glass', 18: 'basket', 19: 'gallon',
                  20: 'OTHER (SPECIFY)'}


def j1a_units(df):
    """J1A's per-source quantity and unit, in J1's vocabulary.

    A labelled (metric) unit becomes 'kg' with the quantity scaled; a code
    5-20 becomes its J1A_UNIT_CODES label with the quantity as recorded (no
    integer floor on a piece count, unlike J1's 'p' sentinel: two J1A
    purchased piece rows are 0.5 and 2.5).  A positive quantity with no unit
    recorded is the missing-unit sentinel U_UNKNOWN.  A zero quantity or
    spend is a non-report, as new_harmonize_units() makes it for J1.  Any
    other unit value fails loudly.
    """
    df = df.copy()
    for q, u in (('quant_purchase', 'unit_purchase'),
                 ('quant_own', 'unit_own'),
                 ('quant_inkind', 'unit_inkind')):
        qty = pd.to_numeric(df[q], errors='coerce')
        label = pd.Series(pd.NA, index=df.index, dtype='object')
        factor = pd.Series(1.0, index=df.index)
        for value in df[u].dropna().unique():
            rows = (df[u] == value).to_numpy()
            if isinstance(value, str):
                key = value.strip().lower()
                if key not in J1A_METRIC_UNITS:
                    raise ValueError(f"J1A {u}: unexpected unit label {value!r}")
                label[rows] = 'kg'
                factor[rows] = J1A_METRIC_UNITS[key]
            else:
                code = int(value)
                if code != value or code not in J1A_UNIT_CODES:
                    raise ValueError(f"J1A {u}: unexpected unit code {value!r}")
                label[rows] = J1A_UNIT_CODES[code]
        label[df[u].isna().to_numpy() & (qty > 0).to_numpy()] = U_UNKNOWN
        df[q] = (qty * factor).where(qty != 0)
        df[u] = label
    value = pd.to_numeric(df['value_purchase'], errors='coerce')
    df['value_purchase'] = value.where(value != 0)
    return df


d = food_acquired(fn, myvars)
known = harmonized_food_labels()
unmapped = sorted({str(x).strip() for x in d.index.get_level_values('i')} - set(known))
assert not unmapped, f"J1A items with no harmonize_food row: {unmapped}"
d['t'] = '2020-21'
df = d.reset_index().set_index(['j','t','i'])
df = j1a_units(df)
j1a = food_acquired_to_canonical(df)
assert j1a.index.get_level_values('u').notna().all(), "J1A row with no unit"
assert not set(j1a.index.get_level_values('i')) & set(j1.index.get_level_values('i')), \
    "a household in both J1 and J1A"

df = pd.concat([j1, j1a]).sort_index()

assert df.index.is_unique, "Non-unique (t,i,j,u,s) index!  Fix me!"
assert len(df) > 0, "food_acquired produced no rows after canonical reshape"

to_parquet(df, 'food_acquired.parquet')
