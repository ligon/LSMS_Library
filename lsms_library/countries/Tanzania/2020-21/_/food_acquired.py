#!/usr/bin/env python
from lsms_library.local_tools import to_parquet
import sys
sys.path.append('../../_/')
from tanzania import (food_acquired, new_harmonize_units, food_acquired_to_canonical,
                      harmonized_food_labels)
from _j1a_units import derive_j1a_units, stamp_j1a_unit_derivation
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

# Units: _/_j1a_units.py.  Codes 1-4 are labelled (metric) and become kg with
# J1's factors.  Codes 5-19 are unlabelled in the release, and the
# questionnaire's "QUESTIONS 3, 5, 6: USE CODES FROM QUESTION 2B" (PDF p.39)
# would rule them out; they are read by the same form's LABELLED Q2 list
# (hh_ja02_1), an inference of meaning registered as the derivation
# Tanzania::food_acquired::j1a-unit-from-q2-labels (maintainer ruling
# 2026-12-12, option (a); evidence in _/derivations.yml and CONTENTS.org).
# Every row whose unit was decoded carries that key in Derivation.  Code 20,
# OTHER (SPECIFY) with no specify text, is Unknown, as a missing unit is.

d = food_acquired(fn, myvars)
known = harmonized_food_labels()
unmapped = sorted({str(x).strip() for x in d.index.get_level_values('i')} - set(known))
assert not unmapped, f"J1A items with no harmonize_food row: {unmapped}"
d['t'] = '2020-21'
df = d.reset_index().set_index(['j','t','i'])
df = derive_j1a_units(df)
j1a = food_acquired_to_canonical(df)
assert j1a.index.get_level_values('u').notna().all(), "J1A row with no unit"
assert not set(j1a.index.get_level_values('i')) & set(j1.index.get_level_values('i')), \
    "a household in both J1 and J1A"
# After every reshape, so the key sits on the served row it describes.
j1a = stamp_j1a_unit_derivation(j1a)

df = pd.concat([j1, j1a]).sort_index()
df['Derivation'] = df['Derivation'].astype('string')

assert df.index.is_unique, "Non-unique (t,i,j,u,s) index!  Fix me!"
assert len(df) > 0, "food_acquired produced no rows after canonical reshape"

to_parquet(df, 'food_acquired.parquet')
