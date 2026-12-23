#!/usr/bin/env python
from lsms_library.local_tools import to_parquet, get_dataframe
import sys
import numpy as np
import pandas as pd
import json

C = []

lbls = json.load(open('../../_/nonfood_items.json'))

#########################
# Harvest
files = {'2013Q1':['Nigeria/2012-13/Data/sect11a_harvestw2.csv',
                   'Nigeria/2012-13/Data/sect11b_harvestw2.csv',
                   'Nigeria/2012-13/Data/sect11c_harvestw2.csv',
                   'Nigeria/2012-13/Data/sect11d_harvestw2.csv',
                   'Nigeria/2012-13/Data/sect11e_harvestw2.csv'],
         '2012Q3':['Nigeria/2012-13/Data/sect8a_plantingw2.csv',
                   'Nigeria/2012-13/Data/sect8b_plantingw2.csv',
                   'Nigeria/2012-13/Data/sect8c_plantingw2.csv',
                   'Nigeria/2012-13/Data/sect8d_plantingw2.csv',
                   'Nigeria/2012-13/Data/sect8e_plantingw2.csv']}

# Private Make discovery anchors literals beside this script. Keep the reader's
# countries-root paths authoritative, with checked script-relative declarations
# (the guarded declaration pattern used by Uganda anthropometry, GH #1288).
_DECLARED_NONFOOD_SOURCES = {
    '2013Q1': ['../Data/sect11a_harvestw2.csv',
               '../Data/sect11b_harvestw2.csv',
               '../Data/sect11c_harvestw2.csv',
               '../Data/sect11d_harvestw2.csv',
               '../Data/sect11e_harvestw2.csv'],
    '2012Q3': ['../Data/sect8a_plantingw2.csv',
               '../Data/sect8b_plantingw2.csv',
               '../Data/sect8c_plantingw2.csv',
               '../Data/sect8d_plantingw2.csv',
               '../Data/sect8e_plantingw2.csv'],
}
if (any(not path.startswith('../Data/')
        for paths in _DECLARED_NONFOOD_SOURCES.values() for path in paths)
        or list(files.items()) != [
        (t, ['Nigeria/2012-13/' + path.removeprefix('../') for path in paths])
        for t, paths in _DECLARED_NONFOOD_SOURCES.items()]):
    raise RuntimeError(
        'Nigeria/2012-13: nonfood source declaration differs from files')

# GH #817: `hhid` is the HOUSEHOLD (`i`) and `item_cd` the ITEM (`j`).  These
# two were mapped the other way round, and every consumer downstream
# compensated; the canonical names are used here instead.
vars={'hhid': 'i',
      'zone': 'm',
      'item_cd' : 'j',
      's8q2': 'Expenditure',
      's8q4': 'Expenditure',
      's8q6': 'Expenditure',
      's8q8': 'Expenditure',
      's8q10': 'Expenditure',
      's11aq2': 'Expenditure',
      's11bq4': 'Expenditure',
      's11cq6': 'Expenditure',
      's11dq8': 'Expenditure',
      's11eq10': 'Expenditure',
      'sector': 'rural',  # 1=Urban; 2=Rural
      't':'t'
      }

# GH #2326: the recall window of each submodule, keyed by round and by the
# amount question read, as the instrument states it.  Sources, quotes and pages:
# Nigeria/_/CONTENTS.org, "Recall windows, by round and submodule".
# Nothing is annualised.
# 2013Q1, s11cq6 and s11dq8: the questionnaire (printed p. 69) and the interviewer
# manual say 6 and 12 months; the released variable labels of the filter questions
# s11cq5 and s11dq7 say "SINCE THE LAST INTERVIEW".  Ruling, 2026-12-23: serve the
# questionnaire's windows.
RECALL_WINDOWS = {
    '2012Q3': {'s8q2': '7 days', 's8q4': '30 days', 's8q6': '6 months',
               's8q8': '12 months', 's8q10': '12 months'},
    '2013Q1': {'s11aq2': '7 days', 's11bq4': '30 days', 's11cq6': '6 months',
               's11dq8': '12 months', 's11eq10': '12 months'},
}

for t in files.keys():
    for fn in files[t]:
        df = get_dataframe(fn)
        # One submodule per file, so exactly one amount question.
        amount, = [c for c in df.columns if c in RECALL_WINDOWS[t]]
        df = df.rename(columns=vars)
        df['RecallWindow'] = pd.Series(RECALL_WINDOWS[t][amount],
                                       index=df.index, dtype='string')

        df['t'] = t
        df = df.replace({'j':{int(k):v for k,v in lbls[t].items()}})

        df = df[[*dict.fromkeys(vars.values()), 'RecallWindow']]
        C.append(df)

###################

x = pd.concat(C,axis=0)


x['m'] = x['m'].replace({1:'North central',
                         2:'North east',
                         3:'North west',
                         4:'South east',
                         5:'South south',
                         6:'South west'})


x = x.drop_duplicates()

x['i'] = x['i'].astype(int).astype(str)

# LONG (t, i, j) x Expenditure since GH #817.  This used to end
# `x.set_index(['j','t','m','i'])['value'].unstack('i')` -- a WIDE
# item-by-household matrix with `m` in the index -- which the rest of the
# library cannot consume (`labels=`, `currency=`, `Feature()` assembly and the
# coverage grader are all written against a long `j` level) and which fills
# every unreported (household, item) pair with NaN that the country-level
# pivot then summed as 0.
#
# `m` (the zone) is DROPPED: a market/region level must not be baked into a
# cached parquet -- it is added on demand by `_add_market_index()` when the
# caller passes `market=` (CLAUDE.md, "`other_features` is obsolete").  It is
# an attribute of the household, not a key: measured across all four waves, no
# household carries more than one zone and (t, i, j) has no duplicates once it
# is removed.  The assertion below is what keeps that true.
#
# `t` stays per-ROUND (2010Q3 / 2011Q1, ...).  Nigeria is post-planting /
# post-harvest: each wave directory holds two rounds and they are never pooled
# (.claude/skills/add-feature/pp-ph/SKILL.md).
x = x.set_index(['i','t','m','j'])[['Expenditure', 'RecallWindow']]

# Sparsity: a household that did not report an item has NO ROW (the convention
# transformations.food_expenditures_from_acquired documents).  NaN is "not
# reported"; an exact 0 is a reported zero and carries no expenditure.  Neither
# moves any total -- there is not one negative value in the corpus.
x = x.dropna(subset=['Expenditure'])
x = x[x['Expenditure'] > 0]

x = x.reset_index().drop(columns='m').set_index(['t','i','j'])[['Expenditure', 'RecallWindow']]

assert x.index.is_unique, (
    f'{int(x.index.duplicated().sum())} duplicate (t, i, j) rows -- a '
    f'household appears under two zones, so dropping `m` collapsed a real key. '
    f'Fix the key; do NOT reduce here (GH #323).')
per_item = x.groupby(['t', 'j'])['RecallWindow'].nunique(dropna=False)
assert (per_item == 1).all(), (
    f'{int((per_item > 1).sum())} (t, j) items carry more than one recall '
    f'window: two submodules share a label (GH #2326).')
labels = pd.MultiIndex.from_tuples(
    [(t, label) for t in files for label in lbls[t].values() if label])
unnamed = int((~x.index.droplevel('i').isin(labels)).sum())
assert unnamed == 0, (
    f'{unnamed} rows have an item code or label that nonfood_items.json does '
    f'not name (GH #2326).')
assert len(x) > 0, 'nonfood_expenditures produced no rows'

to_parquet(x, 'nonfood_expenditures.parquet')
