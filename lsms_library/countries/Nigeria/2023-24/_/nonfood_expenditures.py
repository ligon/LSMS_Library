#!/usr/bin/env python
"""Nigeria W5 (2023-24) non-food expenditure, both visits (GH #2346).

Section 7 of the post-planting household questionnaire (t = 2023Q3) and section 6
of the post-harvest one (t = 2024Q1).  Same table as the older waves: index
(t, i, j), one row per amount above 0, in naira as reported, never annualised.

W5 asks a different item list, under new item codes, and has no 6-month block:
see Nigeria/_/CONTENTS.org, "Wave 5 asks another list".
"""
import json

import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet

lbls = json.load(open('../../_/nonfood_items.json'))

files = {'2023Q3': ['../Data/Post Planting Wave 5/Household/sect7a_plantingw5.dta',
                    '../Data/Post Planting Wave 5/Household/sect7b_plantingw5.dta',
                    '../Data/Post Planting Wave 5/Household/sect7c_plantingw5.dta'],
         '2024Q1': ['../Data/Post Harvest Wave 5/Household/sect6a_harvestw5.dta',
                    '../Data/Post Harvest Wave 5/Household/sect6b_harvestw5.dta',
                    '../Data/Post Harvest Wave 5/Household/sect6c_harvestw5.dta']}

# The window of each amount question, as the questionnaire prints it (PP pp.
# 101-102, PH pp. 88-89).  The manuals and the variable labels agree.
RECALL_WINDOWS = {
    '2023Q3': {'s7q2': '7 days', 's7q4': '30 days', 's7q6': '12 months'},
    '2024Q1': {'s6q2': '7 days', 's6q4': '30 days', 's6q6': '12 months'},
}

C = []
for t in files:
    labels = {int(code): label for code, label in lbls[t].items()}
    for fn in files[t]:
        df = get_dataframe(fn)
        # One submodule per file, so exactly one amount question.
        amount, = [c for c in df.columns if c in RECALL_WINDOWS[t]]
        # item_cd arrives as its value label, '201. Kerosene'.
        code = df['item_cd'].astype(str).str.extract(r'^(\d+)\. ')[0].astype(int)
        C.append(pd.DataFrame({'t': t,
                               'i': df['hhid'].astype(int).astype(str),
                               'j': code.map(labels),
                               'Expenditure': df[amount],
                               'RecallWindow': pd.Series(RECALL_WINDOWS[t][amount],
                                                         index=df.index, dtype='string')}))

x = pd.concat(C, axis=0)

unnamed = int(x['j'].isna().sum())
assert unnamed == 0, (
    f'{unnamed} rows have an item code that nonfood_items.json does not name.')

# An item without a positive amount has no row, as in the older waves.
x = x[x['Expenditure'] > 0].set_index(['t', 'i', 'j'])

assert x.index.is_unique, (
    f'{int(x.index.duplicated().sum())} duplicate (t, i, j) rows. '
    f'Fix the key; do NOT reduce here (GH #323).')
per_item = x.groupby(['t', 'j'])['RecallWindow'].nunique(dropna=False)
assert (per_item == 1).all(), (
    f'{int((per_item > 1).sum())} (t, j) items carry more than one recall '
    f'window: two submodules share a label.')
assert set(x.index.unique('t')) == set(files), 'a visit has no rows'

to_parquet(x, 'nonfood_expenditures.parquet')
