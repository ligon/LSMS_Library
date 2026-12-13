#!/usr/bin/env python
from pathlib import Path

import pandas as pd
import numpy as np

import lsms_library._formatting_leaf as _leaf
from lsms_library.local_tools import to_parquet, get_dataframe

experienced_shocks = _leaf.load_callable(
    Path(__file__).resolve().parents[2] / "_" / "tanzania_shocks.py", "experienced_shocks"
)

# Shock dataset
df = get_dataframe('../Data/HH_SEC_R.dta')

# No Q1 filter here: the country rule below selects the rows (GH #1834).

# Map combined effect variable to separate AffectedIncome and AffectedAssets
effect_income_map = {
    'INCOME LOSS': True,
    'Income loss': True,
    'income loss': True,
    'ASSET LOSS': False,
    'Asset loss': False,
    'asset loss': False,
    'LOSS OF BOTH': True,
    'Loss of both': True,
    'loss of both': True,
    'NEITHER': False,
    'Neither': False,
    'neither': False,
}

effect_assets_map = {
    'INCOME LOSS': False,
    'Income loss': False,
    'income loss': False,
    'ASSET LOSS': True,
    'Asset loss': True,
    'asset loss': True,
    'LOSS OF BOTH': True,
    'Loss of both': True,
    'loss of both': True,
    'NEITHER': False,
    'Neither': False,
    'neither': False,
}

shocks = pd.DataFrame({
    'i': df.sdd_hhid.values.tolist(),
    'Shock': df.shock_id.values.tolist(),
    'AffectedIncome': df.hh_r03.map(effect_income_map).values.tolist(),
    'AffectedAssets': df.hh_r03.map(effect_assets_map).values.tolist(),
    'HowCoped0': df.hh_r04_1.values.tolist(),
    'HowCoped1': df.hh_r04_2.values.tolist(),
    # GH #1834: the Q1 answer and the Q2 rank label, through the country
    # rule (every YES row is ranked and no NO row is followed up in this
    # release, so the rows are the YES rows, as before).
    'Experienced': df.hh_r01.astype(object).values.tolist(),
    'Rank': df.hh_r02.astype(object).values.tolist(),
    # GH #1917: the Q3 effect before its mapping, read raw as evidence for the
    # rule, which drops it.
    '_followup_hh_r03': df.hh_r03.astype(object).values.tolist(),
})
shocks = experienced_shocks(shocks)

shocks.insert(1, 't', '2019-20')

shocks = shocks.set_index(['t', 'i', 'Shock'])

# GH #637 key-soundness review -- key SOUND, collapse is dead code.
# i is sdd_hhid, the wave's household id -- the SAME namespace as this wave's
# sample()/household_roster (502 of 502 distinct i overlap).  Contrast
# 2008-15/_/shocks.py, which keyed on the panel LINE (UPHI) and overlapped the
# household namespace by ZERO until GH #637.
# HH_SEC_R.dta restricted to the served (YES) rows is (sdd_hhid, shock_id)-unique:
# 864 rows, 864 groups, 0 duplicates.  .first() is never called.
if not shocks.index.is_unique:
    shocks = shocks.groupby(level=shocks.index.names).first()

to_parquet(shocks, 'shocks.parquet')
