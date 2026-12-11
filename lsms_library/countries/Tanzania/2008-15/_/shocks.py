#!/usr/bin/env python
"""Shocks for Tanzania 2008-15 (multi-round file covering NPS rounds 1-4).

Source: ``upd4_hh_r.dta`` -- the harmonised §R "Shocks" module, one row per
(panel line, round, shock type).

``i`` IS ``r_hhid`` -- the household, NOT ``UPHI`` (GH #637).
------------------------------------------------------------------------
The upd4 household-level modules are keyed on the panel-tracking LINE
(``UPHI``), not the household: a household-round arrives once per DESCENDANT
line, so the ancestor's answers are replicated 1..11 times.  ``sample.py``
documents the same replication on the cover page (29,250 rows -> 16,540
household-rounds).

This script used to set ``i = UPHI``.  That made ``(t, i, Shock)`` unique --
but only by keying the table on the wrong entity.  ``UPHI`` is a line index
("1".."14985"); ``r_hhid`` is the household id used by ``sample``,
``household_roster`` and every other Tanzania table (14-digit in R1, 16-digit
in R2, ``NNNN-NNN`` in R3/R4).  Measured on a cold build, the two namespaces
shared **zero** values: shocks' 5,587 / 6,875 / 7,745 / 3,634 distinct ``i``
per round overlapped ``household_roster``'s by 0, while 2019-20 and 2020-21
(which key on sdd_hhid / y5_hhid) overlapped by 100% (502/502, 2,552/2,552).
So every 2008-15 shocks row was un-joinable to its own household, ``id_walk``
matched no key in ``updated_ids.json`` (which is r_hhid-keyed), and the
replicated lines survived as separate rows -- 74,341 rows standing for 39,724
household-shock facts, inflating any shock count by ~1.9x.

Keying on ``r_hhid`` re-introduces the line replication as duplicate index
entries, which the ``.first()`` below collapses.  That collapse is
VALUE-PRESERVING here, not a guess: over the whole module (449,435 rows,
134,035 duplicate ``(round, r_hhid, hr_00)`` groups) **not one group differs on
any of the nine hr_* columns** -- hr_01..hr_06_3 are byte-identical across a
household-round's lines.  The de-replicated table is 39,724 rows and all 13,252
of its (t, i) pairs are known to ``sample()`` (0 unknown).

Every experienced shock is a row (GH #1834, ruling 2026-12-01).
------------------------------------------------------------------------
Section R asks Q1 (``hr_01``) whether each listed event severely affected the
household, Q2 (``hr_02``) to rank up to three of the most severe, and the
follow-ups (``hr_03`` effects, ``hr_06_*`` coping) only of the ranked ones.
Unranked YES rows therefore carry no follow-up, and ``_finalize_result``'s
all-null drop used to delete them (R4: 8,526 experienced, 6,722 served).
``Experienced`` is the Q1 answer and ``Rank`` is Q2 as 1-3, NA where
unranked, by the country rule ``experienced_shocks`` in ``_/tanzania_shocks.py``
(the YAML waves reach it through ``_/mapping.py``): a row is served when Q1 is
YES or when it carries a rank or follow-up answer, served or not (GH #1917:
the raw ``hr_03``, ``hr_04`` and ``hr_05`` answers count), so the one R4 row answered
NO yet ranked and followed up (household 4085-001) is served with
``Experienced`` False (ruling 2026-12-01).  A NO row with no rank and no
follow-up is not a row.  ``Year`` and ``Month`` are when the event occurred
(``hr_05_1`` / ``hr_05_2``, asked in rounds 1-3), as recorded (GH #1917).
"""
from pathlib import Path

import pandas as pd
import numpy as np

import lsms_library._formatting_leaf as _leaf
from lsms_library.local_tools import to_parquet, get_dataframe

experienced_shocks = _leaf.load_callable(
    Path(__file__).resolve().parents[2] / "_" / "tanzania_shocks.py", "experienced_shocks"
)

# Shock dataset (multi-round file covering rounds 1-4)
df = get_dataframe('../Data/upd4_hh_r.dta')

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

round_match = {1: '2008-09', 2: '2010-11', 3: '2012-13', 4: '2014-15'}

shocks = pd.DataFrame({
    # i = r_hhid, the household -- see the module docstring.  NOT UPHI.
    'i': df.r_hhid.values.tolist(),
    't': df['round'].values.tolist(),
    'Shock': df.hr_00.values.tolist(),
    'AffectedIncome': df.hr_03.map(effect_income_map).values.tolist(),
    'AffectedAssets': df.hr_03.map(effect_assets_map).values.tolist(),
    'HowCoped0': df.hr_06_1.values.tolist(),
    'HowCoped1': df.hr_06_2.values.tolist(),
    'HowCoped2': df.hr_06_3.values.tolist(),
    # GH #1834: the Q1 answer and the Q2 rank label; the country rule keeps
    # the YES rows and serves the rank as 1-3.
    'Experienced': df.hr_01.astype(object).values.tolist(),
    'Rank': df.hr_02.astype(object).values.tolist(),
    # GH #1917: answers asked only of a ranked shock, read raw as evidence for
    # the rule, which drops them: the Q3 effect before its mapping, hr_04, and
    # the hr_05 year and month of the event.
    '_followup_hr_03': df.hr_03.astype(object).values.tolist(),
    '_followup_hr_04': df.hr_04.astype(object).values.tolist(),
    '_followup_hr_05_1': df.hr_05_1.astype(object).values.tolist(),
    '_followup_hr_05_2': df.hr_05_2.astype(object).values.tolist(),
    # GH #1917: when the event occurred (Q5 year and month, rounds 1-3),
    # served as recorded; the rule needs the wave label to bound the year.
    'Year': df.hr_05_1.astype(object).values.tolist(),
    'Month': df.hr_05_2.astype(object).values.tolist(),
})
shocks = shocks.replace({'t': round_match})

shocks = experienced_shocks(shocks)

# Convert household ID to string (same spelling as household_roster.py /
# sample.py -- r_hhid is not numeric in rounds 3-4, so never .astype(int)).
shocks['i'] = shocks['i'].astype(str)

shocks = shocks.set_index(['t', 'i', 'Shock'])

# Collapse the UPHI line replication.  Measured value-preserving: 0 of the
# 134,035 duplicate (round, r_hhid, hr_00) groups in upd4_hh_r differ on any
# hr_* column, so .first() de-replicates rather than choosing.  ASSERT it
# rather than trust it -- the same discipline sample.py:76 applies to the same
# replication -- so that a future re-release which makes the lines disagree
# fails loudly instead of silently keeping one line's answer.
if not shocks.index.is_unique:
    _dup = shocks.index.duplicated(keep=False)
    _nun = (shocks[_dup].groupby(level=shocks.index.names, observed=True)
            .nunique(dropna=False))
    assert (_nun.max() <= 1).all(), (
        'Tanzania 2008-15 shocks: a household-round\'s UPHI lines disagree; '
        'the .first() collapse would pick arbitrarily (GH #637).')
    shocks = shocks.groupby(level=shocks.index.names).first()

to_parquet(shocks, 'shocks.parquet')
