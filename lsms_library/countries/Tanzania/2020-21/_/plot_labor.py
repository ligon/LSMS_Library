"""plot_labor for Tanzania NPS 2020-21 (NPS Y5 Refresh Panel;
parity-loop GAP 3).

Same AG_SEC_3A module and variable names as 2019-20 (identical NPS
questionnaire) for HIRED labor (ag3a_73 / ag3a_74_*).  The Y5 instrument
ALSO records per-member FAMILY DAYS (ag3a_72c_* prep / ag3a_72g_* weeding /
ag3a_72k_* harvest) in ag_sec_3a.dta itself, so family rows come from that one
file.  2019-20 emits family rows too, but its day slots sit in the companion
AG_SEC_3A_time.dta (GH #2003).  See ``tanzania.plot_labor_for_wave``
for the schema.  File names are lowercase and the id columns differ
(y5_hhid / plot_id).  Emits raw y5_hhid as ``i`` and the within-HH plot_id as
``plot_id``; the country-level concatenator applies id_walk and the framework
joins ``v`` from sample().
The script refuses, as 2019-20's does (review of PR 2200, F1): a file without
the 3 family task gates and the 30 worker-ID slots, anything but 30 day slots,
a listed worker without days in that slot (none of 27,690 in the held
release), and a result with no family row of reported days.  A plot whose
three task gates all say No, with every slot blank, is a family 0 keyed
gate-zero (GH #2115, ruling Q5, 2026-12-20; 80 held plots), which does not
satisfy that last check.
"""
import re
import sys

sys.path.append('../../_/')
from lsms_library.labor_days import GATE_ZERO
from lsms_library.local_tools import get_dataframe, to_parquet
from tanzania import plot_labor_for_wave


sec3a = get_dataframe('../Data/ag_sec_3a.dta', convert_categoricals=False)

DAY_SLOT = re.compile(r'ag3a_72([cgk])_(\d+)')
GATE_OR_ID = re.compile(r'ag3a_72[aei]|ag3a_72[bfj]_\d+')
ID_FOR_DAY = {'c': 'b', 'g': 'f', 'k': 'j'}   # the worker-ID slot of each day slot

day_cols = [c for c in sec3a.columns if DAY_SLOT.fullmatch(c)]
assert len(day_cols) == 30, \
    f"plot_labor 2020-21: expected 30 family day slots in ag_sec_3a, found {len(day_cols)}"
gates_and_ids = [c for c in sec3a.columns if GATE_OR_ID.fullmatch(c)]
assert len(gates_and_ids) == 33, \
    f"plot_labor 2020-21: expected the 3 task gates and 30 worker-ID slots, found {len(gates_and_ids)}"
# A listed worker has days in the same slot (27,690 of 27,690 held).  Days
# lost in the release would otherwise shrink the family sum silently.
for day in day_cols:
    task, slot = DAY_SLOT.fullmatch(day).groups()
    worker = f'ag3a_72{ID_FOR_DAY[task]}_{slot}'
    lost = sec3a[worker].notna() & sec3a[day].isna()
    assert not lost.any(), \
        f"plot_labor 2020-21: {int(lost.sum())} worker(s) listed in {worker} have no days in {day}"

colmap = dict(hhid='y5_hhid', plot='plot_id')

df = plot_labor_for_wave('2020-21', sec3a, colmap)
assert df.index.is_unique, "plot_labor 2020-21: (t,i,plot_id,source) not unique"
assert len(df) > 0
reported = ((df.index.get_level_values('source') == 'family')
            & (df['Derivation'] != GATE_ZERO).fillna(True).to_numpy(dtype=bool))
assert reported.any(), "plot_labor 2020-21: no family rows of reported days"
to_parquet(df, 'plot_labor.parquet')
