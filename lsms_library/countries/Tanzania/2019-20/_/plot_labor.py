"""plot_labor for Tanzania NPS 2019-20 (NPS-SDD, Extended Panel;
parity-loop GAP 3).

Item-level plot labor at grain (t, i, plot_id, source), long rainy season:
  HIRED  -- AG_SEC_3A: ag3a_73 (hired y/n) + ag3a_74_{1,2,3}{a,b,c}
            (per-gender days per task) and ag3a_74_{1,2,3}d (cash wage
            paid, TSH).
  FAMILY -- the NPS-SDD release splits the family-labor block over two files
            (GH #2003).  AG_SEC_3A holds the task gates (ag3a_72a/e/i) and the
            WORKER ROSTER IDs per task (ag3a_72b/f/j_*), which are never days.
            The companion AG_SEC_3A_time.dta repeats those columns and adds,
            for each listed member, the DAYS (ag3a_72c/g/k_*) and HOURS PER
            DAY (ag3a_72d/h/l_*) spent on each task.  Only the 30 day slots
            are merged onto AG_SEC_3A, one-to-one on (sdd_hhid, plotnum);
            family PersonDays is then the sum over members and tasks of the
            reported days, the same rule as 2020-21, whose ag_sec_3a.dta
            carries the day slots itself.  The hours and the short-rains
            AG_SEC_3B_time.dta are not read.  Before GH #2003 this script read
            AG_SEC_3A alone and served no 2019-20 family rows.
The merge refuses: a plot in one file only, a repeated plot, a null plot key,
any disagreement in a non-key column the files share (the 3 gates, the 30
worker-ID slots, interview__key, plotname and plotid_nps4: 36 columns, all
equal on all 2,305 held plots), a time file without the 3 gates and 30 ID
slots, anything but 30 day slots, a day slot already in AG_SEC_3A, a listed
worker without days in that slot (none of 7,118 in the held release), and a
result with no family row of reported days.  A plot whose three task gates
all say No, with every slot blank, is a family 0 keyed gate-zero (GH #2115,
ruling Q5, 2026-12-20; 14 held plots); such a row does not show that the
merge brought any days, so it does not satisfy that last check.
Emits raw sdd_hhid as ``i`` and the within-HH plotnum as ``plot_id`` (the same
plot key as crop_production / plot_inputs, so plot_labor joins them on
(t, i, plot_id)); the country-level concatenator applies id_walk and the
framework joins ``v`` from sample().
"""
import re
import sys

sys.path.append('../../_/')
from lsms_library.labor_days import GATE_ZERO
from lsms_library.local_tools import format_id, get_dataframe, to_parquet
from tanzania import plot_labor_for_wave

sec3a = get_dataframe('../Data/AG_SEC_3A.dta', convert_categoricals=False)
# GH #2003: the family DAY slots of this wave live in the companion file.
sec3a_time = get_dataframe('../Data/AG_SEC_3A_time.dta', convert_categoricals=False)

KEY = ['sdd_hhid', 'plotnum']
DAY_SLOT = re.compile(r'ag3a_72([cgk])_(\d+)')
GATE_OR_ID = re.compile(r'ag3a_72[aei]|ag3a_72[bfj]_\d+')
ID_FOR_DAY = {'c': 'b', 'g': 'f', 'k': 'j'}   # the worker-ID slot of each day slot

day_cols = [c for c in sec3a_time.columns if DAY_SLOT.fullmatch(c)]
assert len(day_cols) == 30, \
    f"plot_labor 2019-20: expected 30 family day slots in AG_SEC_3A_time, found {len(day_cols)}"
assert not set(day_cols) & set(sec3a.columns), \
    "plot_labor 2019-20: AG_SEC_3A already carries family day slots"
# Every non-key column the files share must agree on every plot, not only the
# gates and worker IDs: plotid_nps4 tells apart most plots whose gates and IDs
# match.  Not all: it is blank on 331 of the 1,031 plots with a gate or ID
# recorded, and 59 plots in 27 households match another plot of theirs on all
# 36 columns, so nothing the two files share can catch a swap among those.
shared = [c for c in sec3a_time.columns if c in sec3a.columns and c not in KEY]
gates_and_ids = [c for c in shared if GATE_OR_ID.fullmatch(c)]
assert len(gates_and_ids) == 33, \
    f"plot_labor 2019-20: expected the 3 task gates and 30 worker-ID slots in both files, found {len(gates_and_ids)}"


def _keyed(df):
    # plotnum is float64 in AG_SEC_3A and int8 in the time file.  copy()
    # consolidates the fragmented frame the reader returns.
    out = df.copy().assign(_hh=df['sdd_hhid'].apply(format_id), _plot=df['plotnum'].apply(format_id))
    assert out[['_hh', '_plot']].notna().all().all(), "plot_labor 2019-20: null plot key"
    return out


left, right = _keyed(sec3a), _keyed(sec3a_time)
assert (set(zip(left['_hh'], left['_plot'])) == set(zip(right['_hh'], right['_plot']))), \
    "plot_labor 2019-20: AG_SEC_3A and AG_SEC_3A_time hold different plots"
merged = left.merge(
    right[['_hh', '_plot'] + shared + day_cols].rename(columns={c: c + '_time' for c in shared}),
    on=['_hh', '_plot'], how='left', validate='one_to_one', indicator=True)
assert (merged['_merge'] == 'both').all() and len(merged) == len(sec3a)
for col in shared:
    a, b = merged[col], merged[col + '_time']
    assert ((a == b).fillna(False) | (a.isna() & b.isna())).all(), \
        f"plot_labor 2019-20: {col} disagrees between AG_SEC_3A and its time file"
merged = merged.drop(columns=['_hh', '_plot', '_merge'] + [c + '_time' for c in shared])
# A listed worker has days in the same slot (7,118 of 7,118 held).  Days lost
# in the release or the merge would otherwise shrink the family sum silently.
for day in day_cols:
    task, slot = DAY_SLOT.fullmatch(day).groups()
    worker = f'ag3a_72{ID_FOR_DAY[task]}_{slot}'
    lost = merged[worker].notna() & merged[day].isna()
    assert not lost.any(), \
        f"plot_labor 2019-20: {int(lost.sum())} worker(s) listed in {worker} have no days in {day}"

colmap = dict(hhid='sdd_hhid', plot='plotnum')

df = plot_labor_for_wave('2019-20', merged, colmap)
assert df.index.is_unique, "plot_labor 2019-20: (t,i,plot_id,source) not unique"
assert len(df) > 0
reported = ((df.index.get_level_values('source') == 'family')
            & (df['Derivation'] != GATE_ZERO).fillna(True).to_numpy(dtype=bool))
assert reported.any(), \
    "plot_labor 2019-20: the time-file merge produced no family rows of reported days"
to_parquet(df, 'plot_labor.parquet')
