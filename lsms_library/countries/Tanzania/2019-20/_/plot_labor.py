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
Emits raw sdd_hhid as ``i`` and the within-HH plotnum as ``plot_id`` (the same
plot key as crop_production / plot_inputs, so plot_labor joins them on
(t, i, plot_id)); the country-level concatenator applies id_walk and the
framework joins ``v`` from sample().
"""
import re
import sys

sys.path.append('../../_/')
from lsms_library.local_tools import format_id, get_dataframe, to_parquet
from tanzania import plot_labor_for_wave

sec3a = get_dataframe('../Data/AG_SEC_3A.dta', convert_categoricals=False)
# GH #2003: the family DAY slots of this wave live in the companion file.
sec3a_time = get_dataframe('../Data/AG_SEC_3A_time.dta', convert_categoricals=False)

KEY = ['sdd_hhid', 'plotnum']
DAY_SLOT = re.compile(r'ag3a_72[cgk]_\d+')
# Gates and worker-ID slots appear in both files and must agree on every plot.
SHARED = re.compile(r'ag3a_72[aei]|ag3a_72[bfj]_\d+')

day_cols = [c for c in sec3a_time.columns if DAY_SLOT.fullmatch(c)]
assert len(day_cols) == 30, \
    f"plot_labor 2019-20: expected 30 family day slots in AG_SEC_3A_time, found {len(day_cols)}"
assert not set(day_cols) & set(sec3a.columns), \
    "plot_labor 2019-20: AG_SEC_3A already carries family day slots"
shared = [c for c in sec3a_time.columns if SHARED.fullmatch(c) and c in sec3a.columns]
assert shared, "plot_labor 2019-20: no worker-ID slots shared by AG_SEC_3A and its time file"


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

colmap = dict(hhid='sdd_hhid', plot='plotnum')

df = plot_labor_for_wave('2019-20', merged, colmap)
assert df.index.is_unique, "plot_labor 2019-20: (t,i,plot_id,source) not unique"
assert len(df) > 0
assert (df.index.get_level_values('source') == 'family').any(), \
    "plot_labor 2019-20: the time-file merge produced no family rows"
to_parquet(df, 'plot_labor.parquet')
