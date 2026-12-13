"""Build plot_labor for Malawi IHS5 / IHPS 2019-20 (GAP 3, plot grain).

Item-level (t, i, plot, source) plot-labor feature.  IHS5 ships a
Cross_Sectional half (cs-19-prefixed case_id, GH #1278) and a Panel half
(y4_hhid), concatenated into the single 2019-20 wave -- exactly like
plot_inputs / crop_production.  Plot key is gardenid_plotid in both halves.

Module D plot-labor layout is the IHS4/IHS5 generation:
  * family = ag_d4{2,3,4}b{n} * ag_d4{2,3,4}c{n} day*#people products;
  * hired  = ag_d47a1/a2/a3 + ag_d48a1/a2/a3 days, wages ag_d47b1/b2/b3 +
    ag_d48b1/b2/b3 ('1/2/3' hired suffix).  The Cross_Sectional half was
    also asked the all-activity block D46 (ag_d46a1-3 days, ag_d46b1-3
    wages); where it reports no split, D46 is admitted (split first, D46
    fallback, GH #1934 -- see _admit_all_activity_hired);
  * other labor = reported exchange/free days. The Cross_Sectional half
    uses its own D50a/b/c; only the Panel half has split D52/D54 days.

This is the SAME Module D block the WB code (MWI_IHPS4.do:739-) reads then
collapses to per-plot totals (the IHPS4 .do also folds a separate
post-harvest family-labor file, ag_i00b*ag_i00c, into total_family_labor_
days; that is an across-source SUM transform we do not bake in -- we carry
only the Module D plot-labor reported days).  See
lsms_library/countries/Malawi/_/malawi.py:_plot_labor_block.
"""
import sys
import numpy as np

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from malawi import (_plot_labor_block, assemble_plot_labor,
                    _labor_source_reference)


WAVE = '2019-20'
D_XS_OTHER_DAYS = ('ag_d50a', 'ag_d50b', 'ag_d50c')


def _plotkey(df):
    return (df['gardenid'].apply(format_id) + '_'
            + df['plotid'].apply(format_id))


def _admit_all_activity_hired(frame):
    """Split first, D46 fallback, on the Cross_Sectional half (GH #1934).

    The IHS3 rule (2010-11/_/plot_labor.py:_bind_combined_labor), its D45
    switch met by construction: this export carries no D45, and every row is
    a cross-section household, asked D46 for all activities.  A recorded
    nonzero split day or any recorded split wage keeps the split; otherwise
    the D46 days and wages enter the D47 slots and D48 is masked, so
    _plot_labor_block counts the D46 report once.  The released D46 labels
    say "non-harvest"; the questionnaire asks it for all activities.
    """
    slots = ('a1', 'a2', 'a3', 'b1', 'b2', 'b3')
    combined, first, second = ([f'ag_d{q}{s}' for s in slots] for q in (46, 47, 48))
    split = frame.reindex(columns=first + second)
    reported = split.notna()
    for slot, a, b in zip(slots, first, second):
        if slot.startswith('a'):
            # Zero days alone carry no split report; zero wages do.
            reported[a] &= split[a].ne(0)
            reported[b] &= split[b].ne(0)
    use = ~reported.any(axis=1)
    actual = frame.reindex(columns=combined)
    for observed, a, b in zip(combined, first, second):
        frame[a] = np.where(use, actual[observed], split[a])
        # Even a split zero must not turn a missing D46 day into zero.
        frame[b] = split[b].mask(use)


pieces = []

# --- Cross_Sectional half (cs-19 prefix; its own D50 exchange/free days) ---
d_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_d.dta',
                     convert_categoricals=False)
d_xs_labor_positions = np.arange(len(d_xs), dtype=np.int64)
d_xs['hhid'] = 'cs-19-' + d_xs['case_id'].apply(format_id)
d_xs['plotkey'] = _plotkey(d_xs)
_admit_all_activity_hired(d_xs)
pieces.append(_plot_labor_block(d_xs, hhid='hhid', plotkey='plotkey', t=WAVE,
                                hired_suffix='1/2/3', other_day_cols=D_XS_OTHER_DAYS,
                                source_ref=_labor_source_reference(
                                    '../Data/Cross_Sectional/ag_mod_d.dta', script_path=__file__),
                                row_positions=d_xs_labor_positions))

# --- Panel half (y4_hhid; has "other" labor) ---
d_pn = get_dataframe('../Data/Panel/ag_mod_d_19.dta', convert_categoricals=False)
d_pn_labor_positions = np.arange(len(d_pn), dtype=np.int64)
d_pn['hhid'] = d_pn['y4_hhid'].apply(format_id)
d_pn['plotkey'] = _plotkey(d_pn)
pieces.append(_plot_labor_block(d_pn, hhid='hhid', plotkey='plotkey', t=WAVE,
                                hired_suffix='1/2/3', include_other=True,
                                source_ref=_labor_source_reference(
                                    '../Data/Panel/ag_mod_d_19.dta', script_path=__file__),
                                row_positions=d_pn_labor_positions))

df = assemble_plot_labor(WAVE, pieces)

assert df.index.is_unique, f"Non-unique (t,i,plot,source,labor_obs) in plot_labor {WAVE}"
assert len(df) > 0, f"plot_labor {WAVE} produced no rows"

to_parquet(df, 'plot_labor.parquet')
