"""Build plot_labor for Malawi IHS3 2010-11 (GAP 3, plot grain).

Item-level (t, i, plot, source) plot-labor feature -- one reported row per
labor source (family / hired / other) applied to a plot.  Source
(Full_Sample/Agriculture):
  * ag_mod_d -- the plot-input/plot-labor module.  Family labor is the
    day*#people products in the ag_d42/43/44 {b/c,f/g,j/k,n/o} person-slot
    blocks.  Hired labor uses split D47/D48, or the combined D46 report
    selected by D45.  Other (exchange/free) labor uses split D52/D54, or
    the D50 report selected by D49.  Plot key ag_d00 (the same
    R{n} key as plot_inputs / crop_production), i = format_id(case_id).

This is the SAME Module D block the World Bank cleaning code
(MWI_IHPS1.do:703-757) reads then collapses to per-plot total_*_labor_days
/ hired_labor_value.  We keep the PRE-collapse reported person-days per
source; the across-source sum + median-wage valuation are transformations.
See lsms_library/countries/Malawi/_/malawi.py:_plot_labor_block.
"""
import sys
import numpy as np

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from malawi import (_plot_labor_block, assemble_plot_labor,
                    _labor_source_reference)


WAVE = '2010-11'
BASE = '../Data/Full_Sample/Agriculture/'

def _bind_combined_labor(frame, flag, questions, slots, *, wage_slots=''):
    """Adapt the own IHS3 combined report to the existing labor reducer slots."""
    if flag not in frame:
        return
    combined, first, second = ([f'ag_d{question}{slot}' for slot in slots]
                               for question in questions)
    split = frame.reindex(columns=first + second)
    reported = split.notna()
    for slot, a, b in zip(slots, first, second):
        if slot not in wage_slots:
            # Zero days alone carry no eligible split report; zero wages do.
            reported[a] &= split[a].ne(0)
            reported[b] &= split[b].ne(0)
    # Own IHS3 form: 1 = cross-section uses the combined branch. Preserve an
    # existing split report rather than merge conflicting branches (labor branch ledger, section 4).
    use = frame[flag].eq(1).fillna(False) & ~reported.any(axis=1)
    if not use.any():
        return
    actual = frame.reindex(columns=combined)
    for observed, a, b in zip(combined, first, second):
        frame[a] = np.where(use, actual[observed], split[a])
        # Even a split zero must not turn a missing combined day into zero.
        frame[b] = split[b].mask(use)


d = get_dataframe('../Data/Full_Sample/Agriculture/ag_mod_d.dta', convert_categoricals=False)
d_labor_positions = np.arange(len(d), dtype=np.int64)
d['hhid'] = d['case_id'].apply(format_id)
d['plotkey'] = d['ag_d00'].apply(format_id)

# Only this exact IHS3 cross-sectional form owns these switches. The shared
# helper retains its original split-only contract for the other drivers.
_bind_combined_labor(d, 'ag_d45', (46, 47, 48), 'abcdef', wage_slots='bdf')
_bind_combined_labor(d, 'ag_d49', (50, 52, 54), 'abc')

piece = _plot_labor_block(d, hhid='hhid', plotkey='plotkey', t=WAVE,
                          hired_suffix='', include_other=True,
                          source_ref=_labor_source_reference(
                              BASE + 'ag_mod_d.dta', script_path=__file__),
                          row_positions=d_labor_positions)

df = assemble_plot_labor(WAVE, [piece])

assert df.index.is_unique, f"Non-unique (t,i,plot,source,labor_obs) in plot_labor {WAVE}"
assert len(df) > 0, f"plot_labor {WAVE} produced no rows"

to_parquet(df, 'plot_labor.parquet')
