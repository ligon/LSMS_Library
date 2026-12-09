"""Build plot_labor for Malawi IHS4 / IHPS 2016-17 (GAP 3, plot grain).

Item-level (t, i, plot, source) plot-labor feature.  IHS4 ships a
Cross_Sectional half (cs-17-prefixed case_id) and a Panel half (bare
y3_hhid), concatenated into the single 2016-17 wave -- exactly like
plot_inputs / crop_production.  Plot key is gardenid_plotid in both halves.

Module D plot-labor layout is the IHS4/IHS5 generation:
  * family labor = ag_d4{2,3,4}b{n} * ag_d4{2,3,4}c{n} day*#people products
    across occurrence suffixes n;
  * hired labor  = ag_d47a1/a2/a3 + ag_d48a1/a2/a3 days, wages ag_d47b1/b2/b3
    + ag_d48b1/b2/b3 (the '1/2/3' hired suffix);
  * other labor  = ag_d52a/b/c + ag_d54a/b/c -- PRESENT in the Panel half,
    but the Cross_Sectional Module D drops those columns, so the CS half
    emits only family + hired rows (reported, not faked).

The Cross_Sectional ag_mod_d.dta has a latin-1 bad byte in an unused
free-text column; read_module_d_columns selects only the labor columns.
This is the same Module D block the WB
code (MWI_IHPS3.do:737-) reads then collapses to per-plot totals.  See
lsms_library/countries/Malawi/_/malawi.py:_plot_labor_block.
"""
from pathlib import Path
import sys
import numpy as np

sys.path.append('../../_/')

from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from malawi import (_plot_labor_block, assemble_plot_labor,
                    _labor_source_reference, read_module_d_columns)


WAVE = '2016-17'
D_XS_SOURCE = '../Data/Cross_Sectional/ag_mod_d.dta'

# Module D labor columns (avoid the latin-1 free-text column by restricting
# the read on the Cross_Sectional half).
_D_LABOR_COLS = ['case_id', 'y3_hhid', 'gardenid', 'plotid']
for _blk in ('ag_d42', 'ag_d43', 'ag_d44'):
    for _n in range(1, 14):
        _D_LABOR_COLS += [f'{_blk}b{_n}', f'{_blk}c{_n}']
for _n in (1, 2, 3):
    _D_LABOR_COLS += [f'ag_d47a{_n}', f'ag_d47b{_n}',
                      f'ag_d48a{_n}', f'ag_d48b{_n}']
# "other" labor columns (present only in the Panel half).
_D_LABOR_COLS += ['ag_d52a', 'ag_d52b', 'ag_d52c',
                  'ag_d54a', 'ag_d54b', 'ag_d54c']


def _plotkey(df):
    return (df['gardenid'].apply(format_id) + '_'
            + df['plotid'].apply(format_id))


pieces = []

# --- Cross_Sectional half (cs-17 prefix; no "other" labor columns) ---
d_xs = read_module_d_columns(
    Path(__file__).resolve().parent / D_XS_SOURCE, _D_LABOR_COLS)
d_xs_labor_positions = np.arange(len(d_xs), dtype=np.int64)
d_xs['hhid'] = 'cs-17-' + d_xs['case_id'].apply(format_id)
d_xs['plotkey'] = _plotkey(d_xs)
pieces.append(_plot_labor_block(d_xs, hhid='hhid', plotkey='plotkey', t=WAVE,
                                hired_suffix='1/2/3', include_other=False,
                                source_ref=_labor_source_reference(
                                    D_XS_SOURCE, script_path=__file__),
                                row_positions=d_xs_labor_positions))

# --- Panel half (bare y3_hhid; has "other" labor) ---
d_pn = get_dataframe('../Data/Panel/ag_mod_d_16.dta', convert_categoricals=False)
d_pn_labor_positions = np.arange(len(d_pn), dtype=np.int64)
d_pn['hhid'] = d_pn['y3_hhid'].apply(format_id)
d_pn['plotkey'] = _plotkey(d_pn)
pieces.append(_plot_labor_block(d_pn, hhid='hhid', plotkey='plotkey', t=WAVE,
                                hired_suffix='1/2/3', include_other=True,
                                source_ref=_labor_source_reference(
                                    '../Data/Panel/ag_mod_d_16.dta', script_path=__file__),
                                row_positions=d_pn_labor_positions))

df = assemble_plot_labor(WAVE, pieces)

assert df.index.is_unique, f"Non-unique (t,i,plot,source,labor_obs) in plot_labor {WAVE}"
assert len(df) > 0, f"plot_labor {WAVE} produced no rows"

to_parquet(df, 'plot_labor.parquet')
