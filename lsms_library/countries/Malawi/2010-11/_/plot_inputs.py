"""Build plot_inputs for Malawi IHS3 2010-11 (GAP 2).

Item-level (t, i, plot, input, crop, u) feature -- one row per input
applied to a plot.  Sources (Full_Sample/Agriculture):
  * ag_mod_d -- plot-level input module.  Inorganic fertilizer in two
    slots (ag_d39a type / ag_d39d enumerator-total kg; ag_d39f
    type / ag_d39i enumerator-total kg), organic-fertilizer flag
    ag_d36, agrochemical types ag_d41a/d gated by ag_d40.  Plot key
    ag_d00 (the same R{n} key as plot_features' ag_c00 and
    crop_production's ag_g0b).
  * ag_mod_g -- seasonal plot-crop roster: seed planted ag_g04a/ag_g04b
    per (plot=ag_g0b, crop=ag_g0d).  No improved-seed flag in IHS3.
  * ag_mod_h -- purchased seed (hh, crop); crop=ag_h0b.  ONE file holds
    two blocks split by ag_h05 ("IS THIS A CROSS-SECTIONAL HOUSEHOLD?"):
    cross-sectional households answer ag_h07a/b with value ag_h10 (ag_h09
    is the transport payment), panel households ag_h16a/b + ag_h19 and
    ag_h26a/b + ag_h29; no row answers both (GH #1190).  Seed received for
    free ag_h38a/b (gate ag_h37), in its own columns.  Attached to the single seed
    observation of that crop only (no plot in the module).

i = format_id(case_id), aligning with plot_features / crop_production.
H quantity components also have acquisition-only Farm-level rows (GH #1190);
planted Quantity/Applied and all legacy attached fields remain NA on those rows.
Purchases of fertilizer, manure and chemicals (Module F) and purchases with a coupon,
seed included (Module E), are Farm-level rows too (#2395).
See lsms_library/countries/Malawi/_/malawi.py.
"""
import sys

sys.path.append('../../_/')
import pandas as pd
import numpy as np

from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from malawi import (_fertilizer_block, _organic_block, _pesticide_block,
                    _seed_block, _seed_purchase_block, _seed_gift_block,
                    assemble_plot_inputs, drop_repeated_records,
                    _seed_source_reference, _seed_acquisition_block,
                    _append_seed_acquisitions, _input_purchase_block,
                    _append_input_purchases, _input_unit_lines, with_written_input_units)


WAVE = '2010-11'
BASE = '../Data/Full_Sample/Agriculture/'
G_SOURCE = '../Data/Full_Sample/Agriculture/ag_mod_g.dta'
H_SOURCE = '../Data/Full_Sample/Agriculture/ag_mod_h.dta'
F_SOURCE = '../Data/Full_Sample/Agriculture/ag_mod_f.dta'
E_SOURCE = '../Data/Full_Sample/Agriculture/ag_mod_e.dta'

d = get_dataframe('../Data/Full_Sample/Agriculture/ag_mod_d.dta', convert_categoricals=False)
g = get_dataframe(G_SOURCE, convert_categoricals=False)
h = get_dataframe(H_SOURCE, convert_categoricals=False)
f = get_dataframe(F_SOURCE, convert_categoricals=False)
e = get_dataframe(E_SOURCE, convert_categoricals=False)

# IHS3 ships exact repeat RECORDS (every column equal): G 9 (the same records
# crop_production drops -- they carry seed too), H 45, F 26, E 17, D 0.  A repeat is a
# duplicate entry, not a second planting or purchase, so it is dropped on the
# full raw record before any block projects it (GH #637 tail;
# malawi.drop_repeated_records).
# Capture release positions before the full-record policy, without adding a
# unique column that would defeat it. Never use retained DataFrame labels.
d_rows = np.arange(len(d))[~d.duplicated().to_numpy()]
g_rows = np.arange(len(g))[~g.duplicated().to_numpy()]
h_rows = np.arange(len(h))[~h.duplicated().to_numpy()]
f_rows = np.arange(len(f))[~f.duplicated().to_numpy()]
e_rows = np.arange(len(e))[~e.duplicated().to_numpy()]
d, g, h, f, e = (drop_repeated_records(df) for df in (d, g, h, f, e))

d['hhid'] = d['case_id'].apply(format_id)
d['plotkey'] = d['ag_d00'].apply(format_id)
g['hhid'] = g['case_id'].apply(format_id)
g['plotkey'] = g['ag_g0b'].apply(format_id)
h['hhid'] = h['case_id'].apply(format_id)
f['hhid'] = f['case_id'].apply(format_id)
e['hhid'] = e['case_id'].apply(format_id)

# Q39 (IHS3 agriculture questionnaire p.13) labels d/i TOTAL KGs and
# e/j MONTH. Keep the selected totals, with kg identity before grouping
# (ledger #1111 sections 3-4); the native b/c and g/h pairs are separate.
fertilizer = _fertilizer_block(
    d, hhid='hhid', plotkey='plotkey',
    type1='ag_d39a', qty1='ag_d39d', unit1=None,
    type2='ag_d39f', qty2='ag_d39i', unit2=None, t=WAVE, gate='ag_d38')
fertilizer['u'] = pd.Series('Kilogramme', index=fertilizer.index,
                            dtype='string')

pieces = [
    fertilizer,
    _organic_block(d, hhid='hhid', plotkey='plotkey', flag='ag_d36', t=WAVE),
    _pesticide_block(d, hhid='hhid', plotkey='plotkey', gate='ag_d40',
                     slots=[('ag_d41a', 'ag_d41b', 'ag_d41c'),
                            ('ag_d41d', 'ag_d41e', 'ag_d41f')], t=WAVE),
    _seed_block(g, hhid='hhid', plotkey='plotkey', cropcode='ag_g0d',
                qty='ag_g04a', unit='ag_g04b', improved=None, t=WAVE,
                source_ref=_seed_source_reference(G_SOURCE, script_path=__file__),
                source_half='Full_Sample', row_positions=g_rows,
                crop_text='ag_g0d_os'),
]

seed_purchase = [
    # Cross-sectional block (ag_h05 = 1) and panel block (ag_h05 = 2) are
    # disjoint rows of one file, so the per-row sum never mixes them.
    _seed_purchase_block(h, hhid='hhid', cropcode='ag_h0b',
                         qty_cols=['ag_h07a', 'ag_h16a', 'ag_h26a'],
                         unit_cols=['ag_h07b', 'ag_h16b', 'ag_h26b'],
                         value_cols=['ag_h10', 'ag_h19', 'ag_h29'],
                         source_half='Full_Sample'),
]
seed_gift = [_seed_gift_block(h, hhid='hhid', cropcode='ag_h0b',
                              source_half='Full_Sample')]

df = assemble_plot_inputs(WAVE, pieces, seed_purchase, seed_gift)
# H components are household acquisitions, appended after legacy G/D assembly.
df = _append_seed_acquisitions(df, [_seed_acquisition_block(
    h, t=WAVE, source_half='Full_Sample', row_positions=h_rows,
    source_ref=_seed_source_reference(H_SOURCE, script_path=__file__))])
df = _append_input_purchases(df, [_input_purchase_block(
    f, t=WAVE, row_positions=f_rows, code=f['ag_f0c'],
    source_ref=_seed_source_reference(F_SOURCE, script_path=__file__)), _input_purchase_block(
    e, t=WAVE, row_positions=e_rows, code=e['ag_e07'], coupon=True,
    source_ref=_seed_source_reference(E_SOURCE, script_path=__file__))])

units = _input_unit_lines(WAVE, 'Full_Sample', d, g, h, f,
                          positions={'d': d_rows, 'g': g_rows, 'h': h_rows, 'f': f_rows})
df = with_written_input_units(df, [units])

assert df.index.is_unique, f"Non-unique source-observation grain in plot_inputs {WAVE}"
assert len(df) > 0, f"plot_inputs {WAVE} produced no rows"

to_parquet(df, 'plot_inputs.parquet')
