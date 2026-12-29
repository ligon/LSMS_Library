"""Build plot_inputs for Malawi IHS4 2016-17 (GAP 2).

IHS4 ships a Cross_Sectional half (cs-17-prefixed case_id) and a Panel
half (bare y3_hhid), concatenated into the single 2016-17 wave -- exactly
like plot_features / crop_production.  Plot key is gardenid_plotid in both
halves (Module D and Module G agree).

Module D layout is the IHS4/IHS5 generation: slot-1 fertilizer type
ag_d39a / enumerator-total kg ag_d39d; slot-2 type ag_d39g /
enumerator-total kg ag_d39j. Native quantity/unit pairs b/c and h/i
are separate from these selected totals; ag_d39e records timing.
Module G carries a harmonized `crop_code`, the seed columns
ag_g04a/ag_g04b, and the improved-seed flag ag_g0f (2 = improved).
Module H names differ by half (GH #1190).  Cross_Sectional keeps the
IHS4 names: purchase ag_h07a/b with value ag_h10 (ag_h09 is the TRANSPORT
payment); seed received for free ag_h38a/b (ag_h40 is its transport
payment).  Panel uses the harmonized purchase ag_h16a/b + ag_h19 (source
1) and ag_h26a/b + ag_h29 (source 2), and the same ag_h38a/b for free
seed.  Free seed is served in its own columns, never as a purchase.
crop_code in both.

The Cross_Sectional ag_mod_d.dta has a latin-1 bad byte in an unused
free-text column that breaks a full read; we read only the columns we
need via read_module_d_columns, as in the sibling crop_production driver.
H quantity components also have acquisition-only Farm-level rows (GH #1190);
planted Quantity/Applied and all legacy attached fields remain NA on those rows.
A Module G seed line coded 48 OTHER (SPECIFY) carries the label its
crop_production harvest line carries: the plot's single Module D question-20
"Other Crop" text, joined by ``malawi.attach_module_d_text`` (GH #1228), so
COWPEAS is served ``Cowpea (Khobwe)``; the D20 columns join the restricted read.
Purchases of fertilizer, manure and chemicals (Module F) and purchases with a coupon,
seed included (Module E), are Farm-level rows too (#2395).
See lsms_library/countries/Malawi/_/malawi.py.
"""
from pathlib import Path
import sys

sys.path.append('../../_/')
import pandas as pd
import numpy as np

from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from malawi import (_fertilizer_block, _organic_block, _pesticide_block,
                    _seed_block, _seed_purchase_block, _seed_gift_block,
                    assemble_plot_inputs, _seed_source_reference,
                    _input_unit_lines, with_written_input_units,
                    _seed_acquisition_block, _append_seed_acquisitions,
                    _input_purchase_block, _append_input_purchases,
                    attach_module_d_text, read_module_d_columns, D20_COLUMNS, D20_TEXT_COL)


WAVE = '2016-17'
G_XS_SOURCE = '../Data/Cross_Sectional/ag_mod_g.dta'
G_PANEL_SOURCE = '../Data/Panel/ag_mod_g_16.dta'
H_XS_SOURCE = '../Data/Cross_Sectional/ag_mod_h.dta'
H_PANEL_SOURCE = '../Data/Panel/ag_mod_h_16.dta'
F_XS_SOURCE = '../Data/Cross_Sectional/ag_mod_f.dta'
F_PANEL_SOURCE = '../Data/Panel/ag_mod_f_16.dta'
E_XS_SOURCE = '../Data/Cross_Sectional/ag_mod_e2.dta'
E_PANEL_SOURCE = '../Data/Panel/ag_mod_e2_16.dta'

# Module D columns needed for the input blocks (avoid the latin-1 free-text
# column by restricting the read).
_D_USECOLS = ['case_id', 'y3_hhid', 'gardenid', 'plotid',
              'ag_d36', 'ag_d37a', 'ag_d37b', 'ag_d37b_oth', 'ag_d38',
              'ag_d39a', 'ag_d39d', 'ag_d39e',
              'ag_d39g', 'ag_d39j', 'ag_d40',
              'ag_d41a', 'ag_d41b', 'ag_d41c',
              'ag_d41d', 'ag_d41e', 'ag_d41f',
              # GH #1228: question 20's crop slots and "Other Crop" text.
              *[c for c in D20_COLUMNS if c not in ('gardenid', 'plotid')]]


def _plotkey(df):
    return (df['gardenid'].apply(format_id) + '_'
            + df['plotid'].apply(format_id))


def _half(d, g, h, hh_of, seed_qty, seed_unit, seed_value, source_ref, source_half):
    g_rows = np.arange(len(g))
    for df in (d, g, h):
        df['hhid'] = hh_of(df)
    attach_module_d_text(g, d, cropcode='crop_code')
    d['plotkey'] = _plotkey(d)
    g['plotkey'] = _plotkey(g)
    # Q39 (IHS4 agriculture questionnaire, PDF/printed p.12) labels d/j
    # TOTAL KGs; both extracts' Stata labels agree.  Bind those unchanged
    # amounts before the additive full-key grouping (ledger #1111), without
    # interpreting timing as a unit.
    fertilizer = _fertilizer_block(
        d, hhid='hhid', plotkey='plotkey',
        type1='ag_d39a', qty1='ag_d39d', unit1=None,
        type2='ag_d39g', qty2='ag_d39j', unit2=None, t=WAVE, gate='ag_d38')
    fertilizer['u'] = pd.Series('Kilogramme', index=fertilizer.index,
                                dtype='string')
    pieces = [
        fertilizer,
        _organic_block(d, hhid='hhid', plotkey='plotkey', flag='ag_d36',
                       t=WAVE),
        _pesticide_block(d, hhid='hhid', plotkey='plotkey', gate='ag_d40',
                         slots=[('ag_d41a', 'ag_d41b', 'ag_d41c'),
                                ('ag_d41d', 'ag_d41e', 'ag_d41f')], t=WAVE),
        _seed_block(g, hhid='hhid', plotkey='plotkey', cropcode='crop_code',
                    qty='ag_g04a', unit='ag_g04b', improved='ag_g0f', t=WAVE,
                    source_ref=source_ref, source_half=source_half,
                    row_positions=g_rows, crop_text=D20_TEXT_COL),
    ]
    # Seed purchase column naming differs by half (GH #1190): the
    # Cross_Sectional file keeps the original IHS4 names (ag_h07a/b, value
    # ag_h10); the Panel file uses the harmonized ag_h16*/ag_h19,
    # ag_h26*/ag_h29 that the WB code reads.  Free seed is ag_h38a/b in both.
    seed_purchase = [
        _seed_purchase_block(h, hhid='hhid', cropcode='crop_code',
                             qty_cols=seed_qty, unit_cols=seed_unit,
                             value_cols=seed_value, source_half=source_half),
    ]
    seed_gift = [_seed_gift_block(h, hhid='hhid', cropcode='crop_code',
                                  source_half=source_half)]
    return pieces, seed_purchase, seed_gift


all_pieces, all_seed_purchase, all_seed_gift = [], [], []

# --- Cross-sectional half (cs-17 prefix) ---
# Keep a driver-relative literal for Wave hashing and strict Country Make.
d_xs = read_module_d_columns(
    Path(__file__).resolve().parent / '../Data/Cross_Sectional/ag_mod_d.dta', _D_USECOLS)
g_xs = get_dataframe(G_XS_SOURCE,
                     convert_categoricals=False)
h_xs = get_dataframe(H_XS_SOURCE,
                     convert_categoricals=False)
h_xs_rows = np.arange(len(h_xs))
p, s, gft = _half(d_xs, g_xs, h_xs,
             lambda df: 'cs-17-' + df['case_id'].apply(format_id),
             seed_qty=['ag_h07a'],
             seed_unit=['ag_h07b'],
             seed_value=['ag_h10'],
             source_ref=_seed_source_reference(G_XS_SOURCE, script_path=__file__),
             source_half='Cross_Sectional')
all_pieces += p
all_seed_purchase += s
all_seed_gift += gft

# --- Panel half (bare y3_hhid) ---
d_pn = get_dataframe('../Data/Panel/ag_mod_d_16.dta', convert_categoricals=False)
g_pn = get_dataframe(G_PANEL_SOURCE, convert_categoricals=False)
h_pn = get_dataframe(H_PANEL_SOURCE, convert_categoricals=False)
h_pn_rows = np.arange(len(h_pn))
p, s, gft = _half(d_pn, g_pn, h_pn, lambda df: df['y3_hhid'].apply(format_id),
             seed_qty=['ag_h16a', 'ag_h26a'],
             seed_unit=['ag_h16b', 'ag_h26b'],
             seed_value=['ag_h19', 'ag_h29'],
             source_ref=_seed_source_reference(G_PANEL_SOURCE, script_path=__file__),
             source_half='Panel')
all_pieces += p
all_seed_purchase += s
all_seed_gift += gft

df = assemble_plot_inputs(WAVE, all_pieces, all_seed_purchase, all_seed_gift)
# H components never enter G ownership/attachment or Module D reducers.
df = _append_seed_acquisitions(df, [
    _seed_acquisition_block(h_xs, t=WAVE, source_half='Cross_Sectional',
        row_positions=h_xs_rows,
        source_ref=_seed_source_reference(H_XS_SOURCE, script_path=__file__)),
    _seed_acquisition_block(h_pn, t=WAVE, source_half='Panel',
        row_positions=h_pn_rows,
        source_ref=_seed_source_reference(H_PANEL_SOURCE, script_path=__file__)),
])

purchases, units = [], []
for source, hhid, prefix, code in ((F_XS_SOURCE, 'case_id', 'cs-17-', 'ag_f0c'),
                                   (F_PANEL_SOURCE, 'y3_hhid', '', 'ag_f0c'),
                                   (E_XS_SOURCE, 'case_id', 'cs-17-', 'ag_e07'),
                                   (E_PANEL_SOURCE, 'y3_hhid', '', 'ag_e07')):
    f = get_dataframe(source, convert_categoricals=False)
    f['hhid'] = prefix + f[hhid].apply(format_id)
    if source == F_XS_SOURCE:
        units.append(_input_unit_lines(WAVE, 'Cross_Sectional', d_xs, g_xs, h_xs, f))
    elif source == F_PANEL_SOURCE:
        units.append(_input_unit_lines(WAVE, 'Panel', d_pn, g_pn, h_pn, f))
    purchases.append(_input_purchase_block(
        f, t=WAVE, row_positions=range(len(f)), code=f[code], coupon=code == 'ag_e07',
        source_ref=_seed_source_reference(source, script_path=__file__)))
df = with_written_input_units(_append_input_purchases(df, purchases), units)

assert df.index.is_unique, f"Non-unique source-observation grain in plot_inputs {WAVE}"
assert len(df) > 0, f"plot_inputs {WAVE} produced no rows"

to_parquet(df, 'plot_inputs.parquet')
