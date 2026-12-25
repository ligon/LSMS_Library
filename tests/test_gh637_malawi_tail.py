"""GH #637 tail -- three demonstrated defects in Malawi's crop / input builders.

The read-only diagnosis is the 2026-10-23 comment on GH #637; the fix, its
evidence and what it leaves alone are in ``Malawi/_/CONTENTS.org`` ("the GH
#637 tail") and ``.coder/ledger/637-malawi-tail.md``.

* **Defect B -- the seed-purchase merge fanned out.**  ``assemble_plot_inputs``
  reduced Module H purchases to ``(i, _crop_code)``, relabelled them to
  ``(i, crop)`` and merged on ``(i, crop)`` without reducing again.
  ``harmonize_crop`` maps several codes to one label (Maize 1-4, the groundnut
  and rice varieties), so each matching seed row was duplicated once per
  purchased code: the additive grouping doubled seed ``Quantity`` and 'first'
  kept one code's purchase.  Fixed by reducing the purchases to the merge key
  (the #323 site-4 rule).
* **Zeros minted from blanks.**  ``_consolidate_harvest``'s bare ``'sum'``
  served a blank ``ag_g13a`` / ``ag_p09a`` as a harvest of ``0.0``.  Malawi's
  instrument has no "did you harvest at all?" answer to preserve (G07 asks
  only whether the harvest is COMPLETE), so ``min_count=1`` (PR #1263's
  Tanzania precedent) -- also at the defensive collapse, which would re-mint
  the zero when two codes of one label are both blank (1 row, 2013-14; #1373
  has since removed that collapse, so those two codes keep separate rows).
* **IHS3 2010-11 ships exact repeat records.**  A record equal to an earlier
  one in EVERY column is a duplicate entry (the #840 / #651 rule), dropped on
  the full raw record before any block projects it.

Two tiers: static tests on synthetic frames (no microdata; these fail on
development 9a0ed5f3c), and ``requires_s3`` pins on the delivered tables plus
an independent raw-source oracle.  The pins are NOT index uniqueness -- the
served index was unique with all three defects present.
"""
from __future__ import annotations

import ast
import importlib.util
import re
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root

ROOT = countries_root() / 'Malawi'
WAVES = ['2010-11', '2013-14', '2016-17', '2019-20']


@pytest.fixture(scope='module')
def mw():
    """The Malawi country module, imported by path (it is not a package)."""
    path = ROOT / '_' / 'malawi.py'
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location('malawi_gh637_tail', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


# ---------------------------------------------------------------------------
# static: defect B on synthetic Module G / Module H frames
# ---------------------------------------------------------------------------

def _seed_source(rows):
    """rows: (hhid, plotkey, crop code, seed qty, seed unit code)."""
    return pd.DataFrame({'hhid': [r[0] for r in rows], 'plotkey': [r[1] for r in rows],
                         'code': [r[2] for r in rows], 'q': [r[3] for r in rows],
                         'unit': [r[4] for r in rows]})


def _purchase_source(rows):
    """rows: (hhid, crop code, purchased qty, value)."""
    return pd.DataFrame({'hhid': [r[0] for r in rows], 'code': [r[1] for r in rows],
                         'qa': [r[2] for r in rows], 'ua': [2] * len(rows),
                         'va': [r[3] for r in rows]})


def _plot_inputs(mw, seed_rows, purchase_rows):
    seed = mw._seed_block(_seed_source(seed_rows), hhid='hhid', plotkey='plotkey',
                          cropcode='code', qty='q', unit='unit', t='2010-11')
    sp = mw._seed_purchase_block(_purchase_source(purchase_rows), hhid='hhid',
                                 cropcode='code', qty_cols=['qa'], unit_cols=['ua'],
                                 value_cols=['va'])
    return mw.assemble_plot_inputs('2010-11', [seed], [sp])


class TestSeedPurchaseFanOut:
    """Maize LOCAL (code 1) and HYBRID (code 3) are both `crop == 'Maize'`."""

    def test_two_purchased_codes_do_not_duplicate_the_seed_rows(self, mw):
        out = _plot_inputs(mw, [('h1', 'R1', 1, 10.0, 2), ('h1', 'R1', 3, 4.0, 2)],
                           [('h1', 1, 5.0, 100.0), ('h1', 3, 2.0, 50.0)])
        assert len(out) == 1
        row = out.iloc[0]
        # development served 28.0: each seed row merged once per purchased code
        assert row['Quantity'] == 14.0
        # development served 5.0: 'first' kept code 1's purchase only
        assert row['Quantity_purchased'] == 7.0
        assert bool(row['Purchased']) is True

    def test_one_purchased_code_is_unchanged(self, mw):
        out = _plot_inputs(mw, [('h1', 'R1', 1, 10.0, 2), ('h1', 'R1', 3, 4.0, 2)],
                           [('h1', 3, 2.0, 50.0)])
        assert out['Quantity'].tolist() == [14.0]
        assert out['Quantity_purchased'].tolist() == [2.0]

    def test_purchase_is_still_attached_only_to_a_single_plot_crop(self, mw):
        out = _plot_inputs(mw, [('h1', 'R1', 1, 10.0, 2), ('h1', 'R2', 3, 4.0, 2)],
                           [('h1', 1, 5.0, 100.0), ('h1', 3, 2.0, 50.0)])
        assert sorted(out['Quantity'].tolist()) == [4.0, 10.0]
        assert out['Quantity_purchased'].isna().all()

    def test_a_purchase_with_no_value_is_still_not_a_purchase(self, mw):
        out = _plot_inputs(mw, [('h1', 'R1', 1, 10.0, 2)],
                           [('h1', 1, 5.0, 0.0), ('h1', 3, 2.0, np.nan),
                            ('h2', 1, 2.0, 50.0)])
        assert out['Quantity_purchased'].isna().all()
        assert out['Purchased'].isna().all()


# ---------------------------------------------------------------------------
# static: blank harvests on synthetic harvest pieces
# ---------------------------------------------------------------------------

def _harvest(rows):
    """rows: (i, plot, crop, code, u, condition, qty or None)."""
    n = len(rows)
    return pd.DataFrame({
        't': ['2010-11'] * n,
        'i': [r[0] for r in rows], 'plot_id': [r[1] for r in rows],
        'crop': [r[2] for r in rows],
        '_crop_code': pd.array([r[3] for r in rows], dtype='Int64'),
        'production_obs': pd.array([f'reported:G:{r[3]}' for r in rows], dtype='string'),
        'u': pd.array([r[4] for r in rows], dtype='string'),
        'condition': pd.array([r[5] for r in rows], dtype='string'),
        'crop_variety': pd.array([f'v{r[3]}' for r in rows], dtype='string'),
        'Quantity': pd.array([r[6] for r in rows], dtype='Float64'),
        'planting_month': pd.array([11] * n, dtype='Int64'),
        'harvest_month': pd.array([6] * n, dtype='Int64'),
        'intercropped': pd.array([False] * n, dtype='boolean'),
        'perennial': pd.array([False] * n, dtype='boolean'),
    })


KG, S, UNK = 'Kilogramme', 'shelled', 'unknown_condition'


class TestBlankHarvest:
    def test_consolidation_keeps_a_blank_blank(self, mw):
        out = mw._consolidate_harvest([_harvest([
            ('h1', 'R1', 'Maize', 1, KG, S, None),
            ('h1', 'R2', 'Maize', 1, KG, S, 0.0),
            ('h1', 'R3', 'Maize', 1, KG, S, None),
            ('h1', 'R3', 'Maize', 1, KG, S, 12.0)])]).set_index('plot_id')
        assert pd.isna(out.loc['R1', 'Quantity'])        # development: 0.0
        assert out.loc['R2', 'Quantity'] == 0.0           # a recorded zero stays
        assert out.loc['R3', 'Quantity'] == 12.0          # a blank adds nothing

    def test_assembled_table_serves_na_not_zero(self, mw):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            out = mw.assemble_crop_production('2010-11', [_harvest([
                ('h1', 'R1', 'Maize', 1, KG, S, None),
                ('h1', 'R2', 'Maize', 1, KG, S, 0.0)])], [])
        q = out.reset_index().set_index('plot_id')['Quantity']
        assert pd.isna(q['R1']) and q['R2'] == 0.0

    def test_two_native_codes_keep_distinct_blank_masks(self, mw):
        """GH637A now retains both codes, including a code's absent harvest."""
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            out = mw.assemble_crop_production('2010-11', [_harvest([
                ('h2', 'R1', 'Maize', 1, None, UNK, None),
                ('h2', 'R1', 'Maize', 3, None, UNK, None),
                ('h3', 'R1', 'Maize', 1, KG, S, None),
                ('h3', 'R1', 'Maize', 3, KG, S, 7.0)])], [])
        out = out.reset_index().set_index(['i', 'production_obs'])
        assert len(out) == 4
        assert out.loc['h2', 'Quantity'].isna().all()
        assert pd.isna(out.loc[('h3', 'reported:G:1'), 'Quantity'])
        assert out.loc[('h3', 'reported:G:3'), 'Quantity'] == 7.0


# ---------------------------------------------------------------------------
# static: the repeat-record rule and its wiring
# ---------------------------------------------------------------------------

class TestRepeatedRecords:
    def test_only_a_record_equal_in_every_column_is_dropped(self, mw):
        raw = pd.DataFrame({'case_id': ['a', 'a', 'a', 'b', 'b'],
                            'visit': [1, 1, 2, 1, 1],
                            'ag_g13a': [3.0, 3.0, 3.0, np.nan, np.nan],
                            'ag_g13b': [1, 1, 1, np.nan, np.nan]})
        out = mw.drop_repeated_records(raw)
        # row 1 repeats row 0; row 2 differs only in `visit` and is KEPT; row
        # 4 repeats row 3 including its blanks
        assert out.index.tolist() == [0, 2, 3]

    @pytest.mark.parametrize('script, frames', [
        ('crop_production.py', {'g', 'p', 'i_mod', 'q'}),
        ('plot_inputs.py', {'d', 'e', 'f', 'g', 'h'}),
    ])
    def test_2010_11_scripts_drop_repeats_from_every_module_they_read(self, script, frames):
        tree = ast.parse((ROOT / '2010-11' / '_' / script).read_text())
        read = {t.id for node in ast.walk(tree) if isinstance(node, ast.Assign)
                and isinstance(node.value, ast.Call)
                and getattr(node.value.func, 'id', None) == 'get_dataframe'
                for t in node.targets}
        assert read == frames
        deduped = set()
        for node in ast.walk(tree):
            if (isinstance(node, ast.Assign) and isinstance(node.value, ast.GeneratorExp)
                    and isinstance(node.value.elt, ast.Call)
                    and getattr(node.value.elt.func, 'id', None) == 'drop_repeated_records'):
                deduped |= {e.id for e in node.targets[0].elts}
                assert {e.id for e in node.value.generators[0].iter.elts} == deduped
        assert deduped == frames

    def test_the_derivation_inputs_replay_drops_them_too(self, mw):
        import inspect
        assert 'drop_repeated_records' in inspect.getsource(mw._crop_pieces)


# ---------------------------------------------------------------------------
# data-gated: pins on the delivered tables, and a raw-source oracle
# ---------------------------------------------------------------------------

#: Served crop_production.Quantity per wave.  NA was 0 / 0 / 0 / 0 before the
#: #637 tail.  Re-pinned 2026-11-03 (GH #1432, cold development 98c6069d2):
#: #1373 (0377b733b) keeps each native crop code on its own row, so a blank or
#: a zero is no longer absorbed by a sibling code of the same label.  NA
#: 2013-14 283 -> 284 (the two blank codes of one label noted on 2026-10-23);
#: zeros 2010-11 1,255 -> 1,258, 2019-20 3,343 -> 3,349; HARVEST_SUM unchanged.
#: GH #2161 (maintainer ruling 2026-12-21) decodes 2016-17 ag_p09a 999999 and 999
#: at the read: NA 200 -> 202, and 1,000,998 leaves HARVEST_SUM.
HARVEST_NA = {'2010-11': 32, '2013-14': 284, '2016-17': 202, '2019-20': 276}
HARVEST_ZERO = {'2010-11': 1258, '2013-14': 310, '2016-17': 3723, '2019-20': 3349}
#: 2010-11 fell by 67 = 42 (Module G repeats) + 25 (the Module P repeat).
#: GH #1457: + 1 kg-unit + 436 from sugar cane's Modules P rows, restored by 1039 -> 39.
HARVEST_SUM = {'2010-11': 970_089.8, '2013-14': 258_275.0,
               '2016-17': 870_060.4, '2019-20': 1_260_873.9}
#: Seed Quantity per wave.  At #637-tail time (2026-10-23) these were
#: 830,067.4 / 324,288.5 / 827,722.99 / 1,134,377.2; #1323 (GH #1298) serves
#: every G observation, recorded-but-unmapped crop codes included, so the
#: 2010-11 and 2019-20 values were already stale at development 3a33f2869.
#: Re-measured there, private cold build, 2026-11-03.
SEED_SUM = {'2010-11': 831_034.9, '2013-14': 324_288.5,
            '2016-17': 827_722.99, '2019-20': 1_129_794.05}  # GH #2161: ag_g04a 9,999 decoded
#: Quantity_purchased per wave.  3a33f2869 served 33,334.0 / 51,953.7 /
#: 74,366.0 / 94,731.8 (the #1298 single-observation attach; the 2026-10-23
#: pins were stale).  GH #1190 then bound the Cross_Sectional halves to the
#: purchase VALUE ag_h10 instead of the transport payment ag_h09 and stopped
#: adding free seed (ag_h38a): 2016-17 -> 233,479.0, 2019-20 -> 208,669.5;
#: and read 2010-11's cross-sectional block (ag_h05 = 1: ag_h07a gated by
#: ag_h10), which the driver had never read: 2010-11 -> 125,468.05.
# GH #1190: 3 served groups recorded in unlike units are no longer summed (-14, -11).
PURCHASED_SUM = {'2010-11': 125_454.05, '2013-14': 51_942.7,
                 '2016-17': 233_479.0, '2019-20': 208_669.5}
#: Quantity_received_as_gift per wave (GH #1190, private cold build).
GIFT_SUM = {'2010-11': 89_598.95, '2013-14': 53_489.0,
            '2016-17': 156_612.0, '2019-20': 133_481.9}  # GH #2161: ag_h38a -5 decoded

#: Exact repeat records per raw module (every column equal).
REPEATS_2010 = {'ag_mod_g.dta': 9, 'ag_mod_p.dta': 1, 'ag_mod_i.dta': 61,
                'ag_mod_q.dta': 15, 'ag_mod_h.dta': 45, 'ag_mod_d.dta': 0}
LATER_MODULES = {
    '2013-14': ['AG_MOD_G_13.dta', 'AG_MOD_P_13.dta', 'AG_MOD_I_13.dta',
                'AG_MOD_Q_13.dta', 'AG_MOD_H_13.dta'],
    '2016-17': [f'{h}/ag_mod_{m}{s}.dta' for h, s in (('Cross_Sectional', ''), ('Panel', '_16'))
                for m in 'gpiqh'],
    '2019-20': [f'{h}/ag_mod_{m}{s}.dta' for h, s in (('Cross_Sectional', ''), ('Panel', '_19'))
                for m in 'gpiqh'],
}


def _country_table(table):
    import lsms_library as ll
    try:
        return getattr(ll.Country('Malawi'), table)()
    except Exception as e:                          # pragma: no cover - no microdata
        pytest.skip(f'Malawi {table} not buildable here: {e}')


@pytest.fixture(scope='module')
def crop_production():
    # GH #1457: a sale's Farm-level row is not a harvest; these pin harvest rows.
    df = _country_table('crop_production')
    return df[df.index.get_level_values('plot_id') != 'Farm-level']


@pytest.fixture(scope='module')
def plot_inputs():
    return _country_table('plot_inputs')


#: GH #2161 (maintainer ruling 2026-12-21): codes the library decodes at the
#: read.  The oracle reads natively, so it masks them itself.
_DECODED_2161 = {
    '2016-17/Data/Cross_Sectional/ag_mod_h.dta': {'ag_h38a': [-5]},
    '2016-17/Data/Cross_Sectional/ag_mod_p.dta': {'ag_p09a': [999999, 999]},
    '2019-20/Data/Panel/ag_mod_g_19.dta': {'ag_g04a': [9999]},
}


def _raw(rel):
    import pyreadstat
    from lsms_library.data_access import get_data_file
    path = get_data_file(f'Malawi/{rel}')
    if path is None:                                 # pragma: no cover
        pytest.skip(f'{rel} not available')
    df, _ = pyreadstat.read_dta(str(path), apply_value_formats=False)
    for var, codes in _DECODED_2161.get(rel, {}).items():
        df[var] = df[var].mask(df[var].isin(codes))
    return df


def _restored_ihs5_harvest(index, wave):
    """The historical cohort admitted by #1810, not the named IHS6 slot."""
    match = ((wave == '2019-20') & (index.get_level_values('crop') == '49')
             & (index.get_level_values('production_obs') == 'reported:G:49'))
    return pd.array(match, dtype='boolean').fillna(False).to_numpy(dtype=bool)


def _ihs5_quantities_by_coordinate(q):
    # Both the raw cross-section and its served copy use the current cs-19-
    # household ID and garden/plot key. Keep repeated values rather than
    # summing again, so offsetting changes or a wrong-source row cannot pass.
    rows = q.rename('Quantity').reset_index()[['i', 'plot_id', 'Quantity']]
    rows = rows.astype({'i': 'string', 'plot_id': 'string'})
    assert rows['i'].str.startswith('cs-19-', na=False).all()
    return rows.sort_values(['i', 'plot_id', 'Quantity']).reset_index(drop=True)


def _without_purchase_rows(x):
    """The rows these pins and the oracle are about.  The purchases of Modules F and E are
    rows of their own since #2395 (tests/test_malawi_input_payments.py checks those)."""
    purchases = {'reported_F_purchase', 'reported_E_coupon_purchase'}
    assert purchases <= set(x['Carrier_role'].dropna())
    own = x[x['Carrier_role'].isin(purchases)]
    assert own['Quantity'].isna().all() and own['Quantity_received_as_gift'].isna().all()
    return x[~x['Carrier_role'].isin(purchases)]


@pytest.mark.requires_s3
class TestDelivered:
    @pytest.mark.parametrize('wave', WAVES)
    def test_blank_harvests_are_na_and_recorded_zeros_stay(self, crop_production, wave):
        q = crop_production.xs(wave, level='t')['Quantity']
        restored = _restored_ihs5_harvest(q.index, wave)
        assert int(restored.sum()) == (66 if wave == '2019-20' else 0)
        # All 66 report an amount. The raw-module oracle checks the values
        # and recorded zeros of the added cohort independently.
        assert q[restored].notna().all()
        # GH #2195: a positive harvest line with no crop code is served as `unknown_crop`
        # (positive by construction; test_gh2195_malawi_blank_crop_code.py derives them).
        unknown = np.asarray(q.index.get_level_values('crop') == 'unknown_crop', dtype=bool)
        assert (q[unknown] > 0).all()
        legacy = q[~restored & ~unknown]
        assert int(legacy.isna().sum()) == HARVEST_NA[wave]
        assert int((legacy == 0).sum()) == HARVEST_ZERO[wave]
        assert float(legacy.sum()) == pytest.approx(HARVEST_SUM[wave], abs=1e-6)

    @pytest.mark.parametrize('wave', WAVES)
    def test_seed_quantity_and_purchases(self, plot_inputs, wave):
        x = _without_purchase_rows(plot_inputs.xs(wave, level='t'))
        seed = x[x.index.get_level_values('input') == 'Seed']
        assert float(seed['Quantity'].sum()) == pytest.approx(SEED_SUM[wave], abs=1e-6)
        assert float(x['Quantity_purchased'].sum()) == pytest.approx(PURCHASED_SUM[wave], abs=1e-6)
        assert float(x['Quantity_received_as_gift'].sum()) == pytest.approx(GIFT_SUM[wave], abs=1e-6)
        # a purchase or a free receipt sits only on seed rows
        nonseed = x[x.index.get_level_values('input') != 'Seed']
        assert nonseed['Quantity_purchased'].isna().all()
        assert nonseed['Quantity_received_as_gift'].isna().all()


@pytest.mark.requires_s3
@pytest.mark.slow
class TestRawOracle:
    """An independent reader: pyreadstat on the L1 blobs, its own parse of the
    org tables, its own grouping -- none of the builder's functions."""

    def test_2010_11_ships_the_repeats_and_no_later_wave_does(self):
        base = '2010-11/Data/Full_Sample/Agriculture/'
        got = {f: int(_raw(base + f).duplicated().sum()) for f in REPEATS_2010}
        assert got == REPEATS_2010
        for wave, files in LATER_MODULES.items():
            for f in files:
                assert int(_raw(f'{wave}/Data/{f}').duplicated().sum()) == 0, (wave, f)

    @pytest.mark.parametrize('wave', WAVES)
    def test_seed_totals_from_raw_modules(self, plot_inputs, wave):
        """Purchases and free receipts against the raw H/G modules.

        The attach rule is GH #1298's: a household-crop H result lands on the
        single G observation of the same native crop code in the same source
        half, and only when that observation's plot is known; a second G
        observation of the code (even one with no plot) vetoes it.  Purchase =
        value-backed H quantity (GH #1190: Cross_Sectional ag_h07a gated by
        the VALUE ag_h10, never the transport payment ag_h09; Panel and the
        earlier waves ag_h16a/ag_h19 + ag_h26a/ag_h29).  Free seed (ag_h38a)
        is never a purchase; it is served on its own and is not summed
        across two unit codes.
        """
        from lsms_library.local_tools import format_id
        seed_q, purchases, gifts, counts = [], [], [], []
        for half in _HALVES[wave]:
            g = _raw(half['g'])
            h = _raw(half['h'])
            if wave == '2010-11':
                g, h = g[~g.duplicated()], h[~h.duplicated()]
            hk = half['h']
            gcode = pd.to_numeric(g[half['gcrop']], errors='coerce')
            plot = half['plot'](g, format_id)
            seed_q.append(pd.to_numeric(g['ag_g04a'], errors='coerce'))
            gk = pd.DataFrame({'i': half['hh'](g, format_id).astype(str), 'half': hk,
                               'code': gcode, 'known': plot.notna() & plot.astype(str).ne('')})
            gk = gk[gk['code'].notna()]
            counts.append(gk.groupby(['i', 'half', 'code']).agg(
                n=('known', 'size'), known=('known', 'all')))
            hcode = pd.to_numeric(h[half['hcrop']], errors='coerce')
            hi = half['hh'](h, format_id).astype(str)
            # One row per value-backed component, unit alongside (GH #1190).
            for q, v in zip(half['q'], half['v']):
                u = q[:-1] + 'b'
                purchases.append(pd.DataFrame({
                    'i': hi, 'half': hk, 'code': hcode,
                    'qp': pd.to_numeric(h[q], errors='coerce').where(
                        pd.to_numeric(h[v], errors='coerce').fillna(0) != 0),
                    'up': pd.to_numeric(h[u], errors='coerce').fillna(-1)}))
            gifts.append(pd.DataFrame({'i': hi, 'half': hk, 'code': hcode,
                                       'qg': pd.to_numeric(h['ag_h38a'], errors='coerce'),
                                       'ug': pd.to_numeric(h['ag_h38b'], errors='coerce').fillna(-1)}))
        C = pd.concat(counts)
        eligible = C[(C['n'] == 1) & C['known']].index
        key = ['i', 'half', 'code']
        P = pd.concat(purchases).dropna(subset=['code', 'qp'])
        # Components in unlike units are refused; a recorded 0 cannot disagree.
        speaks = P[P['qp'].ne(0)].groupby(key)['up'].nunique()
        refused = speaks[speaks.gt(1)].index
        P = P.groupby(key)['qp'].sum(min_count=1)
        P = P[~P.index.isin(refused)]
        G = pd.concat(gifts).dropna(subset=['code', 'qg'])
        one_unit = G.groupby(key)['ug'].transform('nunique').eq(1)
        G = G[one_unit].groupby(key)['qg'].sum()
        refused = refused[refused.isin(eligible)]
        P, G = P[P.index.isin(eligible)], G[G.index.isin(eligible)]
        x = _without_purchase_rows(plot_inputs.xs(wave, level='t'))
        seed = x[x.index.get_level_values('input') == 'Seed']
        # seed planted: every G observation's own amount (all-NA ones are
        # dropped at finalization, which cannot move a sum)
        assert float(seed['Quantity'].sum()) == pytest.approx(
            float(pd.concat(seed_q).sum()), abs=1e-6)
        assert int(seed['Quantity_purchased'].notna().sum()) == len(P)
        assert float(seed['Quantity_purchased'].sum()) == pytest.approx(float(P.sum()), abs=1e-6)
        # Purchased also marks a refused group: it did buy, only the sum is refused.
        assert int(seed['Purchased'].fillna(False).astype(bool).sum()) == len(P) + len(refused)
        assert int(seed['Quantity_received_as_gift'].notna().sum()) == len(G)
        assert float(seed['Quantity_received_as_gift'].sum()) == pytest.approx(float(G.sum()), abs=1e-6)

    @pytest.mark.parametrize('wave', WAVES)
    def test_harvest_blanks_from_raw_modules(self, crop_production, wave):
        from lsms_library.local_tools import format_id, source_fingerprint
        crop, unit, cond = (_org_codes(t) for t in
                            ('harmonize_crop', 'harmonize_crop_unit', 'harmonize_crop_condition'))
        parts = []
        for half in _HALVES[wave]:
            for mod, perennial in (('g', False), ('p', True)):
                df = _raw(half[mod])
                if wave == '2010-11':
                    df = df[~df.duplicated()]
                col = half['gcrop'] if mod == 'g' else (
                    half.get('pcrop') or ('ag_p0c' if 'ag_p0c' in df.columns else 'crop_code'))
                native = pd.to_numeric(df[col], errors='coerce')
                code = native
                if perennial:
                    code = (code + 1000).replace({1100: 1001, 1021: 1018, 1039: 39})
                c = (pd.to_numeric(df['ag_g13c'], errors='coerce').map(cond).fillna(UNK)
                     if mod == 'g' else pd.Series(UNK, index=df.index))
                u = pd.to_numeric(df['ag_g13b' if mod == 'g' else 'ag_p09b'], errors='coerce').map(unit)
                label = code.map(crop)
                qty = pd.to_numeric(df['ag_g13a' if mod == 'g' else 'ag_p09a'], errors='coerce')
                # GH #2195: a positive line with no crop code is `unknown_crop`, its
                # production_obs naming the file and the row as read.
                no_code = native.isna() & qty.gt(0)
                obs = f'reported:{mod.upper()}:' + native.astype('Int64').astype('string')
                if no_code.any():
                    ref = source_fingerprint((countries_root() / 'Malawi' / half[mod]).resolve())
                    rows = pd.Series(df.index, index=df.index).astype('string')
                    obs = obs.mask(no_code, 'missing-id:row:' + ref + ':' + rows)
                    label = label.mask(no_code, 'unknown_crop')
                # Only the IHS5 cross-sectional G source admits unnamed
                # native 49. It is not a general crop-label mapping.
                if (wave == '2019-20' and mod == 'g'
                        and half['g'].startswith('2019-20/Data/Cross_Sectional/')):
                    label = label.mask(native.eq(49) & label.isna(), '49')
                parts.append(pd.DataFrame({
                    'i': half['hh'](df, format_id),
                    'plot_id': half['plot' if mod == 'g' else 'pplot'](df, format_id),
                    'crop': label, 'u': u.fillna('<NA>'), 'condition': c,
                    # The module and its code before the perennial offset (#1373).
                    'production_obs': obs,
                    'Quantity': qty}))
        R = pd.concat(parts, ignore_index=True)
        R = R[R['crop'].notna()]
        R['plot_id'] = R['plot_id'].fillna('<NA>')
        exp = R.groupby(['i', 'plot_id', 'crop', 'u', 'condition', 'production_obs'])[
            'Quantity'].sum(min_count=1)
        q = crop_production.xs(wave, level='t')['Quantity']
        assert len(exp) == len(q)
        raw49 = _restored_ihs5_harvest(exp.index, wave)
        served49 = _restored_ihs5_harvest(q.index, wave)
        assert int(raw49.sum()) == int(served49.sum()) == (66 if wave == '2019-20' else 0)
        raw_legacy, served_legacy = exp[~raw49], q[~served49]
        assert raw_legacy.isna().sum() == served_legacy.isna().sum() == HARVEST_NA[wave]
        assert (raw_legacy == 0).sum() == (served_legacy == 0).sum() == HARVEST_ZERO[wave]
        assert exp[raw49].notna().all() and q[served49].notna().all()
        assert (exp[raw49] == 0).sum() == (q[served49] == 0).sum()
        assert float(exp[raw49].sum()) == pytest.approx(float(q[served49].sum()), abs=1e-6)
        if wave == '2019-20':
            pd.testing.assert_frame_equal(
                _ihs5_quantities_by_coordinate(exp[raw49]),
                _ihs5_quantities_by_coordinate(q[served49]),
                check_dtype=False, check_exact=False, rtol=0, atol=1e-6)
        assert float(exp.sum()) == pytest.approx(float(q.sum()), abs=1e-6)
        # Each native code keeps its own harvest: nothing moves between codes
        # that share a preferred label.  (Keyed on the code, not on `i`: the
        # served `i` has been through id_walk and the raw one has not.)
        by_code = exp.groupby(level='production_obs').sum()
        served = q.groupby(level='production_obs').sum()
        pd.testing.assert_series_equal(by_code.sort_index(), served.sort_index().astype(float),
                                       check_names=False, check_index_type=False, atol=1e-6)


def _org_codes(name):
    """Code -> Preferred Label, parsed from the org file without the library."""
    lines = (ROOT / '_' / 'categorical_mapping.org').read_text().splitlines()
    start = next(k for k, l in enumerate(lines) if l.strip().lower() == f'#+name: {name}')
    out = {}
    for line in lines[start + 2:]:
        if not line.strip().startswith('|'):
            break
        if re.match(r'^\|[-+]+\|?$', line.strip()):
            continue
        code, label = [c.strip() for c in line.strip().strip('|').split('|')][:2]
        out[float(code)] = label or None
    return out


def _fid(col):
    return lambda df, fid: df[col].apply(fid)


def _garden(df, fid):
    return df['gardenid'].apply(fid) + '_' + df['plotid'].apply(fid)


_HALVES = {
    '2010-11': [dict(g='2010-11/Data/Full_Sample/Agriculture/ag_mod_g.dta',
                     p='2010-11/Data/Full_Sample/Agriculture/ag_mod_p.dta',
                     h='2010-11/Data/Full_Sample/Agriculture/ag_mod_h.dta',
                     hh=_fid('case_id'), plot=_fid('ag_g0b'), pplot=_fid('ag_p0b'),
                     gcrop='ag_g0d', pcrop='ag_p0d', hcrop='ag_h0b',
                     # one file, two disjoint blocks split by ag_h05 (#1190)
                     q=['ag_h07a', 'ag_h16a', 'ag_h26a'],
                     v=['ag_h10', 'ag_h19', 'ag_h29'])],
    '2013-14': [dict(g='2013-14/Data/AG_MOD_G_13.dta', p='2013-14/Data/AG_MOD_P_13.dta',
                     h='2013-14/Data/AG_MOD_H_13.dta',
                     hh=_fid('y2_hhid'), plot=_fid('ag_g00'), pplot=_fid('ag_p00'),
                     gcrop='ag_g0b', pcrop='ag_p0c', hcrop='ag_h0c',
                     q=['ag_h16a', 'ag_h26a'], v=['ag_h19', 'ag_h29'])],
    '2016-17': [dict(g='2016-17/Data/Cross_Sectional/ag_mod_g.dta',
                     p='2016-17/Data/Cross_Sectional/ag_mod_p.dta',
                     h='2016-17/Data/Cross_Sectional/ag_mod_h.dta',
                     hh=lambda df, fid: 'cs-17-' + df['case_id'].apply(fid),
                     plot=_garden, pplot=_garden, gcrop='crop_code', hcrop='crop_code',
                     q=['ag_h07a'], v=['ag_h10']),
                dict(g='2016-17/Data/Panel/ag_mod_g_16.dta', p='2016-17/Data/Panel/ag_mod_p_16.dta',
                     h='2016-17/Data/Panel/ag_mod_h_16.dta',
                     hh=_fid('y3_hhid'), plot=_garden, pplot=_garden,
                     gcrop='crop_code', hcrop='crop_code',
                     q=['ag_h16a', 'ag_h26a'], v=['ag_h19', 'ag_h29'])],
    '2019-20': [dict(g='2019-20/Data/Cross_Sectional/ag_mod_g.dta',
                     p='2019-20/Data/Cross_Sectional/ag_mod_p.dta',
                     h='2019-20/Data/Cross_Sectional/ag_mod_h.dta',
                     hh=lambda df, fid: 'cs-19-' + df['case_id'].apply(fid),
                     plot=_garden, pplot=_garden,
                     gcrop='crop_code', hcrop='crop_code',
                     q=['ag_h07a'], v=['ag_h10']),
                dict(g='2019-20/Data/Panel/ag_mod_g_19.dta', p='2019-20/Data/Panel/ag_mod_p_19.dta',
                     h='2019-20/Data/Panel/ag_mod_h_19.dta',
                     hh=_fid('y4_hhid'), plot=_garden, pplot=_garden,
                     gcrop='crop_code', hcrop='crop_code',
                     q=['ag_h16a', 'ag_h26a'], v=['ag_h19', 'ag_h29'])],
}
