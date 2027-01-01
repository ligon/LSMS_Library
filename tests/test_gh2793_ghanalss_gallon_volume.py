"""GH #2793: a GhanaLSS ``Gallon`` of a liquid is a stated volume.

Ruling (@ligon, 2026-12-31).  No ``Gallon`` is ever purchased in GhanaLSS, so
its kilograms came from own-production rows alone: 0.676 kg per gallon, set
by home-produced alcohol valued below a litre of the same item.

The volume is stated in the served label, ``Gallon (4.54609 litres)``, which
the library reads as it reads a litre: 1 kg per litre in the default kilogram
mode, no kilograms under ``volume_as_mass=False``, litres in ``units='iu'``.
No weight is declared (``u_kg`` has no gallon), so the crop and input tables
do not move, and only liquid items are relabelled.  Which gallon is
PROVISIONAL: see ``GhanaLSS/_/CONTENTS.org``, "A Gallon is a stated volume".

Offline tests use a synthetic frame.  Held-data tests (``requires_s3``) pin
the served rows.
"""
from __future__ import annotations

import importlib
import importlib.util

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _food_iu
from lsms_library.paths import countries_root
from lsms_library.transformations import (
    food_kg_factors,
    food_quantities_from_acquired,
    sold_kg_factors,
)

IMPERIAL_GALLON_L = 4.54609
LABEL = 'Gallon (4.54609 litres)'
KEY = 'GhanaLSS::food_acquired::gallon-stated-litres'
DERIVATIONS = importlib.import_module('lsms_library.derivations')
LIQUIDS_SERVED = ('Other Alcoholic Beverages', 'Oil (palm)', 'Milk (fresh)',
                  'Other Beverages', 'Other Oils')
SOLIDS_SERVED = ('Egg', 'Coconut (fresh)', 'Palm Nut', 'Other Oil Seeds',
                 'Shea Butter')


def _load(name, alias):
    path = countries_root() / 'GhanaLSS' / '_' / name
    spec = importlib.util.spec_from_file_location(alias, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope='module')
def gh():
    return _load('ghanalss.py', 'gh2793_gallon_ghanalss')


def _frame() -> pd.DataFrame:
    """Own production by the gallon, priced below a litre, as in the data.

    Twelve households value a gallon of ``Other Alcoholic Beverages`` at 2.0
    and a litre of it at 3.0 (so the price ratio gives about 0.67 kg), and
    palm oil at 10 a gallon against 2 a litre.  One reports eggs by the
    gallon.  Nothing on ``Gallon`` is purchased.
    """
    rows = []
    for k in range(1, 13):
        hh = f'H{k:02d}'
        rows.append(('2012-13', hh, 'Other Alcoholic Beverages', 'Gallon', 'produced', 1, 2.0, 4.0, 2.0))
        rows.append(('2012-13', hh, 'Other Alcoholic Beverages', 'Liter', 'produced', 1, 1.0, 3.0, 3.0))
        rows.append(('2012-13', hh, 'Oil (palm)', 'Gallon', 'produced', 1, 1.0, 10.0, 10.0))
        rows.append(('2012-13', hh, 'Oil (palm)', 'Liter', 'produced', 1, 1.0, 2.0, 2.0))
    rows.append(('2012-13', 'H01', 'Egg', 'Gallon', 'produced', 1, 30.0, 750.0, 25.0))
    rows.append(('2012-13', 'H01', 'Milk (fresh)', 'Value', 'purchased', 1, 5.0, 5.0, np.nan))
    return pd.DataFrame(
        rows,
        columns=['t', 'i', 'j', 'u', 's', 'visit', 'Quantity', 'Expenditure', 'Price'],
    ).set_index(['t', 'i', 'j', 'u', 's', 'visit'])


def _u(df):
    return df.index.get_level_values('u').astype(str)


def _j(df):
    return df.index.get_level_values('j').astype(str)


# ------------------------------------------------------------------ offline

def test_the_label_states_the_imperial_gallon(gh):
    assert gh.GALLON_LITRES == pytest.approx(IMPERIAL_GALLON_L, abs=1e-9)
    assert gh.GALLON_OF_LIQUID == LABEL
    assert _food_iu.explicit_unit(LABEL) == ('L', pytest.approx(IMPERIAL_GALLON_L))
    assert _food_iu.explicit_unit('Gallon') is None


def test_liquids_are_listed_and_solids_are_not(gh):
    assert set(LIQUIDS_SERVED) <= set(gh.LIQUID_ITEMS)
    assert not set(SOLIDS_SERVED) & set(gh.LIQUID_ITEMS)
    assert len(set(gh.LIQUID_ITEMS)) == len(gh.LIQUID_ITEMS)


def test_relabel_is_pure_and_only_for_liquids(gh):
    fa = _frame()
    out = gh.gallon_of_liquid_states_litres(fa, '2012-13')
    assert len(out) == len(fa)
    assert out.index.is_unique
    assert np.array_equal(out[list(fa.columns)].to_numpy(dtype=float),
                          fa.to_numpy(dtype=float), equal_nan=True)
    moved = _u(out) != _u(fa)
    assert int(moved.sum()) == 24
    assert set(_u(out)[moved]) == {LABEL}
    assert set(_j(out)[moved]) == {'Other Alcoholic Beverages', 'Oil (palm)'}
    egg = out[_j(out) == 'Egg']
    assert list(_u(egg)) == ['Gallon']
    assert list(_u(fa[_u(fa) == 'Liter'])) == list(_u(out[_u(out) == 'Liter']))


def test_the_relabelled_rows_carry_the_registry_key(gh):
    """The size is the library's, not the survey's: it is disclosed per row."""
    fa = _frame()
    plain = gh.gallon_of_liquid_states_litres(fa, '2012-13')
    liquid = _u(plain) == LABEL
    assert list(plain.columns) == list(fa.columns) + ['Derivation']
    assert plain['Derivation'].dtype == 'string'
    assert set(plain.loc[liquid, 'Derivation']) == {KEY}
    assert plain.loc[~liquid, 'Derivation'].isna().all()
    farmgate = 'GhanaLSS::food_acquired::8h-farmgate'
    fa['Derivation'] = pd.Series(farmgate, index=fa.index, dtype='string')
    fa.loc[_j(fa) == 'Egg', 'Derivation'] = pd.NA
    joined = gh.gallon_of_liquid_states_litres(fa, '2012-13')
    assert set(joined.loc[liquid, 'Derivation']) == {f'{farmgate}+{KEY}'}
    assert joined.loc[~liquid, 'Derivation'].equals(fa.loc[~liquid, 'Derivation'])
    summary = DERIVATIONS.summary_for_frame(joined, 'GhanaLSS', 'food_acquired')
    assert summary[KEY]['rows'] == 24
    assert summary[farmgate]['rows'] == int(fa['Derivation'].notna().sum())


def test_the_registry_entry_says_what_is_evidence_and_what_is_choice(gh):
    rec = DERIVATIONS.derivation_records('GhanaLSS')[KEY]
    assert gh.GALLON_DERIVATION == KEY
    assert rec.waves == list(gh.GALLON_WAVES)
    assert rec.rows == {'u': LABEL}
    assert rec.columns == ['u']          # an index level; never Expenditure
    assert rec.resolve('function') is not None and rec.resolve('inputs') is not None
    bases = [a['basis'] for a in rec.assumptions]
    assert bases == ['derived-from-data', 'modelling-choice', 'modelling-choice']
    assert '4.5 litres' in rec.assumptions[0]['text']
    assert '4.54609' not in rec.assumptions[0]['text']
    assert all(x in rec.assumptions[2]['evidence'] for x in ('3.67', '10.0', '7.5'))


def test_a_solid_by_the_gallon_is_declared_no_kg(gh):
    """The rows left on ``Gallon``: native unit, no weight (ruling 2026-12-31)."""
    cells = ll.Country('GhanaLSS')._no_kg_factor_cells()
    assert {(j, 'Gallon') for j in SOLIDS_SERVED} <= set(cells)
    assert not {j for j, u in cells if u == 'Gallon'} & set(gh.LIQUID_ITEMS)
    assert not any(u == LABEL for _, u in cells)
    fa = gh.gallon_of_liquid_states_litres(_frame(), '2012-13')
    # A household whose only gallon price is shea butter over its own
    # poultry: without the declaration the ladder mints a gallon from it.
    extra = []
    for k in range(1, 8):
        extra.append(('2012-13', f'S{k}', 'Shea Butter', 'Gallon', 'produced', 1, 1.0, 50.0, 50.0))
        extra.append(('2012-13', f'S{k}', 'Shea Butter', 'Kilogram', 'produced', 1, 1.0, 1250.0, 1250.0))
    extra = pd.DataFrame(extra, columns=fa.index.names + ['Quantity', 'Expenditure', 'Price']
                         ).set_index(fa.index.names)
    fa = pd.concat([fa.drop(columns='Derivation'), extra])
    solid = (_u(fa) == 'Gallon')
    free = food_kg_factors(fa)[solid]
    assert free['kg_per_unit'].notna().any()
    kgf = food_kg_factors(fa, no_kg=cells)
    assert set(kgf[solid]['KgFactorSource'].astype(str)) == {'none'}
    assert kgf[solid]['kg_per_unit'].isna().all()
    assert kgf[_u(fa) == LABEL]['KgFactorSource'].astype(str).eq('metric').all()


def _union_before_2793(values, levels, out_index):
    """``union_keys_by_group`` as the build path has it (unchanged)."""
    return DERIVATIONS.union_keys_by_group(values, levels, out_index)


@pytest.mark.parametrize('composites', [False, True])
def test_the_read_path_union_equals_the_build_path_union(composites):
    """Joined keys must not cost a Python call per group in ``Feature``.

    ``union_keys_by_group_read`` gives what ``union_keys_by_group`` gives,
    value for value, on frames with and without a joined key, a missing
    index key, repeated keys, either string dtype and any level order.
    """
    rng = np.random.default_rng(2793)
    keys = ['C::t::a', 'C::t::b', 'C::t::c', 'C::t::d']
    for trial in range(120):
        n = int(rng.integers(1, 60))
        idx = pd.MultiIndex.from_arrays(
            [rng.integers(0, 4, n).astype(str), rng.integers(0, 5, n).astype(str),
             rng.integers(0, 3, n)], names=['t', 'i', 'visit'])
        vals = []
        for _ in range(n):
            r = rng.random()
            if r < 0.4:
                vals.append(None)
            elif r < 0.8 or not composites:
                vals.append(keys[int(rng.integers(0, len(keys)))])
            else:
                vals.append('+'.join(rng.choice(keys, int(rng.integers(2, 4)))))
        s = pd.Series(vals, index=idx, dtype=['object', 'string'][trial % 2])
        if trial % 5 == 0:
            frame = idx.to_frame(index=False)
            frame.loc[frame.index[:2], 'i'] = None
            s.index = pd.MultiIndex.from_frame(frame)
        levels = [['t', 'i'], ['i', 't'], ['t']][trial % 3]
        out_index = s.index.droplevel(
            [lvl for lvl in s.index.names if lvl not in levels]).unique()
        if levels == ['i', 't']:
            out_index = out_index.reorder_levels(levels)
        if len(levels) == 1:
            out_index = pd.Index(out_index, name=levels[0])
        want = _union_before_2793(s, levels, out_index)
        got = DERIVATIONS.union_keys_by_group_read(s, levels, out_index)
        assert got.index.equals(want.index)
        assert got.dtype == want.dtype == object
        for a, b in zip(got.to_numpy(), want.to_numpy()):
            assert (a is pd.NA and b is pd.NA) or (type(a) is type(b) and a == b), (trial, a, b)


def test_a_joined_key_does_not_slow_the_feature_collapse():
    """100,000 groups, one joined value: well under the per-group Python path."""
    import time
    from lsms_library import feature

    n = 100_000
    idx = pd.MultiIndex.from_arrays(
        [np.repeat(np.arange(n), 2).astype(str), np.tile([1, 2], n)], names=['i', 'visit'])
    s = pd.Series('C::t::a', index=idx, dtype='string')
    s.iloc[0] = 'C::t::a+C::t::b'
    out_index = pd.Index(np.arange(n).astype(str), name='i')
    # Best of three: on a loaded shared runner one timing can be several times
    # its usual value (GitHub shards 1 and 4 of #2861 failed the old single
    # timing against slow / 3).
    fast = float('inf')
    for _ in range(3):
        start = time.perf_counter()
        got = DERIVATIONS.union_keys_by_group_read(s, ['i'], out_index)
        fast = min(fast, time.perf_counter() - start)
    assert got.iloc[0] == 'C::t::a+C::t::b' and (got.iloc[1:] == 'C::t::a').all()
    start = time.perf_counter()
    want = DERIVATIONS.union_keys_by_group(s, ['i'], out_index)
    slow = time.perf_counter() - start
    assert got.equals(want)
    assert fast < slow, (fast, slow)
    # Feature's collapse is the caller; the build-time collapse keeps its own.
    import inspect
    assert 'union_keys_by_group_read' in inspect.getsource(feature._collapse_duplicate_index)


def test_relabel_refuses_a_collision(gh):
    fa = _frame()
    twin = fa[(_u(fa) == 'Gallon') & (_j(fa) == 'Oil (palm)')].iloc[:1]
    twin = twin.rename(index={'Gallon': LABEL}, level='u')
    with pytest.raises(AssertionError, match='Trap 9'):
        gh.gallon_of_liquid_states_litres(pd.concat([fa, twin]), '2012-13')


def test_without_the_label_the_frame_infers_a_light_gallon():
    """The control: the synthetic frame reproduces the artefact."""
    kgf = food_kg_factors(_frame())
    drink = kgf[(_u(kgf) == 'Gallon') & (_j(kgf) == 'Other Alcoholic Beverages')]
    assert not drink['KgFactorSource'].astype(str).eq('metric').any()
    assert drink['kg_per_unit'].dropna().lt(1.0).all()


def test_a_liquid_gallon_is_treated_as_a_litre_in_every_mode(gh):
    fa = gh.gallon_of_liquid_states_litres(_frame(), '2012-13')
    # Default: a litre is a kilogram.
    kgf = food_kg_factors(fa)
    g = kgf[_u(kgf) == LABEL]
    assert len(g) == 24
    assert g['KgFactorSource'].astype(str).eq('metric').all()
    assert np.allclose(g['kg_per_unit'], IMPERIAL_GALLON_L)
    assert np.allclose(kgf[_u(kgf) == 'Liter']['kg_per_unit'], 1.0)
    # volume_as_mass=False: neither a litre nor a gallon is a stated weight.
    off = food_kg_factors(fa, volume_as_mass=False)
    for label in (LABEL, 'Liter'):
        rows = off[_u(off) == label]
        assert not rows['KgFactorSource'].astype(str).eq('metric').any(), label
    # iu: litres, exact, with or without economic equivalents.
    for allow in (True, False):
        iu = _food_iu.annotate_food(fa, allow_inferred=allow)
        for label, scale in ((LABEL, IMPERIAL_GALLON_L), ('Liter', 1.0)):
            rows = iu[_u(iu) == label]
            assert set(rows['iu']) == {'L'}, (allow, label)
            assert set(rows['iu_source']) == {'exact'}, (allow, label)
            assert np.allclose(rows['Quantity_iu'], rows['Quantity'] * scale)


def test_a_solid_by_the_gallon_gets_no_stated_weight(gh):
    fa = gh.gallon_of_liquid_states_litres(_frame(), '2012-13')
    kgf = food_kg_factors(fa)
    egg = kgf[_j(kgf) == 'Egg']
    assert not egg['KgFactorSource'].astype(str).eq('metric').any()
    iu = _food_iu.annotate_food(fa, allow_inferred=False)
    assert set(iu[_j(iu) == 'Egg']['iu'].dropna()) == set()


def test_no_weight_is_declared_for_a_gallon_anywhere():
    """No ``u_kg`` gallon: the crop and input ladders read that table."""
    root = countries_root()
    names = sorted(p.name for p in root.iterdir()
                   if (p / '_' / 'data_scheme.yml').exists())
    assert 'GhanaLSS' in names and len(names) > 30
    with_gallon = [n for n in names
                   if any('gal' in str(k).lower()
                          for k in ll.Country(n)._unit_kg_factors())]
    assert with_gallon == []


def test_crop_sales_by_the_gallon_get_no_weight():
    cp = pd.DataFrame(
        {'Quantity': [np.nan], 'Quantity_sold': [150.0], 'Unit_sold': ['Gallon']},
        index=pd.MultiIndex.from_tuples(
            [('1987-88', 'H1', 'Farm-level', 'Cocoa')],
            names=['t', 'i', 'plot_id', 'j']))
    cp.attrs['unit_kg'] = {'GhanaLSS': ll.Country('GhanaLSS')._unit_kg_factors()}
    out = sold_kg_factors(cp)
    assert out['kg_per_sold_unit'].isna().all()


def test_nutrition_passes_the_declared_weights_and_reads_the_label(gh):
    """``nutrition.py`` calls the transform itself."""
    mod = _load('nutrition.py', 'gh2793_gallon_nutrition')
    fa = gh.gallon_of_liquid_states_litres(_frame(), '2012-13')
    q = mod._quantities_from_acquired(fa)
    drink = q.xs('Other Alcoholic Beverages', level='j')
    assert np.allclose(drink, 2 * IMPERIAL_GALLON_L + 1.0)   # 2 gallons, 1 litre
    seen = {}

    def fake(fa, *, no_kg=(), unit_kg=None):
        seen.update(unit_kg=unit_kg, no_kg=no_kg)
        return pd.Series(dtype=float)

    class Fake:
        def food_acquired(self):
            return fa

        def _no_kg_factor_cells(self):
            return (('Egg', 'Single'),)

        def _unit_kg_factors(self):
            return {'quintal': 100.0}

    import pytest as _pt
    mp = _pt.MonkeyPatch()
    try:
        mp.setattr(mod, '_quantities_from_acquired', fake)
        mp.setattr(ll, 'Country', lambda name: Fake())
        mod._quantities(None)
    finally:
        mp.undo()
    assert seen == {'unit_kg': {'quintal': 100.0}, 'no_kg': (('Egg', 'Single'),)}


def test_the_diagnostic_replica_reads_the_same_weights_as_the_country(gh):
    from lsms_library import _ghanalss_8h_screener_audit as audit
    assert audit._load_unit_kg() == ll.Country('GhanaLSS')._unit_kg_factors()
    assert audit.GALLON == gh.GALLON
    assert audit.GALLON_OF_LIQUID == gh.GALLON_OF_LIQUID
    assert tuple(audit.LIQUID_ITEMS) == tuple(gh.LIQUID_ITEMS)


# ---------------------------------------------------------------- held data

@pytest.fixture(scope='module')
def served():
    ghana = ll.Country('GhanaLSS')
    fa = ghana.food_acquired()
    kgf = food_kg_factors(fa, unit_kg=ghana._unit_kg_factors(),
                          no_kg=ghana._no_kg_factor_cells())
    return ghana, fa, kgf


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_gallon_labels_items_and_source(served):
    _, fa, _ = served
    u = pd.Series(_u(fa))
    assert sorted(set(u[u.str.contains('gal', case=False)])) == ['Gallon', LABEL]
    liquid = (u == LABEL).to_numpy()
    solid = (u == 'Gallon').to_numpy()
    assert int(liquid.sum()) == 1050 and int(solid.sum()) == 57
    assert set(_j(fa)[liquid]) == set(LIQUIDS_SERVED)
    assert set(_j(fa)[solid]) == set(SOLIDS_SERVED)
    assert set(fa.index.get_level_values('s')[liquid | solid]) == {'produced'}
    assert fa[liquid].groupby(level='t').size().to_dict() == {
        '1991-92': 160, '1998-99': 354, '2005-06': 81, '2012-13': 455}
    assert float(fa.loc[liquid, 'Quantity'].sum()) == pytest.approx(2019.82, abs=0.01)
    assert float(fa.loc[solid, 'Quantity'].sum()) == pytest.approx(82.5, abs=0.01)


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_liquid_gallons_are_litres(served):
    ghana, fa, kgf = served
    liquid = _u(fa) == LABEL
    rows = kgf[liquid]
    assert rows['KgFactorSource'].astype(str).eq('metric').all()
    assert np.allclose(rows['kg_per_unit'], IMPERIAL_GALLON_L)
    kg = float((fa.loc[liquid, 'Quantity'] * rows['kg_per_unit']).sum())
    assert kg == pytest.approx(2019.82 * IMPERIAL_GALLON_L, abs=0.05)
    off = food_kg_factors(fa, volume_as_mass=False,
                          unit_kg=ghana._unit_kg_factors(),
                          no_kg=ghana._no_kg_factor_cells())
    for label in (LABEL, 'Liter'):
        assert not off[_u(fa) == label]['KgFactorSource'].astype(str).eq('metric').any()
    iu = ghana.food_quantities(units='iu', allow_inferred=False)
    g = iu[_u(iu) == 'L']
    assert 'kg' not in set(_u(iu[_j(iu) == 'Other Alcoholic Beverages']))
    assert len(g) > 0


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_solid_gallons_are_served_native_with_no_weight(served):
    ghana, fa, kgf = served
    solid = _u(fa) == 'Gallon'
    # Every bare Gallon row sits in a declared cell, so a new solid item
    # cannot quietly get the 0.040 kg one household's row would give it.
    cells = set(ghana._no_kg_factor_cells())
    assert {(j, 'Gallon') for j in set(_j(fa)[solid])} <= cells
    assert set(kgf[solid]['KgFactorSource'].astype(str)) == {'none'}
    assert kgf[solid]['kg_per_unit'].isna().all()
    fq = ghana.food_quantities(units='kgs')
    native = fq[_u(fq) == 'Gallon']
    assert float(native['Quantity'].sum()) == pytest.approx(82.5, abs=0.01)


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_rows_carry_the_key_and_the_inputs_join(served):
    ghana, fa, _ = served
    liquid = _u(fa) == LABEL
    keys = fa['Derivation'].astype('string').str.split('+', regex=False)
    has = keys.map(lambda ks: isinstance(ks, list) and KEY in ks).to_numpy()
    assert np.array_equal(has, liquid)
    farmgate = keys.map(lambda ks: isinstance(ks, list)
                        and 'GhanaLSS::food_acquired::8h-farmgate' in ks).to_numpy()
    assert int((has & farmgate).sum()) == 890 and int((has & ~farmgate).sum()) == 160
    assert fa.attrs['derivations']['GhanaLSS'][KEY]['rows'] == 1050
    raw = ghana.derivation_inputs(KEY)
    assert len(raw) == 1050 and set(_u(raw)) == {'Gallon'}
    back = raw.rename(index={'Gallon': LABEL}, level='u')
    got = fa[liquid].reindex(back.index)
    for col in ('Quantity', 'Expenditure', 'Price'):
        assert np.allclose(got[col].astype(float), back[col].astype(float), equal_nan=True)
    assert not raw['Derivation'].astype('string').str.contains('gallon', na=False).any()


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_crop_side_has_no_gallon_weight(served):
    ghana, _, _ = served
    cp = ghana.crop_production()
    assert 'gallon' not in cp.attrs['unit_kg']['GhanaLSS']
    sold = sold_kg_factors(cp)
    gallon = (cp['Unit_sold'].astype(str) == 'Gallon').to_numpy()
    assert int(gallon.sum()) == 7
    assert sold['kg_per_sold_unit'].to_numpy()[gallon].tolist() != [IMPERIAL_GALLON_L] * 7
    assert np.isnan(sold['kg_per_sold_unit'].to_numpy(dtype=float)[gallon]).all()
