"""GH #1072: ``GhanaLSS/_/nutrition.py`` honors ``_/no_kg_factor.yml``.

``GhanaLSS/_/nutrition.py::_quantities`` cannot call
``Country('GhanaLSS').food_quantities()`` directly because ``u='All'`` still
receives inferred kilograms on the Country path while ``nutrition.py`` drops
``NON_PHYSICAL_UNITS = {'value', 'all', 'none'}`` before conversion.  Before
GH #1072 its direct call to ``food_quantities_from_acquired(fa, units='kgs')``
omitted ``no_kg=c._no_kg_factor_cells()``, so the six declared-none ``Egg``
count-unit cells in ``GhanaLSS/_/no_kg_factor.yml`` still received inferred
kilograms in ``nutrition``.

These tests verify:
1. Offline synthetic behavior: ``_quantities_from_acquired`` and ``_quantities``
   drop ``NON_PHYSICAL_UNITS`` and forward ``no_kg=c._no_kg_factor_cells()``
   so declared ``(item, unit)`` cells receive no inferred kilograms while
   metric units are preserved.
2. Dynamic cache-hash invalidation (Item 2, landed in GH #2089): mutating a
   temporary ``no_kg_factor.yml`` changes
   ``Country('GhanaLSS')._table_cache_hash('nutrition', list(c.waves))``.
3. Held-data parity (``@pytest.mark.requires_s3``): on held ``GhanaLSS`` L1
   data, ``_quantities`` matches ``Country('GhanaLSS').food_quantities(
   units='kgs')`` on all physical-unit rows, declared ``no_kg_factor.yml``
   cells contribute ``0`` kg in ``2005-06``, ``2012-13``, and ``2016-17``, and
   ``Country('GhanaLSS').nutrition()`` builds cleanly with canonical index
   and finite non-negative nutrient values.
"""
from __future__ import annotations

import importlib.util

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import country as C
from lsms_library.paths import countries_root
from lsms_library.transformations import food_kg_factors


def _load_ghanalss_nutrition_module():
    path = countries_root() / 'GhanaLSS' / '_' / 'nutrition.py'
    spec = importlib.util.spec_from_file_location('gh1072_ghanalss_nutrition', path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _synthetic_food_acquired() -> pd.DataFrame:
    """Synthetic food_acquired with Value/All/None, Egg/Single, Egg/Kg, Rice/Kg.

    Carries enough purchased ``('Egg', 'Kg')`` and ``('Egg', 'Single')``
    reports that ``food_kg_factors`` infers a factor for ``('Egg', 'Single')``
    unless ``no_kg`` refuses it.
    """
    rows = []
    # 12 households buying Egg in Kg (metric baseline) and Rice in Kg
    for k in range(1, 13):
        hh = f'H{k:02d}'
        rows.append(('2016-17', hh, 'Egg', 'Kg', 'purchased', 1, 1.0, 2.0, 2.0))
        rows.append(('2016-17', hh, 'Rice', 'Kg', 'purchased', 1, 2.5, 10.0, 4.0))
    # 12 households buying Egg in Single (would infer ~0.50 kg/egg without no_kg)
    for k in range(13, 25):
        hh = f'H{k:02d}'
        rows.append(('2016-17', hh, 'Egg', 'Single', 'purchased', 1, 6.0, 6.0, 1.0))
    # Non-physical rows that must be dropped before conversion
    rows.append(('2016-17', 'H25', 'Rice', 'Value', 'purchased', 1, 50.0, 50.0, np.nan))
    rows.append(('2016-17', 'H26', 'Egg', 'All', 'produced', 1, 4.0, 4.0, 1.0))
    rows.append(('2016-17', 'H27', 'Rice', 'None', 'produced', 1, 3.0, 3.0, 1.0))

    df = pd.DataFrame(
        rows,
        columns=['t', 'i', 'j', 'u', 's', 'visit', 'Quantity', 'Expenditure', 'Price'],
    ).set_index(['t', 'i', 'j', 'u', 's', 'visit'])
    return df


# ------------------------------------------------------------------ offline
def test_quantities_from_acquired_drops_non_physical_and_honors_no_kg():
    mod = _load_ghanalss_nutrition_module()
    fa = _synthetic_food_acquired()

    # Positive control: without no_kg, ('Egg', 'Single') gets an inferred factor.
    q_without = mod._quantities_from_acquired(fa, no_kg=())
    assert ('H13', '2016-17', 'Egg') in q_without.index
    assert q_without.loc[('H13', '2016-17', 'Egg')] > 0

    # With no_kg=(('Egg', 'Single'),), declared Egg/Single cells are excluded.
    q_with = mod._quantities_from_acquired(fa, no_kg=(('Egg', 'Single'),))
    for k in range(13, 25):
        assert (f'H{k:02d}', '2016-17', 'Egg') not in q_with.index

    # Non-physical units (Value, All, None) are dropped before conversion.
    for hh in ('H25', 'H26', 'H27'):
        assert hh not in set(q_with.index.get_level_values('i'))

    # Metric rows (Rice/Kg and Egg/Kg) survive intact.
    for k in range(1, 13):
        hh = f'H{k:02d}'
        assert q_with.loc[(hh, '2016-17', 'Rice')] == pytest.approx(2.5)
        assert q_with.loc[(hh, '2016-17', 'Egg')] == pytest.approx(1.0)


def test_quantities_forwards_country_no_kg_factor_cells(monkeypatch):
    mod = _load_ghanalss_nutrition_module()
    fa = _synthetic_food_acquired()
    calls = []

    class _StubCountry:
        def __init__(self, name):
            assert name == 'GhanaLSS'

        def food_acquired(self):
            return fa

        def _no_kg_factor_cells(self):
            calls.append('called')
            return (('Egg', 'Single'),)

        def _unit_kg_factors(self):
            # GH #2793: nutrition also forwards the declared unit weights.
            calls.append('unit_kg')
            return {}

    monkeypatch.setattr(ll, 'Country', _StubCountry)
    q = mod._quantities(countries_root())

    assert sorted(calls) == ['called', 'unit_kg']
    assert ('H13', '2016-17', 'Egg') not in q.index
    assert q.loc[('H01', '2016-17', 'Rice')] == pytest.approx(2.5)
    assert q.loc[('H01', '2016-17', 'Egg')] == pytest.approx(1.0)


def test_ghanalss_nutrition_cache_hash_tracks_no_kg_factor_yml(tmp_path, monkeypatch):
    """GH #1072 item 2 (landed in GH #2089): mutating no_kg_factor.yml moves
    Country('GhanaLSS')._table_cache_hash('nutrition', ...)."""
    real_parts = C._no_kg_factor_hash_parts
    cfg_dir = tmp_path / 'GhanaLSS' / '_'
    cfg_dir.mkdir(parents=True)
    yml_path = cfg_dir / 'no_kg_factor.yml'

    monkeypatch.setattr(
        C,
        '_no_kg_factor_hash_parts',
        lambda cdir: real_parts(cfg_dir) if cdir.parent.name == 'GhanaLSS' else real_parts(cdir),
    )

    c = ll.Country('GhanaLSS', preload_panel_ids=False)
    waves = list(c.waves)

    # Absent file -> distinct hash
    h_absent = c._table_cache_hash('nutrition', waves)
    assert h_absent is not None

    # Initial declaration -> hash changes
    yml_path.write_text(
        'no_kg_factor:\n'
        '  - item: Egg\n'
        '    units: [Single]\n'
        '    reason: synthetic test v1\n',
        encoding='utf-8',
    )
    h_v1 = c._table_cache_hash('nutrition', waves)

    # Mutated declaration -> hash changes again
    yml_path.write_text(
        'no_kg_factor:\n'
        '  - item: Egg\n'
        '    units: [Single, Crate]\n'
        '    reason: synthetic test v2\n',
        encoding='utf-8',
    )
    h_v2 = c._table_cache_hash('nutrition', waves)

    assert len({h_absent, h_v1, h_v2}) == 3


def test_screener_counterfactual_uses_the_same_kg_refusals_as_nutrition():
    from lsms_library import _ghanalss_8h_screener_audit as audit

    food = _synthetic_food_acquired()
    food = food[food.index.get_level_values("u").isin(["Kg", "Single"])]
    metric = food[food.index.get_level_values("u") == "Kg"]
    fct = pd.DataFrame({"Energy": [1500., 3500.]},
                       index=pd.Index(["E", "R"], name="FCT Code"))
    by_wave = pd.DataFrame([("2016-17", "Egg", "E"), ("2016-17", "Rice", "R")],
                           columns=["t", "j", "FCT Code"])
    options = dict(fct=fct, by_wave=by_wave, by_label={})
    control = audit.compare_downstream_counterfactual(metric, food, **options)
    assert control["nutrition"]["delta"]["rows"] == 12
    assert control["nutrition"]["delta"]["kg_entering_fct"] == pytest.approx(36.)
    assert control["nutrition"]["delta"]["sum_energy_kcal"] == pytest.approx(54000.)

    checked = audit.compare_downstream_counterfactual(
        metric, food, no_kg=(("Egg", "Single"),), **options)
    assert checked["food_acquired"]["delta"]["rows"] == 12
    assert checked["food_quantities_kgs"]["delta"]["sum_kg"] == 0
    assert checked["nutrition"]["delta"]["rows"] == 0
    assert checked["nutrition"]["delta"]["kg_entering_fct"] == 0
    assert checked["nutrition"]["delta"]["sum_energy_kcal"] == 0
    assert checked["nutrition"]["max_abs_cell_diff"] == 0


# ----------------------------------------------------------- held L1 data
@pytest.fixture(scope='module')
def ghanalss_bundle():
    mod = _load_ghanalss_nutrition_module()
    c = ll.Country('GhanaLSS')
    fa = c.food_acquired()
    q_nut = mod._quantities(countries_root())
    nut = c.nutrition()
    return mod, c, fa, q_nut, nut


@pytest.mark.requires_s3
@pytest.mark.slow
# nightly: two runs of the kilogram ladder on all of GhanaLSS food_acquired (about 335 s) to
# confirm a parity. That nutrition._quantities forwards no_kg is tested per pull request without
# data (test_quantities_forwards_country_no_kg_factor_cells), its effect on held data by the two
# held tests below, and the cache hash by
# test_ghanalss_nutrition_cache_hash_tracks_no_kg_factor_yml.
@pytest.mark.nightly
def test_held_quantities_match_country_food_quantities_on_physical_units(ghanalss_bundle):
    """On all physical-unit rows (u not in NON_PHYSICAL_UNITS), nutrition._quantities
    produces the exact same kilograms as Country.food_quantities(units='kgs')."""
    mod, c, fa, q_nut, _nut = ghanalss_bundle
    no_kg = c._no_kg_factor_cells()
    unit_kg = c._unit_kg_factors()

    u_low = fa.index.get_level_values('u').astype(str).str.strip().str.lower()
    is_non_phys = u_low.isin(mod.NON_PHYSICAL_UNITS)
    fa_phys = fa[~is_non_phys]

    # Pre-dropping NON_PHYSICAL_UNITS leaves every physical row's kg factor unchanged.
    kgf_full = food_kg_factors(fa, unit_kg=unit_kg, no_kg=no_kg)
    kgf_phys = food_kg_factors(fa_phys, unit_kg=unit_kg, no_kg=no_kg)
    assert kgf_full.loc[~is_non_phys, 'kg_per_unit'].equals(kgf_phys['kg_per_unit'])
    assert kgf_full.loc[~is_non_phys, 'KgFactorSource'].equals(kgf_phys['KgFactorSource'])

    # Subtracting the converted NON_PHYSICAL_UNITS rows (u='All') from
    # Country.food_quantities(units='kgs') reproduces nutrition._quantities exactly.
    fq_api = c.food_quantities(units='kgs')
    fq_kg = (
        fq_api[fq_api.index.get_level_values('u').astype(str).str.lower() == 'kg']['Quantity']
        .groupby(['i', 't', 'j'])
        .sum()
    )
    non_phys_kg = (
        (fa.loc[is_non_phys, 'Quantity'] * kgf_full.loc[is_non_phys, 'kg_per_unit'])
        .dropna()
        .replace(0, np.nan)
        .dropna()
        .groupby(['i', 't', 'j'])
        .sum()
    )
    api_phys_only = fq_kg.sub(non_phys_kg, fill_value=0.0)
    api_phys_only = api_phys_only[api_phys_only > 1e-12]

    assert q_nut.index.equals(api_phys_only.index)
    np.testing.assert_allclose(q_nut.to_numpy(), api_phys_only.to_numpy(), rtol=1e-12, atol=1e-12)


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_declared_no_kg_cells_contribute_zero_kg(ghanalss_bundle):
    """Every declared cell in GhanaLSS/_/no_kg_factor.yml contributes 0 kg
    across 2005-06, 2012-13, and 2016-17."""
    mod, c, fa, q_nut, _nut = ghanalss_bundle
    no_kg = c._no_kg_factor_cells()
    assert ('Egg', 'Single') in no_kg

    u_low = fa.index.get_level_values('u').astype(str).str.strip().str.lower()
    fa_phys = fa[~u_low.isin(mod.NON_PHYSICAL_UNITS)]
    kgf = food_kg_factors(fa_phys, no_kg=no_kg)

    j_vals = fa_phys.index.get_level_values('j').astype(str)
    u_vals = fa_phys.index.get_level_values('u').astype(str)
    t_vals = fa_phys.index.get_level_values('t').astype(str)

    declared_mask = np.zeros(len(fa_phys), dtype=bool)
    for item, unit in no_kg:
        cell_mask = (j_vals == item) if unit is None else ((j_vals == item) & (u_vals == unit))
        declared_mask |= cell_mask

    # Declared cells exist in all three waves and every single row gets no kg.
    for wave in ('2005-06', '2012-13', '2016-17'):
        w_mask = declared_mask & (t_vals == wave)
        assert int(w_mask.sum()) > 0, f'expected declared no_kg rows in {wave}'
        assert kgf.loc[w_mask, 'kg_per_unit'].isna().all(), wave
        assert (kgf.loc[w_mask, 'KgFactorSource'] == 'none').all(), wave

    # Dropping declared rows explicitly before conversion yields identical Egg kg
    # per wave as q_nut (confirming declared rows contribute exactly 0 kg).
    q_excl = mod._quantities_from_acquired(fa_phys[~declared_mask], no_kg=())
    for wave in ('2005-06', '2012-13', '2016-17'):
        egg_nut = q_nut.loc[(q_nut.index.get_level_values('t') == wave)
                            & (q_nut.index.get_level_values('j') == 'Egg')].sum()
        egg_excl = q_excl.loc[(q_excl.index.get_level_values('t') == wave)
                              & (q_excl.index.get_level_values('j') == 'Egg')].sum()
        assert float(egg_nut) == pytest.approx(float(egg_excl), rel=1e-12, abs=1e-12)


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_ghanalss_nutrition_builds_cleanly(ghanalss_bundle):
    """Country('GhanaLSS').nutrition() builds cleanly with canonical household-wave
    index and finite, non-negative nutrient values."""
    _mod, _c, _fa, _q_nut, nut = ghanalss_bundle
    assert {'t', 'i'} <= set(nut.index.names)
    assert 'j' not in nut.index.names
    assert nut.index.is_unique
    assert len(nut) == 34_792  # GH #2793 adds 11 (was 34_781)
    assert nut.notna().all().all()
    assert np.isfinite(nut.to_numpy()).all()
    assert (nut.to_numpy() >= 0).all()
    waves = set(nut.index.get_level_values('t').astype(str))
    assert waves == {'1991-92', '1998-99', '2005-06', '2012-13', '2016-17'}
