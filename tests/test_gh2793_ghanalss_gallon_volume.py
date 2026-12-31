"""GH #2793: a GhanaLSS ``Gallon`` is a stated volume, not a price inference.

Ruling (@ligon, 2026-12-31).  No ``Gallon`` is ever purchased in GhanaLSS, so
its kilograms came from the pooled own-production rung
(``unit_nonpurchase``): 0.676 kg per gallon, set by home-produced alcohol that
is valued below a litre of the same item.  The country now declares the unit
in its ``u_kg`` table (``_/categorical_mapping.org``) at the imperial gallon,
4.54609 litres, under the library's one-litre-is-one-kilogram rule for
``Liter``.  Which gallon is PROVISIONAL: see ``GhanaLSS/_/CONTENTS.org``.

Offline tests: the declaration, its rung, its precedence over the item rung,
a label that states its own size, ``nutrition``'s direct call, and that no
other country gains a gallon.  Held-data tests (``requires_s3``): the served
rows.
"""
from __future__ import annotations

import importlib.util

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.paths import countries_root
from lsms_library.transformations import (
    food_kg_factors,
    food_quantities_from_acquired,
)

IMPERIAL_GALLON_L = 4.54609


def _nutrition_module():
    path = countries_root() / 'GhanaLSS' / '_' / 'nutrition.py'
    spec = importlib.util.spec_from_file_location('gh2793_gallon_nutrition', path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _frame() -> pd.DataFrame:
    """Own-produced drinks by the gallon priced below a litre, as in the data.

    Twelve households value a gallon of ``Other Alcoholic Beverages`` at 2.0
    and a litre of it at 3.0, so the price-ratio inference gives about
    0.67 kg per gallon.  Palm oil by the gallon and by the litre (10 against
    2) gives its item cell 5 kg.  Nothing on ``Gallon`` is purchased.
    """
    rows = []
    for k in range(1, 13):
        hh = f'H{k:02d}'
        rows.append(('2012-13', hh, 'Other Alcoholic Beverages', 'Gallon', 'produced', 1, 2.0, 4.0, 2.0))
        rows.append(('2012-13', hh, 'Other Alcoholic Beverages', 'Liter', 'produced', 1, 1.0, 3.0, 3.0))
        rows.append(('2012-13', hh, 'Oil (palm)', 'Gallon', 'produced', 1, 1.0, 10.0, 10.0))
        rows.append(('2012-13', hh, 'Oil (palm)', 'Liter', 'produced', 1, 1.0, 2.0, 2.0))
    rows.append(('2012-13', 'H01', 'Oil (palm)', 'Gallon (4 litres)', 'produced', 1, 1.0, 9.0, 9.0))
    rows.append(('2012-13', 'H01', 'Milk (fresh)', 'Value', 'purchased', 1, 5.0, 5.0, np.nan))
    return pd.DataFrame(
        rows,
        columns=['t', 'i', 'j', 'u', 's', 'visit', 'Quantity', 'Expenditure', 'Price'],
    ).set_index(['t', 'i', 'j', 'u', 's', 'visit'])


@pytest.fixture(scope='module')
def ghana():
    return ll.Country('GhanaLSS')


# ------------------------------------------------------------------ offline

def test_ghanalss_declares_the_gallon(ghana):
    factors = ghana._unit_kg_factors()
    assert factors.get('gallon') == pytest.approx(IMPERIAL_GALLON_L, abs=1e-9)


def test_without_the_declaration_the_frame_infers_a_light_gallon():
    """The control: the synthetic frame reproduces the artefact."""
    kgf = food_kg_factors(_frame())
    u = kgf.index.get_level_values('u')
    j = kgf.index.get_level_values('j')
    drink = kgf[(u == 'Gallon') & (j == 'Other Alcoholic Beverages')]
    assert not drink['KgFactorSource'].astype(str).eq('metric').any()
    assert drink['kg_per_unit'].dropna().lt(1.0).all()


def test_gallon_is_served_by_the_stated_rung(ghana):
    kgf = food_kg_factors(_frame(), unit_kg=ghana._unit_kg_factors())
    u = kgf.index.get_level_values('u')
    gallon = kgf[u == 'Gallon']
    assert len(gallon) == 24
    assert gallon['KgFactorSource'].astype(str).eq('metric').all()
    assert np.allclose(gallon['kg_per_unit'], IMPERIAL_GALLON_L)
    # Palm oil's own item estimate (5 kg) does not outrank the stated volume.
    j = gallon.index.get_level_values('j')
    assert np.allclose(gallon[j == 'Oil (palm)']['kg_per_unit'], IMPERIAL_GALLON_L)


def test_a_litre_is_unchanged_and_a_sized_label_keeps_its_size(ghana):
    kgf = food_kg_factors(_frame(), unit_kg=ghana._unit_kg_factors())
    u = kgf.index.get_level_values('u')
    assert np.allclose(kgf[u == 'Liter']['kg_per_unit'], 1.0)
    sized = kgf[u == 'Gallon (4 litres)']
    assert np.allclose(sized['kg_per_unit'], 4.0)
    assert sized['KgFactorSource'].astype(str).eq('metric').all()


def test_nutrition_reads_the_declaration(ghana):
    """``nutrition.py`` calls the transform itself, so it must pass ``unit_kg``."""
    mod = _nutrition_module()
    fa = _frame()
    q = mod._quantities_from_acquired(fa, unit_kg=ghana._unit_kg_factors())
    drink = q.xs('Other Alcoholic Beverages', level='j')
    # 2 gallons and 1 litre per household.
    assert np.allclose(drink, 2 * IMPERIAL_GALLON_L + 1.0)
    direct = food_quantities_from_acquired(
        fa[fa.index.get_level_values('u') != 'Value'], units='kgs',
        unit_kg=ghana._unit_kg_factors())
    direct = direct[direct.index.get_level_values('u') == 'kg']
    direct = direct['Quantity'] if isinstance(direct, pd.DataFrame) else direct
    assert float(q.sum()) == pytest.approx(float(direct.sum()))


def test_nutrition_quantities_forward_the_country_declaration(monkeypatch):
    mod = _nutrition_module()
    seen = {}

    def fake(fa, *, no_kg=(), unit_kg=None):
        seen['unit_kg'] = unit_kg
        seen['no_kg'] = no_kg
        return pd.Series(dtype=float)

    class Fake:
        def food_acquired(self):
            return _frame()

        def _no_kg_factor_cells(self):
            return (('Egg', 'Single'),)

        def _unit_kg_factors(self):
            return {'gallon': IMPERIAL_GALLON_L}

    monkeypatch.setattr(mod, '_quantities_from_acquired', fake)
    monkeypatch.setattr(ll, 'Country', lambda name: Fake())
    mod._quantities(None)
    assert seen['unit_kg'] == {'gallon': IMPERIAL_GALLON_L}
    assert seen['no_kg'] == (('Egg', 'Single'),)


def test_no_other_country_declares_a_gallon():
    """This change is GhanaLSS's alone; other gallons are a follow-up."""
    root = countries_root()
    others = sorted(p.name for p in root.iterdir()
                    if (p / '_' / 'data_scheme.yml').exists() and p.name != 'GhanaLSS')
    assert len(others) > 30
    with_gallon = []
    for name in others:
        factors = ll.Country(name)._unit_kg_factors()
        if any('gal' in str(k).lower() for k in factors):
            with_gallon.append(name)
    assert with_gallon == []


# ---------------------------------------------------------------- held data

@pytest.fixture(scope='module')
def served(ghana):
    fa = ghana.food_acquired()
    kgf = food_kg_factors(fa, unit_kg=ghana._unit_kg_factors(),
                          no_kg=ghana._no_kg_factor_cells())
    return fa, kgf


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_gallon_is_the_only_gallon_label_and_is_never_purchased(served):
    fa, _ = served
    u = pd.Series(fa.index.get_level_values('u').astype(str))
    assert sorted(set(u[u.str.contains('gal', case=False)])) == ['Gallon']
    s = fa.index.get_level_values('s')[(u == 'Gallon').to_numpy()]
    assert set(s) == {'produced'}


@pytest.mark.requires_s3
@pytest.mark.slow
def test_held_gallon_rows_are_on_the_stated_rung(served):
    fa, kgf = served
    gallon = (fa.index.get_level_values('u') == 'Gallon')
    rows = kgf[gallon]
    assert len(rows) == 1107
    assert rows['KgFactorSource'].astype(str).eq('metric').all()
    assert np.allclose(rows['kg_per_unit'], IMPERIAL_GALLON_L)
    by_wave = rows.groupby(level='t').size().to_dict()
    assert by_wave == {'1991-92': 180, '1998-99': 391, '2005-06': 81, '2012-13': 455}
    quantity = fa.loc[gallon, 'Quantity']
    assert float(quantity.sum()) == pytest.approx(2102.32, abs=0.01)
    kg = float((quantity * rows['kg_per_unit']).sum())
    assert kg == pytest.approx(2102.32 * IMPERIAL_GALLON_L, abs=0.05)
