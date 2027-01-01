"""Data-gated pins for the GH #1509 numbers the red team found unpinned.

The red team on #1509 (``framework-1509-redteam/VERDICT.md``, "Blind spot")
noted that no test pinned GhanaSPS, which moves by +3.93% kg under purchases-
only evidence, nor any ``nutrition`` total, although GhanaLSS ``nutrition``
moves by double digits and ``tests/test_ghanalss_nutrition.py`` passes either
way.  These pin the served numbers, measured cold in private roots at
``30523f946`` (base ``e5fdd2fa8``, pre-reorder head ``0966d62ef``):

| | base | head | this branch |
|---|---|---|---|
| GhanaSPS kg | 1,384,290.06 | 1,438,671.82 | 1,438,671.82 |
| GhanaLSS kg | 11,007,391.86 | 9,918,751.31 | 10,209,229.94 |
| GhanaLSS ``item_unit_nonpurchase`` rows | -- | 208,090 | 287,863 |
| GhanaLSS ``nutrition`` Energy | 18,256,924,922 | 14,848,083,268 | 15,503,685,127 |
| Uganda ``nutrition`` Energy | 2,087,321,650 | 2,065,011,048 | 2,065,011,048 |

The GhanaLSS rows and kilograms between head and this branch are the
maintainer's "Item self-valued first" (@ligon 2026-11-12): 79,773 produced rows
of no-purchase cells move from the u-pooled purchase ``unit`` rung to their
own item's self-valued factor, +290,479 kg.  A movement, not a correction: no
external unit weight was scored.  A pin moved here is a measured movement and
needs its reason recorded beside it.

Tolerance: ``rel=1e-6`` on totals, which absorbs the float-summation and BLAS
kernel noise measured on Uganda ``nutrition`` (eight cells, two ULPs) and
nothing a rung change could cause.
"""
import pytest

pytestmark = [pytest.mark.requires_s3, pytest.mark.slow]

#: ``food_quantities(units='kgs')`` total kilograms (``u == 'kg'`` rows).
#: GhanaSPS moved 1_438_671.82 -> 1_438_581.19 (and ``unit`` 281_085 -> 281_084)
#: by GH #2161 (maintainer ruling 2026-12-21): one food line's code-shaped
#: quantity is decoded at the read.  Measured warm at the branch head.
#: Issue 2457 (2026-12-24): the 5,049 ``Other`` rows of 2013-14 have no averaged
#: weight (was 1_438_581.19; ``unit`` 281_084, ``item_unit`` 92_855).
GHANASPS_KG = 1_418_145.1441629913
#: GhanaLSS moved 10_209_229.94 -> 10_209_150.72 by GH #2393: own-produced
#: palm oil of 1991-92 and 1998-99 is palm oil, not palm kernel oil, so palm
#: oil's own estimates move.  154 rows move to ``item_unit_nonpurchase``, 4
#: from ``unit`` and 150 from ``unit_nonpurchase``.  Measured cold.
#: Issue 2457: so have the 20,161 ``Other Unit`` rows of 2016-17 (was
#: 10_209_150.72; ``unit`` 814_836, ``item_unit`` 532_603, ``item_unit_tight`` 5_980).
#: Issue 2793 restores 1,200 own-production visits in GLSS6. Their
#: expenditures also enter the pooled nonpurchase evidence. Previously
#: 10_197_726.587048467 kg, unit 798_346, unit_nonpurchase 28_789 and
#: item_unit 529_055. The other two source counts are unchanged.
#: Issue 2793, ruling 2026-12-31: a liquid by the gallon states its volume
#: (``Gallon (4.54609 litres)``), so 1,050 own-production rows leave the
#: inferred rungs for ``metric``: 203 from item_unit_nonpurchase (was
#: 288_017), 847 from unit_nonpurchase (was 29_168).  The 57 solid rows left
#: on ``Gallon`` are declared in ``no_kg_factor.yml`` and carry no kilograms
#: (they had 55.78 kg at 0.676 kg a gallon).  Was 10_201_459.015610892 kg.
GHANALSS_KG = 10_208_767.124470318
#: ``attrs['kg_factor_sources']`` on GhanaLSS ``food_quantities``.
GHANALSS_SOURCES = {'item_unit_nonpurchase': 287_814, 'unit': 798_779,
                    'unit_nonpurchase': 28_264, 'item_unit': 529_088,
                    'item_unit_tight': 5_857}
GHANASPS_SOURCES = {'item_unit_nonpurchase': 0, 'unit': 276_559,
                    'unit_nonpurchase': 0, 'item_unit': 92_331,
                    'item_unit_tight': 2_855}
#: ``nutrition()`` column totals.
#: GhanaLSS moved 15_503_685_126.75 -> 15_502_229_331.09 by GH #2393 (above).
#: Issue 2457: was 15_502_229_331.09, before the 2016-17 ``Other Unit`` rows left.
#: Issue 1072: was 15_455_968_761.197968; passing ``no_kg=c._no_kg_factor_cells()``
#: in ``GhanaLSS/_/nutrition.py`` excludes the 16,633 declared-none Egg count-unit
#: rows (-159.742902 kg * 1,500 kcal/kg = -239,614.35 kcal across 2005-06,
#: 2012-13, and 2016-17; -15 households in 2012-13).
#: Issue 2793, after the 1072 exclusions above. The restored visits
#: and pooled factors move energy from 15_455_729_146.844383 kcal.
#: The stated gallon of a liquid (ruling 2026-12-31) moves it from
#: 15_456_955_071.748055 kcal, in 237 households.
GHANALSS_ENERGY = 15_460_431_988.791218
# Keep the #1509 total and the #1990 oil contribution separately checkable.
UGANDA_ENERGY = 2_065_011_048.4727514
# GH #1990 restored 62.89 litres of oil in 2019-20. At the existing 1 kg
# per litre, both cold builds gain 555,947.6 kcal across 442 households.
UGANDA_OIL_KCAL_1990 = 62.89 * 8_840
# Issue 2457 removes the inferred weights on 688 Others specify purchases
# and other acquisitions from 2005-06 to 2015-16. Withholding just those
# weights at cfea9c0ae reproduces the new matrix exactly. The loss includes
# 1,446.511628 kcal on three rows with no other convertible food.
UGANDA_OTHER_UNIT_KCAL_2457 = -1_535_077.1967647076


def _country(name):
    try:
        import lsms_library as ll
        c = ll.Country(name)
        fa = c.food_acquired()
    except Exception as e:                    # pragma: no cover - no microdata
        pytest.skip(f'{name} food_acquired not buildable here: {e}')
    if fa is None or len(fa) == 0:            # pragma: no cover
        pytest.skip(f'{name} food_acquired is empty here')
    return c


def _kg(q):
    u = q.index.get_level_values('u').astype(str)
    return float(q.loc[u == 'kg', 'Quantity'].sum())


@pytest.mark.parametrize('name, kg, sources', [
    ('GhanaSPS', GHANASPS_KG, GHANASPS_SOURCES),
    ('GhanaLSS', GHANALSS_KG, GHANALSS_SOURCES),
])
def test_kilograms_and_rungs(name, kg, sources):
    q = _country(name).food_quantities(units='kgs')
    assert _kg(q) == pytest.approx(kg, rel=1e-6)
    got = q.attrs['kg_factor_sources']
    assert {k: got[k] for k in sources} == sources


@pytest.mark.parametrize('name, energy', [
    ('GhanaLSS', GHANALSS_ENERGY),
    ('Uganda', UGANDA_ENERGY + UGANDA_OIL_KCAL_1990 + UGANDA_OTHER_UNIT_KCAL_2457),
])
def test_nutrition_energy_total(name, energy):
    n = _country(name).nutrition()
    assert float(n['Energy'].sum()) == pytest.approx(energy, rel=1e-6)
