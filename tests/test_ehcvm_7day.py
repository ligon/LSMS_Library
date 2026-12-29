"""EHCVM 2018+ ``food_acquired.Expenditure``: the 7-day purchase value (GH #876).

Section 7B is headed "Consommation alimentaire des 7 derniers jours et achat
des 30 derniers jours", and one row carries both clocks.  All twelve EHCVM
waves of eight countries used to wire ``Expenditure: s07bq08``, "Valeur (en
FCFA) du [PRODUIT] achete la derniere fois" -- the value of ONE purchase of an
unrecorded size -- beside a 7-day consumption ``Quantity``.  The served value
is now DERIVED (:func:`lsms_library.ehcvm.derive_ehcvm_purchase_value`: the
row's own purchased quantity -- the survey's accounting identity
``(s07bq03a - s07bq04 - s07bq05).clip(0)`` -- times the unit value of that last
purchase, NA where the units differ), registered once per country and stamped
on every purchased row.  The gift quantity ``s07bq05`` it subtracts is served
as ``s = 'inkind'`` rows with ``Expenditure`` NA: the survey asks no value for
a gift, and UEMOA's ``depan(Don)`` is an imputation at this same unit value
(measured: it is reproduced within 1% for 99.7% / 100% of rows), so it is
checked and deliberately not served.  ``SkunkWorks/derived_values.org``; each country's
``_/CONTENTS.org``, "food_acquired: one row, two windows (GH #876)".

Two tiers, following ``tests/test_ghanalss_12b.py``:

* **Static** (``TestFunction``, ``TestConfig``, ``TestRegistry``) -- the pure
  function, the twelve YAML/mapping wirings read as text, and the eight
  registry entries.  No cache, no microdata.
* **Data-gated** (``TestDelivered``) -- the delivered table's label, the
  ``Expenditure / Quantity`` identity, and that the raw inputs join to the
  served rows; skipped where the microdata are not available.
"""
from __future__ import annotations

import inspect
import re

import numpy as np
import pandas as pd
import pytest

from lsms_library.derivations import derivation_records, resolve_callable
from lsms_library.ehcvm import (
    EHCVM_COUNTRIES, MYVARS, RAW_VARIABLES, derivation_key,
    derive_ehcvm_purchase_value, unit_match,
)
from lsms_library.paths import countries_root

#: The EHCVM 2018+ waves, country -> waves.
WAVES = {
    'Togo': ['2018', '2021-22'],
    'Benin': ['2018-19', '2021-22'],
    'Guinea-Bissau': ['2018-19', '2021-22'],
    'Senegal': ['2018-19', '2021-22'],
    'Mali': ['2018-19', '2021-22'],
    'Niger': ['2018-19', '2021-22'],
    'Burkina_Faso': ['2018-19', '2021-22'],
    'CotedIvoire': ['2018-19', '2021-22'],
}
CELLS = [(c, w) for c, ws in WAVES.items() for w in ws]
FUNCTION = 'lsms_library.ehcvm:derive_ehcvm_purchase_value'

#: Served purchased-side ``Expenditure`` sum BEFORE this landed -- i.e. the raw
#: ``s07bq08`` total -- measured warm on development, 2026-09-12.  Kept as the
#: scale the change is against.
BEFORE_SUM = {
    ('Togo', '2018'): 44_452_024.0,
    ('Togo', '2021-22'): 45_908_210.33,
    ('Benin', '2018-19'): 87_287_926.96,
    ('Benin', '2021-22'): 111_687_481.85,
    ('Guinea-Bissau', '2018-19'): 91_353_379.75,
    # 2021-22: the positive s07bq08 total of the release (gnb stream, 2026-11-13).
    ('Guinea-Bissau', '2021-22'): 101_787_610.0,
    ('Senegal', '2018-19'): 171_946_367.74,
    ('Senegal', '2021-22'): 185_854_824.98,
    ('Mali', '2018-19'): 134_798_354.29,
    ('Mali', '2021-22'): 134_405_775.0,
    ('Niger', '2018-19'): 84_069_921.87,
    ('Niger', '2021-22'): 99_448_402.27,
    ('Burkina_Faso', '2018-19'): 65_315_307.5,
    # 2021-22 (R34, GH #1276, 2026-12-11): both components of the round, the panel's
    # 39,905,158 (6224) plus the cross-section's 83,572,255 (6277), each the positive
    # s07bq08 total of its file.
    ('Burkina_Faso', '2021-22'): 123_477_413.0,
    ('CotedIvoire', '2018-19'): 119_107_505.0,
    ('CotedIvoire', '2021-22'): 170_793_500.0,
}

#: Served purchased-side ``Expenditure`` AFTER, under construction C, and the
#: number of ``s='inkind'`` rows ``s07bq05`` now supplies.  Measured warm in the
#: worktree, 2026-09-12.  The three candidate quantities per wave are in each
#: country's ``_/derivations.yml`` and ``_/CONTENTS.org``.  Three inkind counts
#: re-pinned 2026-11-03 (GH #1224): two gifts of one bucketed item at different
#: sizes no longer share a key (Togo +1, Benin +13, Mali 2021-22 +17); gift
#: quantities and every Expenditure total are unchanged.
AFTER = {
    ('Togo', '2018'): (31_676_794.87, 10_213),
    # GH #1697 (2026-11-12): 34,464,072.25 before the producer's factor was divided out.
    ('Togo', '2021-22'): (29_435_020.05, 10_579),
    ('Benin', '2018-19'): (68_929_996.70, 18_645),
    ('Benin', '2021-22'): (82_870_829.43, 27_522),
    ('Guinea-Bissau', '2018-19'): (57_552_942.85, 13_818),
    # 2021-22 (gnb stream, 2026-11-13): on the release's rounded quantities, served as
    # released under Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even.
    ('Guinea-Bissau', '2021-22'): (60_522_116.51, 14_027),
    # 2026-11-12: 2018-19 -6,000 FCFA (GH #1519: two near-zero quantities served NA);
    # 2021-22 -17.78 FCFA and 5 gift rows (salt-per-capita-withheld).
    # Issue 2163 (2026-12-18): 147,339,570.63 until code 129's two spellings were read as
    # one unit: 5,790 paquet purchases are valued, +4,846,122.38 FCFA.
    ('Senegal', '2018-19'): (152_185_693.01, 10_802),
    ('Senegal', '2021-22'): (182_628_296.39, 10_912),
    # 16,459 until GH #1513: its food labels now fold, and 46 gift rows sum into others.
    ('Mali', '2018-19'): (89_614_678.64, 16_413),
    ('Mali', '2021-22'): (97_178_691.52, 16_886),
    # 53,351,991.10 until 2026-11-12 (GH #1708, "Revalue at local median"): the 12,227
    # flagged purchased rows #876 values are valued at a local median of genuine last
    # purchases, cluster or region, each needing 3 reports ("Region floor of 3", "Only
    # previously valued"); 2,872 of them have no such median and are served NA.
    # 52,486,790.70 under the first scope (every flagged row, region floor 1).
    ('Niger', '2018-19'): (46_636_756.04, 8_141),
    ('Niger', '2021-22'): (67_358_383.42, 7_112),
    ('Burkina_Faso', '2018-19'): (52_466_280.38, 9_386),
    # GH #2054 withholds 4,799.52 from two panel bills.  Issue 1965 (2026-12-17)
    # values 7 purchases whose two unit labels differ by a space: the panel
    # 27,883,421.84 -> 27,892,046.84 (+8,625), the #1276 cross-section
    # 56,921,117.82 -> 56,987,702.82 (+66,585); 84,804,539.66 before.
    # Both groups keep their 6,148 and 13,745 in-kind rows.
    ('Burkina_Faso', '2021-22'): (84_879_749.66, 19_893),
    ('CotedIvoire', '2018-19'): (105_011_084.65, 35_289),
    # GH #1697 (2026-11-12): 121,393,491.0 before the H rows were withheld.
    ('CotedIvoire', '2021-22'): (118_357_863.94, 29_050),
}

#: Keys a wave's food rows may carry beside this one (GH #1697, rulings of 2026-11-12):
#: Togo 2021-22's s07bq03a is recovered from the producer's regional factor before the
#: residual is formed, and Cote d'Ivoire 2021-22's H rows are withheld and its L rows
#: flagged.  The purchased row joins the key of its rule to the 7-day key with '+'.
OTHER_KEYS = {
    ('Togo', '2021-22'): {'Togo::food_acquired::s07bq03a-regional-factor-divided-out',
                          'Togo::food_acquired::s07bq03a-floored-count-recovered',
                          'Togo::food_acquired::s07bq03a-floored-count-withheld'},
    ('CotedIvoire', '2021-22'): {
        'CotedIvoire::food_acquired::s07bq03a-outlier-replaced-withheld',
        'CotedIvoire::food_acquired::s07bq03a-partial-triplet-conversion'},
    # 2026-11-13 ("Serve, registered key"): every row of the wave with a quantity is
    # served as released and keyed, its quantities rounded to even integers by the
    # producer; a consumed row rounded to 0 is served one purchased row NA ("Serve NA,
    # as Togo").
    ('Guinea-Bissau', '2021-22'): {'Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even',
                                  'Guinea-Bissau::food_acquired::s07bq03a-rounded-to-zero-withheld'},
}

#: The unit sizes each country may serve in `u` (GH #1224): each instrument's own
#: labels, case normalised.  Togo's `98` is a code its files and questionnaires
#: never label (`Togo/_/CONTENTS.org`).  Guinea-Bissau's are Portuguese.
SIZES = {
    'Benin': {'Petit', 'Moyen', 'Grand', 'Quart', 'Demi', 'Sans brassée',
              'Avec 1 brassée', 'Avec 2 brassées', 'A 2 doigts', 'A 3 doigts',
              'A 5 doigts', 'Autre taille', 'Très petit', 'Très grand', 'Entier'},
    'Burkina_Faso': {'Petit', 'Moyen', 'Grand'},
    'CotedIvoire': {'Petit', 'Moyen', 'Grand', 'Quart', 'Demi', 'Entier', 'Très petit',
                    'Très grand'},
    # 2021-22 (gnb stream) adds `Inteiro`; in the kg size vocabulary since issue 1726.
    'Guinea-Bissau': {'Pequeno', 'Medio', 'Grande', 'Inteiro'},
    'Mali': {'Petit', 'Moyen', 'Grand'},
    'Niger': {'Petit', 'Moyen', 'Grand', 'Quart', 'Demi', 'Entier'},
    'Senegal': {'Petit', 'Moyen', 'Grand', 'Très petit', 'Très petite'},
    'Togo': {'Petit', 'Moyen', 'Grand', 'Quart', 'Demi', 'Entier', '98'},
}
#: A trailing parenthesis that belongs to the unit itself, not to its size: a
#: stated quantity (`Sac (50 Kg)`, `Paquet (250 g)`), or one of two named units.
#: Guinea-Bissau 2021-22's egg trays `Tabuleiro (8)` and `Tabuleiro (30)` count eggs in their name.
_UNITS_OWN_PARENTHESIS = re.compile(r'^(\d[\d,.]*\s*(kg|g)|Kantou|30|8)$', re.IGNORECASE)

#: Earlier surveys must never use the EHCVM last-purchase rule.
NON_EHCVM_WAVES = {
    'Mali': ['2014-15'],
    'Burkina_Faso': ['2014'],
}


def _yaml(country, wave):
    return (countries_root() / country / wave / '_' / 'data_info.yml').read_text(encoding='utf-8')


def _mapping(country, wave):
    return (countries_root() / country / wave / '_' / 'mapping.py').read_text(encoding='utf-8')


# ---------------------------------------------------------------------------
# static: the pure function
# ---------------------------------------------------------------------------

class TestFunction:
    def test_worked_example(self):
        """2 kg purchased, 5 kg bought last time for 1000 -> 2 * 200 = 400."""
        assert derive_ehcvm_purchase_value(2, 'Kg', 'Taille unique',
                                           5, 'Kg', 'Taille unique',
                                           1000) == pytest.approx(400.0)

    def test_a_different_unit_is_NA_not_a_conversion(self):
        out = derive_ehcvm_purchase_value(2, 'Kg', 'Taille unique',
                                          1, 'Sac (50 Kg)', 'Taille unique', 15000)
        assert np.isnan(out)

    def test_the_same_unit_in_a_different_SIZE_is_NA(self):
        out = derive_ehcvm_purchase_value(2, 'Bol', 'Petit',
                                          1, 'Bol', 'Grand', 500)
        assert np.isnan(out)

    @pytest.mark.parametrize('last_q', [0, -1, np.nan, None])
    def test_no_positive_last_quantity_is_NA(self, last_q):
        out = derive_ehcvm_purchase_value(2, 'Kg', 'Petit', last_q, 'Kg', 'Petit', 1000)
        assert np.isnan(out)

    def test_a_missing_unit_never_matches(self):
        for a, b in ((None, 'Kg'), ('Kg', None), (None, None), (np.nan, np.nan)):
            assert np.isnan(derive_ehcvm_purchase_value(2, a, 'Petit', 1, b, 'Petit', 100))

    def test_unit_identity_uses_the_ehcvm_code_where_the_label_carries_one(self):
        """Senegal 2021-22 spells one unit two ways; the numeric prefix settles it."""
        assert unit_match(['139. Sachet'], ['1. Petit'],
                          ['139. sachet industriel'], ['1. Petit']).iloc[0]
        assert not unit_match(['100. kg'], ['0. Taille unique'],
                              ['138. Sac (50kg)'], ['0. Taille unique']).iloc[0]

    def test_unit_identity_folds_case_padding_accents_and_mojibake(self):
        """Mali 2018-19 pads s07bq03b; CotedIvoire's 'Unite' arrives as mojibake."""
        assert unit_match(['       kg'], ['       Unite de taille unique'],
                          ['kg'], ['Taille unique']).iloc[0]
        assert unit_match(['Unité'], ['Petit'],
                          ['UnitÃ©'], ['Petit']).iloc[0]

    def test_no_options(self):
        """One construction per parquet: seven positional inputs, no defaults."""
        sig = inspect.signature(derive_ehcvm_purchase_value)
        assert list(sig.parameters) == [
            'quantity', 'quantity_unit', 'quantity_size', 'last_quantity',
            'last_unit', 'last_size', 'last_value']
        assert all(p.default is inspect.Parameter.empty for p in sig.parameters.values())

    def test_vectorised(self):
        out = derive_ehcvm_purchase_value(
            pd.Series([2.0, 3.0, 4.0]), pd.Series(['Kg', 'Kg', 'Bol']),
            pd.Series(['Petit'] * 3), pd.Series([5.0, 0.0, 2.0]),
            pd.Series(['Kg', 'Kg', 'Sachet']), pd.Series(['Petit'] * 3),
            pd.Series([1000.0, 500.0, 300.0]))
        assert isinstance(out, np.ndarray)
        assert out[0] == pytest.approx(400.0)
        assert np.isnan(out[1]) and np.isnan(out[2])


# ---------------------------------------------------------------------------
# static: the twelve wirings
# ---------------------------------------------------------------------------

class TestConfig:
    @pytest.mark.parametrize('country,wave', CELLS)
    def test_expenditure_is_no_longer_wired_to_s07bq08(self, country, wave):
        """The defect itself: `Expenditure: s07bq08` must not reappear."""
        assert not re.search(r'^\s*Expenditure:\s*s07bq08\s*$',
                             _yaml(country, wave), re.MULTILINE)

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_every_raw_input_is_bound(self, country, wave):
        y = _yaml(country, wave)
        for name, var in MYVARS.items():
            assert re.search(rf'^\s*{name}:\s*{var}\s*$', y, re.MULTILINE), (name, var)

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_the_hook_calls_the_shared_derivation(self, country, wave):
        m = _mapping(country, wave)
        # Re-pinned GH #1224: the three hooks that sweep mojibake after this
        # call also pass their repair as `decode=` (test_ehcvm_unit_size.py).
        # Re-pinned GH #1452: the four countries' hooks call the wrapper that adds the
        # unit weight (test_ehcvm_unit_weights.py), which calls the same function.
        assert re.search(r'_food_acquired_ehcvm\(df, FOOD_ACQUIRED_DERIVATION(,\s*'
                         r'decode=_decode_mojibake)?\)', m) or re.search(
            rf"_food_acquired_with_unit_weights\(\s*df, FOOD_ACQUIRED_DERIVATION, "
            rf"wave='{wave}'(,\s*decode=_decode_mojibake)?\)", m)
        assert f"_derivation_key('{country}')" in m
        assert 'def inputs_food_acquired(wave):' in m

    def test_the_shared_function_is_not_copied_into_a_country(self):
        """One function, eight registrations -- not eight copies."""
        offenders = [str(p) for p in countries_root().glob('*/**/_/*.py')
                     if 'def derive_ehcvm_purchase_value' in p.read_text(encoding='utf-8')]
        assert not offenders, offenders


# ---------------------------------------------------------------------------
# static: the eight registry entries
# ---------------------------------------------------------------------------

class TestRegistry:
    @pytest.mark.parametrize('country', sorted(WAVES))
    def test_the_entry_is_complete(self, country):
        r = derivation_records(country)[derivation_key(country)]
        assert r.waves == WAVES[country]
        assert r.columns == ['Expenditure']
        assert r.rows == {'s': 'purchased'}
        assert r.function == FUNCTION
        assert r.raw_variables == RAW_VARIABLES
        assert 'modelling-choice' in r.bases          # the gift term is named
        assert r.validated_against and 'conso' in r.validated_against
        assert r.contents and 'one row, two windows' in r.contents

    @pytest.mark.parametrize('country', sorted(WAVES))
    def test_both_callables_resolve(self, country):
        r = derivation_records(country)[derivation_key(country)]
        assert callable(resolve_callable(r.function))
        assert callable(resolve_callable(r.inputs))

    def test_eight_entries_share_one_function(self):
        fns = {derivation_records(c)[derivation_key(c)].function for c in WAVES}
        assert fns == {FUNCTION}

    def test_the_key_is_per_country_not_framework_level(self):
        """An empty country slot would claim all 40 countries; only 8 are EHCVM."""
        from lsms_library.derivations import framework_records
        assert not any('7day-purchase' in k for k in framework_records())
        assert set(WAVES) == set(EHCVM_COUNTRIES)

    @pytest.mark.parametrize('country', sorted(WAVES))
    def test_the_contents_pointer_resolves(self, country):
        text = (countries_root() / country / '_' / 'CONTENTS.org').read_text(encoding='utf-8')
        assert 'one row, two windows' in text
        assert '#876' in text


# ---------------------------------------------------------------------------
# data-gated
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def built():
    import lsms_library as ll
    out = {}

    def get(country):
        if country not in out:
            try:
                out[country] = ll.Country(country).food_acquired()
            except Exception as e:            # pragma: no cover - no microdata
                pytest.skip(f'{country} food_acquired not buildable here: {e}')
        return out[country]
    return get


@pytest.mark.requires_s3
@pytest.mark.slow
class TestDelivered:
    @pytest.mark.parametrize('country,wave', CELLS)
    def test_the_key_is_on_every_purchased_row_of_the_wave_and_nowhere_else(
            self, built, country, wave):
        fa = built(country)
        assert 'Derivation' in fa.columns
        x = fa.xs(wave, level='t', drop_level=False)
        s = x.index.get_level_values('s').astype(str)
        # GH #1452: a 2018-19/2021-22 row of four countries can carry a second key, the
        # unit weight's, on any source; this test is about the #876 key.
        got = x['Derivation'].fillna('').str.contains(derivation_key(country), regex=False).to_numpy()
        assert (got == (s == 'purchased')).all()
        keys = set(x['Derivation'].dropna().str.split('+').explode())
        # GH #1708: Niger 2018-19's purchased rows built from a computed s07bq07a also
        # carry that flag, and the key of their revaluation at a local median.
        flags = {'Niger::food_acquired::computed-last-purchase-quantity',
                 'Niger::food_acquired::flagged-purchase-local-median'} \
            if (country, wave) == ('Niger', '2018-19') else set()
        assert keys - {derivation_key(country)} <= {
            f'{country}::food_acquired::nsu-national-unit-weight'} \
            | OTHER_KEYS.get((country, wave), set()) | flags

    @pytest.mark.parametrize('country', sorted(NON_EHCVM_WAVES))
    def test_earlier_waves_carry_only_their_own_derivations(self, built, country):
        fa = built(country)
        for wave in NON_EHCVM_WAVES[country]:
            x = fa.xs(wave, level='t', drop_level=False)
            # EAC-I marks retained missing codes (#2482). Neither this
            # wave nor Burkina Faso 2014 uses an EHCVM derivation.
            keys = x['Derivation'].dropna()
            if (country, wave) == ('Mali', '2014-15'):
                assert len(keys) == 150
                assert set(keys) == {'Mali::food_acquired::coded-acquisition'}
            else:
                assert keys.empty, wave

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_expenditure_over_quantity_is_a_unit_value(self, built, country, wave):
        """The point of the fix: the two numbers on the row refer to the same
        thing, so E/Q is the last purchase's price per unit -- finite and
        positive on every row that carries a value."""
        x = built(country).xs(wave, level='t', drop_level=False)
        p = x.xs('purchased', level='s')
        v = p[p['Expenditure'].notna() & (p['Expenditure'] > 0)]
        assert len(v) > 0
        ratio = v['Expenditure'] / v['Quantity']
        assert np.isfinite(ratio).all() and (ratio > 0).all()

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_some_rows_are_NA_because_the_units_differ(self, built, country, wave):
        """The NA arm is live in every wave -- 4% to 21% of purchase rows."""
        x = built(country).xs(wave, level='t', drop_level=False)
        p = x.xs('purchased', level='s')
        assert p['Expenditure'].isna().any()

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_the_served_total_is_no_longer_the_raw_s07bq08_total(self, built, country, wave):
        x = built(country).xs(wave, level='t', drop_level=False)
        total = float(x.xs('purchased', level='s')['Expenditure'].sum())
        before = BEFORE_SUM[(country, wave)]
        after, _ = AFTER[(country, wave)]
        assert total != pytest.approx(before, rel=1e-4)
        assert 0.4 * before < total < before      # a strict subset, revalued
        assert total == pytest.approx(after, rel=1e-6)

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_gifts_are_served_as_inkind_rows_with_no_value(self, built, country, wave):
        """`s07bq05` used to be read nowhere.  It is now its own `s` row, in the
        consumption unit, and it carries NO Expenditure: the survey asks no
        value for a gift, and UEMOA's depan(Don) is an imputation at the
        purchase unit value (reproduced within 1% for 99.7% of 1,255 Togo rows
        and 100% of 149 Guinea-Bissau rows), which we check and do not serve."""
        x = built(country).xs(wave, level='t', drop_level=False)
        inkind = x.xs('inkind', level='s')
        _, n = AFTER[(country, wave)]
        assert len(inkind) == n
        assert inkind['Expenditure'].isna().all()
        # GH #1697: Cote d'Ivoire 2021-22's H rows are served with no quantity, and only those.
        withheld = inkind['Derivation'].fillna('').str.contains('withheld', regex=False)
        assert (inkind.loc[~withheld, 'Quantity'] > 0).all()
        assert inkind.loc[withheld, 'Quantity'].isna().all()
        # A reported quantity, not a derivation of it.  GH #1452: its kilograms can be.
        assert not inkind['Derivation'].fillna('').str.contains(derivation_key(country), regex=False).any()

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_own_production_is_untouched_and_valueless(self, built, country, wave):
        """`s='produced'` already carried s07bq04 with no Expenditure; the gift
        rows get the identical treatment, and this side must not have moved."""
        produced = built(country).xs(wave, level='t', drop_level=False) \
                                 .xs('produced', level='s')
        assert len(produced) > 0
        assert produced['Expenditure'].isna().all()
        # GH #1452: the unit weight's key can be on this row; the #876 key cannot.
        assert not produced['Derivation'].fillna('').str.contains(derivation_key(country), regex=False).any()

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_every_size_suffix_is_the_countrys_own(self, built, country, wave):
        """GH #1224: sized rows exist in every cell, and a served `u` never ends
        in a parenthesis that is neither a size of this instrument nor part of
        the unit's own name.  The rule, not a count."""
        x = built(country).xs(wave, level='t', drop_level=False)
        labels = pd.Series(x.index.get_level_values('u')).dropna().astype(str).unique()
        ends = {lab: m.group(1) for lab in labels
                if (m := re.search(r' \(([^()]*)\)$', lab))}
        sized = {lab for lab, inner in ends.items() if inner in SIZES[country]}
        stray = {lab for lab, inner in ends.items()
                 if lab not in sized and not _UNITS_OWN_PARENTHESIS.match(inner)}
        assert not stray, sorted(stray)
        assert sized, f'{country} {wave} serves no sized unit'

    def test_a_guard_raised_in_the_build_reaches_the_caller(self, monkeypatch):
        """GH #1224: the guard's instruction must survive the derived path, which
        used to read a ValueError as a failed build and report "Could not materialize".
        LSMS_NO_CACHE makes the build run, so the hook is really reached."""
        import lsms_library as ll
        from lsms_library import ehcvm
        real = ehcvm.served_unit_labels

        def moved(country, values):
            return np.asarray([{'Tas (Petit)': 'Tas'}.get(v, v)
                               for v in real(country, values)], dtype=object)
        monkeypatch.setattr(ehcvm, 'served_unit_labels', moved)
        monkeypatch.setenv('LSMS_NO_CACHE', '1')
        for table in ('food_acquired', 'food_prices', 'food_quantities', 'food_expenditures'):
            with pytest.raises(ehcvm.UnitSizeLabelError, match='would relabel'):
                getattr(ll.Country('Togo'), table)()

    @pytest.mark.parametrize('country,wave', CELLS)
    def test_inputs_join_to_the_served_rows(self, built, country, wave):
        """Every served purchased row has its raw 7B answers under the same
        (t, i, j).  All twelve cells, not just Togo: `derivation_inputs`
        re-keys `i` through `updated_ids`, and `inputs_last_purchase` has to
        reproduce the served path's INDEX rewrites as well -- three waves sweep
        value-label mojibake out of `j` after the reshape, and skipping that
        left 80,563 of CotedIvoire's 218,224 keys (37%) and 164 of
        Guinea-Bissau's unjoinable.  A wave that adds a fourth kind of index
        rewrite must fail here, not unjoin quietly."""
        import lsms_library as ll
        c = ll.Country(country)
        key = derivation_key(country)
        try:
            raw = c.derivation_inputs(key, wave=wave)
        except Exception as e:                # pragma: no cover - no microdata
            pytest.skip(f'{country} {wave} sources not available here: {e}')
        assert list(raw.columns) == RAW_VARIABLES
        assert list(raw.index.names) == ['t', 'i', 'j']
        served = built(country).xs(wave, level='t', drop_level=False)
        served = served[served['Derivation'].fillna('').str.contains(key, regex=False)]
        served_k = set(served.reset_index().set_index(['t', 'i', 'j']).index)
        missing = served_k - set(raw.index)
        assert not missing, (
            f'{len(missing)} of {len(served_k)} served purchased keys have no '
            f'raw answers: {sorted(missing)[:3]}')

    def test_attrs_summary_counts_the_labelled_rows(self, built):
        fa = built('Togo')
        summ = fa.attrs['derivations']['Togo'][derivation_key('Togo')]
        assert summ['in'] == 'food_acquired'
        assert summ['rows'] == int(fa['Derivation'].notna().sum()) > 0
        assert summ['columns'] == ['Expenditure']

    def test_derived_tables_survive_the_string_column(self, built):
        """The derived food tables must not be asked to reduce `Derivation`."""
        import lsms_library as ll
        c = ll.Country('Togo')
        fe = c.food_expenditures()
        fq = c.food_quantities(units='units')
        assert 'Derivation' not in fe.columns and 'Derivation' not in fq.columns
        assert len(fe) > 0 and len(fq) > 0
