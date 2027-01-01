"""CS07 full-tiya price bases, with separate native diagnostics (GH #2636)."""
from __future__ import annotations

import inspect

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, _niger_diagnostics as nd
from lsms_library.countries.Niger._ import niger
from lsms_library.derivations import records_for
from tests._cs07_checks import private_cs07_check


WAVE = '2014-15'
KG = niger.CS07_TIYA_KG
BOWL = niger.CS07_TIYA_BOWL
WITHHELD = niger.CS07_TIYA_WITHHELD
KEY = ['v', 'variety', 'visit', 'obs']


def _quotes():
    """Fictitious prices and sites. Only questionnaire codes and units are real."""
    codes = ['7022', '7022', '7053', '7054', '7013', '7014', '7013', '7014']
    frame = pd.DataFrame({
        'v': [str(9100000 + i) for i in range(8)], 'variety': codes,
        'visit': [1] + [2] * 7, 'obs': 1, 'Price': np.arange(8) + 61.25,
        'Quantity': [48.75, 3., 3., 3., 1., 1., 1., 1.], 'u': 'Gramme',
        'second_entry_disagrees': False, 'Derivation': pd.array([pd.NA] * 8, dtype='string'),
    })
    # Keep a normal neighboring quote, a second variety sharing its food,
    # an unrelated kilogram, a sack, an exact threshold and two invalids.
    other = frame.iloc[[4, 4, 1, 1, 3, 5, 6]].copy()
    other['obs'] = [2, 2, 2, 3, 2, 2, 2]
    other['variety'] = ['7013', '7014', '7022', '7011', '7054', '7014', '7013']
    other['u'] = ['Gramme', 'Gramme', 'Kg', 'Gramme', 'Gramme', 'Gramme', 'Gramme']
    other['Quantity'] = [1650., 1825., 4., 51., 100., 0., 34.]
    other['Price'] = [32., 59., 41., 5., 3., 31., 0.]
    quotes = pd.concat([frame, other], ignore_index=True)
    quotes['j'] = quotes.variety.map(niger.CS07_TIYA_CEREALS).fillna('Other')
    return quotes


@pytest.fixture
def reviewed(monkeypatch):
    quotes = _quotes()
    digest = niger._reviewed_answers_digest(
        quotes.loc[:7, KEY + ['Price', 'Quantity']], 'Niger/2014-15/CS07/GH2636')
    monkeypatch.setattr(niger, '_CS07_TIYA_SHA256', digest)
    return quotes


@pytest.fixture
def grids(monkeypatch, reviewed):
    """Invent both CS07 visits with the original variable-name case."""
    from lsms_library import missing_codes

    codes = pd.DataFrame({
        'grappe': reviewed.v[:8].astype(int), 'numquest': 1, 'passage': reviewed.visit[:8],
        'cs07q01': reviewed.j[:8].map({'Mil': 1, 'Maïs en grain': 2, 'Sorgho': 3}),
        'cs07q02': reviewed.variety[:8].astype(int), 'cs07q03': 2,
        'cs07q04': reviewed.Price[:8], 'cs07q05': reviewed.Quantity[:8],
        'cs07q06': np.nan, 'cs07q07': np.nan, 'cs07q08': np.nan, 'cs07q09': np.nan,
    })
    codes.loc[4, ['cs07q06', 'cs07q07']] = [81.25, 1650.]  # same unit, ordinary slot
    labels = codes.assign(cs07q01=reviewed.j[:8].astype('string'),
                          cs07q02='Invented cereal', cs07q03='Gramme')

    def read(path, *, convert_categoricals):
        assert missing_codes._NATIVE.get()
        frame = labels if convert_categoricals else codes
        if str(path).endswith(niger._CS07_2014_P2):
            rename = {c: c.upper() for c in codes if c.startswith('cs07')}
            return frame.iloc[1:].reset_index(drop=True).rename(columns=rename)
        assert str(path).endswith(niger._CS07_FILES[WAVE][0][0])
        return frame.iloc[:1].copy()

    # The registry loads a separate country module by path. Use the same
    # invented digest there, or a refusal would prove nothing about Q01.
    access = records_for('Niger', 'community_prices')[KG].resolve('inputs')
    module = inspect.getmodule(access)
    monkeypatch.setattr(module, '_CS07_TIYA_SHA256', niger._CS07_TIYA_SHA256)
    monkeypatch.setattr(module.tools, 'get_dataframe', read)
    monkeypatch.setattr(module, '_community_prices_maps',
                        lambda dirs: ({'viande de boeuf': 'Beef'}, {}))
    return labels, codes


def _expand_grids(grids):
    labels, codes = grids
    mapping = {'viande de boeuf': 'Beef'}
    first = niger._community_price_triples(
        labels.iloc[:1], mapping, {}, niger.CS07_TRIPLES[WAVE], codes=codes.iloc[:1])
    second = niger._cs07_2014_visit2(labels.iloc[1:], codes.iloc[1:], mapping, {})
    return pd.concat([first, second.drop(columns='source_row')], ignore_index=True)


def _same_slots(left, right):
    """Both anti-joins must be empty, with one complete key on each side."""
    for frame in (left, right):
        if (frame.index.names != ['t', *KEY] or not frame.index.is_unique
                or frame.index.to_frame(index=False).isna().any().any()):
            return False
    return left.index.difference(right.index).empty and right.index.difference(left.index).empty


@pytest.mark.parametrize('dtype', ['object', 'string', 'category'])
def test_preferred_product_guard_checks_every_slot_before_either_route(reviewed, dtype):
    quotes = reviewed.astype({'j': dtype})
    assert niger.derive_cs07_tiya_weights(quotes, WAVE).Derivation.count() == 8
    for index in range(8):
        for replacement in (pd.NA, 'Other'):
            drift = quotes.copy()
            drift.loc[index, 'j'] = replacement
            with pytest.raises(AssertionError, match='2636'):
                niger.derive_cs07_tiya_weights(drift, WAVE)
    with pytest.raises(AssertionError, match='2636'):
        niger.derive_cs07_tiya_weights(quotes.drop(columns='j'), WAVE)


@pytest.mark.parametrize('row', [0, 1, 4], ids=['withheld', 'kg', 'bowl'])
@pytest.mark.parametrize('product', [pd.NA, 'Unrelated'])
def test_grid_product_drift_stops_all_three_input_routes(grids, row, product):
    grids[0].loc[row, 'cs07q01'] = product
    country = Country('Niger', preload_panel_ids=False)
    with pytest.raises(AssertionError, match='2636'):
        niger.derive_cs07_tiya_weights(_expand_grids(grids), WAVE)
    for key in (KG, BOWL, WITHHELD):
        with pytest.raises(AssertionError, match='2636'):
            country.derivation_inputs(key)


def test_grid_inputs_and_served_products_are_one_to_one_in_both_directions(grids):
    country = Country('Niger', preload_panel_ids=False)
    corrected = niger.derive_cs07_tiya_weights(_expand_grids(grids), WAVE)
    served = niger._finish_community_prices(corrected, WAVE).reset_index().set_index(['t', *KEY])
    assert len(served) == 9 and served.Derivation.count() == 8
    assert served.loc[served.Derivation.isna(), 'u'].tolist() == ['Gramme']
    for key in (KG, BOWL, WITHHELD):
        expected = served.loc[served.Derivation.eq(key)]
        inputs = country.derivation_inputs(key)
        pd.testing.assert_frame_equal(inputs, country.derivation_inputs(key, wave=WAVE))
        assert _same_slots(inputs, expected)
        assert not _same_slots(inputs.iloc[1:], expected)
        assert not _same_slots(inputs, expected.iloc[1:])
        assert not _same_slots(pd.concat([inputs, inputs.iloc[:1]]), expected)
        inputs = inputs.reindex(expected.index)
        assert inputs.j.equals(expected.j)
        assert inputs.Price.equals(expected.Price)
        assert inputs.Quantity.equals(expected.Quantity.fillna(expected.Quantity_native))
        prefix, other = ('cs07q', 'CS07Q') if key == WITHHELD else ('CS07Q', 'cs07q')
        assert inputs[prefix + '03'].eq(2).all()
        assert inputs[prefix + '05'].eq(inputs.Quantity).all()
        assert inputs.filter(regex='^' + other).isna().all().all()


def test_scope_is_the_exact_reviewed_set():
    with pytest.raises(AssertionError, match='2636'):
        niger.derive_cs07_tiya_weights(_quotes(), WAVE)
    for wave in ('2011-12', '2018-19', '2021-22'):
        pd.testing.assert_frame_equal(niger.derive_cs07_tiya_weights(_quotes(), wave), _quotes())
    for key in (KG, BOWL, WITHHELD):
        entry = records_for('Niger', 'community_prices')[key]
        assert entry['waves'] == [WAVE]
        assert entry.resolve().__name__ == 'derive_cs07_tiya_weights'
        assert callable(entry.resolve('inputs'))


@pytest.mark.parametrize('column,value', [
    ('v', '9200022'), ('v', '09100000'), ('variety', '7054'), ('visit', 2),
    ('obs', 3), ('Price', 80.125), ('Quantity', 42.5), ('u', 'Kg'),
    ('second_entry_disagrees', True), ('second_entry_disagrees', pd.NA),
    ('Derivation', niger.CS07_INFERRED_GRAMS),
])
def test_changed_or_contested_slots_require_review(reviewed, column, value):
    reviewed['second_entry_disagrees'] = reviewed['second_entry_disagrees'].astype('boolean')
    reviewed.loc[0, column] = value
    with pytest.raises(AssertionError, match='2636'):
        niger.derive_cs07_tiya_weights(reviewed, WAVE)


def test_new_missing_repeated_and_reassigned_candidates_require_review(reviewed):
    extra = reviewed.iloc[[0]].assign(v='9900011')
    collision = reviewed.iloc[[0]].assign(Quantity=1250.)
    swap = reviewed.copy()
    swap.loc[[1, 2], 'Price'] = swap.loc[[2, 1], 'Price'].to_numpy()
    augmented = [pd.concat([reviewed, rows], ignore_index=True)
                 for rows in (extra, collision, reviewed.iloc[[0]])]
    for changed in [*augmented, reviewed.iloc[1:], swap, reviewed.assign(t='2011-12')]:
        with pytest.raises(AssertionError, match='2636'):
            niger.derive_cs07_tiya_weights(changed, WAVE)


def test_slot_specific_corrections_and_originals(reviewed):
    original = reviewed.copy()
    corrected = niger.derive_cs07_tiya_weights(reviewed.sample(frac=1, random_state=15), WAVE)
    corrected = corrected.sort_index()
    assert reviewed.equals(original)
    assert corrected.loc[:7, 'Derivation'].tolist() == [WITHHELD] + [KG] * 3 + [BOWL] * 4
    assert corrected.loc[:7, 'u'].tolist() == ['Gramme'] + ['Kg'] * 3 + ['Tiya'] * 4
    assert pd.isna(corrected.loc[0, 'Quantity'])
    assert corrected.loc[8:, reviewed.columns].equals(original.loc[8:])
    assert corrected['Quantity_native'].notna().equals(corrected['Quantity'].isna())
    assert corrected['u_native'].notna().equals(corrected['u'].ne(original['u']))
    assert corrected['u_native'].fillna(corrected['u']).eq(original['u']).all()
    assert corrected['Quantity_native'].fillna(corrected['Quantity']).eq(original['Quantity']).all()
    assert corrected['Price'].equals(original['Price'])


def test_lookup_uses_only_metric_evidence_and_keeps_variety_weighting(reviewed):
    corrected = niger.derive_cs07_tiya_weights(reviewed, WAVE)
    before = corrected.copy()
    got = nd.full_tiya_cereal_lookup(corrected)
    assert corrected.equals(before)
    assert got['n_slots'].sum() == 6
    assert len(got) == 4
    assert got.loc[(WAVE, '9100001', 'Mil', 2), 'mass_kg'] == 3
    assert got.loc[(WAVE, '9100001', 'Mil', 2), 'price_per_kg'] == pytest.approx(62.25 / 3)
    pair = got.loc[(WAVE, '9100004', 'Maïs en grain', 2)]
    assert pair.n_varieties == pair.n_slots == 2
    assert pair.price_per_kg == pytest.approx((32 / 1.65 + 59 / 1.825) / 2)
    assert nd.full_tiya_cereal_lookup(corrected, min_quantity_g=100).equals(got)
    assert nd.full_tiya_cereal_lookup(corrected, min_quantity_g=2000).n_slots.sum() == 3
    assert nd.full_tiya_cereal_lookup(corrected, min_quantity_g=3001).empty
    native = nd.screen_full_tiya_cereal_grams(corrected)
    assert nd.full_tiya_cereal_lookup(native).equals(got)
    # An unreviewed reading stays on its original basis, even below the threshold.
    assert nd.full_tiya_cereal_lookup(reviewed).n_slots.sum() == 11


def test_each_variety_has_one_vote_in_the_price_lookup(reviewed):
    neighbor = reviewed.iloc[[8]].assign(obs=3, Price=232.)
    combined = pd.concat([reviewed, neighbor], ignore_index=True)
    corrected = niger.derive_cs07_tiya_weights(combined, WAVE)
    row = nd.full_tiya_cereal_lookup(corrected).loc[(WAVE, '9100004', 'Maïs en grain', 2)]
    assert row.n_varieties == 2 and row.n_slots == 3
    assert row.price_per_kg == pytest.approx(((32 + 232) / (2 * 1.65) + 59 / 1.825) / 2)


def test_native_screen_and_withholding_are_still_reproducible(reviewed):
    corrected = niger.derive_cs07_tiya_weights(reviewed, WAVE)
    before = corrected.copy()
    native = nd.screen_full_tiya_cereal_grams(corrected)
    assert len(native) == 11
    flagged = nd.flag_sub_100g_full_tiya_cereals(corrected)
    assert flagged.Quantity.tolist() == reviewed.loc[:7, 'Quantity'].tolist()
    assert flagged.loc[4, 'sibling_slots_n'] == 2
    assert flagged.loc[4, 'sibling_max_g'] == 1650
    assert flagged.loc[4, 'same_site_cereal_median_g'] == (1650 + 1825) / 2
    assert pd.isna(flagged.loc[0, 'same_site_cereal_median_g'])
    for visits in (None, (1,), (2,)):
        expected = nd.compare_full_tiya_withholding(reviewed, visits=visits)
        actual = nd.compare_full_tiya_withholding(corrected, visits=visits)
        for key in ('removed_cells', 'changed_cells'):
            pd.testing.assert_frame_equal(expected[key], actual[key])
        assert expected['flagged_slots'] == actual['flagged_slots']
        assert expected['max_abs_dlog_price_per_kg'] == actual['max_abs_dlog_price_per_kg']
    assert corrected.equals(before)
    with pytest.raises(ValueError, match='positive'):
        nd.screen_full_tiya_cereal_grams(corrected, threshold_g=0)
    with pytest.raises(ValueError, match='positive'):
        nd.full_tiya_cereal_lookup(corrected, min_quantity_g=-1)


@pytest.mark.parametrize('diagnostic', [nd.screen_full_tiya_cereal_grams,
                                        nd.full_tiya_cereal_lookup])
def test_review_evidence_cannot_be_partially_removed_or_misassigned(reviewed, diagnostic):
    corrected = niger.derive_cs07_tiya_weights(reviewed, WAVE)
    for data in (corrected, nd.flag_sub_100g_full_tiya_cereals(corrected)):
        for column in ('Derivation', 'Quantity_native', 'u_native'):
            with pytest.raises(ValueError, match='2636'):
                diagnostic(data.drop(columns=column))
        for i, column, value in ((0, 'Quantity_native', pd.NA), (1, 'u_native', pd.NA),
                                 (4, 'u_native', 'Kg'), (0, 'Derivation', pd.NA),
                                 (1, 'Derivation', BOWL), (4, 'Derivation', KG)):
            damaged = data.copy()
            damaged.loc[i, column] = value
            with pytest.raises(ValueError, match='2636'):
                diagnostic(damaged)
    # Partial *row* coverage is valid, as are untagged historical frames.
    diagnostic(corrected.iloc[[0]].drop(columns='u_native'))
    diagnostic(corrected.iloc[[1]].drop(columns='Quantity_native'))
    diagnostic(reviewed.drop(columns='Derivation'))
    diagnostic(reviewed.assign(Derivation=niger.CS07_INFERRED_GRAMS))
    assert diagnostic(corrected.drop(columns='Derivation'), waves=[]).empty


def test_wave_country_and_historical_form_scope(reviewed):
    corrected = niger.derive_cs07_tiya_weights(reviewed, WAVE)
    foreign = corrected.assign(country='Other')
    feature = corrected.assign(country='Niger').set_index('country')
    both = pd.concat([feature, foreign.set_index('country')])
    for diagnostic in (nd.screen_full_tiya_cereal_grams, nd.full_tiya_cereal_lookup):
        pd.testing.assert_frame_equal(diagnostic(feature, waves=WAVE),
                                      diagnostic(feature, waves=[WAVE]))
        assert not diagnostic(feature, waves=WAVE).empty
        assert diagnostic(feature, waves='2011-12').empty
        for frame in (both, foreign):
            with pytest.raises(ValueError, match='Niger'):
                diagnostic(frame)
    # A tag cannot authorize kilograms in an earlier wave.
    prior = corrected.assign(t='2011-12')
    assert nd.full_tiya_cereal_lookup(prior, waves=None).n_slots.sum() == 3
    slots = reviewed.iloc[[8, 8]].assign(obs=[1, 4], Quantity=[100., 350.])
    pooled = nd.screen_full_tiya_cereal_grams(slots)
    assert pooled.sibling_slots_n.tolist() == [2, 2]
    assert pooled.sibling_max_g.tolist() == [350., 350.]


@pytest.mark.parametrize('invalid', [0., -1., np.nan, np.inf, -np.inf])
def test_thresholds_must_be_positive_and_finite_before_any_read(monkeypatch, invalid):
    monkeypatch.setattr(nd, 'get_dataframe', lambda *a, **k: pytest.fail('unexpected read'))
    with pytest.raises(ValueError, match='positive'):
        nd.screen_full_tiya_cereal_grams(_quotes(), threshold_g=invalid)
    with pytest.raises(ValueError, match='positive'):
        nd.full_tiya_cereal_lookup(_quotes(), min_quantity_g=invalid)
    with pytest.raises(ValueError, match='positive'):
        nd.inspect_cs07_neighbor_slots(threshold_g=invalid)


def _held_checks():
    """Return aggregate checks only. Do not return frames in assertion traces."""
    country = Country('Niger', preload_panel_ids=False)
    prices = country.community_prices(waves=['2011-12', WAVE])
    earlier = nd.screen_full_tiya_cereal_grams(prices, waves=['2011-12'])
    native = nd.screen_full_tiya_cereal_grams(prices)
    flagged = native.loc[native['sub_threshold_gram']]
    keys = ['t', *KEY]
    neighbors = nd.inspect_cs07_neighbor_slots(WAVE).rename(columns={'slot': 'obs'})
    paired = flagged.merge(neighbors, on=keys, suffixes=('', '_raw'), validate='one_to_one')
    checks = {
        'coverage': prices.index.is_unique and len(prices) == 60046,
        'earlier': (earlier.groupby('visit').size().to_dict() == {1: 524, 2: 568}
                    and not earlier.sub_threshold_gram.any()
                    and nd.inspect_cs07_neighbor_slots('2011-12').empty),
        'native': native.groupby('visit').size().to_dict() == {1: 942, 2: 1133},
        'slots': (len(paired) == len(neighbors) == len(flagged) == 8
                  and not paired.second_entry_disagrees.fillna(True).any()
                  and paired.unit_code.eq(2).all()
                  and paired.Price.eq(paired.Price_raw).all()
                  and paired.Quantity.eq(paired.Quantity_raw).all()
                  and paired.has_gram_scale_sibling.sum() == 1
                  and paired.n_positive_sibling_slots.eq(0).sum() == 7),
    }
    current = prices.xs(WAVE, level='t').reset_index()
    cereal = current.loc[current.variety.isin(nd.FULL_TIYA_CEREAL_VARIETIES)]
    peers = cereal.loc[cereal.visit.eq(2) & cereal.u.eq('Kg') & cereal.u_native.isna()]
    triples = peers.loc[peers.Quantity.eq(3)]
    bowls = flagged.loc[flagged.Derivation.eq(BOWL)]
    earlier_bowls = cereal.loc[cereal.visit.eq(1) & cereal.u.eq('Tiya')
                               & cereal.Quantity.eq(1)]
    checks['comparison sites'] = (
        flagged.loc[flagged.visit.eq(2), 'v'].nunique() == 6
        and bowls.v.nunique() == 3 and bowls.v.isin(earlier_bowls.v).all()
    )
    checks['peer medians'] = (len(peers) == 103 and peers.Price.median() == 450
                              and len(triples) == 71 and triples.Price.median() == 350)
    source = prices.reset_index().set_index(keys)
    for key, count, unit, visit in ((KG, 3, 'Kg', 2), (BOWL, 4, 'Tiya', 2),
                                    (WITHHELD, 1, 'Gramme', 1)):
        served = source.loc[source.Derivation.eq(key)]
        inputs = country.derivation_inputs(key)
        restored = flagged.loc[flagged.Derivation.eq(key)].set_index(keys)
        checks[f'input {key}'] = (
            _same_slots(inputs, served) and _same_slots(inputs, restored)
            and inputs.equals(country.derivation_inputs(key, wave=WAVE))
        )
        inputs = inputs.reindex(served.index)
        checks[key] = (
            len(served) == count == prices.attrs['derivations']['Niger'][key]['rows']
            and flagged.Derivation.eq(key).sum() == count
            and served.index.get_level_values('visit').isin([visit]).all()
            and served.u.eq(unit).all()
            and served.Quantity.isna().eq(key == WITHHELD).all()
            and inputs.u.eq('Gramme').all()
            and inputs.j.astype('string').eq(served.j.astype('string')).fillna(False).all()
            and inputs.Price.equals(served.Price)
            and inputs.Quantity.equals(served.Quantity.fillna(served.Quantity_native))
            and inputs.u.equals(served.u_native.fillna(served.u))
        )
    for visits, removed in (((2,), 4), (None, 5)):
        diff = nd.compare_full_tiya_withholding(prices, visits=visits)
        checks[f'comparison {visits}'] = (
            diff['flagged_slots'] == (7 if visits else 8)
            and len(diff['removed_cells']) == removed
            and len(diff['changed_cells']) == 2
            and round(diff['max_abs_dlog_price_per_kg'], 2) == 7.40
        )
    effective = nd.full_tiya_cereal_lookup(prices)
    checks['effective'] = (len(effective) == 855 and effective.n_slots.sum() == 2070
                           and effective.equals(nd.full_tiya_cereal_lookup(native)))
    return [name for name, passed in checks.items() if not passed]


@pytest.mark.requires_s3
@private_cs07_check
def test_niger_held_cs07_bases():
    assert not _held_checks()
