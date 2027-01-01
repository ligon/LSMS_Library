"""GH #2485, second ruling of 2026-12-31: a sack of mineral fertiliser is 50 kg.

Scope of the ruling: applied Section 16B lines of urea, phosphates, NPK and
DAP and other inorganic fertiliser (``s16bq01`` 3 to 6).  In 2018-19 those
recorded in the unsized ``Sac`` (632 lines); in 2021-22 those under use code 2
(``Sac Gros``) that the #2485 classifier calls likely sacks (129 lines).  Seed,
organic and phytosanitary sacks, ``Sac moyen``, ``Sac Petit`` and the lines
the classifier leaves ambiguous are outside it.

Two tiers:
  1. Invented frames (always run): the scope of the rule and its refusals.
  2. ``@pytest.mark.requires_s3``: the released files, by wave.  Lines
     affected, ``nitrogen_kg``, its partial-plot counts, and the lines that
     must not move.  ``fertilizer_rate`` has no plot to join for Senegal's
     household-grain table, before as after; that is checked too.
"""
from __future__ import annotations

from hashlib import sha256
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _senegal_2021_sac_gros_audit as aud, transformations
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.countries.Senegal._ import s16b_2021 as adapter
from tests.test_gh2485_senegal_2021_sac_gros import _private, _synthetic_s16b_and_s16a

KEY = 'Senegal::plot_inputs::fertiliser-sack-stated-50kg'
UNIT = 'Sac (50 kg)'
INDEX = ['t', 'i', 'input', 'crop', 'u']


def test_the_key_the_label_and_the_input_codes():
    assert adapter.SACK_50KG_KEY == KEY and adapter.SACK_50KG_UNIT == UNIT
    # Urea, phosphates, NPK, DAP and other inorganic: the classifier's group.
    assert tuple(adapter.MINERAL_FERTILISER_CODES) == (3, 4, 5, 6)
    assert set(adapter.MINERAL_FERTILISER_CODES) == set(aud.MINERAL_FERTILIZER_CODES)
    assert [adapter.INPUT_CARD[code] for code in adapter.MINERAL_FERTILISER_CODES] == [
        'Engrais inorganiques - Urée', 'Engrais inorganiques - Phosphates',
        'Engrais inorganiques - NPK/Formule unique', 'DAP et autres engrais inorganiques']
    # The transforms read the weight off the label.
    assert transformations._parse_explicit_metric(UNIT) == 50.0
    for recorded in ('Sac', 'Sac Gros', 'Sac moyen', 'Sac Petit'):
        assert transformations._parse_explicit_metric(recorded) is None


def test_2018_scope_is_mineral_fertiliser_with_a_positive_quantity_in_sac():
    codes = [3, 4, 5, 6, 3, 3, 3, 1, 2, 7, 11, 21, 5]
    units = ['Sac'] * 4 + ['Kg', 'Sac', 'Sac', 'Sac', 'Sac', 'Sac', 'Sac', 'Sac', 'Tonne']
    amount = [2, 1, 3, .5, 100, np.nan, 0, 4, 4, 1, 2, 2, 1]
    got = adapter.mineral_fertiliser_sacks(codes, units, amount, recorded_unit='Sac')
    # Urea, phosphate, NPK and DAP sacks.  Not: kilograms, a blank or zero
    # quantity, manure, household refuse, a pesticide, seed, a tonne.
    assert got.tolist() == [True] * 4 + [False] * 9


def _frame():
    rows = [
        ('1', 'Urea', '(not crop-specific)', 'Sac', 2., 100., 'Kg', pd.NA),
        ('1', 'NPK', '(not crop-specific)', 'Sac', 3., pd.NA, pd.NA,
         '::plot_inputs::purchase-in-50kg-sacks'),
        ('1', 'Seed', 'Arachide', 'Sac', 2., pd.NA, pd.NA, pd.NA),
        ('2', 'Urea', '(not crop-specific)', 'Kg', 50., 50., 'Kg', pd.NA),
        ('2', 'Phosphate', '(not crop-specific)', 'Sac', 1., pd.NA, pd.NA, pd.NA),
        ('2', 'Organic manure', '(not crop-specific)', 'Sac', 9., pd.NA, pd.NA, pd.NA),
    ]
    frame = pd.DataFrame(rows, columns=['i', 'input', 'crop', 'u', 'Quantity',
                                        'Quantity_purchased', 'Unit_purchased', 'Derivation'])
    frame['t'] = '2018-19'
    frame['Quantity'] = frame['Quantity'].astype('Float64')
    frame['Derivation'] = frame['Derivation'].astype('string')
    return frame.set_index(INDEX)


def test_selected_sacks_take_the_stated_label_and_nothing_else_moves():
    frame = _frame()
    before = frame.copy()
    selected = np.array([True, True, False, False, True, False])
    out = adapter.derive_fertiliser_sack_50kg(frame, selected, recorded_unit='Sac')
    pd.testing.assert_frame_equal(frame, before)  # the input is not changed
    assert out.index.get_level_values('u').tolist() == [UNIT, UNIT, 'Sac', 'Kg', UNIT, 'Sac']
    for name in ('t', 'i', 'input', 'crop'):
        assert out.index.get_level_values(name).equals(frame.index.get_level_values(name))
    # The count of sacks and the purchase stay as recorded.
    for column in ('Quantity', 'Quantity_purchased', 'Unit_purchased'):
        assert out[column].reset_index(drop=True).equals(frame[column].reset_index(drop=True))
    keys = out['Derivation'].tolist()
    assert keys[0] == KEY and keys[4] == KEY
    assert keys[1].split('+') == ['::plot_inputs::purchase-in-50kg-sacks', KEY]
    assert all(pd.isna(keys[n]) for n in (2, 3, 5))
    # nitrogen_kg reads 50 kg per sack: urea 2 x 50 x 0.46, NPK 3 x 50 x 0.17,
    # and household 2's 50 kg of urea; phosphate carries no nitrogen.
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        was = transformations.nitrogen_kg(frame)['Nitrogen_kg']
        now = transformations.nitrogen_kg(out)['Nitrogen_kg']
        assert transformations.seed_kg(out).equals(transformations.seed_kg(frame))
    assert was.to_dict() == {('2018-19', '2'): 23.0}
    assert now.to_dict() == pytest.approx({('2018-19', '1'): 46.0 + 25.5, ('2018-19', '2'): 23.0})


def test_a_frame_without_a_derivation_column_gets_one():
    frame = _frame().drop(columns='Derivation')
    out = adapter.derive_fertiliser_sack_50kg(
        frame, np.array([True] + [False] * 5), recorded_unit='Sac')
    assert out['Derivation'].tolist()[0] == KEY and out['Derivation'].isna().sum() == 5
    assert str(out['Derivation'].dtype) == 'string'


@pytest.mark.parametrize('change, selected', [
    ('other unit', [False, False, False, True, False, False]),   # recorded in Kg
    ('blank quantity', [True, False, False, False, False, False]),
    ('zero quantity', [True, False, False, False, False, False]),
    ('earlier use correction', [True, False, False, False, False, False]),
    ('stamped twice', [True, False, False, False, False, False]),
    ('short selection', [True, False]),
])
def test_refusals(change, selected):
    frame = _frame()
    first = frame.index[0]
    if change == 'blank quantity':
        frame.loc[first, 'Quantity'] = pd.NA
    elif change == 'zero quantity':
        frame.loc[first, 'Quantity'] = 0.
    elif change == 'earlier use correction':
        frame.loc[first, 'Derivation'] = '::plot_inputs::use-in-50kg-sacks'
    elif change == 'stamped twice':
        frame.loc[first, 'Derivation'] = KEY
    with pytest.raises(adapter.S16b2021Error, match='50 kg sack'):
        adapter.derive_fertiliser_sack_50kg(frame, np.array(selected), recorded_unit='Sac')


def test_a_label_that_would_merge_two_lines_is_refused():
    frame = _frame().reset_index()
    frame.loc[1, 'input'] = 'Urea'
    frame.loc[1, 'u'] = UNIT
    with pytest.raises(adapter.S16b2021Error, match='merge distinct'):
        adapter.derive_fertiliser_sack_50kg(
            frame.set_index(INDEX), np.array([True] + [False] * 5), recorded_unit='Sac')


@pytest.fixture
def invented_2021(monkeypatch):
    """The 2021-22 mechanism on an invented file with hand-set classes.

    Classes: 1 likely kilograms, 2 likely sacks, 3 ambiguous, +4 an unresolved
    purchase.  Rows 12 on are the invented use-code-2 lines; the last row is a
    ``Sac moyen`` use.  Likely sacks: NPK (13, 14), urea (18), millet seed
    (20), manure (24).  Ambiguous: urea (16), maize seed (21), manure (23).
    """
    raw, plots = _synthetic_s16b_and_s16a()
    extra = raw.iloc[[0]].assign(menage=90, s16bq03b=3, s16bq09a=1., s16bq09c=5000.)
    raw = pd.concat([raw, extra], ignore_index=True)
    monkeypatch.setattr(aud, '_default_gh2214_senegal_2021_records',
                        lambda: (frozenset([15]), frozenset([13])))
    marks = [0] * 12 + [1, 2, 2, 5, 7, 1, 2, 3, 2, 3, 1, 3, 2, 1, 0] + [4]
    monkeypatch.setattr(aud, 'classify_sac_gros_lines', lambda *a, **k: pd.DataFrame({
        'record_1based': [n + 1 for n, m in enumerate(marks) if m % 4],
        'grappe': [raw.grappe[n] for n, m in enumerate(marks) if m % 4],
        'menage': [raw.menage[n] for n, m in enumerate(marks) if m % 4],
        's16bq01': [raw.s16bq01[n] for n, m in enumerate(marks) if m % 4],
        'classification': [{1: 'likely_kilograms', 2: 'likely_sacks', 3: 'open_ambiguous'}[m % 4]
                           for m in marks if m % 4],
        'in_gh2214_use_reviewed': False}))
    monkeypatch.setattr(aud, 'find_sack_priced_mineral_purchases', lambda *a, **k: pd.DataFrame({
        'record_1based': [n + 1 for n, m in enumerate(marks) if m >= 4],
        'grappe': [raw.grappe[n] for n, m in enumerate(marks) if m >= 4],
        'menage': [raw.menage[n] for n, m in enumerate(marks) if m >= 4],
        's16bq01': [raw.s16bq01[n] for n, m in enumerate(marks) if m >= 4],
        'in_gh2214_reviewed': False}))
    digest = sha256(bytes(marks))
    selected = raw.loc[np.array(marks) != 0, ['grappe', 'menage', 's16bq01']]
    digest.update(selected.to_numpy(dtype='<i8').tobytes())
    monkeypatch.setattr(adapter, '_DECISION_DIGEST', digest.hexdigest())
    rows = raw.copy()
    rows['u'] = raw.s16bq03b.map(adapter.USED_UNITS)
    rows['Unit_purchased'] = raw.s16bq09b.map({2: 'Kg'})
    rows['Derivation'] = pd.Series(pd.NA, index=raw.index, dtype='string')
    rows = rows.assign(i=rows.index.astype(str), t='2021-22', input='Input', crop='Crop',
                       Quantity=rows.s16bq03a, Quantity_purchased=rows.s16bq09a,
                       Value_purchased=rows.s16bq09c).set_index(adapter.INDEX)
    return rows, raw, plots


def test_2021_only_mineral_likely_sacks_are_stated(invented_2021):
    frame, raw, plots = invented_2021
    out = adapter.derive_sac_gros(frame, raw, plots).reset_index()
    stated = out['Derivation'].str.contains(KEY, regex=False, na=False)
    # NPK, NPK and urea likely sacks.  The seed (20) and manure (24) likely
    # sacks, every ambiguous line and the Sac moyen use keep the card's unit.
    assert out.index[stated].tolist() == [13, 14, 18]
    assert out.loc[stated, 's16bq01'].tolist() == [5, 5, 3]
    assert out.loc[stated, 'u'].eq(UNIT).all() and out.loc[stated, 'u_native'].eq('Sac Gros').all()
    assert out.loc[~stated, 'u'].ne(UNIT).all()
    assert out.loc[[20, 24, 16, 21, 23], 'u'].eq('Sac Gros').all()
    assert out.loc[27, 'u'] == 'Sac moyen' and out.loc[27, 'u_native'] == 'Sac moyen'
    # Quantities, purchases and payments are the frame's own.
    before = frame.reset_index()
    for column in ('Quantity', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased',
                   's16bq03a', 's16bq03b'):
        pd.testing.assert_series_equal(out[column], before[column])
    # A likely sack with an unresolved purchase keeps that flag beside the weight.
    assert not out.loc[stated, 'Purchase_sack_price_unresolved'].any()
    assert out.loc[15, 'Purchase_sack_price_unresolved'] and out.loc[15, 'u'] == 'Kg'


def test_2021_a_sack_already_corrected_under_2214_is_refused(invented_2021):
    frame, raw, plots = invented_2021
    frame = frame.copy()
    frame.iloc[13, frame.columns.get_loc('Derivation')] = '::plot_inputs::use-from-plot-sacks'
    with pytest.raises(adapter.S16b2021Error, match='50 kg sack'):
        adapter.derive_sac_gros(frame, raw, plots)


def test_the_history_scenarios_start_from_the_use_card(invented_2021):
    frame, raw, plots = invented_2021
    served = adapter.derive_sac_gros(frame, raw, plots)
    classified = aud.classify_sac_gros_lines(raw, plots)
    current = aud.apply_classification_scenario(served, classified, scenario='current')
    assert (current.index.get_level_values('u') == UNIT).sum() == 3
    for scenario in ('before_2485_units', 'likely_kg_amb_unchanged'):
        prior = aud.apply_classification_scenario(served, classified, scenario=scenario)
        assert UNIT not in set(prior.index.get_level_values('u'))
    assert aud.apply_classification_scenario(
        served, classified, scenario='before_2485_units').index.equals(frame.index)


# ---------------------------------------------------------------------------
# The released files
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
@_private
def served():
    country = ll.Country('Senegal')
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        frame = country.plot_inputs()
        nitrogen = transformations.nitrogen_kg(frame)
        seed = transformations.seed_kg(frame)
    return country, frame, nitrogen, seed


def _flat(frame, wave):
    flat = frame.reset_index()
    return flat.loc[flat['t'].eq(wave)].reset_index(drop=True)


@pytest.mark.requires_s3
class TestReleasedFiles:
    @_private
    def test_lines_affected_by_wave_and_input(self, served):
        _, frame, _, _ = served
        flat = frame.reset_index()
        stated = flat['Derivation'].str.contains(KEY, regex=False, na=False)
        assert stated.groupby(flat['t']).sum().to_dict() == {'2018-19': 632, '2021-22': 129}
        # The label is this derivation's and nobody else's.
        assert np.array_equal(flat['u'].eq(UNIT).to_numpy(dtype=bool), stated.to_numpy(dtype=bool))
        counts = flat.loc[stated].groupby(['t', 'input']).size().to_dict()
        assert counts == {
            ('2018-19', 'Urea'): 255, ('2018-19', 'NPK'): 260, ('2018-19', 'DAP'): 65,
            ('2018-19', 'Phosphate'): 52,
            ('2021-22', 'Urea'): 57, ('2021-22', 'NPK'): 59,
            ('2021-22', 'DAP et autres engrais inorganiques'): 9, ('2021-22', 'Phosphate'): 4}
        sacks = flat.loc[stated].groupby(['t', 'input'])['Quantity'].sum().to_dict()
        assert sacks == pytest.approx({
            ('2018-19', 'Urea'): 1045.5, ('2018-19', 'NPK'): 1469.6, ('2018-19', 'DAP'): 384.0,
            ('2018-19', 'Phosphate'): 202.0,
            ('2021-22', 'Urea'): 213.0, ('2021-22', 'NPK'): 384.0,
            ('2021-22', 'DAP et autres engrais inorganiques'): 23.0,
            ('2021-22', 'Phosphate'): 5.0})
        assert flat.loc[stated, 'Quantity'].gt(0).all()
        late = flat['t'].eq('2021-22')
        assert flat.loc[stated & late, 'u_native'].eq('Sac Gros').all()
        assert flat.loc[stated & ~late, 'u_native'].isna().all()
        assert not flat.loc[stated, 'Derivation'].str.contains('::plot_inputs::use-').any()
        assert len(frame) == 19284 and frame.index.is_unique

    @_private
    def test_no_seed_organic_phytosanitary_medium_or_ambiguous_line_moves(self, served):
        _, frame, _, _ = served
        mineral = {'Urea', 'NPK', 'DAP', 'Phosphate', 'DAP et autres engrais inorganiques'}
        old = _flat(frame, '2018-19')
        assert old.groupby('u').size().to_dict() == {
            'Charrette': 1423, 'Gramme': 468, 'Kg': 6427, 'Litre': 528, 'Sac': 379,
            UNIT: 632, 'Tonne': 59}
        left = old.loc[old['u'].eq('Sac')]
        assert not left['input'].isin(mineral).any()
        assert left.groupby('input').size().to_dict() == {
            'Fungicide': 11, 'Herbicide': 6, 'Organic compost': 26, 'Organic manure': 121,
            'Pesticide': 17, 'Seed': 198}
        # u_native is a 2021-22 column.  In 2018-19 the stated label can only
        # have been `Sac`; derivation_inputs returns the code (tested below).
        assert old['u_native'].isna().all()

        new = _flat(frame, '2021-22')
        assert new.groupby(['u_native', 'u']).size().to_dict() == {
            ('Autre (à spécifier)', 'Autre (à spécifier)'): 721, ('Camion benne', 'Camion benne'): 5,
            ('Charrette asine', 'Charrette asine'): 1234,
            ('Charrette bovine', 'Charrette bovine'): 70, ('Kg', 'Kg'): 890,
            ('Panier', 'Panier'): 8, ('Sac Gros', 'Kg'): 4627, ('Sac Gros', UNIT): 129,
            ('Sac Gros', 'Sac Gros'): 731, ('Sac Petit', 'Sac Petit'): 333,
            ('Sac moyen', 'Sac moyen'): 592, ('Seau', 'Seau'): 28}
        path = countries_root() / 'Senegal/2021-22/Data'
        raw = get_dataframe(path / 's16b_me_sen2021.dta', convert_categoricals=False)
        plots = get_dataframe(path / 's16a_me_sen2021.dta', convert_categoricals=False)
        classes = aud.classify_sac_gros_lines(raw, plots)
        keys = ['grappe', 'menage', 's16bq01']
        native = pd.MultiIndex.from_frame(new[keys].astype('int64'))

        def members(rows):
            return native.isin(pd.MultiIndex.from_frame(rows[keys].astype('int64')))

        sacks = classes.loc[classes['classification'].eq('likely_sacks')]
        assert sacks.groupby('input_group').size().to_dict() == {
            'mineral_fertilizer': 129, 'organic': 39, 'phytosanitary': 1, 'seed': 30}
        stated = new['u'].eq(UNIT).to_numpy()
        assert np.array_equal(stated, members(sacks.loc[sacks['input_group'].eq('mineral_fertilizer')]))
        others = members(sacks.loc[sacks['input_group'].ne('mineral_fertilizer')])
        ambiguous = members(classes.loc[classes['classification'].eq('open_ambiguous')])
        assert others.sum() == 70 and ambiguous.sum() == 626
        assert new.loc[others | ambiguous, 'u'].eq('Sac Gros').all()
        # The count of sacks is the file's answer.
        assert new.loc[stated, 'Quantity'].astype('float64').equals(
            new.loc[stated, 's16bq03a'].astype('float64'))

    @_private
    def test_nitrogen_and_seed_by_wave(self, served):
        _, _, nitrogen, seed = served
        n = nitrogen['Nitrogen_kg']
        got = n.groupby('t').agg(['size', 'sum'])
        positive = n[n > 0].groupby('t').size()
        # Before: 932 households (909 positive) and 82,746.39 kg in 2018-19;
        # 767 (759) and 55,094.84 kg in 2021-22.
        assert (got.loc['2018-19', 'size'], positive['2018-19']) == (1318, 1288)
        assert got.loc['2018-19', 'sum'] == pytest.approx(122740.49, abs=0.02)
        assert (got.loc['2021-22', 'size'], positive['2021-22']) == (853, 844)
        assert got.loc['2021-22', 'sum'] == pytest.approx(63464.84, abs=0.02)
        # The increments are the sacks at 50 kg: urea 0.46, NPK 0.17, DAP 0.18.
        assert 50 * (1045.5 * .46 + 1469.6 * .17 + 384.0 * .18) == pytest.approx(39994.10)
        assert 50 * (213.0 * .46 + 384.0 * .17 + 23.0 * .18) == pytest.approx(8370.0)
        # No seed line is in scope.
        s = seed['Seed_kg'].groupby('t').agg(['size', 'sum'])
        assert s['size'].to_dict() == {'2018-19': 2430, '2021-22': 2212}
        assert s['sum'].to_dict() == pytest.approx({'2018-19': 381719.10, '2021-22': 300673.39},
                                                   abs=0.02)

    @_private
    def test_nitrogen_partial_plots_by_wave(self, served):
        _, _, nitrogen, _ = served
        record = nitrogen.attrs['nitrogen_partial_plots']
        waves = record['by_wave']
        # Before: 477 partial and 1,108 none with 598 lines lacking a unit
        # factor (2018-19); 394, 1,128 and 577 (2021-22).
        assert (waves['2018-19']['plots_partial'], waves['2018-19']['plots_none']) == (646, 724)
        assert waves['2018-19']['lines_omitted']['no_unit_factor'] == 18
        assert (waves['2021-22']['plots_partial'], waves['2021-22']['plots_none']) == (439, 1042)
        assert waves['2021-22']['lines_omitted']['no_unit_factor'] == 452
        assert (record['lines'], record['lines_used']) == (7011, 3189)
        assert (record['plots_served'], record['plots_partial'], record['plots_none']) == (
            2171, 1085, 1766)
        assert record['lines_omitted']['refused_organic'] == 3338

    @_private
    def test_fertilizer_rate_still_has_no_plot_to_join(self, served):
        country, frame, _, _ = served
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            with pytest.raises(ValueError, match="no 'plot_id' level"):
                transformations.fertilizer_rate(frame, country.plot_features())

    @_private
    def test_original_answers_come_back_on_the_served_keys(self, served):
        country, frame, _, _ = served
        replay = country.derivation_inputs(KEY)
        stated = frame['Derivation'].str.contains(KEY, regex=False, na=False)
        actual = frame.loc[stated].droplevel('v').reorder_levels(replay.index.names)
        assert len(replay) == 761 and replay.index.is_unique
        assert set(replay.index) == set(actual.index)
        aligned = actual.reindex(replay.index)
        assert replay['s16bq03a'].astype('float64').reset_index(drop=True).equals(
            aligned['Quantity'].astype('float64').reset_index(drop=True))
        assert replay['s16bq01'].isin([3, 4, 5, 6]).all()
        codes = replay.groupby(level='t')['s16bq03b'].unique().map(list).to_dict()
        assert codes == {'2018-19': [6], '2021-22': [2]}
        for wave, rows in (('2018-19', 632), ('2021-22', 129)):
            one = country.derivation_inputs(KEY, wave=wave)
            assert len(one) == rows and set(one.index.get_level_values('t')) == {wave}

    @_private
    def test_the_purchase_card_is_untouched(self, served):
        _, frame, _, _ = served
        flat = frame.reset_index()
        stated = flat.loc[flat['u'].eq(UNIT)]
        # The purchase card has no sack: most of these lines bought kilograms.
        assert stated.groupby('t')['Unit_purchased'].apply(lambda s: s.eq('Kg').sum()).to_dict() == {
            '2018-19': 554, '2021-22': 100}
        assert 'Sac (50 kg)' not in set(flat['Unit_purchased'].dropna())
        # Seven of the 2021-22 lines keep a purchase whose kilograms look like sacks.
        assert int(stated['Purchase_sack_price_unresolved'].fillna(False).sum()) == 7
