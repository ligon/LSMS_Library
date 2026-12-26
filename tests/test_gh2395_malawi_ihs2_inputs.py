"""Malawi IHS2 input amounts and payments are answers to separate questions."""
from __future__ import annotations

import importlib.util
import sys
import warnings

import pandas as pd
import pytest

from lsms_library import Country
from lsms_library import crop_expenditures as ce
from lsms_library import transformations as tr
from lsms_library.local_tools import scan_script_data_refs
from lsms_library.paths import countries_root

WAVE = '2004-05'
ROOT = countries_root() / 'Malawi' / WAVE
PLOT = ROOT / '_' / 'plot_inputs.py'
FERT = 'Fertilizer (all types)?'
ORGANIC = 'Organic Fertilizer?'
SEED = 'Used purchased seed or seedlings?'
GATES = [FERT, ORGANIC, SEED]
NPK = 'NPK 23:21:0+4S Fertilizer'
O_FIELDS = ['o13', 'o14a', 'o14b', 'o14c', 'o14e', 'o14f', 'o14g', 'o15', 'o16', 'o17', 'o19']
R_FIELDS = ['r14', 'r16', 'r17', 'r18', 'r20']


def _load_reader():
    spec = importlib.util.spec_from_file_location('_ihs2_plot_inputs', PLOT)
    mod = importlib.util.module_from_spec(spec)
    # The wave entry point normally runs in a subprocess. Both it and
    # its local helper add directories to sys.path during import.
    path = sys.path.copy()
    missing = object()
    previous = sys.modules.pop('malawi', missing)
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.path[:] = path
        sys.modules.pop('malawi', None)
        if previous is not missing:
            sys.modules['malawi'] = previous
    return mod


@pytest.fixture(scope='module')
def reader():
    return _load_reader()


def test_reader_import_leaves_other_tests_their_original_module_and_path(monkeypatch):
    path = sys.path.copy()
    other = object()
    monkeypatch.setitem(sys.modules, 'malawi', other)
    _load_reader()
    assert sys.path == path and sys.modules['malawi'] is other
    monkeypatch.delitem(sys.modules, 'malawi')
    _load_reader()
    assert sys.path == path and 'malawi' not in sys.modules


def _plots(*rows, rainy=True):
    names = O_FIELDS if rainy else R_FIELDS
    frame = pd.DataFrame(rows, columns=names).astype('float64')
    return frame.assign(case_id='farm', plotid=frame.index + (1 if rainy else 21))


def _build(reader, o, r=None, filters=None):
    if r is None:
        r = _plots(rainy=False)
    if filters is None:
        filters = pd.DataFrame([dict(case_id='farm', o01=1, r02=1)])
    return reader.assemble(o, r, 'rainy', 'dimba', filters)


def test_plot_files_and_household_screens_are_in_the_build_hash():
    sources = {(PLOT.parent / path).resolve() for path in scan_script_data_refs(PLOT)
               if path.endswith('.dta')}
    assert sources == {ROOT / 'Data' / f'{k}.dta' for k in ('sec_o', 'sec_r', 'Filters')}
    assert all(path.with_suffix('.dta.dvc').is_file() for path in sources)


def test_a_payment_is_placed_once_and_a_use_amount_never_becomes_a_purchase(reader):
    o = _plots(
        dict(o13=1, o14a=1, o14b=7, o14c=2, o15=250, o16=2, o17=1, o19=35),
        dict(o13=1, o14a=2, o14b=3, o14c=1, o14e=4, o14f=8, o14g=2, o15=80),
    )
    r = _plots(dict(r14=1, r16=40, r17=1, r18=1, r20=60), rainy=False)
    frame = _build(reader, o, r)
    assert frame.index.is_unique and frame.index.names == [
        't', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']
    d = frame.reset_index().set_index(['plot_id', 'input'])
    assert d[['Purchased', 'Quantity_purchased', 'Improved']].isna().all(axis=None)
    assert len(d) == 10 and d.Value_purchased.notna().sum() == 5
    assert d.loc[('1', NPK), ['u', 'Quantity', 'Value_purchased']].tolist() == ['50 kg Bag', 7, 250]
    assert pd.isna(d.loc[('1', FERT), 'Value_purchased'])
    assert d.loc[('1', FERT), 'Applied'] and not d.loc[('1', ORGANIC), 'Applied']
    assert d.loc[('1', SEED), ['crop', 'Applied', 'Value_purchased']].tolist() == [
        'unknown_crop', True, 35]
    assert d.loc[('2', FERT), ['u', 'Applied', 'Value_purchased']].tolist() == ['Unknown', True, 80]
    assert d.loc[('2', 'DAP Fertilizer'), 'Quantity'] == 3
    assert d.loc[('2', 'Urea Fertilizer'), 'Quantity'] == 8
    assert d.loc['2'].Value_purchased.notna().sum() == 1
    assert d.loc['21'].season.eq('dimba').all() and d.loc['21'].Quantity.isna().all()
    assert d.loc[('21', FERT), 'Value_purchased'] == 40
    assert d.loc[('21', SEED), 'Value_purchased'] == 60
    assert d.loc['1'].season.eq('rainy').all()


def test_zero_blank_and_missing_unit_are_different_answers(reader):
    o = _plots(
        dict(o13=1, o14a=4, o14b=5, o15=0, o17=1, o19=0),
        dict(o13=1, o14a=3, o14b=2, o14c=3, o17=2),
        dict(o13=2, o16=1, o17=2),
        {},
    )
    d = _build(reader, o).reset_index().set_index(['plot_id', 'input'])
    assert d.loc[('1', 'Urea Fertilizer'), ['u', 'Value_purchased']].tolist() == ['Unknown', 0]
    assert d.loc[('1', SEED), 'Value_purchased'] == 0
    assert d.loc[('2', 'CAN Fertilizer'), 'u'] == 'Other (Specify)'
    assert d.loc['2'].Value_purchased.isna().all()
    assert d.loc['3'].Quantity.isna().all() and d.loc['3'].Value_purchased.isna().all()
    assert set(d.loc['3'].index) == set(GATES) and not d.loc[('3', FERT), 'Applied']
    assert d.loc[('3', ORGANIC), 'Applied']
    assert '4' not in d.index.get_level_values('plot_id')


@pytest.mark.parametrize('amount,unit', [(7, 1), (2, 2)])
def test_a_repeated_type_keeps_both_applications_and_one_payment(reader, amount, unit):
    o = _plots(dict(o13=1, o14a=4, o14b=7, o14c=1, o14e=4, o14f=amount, o14g=unit, o15=120),
               dict(o13=1, o14a=3, o14b=7, o14c=1, o14e=4, o14f=7, o14g=1))
    x = _build(reader, o)
    assert x.index.is_unique and len(x) == 6
    d = x.reset_index()
    amounts = d[d.plot_id.eq('1') & d['input'].eq('Urea Fertilizer')]
    assert amounts.Quantity.tolist() == [7, amount]
    assert set(amounts.input_obs) == {'row:rainy:0/field:o14a', 'row:rainy:0/field:o14e'}
    assert amounts.Repeated_type.tolist() == [True, True]
    assert d.loc[d.plot_id.eq('2') & d.Quantity.notna(), 'Repeated_type'].tolist() == [False, False]
    assert d.loc[d['input'].eq(FERT), 'Repeated_type'].isna().all()
    assert d.loc[d.Value_purchased.notna(), ['input', 'Value_purchased']].values.tolist() == [[FERT, 120]]
    n = tr.nitrogen_kg(x).droplevel(['t', 'i'])
    assert n.loc['1', 'Nitrogen_kg'] == pytest.approx(.46 * (7 + amount * (50 if unit == 2 else 1)))


def test_a_second_slot_can_stand_alone_and_end_of_list_is_not_an_application(reader):
    o = _plots(dict(o13=1, o14e=4, o14f=3, o14g=1, o15=60),
               dict(o13=1, o14a=4, o14b=0, o14c=1, o14e=0, o15=0),
               dict(o13=1, o14a=4, o14e=0, o15=4),
               dict(o13=1, o15=70))
    d = _build(reader, o).reset_index()
    assert len(d) == 7 and d.Repeated_type.isna().all()
    slots = d[d['input'].eq('Urea Fertilizer')].set_index('plot_id')
    assert set(slots.index) == {'1', '2', '3'}
    assert slots.loc['1', 'input_obs'].endswith('/field:o14e')
    assert slots.loc['1', 'Quantity'] == 3 and slots.loc['2', 'Quantity'] == 0
    assert pd.isna(slots.loc['3', 'Quantity'])
    assert slots.Value_purchased.to_dict() == {'1': 60, '2': 0, '3': 4}
    assert d.loc[d['input'].eq(FERT), 'Value_purchased'].dropna().tolist() == [70]


def test_a_quantity_with_no_type_is_kept_without_an_assumed_share(reader):
    o = _plots(dict(o13=1, o14a=4, o14b=1, o14c=1, o14f=5, o14g=2, o15=150))
    x = _build(reader, o)
    d = x.reset_index().set_index('input')
    assert len(d) == 3 and d.Repeated_type.isna().all()
    assert d.loc['Fertilizer (unknown type)', ['u', 'Quantity']].tolist() == ['50 kg Bag', 5]
    assert d.Value_purchased.dropna().to_dict() == {FERT: 150}
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        n = tr.nitrogen_kg(x)
    assert n.attrs['nitrogen_input_match']['unmatched_rows'] == 1
    assert n.Nitrogen_kg.tolist() == pytest.approx([.46])


def test_household_screen_plot_answer_and_amount_are_independent(reader):
    o = _plots(dict(o14a=4, o14b=5, o14c=1, o15=0, o17=2, o19=35),
               dict(o13=1, o15=0), dict(o13=2), dict(o16=1), dict(o16=2))
    o['case_id'] = ['farm', 'farm2', 'farm3', 'farm4', 'farm5']
    r = _plots(dict(r14=2, r16=0, r20=30), rainy=False)
    f = pd.DataFrame({'case_id': o.case_id.iloc[:-1], 'o01': [1, 2, None, 0], 'r02': [2, 1, 1, 1]})
    d = _build(reader, o, r, f).reset_index().set_index(['plot_id', 'input'])
    assert d.groupby(level='plot_id').Household_screen.first().to_dict() == {
        '1': 'yes', '2': 'no', '3': 'no-answer', '4': 'unlabelled_0', '5': 'unobserved', '21': 'no'}
    assert d.loc[('1', SEED), ['Applied', 'Value_purchased']].tolist() == [False, 35]
    assert pd.isna(d.loc[('21', SEED), 'Applied'])
    assert d.loc[('21', SEED), 'Value_purchased'] == 30
    assert d.loc[('1', 'Urea Fertilizer'), 'Quantity'] == 5
    assert d.loc[('1', 'Urea Fertilizer'), 'Value_purchased'] == 0
    assert d.Binding_status.dropna().to_dict() == {
        ('1', 'Urea Fertilizer'): 'recorded_without_use_answer',
        ('1', SEED): 'recorded_after_No_to_use',
        ('21', FERT): 'recorded_after_No_to_use',
        ('21', SEED): 'recorded_without_use_answer',
    }


def test_only_applications_supply_nitrogen_and_no_payment_prices_a_quantity_bought(reader):
    o = _plots(
        dict(o13=1, o14a=4, o14b=4, o14c=1, o14e=2, o14f=1, o14g=2, o15=90, o17=1, o19=50),
        dict(o13=1, o14a=3, o14b=3, o14c=1, o15=22),
    )
    r = _plots(dict(r14=1, r16=320, r17=2, r18=1, r20=19), rainy=False)
    x = _build(reader, o, r)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        n = tr.nitrogen_kg(x)
        assert tr.seed_kg(x).empty
        flat = ce._flat(x, None, 'Malawi')
        purchases = ce._purchase_lines(flat, 'Malawi')
    assert n.attrs['nitrogen_input_match']['use_answer_rows'] == 6
    assert n.attrs['nitrogen_input_match']['unmatched_rows'] == 0
    assert n.droplevel(['t', 'i']).iloc[:, 0].to_dict() == pytest.approx(
        {'1': 4 * .46 + 50 * .18, '2': 3 * .26})
    assert flat['used'].notna().sum() == 3 and flat['bought'].isna().all()
    assert not flat['purchased'].any() and not flat['bought_bad'].any()
    assert len(purchases) == 5 and purchases.pair.eq('no_quantity').all()
    assert purchases.paid.sum() == 90 + 50 + 22 + 320 + 19


@pytest.mark.parametrize('failure', ['repeat', 'absent'])
def test_a_source_plot_must_be_identified_once(reader, failure):
    o = _plots(dict(o13=1), dict(o13=2))
    o.loc[1, 'plotid'] = 1 if failure == 'repeat' else None
    with pytest.raises(ValueError, match='missing or repeated plot'):
        _build(reader, o)


def test_season_uses_the_existing_feature_level(reader):
    from lsms_library.feature import (_align_to_canonical_levels, _canonical_index_levels,
                                      _missing_level_sentinels)
    early = _build(reader, _plots(dict(o13=1)), _plots(dict(r14=1), rainy=False))
    late = early.iloc[:1].reset_index().assign(t='2010-11', season=pd.NA).set_index(
        list(early.index.names))
    frames = pd.concat([early, late])
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        aligned = _align_to_canonical_levels(
            frames, _canonical_index_levels('plot_inputs'), _missing_level_sentinels('plot_inputs'),
            'Malawi', 'plot_inputs')
    assert aligned.index.is_unique and len(aligned) == 3 and 'season' not in aligned.columns
    assert list(aligned.index.get_level_values('season')) == ['rainy', 'dimba', 'unknown_season']


@pytest.mark.requires_s3
@pytest.mark.parametrize('section,season,gates', [
    ('o', 'rainy', ['o13', 'o16', 'o17']),
    ('r', 'dimba', ['r14', 'r17', 'r18']),
])
def test_original_plot_keys_use_answers_and_missing_cells(section, season, gates):
    from hashlib import sha256
    from lsms_library.local_tools import format_id, get_dataframe

    c = Country('Malawi')
    d = c.plot_inputs(waves=[WAVE]).reset_index()
    assert d['t'].eq(WAVE).all() and set(d.season) == {'rainy', 'dimba'}
    d = d[d.season.eq(season)]
    assert d[['Quantity_purchased', 'Purchased', 'Improved']].isna().all(axis=None)
    assert d.v.notna().all() and d['input_obs'].is_unique
    source = ROOT / 'Data' / f'sec_{section}.dta'
    raw = get_dataframe(source, convert_categoricals=False, missing_codes=False)
    identity = sha256(source.with_suffix('.dta.dvc').read_bytes()).hexdigest()
    prefix = f'row:Malawi/{WAVE}/Data/{source.name}@dvc:{source.name}:{identity}:'
    assert d.input_obs.str.startswith(prefix).all()
    position = d.input_obs.str.removeprefix(prefix).str.partition('/field:')[0].astype(int)
    assert position.between(0, len(raw) - 1).all()
    linked = raw.iloc[position.to_numpy()].copy()
    linked.index = d.index
    expected = linked.case_id.map(format_id)
    walked = c.updated_ids.get(WAVE, {})
    assert d.i.eq(expected.map(lambda i: walked.get(i, i))).fillna(False).all()
    assert d.plot_id.eq(linked.plotid.map(format_id)).fillna(False).all()
    for gate, label in zip(gates, GATES):
        selected = d['input'].eq(label)
        assert d.loc[selected, 'input_obs'].str.endswith('/field:' + gate).all()
        assert d.loc[selected, 'Quantity'].isna().all() and d.loc[selected, 'u'].eq('Unknown').all()
        if label == SEED:
            assert d.loc[selected, 'crop'].eq('unknown_crop').all()
        expected = raw[gate].map({1: True, 2: False}).astype('boolean')
        placed = pd.Series(d.loc[selected, 'Applied'].array,
                           index=position[selected]).astype('boolean')
        assert placed.index.is_unique
        assert placed.reindex(raw.index).equals(expected)
    assert d.loc[~d['input'].isin(GATES), 'Applied'].isna().all()

    # O01 and R02 are independent household screens. The section files
    # include payments even when the household is missing from Filters.
    files = get_dataframe(ROOT / 'Data' / 'Filters.dta', convert_categoricals=False,
                          missing_codes=False).set_index('case_id', verify_integrity=True)
    screen = linked.case_id.map(files['o01' if section == 'o' else 'r02'])
    expected = screen.map({1: 'yes', 2: 'no', 0: 'unlabelled_0'}).fillna('no-answer')
    expected.loc[~linked.case_id.isin(files.index)] = 'unobserved'
    assert d.Household_screen.eq(expected).fillna(False).all()
    paid = d.Value_purchased.notna()
    assert (paid & screen.isna()).sum() == (38 if section == 'o' else 8)
    assert (paid & screen.eq(0)).sum() == 0

    # Every recorded payment, even zero, has one destination. Use the
    # release row number here so that a split across slots would fail.
    payments = [('o15', 8381, 25703859), ('o19', 6492, 2435626)] if section == 'o' else [
        ('r16', 2199, 1085653), ('r20', 2327, 388502)]
    seed = d['input'].eq(SEED)
    for (field, count, total), mask in zip(payments, [~seed, seed]):
        recorded = paid & mask
        amounts = pd.Series(d.loc[recorded, 'Value_purchased'].array, index=position[recorded])
        assert amounts.index.is_unique and len(amounts) == count and amounts.sum() == total
        assert amounts.reindex(raw.index).astype('Float64').equals(raw[field].astype('Float64'))

    amounts = paid | d.Quantity.notna()
    gate = linked[gates[0]].where(~seed, linked[gates[2]])
    tags = pd.Series(pd.NA, dtype='string', index=d.index)
    tags.loc[amounts & gate.eq(2)] = 'recorded_after_No_to_use'
    tags.loc[amounts & gate.isna()] = 'recorded_without_use_answer'
    assert d.Binding_status.astype('string').equals(tags)
    if section == 'r':
        assert d.Quantity.isna().all() and d.Repeated_type.isna().all()
        return

    assert raw.o14e.eq(0).sum() == 2721
    assert raw.loc[raw.o14e.eq(0), ['o14f', 'o14g', 'o14h']].isna().all(axis=None)
    types = {1: NPK, 2: 'DAP Fertilizer', 3: 'CAN Fertilizer', 4: 'Urea Fertilizer',
             5: 'D Compound Fertilizer', 6: 'Other Fertilizer'}
    units = {1: 'Kilogramme', 2: '50 kg Bag', 3: 'Other (Specify)'}
    slots = [('o14a', 'o14b', 'o14c', 8514), ('o14e', 'o14f', 'o14g', 5688)]
    application = ~d['input'].isin(GATES)
    assert application.sum() == 14202
    repeats = raw.o14a.gt(0) & raw.o14a.eq(raw.o14e)
    assert repeats.sum() == 139 and raw.loc[repeats, 'o15'].notna().sum() == 138
    assert d.loc[~application, 'Repeated_type'].isna().all()
    for kind, amount, unit, count in slots:
        selected = d.input_obs.str.endswith('/field:' + kind)
        placed = d.loc[selected].set_axis(position[selected]).sort_index()
        native = raw[raw[kind].gt(0) | raw[amount].notna()]
        assert len(placed) == count and placed.index.equals(native.index)
        assert placed.Quantity.astype('Float64').equals(native[amount].astype('Float64'))
        assert placed.u.eq(native[unit].map(units).fillna('Unknown')).fillna(False).all()
        labels = native[kind].map(types).fillna('Fertilizer (unknown type)')
        assert placed['input'].eq(labels).fillna(False).all()
        both = native.o14a.gt(0) & native.o14e.gt(0)
        expected = repeats.reindex(native.index).astype('boolean').where(both)
        assert placed.Repeated_type.astype('boolean').equals(expected)
    # An untyped second amount still rules out paying the first alone.
    single = (linked.o14a.gt(0) & linked.o14e.fillna(0).eq(0) & linked.o14f.isna()
              | linked.o14e.gt(0) & linked.o14a.isna() & linked.o14b.isna())
    assert (paid & application).sum() == 2810
    assert (paid & ~seed & (application != single)).sum() == 0
    assert (paid & ~application & ~seed).sum() == 5568 + 3
