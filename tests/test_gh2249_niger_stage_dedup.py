"""#2249: Niger ECVMA2 averages repeated sowing/upkeep totals only."""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
import lsms_library.local_tools as tools
from lsms_library.derivations import MULTI_SEP, records_for, union_keys
from lsms_library.labor_days import GATE_OVERRULED, GATE_ZERO, MEMBER_DAY_SUM
from tests._section2a_checks import private_section2a_check
from tests.test_gh2013_niger_2014_ph_harvest_labor import PH_COLS, PP_COLS, _run_script

WAVE = '2014-15'
KEY = 'Niger::plot_labor::preharvest-parcel-mean'
GRAIN = ['t', 'i', 'plot_id', 'source']
SUM = MEMBER_DAY_SUM
MEAN = union_keys([SUM, KEY])


def _line(order, parcel=1, *, extension=0, **answers):
    row = dict.fromkeys(PH_COLS, np.nan)
    row.update(GRAPPE=7, MENAGE=3, EXTENSION=extension, AS02AQA=order,
               AS02AQ01=4, AS02AQ03=parcel)
    for page, letter in zip(('05', '06', '07'), 'EFG'):
        row['AS02AQ' + letter] = order
        row['AS02AQ01_' + page] = 4
        row['AS02AQ03_' + page] = parcel
    row.update(answers)
    return row


def _script(monkeypatch, lines, **planting):
    pp = dict.fromkeys(PP_COLS, np.nan)
    pp.update(GRAPPE=7, MENAGE=3, EXTENSION=0, AS01Q01=4, AS01Q03=1, **planting)
    frame = _run_script(monkeypatch, pd.DataFrame([pp]), pd.DataFrame(lines))
    assert frame.index.is_unique and frame.index.names == GRAIN
    return frame


def _check(frame, plot, source, days, wage, origin):
    row = frame.xs((plot, source), level=['plot_id', 'source'])
    assert len(row) == 1
    for column, value in [('PersonDays', days), ('Wage', wage), ('Derivation', origin)]:
        got = row[column].iloc[0]
        assert pd.isna(got) if value is None else got == value


def test_average_line_totals_then_add_both_untouched_stages(monkeypatch):
    # A,A,B means (A+A+B)/3, even with different member slots populated.
    # Harvest includes identical reports AND a split across lines.
    a = dict(AS02AQ28B=2, AS02AQ30B=4, AS02AQ34A=1, AS02AQ34C=3,
             AS02AQ34E=800, AS02AQ35A=1, AS02AQ35B=4, AS02AQ35E=400,
             AS02AQ36B=2, AS02AQ42A=1, AS02AQ42B=5, AS02AQ42E=800,
             AS02AQ43A=1, AS02AQ43B=2, AS02AQ43E=250)
    lines = [_line(1, **a), _line(2, **a),
             _line(3, AS02AQ33B=12, AS02AQ34D=3, AS02AQ35D=10, AS02AQ35E=1000,
                   AS02AQ41B=5, AS02AQ42C=2, AS02AQ43C=7, AS02AQ43E=700)]
    pp = dict(AS02AQ17B=1, AS02AQ23B=2, AS02AQ24B=3, AS02AQ24E=300)
    got = _script(monkeypatch, lines, **pp)
    assert len(got) == 3
    _check(got, '4_1', 'family', 1 + 8 + 9, None, MEAN)
    _check(got, '4_1', 'other', 2 + 3 + 12, None, MEAN)
    _check(got, '4_1', 'hired', 3 + 6 + 11, 300 + 600 + 1200, MEAN)
    pd.testing.assert_frame_equal(got, _script(monkeypatch, lines[::-1], **pp))


def test_blank_lines_gate_zeros_and_independent_pay_denominator(monkeypatch):
    lines = [
        _line(1, AS02AQ28B=99, AS02AQ34A=2, AS02AQ35A=2, AS02AQ35B=8, AS02AQ35E=0),
        _line(2, AS02AQ29B=5, AS02AQ34A=2, AS02AQ35A=2, AS02AQ35B=999, AS02AQ35E=999999),
        _line(3, AS02AQ35A=1, AS02AQ35E=700), _line(4),
        _line(5, 2, AS02AQ35E=100), _line(6, 2, AS02AQ35E=201),
        _line(7, 3, AS02AQ34A=2), _line(8, 3, AS02AQ34A=2, AS02AQ42A=1, AS02AQ42D=3),
        _line(9, 4, AS02AQ35A=2, AS02AQ35D=0), _line(10, 4, AS02AQ35A=2),
        _line(11, 5), _line(12, 5, AS02AQ35A=1, AS02AQ35E=999999),
    ]
    got = _script(monkeypatch, lines)
    assert len(got) == 6
    _check(got, '4_1', 'family', 5, None, SUM)
    _check(got, '4_1', 'other', 0, None, union_keys([GATE_ZERO, KEY]))
    _check(got, '4_1', 'hired', 4, 350, union_keys([MEAN, GATE_OVERRULED]))
    _check(got, '4_2', 'hired', None, 150.5, KEY)
    _check(got, '4_3', 'other', 3, None, MEAN)
    _check(got, '4_4', 'hired', 0, None, MEAN)


def test_no_pooling_across_households_plots_stages_or_sources(monkeypatch):
    lines = [
        _line(1, AS02AQ28B=8, AS02AQ43B=3, AS02AQ43E=300),
        _line(2, AS02AQ36B=8, AS02AQ43B=3, AS02AQ43E=300),
        _line(3, 0, AS02AQ34A=2, AS02AQ35B=7, AS02AQ35E=90),
        _line(1, extension=2, AS02AQ28B=4),
    ]
    got = _script(monkeypatch, lines, AS02AQ17B=8)
    assert len(got) == 5
    family = got.xs('family', level='source')
    assert family.index.get_level_values('i').nunique() == 2
    assert sorted(family.PersonDays) == [4, 24] and family.Derivation.eq(SUM).all()
    _check(got, '4_1', 'hired', 6, 600, SUM)
    _check(got, '4_0', 'hired', 7, 90, SUM)
    _check(got, '4_0', 'other', 0, None, GATE_ZERO)


def _passages():
    # Invented households share the same plot and entry order. Vary one
    # component at a time, including a moved household and a split-off.
    pp, ph, expected = [], [], {}
    households = [(7001, 3, 0), (7001, 3, 1), (7001, 3, 2), (7001, 7, 0), (7002, 3, 0)]
    for n, (grappe, menage, extension) in enumerate(households, start=1):
        hh = dict(GRAPPE=grappe, MENAGE=menage, EXTENSION=extension)
        pp.append(dict.fromkeys(PP_COLS, np.nan) | hh | dict(AS01Q01=4, AS01Q03=1, AS02AQ17B=n))
        ph.append(_line(1, AS02AQ28B=10 * n) | hh)
        expected[f'{grappe}0{menage:02d}{extension}'] = 11 * n
    return pd.DataFrame(pp), pd.DataFrame(ph), expected


def test_household_key_preserved_on_both_passages(monkeypatch):
    pp, ph, expected = _passages()
    got = _run_script(monkeypatch, pp, ph.iloc[::-1])
    assert got.index.names == GRAIN and got.index.is_unique
    family = got.xs((WAVE, '4_1', 'family'), level=['t', 'plot_id', 'source'])
    assert len(got) == len(expected) and family.PersonDays.to_dict() == expected
    assert family.Derivation.eq(SUM).all()


@pytest.mark.parametrize('passage', ['PP', 'PH'])
@pytest.mark.parametrize('column', ['GRAPPE', 'MENAGE', 'EXTENSION'])
def test_refuse_omitted_household_component(monkeypatch, passage, column):
    pp, ph, _ = _passages()
    (pp if passage == 'PP' else ph).drop(columns=column, inplace=True)
    with pytest.raises(KeyError, match=column):
        _run_script(monkeypatch, pp, ph)


def test_each_endpoint_needs_its_own_second_report(monkeypatch):
    got = _script(monkeypatch, [
        _line(1, AS02AQ35A=2), _line(2, AS02AQ35B=7, AS02AQ35E=100),
        _line(3, 2, AS02AQ35B=5, AS02AQ35E=40), _line(4, 2, AS02AQ35E=80),
        _line(5, 3, AS02AQ35B=9), _line(6, 3, AS02AQ35E=70),
        # A line total of 99 is valid even though a single cell of 99 is not.
        _line(7, 4, AS02AQ28B=49, AS02AQ29B=50), _line(8, 4, AS02AQ28B=99),
    ], AS02AQ23A=9)  # Manquant supplies no gate zero.
    assert len(got) == 4
    _check(got, '4_1', 'hired', 3.5, 100, MEAN)
    _check(got, '4_2', 'hired', 5, 60, MEAN)
    _check(got, '4_3', 'hired', 9, 70, SUM)
    _check(got, '4_4', 'family', 99, None, SUM)


@pytest.mark.parametrize('bad', [{'AS02AQA': np.nan}, {'AS02AQA': 1},
                                 {'AS02AQA': 1.5}, {'EXTENSION': 3},
                                 {'AS02AQ01_05': 6}, {'AS02AQ03_06': 5},
                                 {'AS02AQG': 9}, {'EXTENSION': np.nan}])
def test_refuse_untraceable_order_or_disagreeing_parcel_headers(monkeypatch, bad):
    # Duplicating an order across two different plots is also invalid,
    # even if every page agrees about the order and parcel.
    second = _line(bad.get('AS02AQA', 2), 2, AS02AQ28B=5)
    second.update(bad)
    with pytest.raises(ValueError, match='2A'):
        _script(monkeypatch, [_line(1, AS02AQ28B=3), second])


def test_registered_mean_replays_original_orders_and_refuses_other_waves(monkeypatch):
    rec = records_for('Niger', 'plot_labor')[KEY]
    assert list(rec.waves) == [WAVE]
    assert set(rec.columns) == {'PersonDays', 'Wage'}
    assert 'modelling-choice' in rec.bases
    read = rec.resolve('inputs')
    with pytest.raises(KeyError):
        read(wave='2011-12')
    raw = pd.DataFrame([_line(3, AS02AQ35B=1, AS02AQ35E=0, AS02AQ43B=80),
                        _line(7, AS02AQ35D=2, AS02AQ35E=9), _line(10)])
    monkeypatch.setattr(tools, 'get_dataframe', lambda *a, **kw: raw.copy())
    inputs = read(wave=WAVE)
    assert inputs.index.names == GRAIN[:3]
    pd.testing.assert_frame_equal(inputs.reset_index(drop=True), raw[inputs.columns])
    assert set(rec.raw_variables) <= set(inputs.columns)
    pre = rec.resolve()(inputs)
    hired = pre.xs('hired', level='source').iloc[0]
    assert (hired.PersonDays, hired.Wage, hired.Repeated) == (1.5, 4.5, True)


# Independent source arithmetic. Group on the original survey columns before
# formatting the index. 23, 34 and 42 are the mutual-aid questions, each
# preceded by six family slots and followed by the hired question.
HH = ['GRAPPE', 'MENAGE', 'EXTENSION']
VALUES = ['PersonDays', 'Wage']


def _stage(raw, q):
    stem = 'AS01Q' if q == 23 else 'AS02AQ'
    keys = HH + [stem + '01', stem + '03']
    pieces = []
    for source, question in [('family', None), ('other', q), ('hired', q + 1)]:
        cols = ([f'AS02AQ{k}B' for k in range(q - 6, q)] if question is None
                else [f'AS02AQ{question}{x}' for x in 'BCD'])
        days = raw[cols].replace([99, 999], np.nan).sum(axis=1, min_count=1)
        if question is not None:
            gate = raw[f'AS02AQ{question}A']
            # PP can contain the labelled 9 (Manquant), which supplies
            # neither a recorded day nor a No. PH has only 1/2 and blanks.
            assert gate.dropna().isin([1, 2, 9] if q == 23 else [1, 2]).all()
            if q != 23:
                assert not (gate.eq(2) & days.gt(0)).any()
            days = days.where(days.notna() | ~gate.eq(2), 0)
        pay = (raw[f'AS02AQ{question}E'].replace(999999, np.nan)
               if source == 'hired' else np.nan)
        if q != 23 and source == 'hired':
            assert not (gate.eq(2) & pay.notna()).any()
        pieces.append(raw[keys].assign(source=source, PersonDays=days, Wage=pay))
    lines = pd.concat(pieces, ignore_index=True)
    assert not lines[keys].isna().any().any()
    return lines.groupby(keys + ['source'])[VALUES]


def _with_ids(frame, field, parcel):
    from lsms_library.countries.Niger._.niger import i
    plot = frame[field].map(tools.format_id) + '_' + frame[parcel].map(tools.format_id)
    return frame.assign(t=WAVE, i=frame[HH].apply(i, axis=1), plot_id=plot)


def _wave_index(grouped):
    frame = _with_ids(grouped.reset_index(), *grouped.index.names[3:5])
    return frame.set_index(GRAIN)[grouped.columns].sort_index()


@pytest.fixture(scope='module')
@private_section2a_check
def held():
    country = ll.Country('Niger')
    base = country[WAVE].file_path / 'Data' / 'NER_2014_ECVMA-II_v02_M_STATA8'
    pp, ph = [tools.get_dataframe(base / f'ECVMA2_AS2AP{p}.dta',
                                  convert_categoricals=False, missing_codes=False)
              for p in (1, 2)]
    return country, pp, ph, country[WAVE].grab_data('plot_labor')


def test_module_fixture_keeps_an_invented_reader_error_private(monkeypatch, capsys):
    import sys

    def fail(*args, **kwargs):
        print('invented-output')
        print('invented-error', file=sys.stderr)
        raise ValueError('invented-reader')

    monkeypatch.setattr(ll, 'Country', fail)
    with pytest.raises(pytest.fail.Exception) as result:
        held.__wrapped__()
    assert str(result.value) == 'held failed during a held comparison'
    assert result.value.__context__ is None
    assert capsys.readouterr() == ('', '')


@pytest.mark.requires_s3
@private_section2a_check
def test_raw_reconciliation_and_no_change_outside_the_ruled_stage(held):
    _, pp, ph, direct = held
    assert not pp.duplicated(HH + ['AS01Q01', 'AS01Q03']).any()
    assert any(ph.groupby(HH + ['AS02AQ01', 'AS02AQ03'])[f'AS02AQ{q}A'].nunique().gt(1).any()
               for q in (34, 35))
    planting = _wave_index(_stage(pp, 23).sum(min_count=1))
    harvest = _wave_index(_stage(ph, 42).sum(min_count=1))
    group = _stage(ph, 34)
    old = _wave_index(group.sum(min_count=1))
    new = _wave_index(group.mean())
    repeated = _wave_index(group.count()).ge(2)
    assert repeated.sum().tolist() == [1137, 85]
    assert (old - new).abs().gt(1e-9).sum().tolist() == [526, 77]
    assert planting.sum().tolist() == [61770, 7883675]
    assert harvest.sum().tolist() == [117768, 7180403]
    assert harvest.xs('hired', level='source').sum().tolist() == [5335, 7180403]

    def combine(stage):
        return (pd.concat([planting, stage, harvest]).groupby(level=GRAIN)
                .sum(min_count=1).dropna(how='all').sort_index())

    before, expected = combine(old), combine(new)
    assert before.sum().tolist() == [417944, 38355100]
    got = direct.sort_index()
    assert len(got) == 15935 and got.index.is_unique
    assert got.index.equals(before.index) and got[VALUES].isna().equals(before.isna())
    pd.testing.assert_frame_equal(got[VALUES], expected.astype('Float64'),
                                  check_index_type=False, rtol=0, atol=1e-9)
    delta = (new - old).reindex(before.index).fillna(0)
    np.testing.assert_allclose((got[VALUES] - before).fillna(0).to_numpy(float),
                               delta.to_numpy(float), rtol=0, atol=1e-9)
    marked = got.Derivation.fillna('').map(lambda value: KEY in value.split(MULTI_SEP))
    assert set(got.index[marked]) == set(repeated.index[repeated.any(axis=1)])


@pytest.mark.requires_s3
@private_section2a_check
def test_every_original_line_is_recoverable_after_household_walk(held):
    country, _, ph, _ = held
    inputs = country.derivation_inputs(KEY, wave=WAVE)
    assert inputs.index.names == GRAIN[:3] and len(inputs) == len(ph) == 5139
    assert inputs.index.nunique() == 4632 and inputs.index.duplicated(keep=False).sum() == 912
    order = HH + ['AS02AQA']
    assert not inputs.duplicated(order).any()
    # Check the linked household and plot of every order, even a blank one
    # whose misplacement would leave the parcel means unchanged.
    original = _with_ids(ph[inputs.columns], 'AS02AQ01', 'AS02AQ03').set_index(GRAIN[:3])
    original = original.rename(index=country.updated_ids[WAVE], level='i')
    pd.testing.assert_frame_equal(inputs.set_index(order, append=True).sort_index(),
                                  original.set_index(order, append=True).sort_index(),
                                  check_index_type=False, check_exact=True)
    pre = country.derivations()[KEY].resolve()(inputs)
    raw = _wave_index(_stage(ph, 34).mean()).droplevel('t')
    walked = raw.rename(index=country.updated_ids[WAVE], level='i')
    pd.testing.assert_frame_equal(pre[VALUES].sort_index(), walked.sort_index().astype('Float64'),
                                  check_index_type=False, rtol=0, atol=1e-9)


@pytest.mark.requires_s3
@private_section2a_check
def test_country_and_feature_preserve_grain_days_wages_and_origins(held):
    country, _, _, direct = held
    frame = country.plot_labor()
    feature = ll.Feature('plot_labor')(['Niger'])
    assert len(frame) == len(feature) == 53041
    assert frame.index.is_unique and feature.index.is_unique
    assert set(frame.index.get_level_values('t')) == set(country.waves)
    assert feature.index.names == ['country', 't', 'v', 'i', 'plot_id', 'stage', 'source',
                                   'worker', 'season', 'labor_obs', 'currency']
    assert feature.index.get_level_values('currency').notna().all()
    selected = feature.xs('Niger', level='country').droplevel(
        ['stage', 'worker', 'season', 'labor_obs', 'currency']).reorder_levels(frame.index.names)
    pd.testing.assert_frame_equal(selected.sort_index(), frame.sort_index())
    walked = direct.rename(index=country.updated_ids[WAVE], level='i')
    served = frame.xs(WAVE, level='t', drop_level=False).droplevel('v').reorder_levels(GRAIN)
    pd.testing.assert_frame_equal(served.sort_index(), walked.sort_index(),
                                  check_dtype=False, check_index_type=False, check_exact=True)
    for table in (frame, feature):
        assert table.attrs['derivations']['Niger'][KEY]['rows'] == 1137
        marked = table.Derivation.fillna('').map(lambda value: KEY in value.split(MULTI_SEP))
        assert marked.sum() == 1137 and table.index.get_level_values('t')[marked].isin([WAVE]).all()
