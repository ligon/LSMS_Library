"""Receipt questions in Uganda. Each origin has a joint cash-or-goods gate."""
from pathlib import Path
import runpy
import shutil

import pandas as pd
import pytest

from lsms_library import Country, Feature
from lsms_library.countries.Uganda._ import uganda_transfers as tr
from lsms_library.currency import _load_country_scheme, _monetary_columns
from lsms_library.local_tools import scan_script_data_refs
from lsms_library.paths import countries_root
from tests.served_data import held

WAVES = ['2005-06', '2009-10', '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20']
FILES = ['GSEC10', 'GSEC11', 'GSEC11', 'GSEC11', 'GSEC11B', 'gsec11_2', 'GSEC7_2', 'HH/gsec7_2']
GATES = ['h10q3', 'h11aq04', 'h11q4', 'h11q4', 'h11q4', 's11q4', 's11q04', 's11q04']
KEY = 'Uganda::private_transfers::gate-zero'
OBS = ['t', 'i', 'asked', 'transfer_obs']


def test_gate_zeros_are_documented_and_replayable():
    from lsms_library.feature import _load_global_columns

    marker = _load_global_columns()['private_transfers']['Derivation']
    assert marker['type'] == 'str' and marker.get('optional') is True
    assert not marker.get('required')
    record = Country('Uganda').derivations('private_transfers')[KEY]
    assert record['columns'] == ['Cash', 'InKind']
    assert 'modelling-choice' in record.bases
    for field, name in [('function', 'transfer_responses'), ('inputs', 'inputs_gate_zero')]:
        function = record.resolve(field)
        assert function.__name__ == name
        assert Path(function.__code__.co_filename).resolve() == Path(tr.__file__).resolve()
    assert record['waves'] == WAVES
    registered = _monetary_columns('private_transfers', 'Uganda')
    assert registered.intersection(_load_country_scheme('Uganda')['private_transfers']) == {'Cash', 'InKind'}


def test_convert_scales_both_amounts_once_and_preserves_missing_goods():
    from lsms_library.conversion import _load_factors, convert

    data = _read(('first', 42, 1, 8, 9), ('second', 43, 1, 3, None),
                 ('third', 43, 2, None, None)).assign(currency='UGX').set_index(OBS + ['currency'])
    fx = convert(data, 'FX', country='Uganda', interview_dates={})
    factors = _load_factors()
    rate = factors.loc[(factors.Country == 'Uganda') & (factors._date <= '2019-01-01'), 'FX'].iloc[-1]
    assert fx.Cash.tolist() == pytest.approx([8 / rate, 3 / rate, 0])
    assert fx.InKind.iloc[0] == pytest.approx(9 / rate)
    assert pd.isna(fx.InKind.iloc[1]) and fx.InKind.iloc[2] == 0
    assert set(fx.index.get_level_values('currency')) == {'FX'}
    other = data.columns.difference(['Cash', 'InKind'])
    pd.testing.assert_frame_equal(data[other].droplevel('currency'),
                                  fx[other].droplevel('currency'), check_exact=True)


@pytest.mark.parametrize('t,file,gate', zip(WAVES, FILES, GATES))
def test_source_and_gate_are_bound_to_the_round(t, file, gate):
    p = countries_root() / 'Uganda' / t
    script = p / '_' / 'private_transfers.py'
    refs = {(script.parent / f).resolve() for f in scan_script_data_refs(script)}
    expected = p / 'Data' / (file + '.dta')
    assert refs == {expected.resolve(), script.with_suffix('.parquet').resolve()}
    assert Path(str(expected) + '.dvc').is_file()
    assert tr.SOURCES[t].file == file and tr.SOURCES[t].gate == gate


def test_wave_calls_the_helper_in_the_same_config_tree(tmp_path, monkeypatch):
    # The installed package also has a helper. A config override must
    # execute the copy that the wave input hash covers.
    from lsms_library import local_tools

    root = tmp_path / 'Uganda'
    (root / '_').mkdir(parents=True)
    (root / '_' / 'uganda_transfers.py').write_text(
        'def private_transfers_for_wave(source, wave): return (source, wave)\n')
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda p, **kw: p)
    saved = []
    monkeypatch.setattr(local_tools, 'to_parquet', lambda table, path: saved.append((table, path)))
    for wave, file in zip(WAVES, FILES):
        script = Path(wave) / '_' / 'private_transfers.py'
        (root / script.parent).mkdir(parents=True)
        shutil.copyfile(countries_root() / 'Uganda' / script, root / script)
        runpy.run_path(str(root / script), run_name='__main__')
        assert saved.pop() == ((f'../Data/{file}.dta', wave), 'private_transfers.parquet')


def _read(*rows):
    d = pd.DataFrame(rows, columns=['hhid', 'IncomeSource', 's11q04', 's11q05', 's11q06'])
    return tr.private_transfers_for_wave(d, '2019-20').reset_index()


@pytest.mark.parametrize('gate,cash,goods,status', [
    (1, 12, 3, 'reported'),
    (1, 12, None, 'reported'),
    (1, None, 7, 'reported'),
    (1, 0, 7, 'reported'),
    (1, 9, 0, 'reported'),
    (1, 0, 0, 'contradicts-gate'),
    (1, None, None, 'gate-yes-blank'),
    (2, 0, 0, 'contradicts-gate'),
    (2, 12, None, 'contradicts-gate'),
    (2, None, 9, 'contradicts-gate'),
    (2, 3, 5, 'contradicts-gate'),
    (None, None, None, 'blank'),
])
def test_only_a_plain_no_can_supply_zeros(gate, cash, goods, status):
    r = _read(('farm', 43, gate, cash, goods)).iloc[0]
    assert r.Response == status and pd.isna(r.Derivation)
    if gate is None:
        assert pd.isna(r.Received)
    else:
        assert r.Received == (gate == 1)
    for actual, original in [(r.Cash, cash), (r.InKind, goods)]:
        assert pd.isna(actual) if original is None else actual == original


def test_plain_no_is_derived_for_that_origin_only():
    out = _read(('demo', 42, 2, None, None), ('demo', 43, 1, 5, None),
                ('demo', 48, 1, 150, 180), ('demo', 32, 2, None, None))
    assert out.Origin.tolist() == ['domestic', 'abroad']
    assert out.transfer_obs.tolist() == ['local', 'abroad']
    assert out.asked.eq('any').all() and out.i.eq('demo').all()
    assert out.Response.tolist() == ['gate-no', 'reported']
    assert out.Cash.tolist() == [0, 5] and out.InKind.iloc[0] == 0
    assert out.Derivation.iloc[0] == KEY and pd.isna(out.Derivation.iloc[1])
    assert pd.isna(out.InKind.iloc[1])
    assert len(_read(('demo', 42, 2, None, None))) == 1


def test_2005_uses_its_own_codes_and_fields():
    raw = pd.DataFrame({
        'HHID': ['001'] * 4, 'h10q2': [32, 33, 42, 43],
        'h10q3': [1, 2, 1, 1], 'h10q4': [10, 0, 9, 8], 'h10q5': [4, 0, 3, 7],
    })
    out = tr.private_transfers_for_wave(raw, '2005-06').reset_index()
    assert out.i.tolist() == ['001', '001']
    assert out.Origin.tolist() == ['domestic', 'abroad']
    assert out.Cash.tolist() == [10, 0] and out.InKind.tolist() == [4, 0]
    assert out.Response.tolist() == ['reported', 'contradicts-gate']
    assert out.Derivation.isna().all()


def test_unreleased_amounts_are_distinct_from_unanswered_amounts():
    # GSEC7_2 has no blank gate in 2018-19. Include an invented one as a control.
    raw = pd.DataFrame({
        'hhid': ['a', 'b', 'c'], 'IncomeSource': [42, 43, 42],
        's11q04': pd.Series([1, 2, pd.NA], dtype='Int64'),
    })
    out = tr.private_transfers_for_wave(raw, '2018-19').reset_index()
    assert out.Response.tolist() == ['not-released', 'gate-no', 'blank']
    for col in ['Cash', 'InKind']:
        assert out[col].isna().tolist() == [True, False, True]
        assert out[col].iloc[1] == 0
    assert out.Derivation.dropna().to_dict() == {1: KEY}
    # A missing expected source column elsewhere is a read failure.
    with pytest.raises(KeyError):
        tr.private_transfers_for_wave(raw, '2019-20')


@pytest.mark.parametrize('field', ['s11q05', 's11q06', 's11q5', 's11q6'])
def test_a_new_amount_field_requires_review_before_a_no_becomes_zero(field):
    raw = pd.DataFrame({'hhid': ['demo'], 'IncomeSource': [43], 's11q04': [2], field: [12]})
    with pytest.raises(ValueError, match='newly released transfer amount fields'):
        tr.private_transfers_for_wave(raw, '2018-19')


def test_evidence_keeps_original_fields_on_each_plain_no(monkeypatch):
    raw = pd.DataFrame({
        'hhid': ['a', 'a', 'b', 'c', 'd', 'e'], 'IncomeSource': [42, 42, 43, 42, 43, 48],
        's11q04': [2, 2, 2, 1, 2, 2], 's11q05': [None, None, 0, None, None, None],
        's11q06': [None, None, 0, 5, None, None], 'other': [1] * 6,
    })
    paths = []

    def read(path, **kwargs):
        paths.append(path)
        return raw.copy()

    monkeypatch.setattr(tr, 'get_dataframe', read)
    evidence = tr.inputs_gate_zero('2019-20')
    assert paths == [countries_root() / 'Uganda/2019-20/Data/HH/gsec7_2.dta']
    assert evidence.index.names == OBS
    assert evidence.index.get_level_values('i').tolist() == ['a', 'a', 'd']
    assert evidence.index.get_level_values('transfer_obs').tolist() == ['local', 'local-2', 'abroad']
    pd.testing.assert_frame_equal(evidence.reset_index(drop=True),
                                  raw.loc[[0, 1, 4], ['IncomeSource', 's11q04', 's11q05', 's11q06']]
                                  .reset_index(drop=True), check_exact=True)


def test_keep_and_flag_both_copies_of_an_exact_repeat():
    one = ('farm', 42, 2, None, None)
    out = _read(one, ('farm', 43, 1, 6, 7), one, ('farm', 43, 1, 6, 9))
    assert out.transfer_obs.tolist() == ['local', 'abroad', 'local-2', 'abroad-2']
    assert out.Repeated.tolist() == [True, False, True, False]
    assert out.Derivation.dropna().tolist() == [KEY, KEY]


@pytest.mark.parametrize('row', [
    (None, 42, 1, 11, 2), ('farm', 42, 8, 11, 2), ('farm', 48, 1, 11, 2),
])
def test_missing_household_unknown_gate_or_missing_categories_fail(row):
    with pytest.raises(ValueError):
        _read(row)


@pytest.mark.requires_s3
class TestServed:
    @pytest.fixture(scope='class')
    def served(self):
        country = Country('Uganda')
        with held('Uganda private transfers'):
            return country, country.private_transfers()

    def test_one_line_per_released_answer_and_origin(self, served):
        _, d = served
        assert len(d) == 48288 and d.index.is_unique
        x = d.reset_index()
        assert x.asked.eq('any').all() and x.AmountPeriod.eq('12 months').all()
        assert x.Scope.eq('Remittances and assistance').all()
        assert x[['t', 'i']].drop_duplicates().shape[0] == 24149
        assert x[['t', 'i', 'Origin']].drop_duplicates().shape[0] == 48286
        counts = x.groupby(['t', 'Origin']).size().unstack()
        assert counts.domestic.to_dict() == dict(zip(WAVES, [3108, 2939, 2632, 2801, 3116, 3301, 3173, 3078]))
        assert counts.abroad.to_dict() == dict(zip(WAVES, [3098, 2939, 2632, 2802, 3117, 3301, 3173, 3078]))
        rep = x[x.Repeated]
        assert len(rep) == 4 and rep.t.eq('2010-11').all()
        assert set(rep.transfer_obs) == {'local', 'local-2', 'abroad', 'abroad-2'}
        assert rep.Response.eq('gate-no').all()
        for w, f, gate in zip(WAVES, FILES, GATES):
            assert x.loc[x.t == w, 'Question'].eq(f'{Path(f).name}.{gate}').all()

    def test_gate_and_both_amount_cells(self, served):
        _, d = served
        assert d.Response.value_counts().to_dict() == {
            'reported': 6778, 'gate-no': 40292, 'blank': 19,
            'gate-yes-blank': 3, 'not-released': 1184, 'contradicts-gate': 12,
        }
        assert d.Received.isna().sum() == 19
        assert d.Received.sum() == 7971 and (~d.Received).sum() == 40298
        amounts = d[['Cash', 'InKind']]
        no = d.Response == 'gate-no'
        assert d.Derivation.notna().equals(no.astype(bool))
        assert d.Derivation.dropna().eq(KEY).all()
        assert amounts[no].eq(0).fillna(False).all(axis=None)
        assert amounts[d.Response.isin(['blank', 'gate-yes-blank', 'not-released'])].isna().all(axis=None)
        assert amounts[d.Response == 'reported'].isna().sum().sum() == 299
        yes = d.loc[(d.Response == 'contradicts-gate') & d.Received]
        assert len(yes) == 6 and yes[['Cash', 'InKind']].eq(0).fillna(False).all(axis=None)
        other = d.loc[(d.Response == 'contradicts-gate') & ~d.Received]
        assert len(other) == 6 and other.Origin.eq('abroad').all()
        assert other.Cash.gt(0).sum() == 5 and other.InKind.gt(0).sum() == 3
        assert other.InKind.isna().sum() == 2
        assert other[['Cash', 'InKind']].eq(0).fillna(False).all(axis=1).sum() == 1

    def test_raw_gates_rejoin_every_derived_row(self, served):
        country, d = served
        with held('Uganda transfer inputs'):
            inputs = country.derivation_inputs(KEY)
        marked = d.loc[d.Derivation.notna()].reset_index().set_index(OBS)
        assert inputs.index.is_unique and len(inputs) == len(marked) == 40292
        assert inputs.index.isin(marked.index).all()
        for t, gate in zip(WAVES, GATES):
            answers = inputs.xs(t, level='t')
            assert answers[gate].eq(2).fillna(False).all()
            assert answers.notna().sum(axis=1).eq(2).all()
        with held('Uganda transfer inputs, 2018-19'):
            one = country.derivation_inputs(KEY, wave='2018-19')
        assert set(one.columns) == {'IncomeSource', 's11q04'} and len(one) == 5162
        assert one.index.isin(inputs.index).all()

    def test_wave_scope_feature_and_currency(self, served):
        country, d = served
        one = country.private_transfers(waves=['2018-19'], currency='column')
        assert len(one) == 6346 and one.currency.eq('UGX').all()
        assert one.index.get_level_values('t').unique().tolist() == ['2018-19']
        assert one.Response.value_counts().to_dict() == {'not-released': 1184, 'gate-no': 5162}
        f = Feature('private_transfers')(['Uganda'])
        assert list(f.index.names)[:6] == ['country', 't', 'v', 'i', 'asked', 'transfer_obs']
        assert len(f) == len(d)
        for frame, count in [(one, 5162), (d, 40292), (f, 40292)]:
            assert frame.attrs['derivations']['Uganda'][KEY] == {
                'in': 'private_transfers', 'columns': ['Cash', 'InKind'], 'rows': count,
            }
        a = d.reset_index().set_index(OBS).sort_index()
        b = f.reset_index().set_index(OBS).sort_index()
        assert a.index.equals(b.index)
        for col in a:
            assert ((a[col].eq(b[col]) | (a[col].isna() & b[col].isna())).fillna(False)).all(), col
