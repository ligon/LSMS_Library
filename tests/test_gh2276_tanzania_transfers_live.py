"""Compare NPS receipts with every released gate, sender and component."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe, id_walk
from lsms_library.paths import countries_root


pytestmark = pytest.mark.requires_s3
KEY = 'Tanzania::private_transfers::gate-zero'
OBS = ['t', 'i', 'asked', 'transfer_obs']
WAVES = ['2010-11', '2012-13', '2014-15', '2019-20', '2020-21']


@pytest.fixture(scope='module')
def served():
    country = ll.Country('Tanzania')
    data = country.private_transfers()
    return lambda: (country, data)


def _source(folder, prefix, hh):
    base = countries_root() / 'Tanzania' / folder / 'Data'
    if folder == '2008-15':
        # Project away UPHI. Repeated answers must agree exactly before
        # attaching the household gate to its potentially many senders.
        keys = ['round', hh]
        gate = ['hq_08', 'hq_15', 'hq_16', 'hq_17']
        detail = ['sourceid', 'hq_19', 'hq_23', 'hq_27', 'hq_30', 'hq_31']
    else:
        keys = [hh]
        gate = ['hh_q14']
        detail = ['sourceid', 'hh_q16', 'hh_q20', 'hh_q23', 'hh_q26']
    args = dict(convert_categoricals=False, missing_codes=False)
    gates = get_dataframe(base / f'{prefix}1.dta', columns=keys + gate, **args)
    lines = get_dataframe(base / f'{prefix}2.dta', columns=keys + detail, **args)
    if folder == '2008-15':
        assert (len(gates), len(lines)) == (23122, 24756)
        gates = gates.drop_duplicates()
        lines = lines.drop_duplicates()
        assert (len(gates), len(lines)) == (13275, 14440)
    raw = lines.merge(gates, on=keys, how='outer', validate='m:1', indicator=True)
    assert raw.pop('_merge').eq('both').all()
    raw['t'] = raw['round'].map(dict(enumerate(WAVES[:3], 2))) if folder == '2008-15' else folder
    raw['i'] = raw[hh].map(format_id)
    sid = pd.to_numeric(raw.sourceid).astype('Int64')
    raw['transfer_obs'] = ('sender-' + sid.astype('string')).fillna('household')
    return raw


def _same_numbers(actual, expected):
    return (actual.reset_index(drop=True).astype('Float64')
            .equals(expected.reset_index(drop=True).astype('Float64')))


@pytest.mark.parametrize('folder, prefix, hh', [
    ('2008-15', 'upd4_hh_q', 'r_hhid'),
    ('2019-20', 'HH_SEC_Q', 'sdd_hhid'),
    ('2020-21', 'hh_sec_q', 'y5_hhid'),
])
def test_reconcile_all_source_values(served, folder, prefix, hh):
    country, data = served()
    source = _source(folder, prefix, hh)
    for wave, raw in source.groupby('t'):
        if wave == '2010-11':
            # The foreign goods question has its own country but no sender.
            questions = [
                ('any', None, {'Combined': 'hq_08'}),
                ('cash', 'hq_16', {'Cash': 'hq_27', 'SenderRelationCode': 'hq_19',
                                   'OriginCode': 'hq_23'}),
                ('in_kind', 'hq_17', {'InKind': 'hq_30', 'OriginCode': 'hq_31'}),
            ]
        elif folder == '2008-15':
            questions = [('any', 'hq_15', {'Cash': 'hq_27', 'InKind': 'hq_30',
                                            'SenderRelationCode': 'hq_19', 'OriginCode': 'hq_23'})]
        else:
            questions = [('any', 'hh_q14', {'Cash': 'hh_q23', 'InKind': 'hh_q26',
                                             'SenderRelationCode': 'hh_q16', 'OriginCode': 'hh_q20'})]
        for asked, gate, fields in questions:
            keys = raw.assign(asked=asked)
            if wave == '2010-11' and asked != 'cash':
                keys['transfer_obs'] = 'household'
            native = id_walk(keys.set_index(OBS), country.updated_ids, state='raw').sort_index()
            selected = ((data.index.get_level_values('t') == wave)
                        & (data.index.get_level_values('asked') == asked))
            got = data.loc[selected].reset_index().set_index(OBS).sort_index()
            same = got.index.is_unique and native.index.tolist() == got.index.tolist()
            assert same, (wave, asked)
            assert got.Question.eq(f'{prefix}1.{gate or "hq_08"}').all()
            if gate:
                same = _same_numbers(got.Received, native[gate].map({1: 1, 2: 0}))
                assert same, (wave, asked, gate)
            else:
                assert got.Received.isna().all()
            for field in ['Cash', 'InKind', 'Combined', 'SenderRelationCode', 'OriginCode']:
                if field in fields:
                    answer = got[field]
                    if field in ('Cash', 'InKind'):
                        answer = answer.mask(got.Response.eq('gate-no'))
                    same = _same_numbers(answer, pd.to_numeric(native[fields[field]]))
                    assert same, (wave, asked, field)
                else:
                    assert got[field].isna().all(), (wave, asked, field)


def test_questions_and_households(served):
    _, data = served()
    assert len(data) == 28764 and data.index.is_unique
    assert data.Response.value_counts().to_dict() == {
        'reported': 9429, 'gate-no': 19315, 'blank': 12, 'gate-yes-blank': 3,
        'contradicts-gate': 5,
    }
    x = data.reset_index()
    assert x.AmountPeriod.eq('12 months').all() and not x.Repeated.any()
    assert x.groupby('t').size().to_dict() == dict(zip(WAVES, [11772, 5474, 5042, 1393, 5083]))
    households = x.groupby('t').i.nunique()
    assert households.to_dict() == dict(zip(WAVES, [3924, 5010, 4341, 1184, 4709]))
    positive = x[['Cash', 'InKind', 'Combined']].gt(0).any(axis=1)
    assert x[positive].groupby('t').i.nunique().to_dict() == dict(zip(WAVES, [51, 1071, 1401, 364, 875]))
    assert x.Combined.gt(0).sum() == 6 and x.Combined.eq(0).sum() == 3916
    assert x.Cash.count() == 5494 + 15409 and x.InKind.count() == 5473 + 15431
    assert x.v.isna().sum() == 60 and x.loc[x.v.isna(), 'i'].nunique() == 59
    conflict = x[x.Response.eq('contradicts-gate')]
    assert len(conflict) == 5 and conflict.Received.sum() == 3
    assert conflict.loc[~conflict.Received, 'Cash'].gt(0).sum() == 2
    assert conflict.loc[conflict.Received, ['Cash', 'InKind']].eq(0).sum().sum() == 6
    missing = x[x.Response.eq('gate-yes-blank')]
    assert missing.transfer_obs.str.startswith('sender-').sum() == 2
    assert missing[['Cash', 'InKind', 'Combined']].isna().all(axis=None)
    ambiguous = x[x.OriginAmbiguous]
    assert len(ambiguous) == 8 and ambiguous.OriginCode.eq(11).all()
    assert ambiguous.asked.eq('cash').all() and ambiguous.Origin.eq('abroad').all()
    institutions = x[x.InstitutionalSender]
    assert institutions.groupby('t').size().to_dict() == {'2019-20': 1, '2020-21': 14}
    assert institutions.SenderRelationCode.eq(12).all()


def test_raw_questions_replay_gate_zeros(served):
    country, data = served()
    assert data.Derivation.notna().equals(data.Response.eq('gate-no').astype(bool))
    derived = data.loc[data.Derivation.eq(KEY)].reset_index().set_index(OBS)
    inputs = country.derivation_inputs(KEY)
    assert len(inputs) == len(derived) == 19315
    same = inputs.index.is_unique and inputs.index.isin(derived.index).all()
    assert same
    assert inputs.notna().sum(axis=1).eq(1).all()
    for name, count in [('hq_16', 3884), ('hq_17', 3906), ('hq_15', 6876), ('hh_q14', 4649)]:
        assert inputs[name].eq(2).sum() == count
    assert derived.Cash.eq(0).sum() == 15409 and derived.InKind.eq(0).sum() == 15431
    assert derived.Combined.isna().all()
    assert derived.xs('cash', level='asked').InKind.isna().all()
    assert derived.xs('in_kind', level='asked').Cash.isna().all()
    one = country.derivation_inputs(KEY, wave='2010-11')
    assert len(one) == 7790
    assert set(one.columns) == {'hq_16', 'hq_17', 'hq_27', 'hq_30', 'hq_31',
                                'hq_19', 'hq_23', 'sourceid'}


def test_country_feature_wave_scope_and_native_currency(served):
    country, data = served()
    assert country.private_transfers(waves=['2008-09']).empty
    one = country.private_transfers(waves=['2010-11'], currency='column')
    assert len(one) == 11772 and one.currency.eq('TZS').all()
    same = ll.Country('Tanzania').private_transfers().equals(data)
    assert same
    feature = ll.Feature('private_transfers')(['Tanzania'])
    assert set(feature.index.get_level_values('currency')) == {'TZS'}
    for frame, count in ((one, 7790), (data, 19315), (feature, 19315)):
        assert frame.attrs['derivations']['Tanzania'][KEY] == {
            'in': 'private_transfers', 'columns': ['Cash', 'InKind'], 'rows': count,
        }
    a = data.reset_index().set_index(OBS).sort_index()
    b = feature.reset_index().set_index(OBS).sort_index()
    same = a.index.tolist() == b.index.tolist()
    assert same
    for field in a:
        same = (a[field].eq(b[field]) | (a[field].isna() & b[field].isna())).fillna(False).all()
        assert same, field
