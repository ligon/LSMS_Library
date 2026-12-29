"""GH #2182 stage 2 (ruled 2026-12-22) -- Uganda 2019-20 set-rate employees.

The 2019-20 release asks Q78 "In the last month, how much did you earn?" only
of employees paid other than at a set rate; an employee paid a set rate
(Q77 = 1 or 2) gives the rate (Q31A) and its period (Q31C) instead.  Ruled:
- B1: both.  ``Uganda::earnings::set-rate-estimate`` values the main job's
  last-month pay from the rate, and ``labor`` serves the recorded terms;
- B2: weeks per month is Q30B as recorded;
- B3: large and tiny rates are valued as recorded;
- B4 / B6: Hour, Other, a rate of 0, and a Day rate with no hours last week
  are left unvalued;
- B5: a served sum that still omits a set-rate job's pay carries
  ``Uganda::earnings::partial-sum``;
- B7: second jobs are not estimated.

Tiers: synthetic and wiring (always run, no credentials), held GSEC8
(credential gated).  Each rule has a mutant that a synthetic test kills
(ledger ``sweep-agw-uganda-earnings-rate-20261222``).
"""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root, data_root

NA = np.nan
GATE = 'Uganda::earnings::gate-zero'
EST = 'Uganda::earnings::set-rate-estimate'
PART = 'Uganda::earnings::partial-sum'
HOURS = 'Uganda::labor::last-week-hours'
UGANDA = countries_root() / 'Uganda'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2182b', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw GSEC8')

DAYS = [f's8q36{d}' for d in 'abcdefg']
HOURS_5 = (8, 8, 8, 8, 8, 0, 0)        # 40 hours on 5 days


def member(hh, *, screen=1, q22=NA, q77=NA, rate=NA, period=NA, weeks=NA, q78=NA,
           q41=NA, q79=NA, rate2=NA, period2=NA, q80=NA, hours=(NA,) * 7):
    row = {'hhid': hh, 's8q04': screen, 's8q22': q22, 's8q77': q77, 's8q31a': rate,
           's8q31c': period, 's8q30b': weeks, 's8q78': q78, 's8q41': q41, 's8q79': q79,
           's8q45b': rate2, 's8q45c': period2, 's8q80': q80}
    row.update(dict(zip(DAYS, hours)))
    return row


def set_rate(hh, rate, period, weeks=4, hours=HOURS_5, q77=1, **kw):
    """A main-job employee paid a set rate: Q31C codes 1 Hour 2 Day 3 Week 4 Month 96 Other."""
    return member(hh, q22=1, q77=q77, rate=rate, period=period, weeks=weeks, hours=hours, **kw)


def gsec8(members, wave='2019-20'):
    df = pd.DataFrame(members)
    num = [c for c in df if c != 'hhid']
    df[num] = df[num].astype('float64')
    df[ug.EARNINGS_SOURCES[wave]['pid']] = [float(k + 1) for k in range(len(df))]
    return df


def roster(df, wave='2019-20'):
    src, p7 = ug.EARNINGS_SOURCES[wave], ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    out = pd.DataFrame({p7['r_hhid']: df[src['hhid']].to_numpy(),
                        p7['r_pid']: df[src['pid']].to_numpy(), p7['age']: 30.0})
    if p7.get('age_99_year'):
        out[p7['age_99_year']] = NA
    return out


def rule(members, wave='2019-20'):
    df = gsec8(members, wave)
    return ug.earnings_household_rule(df, wave, None, roster(df, wave))


def served(members, wave='2019-20'):
    df = gsec8(members, wave)
    return ug.earnings_for_wave(df, wave, None, roster(df, wave))


def one(period, rate=10_000.0, weeks=4.0, days=5):
    out = ug.derive_set_rate_earnings(pd.Series([rate]), pd.Series([period], dtype='string'),
                                      pd.Series([weeks]), pd.Series([days], dtype='Int64'))
    return out['estimate'].iloc[0], out['basis'].iloc[0]


# ---------------------------------------------------------------------------
# the member-level estimate (rulings B2, B3, B4, B6)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('period, rate, weeks, days, value, basis', [
    ('Month', 300_000, 4, 5, 300_000, 'month'),
    ('Month', 300_000, NA, NA, 300_000, 'month'),     # a monthly rate needs no Q30B
    ('Week', 50_000, 3, 5, 150_000, 'week'),          # B2: Q30B as recorded, not 52/12
    ('Day', 10_000, 3, 5, 150_000, 'day'),            # days with hours x Q30B, not hours
    ('Day', 5_300_000, 4, 6, 127_200_000, 'day'),     # B3: a large rate valued as recorded
    ('Day', 1, 4, 5, 20, 'day'),                      # B3: a tiny rate valued as recorded
    ('Day', 10_000, 4, 0, NA, 'day-no-hours'),        # B6
    ('Day', 10_000, 4, None, NA, 'day-no-hours'),     # B6: no hours recorded at all
    ('Hour', 2_000, 4, 5, NA, 'hour'),                # B4
    ('Other', 100, 4, 5, NA, 'other'),
    ('Month', 0, 4, 5, NA, 'rate-not-positive'),      # B6: the monthly 0
    ('Month', NA, 4, 5, NA, 'rate-missing'),
    ('Week', 50_000, NA, 5, NA, 'weeks-missing'),
    ('Day', 10_000, 0, 5, NA, 'weeks-missing'),
])
def test_the_estimate_by_period(period, rate, weeks, days, value, basis):
    est, why = one(period, rate, weeks, pd.NA if days is None else days)
    assert why == basis
    if np.isnan(value):
        assert np.isnan(est)
    else:
        assert est == value


def test_an_estimate_is_never_zero():
    periods = ['Hour', 'Day', 'Week', 'Month', 'Other']
    grid = [(p, r, w, d) for p in periods for r in (0, 1, 500) for w in (0, 1, 4) for d in (0, 1, 7)]
    out = ug.derive_set_rate_earnings(pd.Series([g[1] for g in grid], dtype='float64'),
                                      pd.Series([g[0] for g in grid], dtype='string'),
                                      pd.Series([g[2] for g in grid], dtype='float64'),
                                      pd.Series([g[3] for g in grid], dtype='Int64'))
    assert not (out['estimate'] == 0).any()
    assert out['estimate'].notna().sum() == 3 * 2 * 3 + 3 * 2 * 2 + 2 * 2 * 2


def test_an_unknown_period_is_refused():
    with pytest.raises(ValueError, match='unknown periods'):
        one('Fortnight')


def test_the_period_codes_are_the_release_labels():
    assert ug.PAY_PERIODS == {
        's8q31c': {1: 'Hour', 2: 'Day', 3: 'Week', 4: 'Month', 96: 'Other'},
        's8q45c': {1: 'Hour', 2: 'Day', 3: 'Week', 4: 'Month', 5: 'Other'}}
    got = ug.pay_period(pd.Series([1, 2, 3, 4, 96, NA]), 's8q31c')
    assert got.tolist()[:5] == ['Hour', 'Day', 'Week', 'Month', 'Other'] and pd.isna(got.iloc[5])
    assert ug.pay_period(pd.Series([5.0]), 's8q45c').tolist() == ['Other']
    with pytest.raises(ValueError, match='pay-period codes'):
        ug.pay_period(pd.Series([5.0]), 's8q31c')


def test_last_week_hours_counts_a_zero_and_keeps_a_blank_week_blank():
    df = pd.DataFrame([dict(zip(DAYS, h)) for h in
                       [HOURS_5, (0,) * 7, (NA,) * 7, (6, NA, NA, NA, NA, NA, NA)]])
    got = ug.derive_last_week_hours(df, DAYS)
    assert got['HoursLastWeek'].tolist()[:2] == [40.0, 0.0] and np.isnan(got['HoursLastWeek'][2])
    assert got['DaysLastWeek'].tolist()[:2] == [5, 0] and pd.isna(got['DaysLastWeek'][2])
    assert got['HoursLastWeek'][3] == 6 and got['DaysLastWeek'][3] == 1
    assert str(got['DaysLastWeek'].dtype) == 'Int64'


# ---------------------------------------------------------------------------
# the household rule and its keys (rulings B1, B5, B7)
# ---------------------------------------------------------------------------

def test_a_set_rate_household_is_estimated_and_keyed():
    out = served([set_rate('a', 300_000, 4), member('a', screen=2)])
    assert out.loc['a', 'Earnings'] == 300_000 and out.loc['a', 'Derivation'] == EST


@pytest.mark.parametrize('q77', [1, 2])
def test_both_set_rate_codes_are_estimated(q77):
    r = rule([set_rate('a', 50_000, 3, weeks=3, q77=q77)])
    assert r.loc['a', 'rule'] == 'estimated' and r.loc['a', 'Estimate'] == 150_000


def test_a_commission_rate_is_not_estimated():
    """Q77 = 3 is not a set rate, even with a rate recorded."""
    r = rule([set_rate('a', 50_000, 3, q77=3)])
    assert r.loc['a', 'rule'] == 'unrecorded' and np.isnan(r.loc['a', 'Estimate'])


def test_a_reported_sum_and_an_estimate_add():
    r = rule([member('a', q22=1, q77=3, q78=100.0), set_rate('a', 1_000, 3)])
    assert r.loc['a', 'rule'] == 'estimated'
    assert (r.loc['a', 'Reported'], r.loc['a', 'Estimate'], r.loc['a', 'Earnings']) == (100, 4_000, 4_100)
    assert not r.loc['a', 'partial']


def test_a_recorded_amount_wins():
    """A set-rate member whose Q78 is recorded (2018-19 style) is not estimated on top."""
    r = rule([set_rate('a', 300_000, 4, q78=250_000.0)])
    assert r.loc['a', 'rule'] == 'reported' and r.loc['a', 'Earnings'] == 250_000
    assert np.isnan(r.loc['a', 'Estimate'])


def test_the_estimate_is_2019_20_only():
    """2018-19 asked Q78 of the set-rate group too: a blank there is not estimated."""
    members = [set_rate('a', 300_000, 4)]
    assert set(ug.SET_RATE_SOURCES) == {'2019-20'}
    assert rule(members, '2018-19').loc['a', 'rule'] == 'unrecorded'
    assert rule(members, '2019-20').loc['a', 'rule'] == 'estimated'


def test_a_second_job_is_not_estimated():
    """B7: a household whose only routed worker is a set-rate second job stays dropped."""
    m = member('a', screen=1, q41=1, q79=1, rate2=10_000.0, period2=4)
    assert rule([m]).loc['a', 'rule'] == 'unrecorded'


@pytest.mark.parametrize('members, partial', [
    # an unvalued set-rate main job beside a reported amount
    ([member('a', q22=1, q77=3, q78=100.0), set_rate('a', 2_000, 1)], True),
    ([member('a', q22=1, q77=3, q78=100.0), set_rate('a', 10_000, 2, hours=(0,) * 7)], True),
    ([member('a', q22=1, q77=3, q78=100.0), set_rate('a', 0, 4)], True),
    ([member('a', q22=1, q77=3, q78=100.0), set_rate('a', 100, 96)], True),
    # a set-rate second job beside a valued main job
    ([set_rate('a', 300_000, 4, q41=1, q79=2)], True),
    # an ordinary blank (Q77 = 3, Q78 blank) is not the routing gap
    ([member('a', q22=1, q77=3), set_rate('a', 300_000, 4)], False),
    # a non-set-rate second job with a blank Q80 is not either
    ([set_rate('a', 300_000, 4, q41=1, q79=3)], False),
    ([set_rate('a', 300_000, 4)], False),
])
def test_the_partial_key_marks_the_routing_gap_only(members, partial):
    assert bool(rule(members).loc['a', 'partial']) is partial


def test_the_keys_on_a_served_row():
    out = served([
        *[set_rate('a', 300_000, 4, q41=1, q79=1)],                   # estimate + partial
        member('b', q22=1, q77=3, q78=100.0), set_rate('b', 2_000, 1),  # reported + partial
        set_rate('c', 300_000, 4),                                       # estimate
        member('d', screen=2, q22=3),                                    # gate-zero
        member('e', q22=1, q77=3, q78=5.0),                              # reported
    ])
    assert out['Derivation'].fillna('NA').to_dict() == {
        'a': f'{PART}+{EST}', 'b': PART, 'c': EST, 'd': GATE, 'e': 'NA'}
    assert str(out['Derivation'].dtype) == 'string'


def test_the_separator_is_the_registrys():
    from lsms_library.derivations import MULTI_SEP
    assert ug._MULTI_SEP == MULTI_SEP
    assert ug._earnings_keys('estimated', True) == MULTI_SEP.join(sorted([EST, PART]))


def test_gate_zero_and_reported_are_unchanged_in_2019_20():
    r = rule([member('a', screen=2, q22=6), member('b', q22=1, q77=96, q78=40.0)])
    assert r['rule'].to_dict() == {'a': 'gate-zero', 'b': 'reported'}
    assert r.loc['b', 'Earnings'] == 40 and not r['partial'].any()


@pytest.mark.parametrize('q22', [2, NA])
def test_an_estimate_needs_main_job_status_q22_1(q22):
    """N2 of the #2283 review: Q77 is recorded only for Q22 = 1 in the release,
    so no held row tests the condition. A member with every set-rate term but
    Q22 != 1 is not a set-rate employee and gets no estimate."""
    m = member('a', q22=q22, q77=1, rate=300_000, period=4, weeks=4, hours=HOURS_5)
    got = ug.set_rate_members(gsec8([m]), '2019-20')
    assert not got['set_rate'].any() and got['estimate'].isna().all()
    assert got['basis'].isna().all() and not got['main_unvalued'].any()
    r = rule([m])
    assert r.loc['a', 'rule'] == 'unrecorded' and np.isnan(r.loc['a', 'Estimate'])


@pytest.mark.parametrize('hours, days, value', [
    ((8,) * 7, 7, 280_000),                    # hours on all seven days
    ((0, 0, 0, 0, 0, 0, 8), 1, 40_000),        # hours on the seventh cell only
])
def test_the_seventh_day_counts(hours, days, value):
    """N3 of the #2283 review: a Day rate counts the seventh day (Q36G), so CI
    pins it without the held tier."""
    got = ug.derive_last_week_hours(pd.DataFrame([dict(zip(DAYS, hours))]), DAYS)
    assert got['DaysLastWeek'].tolist() == [days] and got['HoursLastWeek'].tolist() == [sum(hours)]
    m = set_rate('a', 10_000, 2, weeks=4, hours=hours)
    r = rule([m])
    assert r.loc['a', 'rule'] == 'estimated' and r.loc['a', 'Estimate'] == value
    main = _labor([m]).loc[('2019-20', 'a', '1', 'main')]
    assert main['DaysLastWeek'] == days and main['HoursLastWeek'] == sum(hours)


# ---------------------------------------------------------------------------
# labor (ruling B1): the terms as recorded
# ---------------------------------------------------------------------------

def _labor(members, wave='2019-20'):
    df = gsec8(members, wave)
    df['hhid'] = df['hhid'].astype(str)
    return ug.labor_for_wave(df, wave)


def test_labor_serves_the_terms_as_recorded():
    lab = _labor([set_rate('a', 10_000, 2, weeks=3, q41=1, q79=1, rate2=7.0, period2=5),
                  member('a', q22=6, hours=(5, 5, 0, 0, 0, 0, 0)),
                  member('b')])
    assert list(lab.index.names) == ['t', 'i', 'pid', 'job']
    main = lab.loc[('2019-20', 'a', '1', 'main')]
    assert (main['Earnings'], main['EarningsUnit'], main['WeeksPerMonth']) == (10_000, 'Day', 3)
    assert (main['HoursLastWeek'], main['DaysLastWeek'], main['Derivation']) == (40, 5, HOURS)
    second = lab.loc[('2019-20', 'a', '1', 'secondary')]
    assert (second['Earnings'], second['EarningsUnit']) == (7, 'Other')
    assert np.isnan(second['HoursLastWeek']) and pd.isna(second['Derivation'])
    farm = lab.loc[('2019-20', 'a', '2', 'main')]
    assert pd.isna(farm['Earnings']) and farm['HoursLastWeek'] == 10 and farm['DaysLastWeek'] == 2
    assert farm['Derivation'] == HOURS
    # a member with no recorded term has no row
    assert 'b' not in lab.index.get_level_values('i')
    assert {str(lab[c].dtype) for c in ['EarningsUnit', 'Derivation']} == {'string'}


def test_labor_serves_no_2018_19_second_job():
    """2018-19's Q45B is the older in-kind value, not the set rate."""
    assert ug.PAY_TERMS_SOURCES['2018-19']['secondary'] is None
    assert ug.PAY_TERMS_SOURCES['2019-20']['secondary'] == {'rate': 's8q45b', 'period': 's8q45c'}
    lab = _labor([set_rate('a', 10_000, 2, q41=1, q79=1, rate2=7.0, period2=2)], '2018-19')
    assert set(lab.index.get_level_values('job')) == {'main'}


def test_every_estimate_is_recomputed_from_labor_alone():
    members = [set_rate('a', 10_000, 2, weeks=3), set_rate('a', 50_000, 3, weeks=2),
               set_rate('b', 300_000, 4, weeks=NA), set_rate('c', 2_000, 1)]
    df = gsec8(members)
    df['hhid'] = df['hhid'].astype(str)
    want = ug.set_rate_members(df, '2019-20')['estimate'].to_numpy()
    m = ug.labor_for_wave(df, '2019-20').xs('main', level='job')
    got = ug.derive_set_rate_earnings(m['Earnings'], m['EarningsUnit'], m['WeeksPerMonth'],
                                      m['DaysLastWeek'])['estimate'].to_numpy()
    np.testing.assert_array_equal(got, want)


# ---------------------------------------------------------------------------
# wiring
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('wave, fn', [('2018-19', 'GSEC8.dta'), ('2019-20', 'HH/gsec8.dta')])
def test_each_labor_script_reads_gsec8_and_applies_the_rule(wave, fn):
    script = (UGANDA / wave / '_' / 'labor.py').read_text()
    tree = ast.parse(script)
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and getattr(n.func, 'id', None) == 'labor_for_wave']
    assert len(calls) == 1 and calls[0].args[1].value == wave
    assert f"get_dataframe('../Data/{fn}', convert_categoricals=False)" in script
    assert "to_parquet(out, 'labor.parquet')" in script


def test_only_the_two_waves_declare_labor():
    have = sorted(p.parent.parent.name for p in UGANDA.glob('*/_/labor.py'))
    assert have == sorted(ug.PAY_TERMS_SOURCES) == ['2018-19', '2019-20']


def test_the_scheme_declares_labor():
    scheme = yaml.safe_load((UGANDA / '_' / 'data_scheme.yml').read_text()
                            .replace('!make', ''))['Data Scheme']
    lab = scheme['labor']
    assert lab['index'] == '(t, i, pid, job)' and lab['materialize'] == 'make'
    assert {k: v for k, v in lab.items() if k not in ('index', 'materialize')} == {
        'Earnings': 'float', 'EarningsUnit': 'str', 'WeeksPerMonth': 'float',
        'HoursLastWeek': 'float', 'DaysLastWeek': 'int'}
    assert 'Derivation' not in lab


def test_the_canonical_schema_declares_the_column_optional():
    import lsms_library
    info = yaml.safe_load((Path(lsms_library.__file__).parent / 'data_info.yml').read_text())
    decl = info['Columns']['labor']['Derivation']
    assert decl['type'] == 'str' and decl['optional'] is True
    # Ethiopia, EHCVM and Malawi (GH #2275) extend the shared schema.
    # Uganda's own fields are checked separately above.
    assert set(info['Columns']['labor']) == {
        'Derivation', 'JobScreen', 'EmploymentStatus', 'EmployerTypeCode',
        'EmployerType', 'Currency', 'EarningsBasis', 'EarningsResponse',
        'EarningsUnitCode', 'PaymentMethodCode', 'PaymentMethod', 'OtherPay',
        'OtherPayResponse', 'OtherPayUnitCode', 'OtherPayUnit', 'MonthsPerYear',
        'vague', 'EmploymentStatusCode', 'JobScreenCheck', 'JobScreenConflict',
        'EarningsPeriodIssue', 'OtherPayPeriodIssue',
    }
    for field in ('vague', 'EmploymentStatusCode'):
        assert info['Columns']['labor'][field]['type'] == 'int'
    for field in ('JobScreenCheck', 'EarningsPeriodIssue', 'OtherPayPeriodIssue'):
        assert info['Columns']['labor'][field]['type'] == 'str'
    assert info['Columns']['labor']['JobScreenConflict']['type'] == 'bool'
    assert all(entry['optional'] is True for entry in info['Columns']['labor'].values())


def test_the_registry_declares_the_keys():
    from lsms_library.derivations import DerivationRecord
    reg = yaml.safe_load((UGANDA / '_' / 'derivations.yml').read_text())
    for key, fn, inputs, cols in [
            (EST, 'derive_set_rate_earnings', 'inputs_earnings_set_rate', ['Earnings']),
            (PART, 'earnings_household_rule', 'inputs_earnings_partial', ['Earnings']),
            (HOURS, 'derive_last_week_hours', 'inputs_labor_hours',
             ['HoursLastWeek', 'DaysLastWeek'])]:
        rec = DerivationRecord.from_config(key, reg[key], 'Uganda')
        assert reg[key]['function'].endswith(f'uganda:{fn}')
        assert reg[key]['inputs'].endswith(f'uganda:{inputs}')
        assert reg[key]['columns'] == cols and reg[key]['rows'] == {}
        assert rec.resolve().__qualname__ == fn and callable(getattr(ug, fn))
        assert callable(rec.resolve('inputs'))
    assert reg[EST]['waves'] == reg[PART]['waves'] == ['2019-20']
    assert reg[HOURS]['waves'] == ['2018-19', '2019-20']


def _headings():
    text = (UGANDA / '_' / 'CONTENTS.org').read_text(encoding='utf-8')
    return [line[2:] for line in text.splitlines() if line.startswith('* ')]


@pytest.mark.parametrize('key, section', [
    (EST, 'earnings stage 2: the 2019-20 set-rate employees'),
    (PART, 'earnings stage 2: the 2019-20 set-rate employees'),
    (HOURS, 'labor: the recorded pay terms and last-week hours, per job'),   # N1
])
def test_each_contents_pointer_names_its_section(key, section):
    reg = yaml.safe_load((UGANDA / '_' / 'derivations.yml').read_text())
    assert reg[key]['contents'] == f'Uganda/_/CONTENTS.org, "{section}"'
    assert sum(h.startswith(section) for h in _headings()) == 1


def test_the_commission_of_q77_2_is_disclosed():
    """F1 of the #2283 review: Q77 = 2 is valued at its set rate only. The
    estimate key states the omission, and the partial key says why such a
    household does not carry it."""
    reg = yaml.safe_load((UGANDA / '_' / 'derivations.yml').read_text())
    stated = [a for a in reg[EST]['assumptions'] if 'commission' in a['text']]
    assert len(stated) == 1 and 'understate' in stated[0]['text']
    assert 'both a set rate and on the commission basis of sales' in stated[0]['text']
    assert 'Q77 = 2' in reg[PART]['rule'] and 'commission' in reg[PART]['rule']
    contents = (UGANDA / '_' / 'CONTENTS.org').read_text(encoding='utf-8')
    assert 'the commission is not recorded' in contents


# ---------------------------------------------------------------------------
# held source: the counts in CONTENTS.org, derivations.yml and the ledger
# ---------------------------------------------------------------------------

def _held(wave):
    from lsms_library.local_tools import get_dataframe
    path = str(UGANDA / wave / 'Data' / ug.EARNINGS_FILES[wave])
    return (get_dataframe(path, convert_categoricals=False),
            get_dataframe(path, convert_categoricals=False, missing_codes=False),
            get_dataframe(str(UGANDA / wave / 'Data' / ug.GSEC2_FILES[wave]),
                          convert_categoricals=False))


@pytest.fixture(scope='module')
def held_2019():
    df, nat, ros = _held('2019-20')
    return df, nat, ug.earnings_household_rule(df, '2019-20', nat, ros), \
        ug.earnings_for_wave(df, '2019-20', nat, ros)


@pytest.mark.requires_s3
@needs_data
def test_held_2019_20_households(held_2019):
    df, nat, r, out = held_2019
    assert r['rule'].value_counts().to_dict() == {
        'reported': 253, 'estimated': 862, 'gate-zero': 1764, 'unrecorded': 185}
    est = r[r['rule'] == 'estimated']
    new, raised = est[est['Reported'].isna()], est[est['Reported'].notna()]
    # 814 of the 999 once dropped are served, 776 of them with every routed job valued.
    assert (len(new), int((~new['partial']).sum()), int(new['partial'].sum())) == (814, 776, 38)
    assert new['Estimate'].sum() == 378_186_218 and new['Estimate'].median() == 245_500
    # 48 served values rise, by 14,182,000 UGX in all; the reported part is unchanged.
    assert len(raised) == 48 and raised['Estimate'].sum() == 14_182_000
    assert (raised['Earnings'] == raised['Reported'] + raised['Estimate']).all()
    assert int(raised['partial'].sum()) == 4
    assert len(out) == 2_879


@pytest.mark.requires_s3
@needs_data
def test_held_2019_20_derivation_partition(held_2019):
    *_, out = held_2019
    assert out['Derivation'].astype(object).fillna('NA').value_counts().to_dict() == {
        GATE: 1764, EST: 820, f'{PART}+{EST}': 42, PART: 6, 'NA': 247}


@pytest.mark.requires_s3
@needs_data
def test_held_2019_20_members_and_the_185_still_dropped(held_2019):
    df, nat, r, _ = held_2019
    m = ug.set_rate_members(df, '2019-20', nat)
    assert int(m['set_rate'].sum()) == 1_120
    assert m.loc[m['set_rate'], 'basis'].value_counts().to_dict() == {
        'month': 630, 'day': 390, 'week': 61, 'other': 14, 'day-no-hours': 13, 'hour': 11,
        'rate-not-positive': 1}
    assert int(m['estimate'].notna().sum()) == 1_081 and not (m['estimate'] == 0).any()
    hh = df['hhid']
    g = pd.DataFrame({
        'main': pd.to_numeric(df['s8q22']).eq(1).to_numpy(),
        'routed': (pd.to_numeric(df['s8q22']).eq(1) | pd.to_numeric(df['s8q41']).eq(1)).to_numpy(),
        'second_sr': (pd.to_numeric(df['s8q41']).eq(1)
                      & pd.to_numeric(df['s8q79']).isin(ug.SET_RATE_CODES)).to_numpy(),
        **{b: m['basis'].eq(b).fillna(False).to_numpy() for b in ['other', 'hour', 'day-no-hours']},
    }, index=df.index).groupby(hh).any().reindex(r.index[r['rule'] == 'unrecorded'])
    second_only = ~g['main'] & g['second_sr']
    nobody = ~g['routed']
    rest = g[~second_only & ~nobody]
    assert (int(second_only.sum()), int(nobody.sum()), len(rest)) == (106, 55, 24)
    assert {b: int(rest[b].sum()) for b in ['other', 'hour', 'day-no-hours']} == {
        'other': 9, 'hour': 7, 'day-no-hours': 8}


@pytest.mark.requires_s3
@needs_data
def test_held_2019_20_partial_households(held_2019):
    df, nat, r, _ = held_2019
    m = ug.set_rate_members(df, '2019-20', nat)
    hh = df['hhid']
    main_gap = pd.Series(m['main_unvalued'].to_numpy(), index=df.index).groupby(hh).any()
    rep = r.index[(r['rule'] == 'reported') & r['partial']]
    # 3 of the 51 reported households with a set-rate main job are not reached;
    # 3 more are partial through a set-rate second job.
    assert (int(main_gap.reindex(rep).sum()), len(rep)) == (3, 6)
    # Counting every routed job left blank would add one household (Q77 = 3, Q78 blank).
    main = pd.to_numeric(df['s8q22']).eq(1)
    blank = main & ~pd.to_numeric(df['s8q77']).isin(ug.SET_RATE_CODES) & df['s8q78'].isna()
    extra = pd.Series(blank.to_numpy(), index=df.index).groupby(hh).any().reindex(r.index)
    served = r['rule'].isin(['reported', 'estimated'])
    assert int((extra & served & ~r['partial']).sum()) == 1


@pytest.mark.requires_s3
@needs_data
def test_held_2019_20_rates_valued_as_recorded(held_2019):
    df, nat, *_ = held_2019
    m = ug.set_rate_members(df, '2019-20', nat)
    period = ug.pay_period(df['s8q31c'], 's8q31c')
    rate = pd.to_numeric(df['s8q31a'])
    valued = m['estimate'].notna()
    assert int((valued & period.eq('Day') & rate.ge(100_000)).sum()) == 3
    assert int((valued & period.eq('Day') & rate.ge(50_000)).sum()) == 8
    tiny = sorted((p, float(x), b) for p, x, b in zip(period[m['set_rate'] & rate.lt(1_000)],
                                                       rate[m['set_rate'] & rate.lt(1_000)],
                                                       m['basis'][m['set_rate'] & rate.lt(1_000)]))
    assert tiny == [('Day', 1.0, 'day'), ('Day', 500.0, 'day'), ('Month', 0.0, 'rate-not-positive'),
                    ('Other', 100.0, 'other'), ('Week', 7.0, 'week')]


@pytest.mark.requires_s3
@needs_data
def test_held_2018_19_validation():
    """2018-19's set-rate members answered both the rate and Q78."""
    df, nat, ros = _held('2018-19')
    assert ug.earnings_household_rule(df, '2018-19', nat, ros)['rule'].value_counts().to_dict() == {
        'reported': 1190, 'gate-zero': 1953, 'unrecorded': 37}
    num = lambda c: pd.to_numeric(df[c], errors='raise')
    setr = num('s8q22').eq(1) & num('s8q77').isin(ug.SET_RATE_CODES)
    period = ug.pay_period(df['s8q31c'], 's8q31c')
    days = ug.derive_last_week_hours(df, DAYS)['DaysLastWeek']
    est = ug.derive_set_rate_earnings(num('s8q31a'), period, num('s8q30b'), days)['estimate'].where(setr)
    amt, rate = num('s8q78'), num('s8q31a')
    ok = setr & rate.gt(0) & amt.gt(0)
    v = ok & est.notna()
    ratio = est[v] / amt[v]

    def within(r, k):
        return round(float(((r >= 1 / k) & (r <= k)).mean()), 3)

    assert (int(ok.sum()), int(v.sum())) == (1_040, 1_005)
    assert ratio.median() == 1.0 and (within(ratio, 1.25), within(ratio, 2)) == (0.780, 0.913)
    assert round(float(est[v].sum() / amt[v].sum()), 2) == 1.41
    dw = period[v].isin(['Day', 'Week'])
    assert int(dw.sum()) == 368 and round(float(ratio[dw].median()), 3) == 0.933
    assert (within(ratio[dw], 1.25), within(ratio[dw], 2)) == (0.476, 0.793)
    repeat = (amt[v] == rate[v]) & dw
    assert int(repeat.sum()) == 14
    assert round(float(est[v][~repeat].sum() / amt[v][~repeat].sum()), 3) == 0.988
    # households, as if 2018-19 were routed like 2019-20
    hh = df['hhid']
    amounts = df[['s8q78', 's8q80']].apply(pd.to_numeric)
    true = amounts.groupby(hh).sum(min_count=1).sum(axis=1, min_count=1)
    sim = amounts.copy()
    sim.loc[setr, 's8q78'] = est[setr]
    simh = sim.groupby(hh).sum(min_count=1).sum(axis=1, min_count=1)
    rep = ug.earnings_household_rule(df, '2018-19', nat, ros)
    aff = pd.Index(hh[setr].unique())
    aff = aff[aff.isin(rep.index[rep['rule'] == 'reported'])]
    hr = (simh / true).reindex(aff)
    hr = hr[true.reindex(aff) > 0]
    assert (len(aff), int(simh.reindex(aff).notna().sum())) == (860, 835)
    assert hr.median() == 1.0 and (within(hr.dropna(), 1.25), within(hr.dropna(), 2)) == (0.793, 0.925)
    # F1: Q77 = 2 is valued at its set rate only (commission omitted).
    q2 = num('s8q77')[v].eq(2)
    assert int(q2.sum()) == 65 and round(float(ratio[q2].median()), 3) == 0.960
    assert within(ratio[q2], 2) == 0.892 and round(float(ratio[~q2].median()), 3) == 1.0


@pytest.mark.requires_s3
@needs_data
def test_held_2019_20_q77_2_members(held_2019):
    """F1: the Q77 = 2 members and households the commission omission touches."""
    df, nat, r, _ = held_2019
    m = ug.set_rate_members(df, '2019-20', nat)
    q2 = m['estimate'].notna() & pd.to_numeric(df['s8q77']).eq(2)
    assert int(q2.sum()) == 59 and m.loc[q2, 'estimate'].sum() == 34_953_656
    sub = r.reindex(pd.Index(df.loc[q2, 'hhid'].unique()))
    assert len(sub) == 57 and set(sub['rule']) == {'estimated'}
    unkeyed = sub[~sub['partial'].astype(bool)]
    assert len(unkeyed) == 55 and int(unkeyed['Reported'].isna().sum()) == 52


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave, rows, earnings, units', [
    ('2018-19', {'main': 6_706}, 1_058, {'Month': 657, 'Day': 328, 'Week': 46, 'Other': 24, 'Hour': 10}),
    ('2019-20', {'main': 7_687, 'secondary': 168}, 1_283,
     {'Month': 658, 'Day': 518, 'Week': 74, 'Other': 21, 'Hour': 17}),
])
def test_held_labor(wave, rows, earnings, units):
    df, *_ = _held(wave)
    lab = ug.labor_for_wave(df, wave)
    assert lab.index.get_level_values('job').value_counts().to_dict() == rows
    assert int(lab['Earnings'].notna().sum()) == earnings
    assert lab['EarningsUnit'].value_counts().to_dict() == units
    assert (lab['Derivation'].notna() == lab['HoursLastWeek'].notna()).all()
    if wave == '2019-20':
        m = lab.xs('main', level='job')
        got = ug.derive_set_rate_earnings(m['Earnings'], m['EarningsUnit'], m['WeeksPerMonth'],
                                          m['DaysLastWeek'])['estimate']
        want = ug.set_rate_members(df, wave)['estimate']
        key = df['hhid'].map(ug.format_id) + '|' + df['pid'].map(ug.format_id)
        want = pd.Series(want.to_numpy(), index=key.to_numpy()).dropna()
        got.index = m.index.get_level_values('i') + '|' + m.index.get_level_values('pid')
        assert len(want) == 1_081
        np.testing.assert_array_equal(got.reindex(want.index).to_numpy(), want.to_numpy())


@pytest.mark.requires_s3
@needs_data
def test_held_inputs_return_the_households_of_each_key():
    from lsms_library import Country
    uga = Country('Uganda', preload_panel_ids=False)
    est = uga.derivation_inputs(EST, wave='2019-20')
    assert est.index.get_level_values('i').nunique() == 862
    part = uga.derivation_inputs(PART, wave='2019-20')
    assert part.index.get_level_values('i').nunique() == 48
    dropped = uga.derivation_inputs('Uganda::earnings::unrecorded-dropped', wave='2019-20')
    assert dropped.index.get_level_values('i').nunique() == 185
    assert set(dropped.index.get_level_values('i')).isdisjoint(est.index.get_level_values('i'))
    hours = uga.derivation_inputs(HOURS, wave='2019-20')
    assert len(hours) == 7_687


def _keys_of(frame, levels):
    return set(zip(*(frame.index.get_level_values(n).astype(str) for n in levels)))


@pytest.mark.requires_s3
@needs_data
def test_held_inputs_join_the_served_rows(tmp_path, monkeypatch):
    """Each key's inputs are exactly the served rows that carry it, after the
    framework re-keys ``i`` through ``updated_ids`` on both sides."""
    from lsms_library import Country
    uga = Country('Uganda', preload_panel_ids=False)
    earn = uga.earnings()
    earn = earn[earn.index.get_level_values('t') == '2019-20']
    deriv = earn['Derivation'].astype(object).fillna('')
    for key in (EST, PART):
        served = _keys_of(earn[deriv.str.split('+').map(lambda ks: key in ks).to_numpy()], ['t', 'i'])
        assert served and _keys_of(uga.derivation_inputs(key, wave='2019-20'), ['t', 'i']) == served
    # A cold ``labor()`` deletes and rewrites two wave files that
    # test_uganda_invariance.py compares, perhaps on another worker at that moment.
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    data_root.cache_clear()
    uga = Country('Uganda', preload_panel_ids=False)
    lab = uga.labor()
    assert (tmp_path / 'Uganda' / '2019-20' / '_' / 'labor.parquet').exists()
    keyed = lab[(lab['Derivation'] == HOURS).fillna(False).to_numpy()]
    assert set(keyed.index.get_level_values('job')) == {'main'}
    assert _keys_of(uga.derivation_inputs(HOURS), ['t', 'i', 'pid']) == _keys_of(keyed, ['t', 'i', 'pid'])
