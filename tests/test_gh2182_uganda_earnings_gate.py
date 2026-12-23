"""GH #2182 (P3, ruled 2026-12-21) -- Uganda ``earnings``: a blank is not a zero.

A reported amount wins.  A household whose GSEC8 payment amounts are all
blank is served 0, under ``Uganda::earnings::gate-zero``, only when every
member GSEC8 holds answered the paid-employment screen (Q4) with an explicit
No and no member was routed to an earnings question; every other all-blank
household is dropped (``Uganda::earnings::unrecorded-dropped``).  2005-06
has no screen, so every all-blank household there is dropped.  Only members at
or above Section 8's age floor are judged (ruling on section 6 Q1,
2026-12-21): a member below it with a blank screen was never asked.

Tiers: synthetic (always run), wiring (always run), held GSEC8 (credential
gated).
"""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

NA = np.nan
GATE = 'Uganda::earnings::gate-zero'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2182', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw GSEC8')


def _gsec8(rows, wave='2011-12'):
    """rows: (hh, screen, q22, q41, main_cash, main_kind, second_cash, second_kind);
    member ids 1, 2, ... in row order."""
    src = ug.EARNINGS_SOURCES[wave]
    cols = [src['hhid'], src['screen'], src['main_status'], src['second_status'], *src['amounts']]
    df = pd.DataFrame([list(r) for r in rows], columns=cols).astype(
        {c: 'float64' for c in cols[1:]})
    df[src['pid']] = [float(k + 1) for k in range(len(df))]
    # 2019-20 also reads the set-rate terms (stage 2); a blank one changes nothing here.
    sr = ug.SET_RATE_SOURCES.get(wave)
    if sr is not None:
        for c in [sr['pay_type'], sr['rate'], sr['period'], sr['weeks'], *sr['hours'],
                  sr['second_pay_type']]:
            df[c] = NA
    return df


def _roster(df, wave='2011-12', ages=None):
    """A GSEC2 for ``df``'s members: every member 30 unless ``ages`` (by row) says."""
    src, p7 = ug.EARNINGS_SOURCES[wave], ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    age = [30.0] * len(df) if ages is None else [NA if a is None else float(a) for a in ages]
    roster = pd.DataFrame({p7['r_hhid']: df[src['hhid']].to_numpy(),
                           p7['r_pid']: df[src['pid']].to_numpy(), p7['age']: age})
    if p7.get('age_99_year'):
        roster[p7['age_99_year']] = NA
    return roster


def _rule(rows, wave='2011-12', native=None, ages=None):
    df = _gsec8(rows, wave)
    return ug.earnings_household_rule(df, wave, native, _roster(df, wave, ages))['rule'].to_dict()


def _served(df, wave='2011-12', native=None, ages=None):
    roster = None if ug.EARNINGS_SOURCES[wave]['screen'] is None else _roster(df, wave, ages)
    return ug.earnings_for_wave(df, wave, native, roster)


# ---------------------------------------------------------------------------
# synthetic
# ---------------------------------------------------------------------------

def test_a_reported_amount_wins_over_the_screen():
    out = _served(_gsec8([('a', 1, 1, NA, 500, NA, NA, NA),
                          ('a', 2, NA, NA, NA, NA, NA, NA),
                          ('b', 2, NA, NA, 0, NA, NA, NA)]), '2011-12')
    assert out.loc['a', 'Earnings'] == 500 and pd.isna(out.loc['a', 'Derivation'])
    # A reported 0 is an answer: served 0 with no key.
    assert out.loc['b', 'Earnings'] == 0 and pd.isna(out.loc['b', 'Derivation'])


def test_all_no_and_never_routed_is_gate_zero():
    out = _served(_gsec8([('a', 2, 3, NA, NA, NA, NA, NA),
                          ('a', 2, NA, 2, NA, NA, NA, NA)]), '2011-12')
    assert out.loc['a', 'Earnings'] == 0 and out.loc['a', 'Derivation'] == GATE
    assert str(out['Derivation'].dtype) == 'string'


@pytest.mark.parametrize('member', [
    ('a', 1, NA, NA, NA, NA, NA, NA),     # said Yes, amount blank
    ('a', NA, NA, NA, NA, NA, NA, NA),    # screen blank
    ('a', 2, 1, NA, NA, NA, NA, NA),      # said No but routed to main-job pay
    ('a', 2, NA, 1, NA, NA, NA, NA),      # said No but routed to second-job pay
])
def test_anything_short_of_an_unrouted_no_is_dropped(member):
    rows = [('a', 2, NA, NA, NA, NA, NA, NA), member]
    assert _rule(rows) == {'a': 'unrecorded'}
    assert 'a' not in _served(_gsec8(rows), '2011-12').index


#: Who is routed to second-job pay (Q45 / Q80): 2009-10 and 2010-11 ask it of
#: every second job, 2011-12 on only of Q41 == 1 (paid employee).  2005-06
#: has no screen.  A static pin for every wave: the review of PR #2243 (F4,
#: mutant B) flipped 2009-10 to Q41 == 1 only and no credential-free test failed.
SECOND_ANY = {'2005-06': None, '2009-10': True, '2010-11': True, '2011-12': False,
              '2013-14': False, '2015-16': False, '2018-19': False, '2019-20': False}


def test_second_job_routing_is_pinned_for_every_wave():
    assert {w: s.get('second_any') for w, s in ug.EARNINGS_SOURCES.items()} == SECOND_ANY


@pytest.mark.parametrize('wave', [w for w, any_job in SECOND_ANY.items() if any_job is not None])
def test_second_job_routing_differs_by_wave(wave):
    """2009-10 / 2010-11 ask Q45 of every second job; 2011-12 on only of Q41 == 1.

    A member who said No and whose second job is own-account work (Q41 = 3)
    was routed to second-job pay in the first two waves, so the household
    is unrecorded there and gate-zero after."""
    n_amounts = len(ug.EARNINGS_SOURCES[wave]['amounts'])
    rows = [('a', 2, NA, 3) + (NA,) * n_amounts]
    expected = 'unrecorded' if SECOND_ANY[wave] else 'gate-zero'
    assert _rule(rows, wave) == {'a': expected}


def test_a_decoded_code_is_recorded_not_blank():
    """An amount the missing-code layer decodes to NA never lands in the gate."""
    rows = [('a', 2, NA, NA, NA, NA, NA, NA)]
    native = _gsec8([('a', 2, NA, NA, 9999, NA, NA, NA)])
    assert _rule(rows, native=native) == {'a': 'unrecorded'}
    assert _rule(rows) == {'a': 'gate-zero'}


def test_2005_06_has_no_screen_so_blank_is_dropped():
    df = pd.DataFrame({'HHID': ['a', 'a', 'b'], 'h8q8a': [NA, NA, 40.], 'h8q8b': [NA, NA, NA]})
    out = _served(df, '2005-06')
    assert list(out.index) == ['b'] and out['Derivation'].isna().all()


def test_an_unexpected_screen_code_is_refused():
    with pytest.raises(ValueError, match='screen codes'):
        _rule([('a', 3, NA, NA, NA, NA, NA, NA)])


def test_a_reported_sum_is_the_legacy_sum_bit_for_bit():
    rng = np.random.default_rng(2182)
    n = 400
    rows = [(f'h{k % 90}', 1, 1, NA, *(rng.random(4) * 1e5).round(2)) for k in range(n)]
    df = _gsec8(rows, '2010-11')
    legacy = df.groupby('HHID')[ug.EARNINGS_SOURCES['2010-11']['amounts']].sum().sum(axis=1)
    got = _served(df, '2010-11')['Earnings']
    assert (got.to_numpy() == legacy.reindex(got.index).to_numpy()).all()


def test_the_native_read_must_be_the_same_rows():
    rows = [('a', 2, NA, NA, NA, NA, NA, NA)]
    with pytest.raises(ValueError, match='native read'):
        df = _gsec8(rows)
        ug.earnings_household_rule(df, '2011-12', _gsec8(rows + rows), _roster(df))


ADULT_NO = ('a', 2, NA, NA, NA, NA, NA, NA)
BLANK = ('a', NA, NA, NA, NA, NA, NA, NA)


@pytest.mark.parametrize('wave, age, expected', [
    ('2013-14', 7, 'gate-zero'),      # below 10: never asked, not judged
    ('2013-14', 9, 'gate-zero'),
    ('2013-14', 10, 'unrecorded'),    # at the floor: asked, the blank counts
    ('2013-14', None, 'unrecorded'),  # unknown age: judged
    ('2011-12', 7, 'unrecorded'),     # 2011-12's floor is 5
    ('2011-12', 4, 'gate-zero'),
    ('2015-16', 9, 'gate-zero'),
])
def test_a_blank_screen_below_the_floor_is_not_judged(wave, age, expected):
    """Ruling on section 6 Q1: judge only members at or above the module's floor."""
    assert _rule([ADULT_NO, BLANK], wave, ages=[30, age]) == {'a': expected}


def test_a_child_who_answered_is_judged():
    child_yes = ('a', 1, NA, NA, NA, NA, NA, NA)
    assert _rule([ADULT_NO, child_yes], '2013-14', ages=[30, 7]) == {'a': 'unrecorded'}
    child_routed = ('a', NA, 1, NA, NA, NA, NA, NA)
    assert _rule([ADULT_NO, child_routed], '2013-14', ages=[30, 7]) == {'a': 'unrecorded'}


def test_a_household_with_no_explicit_no_stays_out():
    """Only children below the floor, all blank: nobody said No, so no gate."""
    assert _rule([BLANK, BLANK], '2013-14', ages=[7, 8]) == {'a': 'unrecorded'}


def test_a_member_absent_from_the_roster_is_judged():
    df = _gsec8([ADULT_NO, BLANK], '2013-14')
    roster = _roster(df, '2013-14', [30, 7]).iloc[:1]
    assert ug.earnings_household_rule(df, '2013-14', None, roster)['rule'].to_dict() == {
        'a': 'unrecorded'}


def test_a_screened_wave_needs_the_roster():
    with pytest.raises(ValueError, match='pass roster='):
        ug.earnings_household_rule(_gsec8([ADULT_NO]), '2011-12')


# ---------------------------------------------------------------------------
# wiring
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('wave', sorted(ug.EARNINGS_SOURCES))
def test_every_wave_script_reads_its_file_twice_and_applies_the_rule(wave):
    script = (countries_root() / 'Uganda' / wave / '_' / 'earnings.py').read_text()
    tree = ast.parse(script)
    assert f"fn = '../Data/{ug.EARNINGS_FILES[wave]}'" in script
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and getattr(n.func, 'id', None) == 'earnings_for_wave']
    assert len(calls) == 1 and calls[0].args[1].value == wave
    reads = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and getattr(n.func, 'id', None) == 'get_dataframe']
    native = [r for r in reads if any(k.arg == 'missing_codes' and k.value.value is False
                                      for k in r.keywords)]
    screened = ug.EARNINGS_SOURCES[wave]['screen'] is not None
    assert len(reads) == (3 if screened else 2) and len(native) == 1
    if screened:
        # The GSEC2 ages go to the rule (ruling on section 6 Q1).
        assert f"roster = get_dataframe('../Data/{ug.GSEC2_FILES[wave]}'" in script
        assert [a.id for a in calls[0].args[2:]] == ['native', 'roster']


def test_the_registry_and_schema_declare_the_key():
    import lsms_library
    import yaml
    reg = yaml.safe_load((countries_root() / 'Uganda' / '_' / 'derivations.yml').read_text())
    assert reg[GATE]['rows'] == {} and reg[GATE]['columns'] == ['Earnings']
    assert '2005-06' not in reg[GATE]['waves']
    assert reg['Uganda::earnings::unrecorded-dropped']['rows'] == 0
    info = yaml.safe_load((Path(lsms_library.__file__).parent / 'data_info.yml').read_text())
    decl = info['Columns']['earnings']['Derivation']
    assert decl['type'] == 'str' and decl['optional'] is True
    # Never in data_scheme.yml, where it would be a required column.
    scheme = yaml.safe_load((countries_root() / 'Uganda' / '_' / 'data_scheme.yml').read_text()
                            .replace('!make', ''))
    assert 'Derivation' not in scheme['Data Scheme']['earnings']


# ---------------------------------------------------------------------------
# held source: the counts in CONTENTS.org and the ledger
# ---------------------------------------------------------------------------

HELD_COUNTS = {
    '2005-06': {'reported': 1456, 'unrecorded': 11},
    '2009-10': {'reported': 1587, 'gate-zero': 1168, 'unrecorded': 134},
    '2010-11': {'reported': 1312, 'gate-zero': 1219, 'unrecorded': 87},
    '2011-12': {'reported': 990, 'gate-zero': 1722, 'unrecorded': 93},
    '2013-14': {'reported': 1161, 'gate-zero': 1855, 'unrecorded': 103},
    '2015-16': {'reported': 1167, 'gate-zero': 2060, 'unrecorded': 78},
    '2018-19': {'reported': 1190, 'gate-zero': 1953, 'unrecorded': 37},
    # Stage 2 (ruled 2026-12-22): 814 of the 999 all-blank households and 48 of
    # the 301 reported ones gain a set-rate estimate (tests/
    # test_gh2182_uganda_earnings_set_rate.py); 185 stay dropped.
    '2019-20': {'reported': 253, 'estimated': 862, 'gate-zero': 1764, 'unrecorded': 185},
}


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', sorted(HELD_COUNTS))
def test_held_counts(wave):
    from lsms_library.local_tools import get_dataframe
    path = str(countries_root() / 'Uganda' / wave / 'Data' / ug.EARNINGS_FILES[wave])
    df = get_dataframe(path, convert_categoricals=False)
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    roster = (get_dataframe(str(countries_root() / 'Uganda' / wave / 'Data' / ug.GSEC2_FILES[wave]),
                            convert_categoricals=False)
              if ug.EARNINGS_SOURCES[wave]['screen'] is not None else None)
    rule = ug.earnings_household_rule(df, wave, native, roster)
    assert rule['rule'].value_counts().to_dict() == HELD_COUNTS[wave]
    # The base build summed the same rows with blanks read as 0: every household
    # with nothing reported was a 0 there, and no reported value moves.
    legacy = get_dataframe(path).groupby(ug.EARNINGS_SOURCES[wave]['hhid'])[
        ug.EARNINGS_SOURCES[wave]['amounts']].sum().sum(axis=1)
    assert set(legacy.index) == set(rule.index)
    assert (legacy[rule.index[rule['Reported'].isna()]] == 0).all()
    has = rule.index[rule['Reported'].notna()]
    assert (legacy[has].to_numpy() == rule.loc[has, 'Reported'].to_numpy()).all()
    rep = rule.index[rule['rule'] == 'reported']
    assert (legacy[rep].to_numpy() == rule.loc[rep, 'Earnings'].to_numpy()).all()


@pytest.mark.requires_s3
@needs_data
def test_held_inputs_return_the_households_of_each_key():
    from lsms_library import Country
    uga = Country('Uganda', preload_panel_ids=False)
    dropped = uga.derivation_inputs('Uganda::earnings::unrecorded-dropped', wave='2005-06')
    assert dropped.index.get_level_values('i').nunique() == 11
    assert dropped[ug.EARNINGS_SOURCES['2005-06']['amounts']].isna().all().all()
    gate = uga.derivation_inputs(GATE, wave='2011-12')
    assert gate.index.get_level_values('i').nunique() == 1722
    assert set(gate['h8q4'].dropna().unique()) == {2}
