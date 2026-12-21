"""GH #2182 (P3, ruled 2026-12-21) -- Uganda ``earnings``: a blank is not a zero.

A reported amount wins.  A household whose GSEC8 payment amounts are all
blank is served 0, under ``Uganda::earnings::gate-zero``, only when every
member GSEC8 holds answered the paid-employment screen (Q4) with an explicit
No and no member was routed to an earnings question; every other all-blank
household is dropped (``Uganda::earnings::unrecorded-dropped``).  2005-06
has no screen, so every all-blank household there is dropped.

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
    """rows: (hh, screen, q22, q41, main_cash, main_kind, second_cash, second_kind)."""
    src = ug.EARNINGS_SOURCES[wave]
    cols = [src['hhid'], src['screen'], src['main_status'], src['second_status'], *src['amounts']]
    return pd.DataFrame([list(r) for r in rows], columns=cols).astype(
        {c: 'float64' for c in cols[1:]})


def _rule(rows, wave='2011-12', native=None):
    return ug.earnings_household_rule(_gsec8(rows, wave), wave, native)['rule'].to_dict()


# ---------------------------------------------------------------------------
# synthetic
# ---------------------------------------------------------------------------

def test_a_reported_amount_wins_over_the_screen():
    out = ug.earnings_for_wave(_gsec8([('a', 1, 1, NA, 500, NA, NA, NA),
                                       ('a', 2, NA, NA, NA, NA, NA, NA),
                                       ('b', 2, NA, NA, 0, NA, NA, NA)]), '2011-12')
    assert out.loc['a', 'Earnings'] == 500 and pd.isna(out.loc['a', 'Derivation'])
    # A reported 0 is an answer: served 0 with no key.
    assert out.loc['b', 'Earnings'] == 0 and pd.isna(out.loc['b', 'Derivation'])


def test_all_no_and_never_routed_is_gate_zero():
    out = ug.earnings_for_wave(_gsec8([('a', 2, 3, NA, NA, NA, NA, NA),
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
    assert 'a' not in ug.earnings_for_wave(_gsec8(rows), '2011-12').index


def test_second_job_routing_differs_by_wave():
    """2009-10 / 2010-11 ask Q45 of every second job; 2011-12 on only of Q41 == 1."""
    rows = [('a', 2, NA, 3, NA, NA, NA, NA)]
    assert _rule(rows, '2010-11') == {'a': 'unrecorded'}
    assert _rule(rows, '2011-12') == {'a': 'gate-zero'}


def test_a_decoded_code_is_recorded_not_blank():
    """An amount the missing-code layer decodes to NA never lands in the gate."""
    rows = [('a', 2, NA, NA, NA, NA, NA, NA)]
    native = _gsec8([('a', 2, NA, NA, 9999, NA, NA, NA)])
    assert _rule(rows, native=native) == {'a': 'unrecorded'}
    assert _rule(rows) == {'a': 'gate-zero'}


def test_2005_06_has_no_screen_so_blank_is_dropped():
    df = pd.DataFrame({'HHID': ['a', 'a', 'b'], 'h8q8a': [NA, NA, 40.], 'h8q8b': [NA, NA, NA]})
    out = ug.earnings_for_wave(df, '2005-06')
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
    got = ug.earnings_for_wave(df, '2010-11')['Earnings']
    assert (got.to_numpy() == legacy.reindex(got.index).to_numpy()).all()


def test_the_native_read_must_be_the_same_rows():
    rows = [('a', 2, NA, NA, NA, NA, NA, NA)]
    with pytest.raises(ValueError, match='native read'):
        ug.earnings_household_rule(_gsec8(rows), '2011-12', _gsec8(rows + rows))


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
    assert len(reads) == 2 and len(native) == 1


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
    '2013-14': {'reported': 1161, 'gate-zero': 797, 'unrecorded': 1161},
    '2015-16': {'reported': 1167, 'gate-zero': 2060, 'unrecorded': 78},
    '2018-19': {'reported': 1190, 'gate-zero': 1953, 'unrecorded': 37},
    '2019-20': {'reported': 301, 'gate-zero': 1764, 'unrecorded': 999},
}


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', sorted(HELD_COUNTS))
def test_held_counts(wave):
    from lsms_library.local_tools import get_dataframe
    path = str(countries_root() / 'Uganda' / wave / 'Data' / ug.EARNINGS_FILES[wave])
    df = get_dataframe(path, convert_categoricals=False)
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    rule = ug.earnings_household_rule(df, wave, native)
    assert rule['rule'].value_counts().to_dict() == HELD_COUNTS[wave]
    # The base build summed the same rows with blanks read as 0: every dropped
    # household was a 0 there, and no reported value moves.
    legacy = get_dataframe(path).groupby(ug.EARNINGS_SOURCES[wave]['hhid'])[
        ug.EARNINGS_SOURCES[wave]['amounts']].sum().sum(axis=1)
    assert set(legacy.index) == set(rule.index)
    assert (legacy[rule.index[rule['rule'] != 'reported']] == 0).all()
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
