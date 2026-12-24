"""GH #2068 (U14, ruled 2026-12-19) -- Uganda 2011-12 ages of 99.

In GSEC2.dta for 2011-12, ``h2q8`` (age) holds 99 on 116 rows against 0-3 at
each of 94-98.  The 108 of them whose birth year ``h2q9c`` is blank or 9999
are served ``Age`` NA, with the registered key
``Uganda::household_roster::age-99-unknown`` in ``Derivation``; the 8 with a
recorded year are served as before.  The rule lives in the 2011-12 wave hook,
not the shared age helper and not ``missing_codes.yml``.

Tiers: synthetic and config (always run); held GSEC2 (credential gated).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

import importlib
derivations = importlib.import_module("lsms_library.derivations")
from lsms_library.paths import countries_root

UGANDA = countries_root() / 'Uganda'
WAVE = '2011-12'
KEY = 'Uganda::household_roster::age-99-unknown'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2068', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(), reason='no S3/DVC credentials for GSEC2')


def _mapping(wave):
    spec = importlib.util.spec_from_file_location(
        f"uganda_{wave.replace('-', '_')}_mapping_2068", UGANDA / wave / '_' / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _raw_rows(m):
    """[h2q8, h2q9a, h2q9b, h2q9c] per person, as the YAML read passes them."""
    rows = [[99., np.nan, np.nan, np.nan],      # no year            -> NA
            [99., 99., 99., 9999.],             # year code          -> NA
            [99., 99., 99., 1912.],             # recorded year      -> kept
            [99., 15., 2., 1994.],              # recorded year      -> kept (stated 99)
            [98., np.nan, np.nan, np.nan],      # 98, not the code   -> kept
            [40., 1., 6., 1971.]]
    idx = pd.MultiIndex.from_arrays([['1'] * 6, [f'1{k}' for k in range(6)]], names=['i', 'pid'])
    df = pd.DataFrame({'Age': [m.Age(pd.Series(r)) for r in rows], 'Sex': ['M'] * 6, 'VisitYear': 2012}, index=idx)
    return df


def test_the_hook_serves_na_only_where_the_year_is_blank_or_coded():
    m = _mapping(WAVE)
    out = m.household_roster(_raw_rows(m))
    assert out['Age'].isna().tolist() == [True, True, False, False, False, False]
    assert out['Age'].iloc[2:].tolist() == [99, 99, 98, 40]
    assert out['Derivation'].fillna('').tolist() == [KEY, KEY, '', '', '', '']
    assert str(out['Derivation'].dtype) == 'string'


def test_the_rule_reads_the_year_as_the_age_helper_does():
    """No usable year is what ``clean_year`` returns None for: blank, 9999,
    non-numeric, outside 1900-2100.  The ruling's "blank or 9999" is the same
    set in 2011-12 (the held test pins that no age of 99 has a year of the
    other kinds)."""
    m = _mapping(WAVE)
    got = m.unknown_age_rows([99, 99, 99, 99, 99, 99, 98], [np.nan, 9999, '', 'DK', 1850, 1912, 9999])
    assert got.tolist() == [True, True, True, True, True, False, False]
    # Raw or already cleaned, the same answer.
    assert m.unknown_age_rows([99, 99], [None, 1912]).tolist() == [True, False]


def test_the_four_component_age_contract_is_kept():
    """GH #1045 pins ``Age`` as [age, day, month, year]; the hook reads the
    cleaned year from it rather than widening the list."""
    m = _mapping(WAVE)
    assert m.Age(pd.Series([99., 99., 99., 9999.])) == [99, None, None, None]


def test_other_waves_keep_their_ages_of_99():
    """Negative control: 2010-11's hook (the shared helper) serves 99 as stated."""
    m = _mapping('2010-11')
    df = pd.DataFrame({'Age': [m.Age(pd.Series([99., np.nan, np.nan, 9999.]))]},
                      index=pd.MultiIndex.from_arrays([['1'], ['11']], names=['i', 'pid']))
    out = m.household_roster(df)
    assert out['Age'].tolist() == [99] and 'Derivation' not in out.columns


def test_the_derivation_is_registered():
    recs = derivations.records_for("Uganda", "household_roster")
    rec = recs[KEY]
    assert list(rec.waves) == [WAVE] and list(rec.columns) == ['Age']
    m = _mapping(WAVE)
    assert m.KEY_AGE_99_UNKNOWN == KEY
    assert rec.resolve('function').__name__ == 'withhold_unknown_age'
    assert rec.resolve('inputs').__name__ == 'inputs_age_99_unknown'
    assert {'h2q8', 'h2q9c'} <= set(rec.raw_variables)


def test_the_missing_code_tiers_leave_the_age_to_the_derivation():
    """PR #2155's tiers do not touch h2q8 or h2q9c here, so the derivation is the
    only decode: no tier-A line (neither is labelled), and no curated Uganda
    file that could add a tier-B decode or a tier-C SuspectCodeWarning."""
    tier_a = yaml.safe_load((UGANDA / '_' / 'missing_codes_tier_a.yml').read_text())
    text = yaml.safe_dump(tier_a)
    assert '2011-12/Data/GSEC2.dta' in text
    entry = next(v for k, v in _walk(tier_a) if k == '2011-12/Data/GSEC2.dta')
    assert 'h2q8' not in entry and 'h2q9c' not in entry
    curated = UGANDA / '_' / 'missing_codes.yml'
    if curated.exists():     # a decision for another variable is fine
        decisions = (yaml.safe_load(curated.read_text()) or {}).get('decisions') or []
        assert not [d for d in decisions
                    if str(d.get('file', '')).endswith('2011-12/Data/GSEC2.dta')
                    and d.get('variable') in ('h2q8', 'h2q9c')], 'the derivation owns this decode'


def _walk(node):
    if isinstance(node, dict):
        for k, v in node.items():
            yield k, v
            yield from _walk(v)
    elif isinstance(node, list):
        for v in node:
            yield from _walk(v)


def test_the_rule_is_in_the_wave_hook_not_the_shared_helper():
    helper = (UGANDA / '_' / '_age_helpers.py').read_text()
    assert 'age-99-unknown' not in helper and '9999' in helper


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@needs_data
def test_held_counts_and_join():
    import lsms_library as ll
    c = ll.Country('Uganda', preload_panel_ids=False)
    r = c.household_roster(waves=[WAVE])
    w = r.xs(WAVE, level='t')
    keyed = w['Derivation'].eq(KEY).fillna(False).to_numpy(dtype=bool)
    assert keyed.sum() == 108
    assert w['Age'][keyed].isna().all()
    assert int((w['Age'] == 99).sum()) == 8
    assert len(w) == 21487
    inputs = c.derivation_inputs(KEY)
    assert len(inputs) == 108
    pd.testing.assert_index_equal(
        inputs.index.droplevel('t').sort_values(),
        w[keyed].reset_index().set_index(['i', 'pid']).index.sort_values(),
        exact=False)
    assert set(pd.to_numeric(inputs['h2q8'])) == {99}
    year = pd.to_numeric(inputs['h2q9c'])
    assert int(year.isna().sum()) == 41 and int(year.eq(9999).sum()) == 67
