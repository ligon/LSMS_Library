"""GH #2285: Burkina Faso 2018-19 people_last7days carries the roster's pid.

The wave script formatted the member number alone ('1') while household_roster
serves the (grappe, menage, s01q00a) composite ('100004001'), so none of the
45,332 work records matched a roster member.  The script now calls the roster's
own formatter.
"""
from __future__ import annotations

import ast
import importlib.util

import pandas as pd
import pytest

from lsms_library.paths import countries_root

WAVE = '2018-19'
WAVE_DIR = countries_root() / 'Burkina_Faso' / WAVE / '_'


def _roster_pid():
    spec = importlib.util.spec_from_file_location('bf2018_mapping_gh2285',
                                                  WAVE_DIR / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.pid


def _builder(roster_pid):
    """The script's builder without its module-level reads of the survey files."""
    tree = ast.parse((WAVE_DIR / 'people_last7days.py').read_text(encoding='utf-8'))
    tree.body = [n for n in tree.body if isinstance(n, ast.FunctionDef)]
    scope = {'pd': pd, 'roster_pid': roster_pid,
             'ehcvm_i': lambda g, m: f'{int(g)}0{int(m):02d}'}
    exec(compile(tree, 'people_last7days.py', 'exec'), scope)
    return scope['people_last7days_ehcvm']


def test_the_builder_serves_the_roster_composite():
    pid = _roster_pid()
    # Two- and three-digit menages and member numbers, as floats like the .dta.
    people = pd.DataFrame({'grappe': [1.0, 1.0, 472.0], 'menage': [4.0, 4.0, 141.0],
                           's01q00a': [1.0, 12.0, 2.0]})
    s04 = people.assign(s04q06=1, s04q07=2, s04q08=2)
    s01 = people.assign(age=[30, 5, 41])
    out = _builder(pid)(s04, s01, WAVE)
    expected = [pid(row) for _, row in people.iterrows()]
    assert expected == ['1004001', '1004012', '4720141002']
    assert out['pid'].tolist() == expected
    assert out['working_age'].tolist() == [True, False, True]


@pytest.mark.requires_s3
def test_every_work_record_is_a_roster_member():
    from lsms_library import Country

    country = Country('Burkina_Faso')
    keys = ['t', 'v', 'i', 'pid']
    work = country.people_last7days(waves=[WAVE]).reset_index()[keys]
    roster = country.household_roster(waves=[WAVE]).reset_index()[keys]
    # 280 babies born in 2019 have had a row since 2026-12-23: a known age (0) earns one.
    assert len(work) == len(roster) == 45_612
    assert not work.duplicated().any() and not work.isna().any().any()
    matched = work.astype('string').merge(roster.astype('string'), on=keys, how='inner')
    assert len(matched) == len(work)
