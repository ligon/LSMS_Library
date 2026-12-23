"""GH #2295: person-level tables carry the key household_roster carries.

Malawi 2013-14 individual_education served the longitudinal PID where the roster
serves the line number, and Cote d'Ivoire 2018-19 and Togo 2018 served the bare
member number in individual_education and people_last7days where the roster serves
the (grappe, menage, member) composite.  No key of the five cells met the roster.
"""
from __future__ import annotations

import ast
import importlib.util

import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.paths import countries_root

ROOT = countries_root()

#: country, wave, the module holding the roster's `pid` formatter.
EHCVM = [
    ('CotedIvoire', '2018-19', 'CotedIvoire/2018-19/_/mapping.py'),
    ('Togo', '2018', 'Togo/_/togo.py'),
]

#: country, wave, table, rows, rows whose person is not on the roster.
#: Togo's are members 11 and 12 of one household, whom the roster file does not
#: list (it goes 1 to 10, then 13); CONTENTS.org records them.
CELLS = [
    ('Malawi', '2013-14', 'individual_education', 14_778, 0),
    ('CotedIvoire', '2018-19', 'individual_education', 61_116, 0),
    ('CotedIvoire', '2018-19', 'people_last7days', 60_617, 0),
    ('Togo', '2018', 'individual_education', 27_481, 2),
    ('Togo', '2018', 'people_last7days', 25_282, 2),
]


def _formatter(path):
    spec = importlib.util.spec_from_file_location('gh2295_' + path.replace('/', '_')[:-3],
                                                  ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.pid


def _pid_source(country, wave, table):
    """(source columns, formatter) the framework resolves for a YAML table's pid."""
    source = Country(country, preload_panel_ids=False)[wave]
    built = source.column_mapping(table, source.resources[table])
    (mapping,) = [m for m in built.values() if isinstance(m, dict) and 'idxvars' in m]
    return mapping['idxvars']['pid']


@pytest.mark.parametrize('country,wave,path', EHCVM)
def test_education_reads_the_roster_composite(country, wave, path):
    columns, formatter = _pid_source(country, wave, 'individual_education')
    assert columns == ['grappe', 'menage', 'numind']
    row = pd.Series([472.0, 4.0, 12.0], index=columns)
    assert formatter(row) == _formatter(path)(row) == '472004012'


def test_malawi_education_reads_the_line_number():
    columns, formatter = _pid_source('Malawi', '2013-14', 'individual_education')
    assert columns == 'hh_c01'
    assert formatter(1) == '1'


@pytest.mark.parametrize('country,wave,path', EHCVM)
def test_the_work_builder_serves_the_roster_composite(country, wave, path):
    """The script's builder, run without its module-level reads of the survey files."""
    roster_pid = _formatter(path)
    source = (ROOT / country / wave / '_' / 'people_last7days.py').read_text(encoding='utf-8')
    tree = ast.parse(source)
    # The formatter is imported from the roster's module, not copied here.
    imported = {(n.module, a.name, a.asname) for n in tree.body
                if isinstance(n, ast.ImportFrom) for a in n.names}
    assert (path.split('/')[-1][:-3], 'pid', 'roster_pid') in imported
    tree.body = [n for n in tree.body if isinstance(n, ast.FunctionDef)]
    from lsms_library import local_tools as tools
    scope = {'pd': pd, 'tools': tools, 'format_id': tools.format_id, 'roster_pid': roster_pid}
    exec(compile(tree, 'people_last7days.py', 'exec'), scope)

    people = pd.DataFrame({'grappe': [1.0, 1.0, 472.0], 'menage': [4.0, 4.0, 12.0],
                           's01q00a': [1.0, 12.0, 2.0]})
    s04 = people.assign(s04q06=1, s04q07=2, s04q08=2)
    s01 = people.assign(s01q04a=[30, 5, 41], s01q03c=9999)
    out = scope['people_last7days_ehcvm'](s04, s01, wave, survey_year=2018)
    assert out['pid'].tolist() == ['1004001', '1004012', '472012002']
    assert out['pid'].tolist() == [roster_pid(row) for _, row in people.iterrows()]
    assert out['working_age'].tolist() == [True, False, True]


@pytest.mark.requires_s3
@pytest.mark.parametrize('country,wave,table,rows,off_roster', CELLS)
def test_every_record_is_a_roster_member(country, wave, table, rows, off_roster):
    built = Country(country)
    keys = ['t', 'v', 'i', 'pid']
    people = getattr(built, table)(waves=[wave]).reset_index()[keys].astype('string')
    roster = built.household_roster(waves=[wave]).reset_index()[keys].astype('string')
    assert len(people) == rows
    assert not people.duplicated().any() and not people.isna().any().any()
    matched = people.merge(roster, on=keys, how='inner')
    assert len(people) - len(matched) == off_roster
