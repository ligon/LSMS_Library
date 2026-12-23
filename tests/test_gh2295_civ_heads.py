"""GH #2295: Cote d'Ivoire 2021-22, the 86 heads the education file numbers 1.

`ehcvm_individu` numbers people by `numind`, the roster by `membres__id`; the head of
86 households with no member 1 is 1 in the first and 2 to 11 in the second.
"""
from __future__ import annotations

import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

ROOT = countries_root() / 'CotedIvoire' / '2021-22'
HEAD, CHILD = 'Chef de ménage', 'Fils, Fille'
M, F = 'Masculin', 'Féminin'


def _hook():
    spec = importlib.util.spec_from_file_location('civ2021_mapping_gh2295', ROOT / '_/mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.individual_education


def _merged(lines, members):
    """The frame grab_data hands the hook: both files, joined on (v, i, pid)."""
    left = pd.DataFrame(lines, columns=['i', 'pid', 'Educational Attainment', 'LineRelationship',
                                        'LineSex', 'LineAge'])
    right = pd.DataFrame(members, columns=['i', 'pid', 'MemberRelationship', 'MemberSex',
                                           'MemberAge', 'MemberBirthYear'])
    left['LineNumber'], right['MemberNumber'] = left['pid'].astype(float), right['pid'].astype(float)
    left['LineHousehold'] = left['i'].map(ord)
    out = left.assign(v='1').merge(right.assign(v='1'), on=['v', 'i', 'pid'], how='outer')
    return out.set_index(['v', 'i', 'pid'])


def _run(lines, members):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        out = _hook()(_merged(lines, members))
    assert list(out.columns) == ['Educational Attainment']
    got = out.reset_index()
    return dict(zip(zip(got['i'], got['pid']), got['Educational Attainment'])), \
        [str(w.message) for w in caught if 'match no roster member' in str(w.message)]


def test_the_head_takes_the_rosters_number():
    got, warned = _run(
        [('a', '1', 'Bachelor', HEAD, M, 40), ('a', '3', 'Primary', CHILD, F, 9),
         ('b', '1', 'Lower', HEAD, F, 50),
         ('c', '1', 'None at all', HEAD, M, 30)],
        [('a', '2', HEAD, M, None, 1980), ('a', '3', CHILD, F, None, 2012),
         ('b', '11', HEAD, F, 51, 1900),        # the stated age is read first
         ('c', '1', HEAD, M, None, 1991), ('c', '2', CHILD, M, None, 2015)])
    # The child of c has no education line: it links to nothing and is not served.
    assert got == {('a', '2'): 'Bachelor', ('a', '3'): 'Primary', ('b', '11'): 'Lower',
                   ('c', '1'): 'None at all'}
    assert not warned


def test_the_lines_keep_the_files_order():
    numbers = ['1', '2', '3', '10', '11']
    lines = [('a', n, n, HEAD if n == '1' else CHILD, M, 40) for n in numbers]
    members = [('a', '12' if n == '1' else n, HEAD if n == '1' else CHILD, M, 40, None)
               for n in numbers]
    out = _hook()(_merged(lines, members))
    assert list(out['Educational Attainment']) == numbers


@pytest.mark.parametrize('member', [
    [('a', '2', HEAD, F, None, 1980)],                                   # another sex
    [('a', '2', HEAD, M, None, 1979)],                                   # two years older
    [('a', '2', HEAD, M, 47, 1981)],                                     # the stated age differs
    [('a', '2', CHILD, M, None, 1981)],                                  # not the head
    [('a', '2', HEAD, M, None, None)],                                   # no age to compare
    [('a', '2', HEAD, M, None, 1981), ('a', '3', CHILD, M, None, 1981)],  # two candidates
    [('b', '2', HEAD, M, None, 1981)],                                   # another household
])
def test_a_line_that_does_not_agree_keeps_its_own_number_and_is_counted(member):
    got, warned = _run([('a', '1', 'Bachelor', HEAD, M, 40)], member)
    assert got == {('a', '1'): 'Bachelor'}
    assert len(warned) == 1 and ' 1 lines ' in warned[0]


@pytest.mark.parametrize('lines', [
    [('a', '1', 'Bachelor', CHILD, M, 40)],                              # the line is not the head
    [('a', '1', 'Bachelor', HEAD, M, 40), ('a', '4', 'Primary', CHILD, M, 9)],  # two lines
])
def test_a_line_that_is_not_the_one_unmatched_head_is_not_linked(lines):
    got, warned = _run(lines, [('a', '2', HEAD, M, None, 1981)])
    assert got == {(i, n): answer for i, n, answer, *_ in lines}
    assert len(warned) == 1 and f' {len(lines)} lines ' in warned[0]


def test_without_the_roster_file_the_table_is_refused():
    frame = _merged([('a', '1', 'Bachelor', HEAD, M, 40)], [('a', '2', HEAD, M, None, 1981)])
    with pytest.raises(RuntimeError, match='s01_me_civ2021'):
        _hook()(frame.drop(columns=[c for c in frame if c.startswith('Member')]))


@pytest.mark.requires_s3
def test_the_86_links_are_the_same_person_and_carry_that_persons_answer():
    """The oracle does not use the hook: the roster head of each household with no member 1."""
    keys = ['grappe', 'menage']

    def raw(name):
        return get_dataframe(ROOT / 'Data' / f'{name}_civ2021.dta', convert_categoricals=False)

    people, roster, school = raw('ehcvm_individu'), raw('s01_me'), raw('s02_me')
    first = roster.groupby(keys)['membres__id'].min()
    heads = roster[roster['s01q02'] == 1].set_index(keys)
    heads = heads[first.reindex(heads.index) != 1]
    lines = people[people['numind'] == 1].set_index(keys).loc[heads.index]
    assert len(heads) == 86
    # Answers in both files, the link not using the last three.
    for ours, theirs in [('lien', 's01q02'), ('sexe', 's01q01'), ('mstat', 's01q07'),
                         ('religion', 's01q14'), ('nation', 's01q15')]:
        assert (lines[ours] == heads[theirs]).all()
    # The education interview, filed under membres__id: diploma, and highest level reached.
    asked = heads.reset_index()[keys + ['membres__id']].merge(
        school, on=keys + ['membres__id']).set_index(keys).loc[heads.index]
    for ours, theirs, shift, answers in [('diplome', 's02q33', 0, 34), ('educ_hi', 's02q29', 1, 32)]:
        has = asked[theirs].notna()
        assert has.sum() == answers
        assert (lines[ours][has] == asked[theirs][has] + shift).all()

    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = Country('CotedIvoire').individual_education(waves=['2021-22']).reset_index()
    served = served.set_index(['i', 'pid'])['Educational Attainment']
    households = [f'E2_{int(g)}{int(m):03d}' for g, m in heads.index]
    numbers = heads['membres__id'].astype(int).astype(str)
    got = served.loc[list(zip(households, numbers))]
    assert not any((h, '1') in served.index for h in households)
    assert ((got == 'No education').to_numpy() == (lines['educ_hi'] == 1).to_numpy()).all()
