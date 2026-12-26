"""Cote d'Ivoire 1985-89: relationship codes 7 and 10, read from the parents and the spouse.

Code 10 (other relatives) holds the grandchildren, and code 7 means a stepchild or a
child-in-law.  Each relationship served from the links carries a registry key.
"""
import warnings

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.country import _expand_kinship
from lsms_library.derivations import derivation_records
from lsms_library.paths import countries_root

WAVES = ('1985-86', '1986-87', '1987-88', '1988-89')
PREFIX = 'CotedIvoire::household_roster::'
STEP, IN_LAW = ('Stepchild', -1, 0, 'step'), ('Son/Daughter-In-Law', -1, 0, 'affinal')
#: key: (code, what is served, people by wave)
GROUPS = {
    'code-10-grandchild': (10, ('Grandchild', -2, 0, 'consanguineal'), (533, 574, 452, 395)),
    'code-10-stepchild': (10, STEP, (46, 60, 30, 41)),
    'code-7-stepchild': (7, STEP, (4, 1, 9, 11)),
    'code-7-in-law-by-spouse': (7, IN_LAW, (98, 108, 70, 58)),
    'code-7-sibling-spouse': (7, ('Brother/Sister-In-Law', 0, 1, 'affinal'), (5, 3, 4, 3)),
    'code-7-in-law-by-marriage': (7, IN_LAW, (23, 10, 6, 8)),
    'code-7-undecided': (7, ('Stepchild Or Child-In-Law', -1, 0, None), (42, 4, 8, 5)),
}
KINSHIP = ['Relationship', 'Generation', 'Distance', 'Affinity']


def _none(value):
    return None if pd.isna(value) else value


def _record(name):
    return derivation_records('CotedIvoire')[PREFIX + name]


def test_the_labels_have_the_intended_kinship():
    with warnings.catch_warnings():
        warnings.simplefilter('error', UserWarning)     # a label kinship.yml does not know
        served = _expand_kinship(pd.DataFrame({'Relationship': [g[1][0] for g in GROUPS.values()]}))
    assert [tuple(map(_none, row)) for row in served[KINSHIP].itertuples(index=False)] == \
        [group[1] for group in GROUPS.values()]


#: One household: line: (REL, SID, MAR, FID, MID, the branch).
HOUSEHOLD = {
    1: (1, 2, 1, None, 20, None),
    2: (2, 1, 1, None, None, None),
    3: (3, 4, 1, 1, 2, None),
    4: (7, None, 1, None, None, 'code-7-in-law-by-spouse'),     # only the husband names her
    5: (10, None, None, 3, 4, 'code-10-grandchild'),
    6: (10, None, None, None, 2, 'code-10-stepchild'),
    7: (7, None, 5, None, 2, 'code-7-stepchild'),
    8: (10, None, None, 1, 2, None),                            # names the head as father
    9: (7, None, 4, None, None, 'code-7-in-law-by-marriage'),
    10: (7, None, 5, None, None, 'code-7-undecided'),           # never married
    11: (7, None, None, 3, None, 'code-7-undecided'),           # a grandchild, against the code
    12: (6, None, 5, None, None, None),
    13: (10, None, None, 12, None, None),                       # a nephew's child: left alone
    14: (10, None, None, 8, None, 'code-10-grandchild'),        # by a code-10 child of the head
    15: (10, None, None, 33, None, None),                       # that line does not exist
    16: (10, None, None, 3, 20, None),                          # shares a mother with the head
    17: (7, None, 1, None, 2, 'code-7-stepchild'),              # the parent outweighs marriage
    18: (7, 12, 1, None, None, 'code-7-in-law-by-spouse'),      # a nephew's wife
    19: (7, None, 1, None, None, 'code-7-sibling-spouse'),      # only the husband names her
    20: (4, None, 4, None, None, None),
    21: (5, 19, 1, None, 20, None),
    22: (7, 21, 1, None, 2, 'code-7-stepchild'),                # the parent outweighs marriage
    23: (7, 21, 1, None, None, 'code-7-sibling-spouse'),        # only the wife names him
    24: (7, 21, 1, None, None, 'code-7-in-law-by-spouse'),      # a child link takes precedence
    25: (3, 24, 1, 1, 2, None),
}


def test_the_rule_on_one_household():
    lines = pd.DataFrame.from_dict(HOUSEHOLD, orient='index',
                                   columns=['REL', 'SID', 'MAR', 'FID', 'MID', 'branch'])
    lines = lines.rename_axis('PID').reset_index().assign(CLUST=1, NH=1, FRES=1, MRES=1)
    # A second household with the same line numbers, and nobody to link to.
    other = lines[lines['PID'].isin([1, 5, 10])].assign(NH=2)
    people = pd.concat([lines, other, lines.tail(1)])
    derive = _record('code-7-stepchild').resolve()
    served = derive(people[['CLUST', 'NH', 'PID', 'REL', 'SID', 'MAR']],
                    people[['CLUST', 'NH', 'PID', 'FRES', 'FID', 'MRES', 'MID']])
    first = served[served['NH'].eq(1)].set_index('PID')
    expected = {n: line[-1] for n, line in HOUSEHOLD.items() if line[0] in (7, 10)}
    assert {n: k if pd.isna(k) else k.removeprefix(PREFIX) for n, k in first['Derivation'].items()
            if pd.notna(k)} == {n: b for n, b in expected.items() if b}
    assert set(first.index) == set(expected)
    # Each parent keeps its own columns: line 5's father is a child, the mother an in-law.
    assert first.loc[5, ['FID', 'FID.REL', 'MID', 'MID.REL']].tolist() == [3, 3, 4, 7]
    second = served[served['NH'].eq(2)].set_index('PID')['Derivation']
    assert pd.isna(second[5]) and second[10] == PREFIX + 'code-7-undecided'


@pytest.fixture(scope='module')
def built():
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            country = Country('CotedIvoire', preload_panel_ids=False)
            roster = country.household_roster(waves=list(WAVES))
            raw = {}
            for wave in WAVES:
                stem = 'SEC01' if wave == '1988-89' else 'F01'
                raw[wave] = [local_tools.get_dataframe(str(
                    countries_root() / 'CotedIvoire' / wave / 'Data' / f'{stem}{s}.DAT'))
                    .apply(pd.to_numeric, errors='coerce') for s in 'AB']
            inputs = {name: country.derivation_inputs(PREFIX + name) for name in GROUPS}
    except Exception as error:
        problem = f'{type(error).__name__}: {error}'
    else:
        return roster, raw, inputs
    pytest.fail(f'could not build the roster: {problem}', pytrace=False)


@pytest.mark.requires_s3
def test_each_group_is_served_with_its_key(built):
    roster, _, inputs = built
    served = roster.reset_index()
    assert set(served['Derivation'].dropna()) == {PREFIX + name for name in GROUPS}
    for name, (code, kinship, people) in GROUPS.items():
        group = served[served['Derivation'].eq(PREFIX + name)]
        assert tuple(group.groupby('t').size().reindex(WAVES)) == people, name
        assert {tuple(map(_none, row)) for row in
                group[KINSHIP].drop_duplicates().itertuples(index=False)} == {kinship}, name
        # The recorded code comes back, for exactly these people.
        answers = inputs[name]
        assert set(answers.index) == set(zip(group['t'], group['i'], group['pid'])), name
        assert answers.index.is_unique and answers['REL'].eq(code).all(), name


@pytest.mark.requires_s3
def test_the_links_come_back_as_recorded(built):
    """A father's line is not returned as the mother's, nor the other way round."""
    _, raw, inputs = built
    answers = pd.concat(inputs.values())
    for wave, (_, parents) in raw.items():
        parents = parents.dropna(subset=['CLUST', 'NH', 'PID'])
        parents.index = pd.MultiIndex.from_arrays([
            [wave] * len(parents),
            [local_tools.format_id(c) + local_tools.format_id(h, zeropadding=3)
             for c, h in zip(parents['CLUST'], parents['NH'])],
            [local_tools.format_id(p) for p in parents['PID']]], names=['t', 'i', 'pid'])
        recorded = parents[~parents.index.duplicated()]
        here = answers[answers.index.get_level_values('t') == wave]
        assert here['FID'].count() > 100 and here['MID'].count() > 100
        for column in ('FRES', 'FID', 'MRES', 'MID'):
            expected = recorded[column].reindex(here.index)
            actual = here[column].astype(float)
            assert actual.isna().equals(expected.isna()), (wave, column)
            assert actual.equals(expected.astype(float)), (wave, column)


@pytest.mark.requires_s3
def test_the_links_say_so_when_read_another_way(built):
    """The same groups from joins of the raw files, without the library's rule."""
    roster, raw, _ = built
    served = roster.reset_index()
    home = ['CLUST', 'NH']
    for wave, (people, parents) in raw.items():
        people = people.dropna(subset=['PID', 'REL']).drop_duplicates([*home, 'PID'])
        parents = parents.dropna(subset=['PID']).drop_duplicates([*home, 'PID'])
        code = people[[*home, 'PID', 'REL']]
        links = parents.melt([*home, 'PID'], ['FID', 'MID'], value_name='parent').dropna()
        links = links.merge(code.rename(columns={'PID': 'parent', 'REL': 'parent_code'}))
        person = people.set_index([*home, 'PID'])

        def having(codes):
            rows = links[links['parent_code'].isin(codes)]
            return person.index.isin(pd.MultiIndex.from_frame(rows[[*home, 'PID']]))

        wed = people.dropna(subset=['SID'])[[*home, 'PID', 'SID']]
        wed = pd.concat([wed, wed.rename(columns={'PID': 'SID', 'SID': 'PID'})])
        wed = wed.merge(code.rename(columns={'PID': 'SID', 'REL': 'spouse_code'}))
        wed = wed[wed['PID'].ne(wed['SID'])]

        def wed_to(codes):
            rows = wed[wed['spouse_code'].isin(codes)]
            return person.index.isin(pd.MultiIndex.from_frame(rows[[*home, 'PID']]))

        by_child, by_sibling = wed_to([3, 6]), wed_to([5])
        head, wife, child, anyone = having([1]), having([2]), having([3]), having(range(1, 14))
        is7, is10 = person['REL'].eq(7), person['REL'].eq(10)
        # The 31 raw links include a parent-linked person outside the 30 spouse rulings.
        with_nephew = is7 & wed_to([6])
        assert with_nephew.sum() == {'1985-86': 17, '1986-87': 9,
                                     '1987-88': 0, '1988-89': 5}[wave]
        assert (with_nephew & anyone).sum() == int(wave == '1985-86')
        found = {'code-10-grandchild': is10 & child & ~head & ~wife,
                 'code-10-stepchild': is10 & wife & ~head,
                 'code-7-stepchild': is7 & wife & ~head,
                 'code-7-in-law-by-spouse': is7 & ~anyone & by_child,
                 'code-7-sibling-spouse': is7 & ~anyone & by_sibling & ~by_child}
        for name, mask in found.items():
            rows = person.index[mask]
            here = {(local_tools.format_id(c) + local_tools.format_id(h, zeropadding=3),
                     local_tools.format_id(p)) for c, h, p in rows}
            group = served[served['t'].eq(wave) & served['Derivation'].eq(PREFIX + name)]
            # The rule also counts a mother in code 10 who names the head as her father.
            extra = 1 if (wave, name) == ('1987-88', 'code-10-grandchild') else 0
            there = set(zip(group['i'], group['pid']))
            assert here <= there and len(there - here) == extra, (wave, name)
