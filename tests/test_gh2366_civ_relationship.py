"""Cote d'Ivoire 1985-89: relationship labels follow question 3 of the roster form (issue 2366).

The four forms print the same 13 codes.  Nine of them used to be served under the label of
another list: a head's parent was a son- or daughter-in-law.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pytest
import yaml

from lsms_library import Country, local_tools
from lsms_library.country import _expand_kinship
from lsms_library.paths import countries_root

ROOT = countries_root() / 'CotedIvoire'

#: code: (label, Generation, Distance, Affinity); the comment is what the form prints
CODES = {
    1: ('Head', 0, 0, 'consanguineal'),                     # chef
    2: ('Spouse', 0, 0, 'affinal'),                         # epouse ou mari
    3: ('Son/Daughter', -1, 0, 'consanguineal'),            # enfant du chef
    4: ('Parent', 1, 0, 'consanguineal'),                   # pere ou mere
    5: ('Sibling', 0, 1, 'consanguineal'),                  # soeur ou frere
    6: ('Nephew/Niece', -1, 1, 'consanguineal'),            # niece ou neveu
    7: ('Son/Daughter-In-Law', -1, 0, 'affinal'),           # beau-fils/belle-fille
    8: ('Brother/Sister-In-Law', 0, 1, 'affinal'),          # beau-frere/belle-soeur
    9: ('Father/Mother-In-Law', 1, 0, 'affinal'),           # beau-pere/belle-mere
    # autres parents du chef, son epouse ou mari: blood and marriage conflated (GH #698)
    10: ('Other Relative Of Head Or Spouse', None, None, None),
    11: ('Servant', 0, 0, 'servant'),                       # domestique ou ses parents
    12: ("Lodger/Lodger's Relative", 0, 0, 'guest'),        # pensionnaire ou ses parents
    13: ('Other Non-Relative', 0, 0, 'unrelated'),          # autre personne non-apparentee
}
KINSHIP = ['Relationship', 'Generation', 'Distance', 'Affinity']

#: wave: (roster file, people served with each code 1..13)
WAVES = {
    '1985-86': ('F01A.DAT', [1591, 1861, 5955, 193, 630, 1086, 172, 232, 21, 2051, 320, 37, 248]),
    '1986-87': ('F01A.DAT', [1599, 1907, 6080, 179, 519, 888, 126, 172, 12, 2072, 122, 26, 165]),
    '1987-88': ('F01A.DAT', [1600, 1723, 5485, 130, 381, 669, 97, 159, 15, 1367, 96, 4, 121]),
    # One person coded 3 and one coded 10 fill two lines each; each is served once.
    '1988-89': ('SEC01A.DAT', [1600, 1570, 4798, 119, 324, 518, 85, 114, 10, 1277, 37, 5, 103]),
}


def _none(value):
    return None if pd.isna(value) else value


@pytest.mark.parametrize('wave', WAVES)
def test_the_configuration_follows_the_form(wave):
    config = yaml.safe_load((ROOT / wave / '_' / 'data_info.yml').read_text())
    column, options = config['household_roster']['myvars']['Relationship']
    labels = {code: entry[0] for code, entry in CODES.items()}
    assert column == 'REL'
    # A file can deliver the code as a number or as text.
    assert options['mapping'] == {'.': None, **labels, **{str(c): x for c, x in labels.items()}}


def test_the_labels_have_the_intended_kinship():
    frame = pd.DataFrame({'Relationship': [entry[0] for entry in CODES.values()]})
    with warnings.catch_warnings():
        warnings.simplefilter('error', UserWarning)     # a label kinship.yml does not know
        served = _expand_kinship(frame)
    assert [tuple(map(_none, row)) for row in served[KINSHIP].itertuples(index=False)] == \
        list(CODES.values())


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', WAVES)
def test_every_person_is_served_the_label_of_the_released_code(wave):
    file, people = WAVES[wave]
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            raw = local_tools.get_dataframe(str(ROOT / wave / 'Data' / file))
            served = Country('CotedIvoire', preload_panel_ids=False).household_roster(
                waves=[wave]).reset_index()
    except Exception as error:
        problem = type(error).__name__
    else:
        problem = None
    if problem:
        pytest.fail(f'{wave}: could not build the roster: {problem}', pytrace=False)

    raw = pd.DataFrame({
        'i': [local_tools.format_id(c) + local_tools.format_id(h, zeropadding=3)
              for c, h in zip(raw['CLUST'], raw['NH'])],
        'pid': [local_tools.format_id(p) for p in raw['PID']],
        'REL': raw['REL'].astype(float)}).drop_duplicates()
    assert not raw[raw['REL'].notna()].duplicated(['i', 'pid']).any()
    both = served.merge(raw, on=['i', 'pid'], how='left', indicator=True)
    assert len(both) == len(served) and both['_merge'].eq('both').all()

    coded = both[both['REL'].notna()]
    assert both.loc[both['REL'].isna(), KINSHIP].isna().all(axis=None)
    assert coded['REL'].astype(int).value_counts().reindex(CODES).tolist() == people
    # Codes 7 and 10 also hold relationships read from the parents and the spouse, each with
    # its key: tests/test_civ_relationship_codes.py.
    keyed = coded['Derivation'].notna()
    assert set(coded.loc[keyed, 'REL']) == {7, 10} and coded.loc[coded['REL'].eq(7), 'Derivation'].notna().all()
    for code, group in coded[~keyed].groupby('REL'):
        found = {tuple(map(_none, row))
                 for row in group[KINSHIP].drop_duplicates().itertuples(index=False)}
        assert found == {CODES[int(code)]}, code

    # Independent of the code list: a generation above the head is older, one below is younger.
    head = served[served['Relationship'].eq('Head')].drop_duplicates('i').set_index('i')['Age']
    gap = served['Age'].astype(float) - served['i'].map(head).astype(float)
    median = gap.groupby(served['Relationship'].astype(str)).median()
    for label, generation, *_ in CODES.values():
        if generation:
            assert median[label] * generation > 10, (label, median[label])
