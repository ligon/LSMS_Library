"""Kazakhstan 1996: the relationship to the head is the answer to question 9 (GH #2383).

``relhead`` is an unlabelled recode; until 2026-12-23 it was served under the
list printed with question 9, whose numbers are different.
"""
import importlib.util
import warnings

import pandas as pd
import pytest
import yaml

from lsms_library import Country, local_tools
from lsms_library.country import _expand_kinship
from lsms_library.paths import countries_root

WAVE = countries_root() / 'Kazakhstan' / '1996'

#: code printed on the form: (label, Generation, Distance, Affinity, people served)
CODES = {
    1: ('Spouse', 0, 0, 'affinal', 1419),
    2: ('Father/Mother', 1, 0, 'consanguineal', 140),
    3: ('Stepfather/Stepmother', 1, 0, 'step', 10),
    4: ('Son/Daughter', -1, 0, 'consanguineal', 3027),
    5: ('Stepson/Stepdaughter', -1, 0, 'step', 43),
    6: ('Brother/Sister', 0, 1, 'consanguineal', 40),
    7: ('Stepbrother/Stepsister', 0, 1, 'step', 2),
    8: ('Grandfather/Grandmother', 2, 0, 'consanguineal', 16),
    9: ('Grandson/Granddaughter', -2, 0, 'consanguineal', 309),
    10: ('Nephew/Niece', -1, 1, 'consanguineal', 16),
    11: ('Father/Mother-In-Law', 1, 0, 'affinal', 36),
    12: ('Son/Daughter-In-Law', -1, 0, 'affinal', 137),
    13: ('Other relative', None, None, 'consanguineal', 17),
    14: ('Servant', 0, 0, 'servant', 0),
    15: ('Other non-relative', 0, 0, 'unrelated', 4),
}
KINSHIP = ['Relationship', 'Generation', 'Distance', 'Affinity']


def _none(value):
    return None if pd.isna(value) else value


def _mapping():
    spec = importlib.util.spec_from_file_location('kazakhstan_1996', WAVE / '_' / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_labels_follow_the_form_and_have_the_intended_kinship():
    labels = list(_mapping().QUESTION_9.values())
    assert labels == [entry[0] for entry in CODES.values()]     # both in the printed order
    with warnings.catch_warnings():
        warnings.simplefilter('error', UserWarning)     # a label kinship.yml does not know
        served = _expand_kinship(pd.DataFrame({'Relationship': labels}))
    assert [tuple(map(_none, row)) for row in served[KINSHIP].itertuples(index=False)] == \
        [entry[:4] for entry in CODES.values()]


def test_each_person_gets_their_own_answer():
    relationship = _mapping().Relationship
    row = pd.Series({'personnr': 3, 'a09_0102': 'husband/', 'a09_0103': 'stepson/',
                     'a09_0104': '-4.0', 'a09_0105': None}, dtype=object)
    found = {n: relationship(pd.concat([pd.Series({'personnr': n}), row.drop('personnr')]))
             for n in (1, 2, 3, 4, 5)}
    assert [found[1], found[2], found[3]] == ['Head', 'Spouse', 'Stepson/Stepdaughter']
    assert pd.isna(found[4]) and pd.isna(found[5])
    with pytest.raises(KeyError):       # an answer the form does not have is not guessed
        relationship(pd.Series({'personnr': 2, 'a09_0102': 'cousin'}))


def test_relhead_is_not_used():
    roster = yaml.safe_load((WAVE / '_' / 'data_info.yml').read_text())['household_roster']
    assert 'relhead' not in str(roster)
    columns = roster['df_question9']['myvars']['Relationship']
    assert columns == ['personnr', *(f'a09_01{n:02d}' for n in range(2, 13))]


@pytest.mark.requires_s3
def test_every_person_is_served_their_answer_to_question_9():
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            # The codes as numbers: independent of the labels the build reads.
            raw = local_tools.get_dataframe(str(WAVE / 'Data' / 'KZ96INF_PUF.dta'),
                                            convert_categoricals=False)
            lines = local_tools.get_dataframe(str(WAVE / 'Data' / 'KZ96REL.dta'))
            served = Country('Kazakhstan').household_roster().reset_index()
    except Exception as error:
        problem = type(error).__name__
    else:
        problem = None
    if problem:
        pytest.fail(f'could not build the roster: {problem}', pytrace=False)

    raw = raw.assign(code=[
        0 if person == 1 else getattr(row, f'a09_01{int(person):02d}')
        for person, row in zip(raw['personnr'], raw.itertuples())])
    for frame in (raw, lines):
        frame['i'] = frame['rn'].map(local_tools.format_id)
        frame['pid'] = frame['personnr'].map(local_tools.format_id)
    raw = raw[['i', 'pid', 'code']].drop_duplicates()
    assert not raw.duplicated(['i', 'pid']).any()
    both = served.merge(raw, on=['i', 'pid'], how='left', indicator=True)
    assert len(both) == len(served) == 7220 and both['_merge'].eq('both').all()

    answered = both['code'].between(0, 15)
    assert both.loc[~answered, KINSHIP].isna().all(axis=None) and (~answered).sum() == 8
    expected = {0: ('Head', 0, 0, 'consanguineal', 1996), **CODES}
    for code, (*kinship, people) in expected.items():
        group = both[both['code'].eq(code)]
        assert len(group) == people, code
        found = {tuple(map(_none, row))
                 for row in group[KINSHIP].drop_duplicates().itertuples(index=False)}
        assert found == ({tuple(kinship)} if people else set()), code

    # Independent of question 9's list: KZ96REL names the head as the step-parent of every stepchild.
    lines = lines.drop_duplicates(['i', 'pid']).set_index(['i', 'pid'])
    steps = both[both['Relationship'].eq('Stepson/Stepdaughter')].set_index(['i', 'pid']).index
    assert lines.loc[steps, ['stdad', 'stmom']].eq(1).any(axis=1).all()
