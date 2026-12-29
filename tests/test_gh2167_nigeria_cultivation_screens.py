"""GH #2167 -- Nigeria waves 1 and 2: two post-planting cultivation screens.

The household cover (``ag1``) and the agriculture form (``s11aq1``) each ask about
farming, in different words, and do not always agree.  Two wave-2 households answer
the agriculture form ``0``, a code with no label.  No Nigeria table serves either
answer.  These pins say what a reader would find: the coding, the disagreements and
the zeros, as recorded.
"""
from __future__ import annotations

import pandas as pd
import pyreadstat
import pytest

from lsms_library.data_access import get_data_file
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

W1 = 'Nigeria/2010-11/Data/Post Planting Wave 1/'
W2 = 'Nigeria/2012-13/Data/Post Planting Wave 2/'
FILES = {
    1: (W1 + 'Household/secta_plantingw1.dta', W1 + 'Agriculture/sect11a_plantingw1.dta'),
    2: (W2 + 'Household/secta_plantingw2.dta', W2 + 'Agriculture/sect11a_plantingw2.dta'),
}
#: Wave 2's agriculture form has a cover of its own, without the household cover's ag1.
W2_FORM_COVER = W2 + 'Agriculture/secta_plantingw2.dta'
W2_CSV = 'Nigeria/2012-13/Data/sect11a_plantingw2.csv'
NAMES = {0: 'zero', 1: 'yes', 2: 'no'}


def read(rel):
    kw = {} if rel.endswith('.csv') else {'convert_categoricals': False}
    d = get_dataframe(countries_root() / rel, missing_codes=False, **kw)
    return d.rename(columns=str.lower)


def meta(rel):
    path = get_data_file(rel)
    assert path is not None, rel
    return pyreadstat.read_dta(str(path), metadataonly=True)[1]


def named(answers):
    """yes / no / zero / blank; any other code stays itself."""
    n = pd.to_numeric(answers, errors='coerce')
    return n.map(lambda x: 'blank' if pd.isna(x) else NAMES.get(int(x), str(x)))


def counts(answers):
    return named(answers).value_counts().to_dict()


def crosswalk(cover, form):
    """{(cover, form): households}, for the households on both files."""
    both = cover[['hhid', 'ag1']].merge(form[['hhid', 's11aq1']], on='hhid', validate='1:1')
    pairs = zip(named(both['ag1']), named(both['s11aq1']))
    return pd.Series(list(pairs), dtype=object).value_counts().to_dict()


def test_crosswalk_keeps_zero_no_and_blank_apart():
    cover = pd.DataFrame({'hhid': [1, 2, 3, 4, 5], 'ag1': [1, 1, 2, None, 1]})
    form = pd.DataFrame({'hhid': [1, 2, 3, 4], 's11aq1': [0, 2, 1, None]})
    want = {('yes', 'zero'): 1, ('yes', 'no'): 1, ('no', 'yes'): 1, ('blank', 'blank'): 1}
    assert crosswalk(cover, form) == want
    assert crosswalk(cover, form.replace({'s11aq1': {0: 2}})) != want


@pytest.fixture(scope='module')
def screens():
    return {w: (read(c), read(f)) for w, (c, f) in FILES.items()}


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave, cover_asks', [(1, 'cultivate any land'),
                                              (2, 'any agricultural')])
def test_the_two_screens_ask_different_things(wave, cover_asks):
    cover, form = (meta(rel) for rel in FILES[wave])
    for m, var in ((cover, 'ag1'), (form, 's11aq1')):
        got = {int(k): v.strip().lower() for k, v in m.variable_value_labels[var].items()}
        assert got == {1: 'yes', 2: 'no'}               # so a 0 has no label
    asks = cover.column_names_to_labels['ag1'].lower()
    assert cover_asks in asks and 'since beginning of year' not in asks
    asks = form.column_names_to_labels['s11aq1'].lower()
    assert 'since beginning of year' in asks and 'cultivate any land' in asks


@pytest.mark.requires_s3
def test_wave_1_answers_and_disagreements(screens):
    cover, form = screens[1]
    assert counts(cover['ag1']) == {'yes': 3173, 'no': 1799, 'blank': 28}
    assert counts(form['s11aq1']) == {'yes': 3113, 'no': 83, 'blank': 103}
    assert crosswalk(cover, form) == {
        ('yes', 'yes'): 3062, ('no', 'no'): 69,
        ('no', 'yes'): 31, ('yes', 'no'): 13,           # the disagreements, both ways
        ('yes', 'blank'): 34, ('no', 'blank'): 69,
        ('blank', 'yes'): 20, ('blank', 'no'): 1}


@pytest.mark.requires_s3
def test_wave_2_answers_and_disagreements(screens):
    cover, form = screens[2]
    want = {'yes': 2949, 'no': 159, 'zero': 2, 'blank': 2}
    assert counts(form['s11aq1']) == want
    assert counts(read(W2_CSV)['s11aq1']) == want       # the CSV copy says the same
    pairs = crosswalk(cover, form)
    assert pairs == {
        ('yes', 'yes'): 2930, ('no', 'no'): 23, ('yes', 'no'): 134, ('yes', 'zero'): 2,
        ('yes', 'blank'): 2}
    # 21 are not on the household cover; the agriculture form's own cover has them.
    lone = form.loc[~form['hhid'].isin(cover['hhid']), 'hhid']
    own = read(W2_FORM_COVER)
    assert len(lone) == 21 and lone.isin(own['hhid']).all()
    assert 'ag1' not in own.columns


@pytest.mark.requires_s3
def test_the_two_zeros_said_yes_on_the_cover(screens):
    """So a zero is not a No, and not a skipped household."""
    cover, form = screens[2]
    zero = cover[cover['hhid'].isin(form.loc[form['s11aq1'].eq(0), 'hhid'])]
    assert zero[['ag1', 'ag3']].to_numpy().tolist() == [[1, 1], [1, 1]]
