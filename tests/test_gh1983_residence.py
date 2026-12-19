"""A residence answer decoded from a missing-value code counts as present.

Maintainer ruling on GH #1983 (2026-12-18): "a refusal is not a move-out".
The decode serves such an answer as NA, like a question that was not put (a
leaver), so the read marks the person (``ResidenceMissingCode``) and
``roster_to_characteristics`` counts a marked person as present while still
excluding an unmarked NA.
"""
import textwrap
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.transformations import roster_to_characteristics

MARK = mc.RESIDENCE_MARK


def _roster(rows, columns):
    idx = pd.MultiIndex.from_tuples([r[:4] for r in rows], names=['t', 'v', 'i', 'pid'])
    return pd.DataFrame([r[4:] for r in rows], index=idx, columns=columns)


def _members(hc):
    """Counted members per household (``log HSize`` is log of the count)."""
    return np.exp(hc['log HSize']).round().astype(int).droplevel('v').to_dict()


# -- the consumer (data-free) -----------------------------------------------

def test_a_marked_na_is_present_and_an_unmarked_na_is_not():
    # One MIXED household: an answer, a refusal and a leaver.  A household-level
    # fallback would count the leaver or drop the refuser; the ruling does neither.
    rows = [
        ('2002', 'v1', 'h1', '1', 'M', 40, 12.0, False),
        ('2002', 'v1', 'h1', '2', 'F', 38, np.nan, True),     # refused: present
        ('2002', 'v1', 'h1', '3', 'M', 17, np.nan, pd.NA),    # not asked: a leaver
        ('2002', 'v1', 'h2', '1', 'F', 60, np.nan, True),     # every member refused
        ('2002', 'v1', 'h2', '2', 'M', 62, np.nan, True),
        ('2002', 'v1', 'h3', '1', 'M', 30, 0.0, False),       # answered 0 months
        ('2002', 'v1', 'h3', '2', 'F', 29, 12.0, False),
    ]
    df = _roster(rows, ['Sex', 'Age', 'MonthsSpent', MARK])
    df[MARK] = df[MARK].astype('boolean')
    assert _members(roster_to_characteristics(df)) == {('2002', 'h1'): 2,
                                                       ('2002', 'h2'): 2,
                                                       ('2002', 'h3'): 1}


def test_without_the_mark_an_na_residence_is_excluded_as_before():
    rows = [('2002', 'v1', 'h1', '1', 'M', 40, 12.0),
            ('2002', 'v1', 'h1', '2', 'F', 38, np.nan)]
    df = _roster(rows, ['Sex', 'Age', 'MonthsSpent'])
    assert _members(roster_to_characteristics(df)) == {('2002', 'h1'): 1}


@pytest.mark.parametrize('column', ['MonthsAway', 'WeeksAway'])
def test_the_rule_holds_for_every_residence_column(column):
    rows = [('2002', 'v1', 'h1', '1', 'M', 40, 0.0, False),
            ('2002', 'v1', 'h1', '2', 'F', 38, np.nan, True),
            ('2002', 'v1', 'h1', '3', 'M', 17, np.nan, pd.NA)]
    df = _roster(rows, ['Sex', 'Age', column, MARK])
    assert _members(roster_to_characteristics(df)) == {('2002', 'h1'): 2}


def test_a_real_answer_in_another_residence_column_still_decides():
    # The mark applies after the coalesce: a refused MonthsSpent beside an
    # answered MonthsAway of 12 (away all year) is that answer, not "present".
    rows = [('2002', 'v1', 'h1', '1', 'M', 40, 12.0, np.nan, False),
            ('2002', 'v1', 'h1', '2', 'F', 38, np.nan, 12.0, True)]
    df = _roster(rows, ['Sex', 'Age', 'MonthsSpent', 'MonthsAway', MARK])
    assert _members(roster_to_characteristics(df)) == {('2002', 'h1'): 1}


def test_a_wave_whose_only_residence_data_are_codes_is_not_a_dead_wave():
    # Every answer refused, plus a leaver: the wave HAS residence data (the
    # refusals), so the leaver stays excluded and no fallback warning fires.
    rows = [('2002', 'v1', 'h1', '1', 'M', 40, np.nan, True),
            ('2002', 'v1', 'h1', '2', 'F', 38, np.nan, pd.NA)]
    df = _roster(rows, ['Sex', 'Age', 'MonthsSpent', MARK])
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter('error')
        hc = roster_to_characteristics(df)
    assert _members(hc) == {('2002', 'h1'): 1}


def test_the_consumer_reads_the_mark_by_its_name():
    import inspect
    from lsms_library import transformations
    assert repr(MARK.lower()) in inspect.getsource(transformations.roster_to_characteristics)


# -- the producer: a synthetic config tree ----------------------------------

_FILE = '2002/Data/demo.dta'
_TIER_A = f"""
schema: 1
files:
  "{_FILE}":
    "mesecpri": {{role: decode, labels: 1, codes: {{99889988: refusal}}}}
    "starost": {{role: decode, labels: 1, codes: {{99889988: refusal}}}}
"""


@pytest.fixture
def source(tmp_path, monkeypatch):
    root = tmp_path / 'countries'
    (root / 'Testland' / '_').mkdir(parents=True)
    (root / 'Testland' / '_' / mc.GENERATED_FILE).write_text(textwrap.dedent(_TIER_A))
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    mc._load_country.cache_clear()
    path = root / 'Testland' / _FILE
    path.parent.mkdir(parents=True)
    # Stored in single precision, as Serbia and Montenegro 2002 stores it:
    # 99889988 is held as 99889984 (PR #2155 review, finding 1).
    pd.DataFrame({
        'hh': np.array([1, 1, 1, 2], dtype='int32'),
        'clan': np.array([1, 2, 3, 1], dtype='int32'),
        'mesecpri': np.array([12, 99889988, np.nan, 6], dtype='float32'),
        'starost': np.array([40, 38, 17, 99889988], dtype='float32'),
    }).to_stata(path, write_index=False)
    mc._clear_missing_code_reports()
    yield path
    mc._load_country.cache_clear()
    mc._clear_missing_code_reports()


def _grab(path, **myvars):
    from lsms_library.local_tools import df_data_grabber
    return df_data_grabber(path, {'i': 'hh', 'pid': 'clan'}, **myvars)


def test_the_read_marks_a_decoded_residence_code_only(source):
    df = _grab(source, MonthsSpent='mesecpri', Age='starost')
    assert df['MonthsSpent'].isna().tolist() == [False, True, True, False]
    # The decoded refusal is marked; the stored NA (a skipped question) is not,
    # and a code decoded in a non-residence column (Age) marks nobody.
    assert df[MARK].dtype == 'boolean'
    assert df[MARK].tolist() == [False, True, False, False]


def test_the_mark_follows_the_source_through_a_transform(source):
    df = _grab(source, MonthsSpent=('mesecpri', lambda x: min(x, 12)))
    assert df[MARK].tolist() == [False, True, False, False]


def test_no_coded_residence_cell_means_no_column(source):
    assert MARK not in _grab(source, Age='starost').columns
    assert MARK not in _grab(source, Months='mesecpri').columns   # not a residence target


def test_a_native_read_marks_nothing(source):
    with mc.native():
        df = _grab(source, MonthsSpent='mesecpri')
    assert MARK not in df.columns
    assert df['MonthsSpent'].tolist()[1] == float(np.float32(99889988))


# -- a code meaning only "not applicable" is a skipped question --------------
# PR #2155 review, round 2, finding 1: the ruling covers refusals and
# don't-knows.  A decoded "not applicable" is NA like a leaver's, unmarked.

_SKIP_FILE = '2003/Data/demo.dta'
_SKIP_TIER_A = f"""
schema: 1
files:
  "{_SKIP_FILE}":
    "mes": {{role: decode, labels: 1, codes: {{99: skip}}}}
    "mes2": {{role: decode, labels: 1, codes: {{99: [skip, refusal]}}}}
    "mes3": {{role: decode, labels: 2, codes: {{98: skip, 99: refusal}}}}
"""


@pytest.fixture
def skip_source(tmp_path, monkeypatch):
    root = tmp_path / 'countries'
    (root / 'Testland' / '_').mkdir(parents=True)
    (root / 'Testland' / '_' / mc.GENERATED_FILE).write_text(textwrap.dedent(_SKIP_TIER_A))
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    mc._load_country.cache_clear()
    path = root / 'Testland' / _SKIP_FILE
    path.parent.mkdir(parents=True)
    # One household of three: two answers and a "not applicable" (a leaver).
    pd.DataFrame({
        'hh': np.array([1, 1, 1], dtype='int32'),
        'clan': np.array([1, 2, 3], dtype='int32'),
        'pol': ['M', 'F', 'M'],
        'starost': np.array([40, 38, 17], dtype='int32'),
        'mes': np.array([12, 6, 99], dtype='int32'),
        'mes2': np.array([12, 6, 99], dtype='int32'),
        'mes3': np.array([12, 98, 99], dtype='int32'),
    }).to_stata(path, write_index=False)
    mc._clear_missing_code_reports()
    yield path
    mc._load_country.cache_clear()
    mc._clear_missing_code_reports()


def _skip_household(path, var):
    df = _grab(path, Sex='pol', Age='starost', MonthsSpent=var)
    df = df.assign(t='2003', v='v1').set_index(['t', 'v'], append=True)
    return df.reorder_levels(['t', 'v', 'i', 'pid'])


def test_a_code_meaning_only_not_applicable_is_not_marked(skip_source):
    df = _skip_household(skip_source, 'mes')
    assert df['MonthsSpent'].isna().tolist() == [False, False, True]   # decoded
    assert MARK not in df.columns or not df[MARK].eq(True).any()
    assert _members(roster_to_characteristics(df)) == {('2003', '1'): 2}


def test_a_code_that_also_means_refusal_is_marked(skip_source):
    df = _skip_household(skip_source, 'mes2')
    assert df[MARK].tolist() == [False, False, True]
    assert _members(roster_to_characteristics(df)) == {('2003', '1'): 3}


def test_a_column_with_both_a_skip_code_and_a_refusal_marks_only_the_refusal(skip_source):
    # PR #2155 review, round 3, finding 2: 98 = "not applicable", 99 =
    # "refused", in one column.  The refusal's cells must not make the
    # column's skip-only cells count as answered.
    df = _skip_household(skip_source, 'mes3')
    assert df['MonthsSpent'].isna().tolist() == [False, True, True]
    assert df[MARK].tolist() == [False, False, True]
    assert _members(roster_to_characteristics(df)) == {('2003', '1'): 2}


def test_residence_sources():
    f = lambda x: x  # noqa: E731
    assert mc.residence_sources('a') == ['a']
    assert mc.residence_sources(('a', f)) == ['a']
    assert mc.residence_sources((['a', 'b'], f)) == ['a', 'b']
    assert mc.residence_sources(('a', {1: 2})) == ['a']
    assert mc.residence_sources(('a', (f, f))) == ['a']


# -- the instance: Serbia and Montenegro 2002 -------------------------------

@pytest.mark.requires_s3
def test_serbia_and_montenegro_2002_refusals_are_counted():
    import lsms_library as ll
    c = ll.Country('Serbia and Montenegro')
    hc = c.household_characteristics()
    assert len(hc) == 8934                                        # base af21638a8
    roster = c.household_roster()
    assert roster['MonthsSpent'].isna().sum() >= 99
    marked = roster[MARK].eq(True)
    assert int(marked.sum()) == 99
    assert set(roster[marked].index.get_level_values('t')) == {'2002'}
    assert roster.loc[marked, 'MonthsSpent'].isna().all()        # served blank
    # The 11 households whose every member refused are present, and every
    # marked person is counted: 2002 counts every roster member, as at base.
    members = np.exp(hc.xs('2002', level='t')['log HSize']).round().sum()
    assert members == len(roster.xs('2002', level='t'))
    assert np.exp(hc['log HSize']).round().sum() == 27_733         # base af21638a8
