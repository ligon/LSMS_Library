"""GH #1958: Cote d'Ivoire 2021-22 ``shocks`` keys, settled as ruled on 2026-12-20.

The rulings (ledger ``sweep-ehcvm-b-20261220.md`` §6 Q1 option (b); DECISIONS.org
G11, Q1b option (i)): drop the rows with no key; where a household's block repeats,
drop the rows off the cover's ``vague`` whose key a row on it holds; where a served
key is still on several rows, keep its most complete served row.  Three registered
deletions (``rows: 0``).  The unit tests drive ``mapping.settle_shock_keys`` on an
invented hook input; the ``requires_s3`` test pins the counts on the release.
"""
from __future__ import annotations

import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.shock_events import ShockMembershipError

COUNTRY = 'CotedIvoire'
WAVE = '2021-22'
ROOT = countries_root()
MAPPING = ROOT / COUNTRY / WAVE / '_' / 'mapping.py'
INDEX = ['t', 'i', 'Shock']
AFFECTED = ['AffectedIncome', 'AffectedAssets', 'AffectedProduction',
            'AffectedFoodStock', 'AffectedConsumption']


def _module(name='gh1958_civ_keys'):
    spec = importlib.util.spec_from_file_location(name, MAPPING)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


M = _module()

# (household, shock, vague, answer, date, followed): answer 'Oui' / 'Non' / None;
# followed puts AffectedIncome True and a coping grid of Non.
ROWS = [
    # H1: settled -- block 1 on the cover's vague (1), block 2 with none.
    ('H1', 'A', 1, 'Oui', '2021-03-15', True),
    ('H1', 'B', 1, 'Non', '', False),
    ('H1', 'A', None, 'Oui', '2020-01-15', False),
    ('H1', 'B', None, 'Oui', '2020-02-15', False),
    # H2: every row on the cover's vague (2): the tie-break cannot decide.
    ('H2', 'A', 2, 'Oui', '2021-05-15', False),     # less complete
    ('H2', 'B', 2, 'Non', '', False),               # B: nobody reports it
    ('H2', 'C', 2, 'Oui', '2021-06-15', False),     # C: one reported row
    ('H2', 'E', 2, 'Oui', '2021-07-15', False),     # E: equally complete, first kept
    ('H2', 'A', 2, 'Oui', '2021-05-15', True),      # the most complete A
    ('H2', 'B', 2, 'Non', '', False),
    ('H2', 'C', 2, 'Non', '', False),
    ('H2', 'E', 2, 'Oui', '2021-08-15', False),
    # H3: no cover row; its two A rows are identical.
    ('H3', 'A', 1, 'Oui', '2021-09-15', False),
    ('H3', 'A', 1, 'Oui', '2021-09-15', False),
    # H4: block 2 is off the cover's vague (a junk 7); its D has no agreeing row.
    ('H4', 'A', 1, 'Oui', '2021-10-15', False),
    ('H4', 'A', 7, 'Oui', '2020-10-15', False),
    ('H4', 'D', 7, 'Oui', '2021-11-15', False),
    # A row with no household.
    (None, 'A', 1, 'Oui', '2021-12-15', False),
    # H5: a household whose keys do not repeat.
    ('H5', 'A', None, 'Oui', '', False),
]
COVER = pd.Series({'H1': 1.0, 'H2': 2.0, 'H4': 1.0, 'H5': 2.0})


def _frame(rows=ROWS):
    records = []
    for hh, shock, vague, answer, date, followed in rows:
        rec = {f'Cope{n}': ('Non' if followed else None) for n in range(1, 27)}
        rec.update({c: None for c in AFFECTED})
        rec.update(AffectedIncome=True if followed else None, Experienced=answer,
                   ShockDate=date, _fu_livestock=None, _fu_coping_other=None,
                   _vague=vague)
        records.append(rec)
    frame = pd.DataFrame(records)
    frame.index = pd.MultiIndex.from_arrays(
        [[WAVE] * len(rows), [r[0] for r in rows], [r[1] for r in rows]], names=INDEX)
    return frame


def _settle(frame=None, cover=COVER):
    calls = []

    def cover_vague():
        calls.append(1)
        return cover
    result = M.settle_shock_keys(_frame() if frame is None else frame, cover_vague)
    result['cover_calls'] = len(calls)
    return result


def _rows(mask):
    return [k for k, m in enumerate(mask) if m]


def test_each_step_drops_the_rows_it_names():
    r = _settle()
    assert _rows(r['keyless']) == [17]
    assert _rows(r['off_cover']) == [2, 3, 15]
    assert _rows(r['less_complete']) == [4, 11, 13]
    assert _rows(r['unserved_repeat']) == [5, 9, 10]
    masks = [r[k] for k in ('keyless', 'off_cover', 'less_complete', 'unserved_repeat')]
    assert (np.sum(masks, axis=0) <= 1).all(), 'the steps are disjoint'
    assert r['cover_calls'] == 1


def test_the_served_frame_is_the_kept_rows_with_unique_keys():
    served = _settle()['served']
    assert served.index.names == INDEX
    assert served.index.is_unique
    got = {(i, s): row for (_, i, s), row in served.iterrows()
           if row.notna().any()}
    assert sorted(got) == [('H1', 'A'), ('H2', 'A'), ('H2', 'C'), ('H2', 'E'),
                           ('H3', 'A'), ('H4', 'A'), ('H4', 'D'), ('H5', 'A')]
    # H1: the block on the cover's vague, with its date and follow-up.
    assert (got['H1', 'A']['Year'], got['H1', 'A']['Month']) == (2021, 3)
    assert bool(got['H1', 'A']['AffectedIncome'])
    # H2 A: the followed-up row is the most complete, though filed second.
    assert bool(got['H2', 'A']['AffectedIncome'])
    # H2 E: a tie goes to the first row in file order.
    assert got['H2', 'E']['Month'] == 7
    # H2 C: the reported row, not the Non beside it.
    assert bool(got['H2', 'C']['Experienced'])
    # H4: the row on the cover's vague keeps A; D, which no agreeing row holds, is kept.
    assert (got['H4', 'A']['Year'], got['H4', 'D']['Year']) == (2021, 2021)
    assert not any(i is None for i in served.index.get_level_values('i'))


def test_the_report_counts_households_and_keys():
    rep = _settle()['report']
    assert rep['repeated_households'] == 4
    assert (rep['settled_households'], rep['undecided_households']) == (2, 2)
    assert rep['undecided_households_by_kind'] == {M.HH_ALL_CARRY: 1, M.HH_NO_COVER: 1}
    assert rep['off_cover']['rows'] == 3 and rep['off_cover_households'] == 2
    assert rep['off_cover_kept_unheld']['rows'] == 1
    assert rep['repeated_served_keys'] == {
        M.KEY_DIFFERING: {'keys': 2, 'rows': 4, 'households': 1},
        M.KEY_IDENTICAL: {'keys': 1, 'rows': 2, 'households': 1}}
    assert rep['keyless'] == {'rows': 1, 'reported': 1, 'followed': 0, 'households': 0}
    assert rep['less_complete'] == {'rows': 3, 'reported': 3, 'followed': 0,
                                    'households': 2}
    assert rep['served_rows'] == 8


def test_a_reported_row_is_never_dropped_for_an_unreported_one():
    """The third step chooses among the rows the rule serves only: a key with a reported
    row left after the tie-break keeps a reported row.  (H1's reported B is dropped by
    the tie-break, with its block; that is the ruling's, not the third step's.)"""
    r = _settle()
    rows = _frame()
    reported = rows['Experienced'].eq('Oui').to_numpy()
    left = ~(r['keyless'] | r['off_cover'])
    kept = left & ~(r['less_complete'] | r['unserved_repeat'])
    keys = list(zip(rows.index.get_level_values('i'), rows.index.get_level_values('Shock')))
    for key in {k for k, m in zip(keys, reported & left) if m}:
        mine = np.array([k == key for k in keys])
        assert (kept & reported & mine).sum() == 1, key


def test_the_option_25_key_does_not_choose_the_row():
    """``Derivation`` is a library flag, not a survey answer, so it is out of the score: two
    followed-up rows with two coping positions each tie, and the first in file order is kept,
    though the second carries the GH #1731 option-25 key."""
    frame = _frame([('H6', 'A', 1, 'Oui', '2021-03-15', True),
                    ('H6', 'A', 1, 'Oui', '2021-03-15', True)])
    frame.iloc[0, frame.columns.get_loc('Cope1')] = 'Première stratégie'
    frame.iloc[0, frame.columns.get_loc('Cope2')] = 'Deuxième strategie'
    frame.iloc[1, frame.columns.get_loc('Cope1')] = 'Première stratégie'
    frame.iloc[1, frame.columns.get_loc('Cope25')] = 'Oui'
    r = _settle(frame, cover=pd.Series({'H6': 1.0}))
    assert _rows(r['less_complete']) == [1]
    served = r['served']
    assert 'Derivation' not in served.columns or served['Derivation'].isna().all()
    assert served['HowCoped1'].notna().all()


def test_the_cover_is_not_read_when_no_key_repeats():
    frame = _frame([r for r in ROWS if r[0] in ('H5',)])
    r = _settle(frame)
    assert r['cover_calls'] == 0
    assert len(r['served']) == 1


def test_a_labelled_vague_is_refused():
    frame = _frame()
    frame['_vague'] = frame['_vague'].astype(object).where(frame['_vague'].isna(), 'Vague 1')
    with pytest.raises(ShockMembershipError, match='not a number'):
        _settle(frame)


def test_a_cover_vague_other_than_1_or_2_is_refused(monkeypatch):
    cover = pd.DataFrame({'grappe': [1, 1], 'menage': [1, 2], 'vague': [1, 3]})
    monkeypatch.setattr(M.tools, 'get_dataframe', lambda fn, **kw: cover)
    with pytest.raises(ShockMembershipError, match='vague not 1 or 2'):
        M.shock_cover_vague()
    cover = pd.DataFrame({'grappe': [1, 1], 'menage': [1, 1], 'vague': [1, 1]})
    monkeypatch.setattr(M.tools, 'get_dataframe', lambda fn, **kw: cover)
    with pytest.raises(ShockMembershipError, match='repeated'):
        M.shock_cover_vague()
    cover = pd.DataFrame({'grappe': [1, 1], 'menage': [1, 2], 'vague': [1, 2]})
    monkeypatch.setattr(M.tools, 'get_dataframe', lambda fn, **kw: cover)
    assert M.shock_cover_vague().to_dict() == {M.i(pd.Series([1, 1])): 1.0,
                                               M.i(pd.Series([1, 2])): 2.0}


def test_the_hook_returns_the_settled_frame(monkeypatch):
    monkeypatch.setattr(M, 'shock_cover_vague', lambda: COVER)
    pd.testing.assert_frame_equal(M.shocks(_frame()),
                                  M.settle_shock_keys(_frame(), lambda: COVER)['served'])


@pytest.mark.parametrize('key,inputs', [
    (M.KEY_SHOCK_KEYLESS, 'inputs_shock_keyless'),
    (M.KEY_SHOCK_OFF_COVER, 'inputs_shock_off_cover'),
    (M.KEY_SHOCK_LESS_COMPLETE, 'inputs_shock_less_complete')])
def test_the_three_deletions_are_registered(key, inputs):
    from lsms_library.derivations import records_for, resolve_callable
    rec = records_for(COUNTRY, 'shocks')[key]
    assert rec.rows == 0
    assert [str(w) for w in rec.waves] == [WAVE]
    assert rec.function.endswith('mapping:settle_shock_keys')
    assert rec.inputs.endswith(f'mapping:{inputs}')
    assert callable(resolve_callable(rec.inputs))
    assert callable(resolve_callable(rec.function))


# --------------------------------------------------------------- the release

@pytest.fixture(scope='module')
def settlement():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return M.shock_key_settlement(WAVE)


@pytest.mark.requires_s3
def test_release_counts(settlement):
    raw, result = settlement
    rep = result['report']
    assert rep['repeated_households'] == 168
    assert (rep['settled_households'], rep['undecided_households']) == (22, 146)
    assert rep['undecided_households_by_kind'] == {
        M.HH_ALL_CARRY: 128, M.HH_SEVERAL_CARRY: 2, M.HH_NO_COVER: 2, M.HH_NONE_CARRY: 14}
    # Measured cold 2026-12-20 (step ehb-probe-civ-settle3).  60 served keys repeat, on 133
    # rows; on the served columns 53 differ and 7 are identical.  On the raw file 57 differ
    # (127 rows, 30 households: the ruling's 57) and 3 are identical (ehb-probe-civ-settle-raw).
    assert rep['repeated_served_keys'] == {
        M.KEY_DIFFERING: {'keys': 53, 'rows': 119, 'households': 29},
        M.KEY_IDENTICAL: {'keys': 7, 'rows': 14, 'households': 4}}
    assert rep['keyless'] == {'rows': 1408, 'reported': 69, 'followed': 38, 'households': 0}
    assert rep['off_cover'] == {'rows': 528, 'reported': 3, 'followed': 0, 'households': 24}
    assert rep['off_cover_kept_unheld']['rows'] == 0
    assert rep['less_complete'] == {'rows': 73, 'reported': 73, 'followed': 22, 'households': 32}
    assert rep['unserved_repeat'] == {'rows': 7194, 'reported': 0, 'followed': 0,
                                      'households': 146}
    assert (rep['rows'], rep['served_rows']) == (306812, 15328)


@pytest.mark.requires_s3
def test_release_inputs_are_the_deleted_rows_as_filed(settlement):
    raw, result = settlement
    for step, fn in (('keyless', M.inputs_shock_keyless),
                     ('off_cover', M.inputs_shock_off_cover),
                     ('less_complete', M.inputs_shock_less_complete)):
        rows = fn(WAVE)
        assert len(rows) == int(result[step].sum()), step
        assert rows.index.names == INDEX
        assert {'s14bq02', 's14bq03', 'vague', 'grappe', 'menage'} <= set(rows.columns)

def test_cover_changes_invalidate_only_the_dependent_wave(monkeypatch):
    """The hook reads a second source whose contents can change on their own."""
    from lsms_library import Country
    import lsms_library.country as country

    c = Country(COUNTRY)
    before = [c[w]._input_hash('shocks') for w in ('2018-19', WAVE)]
    original = country.source_fingerprint

    def change(path):
        value = original(path)
        return value + '-changed' if path.name == M.SHOCK_COVER_FILE else value

    monkeypatch.setattr(country, 'source_fingerprint', change)
    after = [c[w]._input_hash('shocks') for w in ('2018-19', WAVE)]
    assert before[0] == after[0]
    assert before[1] != after[1]


def test_dropped_records_retain_positions_and_the_cover_answer(monkeypatch):
    hook = _frame()
    raw = pd.DataFrame({'vague': hook[M.SHOCK_VAGUE]}, index=hook.index)
    from types import SimpleNamespace

    wave = SimpleNamespace(file_path=MAPPING.parent.parent, formatting_functions={})
    monkeypatch.setattr(M, '_shock_reads', lambda w: (wave, hook, raw.copy()))
    monkeypatch.setattr(M, 'shock_cover_vague', lambda path: COVER)
    dropped = M.inputs_shock_off_cover(WAVE)
    positions = np.flatnonzero(_settle()['off_cover'])
    assert len(dropped) > 0
    np.testing.assert_array_equal(dropped['Source_row'], positions)
    pd.testing.assert_frame_equal(dropped[['vague']], raw.iloc[positions])
    np.testing.assert_array_equal(dropped['Cover_vague'],
                                  dropped.index.get_level_values('i').map(COVER))


def test_discarded_dates_do_not_count_or_warn():
    from lsms_library.datetime_parse import datetime_reports, _clear_datetime_reports
    from lsms_library.shock_events import ShockDateWarning

    frame = _frame([('H2', 'A', 2, 'Oui', '2010-05-15', False),
                    ('H2', 'A', 2, 'Oui', '2021-06-15', True)])
    _clear_datetime_reports()
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always', ShockDateWarning)
            result = _settle(frame)
        assert result['served'].Year.tolist() == [2021]
        assert not [r for r in caught if issubclass(r.category, ShockDateWarning)]
        assert sorted((r['column'], r['parsed'], r['outside_window'])
                      for r in datetime_reports(COUNTRY, 'shocks')) == [
                          ('Month', 1, 0), ('Year', 1, 0)]
    finally:
        _clear_datetime_reports()


def test_retained_early_date_still_warns_once():
    from lsms_library.datetime_parse import datetime_reports, _clear_datetime_reports
    from lsms_library.shock_events import ShockDateWarning

    frame = _frame([('H2', 'A', 2, 'Oui', '2010-05-15', True),
                    ('H2', 'A', 2, 'Oui', '2021-06-15', False)])
    _clear_datetime_reports()
    try:
        with pytest.warns(ShockDateWarning, match='1 recorded year') as caught:
            result = _settle(frame)
        assert len(caught) == 1
        assert result['served'].Year.tolist() == [2010]
        assert sorted((r['column'], r['parsed'], r['outside_window'])
                      for r in datetime_reports(COUNTRY, 'shocks')) == [
                          ('Month', 1, 0), ('Year', 1, 1)]
    finally:
        _clear_datetime_reports()


def test_an_unanswered_option_25_leaves_the_first_strategy_alone():
    frame = _frame([('H2', 'A', 2, 'Oui', '2021-06-15', True)])
    frame['Cope1'] = 'Première stratégie'
    frame['Cope25'] = pd.NA
    served = _settle(frame)['served']
    assert served.HowCoped0.tolist() == [M.COPING_LABELS[1]]
    assert 'Derivation' not in served


@pytest.mark.requires_s3
def test_dropped_records_include_original_question_and_position(settlement):
    from lsms_library.derivations import records_for
    from lsms_library.local_tools import get_dataframe

    raw, result = settlement
    source = get_dataframe(ROOT / COUNTRY / WAVE / 'Data' / 's14b_me_civ2021.dta')
    assert len(source) == len(raw)
    registry = records_for(COUNTRY, 'shocks')
    for key, step in ((M.KEY_SHOCK_KEYLESS, 'keyless'),
                      (M.KEY_SHOCK_OFF_COVER, 'off_cover'),
                      (M.KEY_SHOCK_LESS_COMPLETE, 'less_complete')):
        rows = raw.loc[result[step]]
        assert set(registry[key].raw_variables) <= set(rows)
        np.testing.assert_array_equal(rows.Source_row, np.flatnonzero(result[step]))
        codes = ['grappe', 'menage', 'vague', 's14bq01', 's14bq02', 's14bq03']
        pd.testing.assert_frame_equal(rows[codes].reset_index(drop=True),
                                     source.iloc[rows.Source_row][codes].reset_index(drop=True),
                                     check_dtype=False, check_categorical=False)


@pytest.mark.requires_s3
def test_public_dates_match_retained_reports_on_cold_and_cached_reads(tmp_path, monkeypatch):
    from lsms_library import Country
    from lsms_library.datetime_parse import datetime_reports, _clear_datetime_reports
    from lsms_library.shock_events import ShockDateWarning

    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.delenv('LSMS_BUILD_BACKEND', raising=False)
    frames = []
    try:
        for _ in range(2):
            _clear_datetime_reports()
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter('always', ShockDateWarning)
                frame = Country(COUNTRY).shocks(waves=[WAVE])
            frames.append(frame)
            alerts = [r for r in caught if issubclass(r.category, ShockDateWarning)]
            assert len(alerts) == 1
            assert '155 recorded year(s)' in str(alerts[0].message)
            assert len(frame) == 15328
            assert (frame.Year < 2018).sum() == 155
            counts = [(r['column'], r['parsed'], r['outside_window'])
                      for r in datetime_reports(COUNTRY, 'shocks')]
            assert sorted(counts) == [('Month', 15328, 0), ('Year', 15328, 155)]
        pd.testing.assert_frame_equal(*frames)
    finally:
        _clear_datetime_reports()


@pytest.mark.parametrize('date,expected', [
    ('2010-09-10', (2010, 9)), ('2023-12-31', (None, 12)),
    ('9999-01-01', (None, 1)), ('0000-01-01', (None, 1)),
    ('2022-13-01', (2022, None)), ('2018-00-01', (2018, None)),
    ('', (None, None))])
def test_score_keeps_only_the_components_the_survey_rule_will_serve(date, expected):
    frame = _frame([('H2', 'A', 2, 'Oui', date, True)])
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        result = _settle(frame)['served']
    assert tuple(None if pd.isna(v) else int(v) for v in
                 result.iloc[0][['Year', 'Month']]) == expected
