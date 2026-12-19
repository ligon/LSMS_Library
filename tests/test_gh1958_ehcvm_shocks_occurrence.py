"""GH #1958: Togo, Benin, Guinea-Bissau and Senegal ``shocks`` rows are the shocks the household reported.

The rule is GH #1917's (ruling 2026-12-10, A2 (a) and A3; ruling 2026-12-11,
item 4), landed for Niger, Burkina Faso and Mali by #1946 / #1954 and ported
here: a row is served when the occurrence answer is Yes, or when any
follow-up asked only of experienced shocks is recorded, served or not.
``Experienced`` is the answer as recorded; ``Rank`` the severity rank (2018 /
2018-19); ``Year`` / ``Month`` the reported year and month of the shock
(2021-22), where an impossible value is counted and served NA (GH #1957,
ruling Q1 (a)) and an earlier one counted against the three-year window and
kept.

Each country's rule is ``{C}/_/{c}_shocks.py``; below the vocabulary it is
Niger's module byte for byte, so the rule-level tests of
``tests/test_gh1917_ehcvm_shocks_occurrence.py`` cover its body, and this file
pins the identity, the vocabulary and the wiring.  The real YAML waves run
through ``Wave.grab_data`` on invented frames, then the real
``Country._finalize_result``; the ``requires_s3`` test reads the released files
with an oracle that imports nothing from ``countries/``.
"""
from __future__ import annotations

import collections
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, datetime_parse, local_tools
from lsms_library._formatting_leaf import load_callable
from lsms_library.paths import countries_root, data_root
from lsms_library.shock_events import ShockDateWarning, ShockMembershipError
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root()
INDEX = ['t', 'i', 'Shock']
NIGER_RULE = ROOT / 'Niger' / '_' / 'niger_shocks.py'
MARKER = '#: The code of a year or month'

MONTHS_FR = ['janvier', 'février', 'mars', 'avril', 'mai', 'juin', 'juillet', 'août',
             'septembre', 'octobre', 'novembre', 'décembre']
MONTHS_PT = ['Janeiro', 'Fevereiro', 'Março', 'Abril', 'Maio', 'Junho', 'Julho', 'Agosto',
             'Setembro', 'Outubro', 'Novembro', 'Dezembro']
#: The 2018 / 2018-19 rank labels (s14q03), French in all four countries.
RANKS = ('Le plus sévère', 'Deuxième', 'Le moins sévère des trois')

#: (country, wave): the rank labels the wave asks, or its 2021-22 month labels.
WAVES = {
    ('Togo', '2018'): RANKS,
    ('Togo', '2021-22'): MONTHS_FR,
    ('Benin', '2018-19'): RANKS,
    ('Benin', '2021-22'): MONTHS_FR,
    ('Guinea-Bissau', '2018-19'): RANKS,
    ('Guinea-Bissau', '2021-22'): MONTHS_PT,
    ('Senegal', '2018-19'): RANKS,
    ('Senegal', '2021-22'): MONTHS_FR,
}
COUNTRIES = sorted({c for c, _ in WAVES})
RULES = {c: ROOT / c / '_' / f"{c.lower().replace('-', '_')}_shocks.py" for c in COUNTRIES}
#: Answers to follow-ups the table does not serve, by the myvar a wave reads them
#: into; 'grid' is a coping grid answered with nothing chosen.
EVIDENCE = {
    ('Togo', '2018'): ('grid',),
    ('Togo', '2021-22'): ('_fu_livestock', '_fu_coping_other', 'grid'),
    ('Benin', '2018-19'): ('grid',),
    ('Benin', '2021-22'): ('_fu_livestock', '_fu_coping_other', 'grid'),
    ('Guinea-Bissau', '2018-19'): ('_fu_livestock', 'grid'),
    ('Guinea-Bissau', '2021-22'): ('_fu_livestock', '_fu_coping_other', 'grid'),
    ('Senegal', '2018-19'): ('grid',),
    ('Senegal', '2021-22'): ('_fu_livestock', '_fu_coping_other', 'grid'),
}
#: The 2018 / 2018-19 waves whose 14.04 grid changes between vagues (d is the
#: stock in vague 1 and the cheptel in vague 2; f is asked in vague 2 only).
SPLIT = {('Togo', '2018'), ('Benin', '2018-19'), ('Senegal', '2018-19')}

# Rows: (household, shock, answer, timing, followed up).  timing is a rank 1-3
# (or the date DATES names, in 2021-22), or None.  'a/Inondation' is the row the
# drop used to delete; 'b/Vol' is answered No yet ranked and followed up;
# 'c/Sécheresse' is unanswered yet ranked or dated.
ROWS = [(1, 'Sécheresse', 'yes', 1, True),
        (1, 'Inondation', 'yes', None, False),
        (1, 'Incendie', 'no', None, False),
        (2, 'Vol', 'no', 2, True),
        (2, 'Maladie', None, None, False),
        (3, 'Sécheresse', None, 3, False),
        (3, 'Inondation', 'yes', None, False)]
SERVED = {(1, 'Sécheresse'): True, (1, 'Inondation'): True, (2, 'Vol'): False,
          (3, 'Sécheresse'): pd.NA, (3, 'Inondation'): True}
DATES = {1: (2021, 8), 2: (2020, 1), 3: (2019, 12)}
NO_ROW, UNANSWERED_ROW = 2, 4
#: The invented cluster: far from any released grappe, so no panel link renames it.
GRAPPE = 9876


@pytest.fixture(autouse=True)
def isolated_date_reports():
    # Invented rows must never contribute counts to a later release build.
    datetime_parse._clear_datetime_reports()
    yield
    datetime_parse._clear_datetime_reports()


def _source(entry):
    return entry if isinstance(entry, str) else entry[0]


def _true_key(entry):
    mapping = entry[1]['mapping']
    return next(k for k, v in mapping.items() if v is True and isinstance(k, str))


def _myvars(country, wave):
    return load_yaml(ROOT / country / wave / '_' / 'data_info.yml')['shocks']['myvars']


def _raw(country, wave):
    """An invented source frame carrying every column the wave's YAML reads."""
    block = load_yaml(ROOT / country / wave / '_' / 'data_info.yml')['shocks']
    labels = WAVES[country, wave]
    idx = block['idxvars']['i']
    idx = idx if isinstance(idx, list) else [idx]
    myvars = block['myvars']
    columns = {_source(v) for v in myvars.values()}
    df = pd.DataFrame({c: pd.Series([None] * len(ROWS), dtype=object) for c in columns})
    for k, col in enumerate(idx):
        df[col] = [GRAPPE if k == 0 and len(idx) > 1 else hh for hh, *_ in ROWS]
    df[block['idxvars']['Shock']] = [s for _, s, *_ in ROWS]
    answers = {'yes': 'Oui', 'no': 'Non', None: None}
    df[_source(myvars['Experienced'])] = [answers[a] for _, _, a, *_ in ROWS]
    if wave == '2021-22':
        df[_source(myvars['Month'])] = [labels[DATES[t][1] - 1] if t else None for *_, t, _ in ROWS]
        df[_source(myvars['Year'])] = [float(DATES[t][0]) if t else np.nan for *_, t, _ in ROWS]
    else:
        df[_source(myvars['Rank'])] = [labels[t - 1] if t else None for *_, t, _ in ROWS]
    followed = np.array([f for *_, f in ROWS])
    for name, entry in myvars.items():
        col = _source(entry)
        if name.startswith('Affected') or name == 'StockVague2':
            df[col] = np.where(followed, _true_key(entry), None)
        elif name.startswith('Cope'):
            numeric = wave != '2021-22'
            chosen = ((1.0 if numeric else 'Première stratégie') if name == 'Cope1'
                      else (0.0 if numeric else 'Non'))
            df[col] = np.where(followed, chosen, None)
        elif name == 'vague':
            df[col] = 1  # vague 1: d = stock, e = purchases, f blank
    if 'PurchasesVague2' in myvars:
        df[_source(myvars['PurchasesVague2'])] = None
    return df


@pytest.fixture
def wave_build(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()

    def build(country, wave, raw):
        name = Path(load_yaml(ROOT / country / wave / '_' / 'data_info.yml')['shocks']['file']).name

        def read(fn, **kwargs):
            if Path(str(fn)).name == name:
                return raw.copy()
            raise FileNotFoundError(fn)
        monkeypatch.setattr(local_tools, 'get_dataframe', read)
        c = Country(country, preload_panel_ids=False)
        built = c[wave].grab_data('shocks')
        public = c._finalize_result(built.copy(), c.resources['Data Scheme']['shocks'], 'shocks')
        return built, public.reorder_levels(INDEX).sort_index()
    yield build
    data_root.cache_clear()


def _by_row(public):
    """{(household serial, shock): row} -- the invented serial is the id's last digit."""
    return {(int(str(i)[-1]), s): row for (_, i, s), row in public.iterrows()}


# --------------------------------------------------------------- the rule

def test_each_rule_is_the_ehcvm_rule():
    """Below the vocabulary every module is Niger's (and so Burkina Faso's and
    Mali's, which tests/test_gh1917_ehcvm_shocks_occurrence.py pins)."""
    body = NIGER_RULE.read_text(encoding='utf-8').split(MARKER, 1)[1]
    for country, path in RULES.items():
        assert path.read_text(encoding='utf-8').split(MARKER, 1)[1] == body, country


@pytest.mark.parametrize('country', COUNTRIES)
def test_the_vocabulary_is_the_release_s(country):
    spec = importlib.util.spec_from_file_location(f'gh1958_{country}_shocks', RULES[country])
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.COUNTRY == country
    assert module.ShockMembershipError is ShockMembershipError
    assert module.OCCURRENCE == {'oui': True, 'non': False}
    assert module.RANK == {r.lower(): k for k, r in enumerate(RANKS, 1)}
    months = MONTHS_PT if country == 'Guinea-Bissau' else MONTHS_FR
    assert module.MONTH == {m.lower(): k for k, m in enumerate(months, 1)}


@pytest.mark.parametrize('country', COUNTRIES)
def test_a_month_in_another_language_is_refused(country):
    fn = load_callable(RULES[country], 'experienced_shocks')
    other = MONTHS_FR if country == 'Guinea-Bissau' else MONTHS_PT
    index = pd.MultiIndex.from_tuples([('2021-22', 'h0', 's0')], names=INDEX)
    # 'mai' and 'maio' differ, as do 'janvier' and 'janeiro'.
    with pytest.raises(ShockMembershipError, match='month'):
        fn(pd.DataFrame({'Experienced': ['Oui'], 'Month': [other[0]], 'Year': [2021.0]},
                        index=index))


@pytest.mark.parametrize('country', COUNTRIES)
def test_years_like_the_releases_are_counted_not_guessed(country):
    """The 2021-22 releases hold years like 20, 202, 22020 and 2028 (Togo), 0, 28
    and 2091 (Guinea-Bissau): each is served NA and counted out of range; an
    earlier year in the limits (2017, 1962, even 1000) is kept and counted
    outside the window (GH #1957, ruling Q1 (a))."""
    fn = load_callable(RULES[country], 'experienced_shocks')
    years = [2021.0, 20.0, 22020.0, 2028.0, 2017.0, 1000.0, 0.0]
    index = pd.MultiIndex.from_tuples([('2021-22', f'h{k}', 's') for k in range(len(years))],
                                      names=INDEX)
    with pytest.warns(ShockDateWarning):
        out = fn(pd.DataFrame({'Experienced': ['Oui'] * len(years), 'Year': years}, index=index))
    assert out['Year'].tolist() == [2021, pd.NA, pd.NA, pd.NA, 2017, 1000, pd.NA]
    assert out['Experienced'].all()
    (report,) = [r for r in datetime_parse.datetime_reports(country, 'shocks')
                 if r['column'] == 'Year']
    assert (report['parsed'], report['out_of_range'], report['outside_window']) == (3, 4, 2)
    assert report['window_start'] == 2018


# --------------------------------------------------------------- the waves

@pytest.mark.parametrize('country,wave', list(WAVES), ids=str)
def test_every_reported_shock_is_a_row(wave_build, country, wave):
    built, public = wave_build(country, wave, _raw(country, wave))
    rows = _by_row(public)
    assert set(rows) == set(SERVED), sorted(rows)
    assert public.index.is_unique
    for key, answer in SERVED.items():
        got = rows[key]['Experienced']
        assert (pd.isna(got) if answer is pd.NA else got == answer), (key, got)
    assert public['Experienced'].dtype == 'boolean'
    for col in ('Rank', 'Year', 'Month'):
        assert public[col].dtype == 'Int64', col
    assert not [c for c in public.columns if c.startswith(('Cope', '_fu_'))]
    assert not [c for c in built.columns if c.startswith('_fu_')]
    followed = {(1, 'Sécheresse'), (2, 'Vol')}
    for key, row in rows.items():
        effects = row[[c for c in public.columns if c.startswith('Affected')]]
        assert effects.notna().any() == (key in followed), key
    if wave == '2021-22':
        assert public['Rank'].isna().all()
        for key, t in [((1, 'Sécheresse'), 1), ((2, 'Vol'), 2), ((3, 'Sécheresse'), 3)]:
            assert (rows[key]['Year'], rows[key]['Month']) == DATES[t], key
        for key in [(1, 'Inondation'), (3, 'Inondation')]:
            assert pd.isna(rows[key]['Year']) and pd.isna(rows[key]['Month']), key
    else:
        assert public[['Year', 'Month']].isna().all().all()
        assert [rows[k]['Rank'] for k in [(1, 'Sécheresse'), (2, 'Vol'), (3, 'Sécheresse')]] == [1, 2, 3]


@pytest.mark.parametrize('country,wave', list(WAVES), ids=str)
def test_unserved_rows_carry_nothing_new(wave_build, country, wave):
    built, _ = wave_build(country, wave, _raw(country, wave))
    keys = [(int(str(i)[-1]), s) for _, i, s in built.reorder_levels(INDEX).index]
    unserved = built[[k not in SERVED for k in keys]]
    assert len(unserved) == len(ROWS) - len(SERVED)
    assert unserved.isna().all().all()


@pytest.mark.parametrize('country,wave', list(WAVES), ids=str)
def test_an_unknown_occurrence_label_is_refused_through_the_wave(wave_build, country, wave):
    raw = _raw(country, wave)
    col = _source(_myvars(country, wave)['Experienced'])
    raw[col] = raw[col].replace({'Oui': 'Sim'})
    with pytest.raises(ShockMembershipError, match='unrecognised occurrence'):
        wave_build(country, wave, raw)


def _with_evidence(country, wave, kind, row):
    raw = _raw(country, wave)
    myvars = _myvars(country, wave)
    if kind == 'grid':
        empty = 'Non' if wave == '2021-22' else 0.0
        for name, entry in myvars.items():
            if name.startswith('Cope'):
                raw.loc[row, _source(entry)] = empty
    else:
        raw.loc[row, _source(myvars[kind])] = ('Diminué' if kind == '_fu_livestock'
                                               else 'vente de bétail')
    return raw


@pytest.mark.parametrize('country,wave,kind', [(c, w, k) for (c, w), ks in EVIDENCE.items()
                                               for k in ks], ids=str)
def test_an_unserved_follow_up_makes_a_row(wave_build, country, wave, kind):
    built, public = wave_build(country, wave, _with_evidence(country, wave, kind, NO_ROW))
    rows = _by_row(public)
    assert set(rows) == set(SERVED) | {(1, 'Incendie')}, sorted(rows)
    assert rows[1, 'Incendie']['Experienced'] == False  # noqa: E712  (No, followed up)
    assert not [c for c in (*built.columns, *public.columns) if str(c).startswith('_fu_')]
    others = rows[1, 'Incendie'].drop('Experienced')
    assert others.isna().all(), others[others.notna()]


@pytest.mark.parametrize('country,wave', [k for k, ks in EVIDENCE.items()
                                          if '_fu_livestock' in ks], ids=str)
def test_an_unanswered_row_with_only_an_unserved_follow_up_is_refused(wave_build, country, wave):
    raw = _with_evidence(country, wave, '_fu_livestock', UNANSWERED_ROW)
    with pytest.raises(ShockMembershipError, match='every column would be NA'):
        wave_build(country, wave, raw)


@pytest.mark.parametrize('country,wave', [k for k in WAVES if k[1] == '2021-22'], ids=str)
def test_a_blank_write_in_is_not_an_answer(wave_build, country, wave):
    raw = _raw(country, wave)
    raw[_source(_myvars(country, wave)['_fu_coping_other'])] = [
        '  ' if k == NO_ROW else '' for k in range(len(ROWS))]
    _, public = wave_build(country, wave, raw)
    assert set(_by_row(public)) == set(SERVED)


@pytest.mark.parametrize('country,wave', sorted(SPLIT), ids=str)
def test_vague_2_cheptel_alone_is_refused_not_dropped(wave_build, country, wave):
    """Vague 2's s14q04d (the cheptel) is not read as evidence: the layout guard
    refuses a vague-2 row carrying it without s14q04f, so it is never a row's
    only follow-up."""
    raw = _raw(country, wave)
    myvars = _myvars(country, wave)
    followed = np.array([f for *_, f in ROWS])
    raw[_source(myvars['vague'])] = 2
    raw[_source(myvars['PurchasesVague2'])] = np.where(followed, 'Diminué', None)
    raw.loc[NO_ROW, _source(myvars['AffectedFoodStock'])] = 'Diminué'
    with pytest.raises(Exception, match='1 blank in vague 2') as refused:
        wave_build(country, wave, raw)
    assert type(refused.value).__name__ == 'ShockLayoutError'


# --------------------------------------------------------------- the released files

#: Served rows per wave, and the rows the all-null drop deleted before (the
#: reported shocks with no follow-up), measured on the releases 2026-12-18.
COUNTS = {('Togo', '2018'): (7230, 0), ('Togo', '2021-22'): (7229, 4563),
          ('Benin', '2018-19'): (12305, 0), ('Benin', '2021-22'): (10982, 6226),
          ('Guinea-Bissau', '2018-19'): (11622, 2135),
          ('Guinea-Bissau', '2021-22'): (10842, 6425),
          ('Senegal', '2018-19'): (7172, 1041), ('Senegal', '2021-22'): (8717, 4535)}
#: 2021-22: the recorded years outside 1000..2022, and those before 2018 (kept).
YEARS = {('Togo', '2021-22'): (12, 29), ('Benin', '2021-22'): (0, 0),
         ('Guinea-Bissau', '2021-22'): (14, 84), ('Senegal', '2021-22'): (0, 75)}
#: (file, shock, occurrence, rank or None, follow-up regex), read without
#: importing anything from countries/.
SOURCE = {
    ('Togo', '2018'): ('Data1/s14_me_tgo2018.dta', 's14q01', 's14q02', 's14q03',
                       r's14q04[a-f]|s14q05__\d+'),
    ('Togo', '2021-22'): ('Data/s14b_me_tgo2021.dta', 's14bq01', 's14bq02', None,
                          r's14bq04[a-f]|s14bq05__\d+|s14bq05_autre'),
    ('Benin', '2018-19'): ('Data/s14_me_ben2018.dta', 's14q01', 's14q02', 's14q03',
                           r's14q04[a-f]|s14q05__\d+'),
    ('Benin', '2021-22'): ('Data/s14b_me_ben2021.dta', 's14bq01', 's14bq02', None,
                           r's14bq04[a-f]|s14bq05__\d+|s14bq05_autre'),
    ('Guinea-Bissau', '2018-19'): ('Data/s14_me_gnb2018.dta', 's14q01', 's14q02', 's14q03',
                                   r's14q04[a-f]|s14q05__\d+'),
    ('Guinea-Bissau', '2021-22'): ('Data/s14b_me_gnb2021.dta', 's14bq01', 's14bq02', None,
                                   r's14bq04[a-f]|s14bq05__\d+|s14bq05_autre'),
    ('Senegal', '2018-19'): ('Data/s14_me_sen2018.dta', 's14q01', 's14q02', 's14q03',
                             r's14q04[a-f]|s14q05__\d+'),
    ('Senegal', '2021-22'): ('Data/s14b_me_sen2021.dta', 's14bq01', 's14bq02', None,
                             r's14bq04[a-f]|s14bq05__\d+|s14bq05_autre'),
}
RANK_ORACLE = {'le plus sévère': 1, 'deuxième': 2, 'le moins sévère des trois': 3}


def _answered(frame):
    """Rows holding any recorded answer: not NA, and not a blank string."""
    return frame.astype(object).map(
        lambda v: bool(v.strip()) if isinstance(v, str) else not pd.isna(v)).any(axis=1)


def _oracle(country, wave):
    from lsms_library.local_tools import get_dataframe
    file, shock, occ, rank, follow = SOURCE[country, wave]
    raw = get_dataframe(str(ROOT / country / wave / file))
    lower = lambda s: s.astype(object).where(s.notna(), None).map(  # noqa: E731
        lambda v: None if v is None else str(v).strip().lower())
    yes = lower(raw[occ]).eq('oui')
    payload = _answered(raw.filter(regex=f'^({follow})$'))
    out = pd.DataFrame({'Shock': raw[shock].astype(object).map(
        lambda v: None if pd.isna(v) else str(v).strip()), 'Experienced': yes})
    if rank:
        out['Rank'] = lower(raw[rank]).map(RANK_ORACLE)
        timing = [rank]
    else:
        months = MONTHS_PT if country == 'Guinea-Bissau' else MONTHS_FR
        out['Month'] = lower(raw['s14bq03a']).map({m.lower(): k for k, m in enumerate(months, 1)})
        year = pd.to_numeric(raw['s14bq03b'], errors='coerce')
        out['Year'] = year.where(year.between(1000, 2022) & year.eq(year.round()))
        timing = ['s14bq03a', 's14bq03b']
    served = yes | payload | _answered(raw[timing])
    return out[served], int((served & ~payload).sum()), int((served & ~yes).sum())


def _multiset(frame):
    frame = frame.astype(object).where(frame.notna(), None)
    return collections.Counter(frame.itertuples(index=False, name=None))


@pytest.mark.requires_s3
@pytest.mark.parametrize('country,wave', list(COUNTS), ids=str)
def test_served_rows_are_the_reported_shocks_of_the_release(country, wave):
    import warnings
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = ll.Country(country).shocks(waves=[wave]).reset_index()
    expected, added, followed_not_yes = _oracle(country, wave)
    assert (len(served), added) == COUNTS[country, wave]
    # No row of these releases answered No, or left unanswered, carries any
    # follow-up, served or not; so every served row is a Yes.
    assert followed_not_yes == 0
    assert served['Experienced'].eq(True).all()
    cols = ['Shock', 'Experienced', *[c for c in ('Rank', 'Year', 'Month') if c in expected]]
    assert _multiset(served[cols]) == _multiset(expected[cols])
    unasked = [c for c in ('Rank', 'Year', 'Month') if c not in expected]
    assert served[unasked].isna().all().all()
    if wave == '2021-22':
        out_of_range, early = YEARS[country, wave]
        assert int(served['Year'].lt(2018).sum()) == early
        reports = {r['column']: r for r in datetime_parse.datetime_reports(country, 'shocks')
                   if r['wave'] == wave}
        assert set(reports) == {'Year', 'Month'}
        assert reports['Year']['out_of_range'] == out_of_range
        assert reports['Year']['outside_window'] == early
        assert reports['Month']['out_of_range'] == reports['Month']['outside_window'] == 0
        for col, report in reports.items():
            assert report['parsed'] == served[col].notna().sum()
