"""GH #1917: Niger, Burkina Faso and Mali ``shocks`` rows are the shocks the household reported.

Every wave asks an occurrence question of each listed shock, then follow-ups of
some of the shocks reported: the three most severe (effects, coping) in the
ECVMA / EMC / EACI waves and EHCVM 2018-19, and in EHCVM 2021-22 the date of
every reported shock with effects and coping only within twelve months.  The
YAML read only the follow-ups, so ``_finalize_result``'s all-null drop deleted
every reported shock that carried none: 3,243 rows in Niger, 4,584 in Burkina
Faso, 5,072 in Mali (GH #1556 / #1917 audits).

The rule (ruling 2026-12-10, A2 (a) and A3; ``{C}/_/{c}_shocks.py``): a row is
served when the occurrence answer is Yes, or when any follow-up asked only of
experienced shocks is recorded (rank, date, effects, coping), whatever the
answer says, and whether or not the table serves it (ruling 2026-12-11, item
4): the EHCVM cheptel and "Autre stratégie" write-in, read as ``_fu_*``
evidence; a coping grid answered with nothing chosen; a recorded "not ranked"
or "Ne sait pas".  ``Experienced`` is the answer as recorded; ``Rank`` the severity
rank where asked; ``Year`` / ``Month`` the reported calendar year and month of
the shock where asked (2021-22).  No day, no imputation.

The real YAML waves run here through ``Wave.grab_data`` on invented frames, then
the real ``Country._finalize_result``; the ``requires_s3`` tests read the
released files with an oracle that imports nothing from ``countries/``.
"""
from __future__ import annotations

import collections
import pickle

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
NEW = ['Experienced', 'Rank', 'Year', 'Month']
RULES = {'Niger': ROOT / 'Niger' / '_' / 'niger_shocks.py',
         'Burkina_Faso': ROOT / 'Burkina_Faso' / '_' / 'burkina_faso_shocks.py',
         'Mali': ROOT / 'Mali' / '_' / 'mali_shocks.py'}

MONTHS_FR = ['janvier', 'février', 'mars', 'avril', 'mai', 'juin', 'juillet', 'août',
             'septembre', 'octobre', 'novembre', 'décembre']

# (country, wave): (Yes, No) labels, then either the rank labels (1, 2, 3, a
# recorded "not ranked" or None) or the kind of date the wave asks.
WAVES = {
    ('Niger', '2011-12'): (('Yes', 'No'), ('le plus sévère', 'le sévère',
                                          'le moins sévère des trois', 'pas parmi les trois')),
    ('Niger', '2014-15'): (('Oui', 'Non'), ('Le plus sévère', 'Le sévère',
                                           'Le moins sévère des trois', 'Pas parmi les trois')),
    ('Niger', '2018-19'): (('Oui', 'Non'), ('Le plus sévère', 'Deuxième',
                                           'Le moins sévère des trois', None)),
    ('Niger', '2021-22'): (('Oui', 'Non'), 'date-string'),
    ('Burkina_Faso', '2014'): (('Oui', 'Non'), ('Le plus sévère', 'Deuxième', 'Troisième', None)),
    ('Burkina_Faso', '2018-19'): (('Oui', 'Non'), ('Le plus sévère', 'Deuxième',
                                                  'Le moins sévère des trois', None)),
    ('Burkina_Faso', '2021-22'): (('Oui', 'Non'), 'month-year-capitalised'),
    ('Mali', '2014-15'): (('Oui', 'Non'), ('Le plus sévère', 'Le sévère',
                                          'Le moins sévère des trois', 'Non classé')),
    ('Mali', '2017-18'): (('Oui', 'Non'), ('Le plus sévère', 'Le deuxième',
                                          'Le moins sévère des trois', 'Non concerné')),
    ('Mali', '2018-19'): (('Oui', 'Non'), ('Le plus sévère', 'Deuxième',
                                          'Le moins sévère des trois', None)),
    ('Mali', '2021-22'): (('Oui', 'Non'), 'month-year'),
}

# Rows: (household, shock, answer, timing, followed up).  timing is a rank 1-3,
# 'not' (a recorded "not ranked", or a date the respondent could not give), or
# None.  'a/Inondation' is the row the drop used to delete; 'b/Vol' is answered
# No yet ranked and followed up; 'c/Sécheresse' is unanswered yet ranked or dated.
ROWS = [(1, 'Sécheresse', 'yes', 1, True),
        (1, 'Inondation', 'yes', None, False),
        (1, 'Incendie', 'no', None, False),
        (2, 'Vol', 'no', 2, True),
        (2, 'Maladie', None, None, False),
        (3, 'Sécheresse', None, 3, False),
        (3, 'Inondation', 'yes', 'not', False),
        (4, 'Vol', 'no', 'not', False)]
SERVED = {(1, 'Sécheresse'): True, (1, 'Inondation'): True, (2, 'Vol'): False,
          (3, 'Sécheresse'): pd.NA, (3, 'Inondation'): True}


def _not_is_recorded(country, wave):
    """Whether the wave records 'not' (a "not ranked" or "Ne sait pas" answer)."""
    timing = WAVES[country, wave][1]
    if isinstance(timing, tuple):
        return timing[3] is not None
    return timing == 'month-year-capitalised'


def _served(country, wave):
    """SERVED, plus 'd/Vol' (answered No, then "not ranked" or "Ne sait pas")
    where the wave records that answer: it is a follow-up (ruling 2026-12-11,
    item 4)."""
    served = dict(SERVED)
    if _not_is_recorded(country, wave):
        served[4, 'Vol'] = False
    return served
#: The date each timing stands for in the 2021-22 waves: (year, month).
DATES = {1: (2021, 8), 2: (2020, 1), 3: (2019, 12)}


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


def _raw(country, wave):
    """An invented source frame carrying every column the wave's YAML reads."""
    block = load_yaml(ROOT / country / wave / '_' / 'data_info.yml')['shocks']
    (yes, no), timing = WAVES[country, wave]
    idx = block['idxvars']['i']
    idx = idx if isinstance(idx, list) else [idx]
    myvars = block['myvars']
    columns = {_source(v) for v in myvars.values()}
    df = pd.DataFrame({c: pd.Series([None] * len(ROWS), dtype=object) for c in columns})
    for k, col in enumerate(idx):
        # The cluster is 7; every later component (menage, EXTENSION) is the
        # household serial, so the formatted id ends with it in every wave.
        df[col] = [7 if k == 0 and len(idx) > 1 else hh for hh, *_ in ROWS]
    df[block['idxvars']['Shock']] = [s for _, s, *_ in ROWS]
    answers = {'yes': yes, 'no': no, None: None}
    df[_source(myvars['Experienced'])] = [answers[a] for _, _, a, *_ in ROWS]
    if isinstance(timing, tuple):
        df[_source(myvars['Rank'])] = [None if t is None else timing[3] if t == 'not' else timing[t - 1]
                                       for *_, t, _ in ROWS]
    elif timing == 'date-string':
        df[_source(myvars['ShockDate'])] = [f'{DATES[t][0]}-{DATES[t][1]:02d}-15' if t in DATES else ''
                                            for *_, t, _ in ROWS]
    else:
        names = [m.capitalize() if timing == 'month-year-capitalised' else m for m in MONTHS_FR]
        dk = ('Ne sait pas', 9999.0) if timing == 'month-year-capitalised' else (None, None)
        df[_source(myvars['Month'])] = [names[DATES[t][1] - 1] if t in DATES else dk[0] if t == 'not' else None
                                        for *_, t, _ in ROWS]
        df[_source(myvars['Year'])] = [float(DATES[t][0]) if t in DATES else dk[1] if t == 'not' else np.nan
                                       for *_, t, _ in ROWS]
    followed = np.array([f for *_, f in ROWS])
    for name, entry in myvars.items():
        col = _source(entry)
        if name.startswith('Affected') or name == 'StockVague2':
            df[col] = np.where(followed, _true_key(entry), None)
        elif name.startswith('HowCoped'):
            df[col] = np.where(followed, 'Utilisation de son épargne', None)
        elif name.startswith('Cope'):
            numeric = wave == '2018-19' or country == 'Burkina_Faso'
            chosen = (1.0 if numeric else 'Première stratégie') if name == 'Cope1' else (0.0 if numeric else 'Non')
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
        spec = load_yaml(ROOT / country / wave / '_' / 'data_info.yml')['shocks']['file']
        # A wave read from two components (Burkina 2021-22's panel and cross-section,
        # GH #1276) gets the invented rows through its first file and none through the rest.
        files = [f if isinstance(f, str) else next(iter(f)) for f in
                 (spec if isinstance(spec, list) else [spec])]

        def read(fn, **kwargs):
            fn = str(fn)
            if fn.endswith(files[0]):
                return raw.copy()
            if any(fn.endswith(f) for f in files[1:]):
                return raw.iloc[:0].copy()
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


@pytest.mark.parametrize('country,wave', list(WAVES), ids=lambda x: str(x))
def test_every_reported_shock_is_a_row(wave_build, country, wave):
    built, public = wave_build(country, wave, _raw(country, wave))
    rows = _by_row(public)
    served = _served(country, wave)
    assert set(rows) == set(served), sorted(rows)
    assert public.index.is_unique
    for key, answer in served.items():
        got = rows[key]['Experienced']
        assert (pd.isna(got) if answer is pd.NA else got == answer), (key, got)
    assert public['Experienced'].dtype == 'boolean'
    for col in ('Rank', 'Year', 'Month'):
        assert public[col].dtype == 'Int64', col
    assert not [c for c in public.columns if c.startswith(('Cope', '_fu_')) or c == 'ShockDate']
    assert not [c for c in built.columns if c.startswith('_fu_')]

    # The followed-up rows keep their effects; the others carry none.
    followed = {(1, 'Sécheresse'), (2, 'Vol')}
    for key, row in rows.items():
        effects = row[[c for c in public.columns if c.startswith('Affected')]]
        assert effects.notna().any() == (key in followed), key
        if key in followed:
            assert effects.dropna().all(), key

    timing = WAVES[country, wave][1]
    if isinstance(timing, tuple):
        assert public[['Year', 'Month']].isna().all().all()
        assert [rows[k]['Rank'] for k in [(1, 'Sécheresse'), (2, 'Vol'), (3, 'Sécheresse')]] == [1, 2, 3]
        assert pd.isna(rows[1, 'Inondation']['Rank']) and pd.isna(rows[3, 'Inondation']['Rank'])
    else:
        assert public['Rank'].isna().all()
        for key, t in [((1, 'Sécheresse'), 1), ((2, 'Vol'), 2), ((3, 'Sécheresse'), 3)]:
            assert (rows[key]['Year'], rows[key]['Month']) == DATES[t], key
        for key in [(1, 'Inondation'), (3, 'Inondation')]:
            assert pd.isna(rows[key]['Year']) and pd.isna(rows[key]['Month']), key


@pytest.mark.parametrize('country,wave', list(WAVES), ids=lambda x: str(x))
def test_unserved_rows_carry_nothing_new(wave_build, country, wave):
    """The rule leaves its columns NA on a row it does not serve, so the all-null
    drop removes exactly the rows it removed before (GH #1917: only new rows)."""
    built, _ = wave_build(country, wave, _raw(country, wave))
    served = _served(country, wave)
    keys = [(int(str(i)[-1]), s) for _, i, s in built.reorder_levels(INDEX).index]
    unserved = built[[k not in served for k in keys]]
    assert len(unserved) == len(ROWS) - len(served)
    assert unserved.isna().all().all()


@pytest.mark.parametrize('country,wave', [('Mali', '2014-15'), ('Niger', '2021-22'),
                                          ('Burkina_Faso', '2018-19')], ids=str)
def test_an_unknown_occurrence_label_is_refused_through_the_wave(wave_build, country, wave):
    raw = _raw(country, wave)
    block = load_yaml(ROOT / country / wave / '_' / 'data_info.yml')['shocks']['myvars']
    raw[_source(block['Experienced'])] = raw[_source(block['Experienced'])].replace({'Oui': 'Peut-être'})
    with pytest.raises(ShockMembershipError, match='unrecognised occurrence') as refused:
        wave_build(country, wave, raw)
    restored = pickle.loads(pickle.dumps(refused.value))
    assert type(restored) is ShockMembershipError and restored.args == refused.value.args


# --------------------------------------------------------------- unserved follow-ups

#: Answers to follow-ups the table does not serve (ruling 2026-12-11, item 4),
#: by the myvar a wave block reads them into; 'grid' is a coping grid answered
#: with nothing chosen (0 in 2018-19 and Burkina 2021-22, "Non" in Niger and
#: Mali 2021-22, as the releases record it).
EVIDENCE = {
    ('Niger', '2018-19'): ('_fu_livestock', 'grid'),
    ('Niger', '2021-22'): ('_fu_livestock', '_fu_coping_other', 'grid'),
    ('Burkina_Faso', '2018-19'): ('grid',),
    ('Burkina_Faso', '2021-22'): ('_fu_livestock', '_fu_coping_other', 'grid'),
    ('Mali', '2018-19'): ('grid',),
    ('Mali', '2021-22'): ('_fu_livestock', '_fu_coping_other', 'grid'),
}
#: The ROWS position of 'a/Incendie' (answered No, nothing else) and of
#: 'b/Maladie' (unanswered, nothing else).
NO_ROW, UNANSWERED_ROW = 2, 4


def _with_evidence(country, wave, kind, row):
    raw = _raw(country, wave)
    myvars = load_yaml(ROOT / country / wave / '_' / 'data_info.yml')['shocks']['myvars']
    if kind == 'grid':
        empty = 'Non' if wave == '2021-22' and country != 'Burkina_Faso' else 0.0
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
    assert set(rows) == set(_served(country, wave)) | {(1, 'Incendie')}, sorted(rows)
    assert rows[1, 'Incendie']['Experienced'] == False  # noqa: E712  (No, followed up)
    assert not [c for c in (*built.columns, *public.columns) if str(c).startswith('_fu_')]
    others = rows[1, 'Incendie'].drop('Experienced')
    assert others.isna().all(), others[others.notna()]


@pytest.mark.parametrize('country', ['Niger', 'Burkina_Faso', 'Mali'])
def test_a_blank_write_in_is_not_an_answer(wave_build, country):
    """The 2021-22 releases hold '' in s14bq05_autre on every row with no write-in."""
    raw = _raw(country, '2021-22')
    myvars = load_yaml(ROOT / country / '2021-22' / '_' / 'data_info.yml')['shocks']['myvars']
    raw[_source(myvars['_fu_coping_other'])] = ['  ' if k == NO_ROW else '' for k in range(len(ROWS))]
    _, public = wave_build(country, '2021-22', raw)
    assert set(_by_row(public)) == set(_served(country, '2021-22'))


@pytest.mark.parametrize('country,wave', [('Niger', '2018-19'), ('Mali', '2021-22')], ids=str)
def test_an_unanswered_row_with_only_an_unserved_follow_up_is_refused(wave_build, country, wave):
    """Served, it would be NA in every column, and the all-null drop would delete it."""
    raw = _with_evidence(country, wave, '_fu_livestock', UNANSWERED_ROW)
    with pytest.raises(ShockMembershipError, match='every column would be NA') as refused:
        wave_build(country, wave, raw)
    assert type(refused.value) is ShockMembershipError


@pytest.mark.parametrize('country,wave', [('Niger', '2011-12'), ('Burkina_Faso', '2014'),
                                          ('Mali', '2014-15')])
def test_blank_coping_alone_does_not_survive_finalization(wave_build, country, wave):
    raw = _raw(country, wave)
    myvars = load_yaml(ROOT / country / wave / '_' / 'data_info.yml')['shocks']['myvars']
    raw.loc[NO_ROW, _source(myvars['HowCoped0'])] = ' \t'
    raw.loc[UNANSWERED_ROW, _source(myvars['HowCoped1'])] = ''
    _, public = wave_build(country, wave, raw)
    assert set(_by_row(public)) == set(_served(country, wave))


@pytest.mark.parametrize('country', ['Burkina_Faso', 'Mali'])
def test_vague_2_cheptel_alone_is_refused_not_dropped(wave_build, country):
    """2018-19 vague 2's s14q04d (the cheptel) is not served and not read as
    evidence: the layout guard refuses a vague-2 row carrying it without
    s14q04f, so it is never a row's only follow-up."""
    raw = _raw(country, '2018-19')
    myvars = load_yaml(ROOT / country / '2018-19' / '_' / 'data_info.yml')['shocks']['myvars']
    followed = np.array([f for *_, f in ROWS])
    raw[_source(myvars['vague'])] = 2
    raw[_source(myvars['PurchasesVague2'])] = np.where(followed, 'Diminué', None)
    raw.loc[NO_ROW, _source(myvars['AffectedFoodStock'])] = 'Diminué'
    with pytest.raises(Exception, match='1 blank in vague 2') as refused:
        wave_build(country, '2018-19', raw)
    assert type(refused.value).__name__ == 'ShockLayoutError'


# --------------------------------------------------------------- the rule itself

@pytest.fixture(params=list(RULES))
def rule(request):
    path = RULES[request.param]
    return (load_callable(path, 'experienced_shocks'), load_callable(path, 'ShockMembershipError'),
            request.param)


def _frame(**cols):
    n = len(next(iter(cols.values())))
    index = pd.MultiIndex.from_tuples([('2021-22', f'h{k}', f's{k}') for k in range(n)], names=INDEX)
    return pd.DataFrame(cols, index=index)


def test_the_three_rules_are_one_rule():
    """Only the vocabulary block differs; the rule's body must not drift by country."""
    bodies = {c: p.read_text(encoding='utf-8').split('#: The code of a year or month', 1)[1]
              for c, p in RULES.items()}
    assert len(set(bodies.values())) == 1


def test_the_refusal_is_not_a_builtin_a_fallback_could_catch(rule):
    _, error, _ = rule
    assert error is ShockMembershipError
    assert not issubclass(error, (ValueError, KeyError, RuntimeError))


def test_new_columns_are_typed_and_na_off_the_served_rows(rule):
    fn, _, _ = rule
    out = fn(_frame(Experienced=['Oui', 'Non', None, 'Non'], Rank=[None, None, None, None],
                    AffectedIncome=[None, None, None, True]))
    assert out['Experienced'].tolist()[:3] == [True, pd.NA, pd.NA]
    assert out['Experienced'].iloc[3] == False  # noqa: E712  (No, but followed up)
    assert out['Experienced'].dtype == 'boolean'
    assert all(out[c].dtype == 'Int64' for c in ('Rank', 'Year', 'Month'))
    assert out.iloc[1:3].isna().all().all()


def test_a_missing_or_empty_occurrence_answer_is_refused(rule):
    fn, error, _ = rule
    with pytest.raises(error, match='Experienced'):
        fn(_frame(AffectedIncome=[True]))
    with pytest.raises(error, match='empty on every row'):
        fn(_frame(Experienced=[None, None], AffectedIncome=[True, None]))


def test_unknown_labels_are_refused(rule):
    fn, error, _ = rule
    with pytest.raises(error, match='occurrence'):
        fn(_frame(Experienced=['Oui', 'Peut-être']))
    with pytest.raises(error, match='rank'):
        fn(_frame(Experienced=['Oui'], Rank=['Le pire']))


def test_a_new_row_needs_a_complete_key_that_no_served_row_holds(rule):
    fn, error, _ = rule
    df = _frame(Experienced=['Oui', 'Oui'], AffectedIncome=[True, None])
    blank = df.copy()
    blank.index = pd.MultiIndex.from_tuples([('w', 'h0', 's0'), ('w', 'h1', '')], names=INDEX)
    with pytest.raises(error, match='complete'):
        fn(blank)
    clash = df.copy()
    clash.index = pd.MultiIndex.from_tuples([('w', 'h0', 's0'), ('w', 'h0', 's0')], names=INDEX)
    with pytest.raises(error, match='share a key'):
        fn(clash)


def test_dates(rule):
    fn, error, country = rule
    if country == 'Niger':
        out = fn(_frame(Experienced=['Oui', 'Oui', 'Non'], ShockDate=['2021-08-15', '', '']))
        assert (out['Year'].iloc[0], out['Month'].iloc[0]) == (2021, 8)
        assert out[['Year', 'Month']].iloc[1:].isna().all().all()
        assert 'ShockDate' not in out
        for bad in ('15/08/2021', '2021-8-01', '2021-xx-01', '2021-08'):
            with pytest.raises(error, match='shock date'):
                fn(_frame(Experienced=['Oui'], ShockDate=[bad]))
        return
    month = 'Août' if country == 'Burkina_Faso' else 'août'
    out = fn(_frame(Experienced=['Oui', 'Oui', 'Oui'], Month=[month, 3.0, None],
                    Year=[2021.0, 9999.0, 2019.0]))
    assert out['Month'].tolist() == [8, 3, pd.NA]
    assert out['Year'].tolist() == [2021, pd.NA, 2019]
    for bad in ('Brumaire', 'May', 'Dont know'):
        with pytest.raises(error, match='month'):
            fn(_frame(Experienced=['Oui'], Month=[bad], Year=[2021.0]))
    with pytest.raises(error, match='year'):
        fn(_frame(Experienced=['Oui'], Month=[1.0], Year=['unknown']))
    if country == 'Burkina_Faso':
        dk = fn(_frame(Experienced=['Oui'], Month=['Ne sait pas'], Year=[9999.0]))
        assert dk[['Year', 'Month']].isna().all().all() and bool(dk['Experienced'].iloc[0])
        # A "Ne sait pas" is still an answer to a question asked only of an
        # experienced shock (ruling 2026-12-11, item 4).
        dk = fn(_frame(Experienced=['Oui', 'Non'], Month=[None, 'Ne sait pas'], Year=[2021.0, 9999.0]))
        assert dk['Experienced'].tolist() == [True, False]
        assert dk[['Year', 'Month']].iloc[1].isna().all()


def test_impossible_dates_keep_the_other_component_and_count_each_reason(rule):
    fn, _, country = rule
    if country == 'Niger':
        src = dict(ShockDate=['2021-13-01', '2023-11-01', '1899-12-15', '2018-01-01',
                              '2022-00-01', '9999-05-01', '0000-01-01', '', '2100-13-01'])
    else:
        src = dict(Year=[2021, 2023, 1899, 2018, 2022, 9999, 21.5, None, 2100],
                   Month=[13, 11, 'décembre', 1, 0, 5, 1.0, None, '13'])
    with pytest.warns(ShockDateWarning) as notices:
        out = fn(_frame(Experienced=['Oui'] * 7 + ['Non', 'Non'], **src))
    assert len(notices) == 2
    assert out['Year'].tolist() == [2021, pd.NA, 1899, 2018, 2022, pd.NA, pd.NA, pd.NA, pd.NA]
    assert out['Month'].tolist() == [pd.NA, 11, 12, 1, pd.NA, 5, 1, pd.NA, pd.NA]
    assert out['Experienced'].tolist() == [True] * 7 + [pd.NA, False]
    reports = datetime_parse.datetime_reports(country, 'shocks')
    assert len(reports) == 2 and {r['wave'] for r in reports} == {'2021-22'}
    fields = ('n', 'parsed', 'missing', 'sentinel', 'out_of_range', 'outside_window', 'window_start')
    assert {r['column']: tuple(r[k] for k in fields) for r in reports} == {
        'Year': (9, 4, 1, 1, 3, 1, 2018), 'Month': (9, 5, 1, 0, 3, 0, None)}


def test_an_impossible_date_alone_cannot_be_silently_lost(rule):
    fn, error, country = rule
    src = (dict(ShockDate=['', '9999-13-01']) if country == 'Niger'
           else dict(Year=[None, 9999], Month=[None, 13]))
    with pytest.warns(ShockDateWarning, match='1 recorded month'):
        with pytest.raises(error, match='every column would be NA'):
            fn(_frame(Experienced=['Oui', None], **src))


def test_only_blanks_are_empty_and_fillers_are_evidence(rule):
    fn, error, _ = rule
    out = fn(_frame(Experienced=['Oui', 'Non', 'Non', 'Non', 'Non', ' ', 'Non'],
                    Rank=[' '] * 7,
                    HowCoped0=['', ' ', '99.0', 'Manquant', 'Dont know', None, 0],
                    AffectedIncome=[None] * 5 + [False, None]))
    assert out['Experienced'].tolist() == [True, pd.NA, False, False, False, pd.NA, False]
    assert out.iloc[1].isna().all()
    assert not out['AffectedIncome'].iloc[5]
    with pytest.raises(error, match='every column would be NA'):
        fn(_frame(Experienced=['Oui', None], HowCoped0=[None, ' '],
                  _fu_livestock=[None, 'Diminué']))


@pytest.mark.parametrize('country', RULES)
def test_date_warnings_replay_on_the_wave_and_country_reads(wave_build, country):
    wave = '2021-22'
    raw = _raw(country, wave)
    if country == 'Niger':
        raw.loc[NO_ROW, 's14bq03'] = '2021-13-01'
        raw.loc[0, 's14bq03'] = '2017-08-15'
    else:
        raw.loc[NO_ROW, 's14bq03a'] = '13'
        raw.loc[NO_ROW, 's14bq03b'] = 2021
        raw.loc[0, 's14bq03b'] = 2017
    with pytest.warns(ShockDateWarning) as cold:
        _, public = wave_build(country, wave, raw)
    row = _by_row(public)[1, 'Incendie']
    assert not row.Experienced and row.Year == 2021 and pd.isna(row.Month)
    assert _by_row(public)[1, 'Sécheresse'].Year == 2017
    messages = sorted(str(w.message) for w in cold if w.category is ShockDateWarning)
    assert len(messages) == 2
    # The country read also applies the crosswalk, and Niger's gives the invented 7-1 an id
    # of its own (GH #2425); ``wave_build`` finalizes one wave without it.
    public = local_tools.id_walk(public, Country(country).updated_ids).sort_index()
    # First reads the wave into a country cache, second reads that cache.
    for _ in range(2):
        datetime_parse._clear_datetime_reports()
        with pytest.warns(ShockDateWarning) as warm:
            served = Country(country, preload_panel_ids=False).shocks(waves=[wave])
        assert sorted(str(w.message) for w in warm if w.category is ShockDateWarning) == messages
        reports = datetime_parse.datetime_reports(country, 'shocks')
        assert len(reports) == 2 and all(r['from_cache'] for r in reports)
        pd.testing.assert_frame_equal(served.reorder_levels(INDEX).sort_index(), public, check_exact=True)


def test_not_ranked_is_rank_na_but_a_follow_up(rule):
    """A recorded "not ranked" answers a question asked only of experienced
    shocks (ruling 2026-12-11, item 4), so a No row carrying it is a row."""
    fn, error, country = rule
    if country == 'Burkina_Faso':
        pytest.skip('no Burkina Faso wave records a "not ranked" answer')
    label = {'Niger': 'Pas parmi les trois', 'Mali': 'Non classé'}[country]
    out = fn(_frame(Experienced=['Oui', 'Non', 'Non'], Rank=[label, label, None]))
    assert pd.isna(out['Rank']).all()
    assert out['Experienced'].tolist() == [True, False, pd.NA]  # the last is not served
    with pytest.raises(error, match='every column would be NA'):
        fn(_frame(Experienced=['Oui', None], Rank=[None, label]))


def test_unserved_follow_ups_are_evidence_and_dropped(rule):
    fn, error, _ = rule
    out = fn(_frame(Experienced=['Oui', 'Non', 'Non', 'Non'],
                    _fu_livestock=[None, 'Diminué', None, None],
                    _fu_coping_other=[None, None, '  ', 'vente de bétail']))
    assert out['Experienced'].tolist() == [True, False, pd.NA, False]
    assert not [c for c in out.columns if c.startswith('_fu_')]
    assert out.iloc[2].isna().all()
    with pytest.raises(error, match='every column would be NA'):
        fn(_frame(Experienced=['Oui', None], _fu_livestock=[None, 'Diminué']))


def test_the_grid_mark_is_true_or_na(rule):
    _, error, country = rule
    mark = load_callable(RULES[country], 'mark_coping_grid')
    out = mark(_frame(Experienced=['Oui', 'Non', 'Non', 'Oui'], Cope1=[1.0, 0.0, None, ' '],
                      Cope2=['Non', None, None, None], HowCoped0=[None] * 4))
    assert out['_fu_coping_grid'].dtype == 'boolean'
    assert out['_fu_coping_grid'].tolist() == [True, True, pd.NA, pd.NA]
    assert {'Cope1', 'Cope2'} <= set(out.columns)  # the hook still needs the grid
    with pytest.raises(error, match='coping grid'):
        mark(_frame(Experienced=['Oui']))


# --------------------------------------------------------------- the released files

#: Served rows per wave (GH #1917 native reconciliation, 2026-12-10), and the rows
#: the all-null drop deleted before (the reported shocks with no follow-up).
COUNTS = {('Niger', '2011-12'): (4362, 64), ('Niger', '2014-15'): (3781, 0),
          ('Niger', '2018-19'): (6551, 0), ('Niger', '2021-22'): (6055, 3179),
          ('Burkina_Faso', '2014'): (11680, 84), ('Burkina_Faso', '2018-19'): (10040, 1274),
          # Both components of the round since R34 (GH #1276, 2026-12-11): the panel's
          # (7701, 3226) plus the cross-section's (16310, 7043).
          ('Burkina_Faso', '2021-22'): (24011, 10269),
          ('Mali', '2014-15'): (6237, 400), ('Mali', '2017-18'): (7012, 796),
          ('Mali', '2018-19'): (9837, 0), ('Mali', '2021-22'): (8760, 3876)}
#: Source variables, read here without importing anything from countries/.
SOURCE = {
    ('Niger', '2011-12'): ('NER_2011_ECVMA_v01_M_Stata8/ecvmachoc_p1_en.dta', 'ms11q01', 'ms11q02', 'ms11q03', r'ms11q0[45][a-e]'),
    ('Niger', '2014-15'): ('NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_MS10P1.dta', 'MS10Q01', 'MS10Q02', 'MS10Q03', r'MS10Q0[45][A-E]'),
    ('Niger', '2018-19'): ('s14_me_ner2018.dta', 's14q01', 's14q02', 's14q03', r's14q04[a-f]|s14q05__\d+'),
    ('Niger', '2021-22'): ('s14b_me_ner2021.dta', 's14bq01', 's14bq02', None,
                         r's14bq04[a-f]|s14bq05__\d+|s14bq05_autre'),
    ('Burkina_Faso', '2014'): ('emc2014_p3_chocs_27022015.dta', 'CS0', 'CS1', 'CS2', r'CS[34][A-E]'),
    ('Burkina_Faso', '2018-19'): ('s14_me_bfa2018.dta', 's14q01', 's14q02', 's14q03', r's14q04[a-f]|s14q05__\d+'),
    ('Burkina_Faso', '2021-22'): (('Panel/s14b_me_bfa2021.dta', 'Cross_Section/s14b_me_bfa2021.dta'),
                                 's14bq01', 's14bq02', None,
                         r's14bq04[a-f]|s14bq05__\d+|s14bq05_autre'),
    ('Mali', '2014-15'): ('EACICHOC_p2.dta', 's11q01', 's11q02', 's11q03', r's11q0[45][a-e]'),
    ('Mali', '2017-18'): ('eaci17_s05p2.dta', 'choc', 's5q02', 's5q03', r's5q0[45][a-e]'),
    ('Mali', '2018-19'): ('s14_me_mli2018.dta', 's14q01', 's14q02', 's14q03', r's14q04[a-f]|s14q05__\d+'),
    ('Mali', '2021-22'): ('s14b_me_mli2021.dta', 's14bq01', 's14bq02', None,
                         r's14bq04[a-f]|s14bq05__\d+|s14bq05_autre'),
}
RANK_ORACLE = {'le plus sévère': 1, 'le sévère': 2, 'deuxième': 2, 'le deuxième': 2,
               'troisième': 3, 'le moins sévère des trois': 3}


def _answered(frame):
    """Rows holding any recorded answer: not NA, and not a blank string."""
    return frame.astype(object).map(
        lambda v: bool(v.strip()) if isinstance(v, str) else not pd.isna(v)).any(axis=1)


def _oracle(country, wave):
    """The served rows, the rows added by GH #1917, and the rows answered No or
    left unanswered that carry any follow-up, served or not (ruling
    2026-12-11, item 4: every follow-up column of the module, the timing
    answers as recorded)."""
    from lsms_library.local_tools import get_dataframe
    file, shock, occ, rank, follow = SOURCE[country, wave]
    files = file if isinstance(file, tuple) else (file,)
    raw = pd.concat([get_dataframe(str(ROOT / country / wave / 'Data' / f)) for f in files],
                    ignore_index=True)
    lower = lambda s: s.astype(object).where(s.notna(), None).map(  # noqa: E731
        lambda v: None if v is None else str(v).strip().lower())
    yes = lower(raw[occ]).isin(['oui', 'yes'])
    payload = _answered(raw.filter(regex=f'^({follow})$'))
    shocks = raw[shock].astype(object).map(lambda v: None if pd.isna(v) else str(v).strip())
    out = pd.DataFrame({'Shock': shocks, 'Experienced': yes})
    if rank:
        out['Rank'] = lower(raw[rank]).map(RANK_ORACLE)
    elif country == 'Niger':
        date = raw['s14bq03'].astype(object).fillna('').astype(str).str.strip()
        out['Year'] = pd.to_numeric(date.str[:4], errors='coerce')
        out['Month'] = pd.to_numeric(date.str[5:7], errors='coerce')
    else:
        month = lower(raw['s14bq03a']).map({m: k + 1 for k, m in enumerate(MONTHS_FR)})
        out['Month'] = month
        out['Year'] = pd.to_numeric(raw['s14bq03b'], errors='coerce').where(lambda y: y != 9999)
    timing = [rank] if rank else ['s14bq03'] if country == 'Niger' else ['s14bq03a', 's14bq03b']
    timed = _answered(raw[timing])
    served = yes | payload | timed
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
    # No row in these releases answered No, or left unanswered, carries any
    # follow-up, served or not (ruling 2026-12-11, item 4 moves no row).
    assert followed_not_yes == 0
    assert len(expected) == len(served)
    # No row in these releases is answered No (or left unanswered) yet followed up.
    assert served['Experienced'].eq(True).all()
    cols = ['Shock', 'Experienced', *[c for c in ('Rank', 'Year', 'Month') if c in expected]]
    assert _multiset(served[cols]) == _multiset(expected[cols])
    unasked = [c for c in ('Rank', 'Year', 'Month') if c not in expected]
    assert served[unasked].isna().all().all()
    if wave == '2021-22':
        # 14B.02 spans three years. A 2021 interview can include 2018.
        reports = datetime_parse.datetime_reports(country, 'shocks')
        assert len(reports) == 2 and {r['wave'] for r in reports} == {wave}
        early = {'Niger': 38, 'Burkina_Faso': 0, 'Mali': 120}[country]
        assert int(served['Year'].lt(2018).sum()) == early
        for report in reports:
            col = report['column']
            assert report['parsed'] == served[col].notna().sum()
            assert report['out_of_range'] == 0
            assert report['outside_window'] == (early if col == 'Year' else 0)
            # Both Burkina components, including R34's 6277 cross-section.
            codes = {'Year': 20 + 54, 'Month': 617 + 1422}
            assert report['sentinel'] == (codes[col] if country == 'Burkina_Faso' else 0)
