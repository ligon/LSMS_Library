"""GH #1958 / #1731: Cote d'Ivoire ``shocks`` under GH #1917's occurrence rule.

2018-19 serves every shock the household reported (occurrence Yes), ranked
and followed up or not, with ``Experienced`` and ``Rank``.  2021-22's keys are
damaged (``CotedIvoire/_/CONTENTS.org``, "=shocks=: this file's keys are
damaged"); its hook settles them as ruled on 2026-12-20 (key-less rows dropped,
a repeated block's rows off the cover's ``vague`` dropped, a key still repeated
kept on its most complete served row; three registered deletions), then serves
every reported shock under the rule, with ``Experienced``, ``Year`` and
``Month``.  2021-22's option 25 is placed by ``ehcvm.derive_coping_autre_rank``
and keyed ``CotedIvoire::shocks::code25-rank-inferred`` where it sits beside a
ranked strategy (GH #1731).

The rule module is ``CotedIvoire/_/cotedivoire_shocks.py``; below the
vocabulary it is Niger's byte for byte, so the rule-level tests of
``tests/test_gh1917_ehcvm_shocks_occurrence.py`` cover its body.  The wave
tests run the real YAML through ``Wave.grab_data`` on invented frames and
then the real ``Country._finalize_result``; the ``requires_s3`` tests read
the released files with an oracle that imports nothing from ``countries/``.
"""
from __future__ import annotations

import collections
import importlib.util
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, datetime_parse, local_tools
from lsms_library._formatting_leaf import load_callable
from lsms_library.ehcvm import coping_autre_rank_key
from lsms_library.paths import countries_root, data_root
from lsms_library.shock_events import ShockMembershipError
from lsms_library.yaml_utils import load_yaml

COUNTRY = 'CotedIvoire'
ROOT = countries_root()
INDEX = ['t', 'i', 'Shock']
RULE = ROOT / COUNTRY / '_' / 'cotedivoire_shocks.py'
NIGER_RULE = ROOT / 'Niger' / '_' / 'niger_shocks.py'
MARKER = '#: The code of a year or month'
RANKS = ('Le plus sévère', 'Deuxième', 'Le moins sévère des trois')
FIRST, SECOND, THIRD = 'Première stratégie', 'Deuxième strategie', 'Troisième stratégie'

# Rows: (household, shock, answer, timing, followed up).  timing is a rank 1-3
# (2018-19) or the date DATES names (2021-22), or None.  'a/Inondation' is the
# reported, unfollowed shock; 'b/Vol' is answered No yet ranked and followed
# up; 'c/Sécheresse' is unanswered yet ranked or dated.
ROWS = [(1, 'Sécheresse', 'yes', 1, True),
        (1, 'Inondation', 'yes', None, False),
        (1, 'Incendie', 'no', None, False),
        (2, 'Vol', 'no', 2, True),
        (2, 'Maladie', None, None, False),
        (3, 'Sécheresse', None, 3, False),
        (3, 'Inondation', 'yes', None, False)]
#: 2018-19: every reported shock, and every followed-up or ranked one.
SERVED_2018 = {(1, 'Sécheresse'): True, (1, 'Inondation'): True, (2, 'Vol'): False,
               (3, 'Sécheresse'): pd.NA, (3, 'Inondation'): True}
#: 2021-22: the same rows as 2018-19, the date standing in for the rank (ruled 2026-12-20).
SERVED_2021 = SERVED_2018
DATES = {1: (2021, 8), 2: (2020, 1), 3: (2019, 12)}
GRAPPE = 9876


@pytest.fixture(autouse=True)
def isolated_date_reports():
    datetime_parse._clear_datetime_reports()
    yield
    datetime_parse._clear_datetime_reports()


def _source(entry):
    return entry if isinstance(entry, str) else entry[0]


def _true_key(entry):
    return next(k for k, v in entry[1]['mapping'].items() if v is True and isinstance(k, str))


def _block(wave):
    return load_yaml(ROOT / COUNTRY / wave / '_' / 'data_info.yml')['shocks']


def _raw(wave):
    """An invented source frame carrying every column the wave's YAML reads."""
    block = _block(wave)
    myvars = block['myvars']
    columns = {_source(v) for v in myvars.values()}
    df = pd.DataFrame({c: pd.Series([None] * len(ROWS), dtype=object) for c in columns})
    grappe, menage = block['idxvars']['i']
    df[grappe] = GRAPPE
    df[menage] = [float(hh) for hh, *_ in ROWS]
    df[block['idxvars']['Shock']] = [s for _, s, *_ in ROWS]
    followed = np.array([f for *_, f in ROWS])
    if wave == '2021-22':
        answers = {'yes': 1.0, 'no': 0.0, None: np.nan}
        df[_source(myvars['ShockDate'])] = [
            f'{DATES[t][0]}-{DATES[t][1]:02d}-15' if t else '' for *_, t, _ in ROWS]
    else:
        answers = {'yes': 'Oui', 'no': 'Non', None: None}
        df[_source(myvars['Rank'])] = [RANKS[t - 1] if t else None for *_, t, _ in ROWS]
    df[_source(myvars['Experienced'])] = [answers[a] for _, _, a, *_ in ROWS]
    for name, entry in myvars.items():
        col = _source(entry)
        if name.startswith('Affected'):
            df[col] = np.where(followed, _true_key(entry), None)
        elif name.startswith('Cope'):
            numeric = wave != '2021-22'
            chosen = ((1.0 if numeric else FIRST) if name == 'Cope1'
                      else (0.0 if numeric else 'Non'))
            df[col] = np.where(followed, chosen, None)
    return df


@pytest.fixture
def wave_build(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()

    def build(wave, raw):
        name = Path(_block(wave)['file']).name

        def read(fn, **kwargs):
            if Path(str(fn)).name == name:
                return raw.copy()
            raise FileNotFoundError(fn)
        monkeypatch.setattr(local_tools, 'get_dataframe', read)
        c = Country(COUNTRY, preload_panel_ids=False)
        built = c[wave].grab_data('shocks')
        public = c._finalize_result(built.copy(), c.resources['Data Scheme']['shocks'], 'shocks')
        return built, public.reorder_levels(INDEX).sort_index()
    yield build
    data_root.cache_clear()


def _by_row(public):
    """{(household serial, shock): row} -- the invented serial is the id's last digit."""
    return {(int(str(i)[-1]), s): row for (_, i, s), row in public.iterrows()}


def _module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --------------------------------------------------------------- the rule

def test_the_rule_is_the_ehcvm_rule():
    body = NIGER_RULE.read_text(encoding='utf-8').split(MARKER, 1)[1]
    assert RULE.read_text(encoding='utf-8').split(MARKER, 1)[1] == body


def test_the_vocabulary_is_the_release_s():
    module = _module(RULE, 'gh1958_civ_shocks')
    assert module.COUNTRY == COUNTRY
    assert module.ShockMembershipError is ShockMembershipError
    assert module.OCCURRENCE == {'oui': True, 'non': False}
    assert module.RANK == {r.lower(): k for k, r in enumerate(RANKS, 1)}
    assert module.MONTH == {}


def test_2021_22_decodes_its_unlabelled_occurrence_answer():
    """s14bq02 carries no value labels; 1 is Oui (every followed-up row holds 1)."""
    entry = _block('2021-22')['myvars']['Experienced']
    assert _source(entry) == 's14bq02'
    assert entry[1]['mapping'] == {1: 'Oui', 0: 'Non'}


def test_the_scheme_declares_the_new_columns():
    shocks = load_yaml(ROOT / COUNTRY / '_' / 'data_scheme.yml')['Data Scheme']['shocks']
    assert shocks['Experienced'] == 'bool'
    for col in ('Rank', 'Year', 'Month'):
        assert shocks[col] == {'type': 'int', 'optional': True}, col


# --------------------------------------------------------------- 2018-19

def test_2018_19_every_reported_shock_is_a_row(wave_build):
    built, public = wave_build('2018-19', _raw('2018-19'))
    rows = _by_row(public)
    assert set(rows) == set(SERVED_2018), sorted(rows)
    assert public.index.is_unique
    for key, answer in SERVED_2018.items():
        got = rows[key]['Experienced']
        assert (pd.isna(got) if answer is pd.NA else got == answer), (key, got)
    assert public['Experienced'].dtype == 'boolean'
    for col in ('Rank', 'Year', 'Month'):
        assert public[col].dtype == 'Int64', col
    assert public[['Year', 'Month']].isna().all().all()
    assert [rows[k]['Rank'] for k in [(1, 'Sécheresse'), (2, 'Vol'), (3, 'Sécheresse')]] == [1, 2, 3]
    assert not [c for c in (*built.columns, *public.columns) if str(c).startswith(('Cope', '_fu_'))]


def test_2018_19_the_cheptel_alone_makes_a_row(wave_build):
    """s14q04d (the cheptel in both vagues, GH #1561) is evidence only."""
    raw = _raw('2018-19')
    raw.loc[2, _source(_block('2018-19')['myvars']['_fu_livestock'])] = 'Diminué'
    _, public = wave_build('2018-19', raw)
    rows = _by_row(public)
    assert set(rows) == set(SERVED_2018) | {(1, 'Incendie')}
    assert rows[1, 'Incendie']['Experienced'] == False  # noqa: E712
    assert rows[1, 'Incendie'].drop('Experienced').isna().all()


def test_2018_19_a_coping_grid_with_nothing_chosen_makes_a_row(wave_build):
    """A grid answered with nothing chosen is a follow-up: the hook marks it
    (``_mark_coping_grid``) before the grid becomes positions, as every sister wave
    does (the ``'grid'`` case of ``tests/test_gh1958_ehcvm_shocks_occurrence.py``)."""
    raw = _raw('2018-19')
    for name, entry in _block('2018-19')['myvars'].items():
        if name.startswith('Cope'):
            raw.loc[2, _source(entry)] = 0.0
    built, public = wave_build('2018-19', raw)
    rows = _by_row(public)
    assert set(rows) == set(SERVED_2018) | {(1, 'Incendie')}, sorted(rows)
    assert rows[1, 'Incendie']['Experienced'] == False  # noqa: E712
    others = rows[1, 'Incendie'].drop('Experienced')
    assert others.isna().all(), others[others.notna()]
    assert not [c for c in (*built.columns, *public.columns) if str(c).startswith(('Cope', '_fu_'))]


def test_2018_19_an_unknown_occurrence_label_is_refused(wave_build):
    raw = _raw('2018-19')
    raw['s14q02'] = raw['s14q02'].replace({'Oui': 'Sim'})
    with pytest.raises(ShockMembershipError, match='unrecognised occurrence'):
        wave_build('2018-19', raw)


# --------------------------------------------------------------- 2021-22

def test_2021_22_every_reported_shock_is_a_row(wave_build):
    """Ruled 2026-12-20: once the keys are settled the rule serves every reported shock."""
    _, public = wave_build('2021-22', _raw('2021-22'))
    rows = _by_row(public)
    assert set(rows) == set(SERVED_2021), sorted(rows)
    assert [rows[k]['Experienced'] for k in SERVED_2021] == list(SERVED_2021.values())
    assert public['Experienced'].dtype == 'boolean'
    assert (rows[1, 'Sécheresse']['Year'], rows[1, 'Sécheresse']['Month']) == DATES[1]
    assert (rows[2, 'Vol']['Year'], rows[2, 'Vol']['Month']) == DATES[2]
    assert (rows[3, 'Sécheresse']['Year'], rows[3, 'Sécheresse']['Month']) == DATES[3]
    # the reported, unfollowed shock carries only its answer
    assert public.loc[(slice(None), slice(None), 'Inondation'), 'AffectedIncome'].isna().all()
    assert public['Rank'].isna().all()


def _hook_frame(rows):
    """Followed-up rows of the 2021-22 hook's input (Cope grid of rank labels), one
    household each, so no key repeats and the cover is never read."""
    frame = pd.DataFrame([{**{f'Cope{n}': 'Non' for n in range(1, 27)}, **r} for r in rows])
    frame.index = pd.MultiIndex.from_arrays(
        [['2021-22'] * len(rows), [f'E2_{GRAPPE}{k:03d}' for k in range(len(rows))],
         ['Sécheresse'] * len(rows)], names=INDEX)
    return frame.assign(AffectedIncome=True, AffectedAssets=False, AffectedProduction=pd.NA,
                        AffectedConsumption=pd.NA, Experienced='Oui', _vague=1.0)


def test_2021_22_option_25_beside_a_ranked_strategy_carries_the_key():
    module = _module(ROOT / COUNTRY / '2021-22' / '_' / 'mapping.py', 'gh1731_civ_2021')
    rows = [{'Cope1': FIRST, 'Cope25': 'Oui'},     # beside: inferred, keyed
            {'Cope25': 'Oui'},                     # alone: not in doubt, no key
            {'Cope1': SECOND, 'Cope25': 'Oui'},    # the lone Deuxieme: 25 is served first
            {'Cope1': FIRST, 'Cope2': SECOND, 'Cope3': THIRD, 'Cope25': 'Oui'},  # no slot
            {'Cope1': FIRST}]                      # no option 25
    out = module.shocks(_hook_frame(rows))
    key = coping_autre_rank_key(COUNTRY)
    assert out['Derivation'].tolist() == [key, pd.NA, key, key, pd.NA]
    lab = module.COPING_LABELS
    slots = out[['HowCoped0', 'HowCoped1', 'HowCoped2']].astype(object)
    assert slots.where(slots.notna(), None).values.tolist() == [
        [lab[1], lab[25], None],
        [lab[25], None, None],
        [lab[25], lab[1], None],
        [lab[1], lab[2], lab[3]],     # a fourth strategy has no slot, yet is keyed (as Togo)
        [lab[1], None, None]]
    assert out['Experienced'].all()


def test_2021_22_no_keyed_row_writes_no_derivation_column():
    module = _module(ROOT / COUNTRY / '2021-22' / '_' / 'mapping.py', 'gh1731_civ_2021b')
    out = module.shocks(_hook_frame([{'Cope25': 'Oui'}, {'Cope1': FIRST}]))
    assert 'Derivation' not in out.columns


def test_2021_22_option_25_is_registered():
    from lsms_library.derivations import records_for, resolve_callable
    rec = records_for(COUNTRY, 'shocks')[coping_autre_rank_key(COUNTRY)]
    assert rec.function == 'lsms_library.ehcvm:derive_coping_autre_rank'
    assert callable(resolve_callable(rec.inputs))
    assert [str(w) for w in rec.waves] == ['2021-22']


# --------------------------------------------------------------- the released files

def _answered(frame):
    return frame.astype(object).map(
        lambda v: bool(v.strip()) if isinstance(v, str) else not pd.isna(v)).any(axis=1)


def _multiset(frame):
    frame = frame.astype(object).where(frame.notna(), None)
    return collections.Counter(frame.itertuples(index=False, name=None))


def _served(wave):
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return ll.Country(COUNTRY).shocks(waves=[wave]).reset_index()


@pytest.mark.requires_s3
def test_2018_19_served_rows_are_the_reported_shocks_of_the_release():
    from lsms_library.local_tools import get_dataframe
    raw = get_dataframe(str(ROOT / COUNTRY / '2018-19' / 'Data' / 'Menage' / 's14_me_CIV2018.dta'))
    lower = lambda s: s.astype(object).where(s.notna(), None).map(  # noqa: E731
        lambda v: None if v is None else str(v).strip().lower())
    yes = lower(raw['s14q02']).eq('oui')
    payload = _answered(raw.filter(regex=r'^(s14q04[a-f]|s14q05__\d+)$'))
    served = yes | payload | _answered(raw[['s14q03']])
    expected = pd.DataFrame({'Shock': raw['s14q01'].astype(str).str.strip(),
                             'Experienced': yes,
                             'Rank': lower(raw['s14q03']).map(
                                 {r.lower(): k for k, r in enumerate(RANKS, 1)})})[served]
    got = _served('2018-19')
    assert (len(got), int((served & ~payload).sum())) == (15762, 1984)
    assert int((served & ~yes).sum()) == 0
    assert got['Experienced'].eq(True).all()
    assert _multiset(got[['Shock', 'Experienced', 'Rank']]) == _multiset(expected)
    assert got[['Year', 'Month']].isna().all().all()


@pytest.mark.requires_s3
def test_2021_22_served_rows_are_the_reported_keys_as_ruled():
    """The ruling of 2026-12-20 (DECISIONS.org G11), recomputed from the released files with
    nothing from ``countries/``: every reported shock with a household key is served once per
    (household, shock), except where a household's block repeats and its key is held only by
    rows off the cover's `vague` while a row carrying it holds the key."""
    from lsms_library.local_tools import get_dataframe
    data = ROOT / COUNTRY / '2021-22' / 'Data'
    raw = get_dataframe(str(data / 's14b_me_civ2021.dta'), convert_categoricals=False)
    labelled = get_dataframe(str(data / 's14b_me_civ2021.dta'))
    cover = get_dataframe(str(data / 's00_me_civ2021.dta'), convert_categoricals=False)
    keyed = (raw['grappe'].notna() & raw['menage'].notna()).to_numpy()
    reported = pd.to_numeric(raw['s14bq02'], errors='coerce').eq(1).to_numpy()
    followed = raw[[f's14bq04{x}' for x in 'abcf']].notna().any(axis=1).to_numpy()
    assert (int(followed.sum()), int(reported[followed].all())) == (7588, 1)
    key = list(zip(*(raw[c].astype('float64') for c in ('grappe', 'menage', 's14bq01'))))
    count = collections.Counter(k for k, ok in zip(key, keyed) if ok)
    repeated = {k[:2] for k, ok in zip(key, keyed) if ok and count[k] > 1}
    cover_vague = {(float(g), float(m)): float(v) for g, m, v in
                   zip(cover['grappe'], cover['menage'], cover['vague'])}
    vague = pd.to_numeric(raw['vague'], errors='coerce').to_numpy()
    in_repeated = np.array([ok and k[:2] in repeated for k, ok in zip(key, keyed)])
    agree = in_repeated & (vague == np.array([cover_vague.get(k[:2], np.nan) for k in key]))
    held = {key[j] for j in np.flatnonzero(agree)}
    off = in_repeated & ~agree & np.array([k in held for k in key])
    assert (len(repeated), int(off.sum()), int((off & reported).sum())) == (168, 528, 3)
    first = {}
    for j in np.flatnonzero(keyed & reported):
        first.setdefault(key[j], j)
    assert len(first) == 15330
    first = {}
    for j in np.flatnonzero(keyed & reported & ~off):
        first.setdefault(key[j], j)
    shock = labelled['s14bq01'].astype(str).str.strip()
    expected = collections.Counter(shock.iloc[j] for j in first.values())
    got = _served('2021-22')
    assert len(got) == len(first) == 15328
    assert collections.Counter(got['Shock'].astype(str)) == expected
    assert got['Experienced'].eq(True).all()
    assert got['Rank'].isna().all()
    # The 7,528 rows served before (the followed-up rows) are served unchanged (cold base
    # against head, step ehb-cmp-civ-H, 2026-12-20); the 7,800 added are reported shocks with
    # no follow-up, dated earlier: every 2022 shock was already served.
    assert int(got['HowCoped0'].notna().sum()) == 7482
    assert got['Year'].value_counts().to_dict() == {
        2021: 5837, 2020: 4737, 2022: 2464, 2019: 1787, 2018: 348, 2017: 57, 2016: 28,
        2015: 20, 2011: 11, 2014: 9, 2012: 7, 2010: 7, 2008: 4, 2002: 2, 2009: 2, 2004: 1,
        2006: 1, 2001: 1, 2003: 1, 2005: 1, 1990: 1, 1997: 1, 2013: 1}
    assert got['Month'].notna().all()
    assert set(got['Month'].astype(int)) == set(range(1, 13))
