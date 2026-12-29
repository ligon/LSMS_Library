"""``farm_participation``: did a household farm, keep livestock or fish (GH #2211).

Design note and maintainer rulings (all fifteen accepted, 2026-12-21):
``SkunkWorks/farm_participation.org``.  One row per household, wave and
question, index ``(t, i, activity, reference, instrument, visit)``; ``v`` is
joined from ``sample()`` at read time and never written here.

Build side -- imported by each participating wave's
``{wave}/_/farm_participation.py`` (Malawi, Burkina Faso) or, where the wave
is built on the YAML path, by its ``{wave}/_/mapping.py`` table hook (Mali
2021-22, ruling Q10 (d); Ethiopia 2021-22, GH #2347), so its closure is in that wave's framework
fingerprint (every table of the wave, and so of its country) and an edit here
re-warms exactly the participating countries:

- :class:`Screen`, :class:`Source`, :class:`Question` describe a wave;
- :func:`read_screen` reads one source file with its value labels;
- :func:`build` applies the spine rule (ruling 2) and the ``Response`` rules.

Read side -- called from ``Country._finalize_result`` and from
``feature._ATTRS_CARRIERS``; in ``_build_registry._EXCLUDED_CALLABLES``, so an
edit moves no hash: :func:`attach_attrs`, :func:`report_not_served`,
:func:`merge_attrs`.

``Response`` (rulings 1 and 6):

=============  ==============================================================
``yes``        the code the file's own value label names Yes (Oui, Sim)
``no``         the code the file's own value label names No (Non, Nao)
``not-asked``  the household's released routing shows it was not asked:
               a routing answer (``Routing`` = ``file.variable = code``, from
               this file or from the cover screen that routes to it) or
               the household's form, where a wave releases its forms as
               separate files and this one does not hold the question
               (``Routing`` = that file)
``no-answer``  asked, and the cell is blank, or holds a code its value
               label does not call Yes or No (``Code`` keeps it)
``conflict``   one household, one question, released rows that disagree
``unobserved`` no released answer, and nothing released says whether the
               household was asked (no row in the file, or a blank where
               the routing is not released)
=============  ==============================================================

Two answers to one activity and period from different instruments or visits
are both kept (ruling 6) and counted at read time in
``attrs['farm_participation']``.
An answer released twice is one row, the copy asserted equal by the caller
(ruling 4, :func:`assert_copies_equal`).
"""
from __future__ import annotations

import json
import re
import unicodedata
import warnings
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Mapping

import pandas as pd

from ._pooled import refuse_pooled
from .local_tools import get_dataframe

TABLE = 'farm_participation'
ATTRS_KEY = 'farm_participation'
SPINE_FILE = 'farm_participation_spine.json'

RESPONSES = ('yes', 'no', 'not-asked', 'no-answer', 'conflict', 'unobserved')
ACTIVITIES = ('crops', 'crops_or_land', 'land_not_cultivated',
              'land_not_cultivated_own_or_use', 'permanent_crops',
              'livestock', 'livestock_not_kept', 'livestock_or_fishing',
              'cattle_and_pack_animals', 'small_animals', 'poultry',
              'fishing', 'fish_trading', 'fishing_or_fish_trading',
              'fishing_or_fish_trading_or_processing', 'agriculture')
REFERENCES = ('current', 'unstated', 'since_year_start', 'current_season',
              'season_pair', 'season_1', 'season_2', 'rainy', 'dimba',
              'long_rainy', 'short_rainy', 'campaign', '12_months', '6_months',
              '3_months', 'since_last_interview',
              'past_5_seasons', 'retro_1', 'retro_2', 'retro_3', 'retro_4', 'retro_5')
INSTRUMENTS = ('cover', 'agriculture-module', 'plot-roster')
INDEX = ['t', 'i', 'activity', 'reference', 'instrument', 'visit']
COLUMNS = ['Response', 'Code', 'Question', 'Season', 'Retrospective', 'Routing']

_YES = frozenset({'yes', 'oui', 'sim'})
_NO = frozenset({'no', 'non', 'nao'})


def label_class(label: Any) -> str | None:
    """``'yes'`` / ``'no'`` for a value label that says so, else ``None``.

    Case, accents and a leading code (``'1. Oui'``) are ignored; nothing else
    is: ``"Don't know"``, ``'missing'`` or an absent label is ``None``.
    """
    if label is None or (not isinstance(label, str) and pd.isna(label)):
        return None
    text = unicodedata.normalize('NFKD', str(label)).encode('ascii', 'ignore').decode()
    text = re.sub(r'^\s*\d+\s*[.)-]?\s*', '', text).strip().lower()
    return 'yes' if text in _YES else 'no' if text in _NO else None


def code_str(value: Any) -> str | None:
    """A stored code as a string (``1.0`` -> ``'1'``), ``None`` when blank."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
        try:
            number = float(value)
        except ValueError:
            return value
        return str(int(number)) if number.is_integer() else value
    number = float(value)
    return str(int(number)) if number.is_integer() else str(number)


@dataclass(frozen=True)
class Screen:
    """One released file: raw codes indexed by the SERVED household id ``i``.

    ``frame`` may hold several rows per household (a parcel roster);
    ``labels`` is ``{variable: {code string: label}}``.
    """
    name: str
    frame: pd.DataFrame
    labels: Mapping[str, Mapping[str, str]] = field(default_factory=dict)


@dataclass(frozen=True)
class Source:
    """One variable answering a :class:`Question` for the households of ``screen``.

    Routing, read only where ``var`` is blank (an answer is served as given,
    whatever the routing says):

    ``skip``  ``((variable, codes), ...)``: a household holding any listed code
              in any listed variable was routed past the question
              (``not-asked``; ``Routing`` names the first hit).
    ``ask``   ``((variable, codes), ...)``: a household holding a listed code in
              EVERY listed variable was routed to it (``no-answer``).  When
              ``ask`` is declared, a household it does not settle either way is
              ``unobserved`` (its routing answer is blank).
    ``absent`` what a household with NO row in ``screen`` was, read from another
              file's routing.  ``None`` (the default) keeps the rule for a wave
              that releases its forms as separate files: a household held by
              another screen answered another form (``not-asked``).  A tuple of
              routes says instead that the released routing decides: the
              household is ``not-asked`` where it holds a listed code (in every
              listed variable, with ``absent_every``) and ``unobserved``
              otherwise.  ``()`` is a file whose missing rows nothing explains.
    ``blank`` read where no routing is declared: ``'no-answer'`` where the form
              asks the question of every household of the screen,
              ``'unobserved'`` where the released routing does not say.

    ``season`` is a constant period (from the question's own wording);
    ``season_var`` a variable whose value label is the household's period.

    A routing or season variable is one of ``screen``'s own, or ``(screen,
    variable)`` for one another file holds (a cover screen routing to a module).
    """
    screen: str
    var: str
    skip: tuple[tuple[Any, frozenset[str]], ...] = ()
    ask: tuple[tuple[Any, frozenset[str]], ...] = ()
    absent: tuple[tuple[Any, frozenset[str]], ...] | None = None
    absent_every: bool = False
    season: str | None = None
    season_var: Any = None
    blank: str = 'no-answer'

    def ref(self, var) -> tuple[str, str]:
        """``(screen, variable)`` of a routing variable."""
        return var if isinstance(var, tuple) else (self.screen, var)

    def refs(self) -> tuple[tuple[str, str], ...]:
        """Every ``(screen, variable)`` this source reads."""
        routing = tuple(v for v, _ in self.skip + self.ask + (self.absent or ()))
        season = (self.season_var,) if self.season_var else ()
        return tuple(dict.fromkeys(self.ref(v) for v in (self.var, *routing, *season)))


def route(*pairs: tuple[Any, Iterable[Any]]) -> tuple[tuple[Any, frozenset[str]], ...]:
    """``route(('hh_x01', [1]))`` -> the ``skip`` / ``ask`` form of :class:`Source`."""
    return tuple((var, frozenset(code_str(c) for c in codes)) for var, codes in pairs)


@dataclass(frozen=True)
class Question:
    activity: str
    reference: str
    instrument: str
    sources: tuple[Source, ...]
    visit: int = 1
    retrospective: bool = False

    def __post_init__(self):
        if self.activity not in ACTIVITIES:
            raise ValueError(f'{TABLE}: unknown activity {self.activity!r}')
        if self.reference not in REFERENCES:
            raise ValueError(f'{TABLE}: unknown reference {self.reference!r}')
        if self.instrument not in INSTRUMENTS:
            raise ValueError(f'{TABLE}: unknown instrument {self.instrument!r}')
        if not self.sources:
            raise ValueError(f'{TABLE}: a question needs a source')
        for source in self.sources:
            if source.blank not in ('no-answer', 'unobserved'):
                raise ValueError(f'{TABLE}: blank must be no-answer or unobserved')


def read_labels(path: str | Path) -> dict[str, dict[str, str]]:
    """``{variable: {code string: label}}`` from a ``.dta`` file's value labels."""
    cats = get_dataframe(str(path), categories_only=True)
    return {str(var): {code_str(code): str(label) for code, label in mapping.items()
                       if code_str(code) is not None}
            for var, mapping in (cats or {}).items() if isinstance(mapping, Mapping)}


def read_screen(name: str, path: str | Path, ids: pd.Series | None = None,
                columns: Iterable[str] = (), frame: pd.DataFrame | None = None,
                ) -> Screen:
    """Read ``path`` as stored (no categoricals, no missing-code decoding).

    ``ids`` (aligned to the file's rows) is the served household id; rows
    whose id is blank are refused -- bridge them first (Malawi 2024-25).
    ``frame`` passes an already-read frame, so a caller that needs the raw
    columns to build ``ids`` reads the file once.
    """
    raw = (frame if frame is not None
           else get_dataframe(str(path), convert_categoricals=False, missing_codes=False))
    columns = list(columns)
    missing = [c for c in columns if c not in raw.columns]
    if missing:
        raise ValueError(f'{TABLE}: {name} lacks {missing}')
    if ids is None:
        raise ValueError(f'{TABLE}: {name} needs household ids')
    ids = pd.Series(ids, index=raw.index).astype('string')
    if ids.isna().any():
        raise ValueError(f'{TABLE}: {name} has {int(ids.isna().sum())} rows with no household id')
    out = raw.loc[:, columns].copy()
    out.index = pd.Index(ids.to_numpy(), name='i')
    labels = read_labels(path)
    return Screen(name, out, {v: labels.get(v, {}) for v in columns})


def assert_copies_equal(left: Screen, right: Screen, pairs: Iterable[tuple[str, str]],
                        households: Iterable[str] | None = None,
                        blank_ok: bool = False) -> int:
    """Ruling 4: assert an answer released twice is the same answer.

    ``pairs`` maps ``left`` variables to ``right`` ones; ``households``
    restricts the check (default: every household in both).  Codes are
    compared as stored, blank equal to blank.  ``blank_ok`` refuses only a
    contradiction, for a pair where one copy leaves blank a few cells the
    other fills (Nigeria 2018-19).  Returns households checked.
    """
    common = left.frame.index.intersection(right.frame.index)
    if households is not None:
        wanted = pd.Index(list(households)).astype('string')
        if not wanted.isin(common).all():
            raise ValueError(f'{TABLE}: a twice-released household is missing from '
                             f'{left.name} or {right.name}')
        common = wanted
    if not left.frame.index.is_unique or not right.frame.index.is_unique:
        raise ValueError(f'{TABLE}: copies must be one row per household')
    for a, b in pairs:
        lhs = _code_series(left.frame.loc[common, a])
        rhs = _code_series(right.frame.loc[common, b])
        differ = pd.Series([x != y and not (blank_ok and None in (x, y))
                            for x, y in zip(lhs, rhs)], index=common)
        if differ.any():
            raise ValueError(f'{TABLE}: {left.name}.{a} and {right.name}.{b} differ on '
                             f'{int(differ.sum())} of {len(common)} households released twice')
    return len(common)


def bridge_ids(carried: pd.Series, row_key: pd.Series, bridge: Mapping[str, str]) -> pd.Series:
    """Each row's household id, from ``bridge`` on ``row_key`` (ruling 5).

    Malawi 2024-25 (GH #2185): ``hh_mod_x`` leaves ``case_id`` blank on 3,296
    rows, and the cover bridges its ``HHID`` to ``case_id`` one-to-one.
    ``carried`` is the id the file holds (blank where the release dropped it).
    Refuses a row the bridge does not reach, an id two rows would share, and a
    row whose carried id differs from the bridged one, so a bridge is never
    trusted where the file can check it.
    """
    bridged = [bridge.get(k) if isinstance(k, str) else None for k in row_key.tolist()]
    unreached = sum(b is None for b in bridged)
    if unreached:
        raise ValueError(f'{TABLE}: the bridge reaches no id for {unreached} rows')
    if len(set(bridged)) != len(bridged):
        raise ValueError(f'{TABLE}: the bridge gives {len(bridged) - len(set(bridged))} '
                         f'rows an id another row has')
    differ = sum(1 for c, b in zip(carried.tolist(), bridged)
                 if code_str(c) is not None and str(c) != b)
    if differ:
        raise ValueError(f'{TABLE}: the bridge disagrees with the id the file carries '
                         f'on {differ} rows')
    return pd.Series(bridged, index=row_key.index, dtype='string')


def _code_series(values: pd.Series) -> pd.Series:
    """``code_str`` of each value, as an object Series holding ``None`` for a blank.

    Not ``values.map(code_str)``: under pandas 3's string inference a mapped
    mix of strings and ``None`` becomes a ``str`` column whose blank is NaN,
    which is not ``None`` and would be counted as a code.
    """
    return pd.Series([code_str(v) for v in values.tolist()], index=values.index, dtype=object)


def _household_codes(screen: Screen, var: str) -> dict[str, tuple[str, ...]]:
    """Each household's distinct non-blank codes of ``var``, sorted."""
    codes = _code_series(screen.frame[var])
    out: dict[str, set[str]] = {}
    for hh, c in zip(screen.frame.index, codes):
        bucket = out.setdefault(hh, set())
        if c is not None:
            bucket.add(c)
    return {hh: tuple(sorted(cs)) for hh, cs in out.items()}


def classify(codes: tuple[str, ...], labels: Mapping[str, str]) -> tuple[str | None, str | None]:
    """``(Response, Code)`` for one household's codes; ``(None, None)`` if blank."""
    if len(codes) > 1:
        return 'conflict', '|'.join(codes)
    if not codes:
        return None, None
    code = codes[0]
    return label_class(labels.get(code)) or 'no-answer', code


def build(t: str, spine: Iterable[str], screens: Mapping[str, Screen],
          questions: Iterable[Question]) -> tuple[pd.DataFrame, dict[str, int]]:
    """The wave's rows and its spine counts.

    ``spine`` is the wave's interviewed cover households (served ``i``).
    Rows: every spine household and every household a screen holds outside
    the cover (ruling 2), times every question.  Returns ``(frame, counts)``
    with ``counts = {'cover': ..., 'outside_cover': ...}``.
    """
    spine = pd.Index(list(spine)).astype('string')
    if spine.isna().any() or not spine.is_unique:
        raise ValueError(f'{TABLE} {t}: the cover has a blank or repeated household')
    questions = list(questions)
    present = {name: set(s.frame.index) for name, s in screens.items()}
    in_screens = set().union(*present.values()) if present else set()
    outside = sorted(in_screens - set(spine))
    households = list(spine) + outside
    for q in questions:
        for s in q.sources:
            for screen, v in s.refs():
                if screen not in screens:
                    raise ValueError(f'{TABLE} {t}: no screen {screen!r}')
                if v not in screens[screen].frame.columns:
                    raise ValueError(f'{TABLE} {t}: {screens[screen].name} lacks {[v]}')
    codes = {ref: _household_codes(screens[ref[0]], ref[1])
             for ref in dict.fromkeys(ref for q in questions for s in q.sources
                                      for ref in s.refs())}
    keys = set()
    rows = []
    for q in questions:
        key = (q.activity, q.reference, q.instrument, q.visit)
        if key in keys:
            raise ValueError(f'{TABLE} {t}: two questions share the index {key}')
        keys.add(key)
        first = q.sources[0]
        for hh in households:
            rows.append((t, hh, *key, *_answer(hh, q, first, screens, present, codes)))
    df = pd.DataFrame(rows, columns=INDEX + COLUMNS)
    for c in ('Response', 'Code', 'Question', 'Season', 'Routing'):
        df[c] = df[c].astype('string')
    df['Retrospective'] = df['Retrospective'].astype(bool)
    df['visit'] = df['visit'].astype('int64')
    df = df.set_index(INDEX)
    if not df.index.is_unique:
        raise ValueError(f'{TABLE} {t}: non-unique index')
    return df, {'cover': len(spine), 'outside_cover': len(outside)}


def _answer(hh, q, first, screens, present, codes):
    """``(Response, Code, Question, Season, Retrospective, Routing)``."""
    def name(s):
        return f'{screens[s.screen].name}.{s.var}'
    in_sources = [s for s in q.sources if hh in present[s.screen]]
    if not in_sources:
        routed = [s for s in q.sources if s.absent is not None]
        if routed:        # another file's routing decides, not the household's form
            hits = [_absent(hh, s, screens, codes) for s in routed]
            if all(hits):
                return 'not-asked', None, name(first), None, q.retrospective, hits[0]
            return 'unobserved', None, name(first), None, q.retrospective, None
        home = [screens[n].name for n in screens if hh in present[n]]
        if home:          # the household answered another form of this wave
            return 'not-asked', None, name(first), None, q.retrospective, home[0]
        return 'unobserved', None, name(first), None, q.retrospective, None
    answered = [(s, codes[(s.screen, s.var)].get(hh, ())) for s in in_sources]
    answered = [(s, cs) for s, cs in answered if cs]
    distinct = tuple(sorted({c for _, cs in answered for c in cs}))
    if len(distinct) > 1:
        names = '|'.join(name(s) for s, _ in answered)
        return 'conflict', '|'.join(distinct), names, None, q.retrospective, None
    if distinct:
        s = answered[0][0]
        response, code = classify(distinct, screens[s.screen].labels.get(s.var, {}))
        return response, code, name(s), _season(hh, s, screens, codes), q.retrospective, None
    states = [(s, _routed(hh, s, screens, codes)) for s in in_sources]
    asked = [s for s, (state, _) in states if state == 'asked']
    if asked:
        s = asked[0]
        return 'no-answer', None, name(s), _season(hh, s, screens, codes), q.retrospective, None
    if all(state == 'not-asked' for _, (state, _) in states):
        return 'not-asked', None, name(in_sources[0]), None, q.retrospective, states[0][1][1]
    s = in_sources[0]
    return 'unobserved', None, name(s), _season(hh, s, screens, codes), q.retrospective, None


def _hit(hh, source, var, wanted, screens, codes):
    """``'file.variable = code'`` where ``hh`` holds a ``wanted`` code, else ``None``."""
    screen, v = source.ref(var)
    code = next((c for c in codes[(screen, v)].get(hh, ()) if c in wanted), None)
    return None if code is None else f'{screens[screen].name}.{v} = {code}'


def _absent(hh, source, screens, codes):
    """The routing that explains ``hh``'s missing row (``Source.absent``), or ``None``."""
    hits = [_hit(hh, source, var, wanted, screens, codes) for var, wanted in source.absent]
    if source.absent_every:
        return ' & '.join(hits) if hits and all(hits) else None
    return next((h for h in hits if h), None)


def _routed(hh, source, screens, codes):
    """``('asked' | 'not-asked' | 'unknown', routing text)`` for a blank answer."""
    for var, skip in source.skip:
        hit = _hit(hh, source, var, skip, screens, codes)
        if hit is not None:
            return 'not-asked', hit
    if source.ask:
        if all(set(codes[source.ref(var)].get(hh, ())) & ask for var, ask in source.ask):
            return 'asked', None
        return 'unknown', None
    return ('asked', None) if source.blank == 'no-answer' else ('unknown', None)


def _season(hh, source, screens, codes):
    if source.season_var is None:
        return source.season
    screen, var = source.ref(source.season_var)
    values = codes[(screen, var)].get(hh, ())
    if len(values) != 1:
        return None
    labels = screens[screen].labels.get(var, {})
    return labels.get(values[0], values[0])


def check_spine(t: str, counts: Mapping[str, int], not_interviewed: int,
                recorded: Mapping[str, Mapping[str, int]]) -> None:
    """Refuse a build whose spine counts differ from the reviewed record.

    ``recorded`` is the country's ``_/farm_participation_spine.json``: a
    reviewed source (like ``panel_ids.json``), hashed into every table of the
    country, and the only carrier of the non-interviewed count, whose
    households have no rows (ruling 2).  A new release must be reviewed and
    the file edited, never silently absorbed.
    """
    actual = {**counts, 'not_interviewed': int(not_interviewed)}
    if dict(recorded.get(t, {})) != actual:
        raise ValueError(f'{TABLE} {t}: spine counts {actual} differ from the reviewed '
                         f'{SPINE_FILE} entry {dict(recorded.get(t, {}))}; review the '
                         f'release and edit the file')


def load_spine(country_dir: str | Path) -> dict[str, dict[str, int]]:
    """The country's reviewed spine counts (empty when it has none)."""
    return _load_spine(str(Path(country_dir) / '_' / SPINE_FILE))


@lru_cache(maxsize=None)
def _load_spine(path: str) -> dict[str, dict[str, int]]:
    p = Path(path)
    if not p.exists():
        return {}
    with p.open() as fh:
        record = json.load(fh)
    # Keys starting with '_' are comments (JSON has none).
    return {str(k): {str(a): int(b) for a, b in v.items()}
            for k, v in record.items() if not str(k).startswith('_')}


# --------------------------------------------------------------------------
# Read side (in _build_registry._EXCLUDED_CALLABLES).
# --------------------------------------------------------------------------

def disagreements(df: pd.DataFrame) -> dict[str, dict[str, dict[str, int]]]:
    """Ruling 6: households whose Yes and No rows for one activity AND one
    reference period come from different ``(instrument, visit)``.

    ``{t: {'activity/reference': {pair: households}}}``, the pair spelled
    ``'instrument@visit|instrument@visit'`` (sorted).  Answers about different
    periods (another season, a retrospective) do not contradict each other and
    are not counted: Malawi 2024-25's X19b (past 5 seasons) is asked only after
    a No to X10 (this rainy season), so a Yes there is the design, not a
    disagreement.
    """
    refuse_pooled(df, 'disagreements', 'the report is keyed by wave alone')
    flat = df.reset_index()
    flat = flat[flat['Response'].isin(['yes', 'no'])]
    if flat.empty:
        return {}
    flat = flat.assign(_key=flat['instrument'].astype(str) + '@' + flat['visit'].astype(str))
    grp = ['t', 'i', 'activity', 'reference']
    width = flat.groupby(grp)['_key'].transform('nunique')
    flat = flat[width > 1]
    out: dict[str, dict[str, dict[str, int]]] = {}
    for (t, _, activity, reference), g in flat.groupby(grp, sort=True):
        yes = set(g.loc[g['Response'] == 'yes', '_key'])
        no = set(g.loc[g['Response'] == 'no', '_key'])
        if not yes or not no:
            continue
        pair = '|'.join(sorted(yes | no))
        cell = out.setdefault(str(t), {}).setdefault(f'{activity}/{reference}', {})
        cell[pair] = cell.get(pair, 0) + 1
    return out


def attach_attrs(df: pd.DataFrame, country: str, country_dir: str | Path) -> pd.DataFrame:
    """``attrs['farm_participation'] = {country: {t: record}}`` for the waves served.

    A record: ``households`` (distinct ``i``), ``responses`` (rows by
    question, ``'activity/reference/instrument/visit'``, and Response),
    ``disagreements`` (ruling 6) and, from the
    reviewed spine file, ``cover``, ``outside_cover`` and ``not_interviewed``
    (ruling 2).  Plain ``str`` keys and ``int`` values, so the frame
    serializes.
    """
    if df is None or df.empty or 't' not in (df.index.names or []):
        return df
    spine = load_spine(country_dir)
    disagree = disagreements(df)
    flat = df.reset_index()
    record: dict[str, dict[str, Any]] = {}
    for t, g in flat.groupby('t', sort=True):
        counts = g.groupby(['activity', 'reference', 'instrument', 'visit', 'Response']).size()
        responses: dict[str, dict[str, int]] = {}
        for (activity, reference, instrument, visit, response), n in counts.items():
            key = f'{activity}/{reference}/{instrument}/{visit}'
            responses.setdefault(key, {})[str(response)] = int(n)
        rec: dict[str, Any] = {'households': int(g['i'].nunique()), 'responses': responses,
                               'disagreements': disagree.get(str(t), {})}
        rec.update({k: int(v) for k, v in spine.get(str(t), {}).items()})
        record[str(t)] = rec
    df.attrs[ATTRS_KEY] = {country: record}
    return df


class WaveNotServedWarning(UserWarning):
    """A requested wave has no farm_participation rows, and the country says why."""


def load_not_served(country_dir: str | Path) -> dict[str, str]:
    """``{t: reason}``: the ``_not_served`` entry of the country's spine file,
    the waves whose form asks and whose release holds no answer to serve."""
    path = Path(country_dir) / '_' / SPINE_FILE
    if not path.exists():
        return {}
    with path.open() as fh:
        return {str(t): str(why) for t, why in json.load(fh).get('_not_served', {}).items()}


def report_not_served(df: pd.DataFrame, country: str, country_dir: str | Path,
                      waves: Iterable[str] | None = None) -> pd.DataFrame:
    """Say why a requested wave has no rows.

    Each such wave gets a record with no households and its ``not_served``
    reason in ``attrs['farm_participation']``.  A caller who names the wave is
    also warned (:class:`WaveNotServedWarning`).  No row changes.
    """
    if not isinstance(df, pd.DataFrame):
        return df
    asked = None if waves is None else {str(w) for w in waves}
    missing = {t: why for t, why in load_not_served(country_dir).items()
               if asked is None or t in asked}
    if not missing:
        return df
    held = df.attrs.get(ATTRS_KEY, {}) or {}
    record = dict(held.get(country, {}))
    for t, why in missing.items():
        record[t] = {'households': 0, 'responses': {}, 'disagreements': {}, 'not_served': why}
    df.attrs[ATTRS_KEY] = {**held, country: record}
    if asked is not None:
        for t, why in missing.items():
            warnings.warn(f'{country}/{TABLE} has no rows for {t}: {why}',
                          WaveNotServedWarning, stacklevel=6)
    return df


def merge_attrs(sources: list[Mapping[str, Any]]) -> dict[str, Any]:
    """Union of the kept countries' records (``feature._ATTRS_CARRIERS``)."""
    out: dict[str, Any] = {}
    for attrs in sources:
        out.update(attrs.get(ATTRS_KEY, {}) or {})
    return out
