#!/usr/bin/env python3
"""Build Benin's EHCVM-2 -> EHCVM-1 crosswalk (GH #1705, #1738).

Rulings (@ligon): 2026-11-12, "Make Benin a panel country": build and commit a
Benin panel crosswalk (``panel_ids.json`` / ``updated_ids.json``, design A)
from ``PanelHH``.  2026-11-13, "Unlink the 63": PanelHH stays the rule, with
one registered and disclosed exception (below).  On 2026-12-31 the maintainer
also admitted the strict Group A tier from the #1738 audit. Regenerate with
``make panel-ids`` and review the diff; the two JSON files are committed
sources, never build products (GH #914).

NATIVE LINKS. A 2021-22 household links to the same 2018-19
``(grappe, menage)`` when

  1. the 2021-22 cover ``s00_me_ben2021.dta`` flags it ``PanelHH == 'Panel'``
     ("Ménage panel"),
  2. that ``(grappe, menage)`` is a household of the 2018-19 cover
     ``s00_me_ben2018.dta``, and
  3. THE EXCEPTION: its 2021-22 roster ``s01_me_ben2021.dta`` does not record its
     WHOLE pre-loaded 2018-19 roster as gone -- a household with at least one
     pre-loaded member (``s01q00aa`` answered) and every pre-loaded member
     ``s01q00aa`` = 2 (Non, "no longer a member") is not linked.  Registered as
     ``Benin::panel_ids::all-preloaded-left-not-linked`` (``_/derivations.yml``):
     its 63 households' current members match the same key's 2018-19 roster at
     control level, so they read as replacement households carrying a Panel flag.

DERIVED LINKS. On a recurring Non panel key, only a high-confidence
same-key continuation qualifies (see ``group_a_continuations``). This
overrides the cover flag for linkage alone. The sample marks these
households and withholds the panel weight proxy. No cross-key matches.

The 2021-22 files record NO 2018-19 identifier of their own: the cover has no
``s00q07f`` (Mali / Niger) or ``grappe_EHCVM1`` / ``menage_EHCVM1`` (Burkina
Faso), so a panel household's 2018-19 id is its own ``(grappe, menage)``.  The
BID (section 7.1) says exactly that: "only households marked as panel in the
"PanelHH" variable will have valid values for merging".  ``s00q07d`` ("was the
household interviewed in 2018/2019?") is not the rule: it is Oui on every
native link and also on the 116 recurring keys flagged Non panel.

Measured on the release audited in PR #2722. Regeneration checks the source
fingerprints, the following counts and both full household namespaces.

  PanelHH == Panel                        6,889
    with a 2018-19 household               6,878
      whole pre-loaded roster gone            63   -> not linked (the exception)
      the rest                             6,815   -> linked
    without one                               11   -> not linked (no target)
  PanelHH == Non panel, key recurs           116   -> 45 derived links
  PanelHH == Non panel, new key            1,027
  duplicate targets                            0

THE IDS.  2018-19's ``i`` is ``benin.i`` = ``format_id(grappe) +
format_id(menage, zeropadding=3)``; 2021-22's is ``2021-22/_/mapping.i`` = the
same digits behind ``mapping.ID_PREFIX`` (``'E2_'``).  Both formatters are
imported here, not re-implemented, so the crosswalk cannot drift from the ids
the tables serve.  ``updated_ids['2021-22']`` maps a linked household's
``E2_`` id onto its bare 2018-19 id; every other 2021-22 household keeps its
``E2_`` id, which is what stops the other 71 recurring Non-panel keys and the 63
excepted households from meeting their 2018-19 namesakes.

THE SINGLE-PASS HAZARDS (CLAUDE.md, "Panel ID Transitive Chains").  ``id_walk``
renames each id once.  It cannot survive a CHAIN (X -> T while the household
whose raw id is T moves on to U) or a RENAME-ONTO-OCCUPIED (a target held by a
2021-22 household that keeps its id).  Here both are impossible by
construction -- every key carries the prefix and no target does -- and the
script asserts it rather than assuming it, as Burkina Faso's does, so a future
release or formatter that breaks the construction fails here, at regeneration.
"""

import hashlib
import importlib.util
import json
from pathlib import Path as _Path

import pandas as pd

from lsms_library.local_tools import RecursiveDict, get_dataframe, source_fingerprint

# GH #914: everything is resolved off THIS file, never the process's cwd, so a
# maintainer running the script from anywhere updates the tracked files.
_HERE = _Path(__file__).resolve().parent


def _load(name, path):
    """Use this tree's formatters without altering callers' import paths."""
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


benin_i = _load('benin_formatter', _HERE / 'benin.py').i
_m21 = _load('benin_2021_22_mapping', _HERE.parent / '2021-22' / '_' / 'mapping.py')
PREFIX = _m21.ID_PREFIX
_HH = ['grappe', 'menage']
_ANSWERS = ['s01q01', 's01q02', 's01q03c', 's01q04a']
_FLAGS = ['PanelHH', 's00q07d', 's00q07e', 's00q08']


def _integer(values):
    """Allow numeric strings, but never truncate or match missing identifiers."""
    n = pd.to_numeric(values, errors='coerce')
    _require((n.notna() & n.ge(0) & n.lt(2**63) & n.mod(1).eq(0)).all(),
             f'blank or invalid {values.name} in Benin panel evidence')
    return n.astype('int64')


def _pair(frame):
    menage = _integer(frame['menage'])
    _require(menage.lt(1000).all(), 'menage exceeds the three-digit household field')
    return list(zip(_integer(frame['grappe']), menage))


def _id_2018_19(g, m):
    return benin_i(pd.Series([g, m]))


def _id_2021_22(g, m):
    return _m21.i(pd.Series([g, m]))


def _require(condition, message):
    """An assertion that survives ``python -O``: these guards are the design."""
    if not condition:
        raise AssertionError(message)


#: ``s01q00aa`` ("[NOM] est-il toujours un membre de ce ménage?"), by code: 1 Oui, 2 Non.
STILL_MEMBER, GONE = 1, 2

#: The counts of the release this crosswalk was ruled on (``__main__`` refuses another).
EXPECTED = {'linked': 6860, 'group_a': 45, 'all_preloaded_left': 63, 'panel_no_target': 11,
            'recurring_non_panel': 116, 'own_id': 1172}


def _membership(roster):
    raw = roster['s01q00aa']
    status = pd.to_numeric(raw, errors='coerce')
    _require((raw.isna() | status.isin([STILL_MEMBER, GONE])).all(),
             's01q00aa codes changed. Review the exception.')
    return status


def all_preloaded_left(roster_21):
    """The 2021-22 ``(grappe, menage)`` keys whose WHOLE pre-loaded 2018-19 roster is gone.

    Registered function of ``Benin::panel_ids::all-preloaded-left-not-linked``.  A
    household qualifies when at least one ``s01`` row is pre-loaded (``s01q00aa``
    answered) and every pre-loaded row answers ``s01q00aa`` = 2 (Non).  ``roster_21``
    is ``s01_me_ben2021.dta`` read by CODE (``convert_categoricals=False``).
    """
    answered = _membership(roster_21).reset_index(drop=True)
    answered.index = pd.MultiIndex.from_tuples(_pair(roster_21), names=_HH)
    by_key = answered.dropna().eq(GONE).groupby(level=_HH).all()
    return {key for key, every in by_key.items() if every}


def _panel_flags(frame):
    flags = frame['PanelHH'].astype('string').str.strip()
    _require(flags.isin(['Panel', 'Non panel']).all(), 'PanelHH vocabulary changed')
    return flags


def _members(cover, roster, pid):
    """Index the original answers by household and member before any ID walk."""
    followup = pid == 'membres__id'
    c = cover[['s00q23a'] + (_FLAGS if followup else [])].copy()
    c.index = pd.MultiIndex.from_tuples(_pair(cover), names=_HH)
    _require(c.index.is_unique, 'conflicting or duplicate household cover')
    r = roster[[pid, *_ANSWERS] + (['s01q00aa'] if followup else [])].copy()
    r.index = pd.MultiIndex.from_tuples(_pair(roster), names=_HH)
    _require(r.index.unique().difference(c.index).empty and c.index.difference(r.index).empty,
             'roster and cover household keys disagree')
    r = r.join(c, validate='many_to_one')
    r = r.set_index(_integer(r[pid]).rename('pid'), append=True)
    _require(r.index.is_unique, 'duplicate member number within household')
    for col in _ANSWERS:
        values = pd.to_numeric(r[col], errors='coerce')
        _require((r[col].isna() | values.notna()).all(), f'invalid roster field {col}')
        r[col] = values
    _require(r['s01q01'].dropna().isin([1, 2]).all(), 'unexpected sex code')
    year = pd.to_datetime(r['s00q23a'], errors='coerce').dt.year
    _require(year.notna().all(), 'missing or invalid interview date')
    r['_age'] = r['s01q04a'].fillna(year - r['s01q03c'])
    return r


def _head_sex(people):
    heads = people.loc[people['s01q02'].eq(1), 's01q01'].droplevel('pid')
    _require(heads.index.is_unique, 'ambiguous household head')
    return heads


def group_a_continuations(cover_18, cover_21, roster_21, roster_18):
    """Return the qualifying preloads at their original person grain (GH #1738).

    The denominator is the entire baseline roster. A leaver cannot score
    but even a leaver's number must fit that roster. Heads are compared
    across current members, including arrivals. Missing answers never match.
    """
    old = _members(cover_18, roster_18, 's01q00a')
    new = _members(cover_21, roster_21, 'membres__id')
    status = _membership(new)
    current = new[status.isna() | status.eq(STILL_MEMBER)]
    pre = new.loc[status.notna() & _panel_flags(new).eq('Non panel')]
    pre = pre[pre.index.droplevel('pid').isin(old.index.droplevel('pid'))]
    prior = old.reindex(pre.index)
    match = (status.reindex(pre.index).eq(STILL_MEMBER)
             & pre['s01q01'].eq(prior['s01q01'])
             & (pre['_age'] - prior['_age']).between(1, 5)).fillna(False)
    hits = match.groupby(level=_HH).sum()
    fits = prior['s01q00a'].notna().groupby(level=_HH).all()
    size = old.groupby(level=_HH).size().reindex(hits.index)
    then = _head_sex(old).reindex(hits.index)
    now = _head_sex(current).reindex(hits.index)
    agree = (then.notna() & then.eq(now)).fillna(False)
    keep = fits & hits.ge(1) & (2 * hits >= size) & (agree | hits.ge(2))
    # Preserve the operands needed to check retention and the head test
    # even when a baseline member or the current head was not preloaded.
    selected = pre[pre.index.droplevel('pid').isin(keep[keep].index)]
    # Re-select from the original frame. Missing PIDs on rejected keys
    # can have widened integer answers in the scoring frame to floats.
    rows = selected.join(old.loc[selected.index], rsuffix='_2018', validate='one_to_one')
    return (rows.drop(columns=['_age', '_age_2018'])
            .join(size.rename('members_2018'), on=_HH)
            .join(then.rename('head_sex_2018'), on=_HH)
            .join(now.rename('head_sex_2021'), on=_HH))


def link(cover_18, cover_21, roster_21, roster_18):
    """The crosswalk from both covers and rosters, by the rules above.

    Returns ``(links, baseline, current, counts)``: ``{2021-22 id: 2018-19 id}``, the
    2018-19 ids, every 2021-22 id (the FULL cover), and the counts the PR reports.
    """
    _require(cover_18[['grappe', 'menage']].notna().all(axis=None), '2018-19 cover: blank grappe/menage')
    _require(cover_21[['grappe', 'menage']].notna().all(axis=None), '2021-22 cover: blank grappe/menage')
    by_pair = {key: _id_2018_19(*key) for key in _pair(cover_18)}
    pairs_21 = _pair(cover_21)
    ids_21 = [_id_2021_22(*key) for key in pairs_21]
    baseline, current = set(by_pair.values()), set(ids_21)
    _require(len(baseline) == len(cover_18), '2018-19 cover: (grappe, menage) is not a household key')
    _require(len(current) == len(cover_21), '2021-22 cover: (grappe, menage) is not a household key')
    # The two namespaces must be disjoint for the construction below to hold ...
    _require(all(i.startswith(PREFIX) for i in current), 'a 2021-22 id lacks the wave prefix')
    _require(not any(i.startswith(PREFIX) for i in baseline), 'a 2018-19 id carries the 2021-22 prefix')
    # ... and the 2021-22 id must be the prefixed 2018-19 spelling of the same key.
    _require(all(c == PREFIX + _id_2018_19(*key) for key, c in zip(pairs_21, ids_21)),
             'a 2021-22 id is not the prefixed 2018-19 spelling of its key')

    flag = _panel_flags(cover_21)
    _require(set(flag) == {'Panel', 'Non panel'}, 'PanelHH vocabulary changed. Review the rule.')
    is_panel = (flag == 'Panel').to_numpy()
    gone = all_preloaded_left(roster_21)
    rows = group_a_continuations(cover_18, cover_21, roster_21, roster_18)
    group_a = set(rows.index.droplevel('pid'))
    _require(not group_a & gone, 'all-left household in Group A continuations')

    links: dict[str, str] = {}
    counts = {'panel_no_target': 0, 'recurring_non_panel': 0, 'all_preloaded_left': 0}
    for key, cur, panel in zip(pairs_21, ids_21, is_panel):
        prev = by_pair.get(key)
        if panel and prev is not None and key in gone:
            counts['all_preloaded_left'] += 1          # the registered exception
        elif panel and prev is not None:
            links[cur] = prev
        elif panel:
            counts['panel_no_target'] += 1
        elif prev is not None:
            counts['recurring_non_panel'] += 1
            if key in group_a:
                links[cur] = prev
    counts['group_a'] = len(group_a)
    counts['linked'] = len(links)
    counts['own_id'] = len(current) - len(links)
    check_single_pass(links, baseline, current)
    return dict(sorted(links.items())), baseline, current, counts


def check_single_pass(links, baseline, current):
    """Raise AssertionError unless a single-pass ``id_walk`` over ``links`` is safe.

    The single-pass hazards (CLAUDE.md "Panel ID Transitive Chains", Burkina Faso's
    pattern, GH #1245): a CHAIN is a key that is also a target; a RENAME-ONTO-OCCUPIED
    is a target that a 2021-22 household holds as its own id -- ``current`` is the FULL
    2021-22 cover, not just the linked households.  Also refused: two households on one
    target, a target that is no 2018-19 household, and a link that is not the same key.
    """
    targets = list(links.values())
    _require(len(set(targets)) == len(targets), 'two 2021-22 households claim one 2018-19 household')
    _require(set(targets) <= set(baseline), 'a target is not a 2018-19 household')
    _require(all(cur == PREFIX + prev for cur, prev in links.items()),
             'a link is not the same (grappe, menage)')
    chained = set(links) & set(targets)
    occupied = set(targets) & set(current)
    _require(not chained, 'chained entries in the crosswalk')
    _require(not occupied, 'targets held by a 2021-22 household')
    _require(set(links) <= set(current), 'a source is not a 2021-22 household')


def _read(wave, name, **kw):
    return get_dataframe(_HERE.parent / wave / 'Data' / name, **kw)


def _native_sources(*, full_roster=False):
    # The existing anti-link accessor discloses complete roster rows.
    fields = None if full_roster else [*_HH, 'membres__id', 's01q00aa', *_ANSWERS]
    return (_read('2018-19', 's00_me_ben2018.dta', columns=[*_HH, 's00q23a']),
            _read('2021-22', 's00_me_ben2021.dta', convert_categoricals=True,
                  columns=[*_HH, 's00q23a', *_FLAGS]),
            _read('2021-22', 's01_me_ben2021.dta', convert_categoricals=False, columns=fields))


def _sources():
    # An exchange of households can leave every count unchanged. Pin the
    # reviewed release via the four public sidecars, never a list of IDs.
    sources = [source_fingerprint(_HERE.parent / wave / 'Data' / f's0{section}_me_ben{year}.dta')
               for wave, year in [('2018-19', '2018'), ('2021-22', '2021')]
               for section in (0, 1)]
    digest = hashlib.sha256('\n'.join(sources).encode()).hexdigest()
    _require(digest == 'e53f56be21b8eaefa4ed96b98abdaa7cb08e2eebc2c2733d9a613b31c3ea7a9c',
             'Benin cover or roster source changed. Review the Group A ruling.')
    return (*_native_sources(),
            _read('2018-19', 's01_me_ben2018.dta', convert_categoricals=False,
                  columns=[*_HH, 's01q00a', *_ANSWERS]))


def inputs_group_a(wave):
    """The preloaded members and cover flags. Country walks the raw IDs once."""
    if wave != '2021-22':
        raise KeyError('The Benin Group A link applies to 2021-22 only')
    sources = _sources()
    rows = group_a_continuations(*sources).reset_index()
    ids = [_id_2021_22(g, m) for g, m in _pair(rows)]
    _require(len(set(ids)) == EXPECTED['group_a'], 'review the Group A continuation count')
    cover = sources[1]
    nonpanel = cover[_panel_flags(cover).eq('Non panel')]
    candidates = {_id_2021_22(g, m) for g, m in _pair(nonpanel)}
    _require(set(ids) == _m21._linked_ids() & candidates,
             'Group A evidence disagrees with the crosswalk. Review both Benin panel maps.')
    rows['t'] = wave
    rows['i'] = ids
    return rows.drop(columns='pid').set_index(['t', 'i'])


def inputs_all_preloaded_left():
    """Registered inputs of ``Benin::panel_ids::all-preloaded-left-not-linked``: every
    ``s01`` row of the 63 households the exception leaves unlinked, at ``(t, i)`` with
    their own (``E2_``) id, beside the cover's ``PanelHH`` / ``s00q07d`` / ``s00q07e``.
    Original variable names, codes as the file holds them.

    Only households PanelHH and the key would otherwise link: the roster condition
    alone (``all_preloaded_left``) also holds on 18 households that are unlinked
    anyway (81 in all on the release held at f138a3d61)."""
    cover_18, cover_21, roster_21 = _native_sources(full_roster=True)
    old = set(_pair(cover_18))
    panel = _panel_flags(cover_21).eq('Panel').to_numpy()
    pairs = _pair(cover_21)
    excepted = ({k for k, p in zip(pairs, panel) if p and k in old}
                & all_preloaded_left(roster_21))
    rows = roster_21[[k in excepted for k in _pair(roster_21)]].copy()
    cover = cover_21.assign(_k=pairs)
    cover = cover.set_index('_k')[['PanelHH', 's00q07d', 's00q07e']]
    rk = _pair(rows)
    for col in cover.columns:
        rows[col] = cover[col].reindex(rk).to_numpy()
    rows['t'] = '2021-22'
    rows['i'] = [_id_2021_22(g, m) for g, m in rk]
    return rows.set_index(['t', 'i'])


def crosswalks(links):
    """Form both Design A maps in memory, for paired review before publication."""
    updated_ids = {'2018-19': {}, '2021-22': dict(sorted(links.items()))}
    recursive_D = RecursiveDict()
    for cur, prev in updated_ids['2021-22'].items():
        recursive_D[('2021-22', cur)] = ('2018-19', prev)
    return {','.join(k): ','.join(v) for k, v in recursive_D.data.items()}, updated_ids


def write(links):
    """Write the two committed sources beside this script (GH #914)."""
    panel_ids, updated_ids = crosswalks(links)
    with open(_HERE / 'panel_ids.json', 'w') as f:
        json.dump(panel_ids, f)
    with open(_HERE / 'updated_ids.json', 'w') as f:
        json.dump(updated_ids, f)


def reviewed_links():
    """Run all regeneration checks without writing the two Design A sources."""
    links, baseline, current, counts = link(*_sources())
    _require((len(baseline), len(current)) == (8012, 8032) and counts == EXPECTED,
             'Benin panel partition changed. Review the ruling in _/CONTENTS.org.')
    return links


if __name__ == '__main__':
    links = reviewed_links()
    write(links)
    print(f"Benin 2021-22 -> 2018-19: {len(links)} links including {EXPECTED['group_a']} "
          f"Group A continuations. {EXPECTED['own_id']} households keep their own ID.")
