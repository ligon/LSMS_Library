#!/usr/bin/env python3
"""
Build panel_ids mapping for Burkina Faso.

Panel linkage exists only between the two EHCVM waves (2018-19 and 2021-22).
The 2014 EMC is a different survey program with no panel linkage.

The 2021-22 cover sheet (s00_me_bfa2021.dta) contains 3,227 panel households
with linkage variables:
  - hhid       : 2021-22 household ID (current wave)
  - hhid_EHCVM1: 2018-19 household ID (previous wave), in the SURVEY's format
  - grappe_EHCVM1, menage_EHCVM1: cluster/household from 2018-19

THE LIBRARY'S HOUSEHOLD ID DIFFERS BY WAVE (GH #460, #1240).  Each wave's
tables build ``i`` from ``(grappe, menage)`` with a different formatter:

  - 2018-19: ``2018-19/_/mapping.py:i`` == ``burkina_faso.ehcvm_i``
             = format_id(grappe) + '0' + format_id(menage, zeropadding=2)
  - 2021-22: no wave override, so the country-level ``burkina_faso.i``
             = format_id(grappe) + format_id(menage, zeropadding=3)

The two agree for menage <= 99 and diverge for a three-digit menage
(grappe=2, menage=126: ``'20126'`` in 2018-19, ``'2126'`` in 2021-22).

The survey's own ``hhid_EHCVM1`` (and ``hhid``) are in the 2021-22 form,
``grappe + menage.zfill(3)``, for all 3,227 rows.  So ``hhid_EHCVM1`` is NOT
the id the 2018-19 tables serve, and neither is any 2018-19 id built with
``zfill(3)``.  Until GH #1240 this script did exactly that: 1,108 of the 3,227
households have a three-digit 2018-19 menage, and their targets were ids that
exist in no 2018-19 table (1,088) or, worse, the id of a DIFFERENT 2018-19
household (3: target ``'90102'`` for 2018-19 household (90, 102), which is the
served id of (9, 102)); the other 17 were chain-skipped.

Both ids are therefore built here with the country's own formatters -- the
target with ``ehcvm_i``, the source with ``i`` (byte-identical to ``hhid`` for
all 3,227 rows) -- and every target is checked against the 2018-19 cover's
``ehcvm_i`` ids, as Mali's and Senegal's ``panel_ids.py`` check theirs.

A HOUSEHOLD WITH NOBODY LEFT FROM THE 2018-19 LIST IS NOT LINKED (GH #2425; maintainer,
2026-12-24, following Benin's rule).  The panel roster pre-loads the 2018-19 members and
records in ``s01q00aa`` whether each still belongs.  Of the 3,227 panel households, 14
have a pre-loaded roster in which every answer is 2 (Non), though the cover calls all 14
panel households.  They are not in ``panel_ids.json``;
``Burkina_Faso::panel_ids::all-preloaded-left-not-linked``.  That is a rule about the
list, not a finding that another family lives there: 13 of the 14 present heads are coded
"forgotten in 2018-19" (``s01q00d`` = 2).  The 8 with no pre-loaded roster stay linked:
nobody is recorded as gone.

SIX HOUSEHOLDS BY NAME (maintainer, 2026-12-24).  The people of 457-40 are those of
2018-19's (457, 96), not of (457, 85), which its cover names: it is linked to 457096.
Today's 457-42, which the cover links to 457096, has none of its people and gets an id of
its own.  The people of 166-41 fit 2018-19's (166, 96), not (166, 19), which its cover
names: it is linked to 166096.  Two hold the people of TWO 2018-19 households, and the id
follows the head: 575-101 has the head of 2018-19's (575, 31) and not that of (575, 29), which
its cover names, and 118-111 the head of (118, 49) and not that of (118, 50); they are linked to
575031 and 118049.  The people of 71-91 are those of (71, 141), and not of (71, 140), which its
cover names: it is linked to 710141; the least sure of the six with 166-41.
``Burkina_Faso::panel_ids::linked-by-people-not-number``.  So 3,212 are linked, five of them to
another number than the one on the cover.

*The 15's own id.*  ``updated_ids['2021-22']`` renames each from its raw id to
``E2_`` + that id (``'467019'`` -> ``'E2_467019'``), and ``id_walk`` applies that
to every 2021-22 table.  Dropping their entries would not do.  Three of the raw ids are
2018-19 ids: 467019 and 457042 of ANOTHER household, which a 2021-22 household is linked
to, so two would be served under one id; and 562078 of the very household it would be
unlinked from.  So a key of ``updated_ids`` is not necessarily a link: the links are
``panel_ids.json``.  No other id starts with ``E2_`` (2014, 2018-19 and the panel
component are digits; the 2021-22 cross-section starts with ``CS_``).

NO CHAIN GUARD (GH #1245).  2021-22 renumbered ``menage`` within the grappe, so a
household's 2018-19 id can be another 2021-22 household's raw id: 4021 -> 4065,
where 4065 itself moves on.  80 entries are such.  ``id_walk`` is a single-pass
rename, every id to its own target, which survives this.  It cannot survive a
target held by a household that keeps its id; ``check`` refuses that, and the
"occupied" set is the whole cover, not only the linked rows (GH #548 / #536).
"""

import json
from pathlib import Path as _Path
import sys

import pandas as pd

# GH #914: everything is resolved off THIS file, never the process's cwd, so a
# maintainer running the script from anywhere updates the tracked files.
_HERE = _Path(__file__).resolve().parent
sys.path.insert(0, str(_HERE))

from lsms_library.local_tools import get_dataframe  # noqa: E402
# Reuse the country's formatters rather than re-implementing them.
from burkina_faso import ehcvm_i, i as country_i  # noqa: E402

OLD, NEW = '2018-19', '2021-22'
PREFIX = 'E2_'
#: ``s01q00aa`` ("[NOM] est-il toujours un membre de ce ménage?"), by code.
STILL_MEMBER, GONE = 1, 2

#: 2021-22 households whose 2018-19 household is not the one the cover names, by name
#: (maintainer, 2026-12-24): the household its people are, or None for an id of its own.
LINKED_BY_PEOPLE = {
    (166, 41): (166, 96), (457, 40): (457, 96), (457, 42): None,
    # The people of two 2018-19 households live together: the id follows the head.
    (118, 111): (118, 49), (575, 101): (575, 31),
    # Judged so by reading the two rosters with the numbers in view.
    (71, 91): (71, 141),
}

#: The counts of the release this crosswalk was ruled on (``__main__`` refuses another).
EXPECTED = {'panel': 3227, 'all_preloaded_left': 14, 'no_preloaded_roster': 8,
            'relinked': 5, 'displaced': 1, 'linked': 3212, 'chained': 80}


def _require(condition, message):
    """An assertion that survives ``python -O``: these guards are the design."""
    if not condition:
        raise AssertionError(message)


def _keys(frame, columns=('grappe', 'menage')):
    return [(int(g), int(m)) for g, m in frame[list(columns)].itertuples(index=False)]


def _id_2018_19(key):
    """2018-19 household id, as ``2018-19/_/mapping.py:i`` builds it."""
    return ehcvm_i(*key)


def _id_2021_22(key):
    """2021-22 panel household id, as the country-level ``i`` builds it."""
    return country_i(pd.Series(key))


def all_preloaded_left(roster_21):
    """The 2021-22 ``(grappe, menage)`` keys whose WHOLE pre-loaded 2018-19 roster is gone.

    Registered function of ``Burkina_Faso::panel_ids::all-preloaded-left-not-linked``:
    at least one ``s01`` row answers ``s01q00aa`` and every such row answers 2 (Non).
    ``roster_21`` is ``Data/Panel/s01_me_bfa2021.dta`` read by CODE.
    """
    answered = roster_21[roster_21['s01q00aa'].notna()]
    codes = set(pd.to_numeric(answered['s01q00aa']).astype(int))
    _require(codes <= {STILL_MEMBER, GONE},
             f's01q00aa codes changed: {sorted(codes)}; review the rule')
    gone = answered['s01q00aa'].eq(GONE).groupby(
        [answered['grappe'].astype(int), answered['menage'].astype(int)]).all()
    return set(gone.index[gone])


def linked_by_people(cover_21):
    """``{2021-22 key: 2018-19 key, or None}`` for the households linked by their people
    and not by the number the cover gives; None means an id of its own.

    Registered function of ``Burkina_Faso::panel_ids::linked-by-people-not-number``.
    """
    return {k: LINKED_BY_PEOPLE[k] for k in _keys(cover_21) if k in LINKED_BY_PEOPLE}


def crosswalk(cover_18, cover_21, roster_21):
    """``(links, own, baseline, current, counts)`` from the two covers and the roster.

    ``links`` is ``{raw 2021-22 id: 2018-19 id}``, ``own`` is ``{raw id: own id}`` of the
    households that are not linked, ``baseline`` / ``current`` the raw ids of each wave.
    """
    for name, cover in (('2018-19', cover_18), ('2021-22 panel', cover_21)):
        _require(cover[['grappe', 'menage']].notna().all(axis=None)
                 and not cover.duplicated(['grappe', 'menage']).any(),
                 f'{name} cover: (grappe, menage) is not a household key')
    _require(cover_21[['grappe_EHCVM1', 'menage_EHCVM1']].notna().all(axis=None),
             'the 2021-22 panel cover has a household with no 2018-19 number')
    keys = _keys(cover_21)
    current = [_id_2021_22(k) for k in keys]
    # The survey's hhid carries the same digits; a release that changes either
    # must fail here rather than produce sources no 2021-22 table serves.
    _require(current == [str(int(h)) for h in cover_21['hhid']],
             '2021-22 country i(grappe, menage) no longer equals hhid')
    left = all_preloaded_left(roster_21)
    named = linked_by_people(cover_21)
    _require(not left & set(named), 'a household linked by name has lost its whole 2018-19 list')
    to = {**dict(zip(keys, _keys(cover_21, ('grappe_EHCVM1', 'menage_EHCVM1')))), **named,
          **dict.fromkeys(left)}
    away = sorted(k for k, then in to.items() if then and then[0] != k[0])
    _require(not away, f'linked to a household of another grappe: {away}')
    links = {c: _id_2018_19(to[k]) for k, c in zip(keys, current) if to[k]}
    own = {c: PREFIX + c for k, c in zip(keys, current) if not to[k]}
    preloaded = set(_keys(roster_21[roster_21['s01q00aa'].notna()]))
    counts = {'panel': len(keys), 'all_preloaded_left': len(left),
              'no_preloaded_roster': sum(k not in preloaded for k in keys),
              'relinked': sum(v is not None for v in named.values()),
              'displaced': sum(v is None for v in named.values()),
              'linked': len(links),
              'chained': sum(p != c and p in set(current) for c, p in links.items())}
    return links, own, [_id_2018_19(k) for k in _keys(cover_18)], current, counts


def check(links, own, baseline, current):
    """Raise AssertionError unless the crosswalk does what the docstring says."""
    base, cur = set(baseline), set(current)
    _require(len(base) == len(baseline) and len(cur) == len(current), 'two households share a raw id')
    _require(all(i.isdecimal() for i in base | cur), 'a raw id is not digits')
    _require(set(links) | set(own) == cur and not set(links) & set(own),
             'a panel household is neither linked nor unlinked, or is both')
    _require(set(links.values()) <= base, 'a target is not a 2018-19 household')
    _require(all(v == PREFIX + k for k, v in own.items()), 'an own id is not the prefixed raw id')
    # What a single pass cannot survive: a target held by a household that keeps its id.
    rename = {**links, **own}
    held = sorted(p for c, p in links.items() if p != c and rename.get(p, p) == p and p in cur)
    _require(not held, f'{len(held)} targets are held by a 2021-22 household that keeps '
                       f'its id; a single-pass rename would merge them: {held[:5]}')
    served = {rename[i] for i in cur}
    _require(len(served) == len(cur), 'two 2021-22 households are served under one id')
    stray = (served - set(links.values())) & base
    _require(not stray, f'{len(stray)} 2021-22 households outside the crosswalk are served '
                        f'under a 2018-19 id: {sorted(stray)[:5]}')


def check_names(current):
    """Raise AssertionError if a household named in this script is not in 2021-22."""
    absent = {_id_2021_22(k) for k in LINKED_BY_PEOPLE} - set(current)
    _require(not absent, f'named in this script, but no 2021-22 household: {sorted(absent)}')


def _sources():
    data = _HERE.parent
    return (get_dataframe(data / OLD / 'Data' / 's00_me_bfa2018.dta'),
            get_dataframe(data / NEW / 'Data' / 'Panel' / 's00_me_bfa2021.dta'),
            get_dataframe(data / NEW / 'Data' / 'Panel' / 's01_me_bfa2021.dta',
                          convert_categoricals=False))


def _inputs(wanted, cover_21, roster_21):
    """Every 2021-22 ``s01`` row of the ``wanted`` households, at ``(t, i)`` with the raw id
    (``Country.derivation_inputs`` re-keys it), beside the cover's panel answers.  Original
    variable names, codes as the file holds them.  One computed column: ``head_s01q00d``,
    the present head's own ``s01q00d``, on every row of the household."""
    rows = roster_21[[k in wanted for k in _keys(roster_21)]].copy()
    cover = cover_21.set_index(pd.Index(_keys(cover_21), tupleize_cols=False))
    keys = _keys(rows)
    for col in ('hhid_EHCVM1', 'grappe_EHCVM1', 'menage_EHCVM1', 's00q07d', 's00q07e', 's00q08'):
        rows[col] = cover[col].reindex(pd.Index(keys, tupleize_cols=False)).to_numpy()
    head = rows[rows['s01q02'].eq(1) & rows['s01q00aa'].ne(GONE)]
    head = dict(zip(_keys(head), head['s01q00d']))
    rows['head_s01q00d'] = [head.get(k, float('nan')) for k in keys]
    rows['t'] = NEW
    rows['i'] = [_id_2021_22(k) for k in keys]
    return rows.set_index(['t', 'i'])


def inputs_all_preloaded_left():
    """Registered inputs: the 2021-22 rosters of the 14 households with nobody left from
    the 2018-19 list."""
    _, cover_21, roster_21 = _sources()
    return _inputs(all_preloaded_left(roster_21), cover_21, roster_21)


def inputs_linked_by_people():
    """Registered inputs: the 2021-22 rosters of the six of ``LINKED_BY_PEOPLE``, and the 2018-19
    rosters of the households their covers name and of those they are linked to."""
    _, cover_21, roster_21 = _sources()
    people = linked_by_people(cover_21)
    now = _inputs(people, cover_21, roster_21)
    then = get_dataframe(_HERE.parent / OLD / 'Data' / 's01_me_bfa2018.dta',
                         convert_categoricals=False)
    named = set(_keys(now, ('grappe_EHCVM1', 'menage_EHCVM1'))) | set(filter(None, people.values()))
    then = then[[k in named for k in _keys(then)]].copy()
    then['t'] = OLD
    then['i'] = [_id_2018_19(k) for k in _keys(then)]
    return pd.concat([then.set_index(['t', 'i']), now])


def write(links, own):
    """Write the two committed sources beside this script (GH #914)."""
    with open(_HERE / 'panel_ids.json', 'w') as f:
        json.dump({f'{NEW},{c}': f'{OLD},{p}' for c, p in links.items()}, f)
    with open(_HERE / 'updated_ids.json', 'w') as f:
        json.dump({OLD: {}, NEW: {**links, **own}}, f)


if __name__ == '__main__':
    links, own, baseline, current, counts = crosswalk(*_sources())
    check(links, own, baseline, current)
    check_names(current)
    _require(counts == EXPECTED,
             f'the release no longer gives the counts the crosswalk was ruled on: {counts} '
             f'against {EXPECTED}; review the rule (_/CONTENTS.org) before updating EXPECTED')
    write(links, own)
    print(f"Burkina Faso 2021-22 -> 2018-19: {len(links)} linked ({counts['chained']} onto an "
          f"id another 2021-22 household moves off), {len(own)} not linked and given an id "
          f"of their own")
