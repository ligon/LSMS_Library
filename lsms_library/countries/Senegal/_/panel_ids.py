#!/usr/bin/env python3
"""Build Senegal's panel crosswalk: EHCVM-2 2021-22 -> EHCVM-1 2018-19.

Regenerate with ``make panel-ids`` and review the diff; the two JSON files are
committed sources, never build products (GH #914).

THE IDS.  Both waves build ``i`` as ``senegal.i(grappe, menage)``, so a
``(grappe, menage)`` that recurs is one id string in both.  The 2021-22 cover
records no 2018-19 number of its own (no ``s00q07f1`` / ``s00q07f2``): where a
2021-22 household is a 2018-19 household, its 2018-19 id is its own id, and the
link is an identity.  Until 2026-12-24 the crosswalk listed only the 6,127
households the cover flags ``PanelHH = "Menage Panel"``, but 305 flagged
``"Nouveau Ménage"`` sit on a 2018-19 key and were served under that household's
id without being listed (GH #2425).

THE RULE (maintainer, 2026-12-24).  A 2021-22 household whose ``(grappe, menage)`` is
a 2018-19 household is

  0. LINKED TO ANOTHER NUMBER, by name, where its people are another 2018-19 household's:
     585003 and 585010 changed places, and 404003 is 2018-19's 404012.
     ``Senegal::panel_ids::linked-by-people-not-number``.  Otherwise
  1. LINKED if the cover flags it ``Menage Panel`` (3 would override; it meets none);
  2. LINKED if the cover flags it ``Nouveau Ménage`` but its 2021-22 roster says at
     least one pre-loaded 2018-19 member is still a member (``s01q00aa`` = 1).  The
     flag follows the head (the 2018-19 head has left 93% of the 305); here others
     stayed, and 206 of the 225 say they are in the same dwelling.  These stay linked FOR NOW: which
     household continues the old one is the global policy of GH #2430.
     ``Senegal::panel_ids::nouveau-menage-members-remain-linked``;
  3. NOT LINKED if every pre-loaded 2018-19 member is recorded as gone (``s01q00aa``
     = 2 on every answered row): Benin's rule.  It is a rule about the list, not a
     finding that another family lives there: 14 of the 69 present heads are coded
     "forgotten in 2018-19" (``s01q00d`` = 2), 16 new, and 39 were not asked.
     ``Senegal::panel_ids::all-preloaded-left-not-linked``;
  4. NOT LINKED if it is a ``Nouveau Ménage`` whose roster has no pre-loaded member
     at all (``s01q00aa`` blank on every row): nothing in the survey says that
     anybody from 2018-19 remains.
     ``Senegal::panel_ids::no-preloaded-roster-not-linked``.  Four households are LINKED
     by name all the same, 495005, 368003, 368006 and 539008: their people resemble the
     2018-19 household's (maintainer, 2026-12-24, after seeing the ten).
     ``Senegal::panel_ids::no-preloaded-roster-linked-by-name``.

Counts (``__main__`` refuses a release that gives others):

  by name, to another number (two Menage Panel)         3  -> linked
  Menage Panel, key recurs, the others              6,125  -> linked
  Nouveau Ménage, key recurs, the others              304
    some pre-loaded member still there                  225  -> linked
    every pre-loaded member gone                         69  -> own id
    no pre-loaded member                                  6  -> own id
    no pre-loaded member, linked by name                  4  -> linked
  Nouveau Ménage, new key                             688  -> already an id of its own

THE UNLINKED HOUSEHOLDS' ID.  ``updated_ids['2021-22']`` renames each of the 75
from the raw id it shares with a 2018-19 household to ``E2_`` + that id
(``'4007'`` -> ``'E2_4007'``).  ``id_walk`` applies that map to every table of the
wave, YAML and script alike, so the new id cannot differ between tables; no
formatter changes.  Three consequences:

  - **A key of ``updated_ids`` is not a link.**  The links are ``panel_ids.json``,
    which has 6,357 entries; the 75 are not in it.
  - A single wave's own frame (``Country('Senegal')['2021-22'].housing()``) carries
    raw ids, before the walk, as in every panel country.
  - ``id_walk`` (single pass, GH #1245) tells a raw frame from a walked one by the 76 raw
    ids that nobody is served under (the 75 and ``404003``) and the 76 served ids that
    are nobody's raw one.  585003 and 585010 are both, so a 2021-22 frame that holds one
    of these two and none of those is refused (``IdWalkError``), never guessed.  No table
    is like that.

``check`` asserts that no raw id starts with ``E2_``, that all served ids differ, and
that no 2021-22 household outside ``panel_ids.json`` is served under a 2018-19 id.
"""

import json
from pathlib import Path as _Path
import sys

import pandas as pd

# GH #914: everything is resolved off THIS file, never the process's cwd, so a
# maintainer running the script from anywhere updates the tracked files.
_HERE = _Path(__file__).resolve().parent
sys.path.insert(0, str(_HERE))

from lsms_library.local_tools import RecursiveDict, get_dataframe  # noqa: E402
from senegal import i as senegal_i  # noqa: E402

OLD, NEW = '2018-19', '2021-22'
#: Prefix of an unlinked household's own 2021-22 id, as in Benin, Togo,
#: Guinea-Bissau and Cote d'Ivoire.  Raw ids are digits only.
PREFIX = 'E2_'
PANEL, NOUVEAU = 'Menage Panel', 'Nouveau Ménage'
#: ``s01q00aa`` ("[NOM] est-il toujours un membre de ce ménage?"), by code.
STILL_MEMBER, GONE = 1, 2
#: 2021-22 households whose people are another 2018-19 household's than the one of the
#: same number (maintainer, 2026-12-24): ``{2021-22 key: 2018-19 key}``.
LINKED_BY_PEOPLE = {(404, 3): (404, 12), (585, 3): (585, 10), (585, 10): (585, 3)}
#: Households without a pre-loaded roster that are linked by name (maintainer, 2026-12-24).
LINKED_BY_NAME = frozenset({(368, 3), (368, 6), (495, 5), (539, 8)})

#: The counts of the release this crosswalk was ruled on (``__main__`` refuses another).
EXPECTED = {'linked_by_people': 3, 'panel': 6125, 'members_remain': 225,
            'all_preloaded_left': 69, 'no_preloaded_roster': 6, 'linked_by_name': 4,
            'new_key': 688, 'linked': 6357}


def _require(condition, message):
    """An assertion that survives ``python -O``: these guards are the design."""
    if not condition:
        raise AssertionError(message)


def _keys(frame):
    return [(int(g), int(m)) for g, m in frame[['grappe', 'menage']].itertuples(index=False)]


def _id(key):
    return senegal_i(pd.Series(key))


def _members(roster_21):
    """Per ``(grappe, menage)``: pre-loaded members answered for, and still members."""
    codes = set(pd.to_numeric(roster_21['s01q00aa'].dropna()).astype(int))
    _require(codes <= {STILL_MEMBER, GONE},
             f's01q00aa codes changed: {sorted(codes)}; review the rule')
    by = [roster_21['grappe'].astype(int), roster_21['menage'].astype(int)]
    return pd.DataFrame({
        'preloaded': roster_21['s01q00aa'].notna().groupby(by).sum(),
        'stay': roster_21['s01q00aa'].eq(STILL_MEMBER).groupby(by).sum()})


def all_preloaded_left(roster_21):
    """The 2021-22 ``(grappe, menage)`` keys whose WHOLE pre-loaded 2018-19 roster is gone.

    Registered function of ``Senegal::panel_ids::all-preloaded-left-not-linked``, which
    leaves out ``LINKED_BY_PEOPLE``: at least one ``s01`` row answers ``s01q00aa`` and
    every such row answers 2 (Non).
    ``roster_21`` is ``s01_me_sen2021.dta`` read by CODE.
    """
    n = _members(roster_21)
    return set(n.index[(n['preloaded'] > 0) & (n['stay'] == 0)])


def members_remain(roster_21):
    """The keys with at least one pre-loaded member still there (``s01q00aa`` = 1).

    Registered function of ``Senegal::panel_ids::nouveau-menage-members-remain-linked``.
    """
    n = _members(roster_21)
    return set(n.index[n['stay'] > 0])


def no_preloaded_roster(cover_21, roster_21):
    """The keys of the 2021-22 cover with no pre-loaded member (``s01q00aa`` all blank).

    Registered function of ``Senegal::panel_ids::no-preloaded-roster-not-linked``, which
    leaves out ``LINKED_BY_NAME``.
    """
    n = _members(roster_21)
    return set(_keys(cover_21)) - set(n.index[n['preloaded'] > 0])


def linked_by_name(cover_21, roster_21):
    """The households without a pre-loaded roster that are linked by name.

    Registered function of ``Senegal::panel_ids::no-preloaded-roster-linked-by-name``.
    """
    return no_preloaded_roster(cover_21, roster_21) & LINKED_BY_NAME


def linked_by_people(cover_21):
    """``{2021-22 key: 2018-19 key}`` of the households linked by their people and not by
    their number.

    Registered function of ``Senegal::panel_ids::linked-by-people-not-number``.
    """
    return {k: LINKED_BY_PEOPLE[k] for k in _keys(cover_21) if k in LINKED_BY_PEOPLE}


def classify(cover_18, cover_21, roster_21):
    """``{class: [2021-22 key, ...]}`` for every household of the 2021-22 cover."""
    for wave, cover in ((OLD, cover_18), (NEW, cover_21)):
        _require(cover[['grappe', 'menage']].notna().all(axis=None), f'{wave} cover: blank key')
        _require(not cover.duplicated(['grappe', 'menage']).any(),
                 f'{wave} cover: (grappe, menage) is not a household key')
    flag = cover_21['PanelHH'].astype('string').str.strip()
    _require(bool(flag.notna().all()) and set(flag) == {PANEL, NOUVEAU},
             f'PanelHH vocabulary changed: {sorted(flag.dropna().unique())}; review the rule')
    old = set(_keys(cover_18))
    left, remain = all_preloaded_left(roster_21), members_remain(roster_21)
    named = linked_by_people(cover_21)
    out = {c: [] for c in ('linked_by_people', 'panel', 'members_remain',
                           'all_preloaded_left', 'no_preloaded_roster', 'linked_by_name',
                           'new_key')}
    for key, f in zip(_keys(cover_21), flag):
        if key not in old:
            _require(f == NOUVEAU, f'{key} is flagged {PANEL} but is no 2018-19 household')
            out['new_key'].append(key)
        elif key in named:
            out['linked_by_people'].append(key)
        elif key in left:
            out['all_preloaded_left'].append(key)
        elif f == PANEL:
            out['panel'].append(key)
        elif key in remain:
            out['members_remain'].append(key)
        else:
            out['linked_by_name' if key in LINKED_BY_NAME else 'no_preloaded_roster'].append(key)
    return out


def crosswalk(cover_18, cover_21, roster_21):
    """``(links, own, baseline, current, counts)``: ``{raw 2021-22 id: 2018-19 id}`` of
    the linked households, ``{raw id: own id}`` of the unlinked ones on a 2018-19 key,
    the raw ids of each cover, and the counts of each class."""
    classes = classify(cover_18, cover_21, roster_21)
    to = {k: k for c in ('panel', 'members_remain', 'linked_by_name') for k in classes[c]}
    to.update(linked_by_people(cover_21))
    unlinked = set(classes['all_preloaded_left']) | set(classes['no_preloaded_roster'])
    links = {_id(k): _id(to[k]) for k in _keys(cover_21) if k in to}
    own = {_id(k): PREFIX + _id(k) for k in _keys(cover_21) if k in unlinked}
    counts = {c: len(v) for c, v in classes.items()}
    counts['linked'] = len(links)
    baseline, current = [[_id(k) for k in _keys(c)] for c in (cover_18, cover_21)]
    return links, own, baseline, current, counts


def check(links, own, baseline, current):
    """Raise AssertionError unless the crosswalk does what the docstring says."""
    base, cur = set(baseline), set(current)
    _require(len(base) == len(baseline) and len(cur) == len(current), 'two households share a raw id')
    _require(all(i.isdecimal() for i in base | cur), 'a raw id is not digits only')
    _require(set(links) | set(own) <= cur and not set(links) & set(own),
             'a crosswalk key is no 2021-22 household, or is both linked and unlinked')
    named = {_id(k): _id(v) for k, v in LINKED_BY_PEOPLE.items() if _id(k) in cur}
    _require({k: v for k, v in links.items() if k != v} == named,
             'a link is not the same (grappe, menage), nor one of LINKED_BY_PEOPLE')
    _require(set(links.values()) <= base, 'a target is not a 2018-19 household')
    _require(all(v == PREFIX + k for k, v in own.items()), 'an own id is not the prefixed raw id')
    rename = {**links, **own}
    served = {rename.get(i, i) for i in cur}
    _require(len(served) == len(cur), 'two 2021-22 households are served under one id')
    stray = (served - set(links.values())) & base
    _require(not stray, f'{len(stray)} 2021-22 households outside the crosswalk are served '
                        f'under a 2018-19 id: {sorted(stray)[:5]}')


def _read(wave, name, **kw):
    return get_dataframe(_HERE.parent / wave / 'Data' / name, **kw)


def _sources():
    return (_read(OLD, 's00_me_sen2018.dta'),
            _read(NEW, 's00_me_sen2021.dta', convert_categoricals=True),
            _read(NEW, 's01_me_sen2021.dta', convert_categoricals=False))


def _inputs(name):
    """Every 2021-22 ``s01`` row of one class of households, at ``(t, i)`` with the raw
    id (``Country.derivation_inputs`` re-keys it), beside the cover's ``PanelHH``,
    ``s00q07d`` and ``s00q07e``.  Original variable names, codes as the file holds them.
    One computed column: ``head_s01q00d``, the present head's own ``s01q00d``, on every row
    of the household."""
    cover_18, cover_21, roster_21 = _sources()
    wanted = set(classify(cover_18, cover_21, roster_21)[name])
    rows = roster_21[[k in wanted for k in _keys(roster_21)]].copy()
    cover = cover_21.set_index(pd.Index(_keys(cover_21), tupleize_cols=False))
    keys = _keys(rows)
    for col in ('PanelHH', 's00q07d', 's00q07e'):
        rows[col] = cover[col].reindex(pd.Index(keys, tupleize_cols=False)).to_numpy()
    head = rows[rows['s01q02'].eq(1) & rows['s01q00aa'].ne(GONE)]
    head = dict(zip(_keys(head), head['s01q00d']))
    rows['head_s01q00d'] = [head.get(k, float('nan')) for k in keys]
    rows['t'] = NEW
    rows['i'] = [_id(k) for k in keys]
    return rows.set_index(['t', 'i'])


def inputs_all_preloaded_left():
    """Registered inputs: the ``s01`` rows of the 69 unlinked households with nobody left
    from the 2018-19 list."""
    return _inputs('all_preloaded_left')


def inputs_no_preloaded_roster():
    """Registered inputs: the ``s01`` rows of the 6 unlinked households with no pre-loaded roster."""
    return _inputs('no_preloaded_roster')


def inputs_linked_by_name():
    """Registered inputs: the ``s01`` rows of the 4 households linked by name."""
    return _inputs('linked_by_name')


def inputs_linked_by_people():
    """Registered inputs: the 2021-22 rosters of 404-3, 585-3 and 585-10, and the 2018-19
    rosters of the same numbers and of 404-12."""
    now = _inputs('linked_by_people')
    then = _read(OLD, 's01_me_sen2018.dta', convert_categoricals=False)
    wanted = set(LINKED_BY_PEOPLE) | set(LINKED_BY_PEOPLE.values())
    then = then[[k in wanted for k in _keys(then)]].copy()
    then['t'] = OLD
    then['i'] = [_id(k) for k in _keys(then)]
    return pd.concat([then.set_index(['t', 'i']), now])


def inputs_members_remain():
    """Registered inputs: the ``s01`` rows of the 225 ``Nouveau Ménage`` kept linked."""
    return _inputs('members_remain')


def write(links, own):
    """Write the two committed sources beside this script (GH #914)."""
    recursive_D = RecursiveDict()
    for cur, prev in links.items():
        recursive_D[(NEW, cur)] = (OLD, prev)
    with open(_HERE / 'panel_ids.json', 'w') as f:
        json.dump({','.join(k): ','.join(v) for k, v in recursive_D.data.items()}, f)
    with open(_HERE / 'updated_ids.json', 'w') as f:
        json.dump({OLD: {}, NEW: {**links, **own}}, f)


if __name__ == '__main__':
    links, own, baseline, current, counts = crosswalk(*_sources())
    check(links, own, baseline, current)
    _require(counts == EXPECTED,
             f'the release no longer gives the counts the crosswalk was ruled on: {counts} '
             f'against {EXPECTED}; review the rule (_/CONTENTS.org) before updating EXPECTED')
    write(links, own)
    print(f"EHCVM 2021-22 -> 2018-19: {len(links)} households linked "
          f"({counts['linked_by_people']} to another number), {len(own)} on a 2018-19 "
          f"key given an id of their own")
