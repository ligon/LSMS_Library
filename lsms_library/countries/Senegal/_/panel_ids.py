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
     ``Senegal::panel_ids::linked-by-people-not-number``.  Or NOT LINKED, by name, where
     they are not its people: 276005, though the roster records its one listed person as
     still there.  ``Senegal::panel_ids::other-people-not-linked``.  Otherwise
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

A household with a NEW number (its ``(grappe, menage)`` is not in 2018-19) is a household of its
own, but for ten, which are LINKED by name.  Their covers say that they were interviewed in
2018-19 (``s00q07d``) and live in the same dwelling (``s00q07e``), and also "Nouveau Ménage"; the
survey gives no 2018-19 number, and their people are those of a 2018-19 household of the grappe
that is not in 2021-22.  They were found by comparing the people, in three groups of unequal
strength (``FOUND_BY_PEOPLE``; ``_/CONTENTS.org`` has the rule, and how often it is wrong).
``Senegal::panel_ids::found-by-people-linked``.

Counts (``__main__`` refuses a release that gives others):

  by name, to another number (two Menage Panel)         3  -> linked
  by name, other people (Menage Panel)                  1  -> own id
  Menage Panel, key recurs, the others              6,124  -> linked
  Nouveau Ménage, key recurs, the others              304
    some pre-loaded member still there                  225  -> linked
    every pre-loaded member gone                         69  -> own id
    no pre-loaded member                                  6  -> own id
    no pre-loaded member, linked by name                  4  -> linked
  Nouveau Ménage, new key, linked by name              10  -> linked
  Nouveau Ménage, new key, the others                 678  -> already an id of its own

THE UNLINKED HOUSEHOLDS' ID.  ``updated_ids['2021-22']`` renames each of the 76
from the raw id it shares with a 2018-19 household to ``E2_`` + that id
(``'4007'`` -> ``'E2_4007'``).  ``id_walk`` applies that map to every table of the
wave, YAML and script alike, so the new id cannot differ between tables; no
formatter changes.  Three consequences:

  - **A key of ``updated_ids`` is not a link.**  The links are ``panel_ids.json``,
    which has 6,366 entries; the 76 are not in it.
  - A single wave's own frame (``Country('Senegal')['2021-22'].housing()``) carries
    raw ids, before the walk, as in every panel country.
  - ``id_walk`` (single pass, GH #1245) tells a raw frame from a walked one by the 87 raw
    ids that nobody is served under (the 76, ``404003`` and the ten new numbers) and the 87
    served ids that are nobody's raw one.  585003 and 585010 are both, so a 2021-22 frame that holds one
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
#: Not linked, by name, though the roster records a member of 2018-19 as still there
#: (maintainer, 2026-12-24): none of the people is one of that household's.
OTHER_PEOPLE = ((276, 5),)
#: 2021-22 households with a new number whose people are a 2018-19 household that nobody was
#: linked to, by name (maintainer, 2026-12-24): ``{2021-22 key: 2018-19 key}``, in three groups,
#: the strongest evidence first.
FOUND_BY_PEOPLE = {
    # Passes the written rule (bench/ehcvm_people_search.py, _/CONTENTS.org).
    'passes_rule': {(84, 13): (84, 2), (105, 14): (105, 5), (115, 13): (115, 8),
                    (456, 14): (456, 9), (571, 14): (571, 5), (577, 13): (577, 9)},
    # Does not, but judged the same household by a reader to whom the numbers were not shown.
    'read_unseen': {(316, 13): (316, 11), (421, 13): (421, 10)},
    # Judged so with the numbers in view only: the weakest.
    'read_openly': {(446, 13): (446, 10), (446, 14): (446, 8)},
}
#: Households without a pre-loaded roster that are linked by name (maintainer, 2026-12-24).
LINKED_BY_NAME = frozenset({(368, 3), (368, 6), (495, 5), (539, 8)})

#: The counts of the release this crosswalk was ruled on (``__main__`` refuses another).
EXPECTED = {'linked_by_people': 3, 'other_people': 1, 'panel': 6124, 'members_remain': 225,
            'all_preloaded_left': 69, 'no_preloaded_roster': 6, 'linked_by_name': 4,
            'found_by_people': 10, 'new_key': 678, 'linked': 6366}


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


def other_people(cover_21):
    """The 2021-22 keys that are not linked because their people are others, by name.

    Registered function of ``Senegal::panel_ids::other-people-not-linked``.
    """
    return {k for k in _keys(cover_21) if k in OTHER_PEOPLE}


def found_by_people(cover_21):
    """``{2021-22 key: 2018-19 key}`` of the households with a new number that are linked by name.

    Registered function of ``Senegal::panel_ids::found-by-people-linked``.
    """
    named = {now: then for group in FOUND_BY_PEOPLE.values() for now, then in group.items()}
    return {k: named[k] for k in _keys(cover_21) if k in named}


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
    named, others = linked_by_people(cover_21), other_people(cover_21)
    found = found_by_people(cover_21)
    if found:
        said = set(_keys(cover_21[cover_21['s00q07d'].astype('string').eq('Oui').fillna(False)]))
        wrong = sorted(k for k in found if k in old or k not in said or k not in remain)
        _require(not wrong, f'linked by name, but its number is a 2018-19 one, its cover does not say '
                            f'"interviewed in 2018-19", or nobody is "still a member": {wrong}')
    out = {c: [] for c in ('linked_by_people', 'other_people', 'panel', 'members_remain',
                           'all_preloaded_left', 'no_preloaded_roster', 'linked_by_name',
                           'found_by_people', 'new_key')}
    for key, f in zip(_keys(cover_21), flag):
        if key not in old:
            _require(f == NOUVEAU, f'{key} is flagged {PANEL} but is no 2018-19 household')
            out['found_by_people' if key in found else 'new_key'].append(key)
        elif key in named:
            out['linked_by_people'].append(key)
        elif key in others:
            _require(key in remain, f'{key}, not linked by name, has nobody still there anyway')
            out['other_people'].append(key)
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
    to.update(linked_by_people(cover_21) | found_by_people(cover_21))
    unlinked = {k for c in ('all_preloaded_left', 'no_preloaded_roster', 'other_people')
                for k in classes[c]}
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
    by_name = [LINKED_BY_PEOPLE, *FOUND_BY_PEOPLE.values()]
    _require(all(k[0] == v[0] for names in by_name for k, v in names.items()),
             'a household is linked by its people to one of another grappe')
    named = {_id(k): _id(v) for names in by_name for k, v in names.items() if _id(k) in cur}
    _require({k: v for k, v in links.items() if k != v} == named,
             'a link is not the same (grappe, menage), nor one of LINKED_BY_PEOPLE or FOUND_BY_PEOPLE')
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


def check_names(current):
    """Raise AssertionError if a household named in this script is not in 2021-22."""
    absent = {_id(k) for names in (LINKED_BY_PEOPLE, OTHER_PEOPLE, *FOUND_BY_PEOPLE.values())
              for k in names} - set(current)
    _require(not absent, f'named in this script, but no 2021-22 household: {sorted(absent)}')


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
    return pd.concat([_roster_18(set(LINKED_BY_PEOPLE) | set(LINKED_BY_PEOPLE.values())),
                      _inputs('linked_by_people')])


def inputs_other_people():
    """Registered inputs: the 2021-22 roster of 276-5, and the 2018-19 rosters of its number and of
    276-2, where most of its people are found."""
    return pd.concat([_roster_18({*OTHER_PEOPLE, (276, 2)}), _inputs('other_people')])


def inputs_found_by_people():
    """Registered inputs: the ten households' 2021-22 rosters and the 2018-19 rosters of the
    households they are linked to.  A second computed column, ``evidence``, is the group of
    ``FOUND_BY_PEOPLE``."""
    group = {_id(k): name for name, names in FOUND_BY_PEOPLE.items()
             for pair in names.items() for k in pair}
    rows = pd.concat([_roster_18({v for names in FOUND_BY_PEOPLE.values() for v in names.values()}),
                      _inputs('found_by_people')])
    rows['evidence'] = [group[i] for i in rows.index.get_level_values('i')]
    return rows


def _roster_18(keys):
    """The 2018-19 ``s01`` rows of the households ``keys``, at ``(t, i)``."""
    then = _read(OLD, 's01_me_sen2018.dta', convert_categoricals=False)
    then = then[[k in keys for k in _keys(then)]].copy()
    then['t'] = OLD
    then['i'] = [_id(k) for k in _keys(then)]
    return then.set_index(['t', 'i'])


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
    check_names(current)
    _require(counts == EXPECTED,
             f'the release no longer gives the counts the crosswalk was ruled on: {counts} '
             f'against {EXPECTED}; review the rule (_/CONTENTS.org) before updating EXPECTED')
    write(links, own)
    print(f"EHCVM 2021-22 -> 2018-19: {len(links)} households linked "
          f"({counts['linked_by_people'] + counts['found_by_people']} to another number), "
          f"{len(own)} on a 2018-19 "
          f"key given an id of their own")
