#!/usr/bin/env python3
"""Build Mali panel_ids + updated_ids for the EHCVM panel.

Mali has four waves: 2014-15 EACI, 2017-18 EACI, 2018-19 EHCVM,
2021-22 EHCVM. Only the two EHCVM waves are panel-linked; EACI
and EHCVM are different survey programs with no household overlap.
The EACI ids carry an 'EACI14_' or 'EACI17_' prefix (mali.eaci14_i,
mali.eaci17_i, GH #1494), so they share no string with the EHCVM ids this
script reads or with each other.  2014-15 and 2017-18 are not linked: they
visit the same EAs, with households selected afresh (CONTENTS.org).

What the 2021-22 cover (``s00_me_mli2021.dta``, 6,143 households) says
(counted again 2026-12-24, GH #2425):

- ``PanelHH``: 5,023 ``'Oui'``, 1,120 ``'Non'``.
- ``s00q07f2``, the number the household had in 2018-19, is filled on 5,392:
  exactly the covers of a "ménage sélectionné" (``s00q08``).  5,007 of them are
  ``'Oui'`` and 385 ``'Non'``.  5,144 state their own number and 248 another one
  (100 ``'Oui'``, 148 ``'Non'``).  Only 3,042 of the 5,392 also give the grappe
  (``s00q07f1``).

===============================  =====  ==========  =======
``PanelHH`` = ``'Oui'``          own    another     none
===============================  =====  ==========  =======
number and grappe filled         2,986          11
number only                      1,921          89
no number                                                16
===============================  =====  ==========  =======

*What a stated number is worth.*  Little without the flag.  Matching the people of the
2018-19 household a cover names with today's (sex, birth year within one year):

- own number, ``'Oui'``: 54% of the people found (4,907 households);
- another number: 26% (99 ``'Oui'``) and 21% (148 ``'Non'``);
- own number, ``'Non'``: 15% (236), as many as in two unrelated households of a grappe
  (16%).  The number is then that of the household being replaced, not an answer.

So the script links a flagged household to its OWN number, and to another one only by name,
where the people decide (maintainer, 2026-12-24):

1. ``LINKED_BY_PEOPLE``: 21 households have the people of another number, 19 of them of
   the one their cover states.  Two more fit nobody and are not linked: 684-1, and
   1084-12, whose people are today's 1084-10.
2. ``OWN_AGAINST_FLAG``: nine flagged ``'Non'`` have the people of their own number.
3. ``OTHER_PEOPLE`` and ``OTHER_PEOPLE_STILL_THERE``: twelve flagged ``'Oui'`` are other people
   and are not linked.  In eleven the roster records nobody as still a member; in 45-2 it
   records two, whose sexes and ages are not those of 2018-19.
4. The other flagged ones go by their own number, 83 of them although the cover states
   another: the people settle it for few of these.  Left out are 244-8 and 705-2, whose cover
   states another number and its grappe, which the people do not confirm; and 515-12, whose
   own number has no 2018-19 household.
5. ``FOUND_BY_PEOPLE``: six more flagged ``'Non'`` have the people of a 2018-19 household that
   nobody was linked to, two of them of their own number.  The cover says "not interviewed in
   2018/2019" of all six, and "same dwelling" (``s00q07e``); the number it states is the one
   they are linked to for 196-10 only.  The link rests on the people, and the maintainer decided it
   knowing this (2026-12-24).  They were found by comparing the people of every household
   without a link (``_/CONTENTS.org`` has the rule, and how often it is wrong).

So 5,029 households are linked, 5,004 of them under their own number, and 1,114 are not.  (23
linked ones are flagged ``'Non'``, and 17 flagged ``'Oui'`` are not linked.)  No two may be linked
to one 2018-19 household, and none to one of another grappe.  (Until 2026-12-24 it also
left out every link to a number that is in use in 2021-22, GH #536.  Since GH #1494 every
raw 2021-22 id has a prefix, so such a link cannot collide with the household that has the
number today.)

The ID construction uses Mali's ``i()`` formatter from
``mali.py``: ``format_id(grappe) + '0' + format_id(menage, zp=2)``.
For ``(grappe=1, menage=1)`` this gives ``'1001'``; for
``(grappe=74, menage=12)`` it gives ``'74012'``. Matches what
the 2018-19 raw formatter emits.  The 2021-22 raw formatter adds EHCVM21_;
only already-approved links are mapped back to these bare targets (GH1494).  So today's
1145-12, which is not linked, keeps ``EHCVM21_1145012`` beside today's 1145-10, served
as ``1145012``.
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
from mali import i as mali_i, EHCVM21_PREFIX  # noqa: E402

OLD, NEW = '2018-19', '2021-22'

#: 2021-22 households whose 2018-19 household is not the one of the same number, by name
#: (maintainer, 2026-12-24, GH #2425).  ``{(grappe, menage) now: (grappe, menage) then}``;
#: ``None``: not linked.
LINKED_BY_PEOPLE = {
    (25, 6): (25, 8), (39, 5): (39, 6), (105, 9): (105, 12), (105, 12): (105, 11),
    (112, 1): (112, 9), (112, 9): (112, 10), (150, 10): (150, 12), (164, 8): (164, 12),
    (244, 9): (244, 10), (249, 5): (249, 12), (309, 8): (309, 9), (309, 9): (309, 10),
    (488, 3): (488, 4), (505, 8): (505, 10), (660, 7): (660, 8), (684, 1): None,
    (705, 5): (705, 7), (740, 9): (740, 10), (740, 10): (740, 9), (910, 5): (910, 6),
    (1084, 10): (1084, 12), (1084, 12): None, (1145, 10): (1145, 12),
}

#: Flagged ``'Non'``, but their people are those of their own number (maintainer, same day).
OWN_AGAINST_FLAG = frozenset({(99, 2), (144, 6), (270, 6), (271, 8), (1225, 4), (1225, 6),
                              (1226, 5), (1229, 4), (1229, 6)})

#: Flagged ``'Oui'``, but other people than those of their number, and nobody is recorded as still
#: a member: not linked (maintainer, same day).
OTHER_PEOPLE = frozenset({(27, 10), (95, 4), (423, 11), (630, 12), (668, 9), (688, 5), (810, 6),
                          (810, 9), (932, 2), (1129, 6), (1129, 11)})

#: The same, although the roster records two of 2018-19 as still members (maintainer, same day).
OTHER_PEOPLE_STILL_THERE = frozenset({(45, 2)})

#: Flagged ``'Non'``, but their people are a 2018-19 household's that nobody was linked to (maintainer,
#: same day): ``{(grappe, menage) now: (grappe, menage) then}``, the strongest evidence first.
FOUND_BY_PEOPLE = {
    # Passes the written rule (bench/ehcvm_people_search.py, _/CONTENTS.org).
    'passes_rule': {(144, 5): (144, 1), (196, 10): (196, 10), (461, 7): (461, 11),
                    (781, 2): (781, 4)},
    # Does not, but judged the same household by a reader to whom the numbers were not shown.
    'read_unseen': {(461, 2): (461, 7), (1059, 1): (1059, 1)},
}

#: The counts of the release this crosswalk was ruled on (``__main__`` refuses another).  They do not
#: see a wrong target that keeps them (25-10 for 25-6): the tests, and the checksum of ``updated_ids.json``
#: they pin, do.
EXPECTED = {'linked': 5029, 'by_people': 21, 'against_flag': 9, 'found_by_people': 6,
            'other_people': 12, 'not_confirmed': 2}


def _canonical_i(grappe, menage) -> str | None:
    """BARE id, in which the links are decided; ``write`` prefixes the 2021-22 side (GH #1494)."""
    if pd.isna(grappe) or pd.isna(menage):
        return None
    return mali_i(pd.Series([int(grappe), int(menage)], index=['grappe', 'menage']))


def _bare_ids(cover) -> set[str]:
    pairs = cover[['grappe', 'menage']].dropna().drop_duplicates()
    return {_canonical_i(g, m) for g, m in pairs.itertuples(index=False)}


def linked_by_people(cover_21) -> dict[str, str | None]:
    """``{bare 2021-22 id: 2018-19 id, or None for not linked}``, by the people, not the number.

    Registered function of ``Mali::panel_ids::linked-by-people-not-number``.
    """
    current = _bare_ids(cover_21)
    named = {_canonical_i(*now): then and _canonical_i(*then)
             for now, then in LINKED_BY_PEOPLE.items()}
    return {now: then for now, then in named.items() if now in current}


def own_number_against_flag(cover_21) -> dict[str, str]:
    """``{bare id: the same id}`` of the households flagged ``'Non'`` that are the same household.

    Registered function of ``Mali::panel_ids::own-number-against-flag-linked``.
    """
    current = _bare_ids(cover_21)
    return {i: i for i in (_canonical_i(*k) for k in sorted(OWN_AGAINST_FLAG)) if i in current}


def found_by_people(cover_21) -> dict[str, str]:
    """``{bare 2021-22 id: 2018-19 id}`` of the households flagged ``'Non'`` that are linked to
    the household whose people they have.

    Registered function of ``Mali::panel_ids::found-by-people-linked``.
    """
    current = _bare_ids(cover_21)
    named = {_canonical_i(*now): _canonical_i(*then)
             for group in FOUND_BY_PEOPLE.values() for now, then in group.items()}
    return {now: then for now, then in named.items() if now in current}


def _not_linked(cover_21, names) -> dict[str, None]:
    current = _bare_ids(cover_21)
    return {i: None for i in (_canonical_i(*k) for k in sorted(names)) if i in current}


def other_people(cover_21) -> dict[str, None]:
    """``{bare id: None}``: flagged ``'Oui'``, nobody recorded as still a member, other people.

    Registered function of ``Mali::panel_ids::other-people-not-linked``.
    """
    return _not_linked(cover_21, OTHER_PEOPLE)


def other_people_still_there(cover_21) -> dict[str, None]:
    """``{bare id: None}``: other people, although two are recorded as still members.

    Registered function of ``Mali::panel_ids::other-people-against-roster-not-linked``.
    """
    return _not_linked(cover_21, OTHER_PEOPLE_STILL_THERE)


def crosswalk(cover_18, cover_21) -> tuple[dict[str, str], int]:
    """``({bare 2021-22 id: 2018-19 id}, households whose stated number is not confirmed)``."""
    baseline_ids = _bare_ids(cover_18)
    named, against = linked_by_people(cover_21), own_number_against_flag(cover_21)
    others = other_people(cover_21) | other_people_still_there(cover_21)
    found = found_by_people(cover_21)
    links: dict[str, str] = {}
    not_confirmed = 0
    for _, row in cover_21.iterrows():
        cur = _canonical_i(row['grappe'], row['menage'])
        if cur is None:
            continue
        panel = str(row['PanelHH']).strip() == 'Oui'
        if cur in others:
            if not panel:
                raise AssertionError(f'{cur} is named as flagged Oui, and is flagged Non')
            continue
        elif cur in named:
            prev = named[cur]
        elif cur in against:
            if panel:
                raise AssertionError(f'{cur} is named as flagged Non, and is flagged Oui')
            prev = cur
        elif cur in found:
            if panel or str(row['s00q07e']).strip() != 'Oui':
                raise AssertionError(f'{cur} is named as flagged Non in the same dwelling, and is not')
            prev = found[cur]
        elif not panel:
            continue
        elif (pd.notna(row['s00q07f1']) and pd.notna(row['s00q07f2'])
              and _canonical_i(row['s00q07f1'], row['s00q07f2']) != cur):
            not_confirmed += 1
            continue
        else:
            prev = cur
        if prev in baseline_ids:        # else a phantom link, or not linked by name
            links[cur] = prev
    # What must hold (it replaces the GH #536 guard; see the header).
    if len(set(links.values())) != len(links):
        raise AssertionError('two 2021-22 households are linked to one 2018-19 household')
    if not {k: v for k, v in (named | against | found).items() if v}.items() <= links.items():
        raise AssertionError('the 2018-19 household of a household linked by name does not exist')
    away = {now: then for names in (LINKED_BY_PEOPLE, *FOUND_BY_PEOPLE.values())
            for now, then in names.items() if then and then[0] != now[0]}
    if away:
        raise AssertionError(f'a household is linked by its people to one of another grappe: {away}')
    return links, not_confirmed


def check_names(cover_21):
    """Raise AssertionError if a household named in this script is not in 2021-22."""
    named = {k for names in (LINKED_BY_PEOPLE, OWN_AGAINST_FLAG, OTHER_PEOPLE, OTHER_PEOPLE_STILL_THERE,
                             *FOUND_BY_PEOPLE.values()) for k in names}
    absent = {_canonical_i(*k) for k in named} - _bare_ids(cover_21)
    if absent:
        raise AssertionError(f'named in this script, but no 2021-22 household: {sorted(absent)}')


def _sources():
    return (get_dataframe(str(_HERE.parent / OLD / 'Data' / 's00_me_mli2018.dta')),
            get_dataframe(str(_HERE.parent / NEW / 'Data' / 's00_me_mli2021.dta')))


def _inputs(now_keys, then_keys):
    """The rosters of ``now_keys`` in 2021-22, with the cover's panel answers, and of
    ``then_keys`` in 2018-19.

    At ``(t, i)`` with the raw id (``Country.derivation_inputs`` re-keys it).  Original
    variable names, codes as the files hold them.
    """
    def roster(wave, name, wanted, prefix):
        rows = get_dataframe(str(_HERE.parent / wave / 'Data' / name), convert_categoricals=False)
        keys = pd.Index(list(zip(rows['grappe'].astype(int), rows['menage'].astype(int))),
                        tupleize_cols=False)
        rows, keys = rows[keys.isin(list(wanted))].copy(), keys[keys.isin(list(wanted))]
        rows['t'], rows['i'] = wave, [prefix + _canonical_i(*k) for k in keys]
        return rows, keys

    then, _ = roster(OLD, 's01_me_mli2018.dta', set(then_keys), '')
    now, keys = roster(NEW, 's01_me_mli2021.dta', set(now_keys), EHCVM21_PREFIX)
    cover = _sources()[1]
    cover.index = pd.Index(list(zip(cover['grappe'].astype(int), cover['menage'].astype(int))),
                           tupleize_cols=False)
    for col in ('PanelHH', 's00q07e', 's00q07f1', 's00q07f2', 's00q08'):
        now[col] = cover[col].reindex(keys).to_numpy()
    return pd.concat([then, now]).set_index(['t', 'i'])


def inputs_linked_by_people():
    """Registered inputs: the 23 households of ``LINKED_BY_PEOPLE`` in 2021-22, and in 2018-19 the
    households of their own numbers and of those they are linked to."""
    return _inputs(LINKED_BY_PEOPLE,
                   set(LINKED_BY_PEOPLE) | {then for then in LINKED_BY_PEOPLE.values() if then})


def inputs_own_number_against_flag():
    """Registered inputs: the nine households of ``OWN_AGAINST_FLAG`` in both rounds."""
    return _inputs(OWN_AGAINST_FLAG, OWN_AGAINST_FLAG)


def inputs_found_by_people():
    """Registered inputs: the six households of ``FOUND_BY_PEOPLE`` in 2021-22, and in 2018-19 those
    they are linked to.  One computed column: ``evidence``, the group of ``FOUND_BY_PEOPLE``."""
    pairs = [(now, then, name) for name, group in FOUND_BY_PEOPLE.items() for now, then in group.items()]
    rows = _inputs([p[0] for p in pairs], [p[1] for p in pairs])
    group = {OLD: {then: name for _, then, name in pairs}, NEW: {now: name for now, _, name in pairs}}
    rows['evidence'] = [group[t][int(g), int(m)] for t, g, m in
                        zip(rows.index.get_level_values('t'), rows['grappe'], rows['menage'])]
    return rows


def inputs_other_people():
    """Registered inputs: the eleven households of ``OTHER_PEOPLE`` in both rounds."""
    return _inputs(OTHER_PEOPLE, OTHER_PEOPLE)


def inputs_other_people_still_there():
    """Registered inputs: household 45-2 in both rounds."""
    return _inputs(OTHER_PEOPLE_STILL_THERE, OTHER_PEOPLE_STILL_THERE)


def write(links):
    """Write the two committed sources beside this script (GH #914)."""
    # Baseline waves get empty maps. EACI waves (2014-15, 2017-18) are
    # cross-sectional with respect to EHCVM and get empty maps too;
    # id_walk will leave their IDs alone.
    updated_ids = {
        '2014-15': {},
        '2017-18': {},
        OLD: {},
        NEW: {EHCVM21_PREFIX + cur: prev for cur, prev in links.items()},
    }
    recursive_D: RecursiveDict = RecursiveDict()
    for cur, prev in links.items():
        recursive_D[(NEW, EHCVM21_PREFIX + cur)] = (OLD, prev)
    with open(_HERE / 'panel_ids.json', 'w') as f:
        json.dump({','.join(k): ','.join(v) for k, v in recursive_D.data.items()}, f)
    with open(_HERE / 'updated_ids.json', 'w') as f:
        json.dump(updated_ids, f)


if __name__ == '__main__':
    cover_18, cover_21 = _sources()
    links, not_confirmed = crosswalk(cover_18, cover_21)
    check_names(cover_21)
    counts = {'linked': len(links),
              'by_people': sum(then is not None for then in linked_by_people(cover_21).values()),
              'against_flag': len(own_number_against_flag(cover_21)),
              'found_by_people': len(found_by_people(cover_21)),
              'other_people': len(other_people(cover_21) | other_people_still_there(cover_21)),
              'not_confirmed': not_confirmed}
    if counts != EXPECTED:
        raise AssertionError(f'the release no longer gives the counts the crosswalk was ruled on: '
                             f'{counts} against {EXPECTED}; review the rule (_/CONTENTS.org) '
                             f'before updating EXPECTED')
    write(links)
    print(f"EHCVM 2021-22 → 2018-19: {len(links)} households linked ({counts['by_people']} by "
          f"their people to another number, {counts['against_flag'] + counts['found_by_people']} "
          f"against the flag), {counts['other_people']} not linked by name")
