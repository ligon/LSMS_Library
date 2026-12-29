#!/usr/bin/env python3
"""Build Niger panel_ids + updated_ids for TWO disjoint program panels.

ECVMA (2011-12 ↔ 2014-15) and EHCVM (2018-19 ↔ 2021-22) are separate
survey programs with no household overlap. This script emits panel
linkage for each program independently, bypassing
`local_tools.panel_ids()` to avoid cross-program chaining (which would
otherwise try to link 2021-22 back through 2014-15 when 2018-19 is
absent from the wave aggregation).

**ECVMA linkage is implicit.** ECVMA-II (2014-15) re-uses the same
``(grappe, menage)`` numbering as ECVMA-I (2011-12) for re-visited
households. The 2011-12 household ID is a scalar ``hid = grappe*100 +
menage``. The 2014-15 household ID uses ``niger.i()`` on the FULL
ECVMA2 key ``(GRAPPE, MENAGE, EXTENSION)`` -- every 2014-15 table
declares ``idxvars: i: [GRAPPE, MENAGE, EXTENSION]`` since GH #679 --
so the current ID is ``format_id(grappe) + '0' + format_id(menage, zp=2)
+ str(extension)``, e.g. ``'10010'`` for ``(g=1, m=1, e=0)``.

``EXTENSION`` says what became of the 2011 household (ECVMA2 cover
sheet): 0 = found in place; 1 = the WHOLE household, found after
moving; 2 = a SPLIT-OFF -- members who left the 2011 household and were
interviewed as a household of their own.  Measured on the cover sheet,
a ``(GRAPPE, MENAGE)`` carries the extension sets ``{0}`` (3,421),
``{1}`` (75), ``{0, 2}`` (57), ``{1, 2}`` (2) or ``{2}`` (3) -- never
``{0, 1}``, so extensions 0 and 1 are never two 2014-15 households.

**DECISION (GH #679): extensions 0 and 1 link to the 2011-12 parent;
extension 2 does NOT.**  A split-off is a new household in the panel
sense -- its members were enumerated in 2011 inside the parent, but the
2014-15 record is the first observation of THIS household.  Linking it
to the parent's hid would make ``id_walk`` rename both the parent and
the split-off to the same 2011-12 id and re-merge them -- the very
collision #679 removes, under another name.  A user who wants the
split-off's origin can recover it from the key itself: the parent is
the same ``(GRAPPE, MENAGE)`` with extension 0 or 1.

Empirical counts (2026-09-24): 3,617 ``(GRAPPE, MENAGE, EXTENSION)``
households in the 2014-15 cover (3,478 / 77 / 62 by extension);
3,529 linked to a 2011-12 hid (3,457 ext-0 + 77 ext-1, minus 5 skipped
by the namespace guard below); 88 unlinked (62 split-offs, 21 ext-0
households whose reconstructed hid is not in the 2011-12 individual
file, 5 guard-skipped).  Under the previous two-column key the guard
had to skip 286 households, so only 3,251 were linked.

Five of those 3,251 old links are NOT in the new crosswalk (measured
2026-10-14 against the merge-base crosswalk; 3,246 carry over with
identical targets, 0 change target, the other three waves' maps are
byte-identical).  Three go by the DECISION above -- old keys
``89005``, ``95001``, ``128011``, pairs (89,5) / (95,1) / (128,11),
are ext-2-ONLY on the cover sheet (EXTENSION set {2}, no ext-0/1
sibling): split-offs whose parent was not re-interviewed, for which
the collision argument does not bite; delinking them is a uniform
"split-off = new household" choice, reversible by admitting ext 2 for
pairs with no ext-0/1 sibling.  Two go by the namespace guard below --
old keys ``101010`` and ``201010`` (ext-0 households (101,10) and
(201,10)) reconstruct hids ``10110`` / ``20110``, which under the
three-column key are the ids of (1,11,0) / (2,11,0).  The other three
guard-skipped households (prev_i ``10010``, ``20010``, ``20012``) were
skipped under the old key too.

**EHCVM linkage: the survey's panel flag, if a 2018-19 member remains (GH #2425).**
Both EHCVM waves build ``i`` as ``niger.i(grappe, menage)`` = ``'E_...'``, so a
recurring number is one id string.  The 2021-22 cover ``s00_me_ner2021`` flags
5,055 households ``PanelHH = 'Ménage panel'``; each one's ``(grappe, menage)``
is a 2018-19 household, and no unflagged household's is.  Maintainer,
2026-12-24, following Benin's rule: a household is linked if the survey marks it as a
repeat AND at least one earlier member remains.

  - four flagged households go by their people and not by their number (maintainer,
    2026-12-24): 95-11 is linked to 2018-19's (95, 4), 104-2 to (104, 10) and 479-11 to
    (479, 6); today's 104-10 has none of (104, 10)'s people and gets an id of its own.
    ``Niger::panel_ids::linked-by-people-not-number``;
  - 100-10 is NOT linked, though the roster records both its people as "still a
    member": they are not the two of 2018-19, and fit no household of the grappe
    (maintainer, 2026-12-24).  ``Niger::panel_ids::other-people-not-linked``.  Of the others,
  - a flagged household whose whole pre-loaded 2018-19 roster is recorded as
    gone (``s01q00aa`` = 2 on every answered ``s01`` row) is NOT linked: 26.  A rule
    about the list, not a finding that another family lives there: 16 of the 26 present
    heads are coded "forgotten in 2018-19" (``s01q00d`` = 2), 8 new, 2 blank.
    ``Niger::panel_ids::all-preloaded-left-not-linked``;
  - nor is a flagged household with no pre-loaded roster at all (``s01q00aa`` blank
    on every row): 1, ``E_476008``, none of whose 7 people is among the 3 of 2018-19.
    ``Niger::panel_ids::no-preloaded-roster-not-linked``;
  - every other flagged household is linked: 5,023, under its own number.  On
    4,563 the cover records that number (``s00q07f1`` / ``s00q07f2``).  The other
    460 record none and are linked by their own number.  Until 2026-12-24 they
    were not in the crosswalk and met their 2018-19 id only because the string
    is the same.  ``Niger::panel_ids::panel-flag-same-number-linked``;
  - two unflagged households are linked under a NEW number, against the flag
    (maintainer, 2026-12-24): (456, 24) is 2018-19's (456, 8), and (464, 23) is
    (464, 7).  The cover says interviewed in 2018/19 (``s00q07d``), same dwelling
    (``s00q07e``) and names the old number, and every member matches.
    ``Niger::panel_ids::recorded-number-against-flag-linked``;
  - three more unflagged ones are linked by their people alone, against everything the
    cover says of the household but "same dwelling" (``s00q07e``): 221-18 is 2018-19's
    (221, 9), 221-19 is (221, 3) and 221-20 is (221, 12).  The cover says not panel, not
    interviewed in 2018/2019, "ménage de remplacement"; the maintainer decided it knowing this
    (2026-12-24).  They were found by comparing the people of every household without a link
    (``FOUND_BY_PEOPLE``; ``_/CONTENTS.org`` has the rule, and how often it is wrong).
    ``Niger::panel_ids::found-by-people-linked``.

So 5,031 households are linked and 29 flagged ones are not.  The cover records the 2018-19 number exactly where the household says it is in
the same dwelling (``s00q07e`` = Oui): 4,589 of 4,589, and on none of the 466
others (330 Non, 136 blank).  Where a flagged household records it, it equals the
current number.  So a missing number says "moved, or not answered", not "no link".

*The 29's own id.*  ``updated_ids['2021-22']`` renames each from the raw id it
shares with a 2018-19 household to ``E2_`` + the digits (``'E_7001'`` ->
``'E2_7001'``), and ``id_walk`` applies that to every 2021-22 table.  Dropping an
entry would not do: ``E_104010`` is the id 104-2 is linked to.  So a key
of ``updated_ids`` is not necessarily a link: the links are ``panel_ids.json``.
No raw id of any wave starts with ``E2_`` (2011-12 and 2014-15 are digits,
2018-19 and 2021-22 start with ``E_``).

Output: ``panel_ids.json`` (RecursiveDict: (wave, id) → (prev_wave,
prev_id)) and ``updated_ids.json`` ({wave: {current_id: canonical_id}}).
Baseline waves (2011-12, 2018-19) appear in ``updated_ids`` with empty
maps so that ``id_walk()`` knows to leave their IDs alone.

``check_panel_consistency(Country('Niger'))`` passes every check (2026-12-24).
Do not insert identity mappings into 2011-12 / 2018-19, which are the
baselines of two programs, and do not remove the identity entries of 2021-22:
they state which households are linked.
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
from niger import i as niger_i  # noqa: E402


def _read(name, **kw):
    return get_dataframe(_HERE.parent / name, **kw)


def _require(condition, message):
    """An assertion that survives ``python -O``: these guards are the design."""
    if not condition:
        raise AssertionError(message)


# -----------------------------------------------------------------------
# ECVMA panel: 2011-12 ↔ 2014-15
# -----------------------------------------------------------------------

# The full ECVMA2 household key, which every 2014-15 table declares (GH #679).
KEY14 = ['GRAPPE', 'MENAGE', 'EXTENSION']

# Extensions that link to the 2011-12 parent.  0 = found in place, 1 = the
# whole household found after moving.  2 = SPLIT-OFF, deliberately NOT here:
# see the module docstring (DECISION, GH #679).
LINKED_EXTENSIONS = {0, 1}


def ecvma_links():
    """``{2014-15 id: 2011-12 hid}``, by the DECISION above (GH #679)."""
    # 2011-12 baseline: hid is a scalar hid = grappe*100 + menage.  We read
    # the individual file (ecvmaind_p1p2_en.dta) since the household
    # identifier lives there as `hid`.
    df11 = _read(
        '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaind_p1p2_en.dta'
    )
    hid11_set = {str(int(h)) for h in df11['hid'].dropna().unique()}

    # 2014-15 cover sheet
    cover14 = _read(
        '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_MS00P1.dta'
    )

    ecvma_14_to_11: dict[str, str] = {}
    # Iterate over unique (GRAPPE, MENAGE, EXTENSION) triples -- the full ECVMA2
    # household key, which every 2014-15 table now declares (GH #679).
    uniq_gme = cover14[KEY14].dropna().drop_duplicates()

    # First pass: build the set of 2014-15 current IDs (post-niger.i).
    # We need this to detect transitive-chain collisions in the second pass.
    cur_ids_14: set[str] = set()
    for _, row in uniq_gme.iterrows():
        g, m, e = int(row['GRAPPE']), int(row['MENAGE']), int(row['EXTENSION'])
        cur_i = niger_i(pd.Series([g, m, e], index=KEY14))
        if cur_i is not None:
            cur_ids_14.add(cur_i)

    # Second pass: build the linkage, skipping transitive-chain collisions.
    # niger.i(g, m, e) = format_id(g) + '0' + format_id(m, zp=2) + str(e) and
    # the 2011-12 hid = g*100+m are both digit strings and share a namespace:
    # (g=1, m=1, e=0) gives cur_i='10010', which is also the hid of the 2011-12
    # household (g=100, m=10).  If (100, 10, 0) were linked to '10010',
    # updated_ids['2014-15'] would hold the chain '1000100'->'10010'->'101'.
    # While id_walk closure-resolved a wave's map (until GH #1245) that sent BOTH
    # 2014-15 households to '101'.  id_walk is now a single-pass rename, under
    # which a chain is safe when the occupant of the target moves off it; only a
    # target held by a household that KEEPS its id still merges two households.
    # This guard predates that and still skips any linkage whose prev_i is also
    # some household's cur_i.  Measured: 5 households skipped under the
    # three-column key ('10010', '10110', '20010', '20012', '20110' as prev_i);
    # under the old two-column key this guard skipped 286.  Of the 5, 4 land on
    # an occupant that moves (single-pass safe) and 1 on one that stays (measured
    # in scratch for GH #1245; the guard is left as it is -- a separate decision).
    #
    # The guard cannot cover the OTHER direction -- an UNLINKED 2014-15 id that
    # equals a 2011-12 hid stays as it is and reads as that 2011-12 household
    # in any cross-wave join.  Measured: exactly one, the split-off
    # (g=2, m=1, e=2) = '20012', which is also hid 20012 = (g=200, m=12).
    # A digit-only id format cannot exclude this; recorded in CONTENTS.org.
    for _, row in uniq_gme.iterrows():
        g, m, e = int(row['GRAPPE']), int(row['MENAGE']), int(row['EXTENSION'])
        if e not in LINKED_EXTENSIONS:
            continue
        cur_i = niger_i(pd.Series([g, m, e], index=KEY14))
        if cur_i is None:
            continue
        prev_i = str(g * 100 + m)
        if prev_i not in hid11_set:
            continue
        if prev_i in cur_ids_14:
            # prev_i collides with another HH's cur_i — ambiguous. Leave
            # this household unlinked rather than produce a phantom chain.
            continue
        ecvma_14_to_11[cur_i] = prev_i
    return ecvma_14_to_11


# -----------------------------------------------------------------------
# EHCVM panel: 2018-19 ↔ 2021-22
# -----------------------------------------------------------------------

OLD, NEW = '2018-19', '2021-22'
RAW_PREFIX, PREFIX = 'E_', 'E2_'
PANEL = 'Ménage panel'
#: ``s01q00aa`` ("[NOM] est-il toujours un membre de ce ménage?"), by code.
STILL_MEMBER, GONE = 1, 2
#: The classes of flagged households that get an id of their own.
UNLINKED = ('all_preloaded_left', 'no_preloaded_roster', 'displaced', 'other_people')
#: 2021-22 households whose 2018-19 household is not the one of the same number, by name
#: (maintainer, 2026-12-24): the household its people are, or None for an id of its own.
LINKED_BY_PEOPLE = {(95, 11): (95, 4), (104, 2): (104, 10), (104, 10): None,
                    (479, 11): (479, 6)}
#: Not linked, by name, though the roster records members of 2018-19 as still there
#: (maintainer, 2026-12-24): none of the people is one of the 2018-19 household's.
OTHER_PEOPLE = ((100, 10),)

#: 2021-22 households without the flag whose people are a 2018-19 household that nobody was
#: linked to, by name (maintainer, 2026-12-24): ``{2021-22 key: 2018-19 key}``, the strongest
#: evidence first.
FOUND_BY_PEOPLE = {
    # Passes the written rule (bench/ehcvm_people_search.py, _/CONTENTS.org).
    'passes_rule': {(221, 18): (221, 9)},
    # Does not, but judged the same household by a reader to whom the numbers were not shown.
    'read_unseen': {(221, 19): (221, 3), (221, 20): (221, 12)},
}

#: The counts of the release this crosswalk was ruled on (``__main__`` refuses another).
EXPECTED = {'by_people': 3, 'recorded': 4563, 'same_number': 460, 'against_flag': 2,
            'all_preloaded_left': 26, 'no_preloaded_roster': 1, 'displaced': 1,
            'other_people': 1, 'found_by_people': 3, 'not_panel': 1562, 'linked': 5031}


def _keys(frame, columns=('grappe', 'menage')):
    return [(int(g), int(m)) for g, m in frame[list(columns)].itertuples(index=False)]


def _id(key):
    return niger_i(pd.Series(key, index=['grappe', 'menage']))


def all_preloaded_left(roster_21):
    """The 2021-22 ``(grappe, menage)`` keys whose WHOLE pre-loaded 2018-19 roster is gone.

    Registered function of ``Niger::panel_ids::all-preloaded-left-not-linked``: at
    least one ``s01`` row answers ``s01q00aa`` and every such row answers 2 (Non).
    ``roster_21`` is ``s01_me_ner2021.dta`` read by CODE.
    """
    answered = roster_21[roster_21['s01q00aa'].notna()]
    codes = set(pd.to_numeric(answered['s01q00aa']).astype(int))
    _require(codes <= {STILL_MEMBER, GONE},
             f's01q00aa codes changed: {sorted(codes)}; review the rule')
    gone = answered['s01q00aa'].eq(GONE).groupby(
        [answered['grappe'].astype(int), answered['menage'].astype(int)]).all()
    return set(gone.index[gone])


def no_preloaded_roster(cover_21, roster_21):
    """The keys of the 2021-22 cover with no pre-loaded member (``s01q00aa`` all blank).

    Registered function of ``Niger::panel_ids::no-preloaded-roster-not-linked``, which
    applies it to the households the cover flags as panel.
    """
    return set(_keys(cover_21)) - set(_keys(roster_21[roster_21['s01q00aa'].notna()]))


def recorded_against_flag(cover_21):
    """``{2021-22 key: 2018-19 key}`` of the households the cover does not flag as panel but
    says were interviewed in 2018/19, in the same dwelling, under the number it records.

    Registered function of ``Niger::panel_ids::recorded-number-against-flag-linked``.
    """
    said = ~cover_21['PanelHH'].astype(str).str.strip().eq(PANEL)
    for col in ('s00q07d', 's00q07e'):
        said &= cover_21[col].astype(str).str.strip().eq('Oui')
    rows = cover_21[said & cover_21['s00q07f1'].notna() & cover_21['s00q07f2'].notna()]
    return dict(zip(_keys(rows), _keys(rows, ('s00q07f1', 's00q07f2'))))


def linked_by_people(cover_21):
    """``{2021-22 key: 2018-19 key, or None}`` for the households linked by their people
    and not by their number; None means an id of its own.

    Registered function of ``Niger::panel_ids::linked-by-people-not-number``.
    """
    return {k: LINKED_BY_PEOPLE[k] for k in _keys(cover_21) if k in LINKED_BY_PEOPLE}


def other_people(cover_21):
    """The 2021-22 keys that are not linked because their people are others, by name.

    Registered function of ``Niger::panel_ids::other-people-not-linked``.
    """
    return {k for k in _keys(cover_21) if k in OTHER_PEOPLE}


def found_by_people(cover_21):
    """``{2021-22 key: 2018-19 key}`` of the households without the flag that are linked by name.

    Registered function of ``Niger::panel_ids::found-by-people-linked``.
    """
    named = {now: then for group in FOUND_BY_PEOPLE.values() for now, then in group.items()}
    return {k: named[k] for k in _keys(cover_21) if k in named}


def classify(baseline_keys, cover_21, roster_21):
    """``{class: {2021-22 key: its 2018-19 key, or None}}`` for the whole 2021-22 cover."""
    _require(cover_21[['grappe', 'menage']].notna().all(axis=None)
             and not cover_21.duplicated(['grappe', 'menage']).any(),
             '2021-22 cover: (grappe, menage) is not a household key')
    old, left = set(baseline_keys), all_preloaded_left(roster_21)
    blank = no_preloaded_roster(cover_21, roster_21)
    renumbered, named = recorded_against_flag(cover_21), linked_by_people(cover_21)
    others, found = other_people(cover_21), found_by_people(cover_21)
    dwelling = cover_21['s00q07e'].astype(str).str.strip().eq('Oui')
    recorded = cover_21['s00q07f1'].notna() & cover_21['s00q07f2'].notna()
    flag = cover_21['PanelHH'].astype(str).str.strip().eq(PANEL)
    out = {c: {} for c in ('by_people', 'recorded', 'same_number', 'against_flag', *UNLINKED,
                           'found_by_people', 'not_panel')}
    for key, prev, panel, has, same in zip(
            _keys(cover_21),
            _keys(cover_21.assign(f1=cover_21['s00q07f1'].where(recorded, cover_21['grappe']),
                                  f2=cover_21['s00q07f2'].where(recorded, cover_21['menage'])),
                  ('f1', 'f2')),
            flag, recorded, dwelling):
        if key in named:
            _require(panel and key not in left | blank,
                     f'{key}, linked by name, is not flagged panel or has lost its whole 2018-19 list')
            out['by_people' if named[key] else 'displaced'][key] = named[key]
        elif key in others:
            _require(panel and key not in left | blank,
                     f'{key}, not linked by name, is not flagged panel or has lost its whole 2018-19 list')
            out['other_people'][key] = None
        elif key in found:
            _require(not panel and same and key in blank and key not in old,
                     f'{key}, linked by name, is flagged panel, has a 2018-19 list or number, or does '
                     f'not say "same dwelling"')
            out['found_by_people'][key] = found[key]
        elif key in renumbered:
            _require(prev in old and key not in left | blank,
                     f'{key} records {prev}, which is no 2018-19 household, or keeps no member of it')
            out['against_flag'][key] = prev
        elif not panel:
            out['not_panel'][key] = None
        elif key in left:
            out['all_preloaded_left'][key] = None
        elif key in blank:
            out['no_preloaded_roster'][key] = None
        else:
            _require(prev in old, f'{key} is flagged panel but {prev} is no 2018-19 household')
            out['recorded' if has else 'same_number'][key] = prev
    return out


def same_number_linked(cover_21, roster_21):
    """The panel households linked by their own number, the cover recording no 2018-19 one.

    Registered function of ``Niger::panel_ids::panel-flag-same-number-linked``.
    """
    named = list(recorded_against_flag(cover_21).values())      # their own 2018-19 numbers
    return set(classify(_keys(cover_21) + named, cover_21, roster_21)['same_number'])


def ehcvm_crosswalk(baseline_keys, cover_21, roster_21):
    """``(links, own, baseline, current, counts)``: ``{raw 2021-22 id: 2018-19 id}``,
    ``{raw id: own id}`` of the 29, the raw ids of each wave, the counts per class."""
    classes = classify(baseline_keys, cover_21, roster_21)
    to = {k: v for c in ('by_people', 'recorded', 'same_number', 'against_flag', 'found_by_people')
          for k, v in classes[c].items()}
    links = {_id(k): _id(to[k]) for k in _keys(cover_21) if k in to}
    own = {_id(k): PREFIX + _id(k)[len(RAW_PREFIX):] for k in _keys(cover_21)
           if any(k in classes[c] for c in UNLINKED)}
    counts = {c: len(v) for c, v in classes.items()}
    counts['linked'] = len(links)
    return (links, own, [_id(k) for k in baseline_keys],
            [_id(k) for k in _keys(cover_21)], counts)


def check(links, own, baseline, current):
    """Raise AssertionError unless the EHCVM crosswalk does what the docstring says."""
    base, cur = set(baseline), set(current)
    _require(len(base) == len(baseline) and len(cur) == len(current), 'two households share a raw id')
    _require(all(i.startswith(RAW_PREFIX) and i[len(RAW_PREFIX):].isdecimal() for i in base | cur),
             'a raw id is not E_ and digits')
    _require(set(links) | set(own) <= cur and not set(links) & set(own),
             'a crosswalk key is no 2021-22 household, or is both linked and unlinked')
    by_name = [kv for names in (LINKED_BY_PEOPLE, *FOUND_BY_PEOPLE.values()) for kv in names.items()]
    named = {_id(k): _id(v) for k, v in by_name if v and _id(k) in cur}
    _require(named.items() <= links.items(), 'a household is not linked to the one its people are')
    _require(all(v is None or k[0] == v[0] for k, v in by_name),
             'a household is linked by its people to one of another grappe')
    _require(all(k == v or k in named or v not in cur and k not in base for k, v in links.items()),
             'a link to another number: its target is a 2021-22 raw id, or its own number is a 2018-19 id')
    _require(set(links.values()) <= base, 'a target is not a 2018-19 household')
    _require(all(v == PREFIX + k[len(RAW_PREFIX):] for k, v in own.items()),
             'an own id is not the prefixed raw id')
    rename = {**links, **own}
    served = {rename.get(i, i) for i in cur}
    _require(len(served) == len(cur), 'two 2021-22 households are served under one id')
    stray = (served - set(links.values())) & base
    _require(not stray, f'{len(stray)} 2021-22 households outside the crosswalk are served '
                        f'under a 2018-19 id: {sorted(stray)[:5]}')


def check_names(current):
    """Raise AssertionError if a household named in this script is not in 2021-22."""
    absent = {_id(k) for names in (LINKED_BY_PEOPLE, OTHER_PEOPLE, *FOUND_BY_PEOPLE.values())
              for k in names} - set(current)
    _require(not absent, f'named in this script, but no 2021-22 household: {sorted(absent)}')


def _sources():
    """2018-19's households are the individual file's, as before GH #2425."""
    df18 = _read('2018-19/Data/ehcvm_individu_ner2018.dta')
    return (_keys(df18[['grappe', 'menage']].dropna().drop_duplicates()),
            _read('2021-22/Data/s00_me_ner2021.dta'),
            _read('2021-22/Data/s01_me_ner2021.dta', convert_categoricals=False))


def _inputs(name):
    """Every 2021-22 ``s01`` row of one class of households, at ``(t, i)`` with the raw
    id (``Country.derivation_inputs`` re-keys it), beside the cover's panel answers.
    Original variable names, codes as the file holds them.  One computed column:
    ``head_s01q00d``, the present head's own ``s01q00d``, on every row of the household."""
    baseline_keys, cover_21, roster_21 = _sources()
    wanted = classify(baseline_keys, cover_21, roster_21)[name]
    rows = roster_21[[k in wanted for k in _keys(roster_21)]].copy()
    cover = cover_21.set_index(pd.Index(_keys(cover_21), tupleize_cols=False))
    keys = _keys(rows)
    for col in ('PanelHH', 's00q07d', 's00q07e', 's00q07f1', 's00q07f2', 's00q08'):
        rows[col] = cover[col].reindex(pd.Index(keys, tupleize_cols=False)).to_numpy()
    head = rows[rows['s01q02'].eq(1) & rows['s01q00aa'].ne(GONE)]
    head = dict(zip(_keys(head), head['s01q00d']))
    rows['head_s01q00d'] = [head.get(k, float('nan')) for k in keys]
    rows['t'] = NEW
    rows['i'] = [_id(k) for k in keys]
    return rows.set_index(['t', 'i'])


def inputs_all_preloaded_left():
    """Registered inputs: the ``s01`` rows of the 26 households with nobody left from the
    2018-19 list."""
    return _inputs('all_preloaded_left')


def inputs_no_preloaded_roster():
    """Registered inputs: the ``s01`` rows of the one household with no pre-loaded roster."""
    return _inputs('no_preloaded_roster')


def inputs_recorded_against_flag():
    """Registered inputs: the ``s01`` rows of (456, 24) and (464, 23)."""
    return _inputs('against_flag')


def inputs_same_number_linked():
    """Registered inputs: the ``s01`` rows of the 460 linked by their own number."""
    return _inputs('same_number')


def inputs_linked_by_people():
    """Registered inputs: the 2021-22 rosters of 95-11, 104-2, 104-10 and 479-11, and the
    2018-19 rosters of the same numbers and of the households they are linked to."""
    return pd.concat([_roster_18(set(LINKED_BY_PEOPLE) | set(LINKED_BY_PEOPLE.values())),
                      _inputs('by_people'), _inputs('displaced')])


def inputs_other_people():
    """Registered inputs: the 2018-19 and the 2021-22 roster of 100-10."""
    return pd.concat([_roster_18(set(OTHER_PEOPLE)), _inputs('other_people')])


def inputs_found_by_people():
    """Registered inputs: the 2021-22 rosters of 221-18, 221-19 and 221-20, and the 2018-19
    rosters of the households they are linked to.  A second computed column, ``evidence``,
    is the group of ``FOUND_BY_PEOPLE``."""
    group = {_id(k): name for name, names in FOUND_BY_PEOPLE.items()
             for pair in names.items() for k in pair}
    rows = pd.concat([_roster_18({v for names in FOUND_BY_PEOPLE.values() for v in names.values()}),
                      _inputs('found_by_people')])
    rows['evidence'] = [group[i] for i in rows.index.get_level_values('i')]
    return rows


def _roster_18(keys):
    """The 2018-19 ``s01`` rows of the households ``keys``, at ``(t, i)``."""
    then = _read('2018-19/Data/s01_me_ner2018.dta', convert_categoricals=False)
    then = then[[k in keys for k in _keys(then)]].copy()
    then['t'] = OLD
    then['i'] = [_id(k) for k in _keys(then)]
    return then.set_index(['t', 'i'])


def write(ecvma_14_to_11, links, own):
    """Write the two committed sources beside this script (GH #914)."""
    # updated_ids: one map per wave.  Baseline waves get empty dicts so id_walk()
    # leaves their ids alone.  2021-22's also holds the 29 own ids.
    updated_ids = {'2011-12': {}, '2014-15': ecvma_14_to_11, OLD: {}, NEW: {**links, **own}}
    # RecursiveDict: two disjoint chains, one per program.  Links only.
    recursive_D = RecursiveDict()
    for cur, prev in ecvma_14_to_11.items():
        recursive_D[('2014-15', cur)] = ('2011-12', prev)
    for cur, prev in links.items():
        recursive_D[(NEW, cur)] = (OLD, prev)
    with open(_HERE / 'panel_ids.json', 'w') as f:
        json.dump({','.join(k): ','.join(v) for k, v in recursive_D.data.items()}, f)
    with open(_HERE / 'updated_ids.json', 'w') as f:
        json.dump(updated_ids, f)


if __name__ == '__main__':
    ecvma = ecvma_links()
    links, own, baseline, current, counts = ehcvm_crosswalk(*_sources())
    check(links, own, baseline, current)
    check_names(current)
    _require(counts == EXPECTED,
             f'the release no longer gives the counts the crosswalk was ruled on: {counts} '
             f'against {EXPECTED}; review the rule (_/CONTENTS.org) before updating EXPECTED')
    write(ecvma, links, own)
    print(f"ECVMA 2014-15 → 2011-12: {len(ecvma)} households linked")
    print(f"EHCVM 2021-22 → 2018-19: {len(links)} households linked "
          f"({counts['same_number']} by their own number alone, {counts['by_people']} by their "
          f"people, {counts['against_flag'] + counts['found_by_people']} against the panel flag), "
          f"{len(own)} not linked and "
          f"given an id of their own")
