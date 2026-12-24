#!/usr/bin/env python3
"""Build panel IDs for Tanzania using head-tracking for household splits.

This script bypasses the generic local_tools.panel_ids() function because
Tanzania needs bespoke handling:

1. Households split in every round of the 2008-15 UPD, and a UPHI is a line of
   descent, not a household: several can share one r_hhid.  ``map_08_15``
   (``tanzania.py``) links the households whose number ends in 01 / 001 by their
   lowest UPHI, ranked afresh in every round.  That suffix means "holds member 1
   of the household it came from", NOT "is the original household": a split-off
   that kept its own member 1 has it too.  So when a household is missing from a
   round's ranking, its split-off moves up and takes its id.  Rounds 3 and 4 also
   use the same number format for unrelated households.  ``repair_2008_15``
   corrects both from 2012-13 on (GH #2425); 2010-11 is served as ranked.
2. The 2019-20 and 2020-21 waves have ~200 splits each.  When a household
   divides, the split containing the original head (hh_b06 == 1) inherits
   the canonical ID.  Split-offs are new households starting from that wave.
   In 2019-20, when no household's current head was previous member 1 (the
   former head is absent, or present but no longer head), the ORIGINAL
   household (hh_a10) inherits instead of the first cover row (GH #1497).
   A family with no ORIGINAL household gives it to the household holding the
   former head, if one is observed, and otherwise to the first cover row.
   2020-21 has the first cover row there: its fallback is not ruled on.
3. 2020-21 links to 2014-15 (refresh panel), not to 2019-20 (extended panel).

Importing this file reads and writes nothing; `make panel-ids` runs it as a
script, which rewrites the two committed JSON files for review.
"""
import inspect
import json
from pathlib import Path as _Path
import sys
import pandas as pd

_HERE = _Path(__file__).resolve().parent
sys.path.append('../../_')
if str(_HERE) not in sys.path:
    sys.path.append(str(_HERE))
from lsms_library.local_tools import format_id, RecursiveDict, get_dataframe
from tanzania import map_08_15, _map_with_head_tracking, _is_primary_hhid

#: The two values of the 2019-20 cover's ``hh_a10``, "Is this household an
#: original household or a split-off?".  ORIGINAL is exactly the frame (a
#: nonblank ``sdd_cluster``): 858 households, the other 326 SPLIT-OFF.
ORIGINAL = 'ORIGINAL HOUSEHOLD'
SPLIT_OFF = 'SPLIT-OFF HOUSEHOLD'

#: The rounds of the 2008-15 Uniform Panel (``round`` 1 to 4).
ROUNDS = ('2008-09', '2010-11', '2012-13', '2014-15')

#: Two round 3 numbers the Uniform Panel corrected (its Basic Information Document,
#: p. 14).  The Extended round 4 cover still names the old ones.
CORRECTED_ROUND_3 = {'1875-105': '1877-001', '2431-105': '2432-006'}

#: What a 2012-13 household is served under when 2014-15 gave its number to an
#: unrelated household.
REUSED_PREFIX = 'Y3-'

#: Links kept although the two households share no person number: household -> the
#: earlier holder of its id.  Ruling (@ligon, 2026-12-24, GH #2425).  0771-001 is a
#: woman of 49, a former member of the holder's household, with three grandchildren
#: recorded as new members: boys of 13 and 9 and a girl of 7.  In 2010-11 the holder,
#: in the same cluster, had boys of 11 and 7 and a girl of 4, and was not interviewed
#: in 2012-13.  They are taken to be the same children under new person numbers.
SAME_PEOPLE_NEW_NUMBERS = {('2012-13', '0771-001'): ('2010-11', '0701008005002401')}

#: The helper's own parameters, so its roster variables are the defaults here too.
_HELPER = inspect.signature(_map_with_head_tracking).parameters


def original_household_fallback(linkage, cover_df, roster_df, current_id, previous_id,
                                head_var=_HELPER['head_var'].default,
                                prev_member_var=_HELPER['prev_member_var'].default,
                                original_var='hh_a10'):
    """Give a fallback family's canonical ID to its ORIGINAL household (GH #1497).

    ``_map_with_head_tracking`` (``tanzania.py``, pinned by the #905 digest) gives
    a split family's canonical ID to the household whose current HEAD was
    previous member 1.  When no household qualifies -- the former head is absent,
    or present but no longer head -- it takes the first cover row.  Ruling
    (@ligon, 2026-12-01): in those cases the ORIGINAL household (``hh_a10``)
    takes it instead.  The first-cover-row household becomes a new household.

    A family the helper head-tracked is left alone.  A fallback family with no
    ORIGINAL household (every member a split-off) follows the second ruling of
    2026-12-01, "Former head's household": the household holding the former head
    takes the canonical ID where one is observed, and otherwise the first cover
    row keeps it.  The former head is the roster person whose OWN previous
    household is the family's ``previous_id`` and whose ``prev_member_var`` is 1:
    a person-level key, because people from different previous households can
    share a current household.  Every NPS4 head is member 1.  These are refused
    rather than resolved: a family with more than one ORIGINAL household, and a
    family with no ORIGINAL household whose former head is observed outside it.

    Args:
        linkage: ``_map_with_head_tracking(cover_df, roster_df, current_id,
            previous_id, head_var, prev_member_var)``, columns ``i``/``previous_i``.
        cover_df, roster_df: the frames the helper was given, with labels.  The
            roster also carries ``previous_id``, each person's own previous household.
        head_var, prev_member_var: default to the helper's own defaults; pass
            whatever the helper was given.

    Returns:
        ``(linkage, decisions)``: the linkage with each moved row's ``i``
        replaced in place, and one row per fallback family (``previous_i``,
        ``first``, ``original``, ``former_head``, ``selected``, ``rule``).

    Raises:
        ValueError: on an ``hh_a10`` label outside ORIGINAL/SPLIT-OFF, a family
            refused as above, or a helper selection this function does not
            reproduce.
    """
    status = cover_df[original_var].astype('string').str.strip()
    unknown = set(status.dropna()) - {ORIGINAL, SPLIT_OFF}
    if unknown:
        raise ValueError(f'{original_var}: labels {sorted(unknown)} are neither '
                         f'{ORIGINAL!r} nor {SPLIT_OFF!r}; read the cover with its labels')
    is_original = dict(zip(cover_df[current_id].map(format_id),
                           status.eq(ORIGINAL).fillna(False).astype(bool)))

    # The helper's own family frame and continuation predicate.
    heads = roster_df[roster_df[head_var] == 'HEAD'][[current_id, prev_member_var]]
    heads = heads.dropna(subset=[prev_member_var])
    merged = pd.merge(cover_df[[current_id, previous_id]].dropna(), heads, on=current_id, how='left')
    splits = merged[merged.duplicated(subset=[previous_id], keep=False)]

    # Where each previous household's former head (member 1) lives now.
    former = roster_df[roster_df[prev_member_var] == 1.0][[current_id, previous_id]].dropna()
    holders = {}
    for hh, prev_val in zip(former[current_id], former[previous_id]):
        holders.setdefault(format_id(prev_val), []).append(format_id(hh))

    linkage = linkage.reset_index(drop=True).copy()
    decisions = []
    for prev_val, group in splits.groupby(previous_id):
        if (group[prev_member_var] == 1.0).any():
            continue                      # head-tracked: the helper's choice stands
        prev = format_id(prev_val)
        members = list(dict.fromkeys(group[current_id].map(format_id)))
        row = linkage.index[linkage['previous_i'] == prev]
        if len(row) != 1 or linkage.at[row[0], 'i'] != members[0]:
            raise ValueError(f'{prev}: the helper did not select the first cover row')
        originals = [h for h in members if is_original.get(h, False)]
        if len(originals) > 1:
            raise ValueError(f'{prev}: {len(originals)} ORIGINAL households; GH #1497 names one')
        holder = holders.get(prev, [])
        if originals:
            selected, rule = originals[0], 'original_household'
        elif holder:
            if len(holder) != 1 or holder[0] not in members:
                raise ValueError(f'{prev}: former head observed in {holder}, not in one '
                                 f'household of the family; GH #1497 does not cover it')
            selected, rule = holder[0], 'former_head_household'
        else:
            selected, rule = members[0], 'first_cover_row_no_former_head'
        linkage.at[row[0], 'i'] = selected
        decisions.append({'previous_i': prev, 'first': members[0],
                          'original': originals[0] if originals else None,
                          'former_head': holder[0] if len(holder) == 1 else None,
                          'selected': selected, 'rule': rule})
    if linkage['i'].duplicated().any():
        raise ValueError('a household is linked twice')
    return linkage, pd.DataFrame(decisions, columns=['previous_i', 'first', 'original',
                                                     'former_head', 'selected', 'rule'])


def repair_2008_15(linkage, persons, previous):
    """Correct the 2012-13 and 2014-15 links of ``map_08_15`` (GH #2425).

    An id stays with a household only if it shares a person with the household that
    last held the id.  Otherwise the household gives it up, and:

    - the last holder's own 01 / 001 household takes the id, if there is one;
    - the household that gave it up takes the id of its own previous household (the
      number on its cover), if that one already has a panel id or is linked to it
      today.  Otherwise it is served under its own number;
    - a household displaced by either step is settled the same way.

    Then a 2012-13 household whose id is also held by an unrelated 2014-15 household
    takes its previous household's id on the same terms, or else its own number with
    :data:`REUSED_PREFIX`.  Nothing changes in 2008-09 or 2010-11.

    Links the rule leaves out are not added: a split-off served under its own number
    does not pass that number on, except to a household linked to it already.

    Args:
        linkage: ``map_08_15(...).reset_index()``, columns ``t``/``i``/``previous_i``.
        persons: ``{(wave, household): set of UPI}`` for every cover household.
        previous: ``{(wave, household): (previous wave, household)}`` as recorded on
            the covers of rounds 3 and 4.

    Returns:
        ``(linkage, prefixed)``: the corrected linkage, and ``{number: id}`` of the
        2012-13 households served under a prefixed number.  Those are not links.

    Raises:
        ValueError: if a household has two 01 / 001 households in one later round, if
            two households would share an id, or if a link named in
            :data:`SAME_PEOPLE_NEW_NUMBERS` is not as described there.
    """
    def share(a, b):
        return bool(persons[a] & persons[b])

    today = {k: k[1] for k in persons}
    today.update({(t, i): p for t, i, p in linkage[['t', 'i', 'previous_i']].itertuples(index=False)})
    served = dict(today)
    linked = {k for k in today if today[k] != k[1]}

    child = {}
    for k, p in previous.items():
        if _is_primary_hhid(k[1]) and share(p, k):
            if p in child:
                raise ValueError(f'{p}: two households numbered as its continuation, {child[p]} and {k}')
            child[p] = k

    def inherited(k):
        """The id of k's previous household, or None where k may not take it."""
        p = previous.get(k)
        if p is None or child.get(p) != k:
            return None
        return served[p] if served[p] != p[1] or today[p] == today[k] else None

    def own_number(k):
        reused = k[0] == ROUNDS[2] and (ROUNDS[3], k[1]) in persons and not share(k, (ROUNDS[3], k[1]))
        return REUSED_PREFIX + k[1] if reused else k[1]

    for n, wave in enumerate(ROUNDS[2:], start=2):
        last = {}                                    # id -> the household that last held it
        for t in ROUNDS[:n]:
            last.update({served[k]: k for k in persons if k[0] == t})
        here = [k for k in persons if k[0] == wave]
        holder = {served[k]: k for k in here}
        todo = []
        for k in here:
            before = last.get(served[k])
            if k in linked and before is not None and not share(before, k):
                if SAME_PEOPLE_NEW_NUMBERS.get(k) != before:
                    todo.append(k)
        settled = {}
        while todo:
            k = todo.pop()
            if k in settled:
                continue
            settled[k] = inherited(k) or own_number(k)
            if settled[k] in holder:                 # displaced
                todo.append(holder[settled[k]])
            heir = child.get(last.get(served[k]))    # the last holder's own continuation
            if heir is not None and heir[0] == wave:
                todo.append(heir)
        served.update(settled)

    in_2014 = {served[k]: k for k in persons if k[0] == ROUNDS[3]}
    in_2012 = {served[k] for k in persons if k[0] == ROUNDS[2]}
    for k in [k for k in persons if k[0] == ROUNDS[2]]:
        other = in_2014.get(served[k])
        if other is not None and not share(k, other):
            new = inherited(k)
            served[k] = new if new and new not in in_2012 else REUSED_PREFIX + k[1]

    for k, before in SAME_PEOPLE_NEW_NUMBERS.items():
        if k not in persons:
            continue
        if share(before, k) or served[k] != served[before]:
            raise ValueError(f'{k}: no longer the link SAME_PEOPLE_NEW_NUMBERS describes; review it')
    for wave in ROUNDS:
        ids = [served[k] for k in persons if k[0] == wave]
        if len(ids) != len(set(ids)):
            raise ValueError(f'{wave}: two households share an id')

    prefixed = {k[1]: i for k, i in served.items() if i.startswith(REUSED_PREFIX)}
    order = [(t, i) for t, i in linkage[['t', 'i']].itertuples(index=False)]
    order += sorted(k for k in persons if served[k] != k[1] and k not in linked)
    rows = [(t, h, served[(t, h)]) for t, h in order if served[(t, h)] != h and h not in prefixed]
    return pd.DataFrame(rows, columns=['t', 'i', 'previous_i']), prefixed


def persons_and_previous(roster, cover, cover_round_3, cover_extended):
    """The two inputs :func:`repair_2008_15` needs, from the released files.

    ``roster`` / ``cover`` are the Uniform Panel's (``upd4_hh_b`` / ``upd4_hh_a``); the
    other two are the round 3 and Extended round 4 covers, whose ``hh_a09`` is the
    previous round's household number.  Refresh households have none.
    """
    text = lambda s: s.astype('string').str.strip()
    persons = {(ROUNDS[int(r) - 1], h): set() for r, h in zip(cover['round'], text(cover['r_hhid']))}
    for r, h, upi in zip(roster['round'], text(roster['r_hhid']), roster['UPI']):
        if (ROUNDS[int(r) - 1], h) in persons:
            persons[(ROUNDS[int(r) - 1], h)].add(int(upi))
    empty = [k for k, v in persons.items() if not v]
    if empty:
        raise ValueError(f'{len(empty)} cover households have no roster rows: {empty[:5]}')
    previous = {}
    for frame, number, n in ((cover_round_3, 'y3_hhid', 2), (cover_extended, 'y4_hhid', 3)):
        for h, p in zip(text(frame[number]).replace(CORRECTED_ROUND_3),
                        text(frame['hh_a09']).replace(CORRECTED_ROUND_3)):
            k, before = (ROUNDS[n], h), (ROUNDS[n - 1], p)
            if k in persons and before in persons:
                previous[k] = before
    return persons, previous


def with_head_label(roster, head_var=_HELPER['head_var'].default):
    """The roster with its relation labels in capitals, as the helper compares them.

    ``_map_with_head_tracking`` looks for ``HEAD``.  The 2020-21 roster spells it
    ``head``, so until GH #2425 nobody was found and every split family went to its
    first cover row (one of them, 2450-001, to a household sharing nobody with it).
    """
    label = roster[head_var].astype('string').str.strip().str.upper().fillna('').astype(object)
    if not label.eq('HEAD').any():
        raise ValueError(f'{head_var}: nobody is labelled HEAD; read the roster with its labels')
    return roster.assign(**{head_var: label})


def chain(all_linkage):
    """Phase 2: build updated_ids by chaining backward to canonical IDs.

    We do this ourselves instead of calling local_tools.panel_ids() to avoid
    the update_id() function which creates phantom retroactive entries.

    Returns ``(recursive_D, updated_ids)``.
    """
    sorted_waves = sorted(all_linkage['t'].unique())
    updated_ids = {}
    recursive_D = RecursiveDict()

    for wave in sorted_waves:
        wave_df = all_linkage[all_linkage['t'] == wave][['i', 'previous_i']].dropna()
        wave_matches = dict(zip(wave_df['i'], wave_df['previous_i']))

        # Determine the previous wave for chaining
        idx = sorted_waves.index(wave)
        if wave == '2020-21':
            prev_wave = '2014-15'  # refresh panel links to round 4
        elif idx > 0:
            prev_wave = sorted_waves[idx - 1]
        else:
            prev_wave = None

        if prev_wave and prev_wave in updated_ids:
            prev_matches = updated_ids[prev_wave]
            # Chase each previous_i back to its canonical form
            wave_matches = {k: prev_matches.get(v, v)
                            for k, v in wave_matches.items()}
            recursive_D.update({(wave, k): (prev_wave, v)
                                for k, v in wave_matches.items()})

        # Store as-is -- no update_id(), no phantom creation
        updated_ids[wave] = wave_matches

    return recursive_D, updated_ids


def build():
    """The crosswalk from the released files: ``(recursive_D, updated_ids)``."""
    # --- Phase 1: Build raw linkage per wave ---

    # 2008-15: UPHI-based with composite IDs for household splits (#114)
    cover_08 = get_dataframe('../2008-15/Data/upd4_hh_a.dta')
    linkage_08 = map_08_15(cover_08[['r_hhid', 'round', 'UPHI']], ['r_hhid', 'round', 'UPHI'])
    persons, previous = persons_and_previous(
        get_dataframe('../2008-15/Data/upd4_hh_b.dta'), cover_08,
        get_dataframe('../2008-15/Data/NPS-R3/HH_SEC_A.dta'),
        get_dataframe('../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_a.dta'))
    linkage_08, prefixed = repair_2008_15(linkage_08.reset_index(), persons, previous)

    # 2019-20: head-tracking for splits; the ORIGINAL household takes the
    # fallback (GH #1497).  2020-21's fallback is a separate, unruled question.
    cover_19 = get_dataframe('../2019-20/Data/HH_SEC_A.dta')
    roster_19 = with_head_label(get_dataframe('../2019-20/Data/HH_SEC_B.dta'))
    linkage_19 = _map_with_head_tracking(
        cover_19, roster_19, 'sdd_hhid', 'y4_hhid')
    linkage_19, _ = original_household_fallback(
        linkage_19, cover_19, roster_19, 'sdd_hhid', 'y4_hhid')
    linkage_19['t'] = '2019-20'

    # 2020-21: head-tracking for splits
    cover_20 = get_dataframe('../2020-21/Data/hh_sec_a.dta')
    roster_20 = with_head_label(get_dataframe('../2020-21/Data/hh_sec_b.dta'))
    linkage_20 = _map_with_head_tracking(
        cover_20, roster_20, 'y5_hhid', 'y4_hhid')
    linkage_20['t'] = '2020-21'

    recursive_D, updated_ids = chain(pd.concat([
        linkage_08,
        linkage_19,
        linkage_20,
    ]))
    # Renamed, not linked: in updated_ids only, so panel_ids.json holds links alone.
    updated_ids[ROUNDS[2]].update(prefixed)
    return recursive_D, updated_ids


def main():
    recursive_D, updated_ids = build()

    # --- Phase 3: Write JSON outputs ---

    # GH #914: write beside THIS script, never into the process's cwd.  These two
    # files are committed sources; `make panel-ids` regenerates them in place for a
    # maintainer to review as a diff.  Resolving off __file__ means a maintainer who
    # runs the script from somewhere other than `_/` updates the tracked files
    # rather than scattering copies.
    with open(_HERE / 'panel_ids.json', 'w') as f:
        json_ready = {','.join(k): ','.join(v) for k, v in recursive_D.data.items()}
        json.dump(json_ready, f)

    with open(_HERE / 'updated_ids.json', 'w') as f:
        json.dump(updated_ids, f)


if __name__ == '__main__':
    main()
