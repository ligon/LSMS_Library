#!/usr/bin/env python3
"""Build panel IDs for Tanzania using head-tracking for household splits.

This script bypasses the generic local_tools.panel_ids() function because
Tanzania needs bespoke handling:

1. The 2008-15 UPD has no household splits (UPHI maps 1:1 per round).
2. The 2019-20 and 2020-21 waves have ~200 splits each.  When a household
   divides, the split containing the original head (hh_b06 == 1) inherits
   the canonical ID.  Split-offs are new households starting from that wave.
   In 2019-20, when no household's current head was previous member 1 (the
   former head is absent, or present but no longer head), the ORIGINAL
   household (hh_a10) inherits instead of the first cover row (GH #1497).
   A family with no ORIGINAL household gives it to the household holding the
   former head, if one is observed, and otherwise to the first cover row.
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
from tanzania import map_08_15, _map_with_head_tracking

#: The two values of the 2019-20 cover's ``hh_a10``, "Is this household an
#: original household or a split-off?".  ORIGINAL is exactly the frame (a
#: nonblank ``sdd_cluster``): 858 households, the other 326 SPLIT-OFF.
ORIGINAL = 'ORIGINAL HOUSEHOLD'
SPLIT_OFF = 'SPLIT-OFF HOUSEHOLD'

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


def main():
    # --- Phase 1: Build raw linkage per wave ---

    # 2008-15: UPHI-based with composite IDs for household splits (#114)
    cover_08 = get_dataframe('../2008-15/Data/upd4_hh_a.dta')
    linkage_08 = map_08_15(cover_08[['r_hhid', 'round', 'UPHI']], ['r_hhid', 'round', 'UPHI'])

    # 2019-20: head-tracking for splits; the ORIGINAL household takes the
    # fallback (GH #1497).  2020-21's fallback is a separate, unruled question.
    cover_19 = get_dataframe('../2019-20/Data/HH_SEC_A.dta')
    roster_19 = get_dataframe('../2019-20/Data/HH_SEC_B.dta')
    linkage_19 = _map_with_head_tracking(
        cover_19, roster_19, 'sdd_hhid', 'y4_hhid')
    linkage_19, _ = original_household_fallback(
        linkage_19, cover_19, roster_19, 'sdd_hhid', 'y4_hhid')
    linkage_19['t'] = '2019-20'

    # 2020-21: head-tracking for splits
    cover_20 = get_dataframe('../2020-21/Data/hh_sec_a.dta')
    roster_20 = get_dataframe('../2020-21/Data/hh_sec_b.dta')
    linkage_20 = _map_with_head_tracking(
        cover_20, roster_20, 'y5_hhid', 'y4_hhid')
    linkage_20['t'] = '2020-21'

    recursive_D, updated_ids = chain(pd.concat([
        linkage_08.reset_index(),
        linkage_19,
        linkage_20,
    ]))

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
