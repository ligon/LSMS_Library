"""Cote d'Ivoire 1985-89: what relationship codes 7 and 10 stand for.

Question 3 of the roster has no code for a grandchild or a stepchild.  Grandchildren
are in code 10, ``AUTRE PARENTS DU CHEF, SON EPOUSE OU MARI``, and code 7,
``BEAU-FILS/BELLE-FILLE``, means either a stepchild or a child-in-law.  The two are
told apart, where possible, by who the person's parents and spouse are: section 1B
gives the line numbers of a father (``FID``) and mother (``MID``) who live in the
household, and section 1A that of the spouse (``SID``).
The wife of the head's brother, also in code 7, is served as a sister-in-law.

No other code is touched, and every person of code 7, and of code 10 where a relationship
is served, carries a key of ``_/derivations.yml``.  See ``_/CONTENTS.org``, "Codes 7 and
10: read from the parents and the spouse".
"""
from collections import defaultdict
from pathlib import Path

import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

#: wave: (section 1A, section 1B).
FILES = {'1985-86': ('F01A.DAT', 'F01B.DAT'), '1986-87': ('F01A.DAT', 'F01B.DAT'),
         '1987-88': ('F01A.DAT', 'F01B.DAT'), '1988-89': ('SEC01A.DAT', 'SEC01B.DAT')}
HOUSEHOLD = ['CLUST', 'NH']
LINE = [*HOUSEHOLD, 'PID']

#: registry key: (code, the label served).
SERVED = {
    'CotedIvoire::household_roster::code-10-grandchild': (10, 'Grandchild'),
    'CotedIvoire::household_roster::code-10-stepchild': (10, 'Stepchild'),
    'CotedIvoire::household_roster::code-7-stepchild': (7, 'Stepchild'),
    'CotedIvoire::household_roster::code-7-in-law-by-spouse': (7, 'Son/Daughter-In-Law'),
    'CotedIvoire::household_roster::code-7-sibling-spouse': (7, 'Brother/Sister-In-Law'),
    'CotedIvoire::household_roster::code-7-in-law-by-marriage': (7, 'Son/Daughter-In-Law'),
    'CotedIvoire::household_roster::code-7-undecided': (7, 'Stepchild Or Child-In-Law'),
}
(GRANDCHILD, STEPCHILD_10, STEPCHILD_7, IN_LAW_BY_SPOUSE, SIBLING_SPOUSE,
 IN_LAW_BY_MARRIAGE, UNDECIDED) = SERVED


def _key(code, head_is_parent, head_spouse_is_parent, near_head, parents, spouses, married):
    """The rule for one person; *parents* and *spouses* are those relatives' own codes."""
    if head_spouse_is_parent and not head_is_parent:
        return STEPCHILD_10 if code == 10 else STEPCHILD_7
    if code == 10:
        return GRANDCHILD if 3 in parents and not head_is_parent and not near_head else None
    if parents:                                     # a blood relative's child, or unclear
        return UNDECIDED
    if spouses & {3, 6}:                            # the head's child or nephew
        return IN_LAW_BY_SPOUSE
    if 5 in spouses:                                # the head's sibling
        return SIBLING_SPOUSE
    return IN_LAW_BY_MARRIAGE if married or spouses else UNDECIDED


def derive_relationship(roster, parents):
    """The registered function: one row per person of codes 7 and 10.

    *roster* and *parents* are sections 1A and 1B as released.  Returns their own answers,
    the codes of the parents and spouses found in the household (``FID.REL``, ``MID.REL``,
    ``SID.REL``), and ``Relationship`` and ``Derivation`` (both NA where nothing is served).
    """
    roster = roster.apply(pd.to_numeric, errors='coerce')
    parents = parents.apply(pd.to_numeric, errors='coerce')
    # A few lines are entered twice; the first is read.
    roster = roster.dropna(subset=['PID', 'REL']).drop_duplicates(LINE)
    parents = parents.dropna(subset=LINE).drop_duplicates(LINE)
    people = roster[[*LINE, 'REL', 'SID', 'MAR']].merge(
        parents[[*LINE, 'FRES', 'FID', 'MRES', 'MID']], on=LINE, how='left')

    households = defaultdict(dict)                  # {household: {line: person}}
    for p in people.itertuples(index=False):
        households[p.CLUST, p.NH][int(p.PID)] = p

    rows = []
    for lines in households.values():
        code = {pid: int(p.REL) for pid, p in lines.items()}

        def listed(number, pid):
            return {int(number)} if pd.notna(number) and number != pid and number in lines else set()

        father = {pid: listed(p.FID, pid) for pid, p in lines.items()}
        mother = {pid: listed(p.MID, pid) for pid, p in lines.items()}
        spouse = defaultdict(set)                   # either of the two can name the other
        for pid, p in lines.items():
            for other in listed(p.SID, pid):
                spouse[pid].add(other)
                spouse[other].add(pid)
        heads = [pid for pid in lines if code[pid] == 1]
        head = {heads[0]} if len(heads) == 1 else set()
        head_spouse = {pid for pid in lines if code[pid] == 2}.union(*(spouse[h] for h in head))
        head_parent = set().union(*(father[h] | mother[h] for h in head))

        # A parent in code 10 who names the head as a parent counts as the head's child too
        # (one person's mother).
        as_parent = {pid: 3 if code[pid] == 10 and (father[pid] | mother[pid]) & head else code[pid]
                     for pid in lines}

        for pid, p in lines.items():
            if code[pid] not in (7, 10):
                continue
            own = father[pid] | mother[pid]
            key = _key(code[pid], bool(own & head), bool(own & head_spouse),
                       pid in head_parent or bool(own & head_parent),
                       {as_parent[q] for q in own}, {code[q] for q in spouse[pid]},
                       p.MAR in (1, 2, 3, 4))
            rows.append({
                **p._asdict(),
                'FID.REL': next((code[q] for q in father[pid]), pd.NA),
                'MID.REL': next((code[q] for q in mother[pid]), pd.NA),
                'SID.REL': ', '.join(map(str, sorted(code[q] for q in spouse[pid]))) or pd.NA,
                'Relationship': SERVED[key][1] if key else pd.NA,
                'Derivation': key or pd.NA})
    return pd.DataFrame(rows)


def _derived(wave):
    data = Path(countries_root()) / 'CotedIvoire' / wave / 'Data'
    out = derive_relationship(*(get_dataframe(str(data / name)) for name in FILES[wave]))
    # The household id as cotedivoire.i() writes it.
    i = [format_id(c) + format_id(h, zeropadding=3) for c, h in zip(out['CLUST'], out['NH'])]
    out.index = pd.MultiIndex.from_arrays(
        [[wave] * len(out), i, [format_id(p) for p in out['PID']]], names=['t', 'i', 'pid'])
    return out


def serve(df, wave):
    """The ``household_roster`` hook: write the derived relationships and their keys."""
    derived = _derived(wave).dropna(subset=['Derivation'])
    people = pd.MultiIndex.from_arrays([df.index.get_level_values(n) for n in derived.index.names])
    missing = derived.index.difference(people)
    if len(missing):
        raise ValueError(f'{wave}: {len(missing)} derived relationships match no roster line')
    df = df.copy()
    found = derived.reindex(people)
    df['Relationship'] = df['Relationship'].where(
        found['Relationship'].isna().to_numpy(), found['Relationship'].to_numpy())
    df['Derivation'] = pd.array(found['Derivation'], dtype='string')
    return df


def _inputs(key):
    def inputs(wave):
        out = _derived(wave)
        return out[out['Derivation'].eq(key).fillna(False)].drop(
            columns=[*LINE, 'Relationship', 'Derivation'])
    inputs.__doc__ = f'The registry ``inputs`` of {key}, at (t, i, pid).'
    return inputs


inputs_grandchild = _inputs(GRANDCHILD)
inputs_stepchild_10 = _inputs(STEPCHILD_10)
inputs_stepchild_7 = _inputs(STEPCHILD_7)
inputs_in_law_by_spouse = _inputs(IN_LAW_BY_SPOUSE)
inputs_sibling_spouse = _inputs(SIBLING_SPOUSE)
inputs_in_law_by_marriage = _inputs(IN_LAW_BY_MARRIAGE)
inputs_undecided = _inputs(UNDECIDED)
