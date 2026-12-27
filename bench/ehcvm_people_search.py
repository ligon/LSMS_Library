#!/usr/bin/env python3
"""Which 2018-19 household is a 2021-22 EHCVM household without a link?  Compare the people.

    PYTHONPATH=. python bench/ehcvm_people_search.py [Senegal Niger Burkina_Faso Mali] [--list] [--after]

GH #2425.  Every 2021-22 household that is linked to no 2018-19 household is compared with every
2018-19 household of its grappe.  THE RULE.  Take the 2021-22 members who are not coded gone
(``s01q00aa`` = 2) and were born by 2018, and everybody on the 2018-19 list.  Pair them one to one
on sex and birth year (``s01q03c``; the year of the survey less the age where it is missing).  A
2018-19 number passes if

  1. the head has the same sex, and a birth year within one year;
  2. so has a spouse, or at least two children who are half of the shorter list of children;
  3. at least three people, and half of the smaller household, are within one year;
  4. at least three people have exactly the same birth year;
  5. those are at least two more than for any other 2018-19 household of the grappe.

HOW OFTEN IT IS WRONG.  A number that a linked 2021-22 household holds is OCCUPIED: its people are
there, so a household without a link that passes for it is a false hit (or a split).  A number
nobody holds is FREE.  The table gives, per country and by whether the cover speaks for a repeat
(:func:`cover_speaks_for_it`; not the same question in every country), how many pairs were tried
and passed, and the false hits to expect among the free ones: the share of the occupied pairs that
pass, times the free pairs.  None among n occupied pairs does not mean never: up to 3 in n is
compatible with it (95%).

The limits in 4 and 5 were chosen after trying 18 combinations on these same files, so the true
error rate may be higher than the table's.

By default the links are those BEFORE this search (the households it found count as unlinked),
which is what the rule was judged on.  ``--after`` takes the crosswalk as it is, for a next search.
Reads only; ``panel_ids.json`` and the raw files.
"""
from __future__ import annotations

import argparse
import json
from collections import defaultdict

import pandas as pd

from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

OLD, NEW = '2018-19', '2021-22'
SUFFIX = {'Senegal': 'sen', 'Niger': 'ner', 'Burkina_Faso': 'bfa', 'Mali': 'mli'}
GONE, HEAD, SPOUSE, CHILD = 2, 1, 2, 3

#: The links this search led to: ``{2021-22 (grappe, menage): 2018-19 menage}``.  They are
#: spelled out here, and not read from the generators, so that a test can compare the two.
FOUND = {
    'Senegal': {(84, 13): 2, (105, 14): 5, (115, 13): 8, (316, 13): 11, (421, 13): 10,
                (446, 13): 10, (446, 14): 8, (456, 14): 9, (571, 14): 5, (577, 13): 9},
    'Niger': {(221, 18): 9, (221, 19): 3, (221, 20): 12},
    'Burkina_Faso': {},
    'Mali': {(144, 5): 1, (196, 10): 10, (461, 2): 7, (461, 7): 11, (781, 2): 4, (1059, 1): 1},
}
#: Links it changed or removed, as they were before.
BEFORE = {'Senegal': {(276, 5): 5},
          'Burkina_Faso': {(71, 91): 140, (118, 111): 50, (575, 101): 29}}


def _id(country, wave, grappe, menage):
    """The raw household id, as each wave's tables build it."""
    if country == 'Burkina_Faso' and wave == NEW:
        return f'{grappe}{menage:03d}'
    prefix = {'Niger': 'E_', 'Mali': 'EHCVM21_' if wave == NEW else ''}.get(country, '')
    return f'{prefix}{grappe}0{menage:02d}'


def _file(country, wave, name, **kw):
    folder = 'Data/Panel' if (country, wave) == ('Burkina_Faso', NEW) else 'Data'
    path = countries_root() / country / wave / folder
    return get_dataframe(path / f'{name}_me_{SUFFIX[country]}{2018 if wave == OLD else 2021}.dta', **kw)


def people(country, wave):
    """``{(grappe, menage): [(sex, birth year, relationship code)]}``; in 2021-22 those not coded
    gone and born by 2018."""
    d = _file(country, wave, 's01', convert_categoricals=False)
    year = pd.to_numeric(d['s01q03c'], errors='coerce')
    age = pd.to_numeric(d['s01q04a'], errors='coerce')
    born = year.where(year.between(1900, 2022), (2018 if wave == OLD else 2021) - age.where(age < 120))
    keep = born.notna() & d['s01q01'].notna()
    if wave == NEW:
        keep &= d['s01q00aa'].ne(GONE).fillna(True) & born.le(2018)
    out = defaultdict(list)
    for g, m, sex, b, rel in zip(d['grappe'][keep], d['menage'][keep], d['s01q01'][keep], born[keep],
                                 d['s01q02'][keep]):
        out[int(g), int(m)].append((int(sex), int(b), int(rel) if pd.notna(rel) else 0))
    return dict(out)


def pairs(then, now, within, rel=None):
    """The most people of ``then`` and ``now`` that can be paired one to one: same sex, birth
    year within ``within``; only those of relationship ``rel`` if it is given."""
    n = 0
    for sex in (1, 2):
        a, b = (sorted(y for s, y, r in side if s == sex and rel in (None, r)) for side in (then, now))
        while a and b:
            if abs(a[0] - b[0]) <= within:
                n, a, b = n + 1, a[1:], b[1:]
            elif a[0] < b[0]:
                a = a[1:]
            else:
                b = b[1:]
    return n


def compare(then, now):
    """The counts the rule reads, for one 2018-19 and one 2021-22 household."""
    return {'then': len(then), 'now': len(now), 'within_1': pairs(then, now, 1), 'exact': pairs(then, now, 0),
            'head': pairs(then, now, 1, HEAD), 'spouses': pairs(then, now, 1, SPOUSE),
            'children': pairs(then, now, 1, CHILD),
            'fewest_children': min(sum(r == CHILD for *_, r in side) for side in (then, now))}


def passes(row):
    """The five conditions, on one row of :func:`compare` with ``margin`` added."""
    family = row['spouses'] >= 1 or (row['children'] >= 2 and 2 * row['children'] >= row['fewest_children'])
    return bool(row['head'] >= 1 and family
                and row['within_1'] >= 3 and 2 * row['within_1'] >= min(row['then'], row['now'])
                and row['exact'] >= 3 and row['margin'] >= 2)


def links(country, after=False):
    """``{2021-22 (grappe, menage): 2018-19 menage}`` from the committed ``panel_ids.json``."""
    committed = json.loads((countries_root() / country / '_' / 'panel_ids.json').read_text(encoding='utf-8'))
    committed = {k.split(',')[1]: v.split(',')[1] for k, v in committed.items() if k.startswith(NEW)}
    key = {w: {_id(country, w, *k): k for k in _households(country, w)} for w in (OLD, NEW)}
    out = {}
    for current, prior in committed.items():
        here, there = key[NEW][current], key[OLD][prior]
        if here[0] != there[0]:
            raise ValueError(f"{country}: a cross-grappe link cannot be counted by this search")
        out[here] = there[1]
    if not after:
        out = {k: v for k, v in out.items() if k not in FOUND[country]} | BEFORE.get(country, {})
    return out


def _households(country, wave):
    d = _file(country, wave, 's00')
    return list(zip(d['grappe'].astype(int), d['menage'].astype(int)))


def cover_speaks_for_it(country):
    """The 2021-22 households whose cover has an answer that speaks for a repeat.  NOT the same
    answer everywhere:

    Senegal       "interviewed in the 2018/2019 survey?" (``s00q07d``) is Oui
    Burkina Faso  ``s00q07d`` is "Panel, ménage enquêté en 2018/2019", as on all 3,227
    Niger         ``s00q07d`` is Oui, or "same dwelling as then?" (``s00q07e``) is answered although
                  it is Non
    Mali          "same dwelling as then?" (``s00q07e``) is Oui, or the cover gives a grappe and a
                  number of 2018-19 (``s00q07f1``, ``s00q07f2``) and is that of a "ménage
                  sélectionné".  "Interviewed?" (``PanelHH``) is Non on all without a link but 17
    """
    d = _file(country, NEW, 's00')
    text = lambda c: d[c].astype('string').fillna('')
    if country == 'Mali':
        yes = text('s00q07e').eq('Oui') | (d['s00q07f1'].notna() & d['s00q07f2'].notna()
                                           & text('s00q08').str.contains('sélectionné'))
    else:
        yes = text('s00q07d').str.startswith(('Oui', 'Panel'))
        if country == 'Niger':
            yes |= d['s00q07e'].notna()
    return {(int(g), int(m)) for g, m in zip(d['grappe'][yes], d['menage'][yes])}


def search(country, after=False):
    """One row per household without a link and 2018-19 household of its grappe: the counts,
    ``margin`` (exact, less the best other of the grappe), ``holder`` (the 2021-22 menage that is
    linked to the number), ``free``, ``cover_speaks_for_it``, ``passes``."""
    then, now, held, yes = people(country, OLD), people(country, NEW), links(country, after), cover_speaks_for_it(country)
    holder = {(k[0], v): k[1] for k, v in held.items()}
    grappes = defaultdict(list)
    for g, m in sorted(then):
        grappes[g].append(m)
    rows = []
    for (g, m), mine in sorted(now.items()):
        if (g, m) in held:
            continue
        here = [{'grappe': g, 'menage': m, 'number': n, **compare(then[g, n], mine)} for n in grappes[g]]
        for i, r in enumerate(here):
            r['margin'] = r['exact'] - max((o['exact'] for j, o in enumerate(here) if j != i), default=0)
            r['holder'] = holder.get((g, r['number']))
            r['free'], r['cover_speaks_for_it'], r['passes'] = r['holder'] is None, (g, m) in yes, passes(r)
        rows += here
    return pd.DataFrame(rows)


def rates(found):
    """Per cover answer: free and occupied pairs tried and passed, and the false hits to expect."""
    out = []
    for yes, part in found.groupby('cover_speaks_for_it'):
        free, occupied = part[part['free']], part[~part['free']]
        out.append({'cover_speaks_for_it': yes, 'free_pass': int(free['passes'].sum()), 'free': len(free),
                    'occupied_pass': int(occupied['passes'].sum()), 'occupied': len(occupied),
                    'expected_false': round(occupied['passes'].mean() * len(free), 1) if len(occupied) else None})
    return pd.DataFrame(out).sort_values('cover_speaks_for_it', ascending=False, ignore_index=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('countries', nargs='*', default=list(SUFFIX), metavar='COUNTRY')
    ap.add_argument('--list', action='store_true', help='also print every pair that passes')
    ap.add_argument('--after', action='store_true', help='take the committed crosswalk as it is')
    args = ap.parse_args()
    for country in args.countries:
        found = search(country, args.after)
        print(f'\n{country}\n{rates(found).to_string(index=False)}')
        if args.list:
            print(found[found['passes']].drop(columns='passes').to_string(index=False))


if __name__ == '__main__':
    main()
