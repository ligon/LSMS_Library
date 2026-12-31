#!/usr/bin/env python3
"""Build Togo's panel crosswalk: EHCVM-2 2021-22 -> EHCVM-1 2018 (GH #2748).

Regenerate Togo's Design A crosswalk (``panel_ids.json`` / ``updated_ids.json``)
with ``make panel-ids`` and review the diff before committing. The two JSON
files are committed sources (GH #914, #894).

THE RULE.  A 2021-22 household is linked to the 2018 household with the SAME
``(grappe, menage)`` when, and only when:

  1. ``2021-22/Data/ehcvm_ponderations_tgo2021.dta`` flags it ``panel == 1``
     (producer panel indicator), and
  2. that ``(grappe, menage)`` is a household of the 2018 cover
     ``2018/Data1/s00_me_tgo2018.dta`` (satisfied by all 4,044 ``panel == 1``
     households).

THE EXCEPTIONS, BY NAME.  In 29 households the people decide and not the flag
(maintainer, two rulings of 2026-12-31, GH #2748), as in Burkina Faso, Mali, Niger
and Senegal.
The evidence is members of the same sex with the same full birth date in both
raw rosters, leaving out dates that are often rounded guesses.  ``CONTENTS.org``
gives it for each household.

  - ``LINKED_BY_PEOPLE``: four households have the people of a 2018 household of
    another number and are linked to it.  48-8 is 2018's 48-11, 76-15 is 76-5,
    377-1 is 377-3, and 470-3 has the three children of 470-7.
  - ``OTHER_PEOPLE``: 2021-22's 470-7 is another family and is not linked.
    2021-22's 48-11 is not linked either, by the flag.
  - ``LINKED_BY_NAME``: 24 households with ``panel == 2`` share two or more exact
    birth dates with the 2018 household of the same number, and none with any
    other in the cluster.  They are linked to it.

EVIDENCE FOR THE RULE. In Togo's 2021-22 roster ``s01_me_tgo2021.dta``,
``s01q00aa`` is blank on all 28,815 rows. We cannot tell which preloaded
members left or apply Benin's retention test (GH #1705).
The cover and weights files carry three disagreeing panel indicators.

  - ``s00_me_tgo2021.dta`` ``PanelHH`` (``'Ménage panel'``: 4,377; ``'Ménage non-panel'``: 2,085),
  - ``ehcvm_ponderations_tgo2021.dta`` ``panel`` (code 1: 4,044; code 2: 2,418),
  - ``s00_me_tgo2021.dta`` ``s00q07d`` ("interviewed in 2018/19?": 1: 3,938; 2: 2,524).

Every one of the 1,054 ``(grappe, panel)`` groups has one ``poids``.
Grouping by ``(grappe, PanelHH)`` mixes weights in 359 groups across 323
clusters. Head sex agrees across the raw s01 rosters on 96.1% of all links.
The two disagreement groups appear in ``derivations.yml``.

Only the second fieldwork group records ``s00q07f1`` / ``s00q07f2`` pairs.
Every explicit destination has a 2018 roster. Some differing records lack
a 2018 roster at their current number. A comparison is then unavailable.
Neither these fields nor demographic scores determine the map. See
``CONTENTS.org`` under GH #2748 for denominators and limitations (GH #2425).

Measured on the release held at ``fc42f3ab`` (``__main__`` refuses a release whose
counts differ), by the flags alone and then with the names:

  panel == 1, PanelHH == 'Ménage panel', key recurs     3,935  -> linked
  panel == 1, PanelHH == 'Ménage non-panel', key recurs   109  -> linked (disclosed)
  panel == 1, no 2018 key                                   0
  panel == 2, PanelHH == 'Ménage panel', key recurs       431  -> own id (disclosed)
  panel == 2, PanelHH == 'Ménage panel', new key           11  -> own id
  panel == 2, PanelHH == 'Ménage non-panel', key recurs   966  -> own id
  panel == 2, PanelHH == 'Ménage non-panel', new key    1,010  -> own id
  by name: linked to another number                         4  (2 were linked to their own)
  by name: not linked                                       1  (was linked)
  by name: linked (21 of the 431, 3 of the 966)            24  (were not)
  total linked                                          4,069  = 4,044 - 1 + 2 + 24
  total keeping own E2_ id                              2,393
  duplicate targets                                         0

THE IDS.  2018's ``i`` is ``togo.i`` = ``format_id(grappe) + '0' +
format_id(menage, zeropadding=2)``; 2021-22's is ``2021-22/_/mapping.i`` = the
same digits behind ``mapping.ID_PREFIX`` (``'E2_'``).  Both formatters are
imported here, not re-implemented, so the crosswalk cannot drift from the ids
the tables serve.  ``updated_ids['2021-22']`` maps each of the 4,069 linked
households' ``E2_`` id onto its bare 2018 id (``E2_48008`` onto ``48011``); every
other 2021-22 household keeps its ``E2_`` id, preventing recurring unlinked keys
from colliding with their 2018 namesakes.

THE SINGLE-PASS HAZARDS (CLAUDE.md, "Panel ID Transitive Chains").  Every key
carries ``E2_`` and no target does, so chains and renames onto occupied 2021-22
ids are impossible by construction and asserted by :func:`check_single_pass`.

THE PANEL WEIGHT.  Every linked household has a ``panel_weight``, the cross-sectional
``poids``, whether or not the survey flagged it (maintainer, 2026-12-31, GH #2748, as
Senegal, Niger and Mali).  ``2021-22/_/mapping.py:sample`` serves it, and NA elsewhere.
"""

import json
from pathlib import Path as _Path

import pandas as pd

from lsms_library._formatting_leaf import load_bindings, load_callable
from lsms_library.local_tools import RecursiveDict, get_dataframe

# GH #914: everything is resolved off THIS file, never the process's cwd, so a
# maintainer running the script from anywhere updates the tracked files.
_HERE = _Path(__file__).resolve().parent
OLD, NEW = '2018', '2021-22'
togo_i = load_callable(_HERE / 'togo.py', 'i')
PREFIX, _followup_i = load_bindings(
    _HERE.parent / NEW / '_' / 'mapping.py', strings=('ID_PREFIX',), callables=('i',)
)

#: Cover ``PanelHH`` labels in ``s00_me_tgo2021.dta``.
COVER_PANEL, COVER_NON_PANEL = 'Ménage panel', 'Ménage non-panel'
#: Producer panel codes in ``ehcvm_ponderations_tgo2021.dta`` column ``panel``.
WEIGHT_PANEL, WEIGHT_NON_PANEL = 1, 2

#: Linked by their people to another 2018 number (maintainer, 2026-12-31):
#: ``{(grappe, menage) in 2021-22: (grappe, menage) in 2018}``.
LINKED_BY_PEOPLE = {(48, 8): (48, 11), (76, 15): (76, 5), (377, 1): (377, 3), (470, 3): (470, 7)}
#: ``panel == 1`` and not linked, by name (same day): its people are others.
OTHER_PEOPLE = frozenset({(470, 7)})
#: ``panel == 2`` and linked to the same number, by name (same day).
LINKED_BY_NAME = frozenset({
    (24, 5), (32, 8), (44, 2), (50, 1), (55, 2), (55, 6), (91, 1), (95, 3),
    (147, 6), (152, 5), (178, 8), (324, 1), (326, 2), (392, 6), (405, 10), (414, 2),
    (415, 2), (416, 8), (435, 6), (446, 5), (470, 4), (477, 9), (501, 8), (539, 6),
})

#: The counts of the release this crosswalk was verified on (``__main__`` refuses another).
EXPECTED = {
    'linked': 4069,
    'panel_both': 3935,
    'ponderations_panel_against_cover_flag': 109,
    'ponderations_panel_no_target': 0,
    'cover_panel_excluded_by_ponderations': 431,
    'cover_panel_no_target': 11,
    'recurring_non_panel': 966,
    'new_non_panel': 1010,
    'linked_by_people': 4,
    'other_people': 1,
    'linked_by_name': 24,
    'own_id': 2393,
}


def _integer(value):
    # Stata can store integer coordinates as floats. Coercion would also
    # accept booleans, dates and strings, or round a fractional string.
    return pd.api.types.is_integer(value) or (
        pd.api.types.is_float(value) and value.is_integer()
    )


def _pair(frame):
    """Unique raw coordinates. The formatter pads menage to a minimum of two digits."""
    _require(isinstance(frame, pd.DataFrame) and frame.columns.is_unique
             and {'grappe', 'menage'} <= set(frame.columns),
             'missing or duplicate household columns')
    pairs = []
    for g, m in zip(frame['grappe'], frame['menage']):
        _require(_integer(g) and _integer(m) and g > 0 and 0 < m < 100,
                 'grappe and menage must be positive finite integers with a two-digit menage')
        pairs.append((int(g), int(m)))
    _require(len(set(pairs)) == len(pairs), 'duplicate household coordinate')
    return pairs


def _id_2018(g, m):
    return togo_i(pd.Series([g, m], dtype=object))


def _id_2021_22(g, m):
    return _followup_i(pd.Series([g, m], dtype=object))


def _require(condition, message):
    """An assertion that survives ``python -O``: these guards are the design."""
    if not condition:
        raise AssertionError(message)


def _validated_households(cover_18, cover_21, weights_21):
    """Check the same key and flag domains for the map and both disclosures."""
    old_keys = _pair(cover_18)
    cover_keys = _pair(cover_21)
    weight_keys = _pair(weights_21)
    _require(old_keys, 'empty 2018 cover')
    _require(set(cover_keys) == set(weight_keys),
             '2021-22 cover and ehcvm_ponderations do not share the exact household key set')

    _require('PanelHH' in cover_21 and 'panel' in weights_21, 'missing panel flag')
    cover_flag = [v.strip() if isinstance(v, str) else None for v in cover_21['PanelHH']]
    _require(set(cover_flag) == {COVER_PANEL, COVER_NON_PANEL},
             'PanelHH vocabulary changed, review the rule')
    w_codes = weights_21['panel']
    _require(all(_integer(code) and code in (WEIGHT_PANEL, WEIGHT_NON_PANEL) for code in w_codes),
             'ehcvm_ponderations.panel codes changed, review the rule')
    weight_map = dict(zip(weight_keys, w_codes))

    # Per-wave uniqueness alone cannot catch an alias across the two covers.
    bare = {key: _id_2018(*key) for key in set(old_keys).union(cover_keys)}
    _require(all(isinstance(i, str) and i and not i.startswith(PREFIX) for i in bare.values()),
             'invalid bare household spelling')
    _require(len(set(bare.values())) == len(bare), 'distinct coordinates share a household spelling')
    baseline = {key: bare[key] for key in old_keys}
    followup = []
    for key, flag in zip(cover_keys, cover_flag):
        raw = _id_2021_22(*key)
        _require(isinstance(raw, str) and raw == PREFIX + bare[key],
                 'a 2021-22 id is not the prefixed 2018 spelling of its key')
        followup.append((key, raw, flag, weight_map[key]))
    return baseline, followup


def cover_panel_excluded_by_ponderations(cover_18, cover_21, weights_21):
    """Recurring 2021-22 ``(grappe, menage)`` keys flagged ``PanelHH == 'Ménage panel'``
    on the cover but ``panel == 2`` in ``ehcvm_ponderations_tgo2021.dta``, without the
    22 linked by name (21 of ``LINKED_BY_NAME``, and 377-1).

    Registered function of ``Togo::panel_ids::cover-panel-flag-excluded-by-ponderations``.
    """
    baseline, followup = _validated_households(cover_18, cover_21, weights_21)
    return {
        k for k, _, cf, code in followup
        if k in baseline and cf == COVER_PANEL and code == WEIGHT_NON_PANEL
        and k not in LINKED_BY_NAME and k not in LINKED_BY_PEOPLE
    }


def ponderations_panel_against_cover_flag(cover_18, cover_21, weights_21):
    """Recurring 2021-22 ``(grappe, menage)`` keys flagged ``PanelHH == 'Ménage non-panel'``
    on the cover but ``panel == 1`` in ``ehcvm_ponderations_tgo2021.dta``.

    Registered function of ``Togo::panel_ids::ponderations-panel-linked-against-cover-flag``.
    """
    baseline, followup = _validated_households(cover_18, cover_21, weights_21)
    return {
        k for k, _, cf, code in followup
        if k in baseline and cf == COVER_NON_PANEL and code == WEIGHT_PANEL
    }


def linked_by_people(cover_21):
    """``{2021-22 key: 2018 key}`` of the households linked to another number by their people.

    Registered function of ``Togo::panel_ids::linked-by-people-not-number``.
    """
    return {k: LINKED_BY_PEOPLE[k] for k in _pair(cover_21) if k in LINKED_BY_PEOPLE}


def other_people(cover_21):
    """The 2021-22 keys that are not linked, by name, because their people are others.

    Registered function of ``Togo::panel_ids::other-people-not-linked``.
    """
    return OTHER_PEOPLE.intersection(_pair(cover_21))


def linked_by_name(cover_21):
    """The 2021-22 keys outside the weights-file panel that are linked by name.

    Registered function of ``Togo::panel_ids::same-people-linked-by-name``.
    """
    return LINKED_BY_NAME.intersection(_pair(cover_21))


def _apply_names(links, followup, baseline, cover_21):
    """Correct the flag's links in place for the named households of this cover."""
    raw = {key: cur for key, cur, _, _ in followup}
    moved, others, named = linked_by_people(cover_21), other_people(cover_21), linked_by_name(cover_21)
    _require(all(raw[k] in links for k in others),
             'corrected by name, but the flag does not link it: review the names')
    _require(all(k in baseline and raw[k] not in links for k in named),
             'linked by name, but the flag links it already or 2018 lacks its number: review the names')
    _require(all(k[0] == v[0] and v in baseline for k, v in moved.items()),
             'linked by its people to no 2018 household of its cluster')
    for k in others:
        del links[raw[k]]
    # 48-8 and 470-3 lose the flag's link to their own number. 76-15 and 377-1 had none.
    links.update({raw[k]: baseline[v] for k, v in moved.items()})
    links.update({raw[k]: baseline[k] for k in named})
    return {'linked_by_people': len(moved), 'other_people': len(others), 'linked_by_name': len(named)}


def link(cover_18, cover_21, weights_21):
    """Build the crosswalk from the two covers and the 2021-22 weights file.

    Returns ``(links, baseline, current, counts)``: ``{2021-22 E2_ id: 2018 bare id}``,
    the set of 2018 ids, the full set of 2021-22 raw ids, and the counts: the partition
    by the flags, the three groups of names, and the totals after them.
    """
    baseline, followup = _validated_households(cover_18, cover_21, weights_21)
    current = {raw for _, raw, _, _ in followup}
    _require(len(current) == len(followup), 'duplicate follow-up household spelling')

    links: dict[str, str] = {}
    counts = {
        'panel_both': 0,
        'ponderations_panel_against_cover_flag': 0,
        'ponderations_panel_no_target': 0,
        'cover_panel_excluded_by_ponderations': 0,
        'cover_panel_no_target': 0,
        'recurring_non_panel': 0,
        'new_non_panel': 0,
    }
    for key, cur, cf, code in followup:
        w_is_panel = code == WEIGHT_PANEL
        c_is_panel = cf == COVER_PANEL
        recurs = key in baseline
        if w_is_panel and recurs:
            links[cur] = baseline[key]
            if c_is_panel:
                counts['panel_both'] += 1
            else:
                counts['ponderations_panel_against_cover_flag'] += 1
        elif w_is_panel and not recurs:
            counts['ponderations_panel_no_target'] += 1
        elif c_is_panel and recurs:
            counts['cover_panel_excluded_by_ponderations'] += 1
        elif c_is_panel and not recurs:
            counts['cover_panel_no_target'] += 1
        elif recurs:
            counts['recurring_non_panel'] += 1
        else:
            counts['new_non_panel'] += 1

    counts.update(_apply_names(links, followup, baseline, cover_21))
    counts['linked'] = len(links)
    counts['own_id'] = len(current) - len(links)
    return dict(sorted(links.items())), set(baseline.values()), current, counts


def check_single_pass(links, baseline, current):
    """Raise AssertionError unless a single-pass ``id_walk`` over ``links`` is safe.

    Refuses missing sources, duplicate or absent targets, unnamed links to another key, chains
    (a key that is also a target), and renames onto occupied 2021-22 raw ids.
    """
    _require(isinstance(links, dict) and all(
        isinstance(k, str) and isinstance(v, str) and v for k, v in links.items()
    ), 'invalid link endpoints')
    targets = list(links.values())
    _require(len(set(targets)) == len(targets), 'two 2021-22 households claim one 2018 household')
    _require(set(targets) <= set(baseline), 'a target is not a 2018 household')
    named = {_id_2021_22(*k): _id_2018(*v) for k, v in LINKED_BY_PEOPLE.items()}
    _require(all(cur == PREFIX + prev or named.get(cur) == prev for cur, prev in links.items()),
             'a link is not the same (grappe, menage), nor one of LINKED_BY_PEOPLE')
    current = set(current)
    _require(set(links) <= current, 'a source is not a 2021-22 household')
    _require(not set(links).intersection(targets), 'chained entries')
    _require(not current.intersection(targets), 'targets held by a 2021-22 household')


def _read_2018(name, **kw):
    return get_dataframe(_HERE.parent / OLD / 'Data1' / name, **kw)


def _read_2021(name, **kw):
    return get_dataframe(_HERE.parent / NEW / 'Data' / name, **kw)


def _sources(*, disclosure=False):
    keys = ['grappe', 'menage']
    cover = keys + ['PanelHH']
    weights = keys + ['panel']
    if disclosure:
        cover += ['s00q07d', 's00q07e', 's00q08']
        weights += ['poids']
    return (
        _read_2018('s00_me_tgo2018.dta', columns=keys, convert_categoricals=False),
        _read_2021('s00_me_tgo2021.dta', columns=cover, convert_categoricals=True),
        _read_2021('ehcvm_ponderations_tgo2021.dta', columns=weights, convert_categoricals=False),
    )


def _inputs_for_keys(select):
    """One row of the declared cover and weight inputs per selected household."""
    cover_18, cover_21, weights_21 = _sources(disclosure=True)
    selected = select(cover_18, cover_21, weights_21)
    key = ['grappe', 'menage']
    mask = [k in selected for k in _pair(cover_21)]
    rows = cover_21.loc[mask, key + ['PanelHH', 's00q07d', 's00q07e', 's00q08']].merge(
        weights_21[key + ['panel', 'poids']], on=key, validate='one_to_one'
    )
    _require(len(rows) == len(selected), 'missing panel disclosure inputs')
    rows['t'] = NEW
    rows['i'] = [_id_2021_22(g, m) for g, m in _pair(rows)]
    rows = rows.set_index(['t', 'i'])
    _require(rows.index.is_unique, 'duplicate household in panel disclosure')
    return rows


def inputs_cover_panel_excluded_by_ponderations():
    """The 409 recurring cover-panel households outside the weights-file panel and not linked by name."""
    return _inputs_for_keys(cover_panel_excluded_by_ponderations)


def inputs_ponderations_panel_against_cover_flag():
    """The 109 recurring non-panel cover households in the weights-file panel."""
    return _inputs_for_keys(ponderations_panel_against_cover_flag)


_ROSTER = ['grappe', 'menage', 's01q01', 's01q02', 's01q03a', 's01q03b', 's01q03c', 's01q04a']


def _rosters(now, then):
    """The raw ``s01`` rows of the 2021-22 households ``now`` and the 2018 households ``then``,
    at ``(t, i)``, by CODE, with each 2021-22 household's cover and weights answers."""
    cover_18, cover_21, weights_21 = _sources(disclosure=True)
    keys = ['grappe', 'menage']
    answers = cover_21[keys + ['PanelHH', 's00q07d']].merge(
        weights_21[keys + ['panel', 'poids']], on=keys, validate='one_to_one')
    frames = []
    for wave, wanted, frame, spell in (
        (OLD, then, _read_2018('s01_me_tgo2018.dta', columns=_ROSTER, convert_categoricals=False), _id_2018),
        (NEW, now, _read_2021('s01_me_tgo2021.dta', columns=_ROSTER, convert_categoricals=False), _id_2021_22),
    ):
        pairs = [(int(g), int(m)) for g, m in zip(frame['grappe'], frame['menage'])]
        rows = frame[[k in wanted for k in pairs]].copy()
        _require({k for k in pairs if k in wanted} == set(wanted), 'a named household has no roster')
        if wave == NEW:
            rows = rows.merge(answers, on=keys, how='left', validate='many_to_one')
        rows['t'] = wave
        rows['i'] = [spell(int(g), int(m)) for g, m in zip(rows['grappe'], rows['menage'])]
        frames.append(rows)
    return pd.concat(frames).set_index(['t', 'i'])


def _rosters_of(pairs):
    """Both rounds' rosters of both numbers of each pair: 2018 has no 76-15, 2021-22 no
    76-5 or 377-3."""
    numbers = {*pairs, *pairs.values()}
    cover_18, cover_21, _ = _sources()
    return _rosters(numbers.intersection(_pair(cover_21)), numbers.intersection(_pair(cover_18)))


def inputs_linked_by_people():
    """The rosters of the four pairs, and of each number's other household where there is one."""
    return _rosters_of(LINKED_BY_PEOPLE)


def inputs_other_people():
    """The 2021-22 rosters of 470-3 and 470-7 and the 2018 rosters of the same two numbers."""
    return _rosters_of({k: v for k, v in LINKED_BY_PEOPLE.items() if v in OTHER_PEOPLE})


def inputs_linked_by_name():
    """The 2021-22 and 2018 rosters of the 24 households linked by name."""
    return _rosters(LINKED_BY_NAME, LINKED_BY_NAME)


def write(links):
    """Write the two committed sources beside this script (GH #914)."""
    updated_ids = {OLD: {}, NEW: dict(sorted(links.items()))}
    recursive_D = RecursiveDict()
    for cur, prev in updated_ids[NEW].items():
        recursive_D[(NEW, cur)] = (OLD, prev)
    with open(_HERE / 'panel_ids.json', 'w', encoding='utf-8') as f:
        json.dump({','.join(k): ','.join(v) for k, v in recursive_D.data.items()}, f)
    with open(_HERE / 'updated_ids.json', 'w', encoding='utf-8') as f:
        json.dump(updated_ids, f)


def main():
    links, baseline, current, counts = link(*_sources())
    check_single_pass(links, baseline, current)
    _require(len(baseline) == 6171 and counts == EXPECTED,
             'Togo release partition changed, review the rule in _/CONTENTS.org before regenerating')
    write(links)
    print('Togo crosswalk regenerated for the verified release.')


if __name__ == '__main__':
    main()
