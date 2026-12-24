#!/usr/bin/env python3
"""Build Uganda's panel crosswalk; 2013-14 and 2015-16 are linked by the survey's person numbers (issue 2425).

Writes three committed files beside this script.  Regenerate with ``make panel-ids`` and review the diff; none of them is a
build product (GH #914).

  panel_ids.json, updated_ids.json   what the library reads
  household_links.csv                one line per household of 2013-14 and 2015-16 that has an earlier household, a recorded number or a
                                     known person: the evidence for its link (people shared, former head) and the id it is served under.
                                     Nothing reads it; it is there to be read.

WHY NOT THE RECORDED NUMBERS.  ``GSEC1.HHID_old`` of 2013-14 is positional.  A 2013-14 id is ``H<family>-04-<NN>``, and ``HHID_old`` is the
NN-th entry of the family's text-sorted list of every household id it had from 2005-06 to 2011-12 (2,074 of 2,076 households, blanks
included).  It says nothing about who lives there: 215 of 1,833 named a household that supplies fewer of the members than another does,
192 of them a household that supplies nobody.  It must not be used as a link.  2015-16 records no earlier household; reading its number ``-05-NN`` as
2013-14's ``-04-NN`` was wrong for 60 of 2,872, because the numbers were given out again.

PEOPLE.  ``GSEC2.PID_Old`` of 2013-14 is a person's ``PID`` of 2005-06 to 2011-12, and ``gsec2.pid`` of 2015-16 is their 2013-14 ``PID``.  A person's
*home* is the household where they were last listed: the round just before if they are there, else the latest earlier one; a row that says
they are present before one that says they left.

THE RULE (approved by the maintainer, 2026-12-24).
  1. The recorded link stays unless ONE other household is the home of strictly more of the members.  A tie, or nobody known, keeps it.
  2. Otherwise the household is linked to that other one -- unless the link rests on a single person who was not its head.  Then it has no
     earlier household and keeps its own number.
  3. A household with no recorded link gets one when its members' most common home is claimed by nobody else, and it holds that home's former
     head; or, where the former head is in no later household, half or more of the people who lived there.
  4. Where two households descend from one, the plain id goes to the one holding the former head; else to the one whose recorded link was right;
     else to the one with most members.  The others get ``X_1``, ``X_2`` from the shared ``local_tools.panel_ids``.
  5. H22110-04-01 keeps its recorded link by decision (``KEPT_BY_DECISION``).
"Former head" is the head in the last round the earlier household was listed with someone present; in the later round the head must be present.

2018-19 (``t0_hhid``) and 2019-20 (``hhidold``) follow the recorded number: by the same person numbers no link there is wrong.  2005-06 to 2011-12
share one numbering and need no entry.
"""
import json
import sys
from pathlib import Path as _Path

import pandas as pd

# GH #914: resolved off THIS file, never the process's cwd.
_HERE = _Path(__file__).resolve().parent
sys.path.insert(0, str(_HERE))

from lsms_library.local_tools import format_id, get_dataframe, panel_ids  # noqa: E402
from uganda import Waves  # noqa: E402

#: The rounds that share the first numbering, and each one's roster columns: relation to head, residence status.
EARLY = {'2005-06': ('h2q5', None), '2009-10': ('h2q4', 'h2q7'), '2010-11': ('h2q4', 'h2q7'), '2011-12': ('h2q4', 'h2q7')}
#: ``h2q7``: left more than six months ago, left permanently, deceased.  5 is a guest.  2013-14 lists present members only.
GONE, GUEST, HEAD = (6, 7, 10), 5, 1
#: One present person seen in 2011-12, against three children last seen in 2009-10 (decision on issue 2425, 2026-12-24).
KEPT_BY_DECISION = ('H22110-04-01',)

KEPT, KEPT_NOBODY, KEPT_DECISION = 'recorded link kept', 'recorded link kept, nobody known', 'recorded link kept by decision'
REPLACED, DROPPED = 'recorded link replaced', 'recorded link dropped, one person who was not the head'
ADDED, CLAIMED = 'link added', 'no link, the earlier household is carried by another or too weakly shared'

#: The counts of the release these links were approved on; ``__main__`` refuses another (review the rule before changing them).
EXPECTED = {
    '2013-14': {KEPT: 1614, KEPT_NOBODY: 4, KEPT_DECISION: 1, REPLACED: 197, DROPPED: 17, ADDED: 32, CLAIMED: 236},
    '2015-16': {KEPT: 2803, KEPT_NOBODY: 9, REPLACED: 54, DROPPED: 6, ADDED: 52, CLAIMED: 243},
}


def _require(condition, message):
    """An assertion that survives ``python -O``."""
    if not condition:
        raise AssertionError(message)


def _read(wave, name):
    return get_dataframe(_HERE.parent / wave / 'Data' / name, convert_categoricals=False)


def _text(column):
    """Identifiers as text, '' for blank.  ``HHID_old`` is a float64 that holds every digit."""
    def one(v):
        if pd.isna(v):
            return ''
        v = str(int(v)) if isinstance(v, float) else str(v).strip()
        return '' if v in ('.', 'nan') else v
    return column.map(one)


def _listing(wave, frame, household, person, relation, status):
    """One row per listed person: wave, household, person, head, here (present), guest."""
    code = frame[status] if status else pd.Series(1, index=frame.index)
    return pd.DataFrame({'wave': wave, 'household': household, 'person': person, 'head': frame[relation].eq(HEAD),
                         'here': code.notna() & ~code.isin(GONE), 'guest': code.eq(GUEST), 'order': range(len(frame))})


def early_listings():
    """Every person row of the 2005-06 to 2011-12 rosters."""
    out = []
    for wave, (relation, status) in EARLY.items():
        r = _read(wave, 'GSEC2.dta')
        out.append(_listing(wave, r, _text(r['HHID']), _text(r['PID']), relation, status))
    listings = pd.concat(out, ignore_index=True)
    return listings[listings['person'] != '']


def homes(listings, before):
    """``person -> household``: the listing of round ``before`` first, then the latest earlier one; present, then guest, then left."""
    d = listings.assign(older=listings['wave'] != before, rank=(~listings['here']) * 2 + (listings['here'] & listings['guest']))
    d['age'] = -d['wave'].rank(method='dense').where(d['older'], 0)
    return d.sort_values(['person', 'older', 'rank', 'age', 'order'], kind='stable').drop_duplicates('person').set_index('person')['household']


class Earlier:
    """The households a round can be linked to: their people when last seen, their former head, and each known person's home."""

    def __init__(self, listings, before, home=None):
        here = listings[listings['here']]
        self.home = homes(listings, before) if home is None else home
        self.last = here.groupby('household')['wave'].max().to_dict()
        final = here[here['wave'] == here['household'].map(self.last)]
        self.people = final.groupby('household')['person'].agg(set).to_dict()
        self.head = final[final['head']].drop_duplicates('household').set_index('household')['person'].to_dict()


def link(households, recorded, roster, earlier, kept_by_decision=()):
    """The link of every household of one round, with its evidence, by the rule in the module docstring.

    ``households``, ``recorded``: the round's cover, in file order.  ``roster``: a listing (see ``_listing``) whose ``person`` is the EARLIER
    number.  Returns one row per household; ``linked_to`` is '' where there is no earlier household.
    """
    known = roster[roster['person'].isin(earlier.home.index)].assign(home=lambda d: d['person'].map(earlier.home))
    counts = {h: g['home'].value_counts() for h, g in known.groupby('household')}
    heads_first = known.sort_values('head', ascending=False, kind='stable')
    listed = roster.groupby('household').size()
    present = roster[roster['here']].groupby('person')['household'].agg(set).to_dict()

    def holders(previous):
        """The households where the former head of ``previous`` is now present."""
        return present.get(earlier.head.get(previous, ''), set())

    def holds_half(household, previous):
        people = earlier.people.get(previous, set())
        return 2 * sum(household in present.get(p, ()) for p in people) >= len(people)

    rows = []
    for household, old in zip(households, recorded):
        n = counts.get(household, pd.Series(dtype=int))
        from_recorded, most = int(n.get(old, 0)) if old else 0, int(n.max()) if len(n) else 0
        leaders = set(n[n == most].index) if most else set()
        main = old if old in leaders else ''
        if leaders and not main:            # a tie between two others is settled by where the present head comes from
            main = heads_first[(heads_first['household'] == household) & heads_first['home'].isin(leaders)]['home'].iloc[0]
        linked, decision = '', ''
        if household in kept_by_decision:
            linked, decision = old, KEPT_DECISION
        elif old and from_recorded == most:
            linked, decision = old, KEPT if most else KEPT_NOBODY
        elif old and most == 1 and household not in holders(main):
            decision = DROPPED
        elif old:
            linked, decision = main, REPLACED
        rows.append({'household': household, 'recorded': old, 'linked_to': linked, 'decision': decision, 'most_come_from': main,
                     'people': int(listed.get(household, 0)), 'known': int(n.sum()), 'from_most': most, 'from_recorded': from_recorded})
    table = pd.DataFrame(rows)

    claimed = set(table['linked_to']) - {''}
    for k, r in table[(table['recorded'] == '') & (table['known'] > 0)].iterrows():
        found = holders(r['most_come_from'])
        fits = r['household'] in found or (not found and holds_half(r['household'], r['most_come_from']))
        add = r['most_come_from'] not in claimed and fits
        table.loc[k, ['linked_to', 'decision']] = (r['most_come_from'], ADDED) if add else ('', CLAIMED)
    added = table[table['decision'] == ADDED]
    _require(added['linked_to'].is_unique, 'two households are added to one earlier household; review rule 3')

    table['from_linked'] = [int(counts[h].get(p, 0)) if p and h in counts else 0 for h, p in zip(table['household'], table['linked_to'])]
    reference = table['linked_to'].where(table['linked_to'] != '', table['most_come_from'])
    table['earlier_people'] = [len(earlier.people.get(p, ())) if p else 0 for p in reference]
    table['last_round'] = [earlier.last.get(p, '') for p in reference]
    table['former_head'] = ['' if not p else 'here' if h in holders(p) else 'in another household' if holders(p) else 'not found'
                            for h, p in zip(table['household'], reference)]
    return table


def claim_order(table):
    """``table`` with the claimants of one earlier household in the order of rule 4; the first gets the plain id."""
    kept = table['decision'].isin([KEPT, KEPT_NOBODY, KEPT_DECISION])
    return table.assign(a=table['former_head'] != 'here', b=~kept, c=-table['from_linked']).sort_values(['a', 'b', 'c'], kind='stable')


def links_2013_14():
    cover, r = _read('2013-14', 'GSEC1.dta'), _read('2013-14', 'GSEC2.dta')
    roster = _listing('2013-14', r, _text(r['HHID']), _text(r['PID_Old']), 'h2q4', 'h2q7')
    return link(_text(cover['HHID']), _text(cover['HHID_old']), roster[roster['person'] != ''],
                Earlier(early_listings(), '2011-12'), KEPT_BY_DECISION)


def links_2015_16():
    """Household numbers here are ``hh`` (``H00102-05-01``); ``i`` is ``HHID`` (``H0010201``), kept in the column ``i``."""
    old = _read('2013-14', 'GSEC2.dta')
    listing = _listing('2013-14', old, _text(old['HHID']), _text(old['PID']), 'h2q4', 'h2q7')
    home = listing.drop_duplicates('person', keep=False).set_index('person')['household']        # a number two people carry names nobody
    cover, r = _read('2015-16', 'gsec1.dta'), _read('2015-16', 'gsec2.dta')
    number, before = _text(cover['hh']), set(_text(_read('2013-14', 'GSEC1.dta')['HHID']))
    same = number.str.replace('-05-', '-04-')
    roster = _listing('2015-16', r, _text(r['hh']), _text(r['pid']), 'h2q4', 'h2q7')
    table = link(number, same.where(same.isin(before), ''), roster[roster['person'] != ''], Earlier(listing, '2013-14', home))
    return table.assign(i=_text(cover['HHID']))


def _pairs(wave, i, previous):
    return pd.DataFrame({'t': wave, 'i': list(i), 'previous_i': [p or None for p in previous]})


def crosswalk(first, second):
    """``(panel_ids, updated_ids)`` from the two link tables and the recorded numbers of 2018-19 and 2019-20."""
    a, b = claim_order(first), claim_order(second)
    # A 2015-16 household with no earlier household is served under its number in the 2013-14 form, as before -- except where that
    # number names a 2013-14 household it does not come from (a dropped link): then it keeps its raw 2015-16 id.
    own = b['household'].str.replace('-05-', '-04-').where(b['decision'] != DROPPED, '')
    frames = [_pairs('2013-14', a['household'], a['linked_to']), _pairs('2015-16', b['i'], b['linked_to'].where(b['linked_to'] != '', own))]
    for wave in ('2018-19', '2019-20'):
        name, i, previous = Waves[wave]
        d = _read(wave, name)
        frames.append(_pairs(wave, d[i].map(format_id), d[previous].map(format_id)))
    return panel_ids(pd.concat(frames).set_index(['t', 'i']))


def check(updated_ids, households):
    """Raise unless every round's map is safe for a single-pass ``id_walk`` and gives no id twice."""
    for wave, ids in updated_ids.items():
        served = [ids.get(i, i) for i in households[wave]]
        _require(len(set(served)) == len(served), f'{wave}: two households are served under one id')
        _require(not (set(ids) & {v for k, v in ids.items() if k != v}), f'{wave}: an id is both renamed and a target')


def inputs_links_by_person_number(wave=None):
    """Registered inputs of ``Uganda::panel_ids::links-by-person-number``: every 2013-14 and 2015-16 roster row of a household whose link is not
    the recorded one (one round with ``wave``), at ``(t, i)`` with its raw id; original variable names, beside the link chosen and the
    person's home."""
    out = []
    early = homes(early_listings(), '2011-12')
    old = _read('2013-14', 'GSEC2.dta')
    late = pd.Series(list(_text(old['HHID'])), index=_text(old['PID'])).loc[lambda s: ~s.index.duplicated(keep=False)]
    for t1, name, hh, person, table, home in (('2013-14', 'GSEC2.dta', 'HHID', 'PID_Old', links_2013_14(), early),
                                              ('2015-16', 'gsec2.dta', 'hh', 'pid', links_2015_16(), late)):
        t = table[table['decision'].isin([REPLACED, DROPPED, ADDED])].set_index('household')
        r = _read(t1, name)
        r = r[_text(r[hh]).isin(t.index)]
        key = _text(r[hh])
        r = r.assign(recorded=key.map(t['recorded']), linked_to=key.map(t['linked_to']), decision=key.map(t['decision']),
                     home=_text(r[person]).map(home), t=t1, i=key.map(t['i']) if 'i' in t else key)
        out.append(r[['t', 'i', hh, person, 'h2q3', 'h2q4', 'h2q7', 'h2q8', 'home', 'recorded', 'linked_to', 'decision']])
    out = pd.concat(out, ignore_index=True).set_index(['t', 'i'])
    return out if wave is None else out.xs(wave, level='t', drop_level=False).dropna(axis=1, how='all')


COLUMNS = ['round', 'household', 'recorded', 'linked_to', 'decision', 'last_round', 'people', 'known', 'from_linked', 'from_recorded',
           'most_come_from', 'from_most', 'earlier_people', 'former_head', 'served_id']


def evidence(first, second, updated_ids):
    """The lines of ``household_links.csv``."""
    second = second.assign(household=second['i'])
    out = [t.assign(round=w, served_id=[updated_ids[w].get(i, i) for i in t['household']]) for w, t in (('2013-14', first), ('2015-16', second))]
    out = pd.concat(out, ignore_index=True)
    return out[(out['decision'] != '')][COLUMNS]


if __name__ == '__main__':
    first, second = links_2013_14(), links_2015_16()
    for wave, table in (('2013-14', first), ('2015-16', second)):
        got = table['decision'].value_counts().drop('', errors='ignore').to_dict()
        _require(got == EXPECTED[wave], f'{wave}: the release gives {got}, the links were approved on {EXPECTED[wave]}')
    D, updated_ids = crosswalk(first, second)
    check(updated_ids, {'2013-14': first['household'], '2015-16': second['i'],
                        **{w: _read(w, Waves[w][0])[Waves[w][1]].map(format_id) for w in ('2018-19', '2019-20')}})
    with open(_HERE / 'panel_ids.json', 'w') as f:
        json.dump({','.join(k): ','.join(v) for k, v in D.data.items()}, f)
    with open(_HERE / 'updated_ids.json', 'w') as f:
        json.dump(updated_ids, f)
    evidence(first, second, updated_ids).to_csv(_HERE / 'household_links.csv', index=False)
    print({w: t['decision'].value_counts().drop('', errors='ignore').to_dict() for w, t in (('2013-14', first), ('2015-16', second))})
