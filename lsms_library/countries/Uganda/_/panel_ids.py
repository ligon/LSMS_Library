#!/usr/bin/env python3
"""Build Uganda's panel crosswalk; 2013-14 and 2015-16 are linked by the survey's person numbers (issue 2425).

Writes three committed files.  Regenerate with ``make panel-ids`` and review the diff; none of them is a build product (GH #914).

  panel_ids.json, updated_ids.json   what the library reads
  evidence/household_links.csv       one line per household of 2013-14 and 2015-16 that has an earlier household, a recorded number or a
                                     known person: the evidence for its link (people shared, former head) and the id it is served under;
                                     and one per farm-cover link of 2018-19.  Nothing reads it; it is there to be read.  It has its own
                                     directory because every csv beside this script is a build input of every table.

WHY NOT THE RECORDED NUMBERS.  ``GSEC1.HHID_old`` of 2013-14 is positional.  A 2013-14 id is ``H<family>-04-<NN>``, and ``HHID_old`` is the
NN-th entry of the family's text-sorted list of every household id it had from 2005-06 to 2011-12 (2,074 of 2,076 households, blanks
included).  It says nothing about who lives there: 215 of 1,833 named a household that supplies fewer of the members than another does,
192 of them a household that supplies nobody.  It must not be used as a link.  2015-16 records no earlier household; reading its number ``-05-NN`` as
2013-14's ``-04-NN`` gives 2,872 links. Numbers were reused. More people point to a different household in 60 cases
counting guests, 59 excluding them. The returning-head exceptions below can preserve the recorded link.

PEOPLE.  ``GSEC2.PID_Old`` of 2013-14 is a person's ``PID`` of 2005-06 to 2011-12, and ``gsec2.pid`` of 2015-16 is their 2013-14 ``PID``.  A person's
*home* is the household where they were last listed: the round just before if they are there, else the latest earlier one; a row that says
they are present before one that says they left.  Guests (``h2q7`` = 5) do not count.  A number that two people of 2013-14 carry names nobody.

THE RULE (approved by the maintainer, 2026-12-24).
  1. The recorded link stays unless ONE other household is the home of strictly more of the members.  A tie keeps it.  A household headed by
     the former head of the recorded one keeps it too, whoever joined, if that one was listed in the round just before.  (H06104-04-03 is why
     the last condition is there. Its head was listed in the recorded household in 2010-11 and again under a new number in 2011-12
     with the other members.) A household where nobody is known keeps it too unless the former head is now in
     another household: then the link is dropped, and rule 3 may give it to that one.
  2. Otherwise the household is linked to that other one -- unless the link rests on a single person who was not its head.  Then it has no
     earlier household and keeps its own number.
  3. A household with no recorded link gets one when its members' most common home is claimed by nobody else, and it holds that home's former
     head; or, where the former head is in no later household, half or more of the people who lived there.
  4. Where two households descend from one, the plain id goes to the one holding the former head; else to the one whose recorded link was right;
     else to the one with most members.  The others get ``X_1``, ``X_2`` from the shared ``local_tools.panel_ids``.
  5. H22110-04-01 keeps its recorded link by decision (``KEPT_BY_DECISION``).
"Former head" is the head in the last round the earlier household was listed with someone present; in the later round the head must be present.

For the household covers of 2018-19 (``t0_hhid``) and 2019-20 (``hhidold``) we follow the recorded number. At a split, file order
still decides who gets the plain id in these two rounds (issue 2430).  2005-06 to 2011-12 share one numbering and need no entry.

THE FARM COVER OF 2018-19 (approved the same day).  66 households of that round are on the farm cover (``AGSEC1``) but not on ``GSEC1``.
``AGSEC1.t0_hhid`` is not a link by itself; it is not followed for ``ea`` either (ruling of 2026-11-04).  Such a household is linked to the 2015-16
household it names only where the people bear it out and no other household of 2018-19 names it.  57 are linked:
  43  everyone in it who was present in a household of 2015-16 was present in the named one, and its former head heads the household now;
  12  the same, with a different head or a discrepancy in the sex recorded for the head's number.
   2  nobody has a person number, but there are as many residents as before, of the same sexes and each two to four years older.
Nine keep their own id. Eight name a household that 2015-16 does not have. The ninth names one already claimed with stronger evidence
on ``GSEC1``. The fourteen links without a confirmed head should be revisited with the decision on issue 2430.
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
KEPT_HEAD = 'recorded link kept, its former head heads the household'
REPLACED, DROPPED = 'recorded link replaced', 'recorded link dropped, one person who was not the head'
DROPPED_NOBODY = 'recorded link dropped, nobody known and the former head in another household'
ADDED, CLAIMED = 'link added', 'no link, the earlier household is carried by another or too weakly shared'
FARM_COVER = 'link of the farm cover, confirmed by the people'
FARM_COVER_HEAD = 'link of the farm cover, confirmed by the people, the head is not the same'
FARM_COVER_AGES = 'link of the farm cover, no person numbers, the same sexes and ages'

#: The counts of the release these links were approved on; ``__main__`` refuses another (review the rule before changing them).
EXPECTED = {
    '2013-14': {KEPT: 1614, KEPT_NOBODY: 4, KEPT_DECISION: 1, REPLACED: 197, DROPPED: 17, ADDED: 32, CLAIMED: 236},
    '2015-16': {KEPT: 2804, KEPT_HEAD: 1, KEPT_NOBODY: 5, REPLACED: 52, DROPPED: 6, DROPPED_NOBODY: 4, ADDED: 55, CLAIMED: 240},
    '2018-19': {FARM_COVER: 43, FARM_COVER_HEAD: 12, FARM_COVER_AGES: 2},
}
#: Ids with a split suffix, per round.  Another order of the claimants (rule 4) or another link changes them.
SUFFIXED = {'2013-14': 14, '2015-16': 14, '2018-19': 17, '2019-20': 15}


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

    def __init__(self, listings, before):
        here = listings[listings['here']]
        self.before, self.home = before, homes(listings, before)
        self.last = here.groupby('household')['wave'].max().to_dict()
        final = here[here['wave'] == here['household'].map(self.last)]
        self.people = final.groupby('household')['person'].agg(set).to_dict()
        self.head = final[final['head']].drop_duplicates('household').set_index('household')['person'].to_dict()


def link(households, recorded, roster, earlier, kept_by_decision=()):
    """The link of every household of one round, with its evidence, by the rule in the module docstring.

    ``households``, ``recorded``: the round's cover, in file order.  ``roster``: a listing (see ``_listing``) whose ``person`` is the EARLIER
    number.  Returns one row per household; ``linked_to`` is '' where there is no earlier household.
    """
    roster = roster[~roster['guest']]
    known = roster[roster['person'].isin(earlier.home.index)].assign(home=lambda d: d['person'].map(earlier.home))
    counts = {h: g['home'].value_counts() for h, g in known.groupby('household')}
    heads_first = known.sort_values('head', ascending=False, kind='stable')
    listed = roster.groupby('household').size()
    present = roster[roster['here']].groupby('person')['household'].agg(set).to_dict()
    heads = set(zip(roster['household'], roster['person'].where(roster['here'] & roster['head'])))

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
        elif old and not most and holders(old):         # nobody known here, so the household holding the head is another one
            decision = DROPPED_NOBODY
        elif old and from_recorded == most:
            linked, decision = old, KEPT if most else KEPT_NOBODY
        elif old and earlier.last.get(old) == earlier.before and (household, earlier.head.get(old)) in heads:
            linked, decision = old, KEPT_HEAD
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
    kept = table['decision'].isin([KEPT, KEPT_HEAD, KEPT_NOBODY, KEPT_DECISION])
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
    listing = listing[~listing['person'].duplicated(keep=False)]        # a number two people carry names nobody
    cover, r = _read('2015-16', 'gsec1.dta'), _read('2015-16', 'gsec2.dta')
    number, before = _text(cover['hh']), set(_text(_read('2013-14', 'GSEC1.dta')['HHID']))
    same = number.str.replace('-05-', '-04-')
    roster = _listing('2015-16', r, _text(r['hh']), _text(r['pid']), 'h2q4', 'h2q7')
    table = link(number, same.where(same.isin(before), ''), roster[roster['person'] != ''], Earlier(listing, '2013-14'))
    return table.assign(i=_text(cover['HHID']))


def _farm_cover():
    """What the farm-cover links of 2018-19 rest on: the cover's households that are not on ``GSEC1``, and both rosters."""
    old, before = _read('2015-16', 'gsec2.dta'), _read('2015-16', 'gsec1.dta')
    old = old.assign(i=_text(old['hh']).map(dict(zip(_text(before['hh']), _text(before['HHID'])))), person=_text(old['pid']))
    covers, r, farm = _read('2018-19', 'GSEC1.dta'), _read('2018-19', 'GSEC2.dta'), _read('2018-19', 'AGSEC1.dta')
    farm = pd.DataFrame({'household': _text(farm['hhid']), 'recorded': _text(farm['t0_hhid'])})
    farm = farm[~farm['household'].isin(_text(covers['hhid']))].reset_index(drop=True)
    named = pd.concat([_text(covers['t0_hhid']), farm['recorded']])
    farm['named_twice'] = farm['recorded'].isin(named[named.duplicated(keep=False)])
    farm['recorded'] = farm['recorded'].where(farm['recorded'].isin(_text(before['HHID'])), '')
    return farm, old, r.assign(household=_text(r['hhid']), person=_text(r['pid_unps']))


def farm_cover_links():
    """The 2018-19 households that are only on the farm cover and are linked by it (module docstring), with the evidence ``link`` gives."""
    farm, old, new = _farm_cover()
    listing = _listing('2015-16', old, old['i'], old['person'], 'h2q4', 'h2q7')
    listing = listing[(listing['person'] != '') & listing['here']]
    roster = _listing('2018-19', new, new['household'], new['person'], 'h2q4', 'h2q7')
    earlier = Earlier(listing, '2015-16')
    numbered = roster[roster['person'] != '']
    with_numbers = set(numbered['household'])
    table = link(farm['household'], farm['recorded'], numbered, earlier)
    sex = {(h, p): s for h, p, s in zip(old['i'], old['person'], old['h2q3'])}
    heads = {(h, p): s for h, p, s, head in zip(new['household'], new['person'], new['h2q3'], roster['head'] & roster['here']) if head}

    def headed_by_the_former_head(household, previous):
        person = earlier.head.get(previous)
        return heads.get((household, person)) == sex.get((previous, person), '')

    def same_sexes_and_ages(household, previous):
        """As many people present as in 2015-16, and paired by sex and age each is two to four years older."""
        a, b = (sorted(zip(d['h2q3'], d['h2q8'])) for d in (old[(old['i'] == previous) & listed_old], new[(new['household'] == household) & listed_new]))
        return 0 < len(a) == len(b) and all(s == t and 2 <= y - x <= 4 for (s, x), (t, y) in zip(a, b))

    listed_old, listed_new = (d['h2q7'].notna() & ~d['h2q7'].isin((*GONE, GUEST)) for d in (old, new))
    decisions = []
    for (_, r), twice in zip(table.iterrows(), farm['named_twice']):
        decision = ''
        if r['recorded'] and not twice and r['known'] == r['from_recorded']:
            if r['known']:
                decision = FARM_COVER if headed_by_the_former_head(r['household'], r['recorded']) else FARM_COVER_HEAD
            elif r['household'] not in with_numbers and same_sexes_and_ages(r['household'], r['recorded']):
                decision = FARM_COVER_AGES
        decisions.append(decision)
    table = table.assign(decision=decisions)
    return table[table['decision'] != ''].reset_index(drop=True)


def _pairs(wave, i, previous):
    return pd.DataFrame({'t': wave, 'i': list(i), 'previous_i': [p or None for p in previous]})


def crosswalk(first, second, farm):
    """``(panel_ids, updated_ids)`` from the link tables and the recorded numbers of 2018-19 and 2019-20."""
    a, b = claim_order(first), claim_order(second)
    # A 2015-16 household with no earlier household is served under its number in the 2013-14 form, as before -- except where that
    # number names a 2013-14 household it does not come from (a dropped link): then it keeps its raw 2015-16 id.
    own = b['household'].str.replace('-05-', '-04-').where(~b['decision'].isin([DROPPED, DROPPED_NOBODY]), '')
    frames = [_pairs('2013-14', a['household'], a['linked_to']), _pairs('2015-16', b['i'], b['linked_to'].where(b['linked_to'] != '', own))]
    for wave in ('2018-19', '2019-20'):
        name, i, previous = Waves[wave]
        d = _read(wave, name)
        frames.append(_pairs(wave, d[i].map(format_id), d[previous].map(format_id)))
    frames.append(_pairs('2018-19', farm['household'], farm['linked_to']))
    return panel_ids(pd.concat(frames).set_index(['t', 'i']))


def check(updated_ids, households):
    """Raise unless every round's map is safe for a single-pass ``id_walk`` and gives no id twice."""
    for wave, ids in updated_ids.items():
        served = [ids.get(i, i) for i in households[wave]]
        _require(len(set(served)) == len(served), f'{wave}: two households are served under one id')
        _require(not (set(ids) & {v for k, v in ids.items() if k != v}), f'{wave}: an id is both renamed and a target')


def check_own_ids(first, second, updated_ids):
    """Raise unless a household whose link was dropped is served under its own raw id, and the number of split suffixes is the approved one."""
    for wave, i, table in (('2013-14', 'household', first), ('2015-16', 'i', second)):
        for household in table.loc[table['decision'].isin([DROPPED, DROPPED_NOBODY]), i]:
            _require(updated_ids[wave].get(household, household) == household, f'{wave}: {household} lost its link and is not served under its own id')
    got = {wave: sum('_' in v for v in ids.values()) for wave, ids in updated_ids.items()}
    _require(got == SUFFIXED, f'ids with a split suffix are {got}, not {SUFFIXED}')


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
        t = table[table['decision'].isin([REPLACED, DROPPED, DROPPED_NOBODY, ADDED])].set_index('household')
        r = _read(t1, name)
        r = r[_text(r[hh]).isin(t.index)]
        key = _text(r[hh])
        r = r.assign(recorded=key.map(t['recorded']), linked_to=key.map(t['linked_to']), decision=key.map(t['decision']),
                     home=_text(r[person]).map(home), t=t1, i=key.map(t['i']) if 'i' in t else key)
        out.append(r[['t', 'i', hh, person, 'h2q3', 'h2q4', 'h2q7', 'h2q8', 'home', 'recorded', 'linked_to', 'decision']])
    out = pd.concat(out, ignore_index=True).set_index(['t', 'i'])
    return out if wave is None else out.xs(wave, level='t', drop_level=False).dropna(axis=1, how='all')


def inputs_farm_cover_links(wave=None):
    """Registered inputs of ``Uganda::panel_ids::farm-cover-links``: every 2018-19 roster row of a household linked by the farm cover, at
    ``(t, i)`` with its raw id; original variable names, beside ``AGSEC1.t0_hhid``, the reason, and where the person was present in 2015-16."""
    t = farm_cover_links().set_index('household')
    _, old, new = _farm_cover()
    here = old[(old['person'] != '') & old['h2q7'].notna() & ~old['h2q7'].isin(GONE)].drop_duplicates('person').set_index('person')
    r = new[new['household'].isin(t.index)]
    out = r.assign(t='2018-19', i=r['household'], t0_hhid=r['household'].map(t['recorded']), decision=r['household'].map(t['decision']),
                   home=r['person'].map(here['i']),
                   **{f'{c}_2015_16': r['person'].map(here[c]) for c in ('h2q3', 'h2q4', 'h2q8')})
    out = out[['t', 'i', 'hhid', 'pid_unps', 'h2q3', 'h2q4', 'h2q7', 'h2q8', 't0_hhid', 'home', 'h2q3_2015_16', 'h2q4_2015_16', 'h2q8_2015_16',
               'decision']]
    return out.set_index(['t', 'i'])


COLUMNS = ['round', 'household', 'recorded', 'linked_to', 'decision', 'last_round', 'people', 'known', 'from_linked', 'from_recorded',
           'most_come_from', 'from_most', 'earlier_people', 'former_head', 'served_id']


def evidence(first, second, farm, updated_ids):
    """The lines of ``evidence/household_links.csv``."""
    out = [t.assign(round=w, served_id=[updated_ids[w].get(i, i) for i in t['household']])
           for w, t in (('2013-14', first), ('2015-16', second.assign(household=second['i'])), ('2018-19', farm))]
    out = pd.concat(out, ignore_index=True)
    return out[(out['decision'] != '')][COLUMNS]


if __name__ == '__main__':
    first, second, farm = links_2013_14(), links_2015_16(), farm_cover_links()
    for wave, table in (('2013-14', first), ('2015-16', second), ('2018-19', farm)):
        got = table['decision'].value_counts().drop('', errors='ignore').to_dict()
        _require(got == EXPECTED[wave], f'{wave}: the release gives {got}, the links were approved on {EXPECTED[wave]}')
    D, updated_ids = crosswalk(first, second, farm)
    households = {w: _read(w, Waves[w][0])[Waves[w][1]].map(format_id) for w in ('2018-19', '2019-20')}
    households['2018-19'] = pd.concat([households['2018-19'], _farm_cover()[0]['household']])
    check(updated_ids, {'2013-14': first['household'], '2015-16': second['i'], **households})
    check_own_ids(first, second, updated_ids)
    with open(_HERE / 'panel_ids.json', 'w') as f:
        json.dump({','.join(k): ','.join(v) for k, v in D.data.items()}, f)
    with open(_HERE / 'updated_ids.json', 'w') as f:
        json.dump(updated_ids, f)
    evidence(first, second, farm, updated_ids).to_csv(_HERE / 'evidence' / 'household_links.csv', index=False)
    print({w: t['decision'].value_counts().drop('', errors='ignore').to_dict() for w, t in (('2013-14', first), ('2015-16', second), ('2018-19', farm))})
