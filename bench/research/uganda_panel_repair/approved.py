"""The committed crosswalk against the one before the repair: the full list of changed ids, its difference to the list approved first
(results/changed_ids_final_suggested.csv), and the effect on the links.  Reads the committed files, not a simulation.
Run from this directory with PYTHONPATH on the checkout and a private LSMS_DATA_DIR."""
import collections
import json

import pandas as pd

import links as L

HERE = L.ROOT / '_'
OLD, NEW = L.COMMITTED, json.load(open(HERE / 'updated_ids.json'))
E = pd.read_csv(HERE / 'evidence' / 'household_links.csv', dtype=str, keep_default_na=False).set_index(['round', 'household'])
first = pd.read_csv('results/changed_ids_final_suggested.csv', dtype=str, keep_default_na=False)
AG = L.read('2018-19/Data/AGSEC1.dta')
named = dict(zip(L.text(AG.hhid), L.text(AG.t0_hhid)))
farm = [h for h in named if h not in set(L.RAW['2018-19'])]
L.RAW['2018-19'] = L.RAW['2018-19'] + farm                 # the farm cover's households are in the roster too


def served(ids, w, h):
    return ids[w].get(h, h)


def print_counts(frame, field):
    rows = frame.groupby(['round', field]).size().to_string().splitlines()
    print('\n'.join(row.rstrip() for row in rows))


SAME_HEAD = 'link of the farm cover, confirmed by the people'
OTHER_HEAD = 'link of the farm cover, confirmed by the people, the head is not the same'
NO_NUMBERS = 'link of the farm cover, no person numbers, the same sexes and ages'
CLASS = {'recorded link replaced': 'wrong link replaced', 'link added': 'missing link added',
         'recorded link kept': 'right link kept, gives the plain id to another: suffix',
         'recorded link dropped, one person who was not the head': 'wrong link dropped, one person who was not the head',
         'recorded link dropped, nobody known and the former head in another household': 'recorded link dropped, nobody known and the former head elsewhere',
         SAME_HEAD: 'link of the farm cover added',
         OTHER_HEAD: 'link of the farm cover added, head not confirmed',
         NO_NUMBERS: 'link of the farm cover added, by sex and age'}
rows = []
for w in L.LATE:
    for h in L.RAW[w]:
        o, n = served(OLD, w, h), served(NEW, w, h)
        if o == n:
            continue
        e = E.loc[(w, h)] if (w, h) in E.index else None
        by = 'follows its parent' if e is None or (e.decision == 'recorded link kept' and '_' not in n) else CLASS.get(e.decision, 'follows its parent')
        facts = ('',) * 7
        if by != 'follows its parent':
            facts = (e.recorded, e.linked_to or e.most_come_from, e.people, e.known, e.from_recorded, e.from_linked if e.linked_to else e.from_most, e.last_round)
        rows.append((w, h, o, n, by, *facts))
new = pd.DataFrame(rows, columns=first.columns)
assert new.groupby('round').size().to_dict() == dict(zip(L.LATE, (252, 290, 314, 280)))
assert [sum('_' in i for i in NEW[w].values()) for w in L.LATE] == [14, 14, 17, 15]
expected = {(w, h): (served(OLD, w, h), served(NEW, w, h)) for w in L.LATE
            for h in set(OLD[w]) | set(NEW[w]) if served(OLD, w, h) != served(NEW, w, h)}
assert {(r['round'], r['raw_id']): (r['old_served_id'], r['new_served_id']) for r in new.to_dict('records')} == expected
new.to_csv('results/changed_ids_final_approved.csv', index=False)
print('changed ids', new.groupby('round').size().to_dict(), len(new))
print_counts(new, 'class')

# ---- line by line against the list approved first
par18, par19 = dict(zip(L.text(L.C18.hhid), L.text(L.C18.t0_hhid))), dict(zip(L.text(L.C19.hhid), L.text(L.C19.hhidold)))
WHY = {'H1960202': 'recorded link restored after excluding guests',
       'H2971002': 'recorded link restored because the former head remains head',
       'link added': 'gets the link: everyone of the earlier household who can be found is here, the former head too',
       'recorded link dropped, nobody known and the former head in another household': 'loses the link: nobody here is known, the former head is in another household'}


def why(w, h):
    """(reason, the 2015-16 household it goes back to)"""
    if w == '2019-20':
        reason, origin = why('2018-19', par19[h])
        return 'follows 2018-19: ' + reason, origin
    if w == '2018-19':
        if h in farm:
            reason = {SAME_HEAD: 'all known people agree and the former head still heads it',
                      OTHER_HEAD: 'all known people agree, the former head is unconfirmed',
                      NO_NUMBERS: 'no person numbers, resident counts, sexes and age differences agree'}
            return 'farm cover: ' + reason[E.loc[(w, h)].decision], named[h]
        return 'follows 2015-16: ' + why('2015-16', par18[h])[0], par18[h]
    decision = E.loc[(w, h)].decision
    return WHY.get(h) or WHY.get(decision, decision), h


was = {(a, b): c for a, b, c in zip(first['round'], first.raw_id, first.new_served_id)}
diff = []
for w in L.LATE:
    for h in L.RAW[w]:
        o = served(OLD, w, h)
        x, y = was.get((w, h), o), served(NEW, w, h)
        if x != y:
            reason, origin = why(w, h)
            diff.append((w, h, origin, o, x, y, reason))
diff = pd.DataFrame(diff, columns='round raw_id household_of_2015_16 id_on_development id_on_first_list id_now why'.split())
assert diff.groupby('round').size().to_dict() == {'2015-16': 9, '2018-19': 64, '2019-20': 43}
diff.to_csv('results/changed_ids_difference_to_first_list.csv', index=False)
print('\ndifference to the first list', diff.groupby('round').size().to_dict(), len(diff))
print_counts(diff, 'why')

# ---- the links
before_all, before_adj = L.served_links(OLD, False), L.served_links(OLD)
after_all, after_adj = L.served_links(NEW, False), L.served_links(NEW)
WORD = {True: 'right', False: 'another household supplies more', None: 'nobody known'}


def tell(links):
    return dict(sorted(collections.Counter(WORD[L.right(x)] for x in links).items()))


def share_nobody(links):
    return sum(L.right(x) is False and not L.shared(x) for x in links)


print('\nlinks to the last earlier round, before', tell(before_adj))
print('  after', tell(after_adj), sorted(x for x in after_adj if L.right(x) is False))
print('  that share nobody although the people are known elsewhere: before', share_nobody(before_adj), 'after', share_nobody(after_adj))
was_right, is_right = {x for x in before_all if L.right(x)}, {x for x in after_all if L.right(x)}
lost = sorted(was_right - after_all)
linked = {x[:3] for x in after_all}


def neighbouring(x):
    return L.ROUNDS.index(x[2]) == L.ROUNDS.index(x[0]) + 1


print('all pairs of rounds: right links gained', len(is_right - was_right), 'lost', len(lost), '| of the lost, between neighbouring rounds', sum(map(neighbouring, lost)),
      '| the earlier household is now linked to another', sum(x[:3] in linked for x in lost), '| rest on one person', sum(L.shared(x) == 1 for x in lost))
pd.DataFrame([(*x, L.shared(x), len(L.MEMBERS[x[:2]]), len(L.MEMBERS[x[2:]]), neighbouring(x)) for x in lost],
             columns='earlier_round earlier_raw_id later_round later_raw_id shared_people earlier_people later_people neighbouring_rounds'.split()
             ).to_csv('results/lost_links_approved.csv', index=False)

# ---- does every id belong to a household descending from its last and from its first holder?
parent = {(w, h): e.linked_to for (w, h), e in E.iterrows() if e.linked_to}
parent.update({('2018-19', h): t for h, t in par18.items()})
parent.update({('2019-20', h): t for h, t in par19.items()})


def descends(later, earlier):
    (w, h), (v, g) = later, earlier
    if w in L.EARLY:
        return h == g
    p = parent.get((w, h))
    if not p:
        return False
    if w == '2013-14':
        return p == g
    up = L.LATE[L.LATE.index(w) - 1]
    return p == g if up == v else descends((up, p), earlier)


# Include households even when none of the people can be followed by number.
rosters = {**{w: set(L.ROSTER[w].h) for w in L.EARLY}, '2013-14': set(L.R13.h),
           '2015-16': set(L.R15.h.map(dict(zip(L.C15.h, L.C15.id))).dropna()),
           '2018-19': set(L.text(L.R18.hhid)), '2019-20': set(L.text(L.R19.hhid))}
for name, ids in (('before', OLD), ('after', NEW)):
    firsts, lasts, bad_first, bad_last = {}, {}, 0, 0
    for w in L.ROUNDS:
        cur = [(ids.get(w, {}).get(h, h), h) for h in L.RAW[w]]
        assert len({i for i, _ in cur}) == len(cur), w
        for i, h in cur:
            if i in firsts:
                bad_first += not descends((w, h), firsts[i])
                bad_last += not descends((w, h), lasts[i])
        for i, h in cur:
            firsts.setdefault(i, (w, h))
            lasts[i] = (w, h)
    every = [{ids.get(w, {}).get(h, h) for h in rosters[w]} for w in L.ROUNDS]
    print(f'{name}: ids held by a household that does not descend from the last holder {bad_last}, from the first {bad_first};',
          'households in the roster of all eight rounds', len(set.intersection(*every)))

# The original 260 audit pairs refer to the old served ids. Recover each
# raw household first, including the farm-only rows added to RAW above.
audit = pd.read_csv('results/audit_260.csv', dtype=str, keep_default_na=False)
inverse = {(w, OLD.get(w, {}).get(h, h)): h for w in L.ROUNDS for h in L.RAW[w]}
unmatched = []
for r in audit.itertuples():
    earlier, later = inverse[r.t0, r.i0], inverse[r.t1, r.i1]
    if NEW.get(r.t0, {}).get(earlier, earlier) != NEW.get(r.t1, {}).get(later, later):
        unmatched.append((r.t0, earlier, r.t1, later))
print('audit pairs with one served id', len(audit) - len(unmatched), 'of', len(audit), 'remaining', unmatched)
