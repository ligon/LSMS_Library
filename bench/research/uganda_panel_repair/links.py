"""Uganda household links by person number (issue 2425): raw reads, lookups, proposed links, simulated crosswalk.

Reads raw files through ``get_dataframe``.  Needs PYTHONPATH and LSMS_COUNTRIES_ROOT on this checkout and a private
LSMS_DATA_DIR.  Changes nothing in the library.

Terms.  *Family* (UBOS: dynasty): every household descending from one 2005-06 household; ``DynID``, or characters 2-6 of a
2013-14 number ``H12345-04-02``.  *Home* of a person: the household where an earlier round last lists them, a row that says they are
present before a row that says they left.  Step A links 2013-14 to earlier rounds, step B links 2015-16 to 2013-14.
"""
import collections, json
import numpy as np, pandas as pd
from lsms_library import local_tools as lt
from lsms_library.paths import countries_root

ROOT = countries_root() / 'Uganda'
EARLY = ['2005-06', '2009-10', '2010-11', '2011-12']
LATE = ['2013-14', '2015-16', '2018-19', '2019-20']
ROUNDS = EARLY + LATE
GONE = {6., 7., 10.}                            # left more than 6 months ago, left permanently, deceased


def text(s):
    def one(v):
        if v is None or v != v: return ''
        v = '%d' % int(v) if isinstance(v, (float, np.floating)) else str(v).strip()
        return '' if v in ('nan', 'None', '.', '<NA>', '##N/A##') else v
    return s.map(one)


def read(path): return lt.get_dataframe(str(ROOT / path), convert_categoricals=False)


COVER = {w: read(f'{w}/Data/GSEC1.dta') for w in EARLY}
ROSTER = {w: read(f'{w}/Data/GSEC2.dta') for w in EARLY}
for w in EARLY:
    COVER[w]['h'], ROSTER[w]['h'], ROSTER[w]['p'] = text(COVER[w].HHID), text(ROSTER[w].HHID), text(ROSTER[w].PID)
C13, R13 = read('2013-14/Data/GSEC1.dta'), read('2013-14/Data/GSEC2.dta')
C13['h'], C13['old'] = text(C13.HHID), text(C13.HHID_old)
R13['h'], R13['p'], R13['pold'] = text(R13.HHID), text(R13.PID), text(R13.PID_Old)
C15, R15 = read('2015-16/Data/gsec1.dta'), read('2015-16/Data/gsec2.dta')
C15['id'], C15['h'], R15['h'], R15['p'] = text(C15.HHID), text(C15.hh), text(R15.hh), text(R15.pid)
C18, R18 = read('2018-19/Data/GSEC1.dta'), read('2018-19/Data/GSEC2.dta')
C19, R19 = read('2019-20/Data/HH/gsec1.dta'), read('2019-20/Data/HH/gsec2.dta')
#: The crosswalk BEFORE the repair, whatever the checkout now holds.
BASE = '726350aa9'
def before(name):
    import subprocess
    return json.loads(subprocess.check_output(['git', 'show', f'{BASE}:lsms_library/countries/Uganda/_/{name}'], cwd=ROOT))
COMMITTED = before('updated_ids.json')

# ---- families of the ids used before 2013-14 ('', one digit or '30' before a ten-digit family number)
BASES = {h for w in EARLY for h in COVER[w].h if len(h) == 10}
def family(h):
    for k in ((0, 2) if len(h) % 2 == 0 else (1, 3)):
        if h[k:k + 10] in BASES: return h[k:k + 10]
    return next((h[k:k + 10] for k in range(4) if h[k:k + 10] in BASES), '')
FAMILY = collections.defaultdict(set)
for w in EARLY:
    for h in set(COVER[w].h) | set(ROSTER[w].h): FAMILY[family(h)].add(h)

# ---- every earlier listing of a person
def _early():
    out = []
    for w in EARLY:
        r = ROSTER[w]
        if w == '2005-06': d = pd.DataFrame({'w': w, 'h': r.h, 'p': r.p, 'sex': r.h2q4, 'age': r.h2q9, 'rel': r.h2q5, 'here': True, 'guest': False})
        else: d = pd.DataFrame({'w': w, 'h': r.h, 'p': r.p, 'sex': r.h2q3, 'age': r.h2q8, 'rel': r.h2q4, 'here': r.h2q7.notna() & ~r.h2q7.isin(GONE), 'guest': r.h2q7 == 5})
        out.append(d)
    return pd.concat(out).query("p != ''")
SEEN = _early()
_rank = lambda d: d.assign(o=np.where(~d.here, 2, np.where(d.guest, 1, 0)))
HOME11 = _rank(SEEN[SEEN.w == '2011-12']).sort_values(['p', 'o'], kind='stable').drop_duplicates('p').set_index('p')
_earlier = _rank(SEEN[SEEN.w != '2011-12']).sort_values(['p', 'o', 'w'], ascending=[True, True, False], kind='stable').drop_duplicates('p').set_index('p')
HOME = pd.concat([HOME11, _earlier[~_earlier.index.isin(HOME11.index)]])      # a 2011-12 listing first, then the latest earlier one


def propose(roster, home_of, homew, covers, recorded):
    """One row per household: the recorded previous household against the homes of its members.

    ``keep``: no single other household supplies more of its members than the recorded one (also when nobody is found).
    ``relink``: one other household supplies strictly more.  ``new-with-people`` / ``new``: no recorded household."""
    f = roster[roster.p != ''].assign(home=lambda d: d.p.map(home_of), hw=lambda d: d.p.map(homew)); f = f[f.home.notna()]; by = dict(list(f.groupby('h'))); size = roster.groupby('h').size(); rows = []
    for h, o in zip(covers, recorded):
        q = by.get(h, f.iloc[:0]); vc = q.home.value_counts(); n0 = int(vc.get(o, 0)) if o else 0; true, tie = '', False
        if len(vc):
            t = [x for x in vc.index if vc[x] == vc.iloc[0]]; tie = len(t) > 1 and o not in t
            true = o if o in t else t[0] if len(t) == 1 else q[q.home.isin(t)].sort_values('h2q4', kind='stable').home.iloc[0]      # head first
        verdict = ('keep' if not len(vc) or n0 >= vc.iloc[0] else 'relink') if o else ('new-with-people' if len(vc) else 'new')
        k = q[q.home == true]
        rows.append(dict(h=h, recorded=o, size=int(size.get(h, 0)), found=len(q), from_recorded=n0, true=true, from_true=len(k), tie=tie, seen=k.hw.max() if len(k) else '', verdict=verdict))
    return pd.DataFrame(rows)


A = propose(R13.assign(p=R13.pold), HOME.h, HOME.w, C13.h, C13.old)
_p13 = R13.drop_duplicates('p', keep=False).set_index('p')
_in13 = set(C13.h)
B = propose(R15, _p13.h, _p13.h.map(lambda _: '2013-14'), C15.h, [v if v in _in13 else '' for v in C15.h.str.replace('-05-', '-04-')])
B['id'] = C15.id.values


# ---- the variant the coordinator chose on 2026-12-24 (order = 'head'): see `settle_head`
LAST = {h: w for w in EARLY for h in set(SEEN.h[(SEEN.w == w) & SEEN.here])}          # last round a household is listed with someone present
_h11 = SEEN[SEEN.here & (SEEN.rel == 1)]; _h11 = _h11[_h11.w == _h11.h.map(LAST)].drop_duplicates('h').set_index('h').p
_h13 = R13[R13.h2q4 == 1].drop_duplicates('h').set_index('h').p
_at = {'A': R13[R13.pold != ''].groupby('pold').h.agg(set).to_dict(), 'B': R15[~R15.h2q7.isin(GONE)].groupby('p').h.agg(set).to_dict()}
def head_in(x, step):
    """Households of the later round where the last head of household ``x`` is present (left or dead does not count)."""
    return _at[step].get((_h11 if step == 'A' else _h13).get(x, ''), set())
def half(h, x, step):
    was = set(SEEN.p[(SEEN.h == x) & (SEEN.w == LAST[x]) & SEEN.here]) if step == 'A' else set(R13.p[R13.h == x]); return 2 * sum(h in _at[step].get(p, ()) for p in was) >= len(was)
KEEP_ANYWAY = {'H22110-04-01'}                  # one person seen in 2011-12 against three children last seen in 2009-10


def settle_head(T, step, more=False):
    """The plain id goes to the claimant holding the former head, then to the one with a right recorded link, then to the one with most members.

    A replacement of step A resting on one person who was not the head is dropped (``no earlier id``).  A missing link is added only for the
    household that holds the former head, and only where nobody else claims the earlier household.

    ``more`` (a suggestion, not chosen): drop the same replacements in step B, where the household then keeps its raw 2015-16 id, and add a
    missing link also when the former head is in no later household and half or more of the people present before are in this one."""
    prev, act = [], []
    for r in T.itertuples():
        x = {'keep': r.recorded, 'relink': r.true}.get(r.verdict); a = {'keep': 'keep', 'relink': 'relink'}.get(r.verdict, 'none')
        if r.h in KEEP_ANYWAY: x, a = r.recorded, 'keep'
        elif (step == 'A' or more) and a == 'relink' and r.from_true == 1 and r.h not in head_in(x, step): x, a = None, 'no earlier id'
        prev.append(x); act.append(a)
    T = T.assign(prev=prev, action=act); claimed = set(T.prev.dropna()) - {''}
    add = [r.verdict == 'new-with-people' and r.true not in claimed and r.h in head_in(r.true, step) for r in T.itertuples()]
    if more: add = [v or (r.verdict == 'new-with-people' and r.true not in claimed and not head_in(r.true, step) and half(r.h, r.true, step)) for v, r in zip(add, T.itertuples())]
    T.loc[add, 'prev'] = T.true[add]; T.loc[add, 'action'] = 'missing link'
    n = T.from_recorded.where(T.action == 'keep', T.from_true); hd = [bool(x) and h in head_in(x, step) for h, x in zip(T.h, T.prev.fillna(''))]
    return T.assign(head=hd, rank=(T.action != 'keep').astype(int), n=-n, nohead=[not v for v in hd]).sort_values(['nohead', 'rank', 'n'], kind='stable')


def settle(T, order, missing, step=None):
    """``prev`` (household it descends from, or None) and ``rank`` (0 gets the plain id).  ``order``: 'kept' = a household whose recorded
    link is right goes first, 'file' = cover order, as ``update_id`` does, 'most' = the one holding most of that household's people."""
    if order.startswith('head'): return settle_head(T, step, order == 'head+')
    claimed = set(T.recorded[T.verdict == 'keep']) | set(T.true[T.verdict == 'relink']); prev, act = [], []
    for r in T.itertuples():
        if r.verdict == 'keep': prev.append(r.recorded); act.append('keep')
        elif r.verdict == 'relink': prev.append(r.true); act.append('relink')
        elif r.verdict == 'new-with-people' and missing and r.true not in claimed: prev.append(r.true); act.append('missing link'); claimed.add(r.true)
        else: prev.append(None); act.append('none')
    T = T.assign(prev=prev, action=act)
    n = T.from_recorded.where(T.action == 'keep', T.from_true)
    if order == 'file': return T
    return T.assign(rank=(T.action != 'keep').astype(int), n=-n).sort_values(['rank'] if order == 'kept' else ['n', 'rank'], kind='stable')


PAIRS = []                                      # (panel_ids, updated_ids) of every call
def crosswalk(steps='AB', order='kept', missing=True):
    today = lambda T: T.assign(prev=T.recorded.where(T.recorded != '', None), action='keep')
    a = settle(A, order, missing, 'A') if 'A' in steps else today(A); b = settle(B, order, missing, 'B') if 'B' in steps else today(B)
    number = b.h.str.replace('-05-', '-04-')                 # served today when nothing else is known
    f = [pd.DataFrame({'t': '2013-14', 'i': a.h, 'previous_i': a.prev}), pd.DataFrame({'t': '2015-16', 'i': b.id, 'previous_i': b.prev.where(b.prev.notna() | (b.action == 'no earlier id'), number)}),
         pd.DataFrame({'t': '2018-19', 'i': C18.hhid.map(lt.format_id), 'previous_i': C18.t0_hhid.map(lt.format_id)}),
         pd.DataFrame({'t': '2019-20', 'i': C19.hhid.map(lt.format_id), 'previous_i': C19.hhidold.map(lt.format_id)})]
    PAIRS.append(lt.panel_ids(pd.concat(f).set_index(['t', 'i']))); return PAIRS[-1][1], a, b


RAW = {**{w: list(COVER[w].h) for w in EARLY}, '2013-14': list(C13.h), '2015-16': list(C15.id), '2018-19': list(text(C18.hhid)), '2019-20': list(text(C19.hhid))}

# ---- one key per person over all rounds: the 2013-14 number where there is one
def _people():
    new = R13[R13.pold != ''].drop_duplicates('pold').set_index('pold').p; e = SEEN[SEEN.here]
    r18 = R18.assign(h=text(R18.hhid), k=text(R18.pid_unps)); r18['loc'] = r18.h + '#' + text(R18.PID); r18['k'] = r18.k.where(r18.k != '', r18['loc'])
    r19 = R19.assign(h=text(R19.hhid)); prev = dict(zip(text(C19.hhid), text(C19.hhidold))); r19['k'] = (r19.h.map(prev) + '#' + text(R19.pid_unps_wave7)).map(r18.drop_duplicates('loc').set_index('loc').k)
    return pd.concat([pd.DataFrame({'w': e.w, 'h': e.h, 'k': e.p.map(new).fillna(e.p)}), pd.DataFrame({'w': '2013-14', 'h': R13.h, 'k': R13.p}), pd.DataFrame({'w': '2015-16', 'h': R15.h.map(dict(zip(C15.h, C15.id))), 'k': R15.p}),
                      r18[['h', 'k']].assign(w='2018-19'), r19.loc[r19.k.notna(), ['h', 'k']].assign(w='2019-20')])
PEOPLE = _people()
MEMBERS = {k: set(v) for k, v in PEOPLE.groupby(['w', 'h']).k}
WHERE = {w: PEOPLE[PEOPLE.w == w].groupby('k').h.agg(set).to_dict() for w in ROUNDS}


def served_links(ids, consecutive=True):
    s = {w: {ids.get(w, {}).get(h, h): h for h in RAW[w]} for w in ROUNDS}; out = set()
    for j, w in enumerate(ROUNDS):
        for i, h in s[w].items():
            for v in reversed(ROUNDS[:j]):
                if i in s[v]:
                    out.add((v, s[v][i], w, h))
                    if consecutive: break
    return out


def shared(l): return len(MEMBERS.get(l[:2], set()) & MEMBERS.get(l[2:], set()))
def right(l):
    """True: no single other household of the earlier round held more of these people.  None: nobody can be looked up."""
    c = collections.Counter(x for k in MEMBERS.get(l[2:], ()) for x in WHERE[l[0]].get(k, ())); return c.get(l[1], 0) >= c.most_common(1)[0][1] if c else None


ids0, _, _ = crosswalk(steps='')
assert ids0 == COMMITTED, 'the committed crosswalk is not reproduced from the raw covers'
COMMITTED_PAIRS = before('panel_ids.json'); flat = lambda D: {','.join(k): ','.join(v) for k, v in D.data.items()}
assert flat(PAIRS[0][0]) == COMMITTED_PAIRS, 'the committed panel_ids.json is not reproduced'
