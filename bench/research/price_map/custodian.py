"""Custodian of the held-out price test (see PROTOCOL.md).

Turns community and market prices into price per kg or per litre, draws the hidden set, and
writes the sealed truth beside the two files the builders may read.

    python custodian.py --root $S load      # library tables -> $S/sealed/raw/*.parquet
    python custodian.py --root $S split     # salt (once), truth, visible_market, targets, HOLDOUT.md
    python custodian.py --root $S check     # the files on disk still match HOLDOUT.md

Only counts are printed.  Nothing outside ``$S/sealed`` holds a hidden price.

THE BASIS RULES are in `basis()`.  They read the country, wave, unit label, recorded quantity and
(Niger) the variety's own description, never the price.  A row whose label and quantity contradict
each other is dropped and counted, never repaired.  One check does read prices: `screen()` drops a
reading more than 10 times away from the national median of the same (country, wave, label, unit),
which is how a price per kilogram entered against a 50 kg bag shows up.  The truth without that check
is kept beside it (`log_price_noscreen`).
"""
import argparse
import hashlib
import re
import secrets
import sys
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
COUNTRIES = ['Ethiopia', 'Malawi', 'Mali', 'Niger']
SHARE = 1 / 3            # hidden share of places and of foods
THIN = 3                 # fewer readings than this: kept, flagged, out of the headline
SCREEN = 10.0            # factor from the national median beyond which a reading is dropped
BULK = 25.0              # kg or L: a sack or a drum, kept, but a second truth leaves it out
DISTRICT_PLACES = {'Malawi'}   # three regions only, so the hidden places are districts
# Places drawn together, because one is carved out of the other or is its town.
PLACE_GROUP = {'Mali': {'Menaka': 'Gao', 'Taoudénit': 'Tombouctou'},
               'Malawi': {'Blantyre City': 'Blantyre', 'Lilongwe City': 'Lilongwe',
                          'Zomba City': 'Zomba', 'Mzuzu City': 'Mzimba'}}
KEY = ['country', 't', 'Region', 'District', 'food', 'unit']


# ---------------------------------------------------------------- load
def load(raw):
    import lsms_library as ll
    for c in COUNTRIES:
        C = ll.Country(c)
        geo = C.cluster_features().reset_index()
        for x in ('District',):
            if x not in geo:
                geo[x] = pd.NA
        geo = geo[['t', 'v', 'Region', 'District', 'Rural']].astype('string')
        assert not geo.duplicated(['t', 'v']).any(), c
        p = C.community_prices().reset_index()
        p = p.rename(columns={'NumberOfUnits': 'Quantity'})
        for x in ('Description', 'obs', 'visit', 'variety'):
            if x not in p:
                p[x] = pd.NA
        p = p[['t', 'v', 'j', 'u', 'variety', 'visit', 'obs', 'Description', 'Price', 'Quantity']]
        for x in p.columns:
            p[x] = p[x].astype('Float64' if x in ('Price', 'Quantity') else 'string')
        n = len(p)
        p = p.merge(geo, on=['t', 'v'], how='left', validate='m:1')
        assert len(p) == n
        p.insert(0, 'country', c)
        p['source'], p['Month'] = 'community', pd.NA
        if c == 'Mali':
            p = pd.concat([p, market(C)], ignore_index=True)
        p['Month'] = p['Month'].astype('string')
        p.to_parquet(raw / f'{c}.parquet')
        geo.insert(0, 'country', c)
        geo.to_parquet(raw / f'{c}_geo.parquet')
        print(c, 'rows', len(p), 'without a Region', int(p.Region.isna().sum()))


def market(C):
    """Mali market_prices, less the rows of Kidal that repeat a row of Gao."""
    m = C.market_prices().reset_index()
    k = ['Rural', 'Year', 'Month', 'Week', 'SourceProductCode', 'Variety', 'SourceUnitCode', 'Reading', 'Price']
    s = m[k].astype('string').fillna('~').agg('|'.join, axis=1)
    copy = m.Region.eq('Kidal') & s.isin(set(s[m.Region.eq('Gao')]))
    print('Mali market: Kidal rows', int(m.Region.eq('Kidal').sum()), 'dropped as copies of Gao', int(copy.sum()))
    m = m[~copy]
    o = pd.DataFrame({'country': 'Mali', 't': m.t.astype('string'), 'v': pd.NA, 'j': m.j.astype('string'),
                      'u': m.u.astype('string'), 'variety': m.Variety.astype('string'), 'visit': pd.NA,
                      'obs': m.Reading.astype('string'), 'Description': m.Description.astype('string'),
                      'Price': m.Price.astype('Float64'), 'Quantity': m.Quantity.astype('Float64'),
                      'Region': m.Region.astype('string'), 'District': pd.NA, 'Rural': m.Rural.astype('string'),
                      'source': 'market'})
    o['Month'] = m.Year.astype(int).astype(str) + '-' + m.Month.astype(int).astype(str).str.zfill(2)
    return o


# ---------------------------------------------------------------- basis
KG1 = {'Kg', 'Avec os au Kg', 'Sans os au Kg', 'Filet au Kg', 'Avec os au kg', 'Sans os au kg', 'Filet au kg'}


def basis(d):
    """Add `unit` ('kg'/'L'), `mq` (metric quantity the price is for) and `drop` (reason, or NA)."""
    d = d.copy()
    q = d.Quantity.astype(float)
    u, c, t = d.u.fillna(''), d.country, d.t
    unit = pd.Series(pd.NA, d.index, dtype='string')
    mq = pd.Series(np.nan, d.index)
    why = pd.Series('no metric quantity', d.index, dtype='string')

    def put(mask, un, val, ok, reason='quantity contradicts unit'):
        val = val if isinstance(val, pd.Series) else pd.Series(float(val), d.index)
        ok = (ok if isinstance(ok, pd.Series) else pd.Series(bool(ok), d.index)).fillna(False) & val.gt(0)
        unit[mask] = un
        mq[mask & ok] = val[mask & ok]
        why[mask & ok] = pd.NA
        why[mask & ~ok] = reason

    # EHCVM community form (Mali and Niger 2018-19): the price of ONE unit of the label, no quantity asked.
    e = c.isin(['Mali', 'Niger']) & t.eq('2018-19') & d.source.eq('community')
    put(e & u.isin(KG1), 'kg', 1, True)
    put(e & u.eq('Litre'), 'L', 1, True)
    size = u.str.extract(r'^(?:Sac|Seau) \((\d+) ?[Kk]g\)$')[0].astype(float)
    put(e & size.notna(), 'kg', size, True)

    # Mali 2014-15 (EAC-I): Quantity is a weight in kg, or litres, whatever the unit label says.
    m = c.eq('Mali') & t.eq('2014-15')
    # 5-49 against a loose kilogram is not a weight (salt priced by the kilogram with "25"); sacks have own labels
    put(m & u.eq('Kg'), 'kg', q, q.between(.01, 5) | q.between(49.9, 100))
    put(m & u.eq('Litre'), 'L', q, q.between(.01, 25))
    # already divided by the library when recorded as 5 or more; 1 to 5 is unsettled (CONTENTS.org, GH #1179)
    put(m & u.eq('Gramme'), 'kg', q, q.lt(1) | q.between(5, 25))
    put(m & u.eq('Centilitre'), 'L', q, q.lt(1) | q.between(5, 25))
    for lab, kg in (('Sac large', 100.), ('Sac moyen', 50.), ('Sac petit', 25.)):
        put(m & u.eq(lab), 'kg', q, q.between(.5 * kg, 1.1 * kg))
    # a weighed heap, tin or piece; a whole number there may be a count, so it is not used
    put(m & u.isin(['Tas', 'Unité', 'Boite', 'Paquet', 'Sachet', 'Verre', 'Bidon']), 'kg', q,
        q.between(.005, 5) & q.mod(1).ne(0), 'weight or count not settled')

    # Mali market file: `Gramme` with quantity 1 is about a kilogram, not a gram, so it states no quantity.
    k = d.source.eq('market')
    put(k & u.eq('Kg'), 'kg', q, q.eq(1))
    put(k & u.eq('Litre'), 'L', q, q.eq(1))
    put(k & u.eq('Gramme'), 'kg', q / 1000, q.ge(100), 'market Gramme with quantity 1')

    # Niger 2011-12 and 2014-15 (ECVMA): "poids", in the row's own unit.
    n = c.eq('Niger') & t.isin(['2011-12', '2014-15'])
    desc = d.Description.fillna('').str.lower()
    lot = desc.str.contains(r'sac de|à la tia')
    put(n & u.eq('Gramme'), 'kg', q / 1000, q.between(2, 25000))
    put(n & u.eq('Kg'), 'kg', q, q.between(.01, 100) & ~(q.eq(1) & lot))
    for kg in (50., 100.):
        put(n & u.eq(f'Sac de {kg:.0f} kg'), 'kg', q.where(q.ne(1), kg), q.eq(1) | q.between(.5 * kg, 1.1 * kg))

    # Ethiopia: price of Quantity units.  Kg above 100 (a quintal) is grams entered as kilograms.
    x = c.eq('Ethiopia')
    put(x & u.eq('Kg'), 'kg', q, q.between(.05, 100))
    put(x & u.eq('Gram'), 'kg', q / 1000, q.between(25, 25000))
    put(x & u.isin(['Liter', 'Litres']), 'L', q, q.between(.05, 25))
    put(x & u.isin(['Mili Liter', 'Cubic Centimeter']), 'L', q / 1000, q.between(50, 25000))

    # Malawi: price of NumberOfUnits units.  N = 50 against a 50 kg bag is its weight, not 50 bags.
    w = c.eq('Malawi')
    put(w & u.eq('Kilogramme'), 'kg', q, q.between(.05, 100))
    put(w & u.eq('Gram'), 'kg', q / 1000, q.between(5, 25000))
    put(w & u.eq('Litre'), 'L', q, q.between(.05, 25))
    put(w & u.eq('Millilitre'), 'L', q / 1000, q.between(5, 25000))
    for kg in (50., 90.):
        put(w & u.eq(f'{kg:.0f} kg Bag'), 'kg', (q * kg).where(q.ne(kg), kg), q.isin([1, 2, kg]))

    why[~d.Price.gt(0).fillna(False)] = 'no price'
    d['unit'], d['mq'], d['drop'] = unit, mq, why
    d['log_price'] = np.log(d.Price.astype(float).where(d.Price.gt(0).fillna(False)) / d.mq)
    d.loc[d['drop'].notna(), 'log_price'] = np.nan
    return d


def screen(d):
    """Flag readings beyond a factor SCREEN of the national median for their label (region-blind)."""
    ok = d['drop'].isna()
    k = ['country', 't', 'source', 'j', 'unit']
    small = d[ok & d.mq.le(5)].groupby(k).log_price.agg(['median', 'size'])
    ref = small['median'][small['size'] >= 5].rename('ref')
    d = d.join(ref, on=k)
    d['ref'] = d.ref.fillna(d[ok].groupby(k).log_price.median().reindex(pd.MultiIndex.from_frame(d[k])).set_axis(d.index))
    d['screened'] = ok & (d.log_price - d.ref).abs().gt(np.log(SCREEN))
    return d.drop(columns='ref')


# ---------------------------------------------------------------- foods
def foods(d, pm, tag='frozen', countries=None):
    """Attach the shared food.  Each food has one unit (foods.csv); a reading in the other unit is
    dropped and counted, because no density is assumed.  The lists are the copies frozen at the draw
    (commit d80ff1a6c), so extending food_map.csv later cannot change the truth."""
    m = pd.read_csv(pm / f'food_map_{tag}.csv')
    m = m[m.country.isin(countries or COUNTRIES) & m.food.notna()]
    assert not m.duplicated(['country', 'label']).any()
    m = m.merge(pd.read_csv(pm / f'foods_{tag}.csv')[['food', 'unit']].rename(columns={'unit': 'food_unit'}),
                on='food', how='left', validate='m:1')
    assert m.food_unit.notna().all()
    m = m[['country', 'label', 'food', 'food_unit']].astype('string').rename(columns={'label': 'j'})
    n = len(d)
    d = d.merge(m, on=['country', 'j'], how='left', validate='m:1')
    assert len(d) == n
    off = d['drop'].isna() & d.food.notna() & d.unit.ne(d.food_unit)
    d.loc[off, 'drop'] = 'other unit than the food list'
    d.loc[off, 'log_price'] = np.nan
    return d


def u01(salt, *key):
    return int(hashlib.sha256('|'.join((salt,) + key).encode()).hexdigest(), 16) / 2 ** 256


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def place(d):
    p = d.Region.copy()
    x = d.country.isin(DISTRICT_PLACES)
    p[x] = d.District[x]
    for c, g in PLACE_GROUP.items():
        y = d.country.eq(c)
        p[y] = p[y].replace(g)
    return p


def cells(g):
    lp = g.log_price
    s = ~g.screened
    b = s & g.mq.lt(BULK)
    return pd.Series({'log_price': lp[s].median(), 'n': int(s.sum()),
                      'n_clusters': g.v[s].nunique() if g.v.notna().any() else (g.Month + '|' + g.Rural)[s].nunique(),
                      'log_price_noscreen': lp.median(), 'log_price_nobulk': lp[b].median(), 'n_nobulk': int(b.sum())})


def split(root, here):
    raw, sealed, pub = root / 'sealed' / 'raw', root / 'sealed', root / 'pm'
    try:
        with open(sealed / 'salt.txt', 'x') as f:      # once: never drawn again
            f.write(secrets.token_hex(32))
    except FileExistsError:
        print('salt already drawn; kept')
    salt = (sealed / 'salt.txt').read_text().strip()

    d = pd.concat([pd.read_parquet(raw / f'{c}.parquet') for c in COUNTRIES], ignore_index=True)
    d = foods(screen(basis(d)), root / 'pm')
    d['place'] = place(d)
    x = d.country.isin(DISTRICT_PLACES)
    d.loc[~x, 'District'] = ''

    # places: the third of each country's places with the smallest salted hash, one list for all waves
    drawn = []
    for c, g in d[d.place.notna()].groupby('country'):
        p = sorted(g.place.unique(), key=lambda a: u01(salt, 'place', c, a))
        k = round(len(p) * SHARE)
        drawn += [('place', c, a, i < k) for i, a in enumerate(p)]
    # foods: a threshold on each food's own hash, over the whole food list, so editing the list moves no other food
    for f in sorted(pd.read_csv(root / 'pm' / 'foods_frozen.csv').food):
        drawn.append(('food', '', f, u01(salt, 'food', f) < SHARE))
    drawn = pd.DataFrame(drawn, columns=['what', 'country', 'name', 'hidden'])
    drawn.to_csv(sealed / 'split.csv', index=False)
    hp = set(map(tuple, drawn[drawn.what.eq('place') & drawn.hidden][['country', 'name']].values))
    hf = set(drawn[drawn.what.eq('food') & drawn.hidden].name)

    # hiding is by row, before any metric filter
    d['hidden_region'] = [(c, p) in hp for c, p in zip(d.country, d.place)]
    d['hidden_food'] = d.food.isin(hf)
    d['mali_market'] = d.source.eq('market')
    d['hidden'] = d.hidden_region | d.hidden_food | d.mali_market
    d.to_parquet(sealed / 'readings.parquet')

    ok = d['drop'].isna() & d.food.notna() & d.place.notna()
    g = d[ok].groupby(KEY + ['source', 'place', 'hidden_region', 'hidden_food', 'mali_market', 'hidden'])
    t = g[['log_price', 'mq', 'v', 'Month', 'Rural', 'screened']].apply(cells).reset_index()
    t = t[t.n.gt(0)]
    assert not t.duplicated(KEY).any()
    t['thin'] = t.n.lt(THIN)
    t.to_parquet(sealed / 'truth.parquet', index=False)
    sub = []
    for lv in ('Rural', 'Month'):
        s = d[ok & ~d.screened & d[lv].notna()].groupby(KEY + ['hidden', lv]).log_price.agg(['median', 'size']).reset_index()
        sub.append(s.rename(columns={'median': 'log_price', 'size': 'n'}))
    pd.concat(sub, ignore_index=True).to_parquet(sealed / 'truth_sub.parquet', index=False)

    v = d[ok & ~d.screened & ~d.hidden]
    assert not (v.hidden_region | v.hidden_food | v.mali_market).any()
    v = v[KEY + ['place', 'v', 'Rural', 'j', 'u', 'Description', 'mq', 'Price', 'log_price']]
    v = v.rename(columns={'j': 'label', 'u': 'native_unit', 'mq': 'metric_quantity', 'Price': 'price_recorded'})
    v.sort_values(KEY + ['v', 'label']).to_parquet(pub / 'visible_market.parquet', index=False)
    k = t[t.hidden][KEY + ['mali_market']].sort_values(KEY)
    k.to_parquet(pub / 'targets.parquet', index=False)
    assert not k.merge(v[KEY], on=KEY).shape[0]
    geo = pd.concat([pd.read_parquet(raw / f'{c}_geo.parquet') for c in COUNTRIES], ignore_index=True)
    geo['place'] = place(geo)
    geo.to_parquet(pub / 'places.parquet', index=False)
    report(root, here, d, t)


def report(root, here, d, t):
    m = d[d.food.notna() & d['drop'].ne('no price').fillna(True)]
    a = m.groupby(['country', 't', 'source']).agg(
        readings=('food', 'size'), metric=('drop', lambda x: x.isna().mean()), screened=('screened', 'sum'),
        no_region=('place', lambda x: int(x.isna().sum())))
    n = t[~t.thin]
    b = t.groupby(['country', 't', 'source']).agg(cells=('n', 'size'), hidden=('hidden', 'sum'), thin=('thin', 'sum'),
                                                  foods=('food', 'nunique'))
    b['visible'] = b.cells - b.hidden
    for nm, q in (('hidden_scored', n.hidden), ('by_region', n.hidden & n.hidden_region & ~n.mali_market),
                  ('by_food', n.hidden & n.hidden_food & ~n.mali_market), ('visible_not_thin', ~n.hidden),
                  ('one_cluster', n.hidden & n.n_clusters.eq(1))):
        b[nm] = n[q].groupby(['country', 't', 'source']).size().reindex(b.index).fillna(0).astype(int)
    r = a.join(b).reset_index()
    r['metric'] = (100 * r.metric).round(1)
    r = r[['country', 't', 'source', 'readings', 'metric', 'screened', 'no_region', 'foods', 'cells', 'visible', 'hidden',
           'thin', 'hidden_scored', 'by_region', 'by_food', 'visible_not_thin', 'one_cluster']]
    s = pd.read_csv(root / 'sealed' / 'split.csv')
    w = pd.DataFrame({'drawn': s.groupby(['what', 'country'], dropna=False).hidden.agg(['sum', 'size']).astype(str).agg(' of '.join, axis=1)})
    head = ['| ' + ' | '.join(map(str, r.columns)) + ' |', '|' + '---|' * r.shape[1]]
    rows = ['| ' + ' | '.join(map(str, x)) + ' |' for x in r.values]
    files = [('sealed', 'truth.parquet'), ('sealed', 'truth_sub.parquet'), ('sealed', 'split.csv'), ('sealed', 'salt.txt'),
             ('pm', 'visible_market.parquet'), ('pm', 'targets.parquet'), ('pm', 'places.parquet'),
             ('pm', 'food_map_frozen.csv'), ('pm', 'foods_frozen.csv')]
    hs = [f'- `{q}/{f}` `{sha(root / q / f)}`' for q, f in files]
    draw = [f'- {i[0]} {i[1] if isinstance(i[1], str) else "(all countries)"}: {x}' for i, x in w.drawn.items()]
    text = (here / 'HOLDOUT.head.md').read_text() if (here / 'HOLDOUT.head.md').exists() else '# Hold-out\n'
    old = here / 'HOLDOUT.md'
    rest = old.read_text().partition('<!-- transfer -->') if old.exists() else ('', '', '')   # transfer.py's section
    if old.exists() and '<!-- generated -->' in old.read_text():
        text = old.read_text().split('<!-- generated -->')[0]
    old.write_text(text + '<!-- generated -->\n\n## Counts\n\n' + '\n'.join(head + rows) +
                   '\n\n## Hidden, of those drawn from\n\n' + '\n'.join(draw) + '\n\n## sha256\n\n' + '\n'.join(hs) + '\n' + ('\n' + rest[1] + rest[2] if rest[1] else ''))
    print('\n'.join(head + rows + draw))


def check(root, here):
    bad = 0
    for q, f, h in re.findall(r'- `(?:(sealed|pm)/)?([\w.]+)` `([0-9a-f]{64})`', (here / 'HOLDOUT.md').read_text()):
        same = sha((root / q / f) if q else (here / f)) == h
        bad += not same
        print('ok ' if same else 'CHANGED', q, f)
    sys.exit(bad)


if __name__ == '__main__':
    a = argparse.ArgumentParser()
    a.add_argument('--root', required=True, type=Path)
    a.add_argument('do', choices=['load', 'split', 'check'])
    a = a.parse_args()
    if a.do == 'load':
        load(a.root / 'sealed' / 'raw')
    else:
        {'split': split, 'check': check}[a.do](a.root, HERE)
