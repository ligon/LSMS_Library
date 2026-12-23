"""The transfer test: countries whose market prices no builder sees (rules: PROTOCOL.md, HOLDOUT.md).

    python transfer.py --root $S load      # library tables and three source files -> $S/sealed/transfer_raw
    python transfer.py --root $S seal      # truth, targets, and the transfer section of HOLDOUT.md

Every community price of these countries is hidden, in every wave, so there is no draw.  The food list is
the 20-country one, frozen in $S/pm/{food_map,foods}_transfer.csv (commit d302aa43c).  Only counts are printed.

THE BASIS RULES (`basis`) read country, wave, unit label and recorded quantity, never the price.  The check
against 10-fold errors, one unit per food, and the cell statistics are those of `custodian.py`.
"""
import argparse
import re
from pathlib import Path

import numpy as np
import pandas as pd

import custodian as K

HERE = Path(__file__).resolve().parent
EHCVM = ['Benin', 'Burkina_Faso', 'Senegal', 'Guinea-Bissau']
COUNTRIES = EHCVM + ['Nigeria', 'Tanzania', 'GhanaLSS', 'EthiopiaRHS']
MARK = '<!-- transfer -->'


def load(raw):
    import lsms_library as ll
    from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
    from lsms_library.paths import countries_root
    root = Path(countries_root())
    raw.mkdir(exist_ok=True)
    for c in COUNTRIES:
        C = ll.Country(c)
        geo = C.cluster_features().reset_index()
        geo['town'] = geo['Woreda'] if 'Woreda' in geo else pd.NA
        geo = geo[['t', 'v', 'Region', 'Rural', 'town']].astype('string')
        assert not geo.duplicated(['t', 'v']).any(), c
        p = C.community_prices().reset_index().rename(columns={'NumberOfUnits': 'Quantity'})
        for x in ('Description', 'obs', 'variety', 'Derivation', 'Quantity'):
            if x not in p:
                p[x] = pd.NA
        p = p[['t', 'v', 'j', 'u', 'variety', 'obs', 'Description', 'Derivation', 'Price', 'Quantity']]
        for x in p.columns:
            p[x] = p[x].astype('Float64' if x in ('Price', 'Quantity') else 'string')
        n = len(p)
        if c == 'Tanzania':
            # the served Price is already divided by the recorded quantity; fetch that quantity to test the unit
            q = pd.concat([get_dataframe(str(root / c / f), convert_categoricals=False).assign(t=t) for t, f in
                           (('2019-20', '2019-20/Data/CM_SEC_F_ID.dta'), ('2020-21', '2020-21/Data/cm_sec_f_id.dta'))])
            q = q[q.cm_f063.gt(0) & q.cm_f062.gt(0)]
            q = pd.DataFrame({'t': q.t, 'v': q.interview__key, 'variety': q.item_id.astype(int).astype(str), 'lot': q.cm_f062})
            q = q.astype({'t': 'string', 'v': 'string', 'variety': 'string', 'lot': 'Float64'})
            p = p.merge(q, on=['t', 'v', 'variety'], how='left', validate='m:1')
            p['Quantity'], p['Price'] = p.lot, p.Price * p.lot
            p = p.drop(columns='lot')
            # communities carry no cluster; the crosswalk gives each one's region number, and its matched clusters the name
            x = C.community_cluster_xwalk().reset_index()[['t', 'v', 'cluster', 'region']].astype('string')
            y = x.merge(geo.rename(columns={'v': 'cluster'})[['t', 'cluster', 'Region']], on=['t', 'cluster'])
            name = y.groupby('region').Region.agg(lambda s: s.mode().iloc[0])
            print('Tanzania: matched communities whose region name differs from their number\'s', int(y.Region.ne(y.region.map(name)).sum()), 'of', len(y))
            geo = x.assign(Region=x.region.map(name).astype('string'), Rural=pd.NA, town=pd.NA)[['t', 'v', 'Region', 'Rural', 'town']]
        if c == 'EthiopiaRHS':
            # 2009 mixes prices per kg with local units put through a conversion factor: keep the rows recorded per kg
            s = get_dataframe(str(root / c / '2009/Data/price2009.tab'), convert_categoricals=False)
            m = df_from_orgfile(str(root / c / '_/categorical_mapping.org'), name='harmonize_community_food', to_numeric=False)
            m = dict(zip(pd.to_numeric(m['Code'], errors='coerce'), m['Preferred Label'].str.strip()))
            s = s[s.price_r7.gt(0)].assign(j=s['item'].map(m), v=s.paid.apply(format_id), kg=s.unit.eq(1) & s.convfac.eq(1))
            ok = s.dropna(subset=['j']).groupby(['v', 'j']).kg.all()
            ok = set(ok[ok].index)
            p['Quantity'] = [1. if t != '2009' or (v, j) in ok else np.nan for t, v, j in zip(p.t, p.v, p.j)]
        assert len(p) == n
        p = p.merge(geo, on=['t', 'v'], how='left', validate='m:1')
        assert len(p) == n
        p.insert(0, 'country', c)
        p.astype({'Quantity': 'Float64', 'Rural': 'string', 'town': 'string'}).to_parquet(raw / f'{c}.parquet')
        print(c, 'rows', len(p), 'without a Region', int(p.Region.isna().sum()))


COPY, UNSURE = .8, .10


def one_market(d):
    """True for a row that repeats another's market: one market's price written down for several areas.
    EthiopiaRHS 1994-97 records prices by woreda and the library copies them to its villages, and in 2004 and
    2009 villages of a woreda often share a market: a price already seen for the food in the woreda is a repeat.
    Elsewhere an area is a repeat when more than COPY of its rows (10 or more) stand, item, unit, quantity and
    price alike, in another area of its region: such areas are one group, and only its longest list is kept."""
    from scipy.sparse import csr_matrix
    from scipy.sparse.csgraph import connected_components
    rep = d.country.eq('EthiopiaRHS') & d.duplicated(['country', 't', 'town', 'j', 'Price'])
    x = d[d.country.ne('EthiopiaRHS') & d.Price.gt(0).fillna(False) & d.Region.notna()]
    row = x.groupby(['j', 'u', 'variety', 'Description', 'Price', 'Quantity'], dropna=False).ngroup()
    again = set()
    for (c, t, r), g in x.groupby(['country', 't', 'Region']):
        k = pd.DataFrame({'v': g.v, 'k': row[g.index]}).drop_duplicates()
        a, areas = pd.factorize(k.v)
        m = csr_matrix((np.ones(len(k)), (a, pd.factorize(k.k)[0])))
        size = np.asarray(m.sum(1)).ravel()
        both = (m @ m.T).tocoo()
        near = (both.data > COPY * size[both.row]) & (size[both.row] >= 10)
        lab = connected_components(csr_matrix((near[near], (both.row[near], both.col[near])), shape=(len(areas),) * 2), directed=False)[1]
        o = pd.DataFrame({'v': areas, 'lab': lab, 'size': -size}).sort_values(['lab', 'size', 'v'])
        again |= {(c, t, v) for v in o[o.duplicated('lab')].v}
    return rep | pd.Series([k in again for k in zip(d.country, d.t, d.v)], d.index)


def unsettled(d):
    """Foods whose stated unit is not established in a wave; region-blind, on factors of ten only.  Either more
    than UNSURE of 10 or more readings fail the 10-fold check (the form's "kilogram" was often not what was
    priced), or, with three or more waves, the national median is 10-fold off the food's level in the others."""
    k = ['country', 't', 'food']
    o = d[d['drop'].isna() & d.food.notna()]
    a = o.groupby(k).screened.agg(['size', 'mean'])
    bad = set(a[(a['size'] >= 10) & (a['mean'] > UNSURE)].index)
    m = o[~o.screened].groupby(k).log_price.median().unstack('t')
    for c, g in m.groupby('country'):
        g = g.dropna(axis=1, how='all')
        level = g.diff(axis=1).median().fillna(0).cumsum()
        z = g - level
        for (_, f), r in z.iterrows():
            r = r.dropna()
            if len(r) >= 3:
                bad |= {(c, t, f) for t, x in (r - r.median()).items() if abs(x) > np.log(K.SCREEN)}
    return pd.Series([x in bad for x in zip(d.country, d.t, d.food)], d.index), sorted(bad)


SIZE = re.compile(r'(?i)^(?:sac|seau|paquet|filet|bidon|bouteille)(?: de)? \(?(\d+(?:,\d+)?) ?(kg|l|cl)\)?$')


def basis(d):
    """`unit`, `mq` (metric quantity the price is for) and `drop` (reason, or NA)."""
    d = d.copy()
    q, u, c, t = d.Quantity.astype(float), d.u.fillna(''), d.country, d.t
    key = d.Derivation.fillna('').str.split('::').str[-1]
    unit = pd.Series(pd.NA, d.index, dtype='string')
    mq = pd.Series(np.nan, d.index)
    why = pd.Series('no metric quantity', d.index, dtype='string')

    def put(mask, un, val, ok=True):
        val = val if isinstance(val, pd.Series) else pd.Series(float(val), d.index)
        ok = (ok if isinstance(ok, pd.Series) else pd.Series(bool(ok), d.index)).fillna(False) & val.gt(0)
        unit[mask] = un
        mq[mask & ok] = val[mask & ok]
        why[mask & ok] = pd.NA
        why[mask & ~ok] = 'quantity contradicts unit'

    # EHCVM 2018-19: the price of ONE unit of the label; no quantity is asked
    e = c.isin(EHCVM)
    put(e & u.isin(K.KG1), 'kg', 1)
    put(e & u.isin(['Litre', 'Litro']), 'L', 1)
    put(e & u.eq('Demi-litre'), 'L', .5)
    put(e & u.isin(['Quart de litre', 'Litre (Quart)']), 'L', .25)
    for lab in u[e].unique():
        m = SIZE.match(lab)
        if m:
            n, w = float(m[1].replace(',', '.')), m[2].lower()
            put(e & u.eq(lab), 'kg' if w == 'kg' else 'L', n / 100 if w == 'cl' else n)

    # Nigeria: the price of one unit.  g and cl are package prices the library has divided by the recorded package
    # size; without such a record (cl in 2011Q1 and 2013Q1, a sachet or bottle of unstated size) they are not used.
    # 2010Q3 rows divided by a count of units only where that reading was validated.
    g = c.eq('Nigeria')
    sized = key.isin(['c8-metric-size', 'pp-c2-metric-size', 'pp-w5-metric-unit-quantity', 'pp-w1-number-of-units'])
    whole = d.Derivation.isna() | key.eq('pp-w1-number-of-units')
    put(g & u.eq('Kg'), 'kg', 1, whole)
    put(g & u.eq('l'), 'L', 1, whole)
    put(g & u.eq('g'), 'kg', .001, sized)
    put(g & u.eq('ml'), 'L', .001, sized)
    put(g & u.eq('cl'), 'L', .01, sized)

    # Tanzania and GhanaLSS: the price of `Quantity` units, weighed.  Below 25 g the figure is mostly a count.
    # GhanaLSS weighs what a vendor sells at retail: above 25 kg (5 L) in the early forms is grams, or a slip.
    z = c.eq('Tanzania')
    put(z & u.eq('Kg'), 'kg', q, q.between(.05, 100))
    put(z & u.eq('Litre'), 'L', q, q.between(.05, 25))
    put(z & u.eq('Gram'), 'kg', q / 1000, q.between(25, 25000))
    put(z & u.eq('Millilitre'), 'L', q / 1000, q.between(50, 25000))
    h = c.eq('GhanaLSS')
    put(h & u.eq('Kg'), 'kg', q, q.between(.05, 25))
    put(h & u.eq('Liter'), 'L', q, q.between(.05, 5))
    put(h & u.eq('Gram'), 'kg', q / 1000, q.between(25, 25000))
    # 1991-92 and 1998-99 release price / weight only; whether local spirits are per 720 ml bottle or per litre is open
    put(h & u.eq('Milliliter'), 'L', q / 1000, q.between(50, 5000) & ~t.isin(['1991-92', '1998-99']))

    # EthiopiaRHS: the file's own price per kg (its prices per piece are in another column, not served)
    r = c.eq('EthiopiaRHS')
    put(r & u.eq('Kg'), 'kg', q, q.eq(1))

    why[~d.Price.gt(0).fillna(False)] = 'no price'
    d['unit'], d['mq'], d['drop'] = unit, mq, why
    d['log_price'] = np.log(d.Price.astype(float).where(d.Price.gt(0).fillna(False)) / d.mq)
    d.loc[d['drop'].notna(), 'log_price'] = np.nan
    return d


BASIS = '''| country, wave | what the price is of | used | not used |
|---|---|---|---|
| Benin, Burkina Faso, Senegal, Guinea-Bissau 2018-19 | one unit of the label; no quantity is asked. Two readings a cluster | labels that state a size: Kg, Litre, `Sac (50 Kg)`, `Bouteille de 50 cl` | heaps, pieces, bowls and other sized containers |
| Nigeria, ten rounds | one unit | Kg and litre; g, cl and ml where the package size was recorded and divided out | cl in 2011Q1 and 2013Q1 (package size not recorded); 2010Q3 kilograms divided by an unvalidated count; mudu, derica, heaps |
| Tanzania 2019-20, 2020-21 | the recorded quantity, from the source file | Kg to 100, Gram from 25, Litre, Millilitre from 50 | grams below 25 (mostly counts), pieces |
| GhanaLSS 1987-88, 1988-89, 2012-13 | the quantity the interviewer weighed, up to three vendors | Kg .05 to 25, Litre to 5 | larger figures (grams, or a decimal slip), pieces |
| GhanaLSS 1991-92, 1998-99 | only price / weight is released; the form's basis is one kilogram, or the .17 kg tin of evaporated milk | Kg; the tin's basis agrees with the level of the two later waves | local spirits (per 720 ml bottle or per litre: not settled), beer and soft drink bottles |
| GhanaLSS 2016-17 | the recorded quantity | Kg .05 to 25, Gram 25 to 25,000, Liter to 5, Milliliter 50 to 5,000 | containers: their quantity is sometimes a weight, sometimes a count |
| EthiopiaRHS 1994-97, 2004 | one kilogram, as released; prices per piece sit in another column | Kg | nothing: rows converted from local units, if any, **cannot be told apart** (in 2009 a third of rows were) |
| EthiopiaRHS 2009 | one kilogram, after a conversion factor | rows recorded in kilograms | rows converted from local units |
'''


def seal(root, here):
    raw, sealed, pub = root / 'sealed' / 'transfer_raw', root / 'sealed', root / 'pm'
    d = pd.concat([pd.read_parquet(raw / f'{c}.parquet') for c in COUNTRIES], ignore_index=True)
    d['source'], d['District'], d['Month'] = 'community', '', pd.array([pd.NA] * len(d), dtype='string')
    # two areas of GhanaLSS 2016-17 also hold the rows of an area in another region
    d.loc[d.country.eq('GhanaLSS') & d.t.eq('2016-17') & d.v.isin(['70002', '70909']), 'Region'] = pd.NA
    d['repeat'] = one_market(d)
    d = K.foods(K.screen(basis(d)), pub, 'transfer', COUNTRIES)
    flag, bad = unsettled(d)
    d['unsettled'] = flag & d['drop'].isna()
    d.loc[d.unsettled, 'drop'] = 'unit not established for this food'
    d['place'] = d.Region
    d.to_parquet(sealed / 'transfer_readings.parquet')
    ok = d['drop'].isna() & d.food.notna() & d.place.notna() & ~d.repeat
    t = d[ok].groupby(K.KEY + ['place'])[['log_price', 'mq', 'v', 'Month', 'Rural', 'screened']].apply(K.cells).reset_index()
    t = t[t.n.gt(0)]
    assert not t.duplicated(K.KEY).any()
    t['thin'], t['hidden'] = t.n.lt(K.THIN), True
    t.to_parquet(sealed / 'transfer_truth.parquet', index=False)
    s = d[ok & ~d.screened & d.Rural.notna()].groupby(K.KEY + ['Rural']).log_price.agg(['median', 'size']).reset_index()
    s.rename(columns={'median': 'log_price', 'size': 'n'}).assign(hidden=True).to_parquet(sealed / 'transfer_truth_sub.parquet', index=False)
    t[K.KEY].sort_values(K.KEY).to_parquet(pub / 'transfer_targets.parquet', index=False)

    m = d[d.food.notna() & d['drop'].ne('no price').fillna(True)]
    a = m.groupby(['country', 't']).agg(readings=('food', 'size'), metric_pct=('drop', lambda x: round(100 * (x.isna() | x.eq('unit not established for this food')).mean(), 1)),
                                        screened=('screened', 'sum'), repeats=('repeat', lambda x: int((x & m['drop'][x.index].isna()).sum())),
                                        unsettled=('unsettled', 'sum'), no_region=('place', lambda x: int(x.isna().sum())))
    b = t.groupby(['country', 't']).agg(foods=('food', 'nunique'), regions=('Region', 'nunique'), cells=('n', 'size'), thin=('thin', 'sum'))
    b['scored'] = b.cells - b.thin
    b['one_cluster'] = t[~t.thin & t.n_clusters.eq(1)].groupby(['country', 't']).size().reindex(b.index).fillna(0).astype(int)
    r = a.join(b).reset_index()
    for x in ('foods', 'regions', 'cells', 'thin', 'scored', 'one_cluster'):
        r[x] = r[x].fillna(0).astype(int)
    table = ['| ' + ' | '.join(r.columns) + ' |', '|' + '---|' * r.shape[1]] + ['| ' + ' | '.join(map(str, x)) + ' |' for x in r.values]
    left = '\n'.join(f'- {c} {t}: ' + '; '.join(f for x, y, f in bad if (x, y) == (c, t)) for c, t in sorted({x[:2] for x in bad}))
    files = [('sealed', 'transfer_truth.parquet'), ('sealed', 'transfer_truth_sub.parquet'), ('pm', 'transfer_targets.parquet'),
             ('pm', 'food_map_transfer.csv'), ('pm', 'foods_transfer.csv')]
    gen = ('<!-- transfer generated -->\n\n### Basis\n\n' + BASIS + '\n### Counts\n\n' + '\n'.join(table) + f'\n\nCells {int(b.cells.sum())}, scored {int(b.scored.sum())}.\n\n### Foods left out of a wave (unit not established)\n\n' + left + '\n\n### sha256\n\n'
           + '\n'.join(f'- `{q}/{f}` `{K.sha(root / q / f)}`' for q, f in files) + '\n')
    text = (here / 'HOLDOUT.md').read_text()
    text, _, mine = text.partition(MARK)
    head = mine.split('<!-- transfer generated -->')[0] if mine else '\n\n## Transfer test\n\n'
    (here / 'HOLDOUT.md').write_text(text.rstrip() + '\n\n' + MARK + head + gen)
    print('\n'.join(table))


if __name__ == '__main__':
    a = argparse.ArgumentParser()
    a.add_argument('--root', required=True, type=Path)
    a.add_argument('do', choices=['load', 'seal'])
    a = a.parse_args()
    load(a.root / 'sealed' / 'transfer_raw') if a.do == 'load' else seal(a.root, HERE)
