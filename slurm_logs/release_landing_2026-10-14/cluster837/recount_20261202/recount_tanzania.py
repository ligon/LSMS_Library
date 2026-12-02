"""GH #837 recount (2026-12-02), Tanzania: the household frame that reaches the
Site-2 projection of ``cluster_features``, its contested cells and loss, and
the observed-row pick under forward versus REVERSED input order; plus
household-grain ``sample().Rural`` and the 2019-20 mixed-Rural detail.

Usage: python recount_tanzania.py LABEL
Requires PYTHONPATH = the checkout under test, a private empty LSMS_DATA_DIR
and LSMS_REVIEW_OUT = private scratch.  Writes aggregate counts to
$LSMS_REVIEW_OUT/LABEL-tanzania.json and household frames as private pickles
next to it (never commit those).
"""
import json
import os
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

import lsms_library as ll
from lsms_library import country as cmod
from lsms_library.local_tools import format_id, get_dataframe

root = Path(os.environ['PYTHONPATH'])
assert Path(ll.__file__).resolve().is_relative_to(root.resolve()), ll.__file__
label, out = sys.argv[1], Path(os.environ['LSMS_REVIEW_OUT'])
out.mkdir(parents=True, exist_ok=True)
COLS = ['Region', 'District', 'Rural']


def differs(a, b):
    """NA-aware elementwise inequality of two aligned Series."""
    one_na = a.isna() ^ b.isna()
    diff = (a.astype(object) != b.astype(object)) & a.notna() & b.notna()
    return one_na | diff


def per_round(pre, t):
    sub = pre[pre.index.get_level_values('t') == t]
    flat = sub.reset_index()
    g = flat.groupby(['t', 'v'], observed=True, dropna=False)
    rec = {'household_rows': int(len(sub)), 'clusters': int(g.ngroups)}
    rec['contested_cells'] = {c: int((g[c].nunique(dropna=True) > 1).sum()) for c in COLS}
    rec['mixed_missing_value'] = {
        c: int(((g[c].count() > 0) & (g[c].count() < g.size())).sum()) for c in COLS}
    audit = cmod._audit_index_collapse(sub.droplevel('i'), ['t', 'v'])
    rec['site2_destroyed'] = int(audit['destroyed']) if audit else 0
    rec['site2_conflicting_groups'] = int(audit['conflicting_groups']) if audit else 0

    fwd = cmod.most_complete_row(sub, ['t', 'v'])
    rev = cmod.most_complete_row(sub.iloc[::-1], ['t', 'v'])
    assert fwd.index.equals(rev.index)
    rec['pick_changes_on_reverse'] = {}
    for c in COLS:
        nun = g[c].nunique(dropna=True)
        rec['pick_changes_on_reverse'][c] = int(
            differs(fwd[c], rev[c]).reindex(nun[nun > 1].index).sum())
    rec['i_sorted_within_v'] = bool(
        flat.groupby('v', sort=False)['i'].apply(lambda s: s.is_monotonic_increasing).all())

    nun = g['Rural'].nunique(dropna=True)
    counts = (flat.dropna(subset=['Rural'])
              .groupby(['t', 'v', 'Rural'], observed=True).size())
    tally = {'served_majority': 0, 'served_minority': 0, 'ties': 0}
    shares, mixed = [], []
    for k in nun[nun > 1].index:
        cnt = counts.loc[k]
        top = cnt.max()
        shares.append(float(top / cnt.sum()))
        if int((cnt == top).sum()) > 1:
            tally['ties'] += 1
        elif cnt.get(fwd.loc[k, 'Rural'], 0) == top:
            tally['served_majority'] += 1
        else:
            tally['served_minority'] += 1
        mixed.append(str(k[1]))
    rec['rural'] = dict(tally, median_modal_share=(
        round(float(np.median(shares)), 4) if shares else None))
    return rec, fwd, mixed


c = ll.Country('Tanzania')
records = {'label': label, 'rounds': {}}
seen = set()
mixed_2019 = []
for wave in c.waves:
    if wave in seen:
        continue
    w = c[wave]
    print('BUILD', label, wave, flush=True)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        pre = w.grab_data('cluster_features')
        served = w.cluster_features()
    pre.to_pickle(out / f'{label}-tz-{wave}-pre.pkl')
    served.to_pickle(out / f'{label}-tz-{wave}-served.pkl')
    assert 'i' in pre.index.names, pre.index.names
    for t in sorted(pre.index.get_level_values('t').unique()):
        seen.add(t)
        rec, fwd, mixed = per_round(pre, t)
        srv = served[served.index.get_level_values('t') == t]
        rec['served_rows'] = int(len(srv))
        rec['served_equals_forward_pick'] = bool(
            srv.index.equals(fwd.index)
            and not any(differs(srv[col], fwd[col]).any() for col in COLS))
        records['rounds'][t] = rec
        if t == '2019-20':
            mixed_2019 = mixed
            pre_2019 = pre
        print('DONE', t, rec, flush=True)

# Country-level cluster_features serves the wave-level pick.
with warnings.catch_warnings():
    warnings.simplefilter('ignore')
    cf = c.cluster_features()
records['country_cluster_features_rows'] = int(len(cf))
records['country_rural_equals_wave_pick'] = {}
for t in records['rounds']:
    w = pd.read_pickle(out / f'{label}-tz-{t}-served.pkl')
    w = w[w.index.get_level_values('t') == t]['Rural'].astype(str).sort_index()
    ct = cf[cf.index.get_level_values('t') == t]['Rural'].astype(str).sort_index()
    records['country_rural_equals_wave_pick'][t] = bool(ct.index.equals(w.index) and (ct == w).all())

# Household-grain sample().Rural.
with warnings.catch_warnings():
    warnings.simplefilter('ignore')
    samp = c.sample()
samp.to_pickle(out / f'{label}-tz-sample.pkl')
records['sample'] = {}
for t, sub in samp.reset_index().groupby('t', observed=True):
    g = sub.groupby('v', observed=True, dropna=False)
    records['sample'][str(t)] = {
        'households': int(len(sub)), 'clusters': int(g.ngroups),
        'mixed_rural_clusters': int((g['Rural'].nunique(dropna=True) > 1).sum())}

# 2019-20: residency tier and sdd_cluster tokens of the mixed-Rural clusters.
sys.path.insert(0, str(root / 'lsms_library/countries/Tanzania/_'))
import tanzania  # noqa: E402
raw = get_dataframe(root / 'lsms_library/countries/Tanzania/2019-20/Data/HH_SEC_A.dta')
raw = raw[['sdd_hhid', 'clusterid', 'sdd_cluster', 't0_region', 'hh_tracking_status']].copy()
raw['v'] = raw['clusterid'].map(format_id)
raw['i'] = raw['sdd_hhid'].astype(str)
raw = raw[raw['sdd_cluster'].map(
    lambda x: not (pd.isna(x) or str(x).strip() in ('', 'nan', '<NA>')))].copy()
resident = (raw['hh_tracking_status'].astype(str).str.upper().str.strip()
            == 'HOUSEHOLD FOUND - ORIGINAL LOCATION')
geo = raw['v'].map(lambda x: tanzania.cluster_region(x, 'sdd'))
raw['tier1'] = resident & (tanzania._norm_series(geo)
                           == tanzania._norm_series(raw['t0_region'])).fillna(False)
kept = set(pre_2019.reset_index()['i'].astype(str))
tiers, tokens, fallback = {}, 0, []
for v in mixed_2019:
    allf = raw[raw['v'] == v]
    k = allf[allf['i'].isin(kept)]
    tier = ('resident' if k['tier1'].all() else
            'fallback' if not allf['tier1'].any() else 'other')
    tiers[tier] = tiers.get(tier, 0) + 1
    tokens += int(k['sdd_cluster'].astype(str).str.strip().nunique() == 1)
    if tier != 'resident':
        fallback.append({'v': v, 'households': int(len(k)),
                         'status': k['hh_tracking_status'].astype(str).value_counts().to_dict()})
records['detail_2019_20'] = {'mixed_rural': len(mixed_2019), 'by_tier': tiers,
                             'one_sdd_cluster_token': tokens, 'non_resident': fallback}
(out / f'{label}-tanzania.json').write_text(json.dumps(records, indent=1, default=str))
print('WROTE', out / f'{label}-tanzania.json', flush=True)
