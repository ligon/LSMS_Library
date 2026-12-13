"""GH #837 recount (2026-12-02), Ethiopia: the household frame that reaches the
Site-2 projection of ``cluster_features`` per wave -- GPS and administrative
conflicts, Site-2 loss, served GPS, the pick under forward versus REVERSED
input order, and which conflicts sit in households beyond the household cover
(GH #1120's agriculture-cover-only additions).  The independent raw
cover/geovariable replay is ``../raw_source.py``.

Usage: python recount_ethiopia.py LABEL
Requires PYTHONPATH = the checkout under test, a private empty LSMS_DATA_DIR
and LSMS_REVIEW_OUT = private scratch.  Writes aggregate counts only.
"""
import json
import os
import sys
import warnings
from pathlib import Path

import lsms_library as ll
from lsms_library import country as cmod
from lsms_library.local_tools import get_dataframe

root = Path(os.environ['PYTHONPATH'])
assert Path(ll.__file__).resolve().is_relative_to(root.resolve()), ll.__file__
label, out = sys.argv[1], Path(os.environ['LSMS_REVIEW_OUT'])
out.mkdir(parents=True, exist_ok=True)
COVERS = {'2011-12': ('sect_cover_hh_w1.dta', 'household_id', 'ea_id'),
          '2013-14': ('sect_cover_hh_w2.dta', 'household_id2', 'ea_id2'),
          '2015-16': ('sect_cover_hh_w3.dta', 'household_id2', 'ea_id2'),
          '2018-19': ('sect_cover_hh_w4.dta', 'household_id', 'ea_id'),
          '2021-22': ('sect_cover_hh_w5.dta', 'household_id', 'ea_id')}


def gps_counts(flat):
    g = flat.groupby('v', observed=True)
    distinct = (g['Latitude'].nunique(dropna=True) > 1) | (g['Longitude'].nunique(dropna=True) > 1)
    n = g['Latitude'].count()
    mixed = (n > 0) & (n < g.size())
    return set(distinct[distinct].index), set(mixed[mixed].index)


c = ll.Country('Ethiopia')
records = {'label': label, 'waves': {}}
for wave in c.waves:
    print('BUILD', label, wave, flush=True)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        pre = c[wave].grab_data('cluster_features')
        served = c[wave].cluster_features()
    lvl = [k for k in pre.index.names if k != 'i']
    flat = pre.reset_index()
    flat['i'] = flat['i'].astype(str).str.strip()
    flat['v'] = flat['v'].astype(str).str.strip()
    g = flat.groupby('v', observed=True)
    distinct, mixed = gps_counts(flat)
    audit = cmod._audit_index_collapse(pre.droplevel('i'), lvl)
    fwd = cmod.most_complete_row(pre, lvl)
    rev = cmod.most_complete_row(pre.iloc[::-1], lvl)
    moved = ((fwd['Latitude'].astype(object) != rev['Latitude'].astype(object))
             | (fwd['Longitude'].astype(object) != rev['Longitude'].astype(object)))
    moved = moved & fwd['Latitude'].notna() & rev['Latitude'].notna()
    moved_v = {str(k[lvl.index('v')]) for k in moved[moved].index}

    cf, hh, ea = COVERS[wave]
    cover = get_dataframe(root / 'lsms_library/countries/Ethiopia' / wave / 'Data' / cf,
                          convert_categoricals=False)
    cover_ids = set(cover[hh].astype(str).str.strip())
    cover_eas = set(cover[ea].astype(str).str.strip())
    added = flat[~flat['i'].isin(cover_ids)]
    c_distinct, c_mixed = gps_counts(flat[flat['i'].isin(cover_ids)])
    records['waves'][wave] = {
        'household_rows': int(len(pre)), 'clusters': int(g.ngroups),
        'admin_conflicts': {k: int((g[k].nunique(dropna=True) > 1).sum())
                            for k in ('Region', 'District', 'Rural')},
        'gps_distinct_conflicts': len(distinct), 'gps_mixed_missing': len(mixed),
        'site2_destroyed': int(audit['destroyed']) if audit else 0,
        'site2_conflicting_groups': int(audit['conflicting_groups']) if audit else 0,
        'served_rows': int(len(served)),
        'served_gps_nonnull': int(served['Latitude'].notna().sum()),
        'served_equals_forward_pick': bool(
            served.index.equals(fwd.index)
            and ((served['Latitude'].astype(object) == fwd['Latitude'].astype(object))
                 | (served['Latitude'].isna() & fwd['Latitude'].isna())).all()),
        'gps_pick_changes_on_reverse': len(moved_v & distinct),
        'i_sorted_within_v': bool(g['i'].apply(lambda s: s.is_monotonic_increasing).all()),
        'added_households': int(len(added)),
        'added_households_in_new_eas': int((~added['v'].isin(cover_eas)).sum()),
        'new_eas': int(added.loc[~added['v'].isin(cover_eas), 'v'].nunique()),
        'cover_only_gps_distinct': len(c_distinct), 'cover_only_gps_mixed': len(c_mixed),
        'eas_added_to_distinct': sorted(distinct - c_distinct),
        'eas_added_to_mixed': sorted(mixed - c_mixed),
    }
    print('DONE', wave, records['waves'][wave], flush=True)
(out / f'{label}-ethiopia.json').write_text(json.dumps(records, indent=1, default=str))
print('WROTE', out / f'{label}-ethiopia.json', flush=True)
