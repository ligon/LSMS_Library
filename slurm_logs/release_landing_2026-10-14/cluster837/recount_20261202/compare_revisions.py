"""GH #837 recount (2026-12-02): compare two Tanzania recounts (a revision
before GH #1497 landed and one after) frame by frame, and summarise.

Usage: python compare_revisions.py BASE_LABEL DEV_LABEL SUMMARY.json
Reads $LSMS_REVIEW_OUT/{label}-tanzania.json, -ethiopia.json and the private
pickles; writes a counts-only summary.  Does not import lsms_library.
"""
import json
import os
import sys
from pathlib import Path

import pandas as pd

out = Path(os.environ['LSMS_REVIEW_OUT'])
base, dev, summary_path = sys.argv[1], sys.argv[2], Path(sys.argv[3])
b = json.loads((out / f'{base}-tanzania.json').read_text())
d = json.loads((out / f'{dev}-tanzania.json').read_text())
result = {'base': base, 'dev': dev,
          'tanzania_json_equal_apart_from_label': (
              {k: v for k, v in b.items() if k != 'label'}
              == {k: v for k, v in d.items() if k != 'label'}),
          'frames_identical_including_row_order': {}}
for t in d['rounds']:
    for kind in ('pre', 'served'):
        f1 = pd.read_pickle(out / f'{base}-tz-{t}-{kind}.pkl')
        f2 = pd.read_pickle(out / f'{dev}-tz-{t}-{kind}.pkl')
        try:
            pd.testing.assert_frame_equal(f1, f2)
            same = True
        except AssertionError:
            same = False
        result['frames_identical_including_row_order'][f'{t}/{kind}'] = same

s1 = pd.read_pickle(out / f'{base}-tz-sample.pkl').xs('2019-20', level='t')
s2 = pd.read_pickle(out / f'{dev}-tz-sample.pkl').xs('2019-20', level='t')
cols = ['v', 'Rural', 'strata', 'weight']
common = sorted(set(s1.index) & set(s2.index))
result['sample_2019_20'] = {
    'households': [len(s1), len(s2)],
    'ids_only_in_base': len(set(s1.index) - set(s2.index)),
    'ids_only_in_dev': len(set(s2.index) - set(s1.index)),
    'household_rows_equal_as_multiset': bool(
        s1[cols].astype(str).value_counts().sort_index().equals(
            s2[cols].astype(str).value_counts().sort_index())),
    'same_id_value_changes': {
        col: int((s1.loc[common, col].astype(str) != s2.loc[common, col].astype(str)).sum())
        for col in cols},
}
result['tanzania'] = {t: {k: r[k] for k in (
    'household_rows', 'clusters', 'contested_cells', 'mixed_missing_value',
    'site2_destroyed', 'site2_conflicting_groups', 'pick_changes_on_reverse',
    'rural', 'served_equals_forward_pick', 'i_sorted_within_v')}
    for t, r in d['rounds'].items()}
for k in ('country_cluster_features_rows', 'country_rural_equals_wave_pick',
          'sample', 'detail_2019_20'):
    result['tanzania_' + k] = d[k]
eth = out / f'{dev}-ethiopia.json'
if eth.exists():
    result['ethiopia'] = json.loads(eth.read_text())['waves']
raw = out / 'ethiopia-raw-source.json'
here = Path(__file__).resolve().parent.parent / 'ethiopia-raw-source.json'
if raw.exists():
    result['ethiopia_raw_source_equals_20261014_record'] = (
        json.loads(raw.read_text()) == json.loads(here.read_text()))
summary_path.write_text(json.dumps(result, indent=1, sort_keys=True) + '\n')
print(json.dumps({k: v for k, v in result.items()
                  if k in ('tanzania_json_equal_apart_from_label', 'sample_2019_20',
                           'ethiopia_raw_source_equals_20261014_record')}, indent=1))
print('frames identical:', all(result['frames_identical_including_row_order'].values()))
