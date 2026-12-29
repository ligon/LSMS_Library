"""Cold frames of the base and of the repair, call by call: is the only difference the approved change of ids?

    python compare_builds.py DIR [CALL...]      DIR holds base/ and head/, one pickle per call (index kept)

Rename the base ids by results/changed_ids_final_approved.csv, round by round, and compare every row and value.
Report even the last-bit differences in nutrition caused by a change of food order. The order follows first appearance
in sorted household ids. See the ledger for the control using a common food order on both sides.
Also: no served id is one the crosswalk of its round renames (a table that skipped the rename), in either frame.
"""
import glob, json, os, subprocess, sys
import numpy as np, pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
UG = os.path.join(HERE, '../../../lsms_library/countries/Uganda/_/')
D, only = sys.argv[1], sys.argv[2:]
C = pd.read_csv(f'{HERE}/results/changed_ids_final_approved.csv', dtype=str, keep_default_na=False)
MOVE = {w: dict(zip(g.old_served_id, g.new_served_id)) for w, g in C.groupby('round')}
IDS = {'head': json.load(open(UG + 'updated_ids.json')),
       'base': json.loads(subprocess.check_output(['git', 'show', '726350aa9:lsms_library/countries/Uganda/_/updated_ids.json'], cwd=HERE))}


def text(d):
    """Every column comparable: text for labels, float for numbers."""
    d = d.reset_index()
    d = d.drop(columns=[c for c in d.columns if c in ('level_0', 'index')])
    for c in d.columns:
        if pd.api.types.is_bool_dtype(d[c]) or not pd.api.types.is_numeric_dtype(d[c]):
            d[c] = d[c].astype('string').astype(object).where(d[c].notna(), '<NA>')
        else:
            d[c] = d[c].astype('Float64').to_numpy(dtype=float, na_value=np.nan)
    return d


num = pd.api.types.is_numeric_dtype


def compare(b, h):
    b, h = text(b), text(h)
    if set(b) != set(h): return f'COLUMNS differ {set(b) ^ set(h)}', None
    moved = 0
    if 'i' in b and 't' in b:
        new = [MOVE.get(t, {}).get(i, i) for t, i in zip(b['t'], b['i'])]
        moved = b.assign(n=new, o=b['i']).loc[lambda x: x.n != x.o].groupby('t').agg(households=('o', 'nunique'), rows=('o', 'size'))
        b['i'] = new
    order = [c for c in b if not num(b[c])] + [c for c in b if num(b[c])]
    b, h = (x[order].sort_values(order, kind='stable').reset_index(drop=True) for x in (b, h))
    if len(b) != len(h): return f'ROWS {len(b)} -> {len(h)}', moved
    bad = {}
    max_abs = 0.0
    for c in order:
        if num(b[c]):
            left, right = b[c].to_numpy(), h[c].to_numpy()
            ne = (left != right) & ~(np.isnan(left) & np.isnan(right))
            if ne.any():
                max_abs = max(max_abs, float(np.max(np.abs(left[ne] - right[ne]))))
        else:
            ne = (b[c] != h[c]).to_numpy()
        if ne.any():
            bad[c] = int(ne.sum())
    if bad:
        return f'VALUES differ in {sum(bad.values())} cells {bad}, largest absolute numeric difference {max_abs}', moved
    return 'equal', moved


if __name__ == '__main__':
    for f in sorted(glob.glob(f'{D}/head/*.pkl')):
        call = os.path.basename(f)[:-4]
        if (only and call not in only) or not os.path.exists(f'{D}/base/{call}.pkl'): continue
        b, h = pd.read_pickle(f'{D}/base/{call}.pkl'), pd.read_pickle(f)
        verdict, moved = compare(b, h)
        skipped = {}
        for arm, x in (('base', b), ('head', h)):
            if 'i' in x.index.names and 't' in x.index.names:
                u = x.reset_index()[['t', 'i']].drop_duplicates()
                skipped[arm] = sum(IDS[arm].get(t, {}).get(i, i) != i for t, i in zip(u['t'], u['i']))
        m = '' if not isinstance(moved, pd.DataFrame) else ' '.join(f'{w}:{r.households}/{r.rows}' for w, r in moved.iterrows())
        print(f'{call:42} {len(h):8} rows  {verdict}  | renamed households/rows {m} | ids not renamed {skipped}', flush=True)
