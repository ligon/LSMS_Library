"""Feature's period= wave-grain degrade on real data, base vs head (issue 2147).

  feature_check3.py OUT.json TAG
"""
import json, sys, warnings
sys.path.insert(0, '/global/scratch/users/ligon/tmp/laneA-p3')
from validate import canon, summary
import lsms_library as ll

GAP = 'purchase_gap_median'
C = ['Nigeria', 'GhanaSPS', 'EthiopiaRHS', 'Malawi']
out = {'tag': sys.argv[2], 'parity': {}, 'recon': {}, 'errors': {}}
F = ll.Feature('food_expenditures')
with warnings.catch_warnings():
    warnings.simplefilter('ignore')
    base = F(C, period='week')
out['parity']['feat_week'] = {'summary': summary(base), 'attrs': canon(dict(base.attrs))}
out['period_unavailable'] = canon(base.attrs.get('period_unavailable'))
out['countries'] = sorted(set(base.index.get_level_values('country')))
if sys.argv[2] == 'head':
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        gap = F(C, valuation=GAP, period='week')
        unconv = F(C, valuation=GAP)
    fills = [c for c in gap.columns if str(c).startswith('Filled_')]
    rest = gap['Expenditure'] - gap[fills].fillna(0).sum(axis=1)
    ref = base['Expenditure'].reindex(gap.index).fillna(0)
    out['recon'] = {'max_abs': float((rest - ref).abs().max()),
                    'base_rows_missing': int(len(base.index.difference(gap.index))),
                    'fills': {f: float(gap[f].sum()) for f in fills},
                    'entry': {c: (d or {}).get('::food_expenditures::purchase-gap-median')
                              for c, d in (gap.attrs.get('derivations') or {}).items()},
                    'carried': {c: sorted(k for k in (d or {}) if not k.startswith('::'))
                                for c, d in (gap.attrs.get('derivations') or {}).items()}}
    # Each fill must carry its row's period factor: fill_week / fill_unconverted == E_week / E_unconverted.
    u = unconv.reindex(gap.index)
    worst = 0.0
    for f in fills:
        sel = (u[f] > 0) & (u['Expenditure'] > 0)
        if sel.any():
            factor = gap.loc[sel, 'Expenditure'] / u.loc[sel, 'Expenditure']
            d = (gap.loc[sel, f] - u.loc[sel, f] * factor).abs() / gap.loc[sel, f].abs()
            worst = max(worst, float(d.max()))
    out['recon']['max_rel_fill_vs_expenditure_factor'] = worst
json.dump(out, open(sys.argv[1], 'w'), indent=1, default=str)
print(json.dumps({k: out[k] for k in ('recon', 'errors', 'countries')}, indent=1, default=str)[:3000])
print('period_unavailable', json.dumps(out['period_unavailable'], default=str)[:1500])
