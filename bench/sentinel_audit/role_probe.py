"""Where does the served-role reading of ruling 2 apply? (issue 1983)

Ruling 2 decodes a tier-A code only where it reaches a table as a number.
The coordinator's operational reading decides by the SERVED column's role:
declared numeric (``data_scheme.yml``, else the canonical ``data_info.yml``)
or a code-preserving read -> decode; categorical or string -> keep.

This probe splits the observed tier-A rows of ``census.py report`` by

* the declared type of every YAML output a variable feeds, and
* the variable's own dictionary: how many of its value labels are NOT
  nonresponse (``only-nonresponse`` / ``1-substantive`` / ``2+-substantive``),
  crossed with the read site and whether the read preserves codes.

Usage::

    python bench/sentinel_audit/role_probe.py CANDIDATES_CSV SITES_JSONL > out

``CANDIDATES_CSV`` is the private ``tierA_candidates.csv`` (it carries label
text); ``SITES_JSONL`` is ``census.py sites`` output.  Prints aggregates and
example rows; writes nothing.
"""
import collections
import json
import sys
from pathlib import Path

import pandas as pd

import lsms_library as ll
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

_SCHEME_KEYS = {'index', 'materialize', 'backend', 'aggregation'}


def _schemes(root):
    out = {}
    for c in ll.countries():
        try:
            out[c] = load_yaml(open(root / c / '_' / 'data_scheme.yml')).get('Data Scheme', {}) or {}
        except Exception:
            out[c] = {}
    return out


def _declared(schemes, canon, country, table, col):
    sch = schemes.get(country, {}).get(table) or {}
    t = sch.get(col) if isinstance(sch, dict) else None
    if isinstance(t, dict):
        t = t.get('type')
    if t is None:
        c = (canon.get(table) or {}).get(col)
        t = c.get('type') if isinstance(c, dict) else None
    return str(t) if not isinstance(t, list) else 'enum'


def main(candidates, sites):
    root = Path(countries_root())
    canon = load_yaml(open(root.parent / 'data_info.yml'))['Columns']
    schemes = _schemes(root)
    pd.set_option('display.width', 250)
    pd.set_option('display.max_colwidth', 70)

    d = pd.read_csv(candidates, dtype=str, keep_default_na=False)
    d['n'] = d.n.astype(int)
    d['vl'] = pd.to_numeric(d.value_labels, errors='coerce')
    d = d[d.country.isin(set(ll.countries())) & (d.proposed != '')]
    nprop = d.groupby(['file', 'variable']).size().rename('nprop')
    d = d.join(nprop, on=['file', 'variable'])
    d['substantive'] = d.vl - d.nprop
    d = d[d.n > 0].copy()
    d['site'] = d.read_site.str.split(':').str[0]
    d['mode'] = d.read_site.str.split(':').str[1].fillna('')
    d['codes'] = d['mode'].str.contains('codes')
    d['kind'] = pd.cut(d.substantive, [-99, 0, 1, 10 ** 6],
                       labels=['only-nonresponse', '1-substantive', '2+-substantive'])

    yaml = collections.defaultdict(set)
    for line in open(sites):
        r = json.loads(line)
        if r['kind'] == 'yaml' and r['variable']:
            yaml[(r['file'], r['variable'])].add((r['feature'], r['output'], r['role']))
    rows = []
    for r in d.itertuples():
        for feat, outp, role in yaml.get((r.file, r.variable), ()):
            t = 'index' if role == 'index' else _declared(schemes, canon, r.country, feat, outp)
            rows.append(dict(country=r.country, file=r.file, variable=r.variable,
                             code=r.code, label=r.label, n=r.n, feature=feat,
                             output=outp, type=t))
    y = pd.DataFrame(rows)
    print('== YAML: observed tier-A rows by declared type of each output fed '
          '(a variable feeding two outputs counts twice)')
    print(y.groupby('type').n.agg(['count', 'sum']).to_string())
    print('\n== YAML: by (feature, output, type)')
    print(y.groupby(['feature', 'output', 'type']).n.agg(['count', 'sum'])
          .sort_values('sum', ascending=False).to_string())
    types = y.groupby(['file', 'variable']).type.agg(lambda s: '+'.join(sorted(set(s))))
    print('\n== YAML: variables feeding more than one type:',
          int(types.str.contains(r'\+').sum()))
    print(types[types.str.contains(r'\+')].value_counts().to_string())

    # Item 1 (coordinator, 2026-12-17): does rule (b) alone -- decode a
    # variable only when every one of its value labels is nonresponse --
    # reproduce the YAML rows whose served type is declared numeric?
    y = y.merge(d[['file', 'variable', 'code', 'substantive', 'vl', 'variable_label']]
                .drop_duplicates(['file', 'variable', 'code']),
                on=['file', 'variable', 'code'], how='left')
    num = y[y.type.isin(['int', 'float'])]
    num = num.assign(b=num.substantive <= 0)
    print('\n== declared-numeric YAML rows: does (b) decode them?')
    print(num.groupby('b').n.agg(['count', 'sum']).to_string())
    print(num[~num.b].groupby(['country', 'feature', 'output', 'variable', 'vl', 'substantive'])
          .agg(rows=('n', 'size'), cells=('n', 'sum'),
               labels=('label', lambda s: sorted(set(s))[:3]))
          .sort_values('cells', ascending=False).to_string())
    print('\n== (b)-decoded variables feeding a NON-numeric YAML output')
    other = y[~y.type.isin(['int', 'float']) & (y.substantive <= 0)]
    print(other.groupby(['country', 'feature', 'output', 'type', 'variable']).n.agg(['count', 'sum']).to_string())

    sc = d[d.site.str.startswith('script')]
    print('\n== scripts: observed tier-A rows by dictionary kind x code-preserving read')
    print(sc.groupby(['site', 'kind', 'codes'], observed=True).n.agg(['count', 'sum']).to_string())
    cols = ['country', 'file', 'variable', 'code', 'label', 'n', 'vl', 'variable_label', 'mode']
    for kind in ('only-nonresponse', '1-substantive', '2+-substantive'):
        v = sc[(sc.site == 'script-variable') & (sc.kind == kind)]
        print(f'\n== script-variable, {kind} ({len(v)} rows, {v.n.sum()} cells)')
        print(v.sort_values('n', ascending=False)[cols].head(40).to_string(index=False))


if __name__ == '__main__':
    main(*sys.argv[1:3])
