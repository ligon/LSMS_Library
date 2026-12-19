"""Simulate a tier-A decode, before any is written, and see what it serves.

Issue 1983, phase 2.  The coordinator's questions 1 and 3 ask whether a
decode moves what the library SERVES (``household_roster.Age`` and the
declared-numeric YAML outputs that rule (b) misses).  No decode exists yet,
so this module imitates one outside the library:

* ``sets``  builds the decode sets from the private census outputs:
  ``b.json`` (rule (b): a variable whose every value label is nonresponse)
  and ``r.json`` (``b`` plus every variable that feeds a YAML output declared
  int/float -- the "two rules" alternative).  They carry label text, so they
  stay under the private output directory.  Stata missing tags (``.a``-``.z``)
  are left out: they are already NaN in every read.
* ``install`` wraps ``lsms_library.local_tools.get_dataframe`` so that, for a
  file in the set, a cell holding one of the variable's tier-A codes (a
  code-preserving read) or its label text (a label read) is returned NA.
  ``sim/sitecustomize.py`` installs it in every Python process, ``make``
  children included, when ``SUE_DECODE_SET`` names a set.  Each decode is
  appended to ``$SUE_DECODE_LOG/<pid>.jsonl``.
* ``build`` builds tables for one country through the Country API and writes
  each served frame to parquet.
* ``compare`` compares an arm's frames with the base arm's, column by column
  and wave by wave, NA-aware.

This is a measurement harness, not the decode.  It matches by (file,
variable) after the read, where the library will decode before label
conversion; a label shared by a nonresponse code and a substantive code in
one variable would be conflated here (none is known).
"""
from __future__ import annotations

import argparse
import collections
import functools
import json
import os
import sys
import time
from pathlib import Path

_SETS = {}


def _load_set(path):
    if path not in _SETS:
        raw = json.load(open(path))
        _SETS[path] = {f: {v: (set(spec['codes']), set(spec['labels']))
                           for v, spec in vs.items()} for f, vs in raw.items()}
    return _SETS[path]


def _relpath(fn):
    from lsms_library.paths import countries_root
    root = os.path.normpath(str(countries_root()))
    full = os.path.normpath(os.path.join(os.getcwd(), os.fspath(fn)))
    if not full.startswith(root + os.sep):
        return None
    return full[len(root) + 1:]


def _decode(df, spec, rel, log):
    import pandas as pd
    lower = {str(c).casefold(): c for c in df.columns}
    for variable, (codes, labels) in spec.items():
        col = variable if variable in df.columns else lower.get(variable.casefold())
        if col is None:
            continue
        s = df[col]
        hit = pd.Series(False, index=s.index)
        if labels:
            text = s.astype('string').str.strip()
            hit |= text.isin({lab.strip() for lab in labels}).fillna(False).astype(bool)
        if codes:
            num = pd.to_numeric(s.astype('object').where(~hit), errors='coerce')
            hit |= num.isin(codes).fillna(False).astype(bool)
        n = int(hit.sum())
        if n:
            if isinstance(s.dtype, pd.CategoricalDtype):
                df[col] = s.where(~hit)
            else:
                df[col] = s.astype('object').where(~hit, pd.NA) if s.dtype == object else s.mask(hit)
            log.append(dict(file=rel, variable=variable, column=str(col), cells=n))
    return df


def install(module):
    """Wrap ``module.get_dataframe`` (``module`` is ``lsms_library.local_tools``)."""
    path = os.environ.get('SUE_DECODE_SET')
    if not path or getattr(module.get_dataframe, '_sue_decode', False):
        return
    original = module.get_dataframe
    logdir = os.environ.get('SUE_DECODE_LOG')

    @functools.wraps(original)
    def get_dataframe(fn, *args, **kwargs):
        df = original(fn, *args, **kwargs)
        try:
            rel = _relpath(fn)
            spec = _load_set(path).get(rel) if rel else None
            if spec is not None and hasattr(df, 'columns'):
                log = []
                df = _decode(df.copy(), spec, rel, log)
                if log and logdir:
                    with open(Path(logdir) / f'{os.getpid()}.jsonl', 'a') as fh:
                        for rec in log:
                            fh.write(json.dumps(dict(rec, cwd=os.getcwd())) + '\n')
        except Exception as error:  # a harness must not change the build's failure modes
            print(f'decode_sim: {fn}: {type(error).__name__}: {error}', file=sys.stderr)
        return df

    get_dataframe._sue_decode = True
    module.get_dataframe = get_dataframe


def sets(candidates, sites, out_dir):
    import pandas as pd
    import lsms_library as ll
    sys.path.insert(0, str(Path(__file__).parent))
    from role_probe import _declared, _schemes
    from lsms_library.paths import countries_root
    from lsms_library.yaml_utils import load_yaml
    root = Path(countries_root())
    canon = load_yaml(open(root.parent / 'data_info.yml'))['Columns']
    schemes = _schemes(root)
    d = pd.read_csv(candidates, dtype=str, keep_default_na=False)
    d['vl'] = pd.to_numeric(d.value_labels, errors='coerce')
    d = d[d.country.isin(set(ll.countries())) & (d.proposed != '')]
    d = d.join(d.groupby(['file', 'variable']).size().rename('nprop'), on=['file', 'variable'])
    d['substantive'] = d.vl - d.nprop
    numeric_vars = set()
    tasks = collections.defaultdict(set)
    for line in open(sites):
        r = json.loads(line)
        if r['kind'] != 'yaml' or not r['variable'] or r['role'] == 'index':
            continue
        t = _declared(schemes, canon, r['file'].split('/')[0], r['feature'], r['output'])
        if t in ('int', 'float'):
            numeric_vars.add((r['file'], r['variable']))
    keyed = set(zip(d.file, d.variable))
    numeric_vars &= keyed

    def as_set(mask):
        out = collections.defaultdict(dict)
        for r in d[mask].itertuples():
            code = r.code
            try:
                value = float(code)
            except ValueError:
                continue  # a Stata tag (.a-.z): format-defined, already NaN
            spec = out[r.file].setdefault(r.variable, dict(codes=[], labels=[]))
            spec['codes'].append(value)
            spec['labels'].append(r.label)
        return {f: dict(v) for f, v in out.items()}

    b_mask = d.substantive <= 0
    r_mask = b_mask | pd.Series([k in numeric_vars for k in zip(d.file, d.variable)], index=d.index)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    os.umask(0o077)
    for name, mask in (('b', b_mask), ('r', r_mask)):
        s = as_set(mask)
        json.dump(s, open(out_dir / f'{name}.json', 'w'))
        print(name, 'files', len(s), 'variables', sum(len(v) for v in s.values()))
    # (country, table) pairs whose YAML reads a variable in r, plus every roster
    for line in open(sites):
        r = json.loads(line)
        if r['kind'] == 'yaml' and (r['file'], r['variable']) in set(zip(d[r_mask].file, d[r_mask].variable)):
            tasks[r['file'].split('/')[0]].add(r['feature'])
    for c in ll.countries():
        try:
            if 'household_roster' in (ll.Country(c).data_scheme or []):
                tasks[c].add('household_roster')
        except Exception:
            pass
    with open(out_dir / 'tasks.txt', 'w') as fh:
        for c in sorted(tasks):
            fh.write(f"{c}\t{','.join(sorted(tasks[c]))}\n")
    print('tasks', len(tasks), sum(len(v) for v in tasks.values()))


def build(country, tables, out_dir):
    import warnings
    import lsms_library as ll
    out = Path(out_dir) / country
    out.mkdir(parents=True, exist_ok=True)
    c = ll.Country(country)
    status = {}
    for table in tables:
        t0 = time.time()
        try:
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                df = getattr(c, table)()
            df = df.copy()
            df.attrs = {}
            for col in df.columns:
                if df[col].dtype == object:
                    df[col] = df[col].astype('string')
            df.to_parquet(out / f'{table}.parquet')
            status[table] = dict(rows=len(df), seconds=round(time.time() - t0, 1))
        except Exception as error:
            status[table] = dict(error=f'{type(error).__name__}: {str(error)[:300]}',
                                 seconds=round(time.time() - t0, 1))
    json.dump(status, open(out / 'status.json', 'w'), indent=1)
    print(country, status)


def compare(base_dir, arm_dir, out):
    import pandas as pd
    rows = []
    for status in sorted(Path(arm_dir).glob('*/status.json')):
        country = status.parent.name
        for pq in sorted(status.parent.glob('*.parquet')):
            table = pq.stem
            bpq = Path(base_dir) / country / pq.name
            if not bpq.exists():
                rows.append(dict(country=country, table=table, note='no base frame'))
                continue
            a, b = pd.read_parquet(pq), pd.read_parquet(bpq)
            if not a.index.is_unique or not b.index.is_unique:
                a = a.reset_index()
                b = b.reset_index()
            common = a.index.intersection(b.index)
            entry = dict(country=country, table=table, base_rows=len(b), arm_rows=len(a),
                         only_base=len(b.index.difference(a.index)),
                         only_arm=len(a.index.difference(b.index)))
            waves = b.loc[common].index.get_level_values('t') if 't' in (b.index.names or []) else None
            for col in sorted(set(a.columns) & set(b.columns)):
                x, y = a.loc[common, col], b.loc[common, col]
                differ = ~((x == y).fillna(False).astype(bool) | (x.isna() & y.isna()))
                n = int(differ.sum())
                if n:
                    by_wave = (pd.Series(differ.values, index=waves).groupby(level=0).sum()
                               .loc[lambda s: s > 0].astype(int).to_dict() if waves is not None else {})
                    became_na = int((differ & x.isna() & y.notna()).sum())
                    rows.append(dict(entry, column=col, cells_changed=n, became_na=became_na,
                                     by_wave=by_wave))
            if not any(r.get('table') == table and r.get('country') == country and 'column' in r for r in rows):
                rows.append(dict(entry, column=None, cells_changed=0))
    json.dump(rows, open(out, 'w'), indent=1, default=str)
    for r in rows:
        if r.get('cells_changed') or r.get('only_base') or r.get('only_arm') or r.get('note'):
            print(r)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest='cmd', required=True)
    s = sub.add_parser('sets')
    s.add_argument('candidates')
    s.add_argument('sites')
    s.add_argument('out_dir')
    s = sub.add_parser('build')
    s.add_argument('country')
    s.add_argument('tables')
    s.add_argument('out_dir')
    s = sub.add_parser('compare')
    s.add_argument('base_dir')
    s.add_argument('arm_dir')
    s.add_argument('out')
    a = p.parse_args()
    if a.cmd == 'sets':
        sets(a.candidates, a.sites, a.out_dir)
    elif a.cmd == 'build':
        build(a.country, a.tables.split(','), a.out_dir)
    else:
        compare(a.base_dir, a.arm_dir, a.out)


if __name__ == '__main__':
    main()
