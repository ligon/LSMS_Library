"""Counts behind the #1983 phase-1 report, from a completed (merged) scan.

    python -m bench.sentinel_audit.census sites    --out SITES.jsonl
    python -m bench.sentinel_audit.census metadata --scan DIR --out META.jsonl
    python -m bench.sentinel_audit.census report   --scan DIR --sites SITES.jsonl \
        --meta META.jsonl --out OUT_DIR
    python -m bench.sentinel_audit.census mappings --out MAPPINGS.json

``sites`` reads only configuration: every YAML declaration (file, variable,
whether labels are converted) and every literal source reference in a
country or wave script. ``metadata`` reopens only the Stata and SPSS files
that carry a labelled candidate, from the local L1, for variable labels and
the size of each value-label set. ``report`` writes aggregate JSON (safe to
share) and a private CSV of label text (keep with the detailed results).
Nothing here reads a response or changes a source.
"""
from __future__ import annotations

import argparse
import ast
from collections import Counter, defaultdict
import csv
import json
import math
import os
from pathlib import Path
import re

from .signals import _HINTS, _TERMS, _hint

# --------------------------------------------------------------------------
# Token classes (task 3)


def _tokens(signal):
    """Candidate spellings in one code signal, without prefixes."""
    name = signal.removeprefix('code:')
    promoted = name.startswith('float32:')
    return name.removeprefix('float32:').split('|'), promoted


def token_class(token):
    """Series of one candidate spelling: 9rep, 98, 97, 8rep, 7rep, small-neg."""
    digits = token.lstrip('-').replace('.', '')
    if re.fullmatch(r'[1-9]', digits) and token.startswith('-') and '.' not in token:
        return 'small-negative'
    if re.fullmatch(r'9+', digits):
        return '9-repdigit'
    if re.fullmatch(r'9+8', digits):
        return '9+8'
    if re.fullmatch(r'9+7', digits):
        return '9+7'
    if re.fullmatch(r'8+', digits):
        return '8-repdigit'
    if re.fullmatch(r'7+', digits):
        return '7-repdigit'
    return 'other'


def signal_classes(signal, aliases):
    """The classes a code signal counts in. A shared value has its own class."""
    tokens, promoted = _tokens(signal)
    if len(tokens) > 1 or signal in aliases:
        return {'shared-single-precision'}
    token = tokens[0]
    classes = {token_class(token)}
    if '.' in token:
        classes.add('decimal')
    if token.startswith('-') and classes != {'small-negative'}:
        classes.add('negative')
    if promoted:
        classes.add('float32-promoted')
    width = len(token.lstrip('-').replace('.', ''))
    classes.add(f'width:{min(width, 6)}{"+" if width >= 6 else ""}')
    return classes


# --------------------------------------------------------------------------
# Read sites (configuration only)


def _call_name(func):
    if isinstance(func, ast.Attribute):
        return func.attr
    if isinstance(func, ast.Name):
        return func.id
    return None


_READERS = {'get_dataframe', 'from_dta', 'read_stata', 'read_dta', 'read_sav', 'read_spss',
            'read_file', 'df_data_grabber'}


def _script_sites(path, root):
    """Literal source reads in one script: file, reader, label conversion."""
    from lsms_library.local_tools import _DATA_SUFFIXES
    try:
        tree = ast.parse(path.read_text(encoding='utf-8'))
    except (UnicodeDecodeError, SyntaxError):
        return [], set()
    calls, literals, refs = {}, set(), set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            value = node.value
            if value.lower().endswith(_DATA_SUFFIXES):
                refs.add(value)
            elif re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,40}', value):
                literals.add(value.casefold())
        if isinstance(node, ast.Call) and _call_name(node.func) in _READERS and node.args:
            first = node.args[0]
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                convert = 'labels'
                for kw in node.keywords:
                    if kw.arg == 'convert_categoricals':
                        if isinstance(kw.value, ast.Constant):
                            convert = 'labels' if kw.value.value else 'codes'
                        else:
                            convert = 'unknown'
                if _call_name(node.func) in {'read_dta', 'read_sav'}:
                    convert = 'codes'  # pyreadstat default: no value formats
                calls.setdefault(first.value, set()).add(convert)
    rows = []
    for ref in sorted(refs | set(calls)):
        target = Path(os.path.normpath(path.parent / ref))
        try:
            rel = target.relative_to(root).as_posix()
        except ValueError:
            continue
        rows.append(dict(kind='script', file=rel, script=path.relative_to(root).as_posix(),
                         convert=sorted(calls.get(ref, {'unknown'}))))
    return rows, literals


def sites(out):
    import lsms_library as ll
    from lsms_library.local_tools import _collect_file_paths_from_block
    from lsms_library.paths import countries_root
    from lsms_library.source_access import _provider_columns, _providers

    root = Path(os.path.abspath(countries_root()))
    with out.open('x') as stream:
        for name in sorted(ll.countries()):
            try:
                country = ll.Country(name)
                folders = country.wave_folder_map
                waves = list(country.waves)
            except Exception as error:  # report, do not stop the census
                stream.write(json.dumps(dict(kind='error', country=name,
                                             error=type(error).__name__)) + '\n')
                continue
            for year in waves:
                wave = country[year]
                data_dir = Path(os.path.abspath(wave.file_path / 'Data'))
                for feature, block in (wave.resources or {}).items():
                    if feature in {'Country', 'Wave'} or not isinstance(block, dict):
                        continue
                    mapped = set()
                    for provider in _providers(block):
                        convert = ('codes' if 'converted_categoricals' in provider
                                   or 'converted_categoricals' in block else 'labels')
                        for source, columns in _provider_columns(provider).items():
                            rel = Path(os.path.normpath(data_dir / source)).relative_to(root)
                            for variable, output, role in columns:
                                mapped.add(source)
                                stream.write(json.dumps(dict(
                                    kind='yaml', file=rel.as_posix(), variable=variable,
                                    feature=feature, feature_wave=str(year), output=output,
                                    role=role, convert=convert)) + '\n')
                    for source in set(_collect_file_paths_from_block(block)) - mapped:
                        rel = Path(os.path.normpath(data_dir / source)).relative_to(root)
                        stream.write(json.dumps(dict(
                            kind='yaml', file=rel.as_posix(), variable=None, feature=feature,
                            feature_wave=str(year), output=None, role='file',
                            convert=None)) + '\n')
        for script in sorted(root.glob('*/_/*.py')) + sorted(root.glob('*/*/_/*.py')):
            rows, literals = _script_sites(script, root)
            for row in rows:
                stream.write(json.dumps(row) + '\n')
            stream.write(json.dumps(dict(kind='literals', script=script.relative_to(root).as_posix(),
                                         literals=sorted(literals))) + '\n')


# --------------------------------------------------------------------------
# Metadata of candidate files (needs the local L1)


def metadata(scan_dir, out):
    """Variable labels and value-label set sizes for labelled candidates."""
    import pyreadstat
    from lsms_library import local_tools as lt
    from lsms_library.paths import data_root

    cache = data_root() / 'dvc-cache'
    wanted = defaultdict(set)
    for name in ('labels.jsonl',):
        with (scan_dir / name).open() as stream:
            for line in stream:
                row = json.loads(line)
                wanted[row['file']].add(row['position'])
    files = {}
    with (scan_dir / 'files.jsonl').open() as stream:
        for line in stream:
            row = json.loads(line)
            if row['file'] in wanted:
                files[row['file']] = row
    with out.open('x') as stream:
        for file, positions in sorted(wanted.items()):
            record = files[file]
            h = record.get('checksum', '')
            blob = next((p for p in (cache / h[:2] / h[2:],
                                     cache / 'files' / 'md5' / h[:2] / h[2:]) if p.is_file()), None)
            fmt = record.get('reader_format')
            result = dict(file=file, reader_format=fmt)
            try:
                if blob is None:
                    raise FileNotFoundError
                release = record.get('stata_release')
                if fmt == '.dta' and release is None:
                    with blob.open('rb') as src:
                        release = lt._stata_release(src.read(128))
                if fmt == '.dta' and release in (104, 105, 108):
                    from pandas.io.stata import StataReader
                    with StataReader(blob, convert_categoricals=False) as reader:
                        varlabels = reader.variable_labels()
                        names = reader._varlist
                        sets = reader.value_labels()
                        assigned = dict(zip(names, reader._lbllist))
                    size = {n: len(sets.get(assigned.get(n), {})) for n in names}
                else:
                    fn = pyreadstat.read_dta if fmt == '.dta' else pyreadstat.read_sav
                    try:
                        _, meta = fn(blob, metadataonly=True)
                    except Exception:
                        _, meta = fn(blob, metadataonly=True, encoding='latin1')
                    names = meta.column_names
                    varlabels = dict(zip(names, meta.column_labels))
                    size = {n: len(meta.variable_value_labels.get(n, {})) for n in names}
                result['columns'] = [dict(position=i + 1, variable=n, label=varlabels.get(n),
                                          value_labels=size.get(n, 0))
                                     for i, n in enumerate(names) if i + 1 in positions]
            except Exception as error:
                result['error'] = type(error).__name__
            stream.write(json.dumps(result, ensure_ascii=False) + '\n')


# --------------------------------------------------------------------------
# Tier A label rule (task 4)

# A label may repeat its own code, e.g. "98. Ne sait pas", "9999. (Don´t know)",
# "Don't know (98)", "NSP - 99". Strip only that echo and enclosing marks.
_CODE = r'[-+]?\d+(?:[.,]\d+)?'
_LEAD = re.compile(rf'^\s*(?:{_CODE})\s*(?:[.:)\]=\-–—]+\s*|\s+)')
_TRAIL = re.compile(rf'\s*(?:[-–—:=]\s*)?[(\[]?\s*{_CODE}\s*[)\]]?\s*$')
_WRAP = re.compile(r'^[\s(\[{"\'«“]+|[\s)\]}"\'»”.:;!?]+$')
_SEPARATORS = re.compile(r'\s*(?:/|\\|;|,|\bou\b|\bor\b|\bo\b|&|\+)\s*', re.I)


def normalized(label):
    text = label.strip()
    for _ in range(2):
        text = _LEAD.sub('', text, count=1)
        text = _TRAIL.sub('', text, count=1)
        text = _WRAP.sub('', text)
    return text.strip()


def tier_a_kinds(label):
    """Kinds when the whole label, after removing a code echo, is nonresponse.

    A label made of several nonresponse phrases ("Don't know/Refused",
    "NSP/NR") returns every kind. Anything else in the label refuses it.
    """
    if not isinstance(label, str):
        return None
    text = normalized(label)
    if not text:
        return None
    whole = _hint(text, exact=True)  # e.g. "N/A" before splitting on "/"
    if whole:
        return (whole,)
    kinds = []
    for part in _SEPARATORS.split(text):
        part = _WRAP.sub('', part)
        kind = _hint(part, exact=True) if part else None
        if kind is None:
            return None
        kinds.append(kind)
    return tuple(dict.fromkeys(kinds))


# The proposed tier-A vocabulary: whole phrases, per meaning. Wider than the
# scanner's search terms where the census found plain nonresponse phrases
# they missed, and narrower in that every phrase must be the whole label.
_A_PHRASES = {
    'unknown': [r"(?:i )?don'?t know", r"(?:i )?do(?:es)? not know", r"dk", r"unknown",
                r"not known", r"not sure", r"unsure", r"ne sai[st] pas", r"ne conna[iî]t pas",
                r"nsp", r"no s[eé]", r"no sabe", r"n[aã]o (?:sei|sabe)", r"inconnue?"],
    'refusal': [r"refus(?:ed|es|al|e|é|a)?(?: to (?:answer|respond|say))?",
                r"refuse de r[eé]pondre", r"declined(?: to answer)?", r"rechaz[oó]",
                r"se neg[oó]", r"recusa"],
    'skip': [r"not applicable", r"inapplicable", r"inap", r"n/a", r"n\.a\.?", r"sans objet",
             r"non applicable", r"non[- ]concern[eé]e?", r"no aplica", r"n[aã]o aplic[aá]vel",
             r"skip(?:ped)?"],
    'missing': [r"missing(?: (?:data|value))?", r"valeur manquante", r"manquante?",
                r"not stated", r"not reported", r"not specified", r"no answer", r"no response",
                r"non r[eé]ponse", r"non renseign[eé]e?", r"non d[eé]clar[eé]e?",
                r"sin respuesta", r"no responde"],
}
_A_TERMS = {kind: re.compile('(?:' + '|'.join(v) + ')', re.I) for kind, v in _A_PHRASES.items()}
_INSTRUCTION = re.compile(
    r"\(?\s*(?:do not read(?: aloud)?|ne pas lire|n[aã]o ler|no leer)\s*\)?\s*:?", re.I)
_APOSTROPHES = re.compile(r"Â?´|[’`]")
_ECHO = re.compile(rf'^\s*({_CODE})(?!\w)|[(\[\s]({_CODE})\s*[)\]]?\s*$')


def _echo_mismatch(label, code):
    """A label that repeats a number other than its own stored code."""
    m = _ECHO.search(label)
    if not m:
        return False
    try:
        echoed = float((m.group(1) or m.group(2)).replace(',', '.'))
        return not math.isclose(echoed, float(code), rel_tol=0, abs_tol=1e-6)
    except (TypeError, ValueError):
        return True


def proposed_kinds(label, code=None):
    """The proposed tier-A rule, or None. See the #1983 design ledger."""
    if not isinstance(label, str):
        return None
    if code is not None and _echo_mismatch(label, code):
        return None
    text = _APOSTROPHES.sub("'", label)
    text = _INSTRUCTION.sub(' ', text)
    text = re.sub(r'(?<!\w)n\s*/\s*a(?!\w)', 'n.a.', text, flags=re.I)  # not a separator
    text = re.sub(r'\s+', ' ', normalized(text)).strip(' /,;-–—')
    if not text:
        return None
    for kind, term in _A_TERMS.items():
        if term.fullmatch(text):
            return (kind,)
    kinds = []
    for part in _SEPARATORS.split(text):
        part = _WRAP.sub('', part).strip()
        if not part:
            continue
        kind = next((k for k, t in _A_TERMS.items() if t.fullmatch(part)), None)
        if kind is None:
            return None
        kinds.append(kind)
    return tuple(dict.fromkeys(kinds)) or None


def report(scan_dir, sites_path, meta_path, out_dir):
    out_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    yaml_reads = defaultdict(set)      # (file, variable) -> {'labels', 'codes', None}
    yaml_files = set()
    script_files = defaultdict(set)    # file -> {convert}
    script_of_file = defaultdict(set)  # file -> {script}
    literals = {}
    with sites_path.open() as stream:
        for line in stream:
            row = json.loads(line)
            if row['kind'] == 'yaml':
                yaml_files.add(row['file'].casefold())
                if row['variable']:
                    yaml_reads[(row['file'].casefold(), row['variable'].casefold())].add(row['convert'])
            elif row['kind'] == 'script':
                script_files[row['file'].casefold()].update(row['convert'])
                script_of_file[row['file'].casefold()].add(row['script'])
            elif row['kind'] == 'literals':
                literals[row['script']] = set(row['literals'])

    def read_site(file, variable):
        key = file.casefold()
        var = (variable or '').casefold()
        if (key, var) in yaml_reads:
            return 'yaml:' + '+'.join(sorted(x or 'none' for x in yaml_reads[(key, var)]))
        if key in script_files:
            named = any(var in literals.get(s, ()) for s in script_of_file[key])
            how = '+'.join(sorted(script_files[key]))
            return ('script-variable:' if named else 'script-file:') + how
        if key in yaml_files:
            return 'yaml-file-only'
        return 'unread'

    examined = {}
    for name in ('files.jsonl', 'members.jsonl'):
        path = scan_dir / name
        if path.exists():
            with path.open() as stream:
                for line in stream:
                    row = json.loads(line)
                    if row['status'] == 'examined':
                        examined[row['file']] = row

    # Task 3: classes, with label and read-site cross-tabs (per column).
    import lsms_library as ll
    nations = set(ll.countries())
    grid, grid_places = defaultdict(Counter), defaultdict(set)
    old = set(_old_vocabulary())
    classes = defaultdict(Counter)
    countries = defaultdict(set)
    cross = defaultdict(Counter)
    cross_cells = defaultdict(Counter)
    validate = defaultdict(Counter)
    for rec in examined.values():
        validate[rec['country']]['inputs'] += 1
    located = defaultdict(set)  # (file, variable) -> positions, for the YAML map check
    exact_located = defaultdict(set)
    for name in ('fields.jsonl', 'member_fields.jsonl'):
        path = scan_dir / name
        if not path.exists():
            continue
        member = name.startswith('member')
        with path.open() as stream:
            for line in stream:
                f = json.loads(line)
                rec = examined.get(f['file'])
                if rec is None:
                    continue
                country = rec['country']
                if not member and f.get('variable'):
                    located[(f['file'].casefold(), f['variable'].casefold())].add(
                        (f['part'], f['position']))
                    exact_located[(f['file'], f['variable'])].add((f['part'], f['position']))
                aliases = set(f.get('round_number_aliases', {}))
                labelled = {'code:' + k for k in f['labelled_codes']}
                site = 'member' if member else read_site(f['file'], f.get('variable'))
                site_kind = site.split(':')[0]
                hit, tagged = Counter(), defaultdict(bool)
                for signal, n in f['signals'].items():
                    if not signal.startswith('code:'):
                        continue
                    for c in signal_classes(signal, aliases):
                        hit[c] += n
                        tagged[c] |= signal in labelled
                pair = Counter()
                for signal, n in f['signals'].items():
                    if signal.startswith('code:') and signal not in aliases:
                        tokens, _ = _tokens(signal)
                        if len(tokens) == 1:
                            t = tokens[0]
                            w = len(t.lstrip('-').replace('.', ''))
                            pair[(token_class(t), 'decimal' if '.' in t else f'w{min(w, 6)}')] += n
                for key, n in pair.items():
                    grid[key]['columns'] += 1
                    grid[key]['cells'] += n
                    grid_places[key].add(country)
                for c, n in hit.items():
                    classes[c]['columns'] += 1
                    classes[c]['cells'] += n
                    countries[c].add(country)
                    key = f'{"labelled" if tagged[c] else "unlabelled"}|{site_kind}'
                    cross[c][key] += 1
                    cross_cells[c][key] += n
                    if site.startswith(('yaml:', 'script')):
                        cross[c]['convert|' + site.split(':', 1)[1]] += 1
                _validate_row(validate, country, f, old)
    summary = {c: dict(columns=v['columns'], cells=v['cells'],
                       countries=len(countries[c] & nations),
                       other_collections=len(countries[c] - nations))
               for c, v in sorted(classes.items())}
    grid_out = {f'{a}|{b}': dict(columns=v['columns'], cells=v['cells'],
                                 countries=len(grid_places[(a, b)] & nations),
                                 other_collections=len(grid_places[(a, b)] - nations))
                for (a, b), v in sorted(grid.items())}
    (out_dir / 'classes.json').write_text(json.dumps(dict(
        classes=summary, series_by_width=grid_out, crosstab_columns=cross,
        crosstab_cells=cross_cells),
        indent=1, sort_keys=True) + '\n')
    totals = sum(validate.values(), Counter())
    # RESULTS.md: 5,595 of 5,694 YAML references located at one position.
    refs = []
    with sites_path.open() as stream:
        for line in stream:
            row = json.loads(line)
            if row['kind'] == 'yaml':
                refs.append((row['file'], row['variable']))
    known = {r['file'].casefold() for r in examined.values()}
    yaml_check = Counter()
    for file, variable in refs:
        if variable is None:
            yaml_check['file_only'] += 1
        elif file.casefold() not in known:
            yaml_check['no_exact_path'] += 1
        else:
            n = len(located.get((file.casefold(), variable.casefold()), ()))
            yaml_check['one_position' if n == 1 else
                       'no_exact_variable' if n == 0 else 'several_positions'] += 1
    yaml_check['references'] = len(refs)
    yaml_check['one_position_exact_case'] = sum(
        1 for f, v in refs if v and len(exact_located.get((f, v), ())) == 1)
    yaml_check['distinct_fields_located_exact_case'] = len({
        (f, v) for f, v in refs if v and len(exact_located.get((f, v), ())) == 1})
    yaml_check['distinct_references'] = len(set(refs))
    yaml_check['distinct_fields_located'] = len({
        (f.casefold(), v.casefold()) for f, v in refs
        if v and len(located.get((f.casefold(), v.casefold()), ())) == 1})
    (out_dir / 'validate_results_md.json').write_text(json.dumps(
        dict(total=totals, by_country=validate, yaml_map=yaml_check),
        indent=1, sort_keys=True) + '\n')

    # Task 4: tier A rows from the private label text.
    meta = {}
    if meta_path and meta_path.exists():
        with meta_path.open() as stream:
            for line in stream:
                row = json.loads(line)
                for col in row.get('columns', []):
                    meta[(row['file'], col['position'])] = col
    fields_out = ['country', 'file', 'variable', 'position', 'storage', 'code', 'token',
                  'series', 'label', 'hint', 'raw_exact', 'normalized_kinds', 'match', 'proposed', 'n',
                  'value_labels', 'variable_label', 'read_site']
    tally = Counter()
    by_kind = Counter()
    rule, rule_cells, proposed_kind_cells = Counter(), Counter(), Counter()
    with (out_dir / 'tierA_candidates.csv').open('x', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields_out)
        writer.writeheader()
        for name in ('labels.jsonl', 'member_labels.jsonl'):
            path = scan_dir / name
            if not path.exists():
                continue
            with path.open() as stream:
                for line in stream:
                    row = json.loads(line)
                    rec = examined.get(row['file'])
                    if rec is None:
                        continue
                    kinds = tier_a_kinds(row['label'])
                    if row['exact']:
                        match = 'raw-exact'
                    elif kinds:
                        match = 'normalized-exact'
                    elif row['hint']:
                        match = 'substring-only'
                    else:
                        match = 'no-hint'
                    proposed = proposed_kinds(row['label'], row['code'])
                    m = meta.get((row['file'], row['position']), {})
                    site = ('member' if name.startswith('member')
                            else read_site(row['file'], row['variable']))
                    screened = row['token'] is not None
                    tally[(match, 'screened' if screened else 'other-code',
                           'observed' if row['n'] else 'unobserved')] += 1
                    key = (match, 'proposed' if proposed else 'not-proposed',
                           'screened' if screened else 'other-code')
                    rule[key] += 1
                    rule_cells[key] += row['n']
                    if proposed and screened:
                        proposed_kind_cells['+'.join(proposed)] += row['n']
                    if screened and match in ('raw-exact', 'normalized-exact'):
                        by_kind['+'.join(kinds or ())] += row['n']
                    writer.writerow(dict(
                        country=rec['country'], file=row['file'], variable=row['variable'],
                        position=row['position'], storage=row['storage'], code=row['code'],
                        token=row['token'],
                        series=(token_class(row['token']) if screened and '|' not in row['token']
                                else ('shared' if screened else '')),
                        label=row['label'], hint=row['hint'],
                        raw_exact=row['exact'], normalized_kinds='+'.join(kinds or ()),
                        match=match, proposed='+'.join(proposed or ()), n=row['n'], value_labels=m.get('value_labels'),
                        variable_label=m.get('label'), read_site=site))
    (out_dir / 'tierA_tally.json').write_text(json.dumps(dict(
        rows={'|'.join(k): v for k, v in sorted(tally.items())},
        cells_by_kind=dict(by_kind),
        proposed_rows={'|'.join(k): v for k, v in sorted(rule.items())},
        proposed_cells={'|'.join(k): v for k, v in sorted(rule_cells.items())},
        proposed_cells_by_kind=dict(proposed_kind_cells)), indent=1, sort_keys=True) + '\n')


def _old_vocabulary():
    """The 16 December screen: runs of one digit and -1..-9 (no 9+[78])."""
    tokens = {str(n) for n in range(-9, 0)}
    for digit in '789':
        for width in range(2, 13):
            for dp in range(min(width, 5)):
                text = digit * width
                if dp:
                    text = text[:-dp] + '.' + text[-dp:]
                tokens.update([text, '-' + text])
    return tokens


def _old_name(signal, old):
    tokens, promoted = _tokens(signal)
    kept = [t for t in tokens if t in old]
    if not kept:
        return None
    return 'code:' + ('float32:' if promoted else '') + '|'.join(kept)


def _validate_row(totals, country, f, old):
    """RESULTS.md's column counts, restricted to the 16 December vocabulary."""
    c = totals[country]
    c['columns'] += 1
    c['cells'] += f['rows']
    c['null_only'] += f['rows'] > 0 and f['nulls'] == f['rows']
    c['no_dictionary'] += bool(f.get('label_set_unavailable'))
    names = {_old_name(s, old) for s in f['signals'] if s.startswith('code:')} - {None}
    hits = {s for s in names if '9999' in s.replace('.', '')}
    if hits:
        aliases = {_old_name(s, old) for s in f.get('round_number_aliases', {})} - {None}
        labelled = {_old_name('code:' + k, old) for k in f['labelled_codes']} - {None}
        c['nines'] += 1
        c['alias_only'] += hits <= aliases
        c['mixed'] += bool(hits & aliases and hits - aliases)
        c['linked'] += bool(hits & labelled)


# --------------------------------------------------------------------------
# Existing YAML ``mapping:`` entries that already decide a nonresponse code


def _mapping_blocks(node, path):
    if isinstance(node, dict):
        for key, value in node.items():
            if key == 'mapping' and isinstance(value, dict):
                yield path, value
            else:
                yield from _mapping_blocks(value, path + [str(key)])
    elif isinstance(node, list):
        for i, value in enumerate(node):
            yield from _mapping_blocks(value, path + [str(i)])


def mappings(out):
    """Every wave ``mapping:`` key that is a nonresponse label or a candidate code."""
    from lsms_library.paths import countries_root
    from lsms_library.yaml_utils import load_yaml
    from .signals import _screen

    root = Path(countries_root())
    codes = _screen(False)
    tally, rows = Counter(), []
    for path in sorted(root.glob('*/*/_/data_info.yml')):
        doc = load_yaml(path.open(encoding='utf-8'))
        for where, block in _mapping_blocks(doc, []):
            for key, value in block.items():
                if isinstance(key, str):
                    kinds = proposed_kinds(key)
                    kind = 'proposed-label' if kinds else (
                        'substring-label' if _hint(key, exact=False) else None)
                elif isinstance(key, (int, float)) and not isinstance(key, bool) \
                        and float(key) in codes:
                    kind = 'candidate-code'
                else:
                    kind = None
                if kind is None:
                    continue
                target = 'null' if value is None else 'non-null'
                tally[f'{kind}|{target}'] += 1
                rows.append(dict(file=path.relative_to(root).as_posix(),
                                 column=where[-2] if len(where) > 1 else '',
                                 key=key, value=value, kind=kind, target=target))
    out.write_text(json.dumps(dict(tally=tally, entries=rows), indent=1,
                              ensure_ascii=False, default=str) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('step', choices=['sites', 'metadata', 'report', 'mappings'])
    parser.add_argument('--scan', type=Path)
    parser.add_argument('--sites', type=Path)
    parser.add_argument('--meta', type=Path)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    if args.step == 'sites':
        sites(args.out)
    elif args.step == 'metadata':
        metadata(args.scan, args.out)
    elif args.step == 'mappings':
        mappings(args.out)
    else:
        report(args.scan, args.sites, args.meta, args.out)


if __name__ == '__main__':
    main()
