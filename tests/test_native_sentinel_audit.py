"""Checkout coverage and synthetic native-file checks for #1983."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import subprocess
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pyreadstat
import pytest

from bench.sentinel_audit import scan
from bench.sentinel_audit.readers import examine
from bench.sentinel_audit.signals import profile


@pytest.mark.parametrize('dtype', ['float32', 'float64'])
def test_no_tolerance_or_blanket_recode(dtype):
    x = np.array(9999.9, dtype=dtype)
    q = pd.Series([np.nextafter(x, np.array(0, dtype=dtype)), x,
                   np.nextafter(x, np.array(np.inf, dtype=dtype)), 9999, 0, -1, np.nan],
                  name='amount', dtype=dtype)
    copy = q.copy()
    rec = profile(q)
    assert rec['signals'] == {'code:9999.9': 1, 'code:9999': 1, 'code:-1': 1}
    assert rec['zeros'] == rec['negative'] == rec['nulls'] == 1
    pd.testing.assert_series_equal(q, copy, check_exact=True)


@pytest.mark.parametrize('sign', [1, -1])
def test_round_number_aliases_are_evidence_only_at_source_precision(sign):
    x = np.float32(sign * 9999.9999)
    assert x == sign * 10000
    s = pd.Series([x, sign * 10000, np.nextafter(x, np.float32(0)),
                   np.nextafter(x, np.float32(sign * np.inf)), 9999],
                  dtype='float32', name='amount')
    original = s.copy()
    meta = SimpleNamespace(variable_value_labels={'amount': {int(x): 'Unknown'}})
    rec = profile(s, meta)
    minus = '-' if sign < 0 else ''
    # In single precision 9999.9997, 9999.9998 and 9999.9999 are all 10000.
    # The joined name keeps every candidate final digit visible.
    key = 'code:' + '|'.join(minus + '9999.999' + d for d in '789')
    # The neighbor towards zero is the exact float32 hit for 9999.999.
    near = 'code:' + minus + '9999.999'
    assert rec['signals'] == {key: 2, near: 1, 'code:9999': 1, 'label:unknown': 2}
    assert rec['labelled_codes'] == {key[5:]: 'unknown'}
    assert rec['round_number_aliases'] == {key: sign * 10000}
    pd.testing.assert_series_equal(s, original, check_exact=True)

    # A reader can hold a single in a double column. Use the file metadata.
    meta.readstat_variable_types = {'amount': 'float'}
    assert profile(s.astype('float64'), meta) == dict(rec, storage='float')
    wide = pd.Series([sign * 9999.9999, sign * 10000, 9999], name='amount')
    meta.readstat_variable_types['amount'] = 'double'
    rec = profile(wide, meta)
    assert rec['signals'] == {'code:' + minus + '9999.9999': 1, 'code:9999': 1,
                              'label:unknown': 1}
    assert 'round_number_aliases' not in rec


def test_no_round_number_alias_for_distinct_stored_values():
    for dtype in ('float32', 'float64'):
        s = pd.Series([9999, 9999.9, 1000, 0, 1, np.nan], dtype=dtype)
        assert 'round_number_aliases' not in profile(s)


@pytest.mark.parametrize('dtype', ['float32', 'float64', 'object'])
def test_nines_ending_in_seven_or_eight_keep_their_final_digit(dtype):
    # 9+[789] from the 2026-12-17 ruling on #1983: 97, 98, 997, 9998 ...
    values = [97, 98, 99, 997, 998, 9997, 9998, -98, 999.8, 9.98,
              96, 9996, 989, 9899, 979, 99.9]
    q = pd.Series(values, dtype=dtype, name='q')
    rec = profile(q)
    assert rec['signals'] == {f'code:{v}': 1 for v in [
        97, 98, 99, 997, 998, 9997, 9998, -98, 999.8, 9.98, 99.9]}
    assert 'round_number_aliases' not in rec
    assert q.tolist() == pd.Series(values, dtype=dtype).tolist()


def test_long_nines_ending_in_seven_or_eight_share_single_precision_values():
    from bench.sentinel_audit.signals import _round_number_aliases, _screen

    # Integers below 2**24 are exact in single precision. 9998 is never 9999.
    single = _screen(True)
    assert single[9998.0] == '9998' and single[9999.0] == '9999'
    assert single[9997.0] == '9997'
    # From eight digits on, 99999997, 99999998 and 99999999 are all 1e8.
    assert single[1e8].split('|')[:3] == ['99999997', '99999998', '99999999']
    aliases = _round_number_aliases()
    assert aliases['code:' + single[1e8]] == 100_000_000
    assert all(int(v) == float(v) and str(abs(v)).strip('0') == '1'
               for v in aliases.values())
    # In double precision every token keeps its own value.
    double = _screen(False)
    assert double[99999998.0] == '99999998' and double[99999999.0] == '99999999'
    assert '|' not in ''.join(double.values())
    # A promoted single is flagged under its own name, as for 9999.9.
    q = pd.Series([float(np.float32(999.8)), 999.8], name='q')
    meta = SimpleNamespace(readstat_variable_types={'q': 'double'})
    assert profile(q, meta)['signals'] == {'code:float32:999.8': 1, 'code:999.8': 1}


def test_label_text_is_private_and_opt_in(monkeypatch):
    from bench.sentinel_audit import signals

    q = pd.Series([98, 98, 99, 1, 8, 8, 8, np.nan], name='q')
    labels = {98: '98. Ne sait pas', 99: 'Missing', 1: 'Yes', 8: "Don't know",
              97: 'Refused', 2: 'No'}
    meta = SimpleNamespace(variable_value_labels={'q': labels})
    rec = profile(q, meta)
    assert 'label_text' not in rec
    assert rec['labelled_codes'] == {'98': 'unknown', '99': 'missing', '97': 'refusal'}
    monkeypatch.setattr(signals, 'LABEL_TEXT', True)
    private = profile(q, meta)
    assert private.pop('label_text') == {
        'n:98': dict(code=98, token='98', label='98. Ne sait pas', hint='unknown',
                     exact=None, n=2),
        'n:99': dict(code=99, token='99', label='Missing', hint='missing',
                     exact='missing', n=1),
        'n:8': dict(code=8, token=None, label="Don't know", hint='unknown',
                    exact='unknown', n=3),
        'n:97': dict(code=97, token='97', label='Refused', hint='refusal',
                     exact='refusal', n=0),
    }
    assert private == rec
    # Counts accumulate over chunks. The dictionary itself is per file.
    from bench.sentinel_audit.readers import _inspect_chunks
    frame = pd.DataFrame({'q': q})
    chunks = [(0, frame.iloc[i:i + 3], meta, None) for i in range(0, len(q), 3)]
    field, = _inspect_chunks(chunks)
    assert field['label_text']['n:98']['n'] == 2 and field['label_text']['n:8']['n'] == 3


def test_round_number_aliases_survive_late_chunks():
    from bench.sentinel_audit.readers import _inspect_chunks

    frame = pd.DataFrame({'x': np.array([1, 2, 10000, -10000, 10000], dtype='float32')})
    whole = _inspect_chunks([(0, frame, None, 118)])
    blocks = _inspect_chunks((0, frame.iloc[i:i+2], None, 118) for i in range(0, 5, 2))
    assert whole[0]['round_number_aliases'] == {
        'code:9999.9997|9999.9998|9999.9999': 10000,
        'code:-9999.9997|-9999.9998|-9999.9999': -10000}
    assert blocks == whole


def test_promoted_float_and_older_stata_formats():
    q = pd.Series([float(np.float32(9999.9)), 2.0**333], name='amount')
    meta = SimpleNamespace(readstat_variable_types={'amount': 'float'})
    assert profile(q, meta)['signals'] == {'code:9999.9': 1}
    meta.readstat_variable_types['amount'] = 'double'
    assert profile(q, meta, release=105)['signals'] == {
        'stata:legacy-system-missing': 1, 'code:float32:9999.9': 1}
    assert profile(q, meta, release=108)['signals'] == {'code:float32:9999.9': 1}
    promoted = q.iloc[0]
    controls = pd.Series([np.nextafter(promoted, 0.), np.nextafter(promoted, np.inf)])
    assert not profile(controls)['signals']


def test_exact_dictionary_and_distinct_missing_mechanisms():
    meta = SimpleNamespace(
        missing_user_values={'q': ['a', 'z']},
        variable_value_labels={'q': {1: 'unknown', 2: 'Manquant', 3: 'Not applicable',
                                      4: 'Refused', 0: 'No', 6: 'confidential-raw-label'}},
    )
    q = pd.Series([1., 2., 2., 3., 4., 'a', 'z', 0., np.nan, 6.], name='q')
    rec = profile(q, meta)
    assert rec['signals'] == {'tag:.a': 1, 'tag:.z': 1, 'label:unknown': 1,
                              'label:missing': 2, 'label:refusal': 1, 'label:skip': 1}
    assert rec['zeros'] == rec['nulls'] == 1
    assert 'confidential' not in json.dumps(rec)


def test_stata_float_label_uses_original_integer_key(tmp_path):
    # A Stata value label has its own integer key, independent of the
    # precision used by the labelled field (#2082).
    path = tmp_path / "labels.dta"
    frame = pd.DataFrame({k: np.array([100_000_000, 1], dtype="float32")
                          for k in ("near", "exact")})
    frame.to_stata(path, version=118, write_index=False, value_labels={
        "near": {99_999_999: "missing", 1: "known"},
        "exact": {100_000_000: "missing", 1: "known"},
    })
    near, exact = examine(path, ".dta")
    assert near["label_hints"] == exact["label_hints"] == {"missing": 1}
    assert near["round_number_aliases"] == exact["round_number_aliases"]
    key, = near["round_number_aliases"]
    assert near["round_number_aliases"][key] == 100_000_000
    assert near["signals"] == {key: 1}
    assert near["labelled_codes"] == {}
    assert exact["signals"] == {key: 1, "label:missing": 1}
    assert exact["labelled_codes"] == {key[5:]: "missing"}


@pytest.mark.parametrize("sign", [1, -1])
@pytest.mark.parametrize("dtype", ["float32", "float64", "object"])
@pytest.mark.parametrize("reverse", [False, True])
def test_exact_dictionary_keys_across_single_precision_readers(sign, dtype, reverse):
    x = sign * 100_000_000
    labels = [(x, "unknown"), (x - sign, "missing")]
    if reverse:
        labels.reverse()
    meta = SimpleNamespace(readstat_variable_types={"q": "float"},
                           variable_value_labels={"q": dict(labels)})
    q = pd.Series([np.float32(x), 1, np.nan], dtype=dtype, name="q")
    rec = profile(q, meta)
    key, = rec["round_number_aliases"]
    assert rec["round_number_aliases"][key] == x
    assert rec["label_hints"] == {"missing": 1, "unknown": 1}
    assert rec["signals"] == {key: 1, "label:unknown": 1}
    assert rec["labelled_codes"] == {key[5:]: "unknown"}


def test_exact_dictionary_distinguishes_numeric_text_and_decimal_neighbours():
    x = np.float32(9999.9)
    q = pd.Series([x, x, 9999.9, "9999.9", "a"], dtype=object, name="q")
    meta = SimpleNamespace(
        readstat_variable_types={"q": "float"},
        missing_user_values={"q": ["a"]},
        variable_value_labels={"q": {x: "Unknown", 9999.9: "Missing", "9999.9": "Refused"}},
    )
    rec = profile(q, meta)
    assert rec["signals"] == {"code:9999.9": 2, "label:unknown": 2,
                              "label:missing": 1, "label:refusal": 1, "tag:.a": 1}
    assert rec["labelled_codes"] == {"9999.9": "unknown"}


def test_exact_dictionary_ignores_unrepresentable_key_without_overflow():
    q = pd.Series([1, 9999], dtype="float32", name="q")
    meta = SimpleNamespace(variable_value_labels={"q": {1e100: "missing", 9999: "skip"}})
    with np.errstate(over="raise"):
        rec = profile(q, meta)
    assert rec["label_hints"] == {"missing": 1, "skip": 1}
    assert rec["signals"] == {"code:9999": 1, "label:skip": 1}
    assert rec["labelled_codes"] == {"9999": "skip"}


def test_no_blanket_decision_from_a_label_or_repeated_digits():
    field = pd.Series([99999., 999995., 1000000., 0.], name='q')
    meta = SimpleNamespace(variable_value_labels={'q': {
        99999.: 'Non déclaré', 1000000.: 'private dictionary value'}})
    rec = profile(field, meta)
    assert rec['labelled_codes'] == {'99999': 'missing'}
    assert rec['signals'] == {'code:99999': 1, 'label:missing': 1}
    assert 'private' not in json.dumps(rec)
    assert scan._evidence(rec) == 'label'
    assert scan._evidence(profile(field)) == 'long_nines'
    assert scan._evidence(profile(field.iloc[1:])) == 'no_signal'
    assert field.tolist() == [99999., 999995., 1000000., 0.]


@pytest.mark.parametrize("label", ["DonÂ´t know", "DON´T KNOW", "Don't know",
                                   "DON’T KNOW", "Dont know"])
def test_cambodian_unknown_education_label(label):
    # The education labels are also verbatim country lookup keys (#2069).
    q = pd.Series([9999, 88, 9999, 0], name="grade")
    field_labels = {9999: f"9999. ({label})", 88: "No class completed", 0: "None"}
    meta = SimpleNamespace(variable_value_labels={"grade": field_labels.copy()})
    rec = profile(q, meta)
    assert rec["signals"] == {"code:9999": 2, "code:88": 1, "label:unknown": 2}
    assert rec["labelled_codes"] == {"9999": "unknown"}
    assert scan._evidence(rec) == "label"
    assert q.tolist() == [9999, 88, 9999, 0]
    assert meta.variable_value_labels["grade"] == field_labels
    assert label not in json.dumps(rec, ensure_ascii=False)


def test_unknown_apostrophes_keep_word_and_text_boundaries():
    answers = ["xDonÂ´t know", "Don´T knowledge", "DonÂt know", "Don.t know",
               "DonÂ’t know", "Don´t know_1", "Don t know"]
    meta = SimpleNamespace(variable_value_labels={"q": dict(enumerate(answers))})
    assert profile(pd.Series(range(len(answers)), name="q"), meta)["label_hints"] == {}
    text = pd.Series(answers + [" DonÂ´t know ", "\tDON´T KNOW\n", "Don´t know.",
                                "I DonÂ´t know", "DonÂ´t know how"], name="q")
    assert profile(text)["signals"] == {"text:unknown": 2}


@pytest.mark.parametrize("label", ["Não sei", "Não sabe", "NÃO SEI", "Nao sabe",
                                   "Na\u0303o sabe"])
def test_portuguese_unknown_birth_month(label):
    # Guinea-Bissau EHCVM uses the same number with different labels by wave.
    q = pd.Series([9999, 5, 9999], name="month")
    meta = SimpleNamespace(variable_value_labels={
        "month": {5: "maio", 9999: "99. " + label}})
    rec = profile(q, meta)
    assert rec["signals"] == {"code:9999": 2, "label:unknown": 2}
    assert rec["labelled_codes"] == {"9999": "unknown"}
    assert scan._evidence(rec) == "label"
    assert q.tolist() == [9999, 5, 9999]
    assert label not in json.dumps(rec, ensure_ascii=False)


def test_portuguese_text_requires_the_full_answer():
    field = pd.Series(["Não sei", " não sabe ", "Não sabemos", "Não sei nadar",
                       "Não se alterou", "Não abrangido", "xNão sabe"], name="q")
    assert profile(field)["signals"] == {"text:unknown": 2}
    meta = SimpleNamespace(variable_value_labels={
        "q": {1: "não sabemos", 2: "xNão sabe", 3: "Não se alterou"}})
    assert profile(pd.Series([1, 2, 3], name="q"), meta)["label_hints"] == {}


@pytest.mark.parametrize("answer,kind", [
    ("Recusa", "refusal"), ("Não aplicável", "skip"), ("NAO APLICAVEL", "skip"),
    ("Na\u0303o aplica\u0301vel", "skip"),
])
def test_portuguese_refusal_and_inapplicable_are_distinct(answer, kind):
    meta = SimpleNamespace(variable_value_labels={
        "q": {1: answer, 2: "Recusado", 3: "Aplicável"}})
    rec = profile(pd.Series([1, 2, 3], name="q"), meta)
    assert rec["signals"] == {"label:" + kind: 1}
    assert profile(pd.Series([answer], name="q"))["signals"] == {"text:" + kind: 1}


def test_text_codes_and_negative_controls(tmp_path):
    path = tmp_path / 'table'
    path.write_text('q,v\nNA,Alice\n-99,not a missing answer\n--,123\n'
                    'Ne sait pas,NAtional\n,0\n.ze,9999.9\n', encoding='utf-8')
    fields = examine(path, '.csv')
    assert [f['variable'] for f in fields] == [None, None]
    assert all(f['rows'] == 7 for f in fields)
    assert fields[0]['signals'] == {'text:placeholder': 2, 'code:-99': 1,
                                    'text:blank': 1, 'text:unknown': 1}
    assert fields[1]['signals'] == {'code:9999.9': 1}
    assert 'Alice' not in json.dumps(fields)


def _mixed_stata_missings(path):
    """Synthetic Stata 118. Swap selected system missings for extended missings."""
    names = ("Int8", "Int16", "Int32")
    a = [None, 4, None, 0, -1, None, None, 99, None]
    x = pd.DataFrame({k: pd.array(a, dtype=k) for k in names})
    x.to_stata(path, version=118, write_index=False, byteorder="<")
    data = bytearray(path.read_bytes())
    start = data.index(b"<data>") + len(b"<data>")
    assert data[start + 7 * len(x):].startswith(b"</data>")
    for row, tag in [(0, 1), (5, 26)]:
        off = start + row * 7
        for w, code in [(1, 101), (2, 32741), (4, 2147483621)]:
            assert int.from_bytes(data[off:off + w], "little") == code
            data[off:off + w] = (code + tag).to_bytes(w, "little")
            off += w
    path.write_bytes(data)


@pytest.mark.parametrize("limit", [9, 5_000_000])
def test_stata_integer_tags_before_system_missing(tmp_path, monkeypatch, limit):
    from bench.sentinel_audit import readers

    path = tmp_path / "mixed.dta"
    _mixed_stata_missings(path)
    # Read an independent Stata representation, including .a and .z,
    # before checking the profile with three rows or all rows per chunk.
    expected = pd.read_stata(path, convert_missing=True, convert_dates=False,
                             convert_categoricals=False)
    for name in expected:
        assert expected[name].astype(str).tolist() == [
            ".a", "4", ".", "0", "-1", ".z", ".", "99", "."]
    monkeypatch.setattr(readers, "_READSTAT_CHUNK_CELLS", limit)
    fields = examine(path, ".dta")
    assert [f["storage"] for f in fields] == ["int8", "int16", "int32"]
    for f in fields:
        assert f["rows"] == 9 and f["nulls"] == 3
        assert f["numeric"] == 4 and f["negative"] == f["zeros"] == 1
        assert f["signals"] == {"tag:.a": 1, "tag:.z": 1, "code:-1": 1, "code:99": 1}


def test_real_stata_bytes_preserve_tag_and_unmapped_field(tmp_path):
    path = tmp_path / 'source.dta'
    pyreadstat.write_dta(
        pd.DataFrame({'mapped': [1., 0., 1.], 'other': [9999., 'b', np.nan]}),
        path, missing_user_values={'other': ['b']},
        variable_value_labels={'mapped': {0: 'No', 1: 'Yes'}},
    )
    first, second = examine(path, '.dta')
    assert first['signals'] == {}
    assert second['signals'] == {'code:9999': 1, 'tag:.b': 1}
    assert second['nulls'] == 1


def test_non_utf8_long_string_in_stata118(tmp_path):
    path = tmp_path / 'legacy.dta'
    pd.DataFrame({'q': [9999., float('nan')], 'text': ['ambiguous answer', 'NA']}).to_stata(
        path, write_index=False, convert_strl=['text'], version=118)
    payload = path.read_bytes()
    assert payload.count(b'ambiguous answer') == 1
    raw = payload.replace(b'ambiguous answer', b'ambiguous answ\xebr')
    path.write_bytes(raw)
    first, second = examine(path, '.dta')
    assert first['rows'] == second['rows'] == 2
    assert first['nulls'] == 1 and first['signals'] == {'code:9999': 1}
    assert second['signals'] == {'text:placeholder': 1}
    assert 'ambiguous' not in json.dumps(second)
    assert path.read_bytes() == raw


def test_legacy_checksum_tries_bytes_before_normalizing(tmp_path):
    # A DVC 2 sidecar with no hash key may specify the exact binary
    # digest even when a content heuristic would normalize line endings.
    data = b'first\r\nsecond\r\n'
    raw, normalized = (hashlib.md5(b, usedforsecurity=False).hexdigest()
                       for b in [data, data.replace(b'\r\n', b'\n')])
    for code in [raw, normalized]:
        blob = tmp_path / code[:2] / code[2:]
        blob.parent.mkdir(exist_ok=True)
        blob.write_bytes(data)
        with scan._verified(tmp_path, code, 'md5-dos2unix') as verified:
            assert verified.read_bytes() == data
    with pytest.raises(scan.Unsupported, match='checksum_mismatch'):
        with scan._verified(tmp_path, normalized, 'md5'):
            pytest.fail('Modern md5 requires the exact bytes')


def test_spss_missing_range(tmp_path):
    path = tmp_path / 'input.sav'
    pyreadstat.write_sav(pd.DataFrame({'amount': [1., 2., 12., 13., 14., np.nan]}),
                         path, missing_ranges={'amount': [{'lo': 12., 'hi': 13.}]})
    rec, = examine(path, '.sav')
    assert rec['has_missing_ranges'] and rec['signals']['declared:user-missing'] == 2
    assert rec['nulls'] == 1


def _tracked(root, cache, name, payload, status='ok'):
    rel = name + '.dvc'
    sidecar = root / rel
    sidecar.parent.mkdir(parents=True, exist_ok=True)
    h = hashlib.md5(payload, usedforsecurity=False).hexdigest()
    content = f'outs:\n- md5: {h}\n  hash: md5\n  path: {sidecar.stem}\n'.encode()
    sidecar.write_bytes(content)
    oid = hashlib.sha1(b'blob %d\0' % len(content) + content, usedforsecurity=False).hexdigest()
    if status != 'absent':
        blob = cache / h[:2] / h[2:]
        blob.parent.mkdir(parents=True, exist_ok=True)
        blob.write_bytes(payload if status == 'ok' else b'wrong')
    return rel, ('git', oid)


def _load(path):
    return [json.loads(row) for row in path.read_text().splitlines()]


def test_checkout_index_includes_each_tracked_sidecar_once():
    # Check the real file list on every ordinary test run, without opening
    # any sidecar, data blob or credential. No registration or YAML filter.
    root = Path(__file__).resolve().parents[1] / 'lsms_library' / 'countries'
    manifest = scan._git_manifest(root)
    if manifest is None:
        pytest.skip('requires a Git checkout')
    assert manifest
    listed = Counter(row['file'] for _, row in scan._index(manifest, set()))
    assert listed == Counter(name.removesuffix('.dvc') for name in manifest)


def test_staging_a_new_input_adds_unmapped_fields_on_next_scan(tmp_path, monkeypatch):
    root = tmp_path / 'countries'
    cache = tmp_path / 'cache'
    subprocess.run(['git', 'init', '-q', str(root)], check=True)
    monkeypatch.setattr(scan, 'll', SimpleNamespace(countries=lambda: []))

    def stage(path):
        subprocess.run(['git', '-C', str(root), '-c', 'core.autocrlf=false',
                        'add', '--', path], check=True)

    first, _ = _tracked(root, cache, 'A/visit/Data/original.csv', b'item,n\n1,2\n')
    new, _ = _tracked(root, cache, 'B/visit/Data1/extra.csv', b'id,q,unused\n1,4,9999\n')
    stage(first)
    before = scan.scan(root, cache, tmp_path / 'before')
    assert before['counts'] == dict(examined=1, fields=2, signals=0)

    stage(new)
    after = scan.scan(root, cache, tmp_path / 'after')
    assert after['counts'] == dict(examined=2, fields=5, signals=1)
    assert after['evidence']['long_nines'] == 1


def test_files_folders_and_gaps_include_script_only_sources(tmp_path, monkeypatch):
    root, cache, dest = (tmp_path / s for s in ('root', 'cache', 'out'))
    manifest = dict([
        _tracked(root, cache, 'A/multi/Data/one.csv', b'id,q\n9999,6\n2,0\n'),
        _tracked(root, cache, 'A/multi/Data/bad.tab', b'a\tb\n0\t1', 'corrupt'),
        _tracked(root, cache, 'A/empty/Data/missing.sav', b'not local', 'absent'),
        _tracked(root, cache, 'A/multi/Documentation/form.pdf', b'ignore'),
        _tracked(root, cache, 'A/multi/Data/odd.dat', b'no dct'),
    ])
    monkeypatch.setattr(scan, '_git_manifest', lambda root: manifest)
    survey = SimpleNamespace(waves=['PP', 'PH', 'empty', 'lost'],
                             wave_folder_map={'PP': 'multi', 'PH': 'multi'})
    monkeypatch.setattr(scan, 'll', SimpleNamespace(countries=lambda: ['A'],
                                                    Country=lambda name: survey))
    summary = scan.scan(root, cache, dest)
    assert summary['registered_folders_unexamined'] == 2
    assert summary['counts'] == dict(examined=1, fields=2, signals=1, checksum_mismatch=1,
                                     unavailable=1, outside_reader_formats=1, no_dictionary=1)
    assert summary['evidence'] == {'long_nines': 1, 'no_signal': 1}
    records = _load(dest / 'files.jsonl')
    assert next(r for r in records if r['status'] == 'examined')['rounds'] == ['PP', 'PH']
    assert len(_load(dest / 'fields.jsonl')) == 2
    assert len(_load(dest / 'coverage.jsonl')) == 3
    assert _load(dest / 'summary.json') == [summary]
    with pytest.raises(FileExistsError):
        scan.scan(root, cache, dest)

    # Re-run with a new sidecar. No static list of countries, files or
    # harmonized features determines what the inventory covers.
    new = _tracked(root, cache, 'A/lost/Data/supplement.csv', b'q,extra\n3,9\n')
    manifest.update([new])
    summary = scan.scan(root, cache, tmp_path / 'new')
    assert summary['registered_folders_unexamined'] == 1
    assert summary['counts']['fields'] == 4
    summary = scan.scan(root, cache, tmp_path / 'list', inventory_only=True)
    assert summary['counts']['inventory_only'] == 5
    assert summary['counts']['fields'] == 0


def test_links_do_not_escape_the_blob_root(tmp_path):
    path = tmp_path / 'private'
    path.write_bytes(b'outside')
    cache = tmp_path / 'cache'
    (cache / 'aa').mkdir(parents=True)
    (cache / 'aa' / ('a' * 30)).symlink_to(path)
    with pytest.raises(ValueError, match='symlink'):
        with scan._verified(cache, 'a' * 32, 'md5'):
            pytest.fail('symlink must not be read')


def test_delimited_never_names_fields_from_headerless_responses(tmp_path):
    path = tmp_path / 'input'
    path.write_text('Alice Martin,Refused\nStephan Smith,unknown\n')
    fields = examine(path, '.csv')
    assert [f['variable'] for f in fields] == [None, None]
    assert [f['position'] for f in fields] == [1, 2]
    assert fields[1]['signals'] == {'text:refusal': 1, 'text:unknown': 1}
    assert 'Alice' not in json.dumps(fields) and 'Refused' not in json.dumps(fields)


@pytest.mark.parametrize(('tail', 'reason'), [
    (b'3,4,9999\n', 'inconsistent_width'), (b'3,4\x009999\n', 'binary_delimited'),
])
def test_bad_row_at_chunk_boundary_is_a_gap(tmp_path, tail, reason):
    path = tmp_path / 'input'
    path.write_bytes(b'q,v\n' + b'1,2\n' * 49_999 + tail)
    with pytest.raises(scan.Unsupported, match=reason):
        examine(path, '.csv')


def test_numeric_text_round_trips_neighbours():
    x = 999.99
    around = [np.nextafter(x, 0.), x, np.nextafter(x, np.inf)]
    result = profile(pd.Series([format(v, '.17g') for v in around] + ['99_9.99']))
    assert result['signals'] == {'code:999.99': 1}


def test_dictionary_checks_all_rows_and_preserves_placeholders(tmp_path):
    path, dct = tmp_path / 'data', tmp_path / 'dictionary'
    dct.write_text('variables\n1 4 n V1\n6 4 n V2\nendvars\n')
    path.write_bytes(b'1234 9999\n' * 50 + b'  NA    .\n')
    v1, v2 = examine(path, '.dat', dct)
    assert v1['signals'] == {'text:placeholder': 1}
    assert v2['signals'] == {'text:placeholder': 1, 'code:9999': 50}
    path.write_bytes(b'1234 9999\n' * 50 + b'1234 0001 9999\n')
    with pytest.raises(scan.Unsupported, match='unsupported_layout'):
        examine(path, '.dat', dct)
    path.write_text('V1,V2\n1,NA\n2,9999\n')
    v1, v2 = examine(path, '.dat', dct)
    assert v1['variable'] == 'V1' and v1['rows'] == 2
    assert v2['signals'] == {'text:placeholder': 1, 'code:9999': 1}


@pytest.mark.parametrize('ext', ['.feather', '.parquet'])
def test_physical_index_fields_are_examined(tmp_path, ext):
    import pyarrow as pa
    import pyarrow.feather as feather
    import pyarrow.parquet as parquet

    path = tmp_path / 'input'
    frame = pd.DataFrame({'a': [0, 1]}, index=pd.Index([3, 9999], name='paid'))
    writer = feather.write_feather if ext == '.feather' else parquet.write_table
    writer(pa.Table.from_pandas(frame, preserve_index=True), path)
    first, index = examine(path, ext)
    assert first['variable'] == 'a'
    assert index['variable'] == 'paid' and index['signals'] == {'code:9999': 1}


def test_no_survey_coverage_from_documents_or_header_only_files(tmp_path, monkeypatch):
    import io
    openpyxl = pytest.importorskip('openpyxl')
    book = openpyxl.Workbook()
    book.active.append(['Name', 'Price', '=1+2'])
    book.active.append(['Private', 9999, None])
    payload = io.BytesIO()
    book.save(payload)
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    empty = tmp_path / 'empty.dta'
    pyreadstat.write_dta(pd.DataFrame({'q': pd.Series([], dtype=float)}), empty)
    manifest = dict([
        _tracked(root, cache, 'A/old/Data/no_rows.dta', empty.read_bytes()),
        _tracked(root, cache, 'A/old/Documentation/form.xlsx', payload.getvalue()),
        _tracked(root, cache, 'A/old/Documentation/values.csv', b'q,f\n9999,0\n'),
        _tracked(root, cache, 'A/old/Data/header.csv', b'q,r\n'),
    ])
    monkeypatch.setattr(scan, '_git_manifest', lambda root: manifest)
    country = SimpleNamespace(waves=['old'], wave_folder_map={})
    monkeypatch.setattr(scan, 'll', SimpleNamespace(countries=lambda: ['A'],
                                                    Country=lambda name: country))
    summary = scan.scan(root, cache, dest)
    assert summary['registered_folders_unexamined'] == 1
    files = _load(dest / 'files.jsonl')
    assert {f['status'] for f in files} == {
        'metadata_only', 'documentation', 'single_unverified_row', 'uncached_formulas'}
    fields = _load(dest / 'fields.jsonl')
    assert sum(f.get('uncached_formulas', 0) for f in fields) == 1
    assert 'Private' not in json.dumps(fields) and '=1+2' not in json.dumps(fields)


@pytest.mark.parametrize('suffix', ['.tab', '.tsv'])
def test_declared_tab_separator_with_embedded_commas(tmp_path, suffix):
    path = tmp_path / 'data'
    path.write_bytes(b'A,B\t9999\t0\nC,D\t9999\t0\n')
    cols = examine(path, suffix)
    assert len(cols) == 3
    assert cols[1]['signals'] == {'code:9999': 2}
    path.write_bytes(b'A,B;9999;0\nC,D;9999;0\n')
    with pytest.raises(scan.Unsupported, match='ambiguous_delimiter'):
        examine(path, '.csv')


def test_full_encoding_decision_and_single_retry(tmp_path):
    path = tmp_path / 'data'
    prefix = 'x,1\n' * 16_383 + 'aaa'
    path.write_bytes((prefix + 'é,refusé\n').encode('utf-8'))
    cols = examine(path, '.csv')
    assert cols[1]['signals'] == {'text:refusal': 1}
    assert 'encoding_retry' not in cols[1]
    path.write_bytes((prefix + 'é,refusé\n').encode('latin1'))
    cols = examine(path, '.csv')
    assert cols[1]['signals'] == {'text:refusal': 1}
    assert cols[1]['encoding_retry'] == 'latin1'


def test_short_fixed_record_and_ambiguous_layout(tmp_path):
    path, dct = tmp_path / 'data', tmp_path / 'dictionary'
    dct.write_text('variables\n1 4 n V1\n6 4 n V2\nendvars\n')
    path.write_bytes(b'9999 9999\r\n9999\r\n')
    v1, v2 = examine(path, '.dat', dct)
    assert v1['signals'] == {'code:9999': 2}
    assert v2['signals'] == {'code:9999': 1, 'text:blank': 1}
    dct.write_text('variables\n1 4 n V1\n5 4 n V2\nendvars\n')
    path.write_bytes(b'1,9999\n2,9999\n')
    with pytest.raises(scan.Unsupported, match='ambiguous_layout'):
        examine(path, '.dat', dct)


@pytest.mark.parametrize('kind', ['sav', 'dta'])
def test_binary_dataverse_files_labelled_as_tab(tmp_path, kind):
    from bench.sentinel_audit.readers import detected_format

    path = tmp_path / 'tabular'
    getattr(pyreadstat, 'write_' + kind)(pd.DataFrame({'unused': [9999., 4.]}), path)
    assert detected_format(path, '.tab') == '.' + kind
    field, = examine(path, '.tab')
    assert field['variable'] == 'unused' and field['signals'] == {'code:9999': 1}


def test_old_stata_fallback_preserves_label_evidence_and_storage(tmp_path, monkeypatch):
    path = tmp_path / 'legacy'
    frame = pd.DataFrame({'response': np.array([9999.9, 1, np.nan], dtype='float32'),
                          'category': np.array([42, 0, 1], dtype='int16'),
                          'other': ['Refused', 'No', 'Private']})
    frame.to_stata(path, version=114, write_index=False,
                   value_labels={'category': {42: 'Refused', 0: 'No', 1: 'Yes'}})
    reference = examine(path, '.dta')

    def unsupported(*a, **kw):
        raise pyreadstat.ReadstatError('reader cannot decode metadata')

    monkeypatch.setattr(pyreadstat, 'read_dta', unsupported)
    old = examine(path, '.tab')
    assert [f.pop('reader_retry') for f in old] == ['pandas_legacy_stata'] * 3
    assert old == reference
    assert old[0]['signals'] == {'code:9999.9': 1}
    assert old[1]['signals'] == {'label:refusal': 1}
    assert old[2]['signals'] == {'text:refusal': 1}
    assert 'Private' not in json.dumps(old)
    path.write_bytes(path.read_bytes()[:100])
    with pytest.raises(scan.Unsupported, match='truncated_legacy_stata'):
        examine(path, '.dta')


@pytest.mark.parametrize('release', [104, 105, 108])
@pytest.mark.parametrize('order', ['<', '>'])
def test_legacy_stata_truncated_label_is_a_gap_without_losing_values(tmp_path, release, order):
    """Construct two native fields with a synthetic labelled response."""
    import struct

    def pack(fmt, *values):
        return struct.pack(order + fmt, *values)

    width = 81 if release == 108 else 32
    header = bytes([release, 2 if order == '<' else 1, 1, 0]) + pack('HI', 2, 1)
    header += bytes(width) + (bytes(18) if release > 104 else b'')
    header += b'fi' + pack('9s9s6x', b'amount', b'choice')
    header += pack('12s' if release > 104 else '7s', b'%10.0g') * 2
    header += pack('9x9s', b'option') + bytes(2 * width)
    if release > 104:
        header += bytes(3)
    data = header + pack('fh', 9999.9, 17)
    if release < 108:
        labels = pack('H9sxh8s', 1, b'option', 17, b'Refused')
    else:
        labels = pack('I9s3xIIii8s', 24, b'option', 1, 8, 0, 17, b'Refused')
    path = tmp_path / 'source.tab'
    path.write_bytes(data + labels)
    amount, choice = examine(path, '.tab')
    assert amount['signals'] == {'code:9999.9': 1}
    assert choice['signals'] == {'label:refusal': 1}
    assert 'label_set_unavailable' not in choice
    for fragment in (labels[:-1], labels[:-7], labels[:1], b''):
        path.write_bytes(data + fragment)
        other, unavailable = examine(path, '.tab')
        assert other == amount
        assert unavailable['label_set_unavailable'] and not unavailable['signals']
        assert unavailable['rows'] == unavailable['numeric'] == 1
    path.write_bytes(data[:-1])
    with pytest.raises(scan.Unsupported, match='invalid_legacy_header'):
        examine(path, '.tab')


def _legacy_duplicate_columns(order):
    """Stata 105 with an alias collision and five fields sharing one name."""
    import struct

    def pack(fmt, *values):
        return struct.pack(order + fmt, *values)

    types = b'ifid\x87i'  # int, float, int, double, str8, int
    names = pack('9s', b'v1') + pack('9s', b'question') * 5
    header = bytes([105, 2 if order == '<' else 1, 1, 0]) + pack('HI', 6, 2)
    header += bytes(32 + 18) + types + names + bytes(14)
    header += pack('12s', b'%10.0g') * 6 + pack('18x9s18x9s', b'first', b'last')
    header += bytes(6 * 32 + 3)
    rows = pack('hfhd8sh', 0, 9999.9, 17, 2.0**333, b'Refused', 17)
    rows += pack('hfhd8sh', 1, 2.0**127, 0, 1, b'ordinary', 17)
    labels = pack('H9sxh8s', 1, b'first', 17, b'Refused')
    labels += pack('H9sxh8s', 1, b'last', 17, b'Unknown')
    return header + rows, labels


@pytest.mark.parametrize('order', ['<', '>'])
def test_legacy_duplicate_columns_preserve_positional_evidence(tmp_path, monkeypatch, order):
    from bench.sentinel_audit import readers

    path = tmp_path / 'old.dta'
    data, labels = _legacy_duplicate_columns(order)
    path.write_bytes(data + labels)
    fields = examine(path, '.dta')
    assert [f['position'] for f in fields] == list(range(1, 7))
    assert [f['variable'] for f in fields] == ['v1'] + ['question'] * 5
    assert [f.get('duplicate_variable', False) for f in fields] == [False] + [True] * 5
    assert [f['storage'] for f in fields] == ['int16', 'float', 'int16', 'double', 'string', 'int16']
    assert [f['signals'] for f in fields] == [
        {}, {'code:9999.9': 1}, {'label:refusal': 1}, {'stata:legacy-system-missing': 1},
        {'text:refusal': 1}, {'label:unknown': 2},
    ]
    assert fields[0]['zeros'] == fields[1]['nulls'] == 1
    assert all(f['rows'] == 2 and 'label_set_unavailable' not in f for f in fields)
    assert 'ordinary' not in json.dumps(fields)
    monkeypatch.setattr(readers, '_LEGACY_CHUNK_CELLS', 6)
    assert examine(path, '.dta') == fields
    assert path.read_bytes() == data + labels

    # A complete first dictionary, with no definition for the last column.
    path.write_bytes(data + labels[:22])
    partial = examine(path, '.dta')
    assert partial[:-1] == fields[:-1]
    assert partial[-1]['label_set_unavailable'] and not partial[-1]['signals']


@pytest.mark.parametrize('bad', [b'', b'   ', b'untermed9'])
def test_legacy_duplicate_columns_reject_damaged_headers(tmp_path, bad):
    path = tmp_path / 'bad.dta'
    data, labels = _legacy_duplicate_columns('<')
    path.write_bytes(data.replace(b'question\0', bad.ljust(9, b'\0'), 1) + labels)
    with pytest.raises(scan.Unsupported, match='invalid_legacy_header'):
        examine(path, '.dta')
    path.write_bytes(data[:data.index(b'question') + 3])
    with pytest.raises(scan.Unsupported, match='truncated_legacy_stata'):
        examine(path, '.dta')
    path.write_bytes(data[:-1])
    with pytest.raises(scan.Unsupported, match='invalid_legacy_header'):
        examine(path, '.dta')


def test_legacy_duplicate_columns_keep_extended_tags_separate(tmp_path, monkeypatch):
    from bench.sentinel_audit import readers

    path = tmp_path / 'legacy.dta'
    pyreadstat.write_dta(
        pd.DataFrame({'left': ['b', 1., 2.], 'next': [0., 'z', 'z']}),
        path, version=12, missing_user_values={'left': ['b'], 'next': ['z']},
    )
    payload = path.read_bytes()
    assert payload[0] == 115 and payload.count(b'next\0') == 1
    path.write_bytes(payload.replace(b'next\0', b'left\0'))

    def unsupported(*a, **kw):
        raise pyreadstat.ReadstatError('exercise the pre-117 fallback')

    monkeypatch.setattr(pyreadstat, 'read_dta', unsupported)
    monkeypatch.setattr(readers, '_LEGACY_CHUNK_CELLS', 2)
    first, second = examine(path, '.dta')
    assert first['duplicate_variable'] and second['duplicate_variable']
    assert first['variable'] == second['variable'] == 'left'
    assert first['signals'] == {'tag:.b': 1}
    assert second['signals'] == {'tag:.z': 2}
    assert second['zeros'] == 1


def _zip(files):
    import io
    import zipfile

    raw = io.BytesIO()
    with zipfile.ZipFile(raw, 'w') as book:
        for name, data in files:
            book.writestr(name, data)
    return raw.getvalue()


def _audit_containers(monkeypatch, root, cache, dest, manifest):
    monkeypatch.setattr(scan, '_git_manifest', lambda root: manifest)
    wave = SimpleNamespace(waves=['old', 'other'], wave_folder_map={})
    monkeypatch.setattr(scan, 'll', SimpleNamespace(countries=lambda: ['A'],
                                                   Country=lambda name: wave))
    return scan.scan(root, cache, dest, containers=True)['containers']


def test_legacy_pin_is_not_payload_identity(tmp_path, monkeypatch):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    raw = b'a,q\r\nvalue,9999\r\n'
    normalized = raw.replace(b'\r\n', b'\n')
    side, _ = _tracked(root, cache, 'A/old/Data/flat.csv', normalized)
    content = (root / side).read_bytes().replace(b'  hash: md5\n', b'')
    (root / side).write_bytes(content)
    oid = hashlib.sha1(b'blob %d\0' % len(content) + content, usedforsecurity=False).hexdigest()
    pin = hashlib.md5(normalized, usedforsecurity=False).hexdigest()
    (cache / pin[:2] / pin[2:]).write_bytes(raw)
    archive = _zip([('exact.csv', raw), ('other.csv', normalized)])
    manifest = dict([(side, ('git', oid)),
                     _tracked(root, cache, 'A/old/Data/outer.zip', archive)])
    _audit_containers(monkeypatch, root, cache, dest, manifest)
    flat, _ = _load(dest / 'files.jsonl')
    exact, other, _ = _load(dest / 'members.jsonl')
    assert flat['raw_md5'] == exact['raw_md5'] != flat['checksum']
    assert exact['status'] == 'duplicate_payload' and exact['duplicate_of'] == flat['file']
    assert other['status'] == 'examined' and other['raw_md5'] == flat['checksum']


def test_dat_identity_includes_verified_dictionary_and_binary_detection(tmp_path, monkeypatch):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    raw = b'0001 9999\n0002 0003\n'
    dct = b'variables\n1 4 n A\n6 4 n B\nendvars\n'
    no_dct = b'q,v\n0,9999\n'
    path = tmp_path / 'binary.dta'
    pd.DataFrame({'value': [9999, 1]}).to_stata(path, write_index=False)
    archive = _zip([('a.dat', raw), ('a.dct', dct),
                    ('b.dat', raw), ('b.dct', dct.replace(b'n B', b'n C')),
                    ('c.dat', no_dct), ('d.dat', path.read_bytes())])
    manifest = dict([
        _tracked(root, cache, 'A/old/Data/a.dat', raw),
        _tracked(root, cache, 'A/old/Data/a.dct', dct),
        _tracked(root, cache, 'A/old/Data/c.dat', no_dct),
        _tracked(root, cache, 'A/old/Data/outer.zip', archive),
    ])
    _audit_containers(monkeypatch, root, cache, dest, manifest)
    a, _, c, _ = _load(dest / 'files.jsonl')
    same, _, other, _, missing, binary, _ = _load(dest / 'members.jsonl')
    assert same['status'] == 'duplicate_payload' and same['duplicate_of'] == a['file']
    assert a['dictionary_md5'] == same['dictionary_md5'] != other['dictionary_md5']
    assert other['status'] == 'examined'
    assert missing['status'] == c['status'] == 'no_dictionary'
    assert missing['dat_probe_of'] == c['file']
    assert c['dat_probe']['columns'][1]['signals'] == {'code:9999': 1}
    assert binary['status'] == 'examined' and binary['reader_format'] == '.dta'


def test_header_only_dat_retains_verified_names_without_survey_coverage(tmp_path, monkeypatch):
    from lsms_library import local_tools as lt

    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    dct = b'variables\n1 4 r V1\n6 4 r V2\nendvars\n'
    data = b'V1,V2\r\n'
    frame = lt._read_dat_with_dct(data, *lt._parse_dct(dct.decode()), 'survey.dat')
    assert frame.shape == (0, 2)
    manifest = dict([
        _tracked(root, cache, 'A/old/Data/empty.dat', data),
        _tracked(root, cache, 'A/old/Data/empty.dct', dct),
        _tracked(root, cache, 'A/other/Data/outer.zip',
                 _zip([('survey.dat', b'\n' + data + b'  \r\n'), ('survey.dct', dct)])),
    ])
    members = _audit_containers(monkeypatch, root, cache, dest, manifest)
    flat, = _load(dest / 'summary.json')
    for report, path in [(flat, 'fields.jsonl'), (members, 'member_fields.jsonl')]:
        assert report['counts']['metadata_only'] == 1
        assert report['counts'].get('examined', 0) == report['counts']['signals'] == 0
        fields = _load(dest / path)
        assert [f['variable'] for f in fields] == list(frame.columns)
        assert all(f['rows'] == 0 and not f['signals'] for f in fields)
    assert members['counts'].get('examined_fields', 0) == 0
    assert flat['registered_folders_unexamined'] == 2
    assert all(r['no_files_examined'] for r in _load(dest / 'coverage.jsonl'))


@pytest.mark.parametrize('data, status, signals', [
    (b'V2,V1\n', 'single_unverified_row', {}),
    (b'v1,other\n', 'single_unverified_row', {}),
    (b'"V1",9999\n', 'single_unverified_row', {'code:9999': 1}),
    (b'0001 9999\n', 'examined', {'code:9999': 1}),
    (b'V1   9999\n', 'examined', {'code:9999': 1}),
    (b'V1,V2\nV1,9999\n', 'examined', {'code:9999': 1}),
    (b'1,9999\n', 'examined', {'code:9999': 1}),
    (b'V1,V2\n\n1,9999\n', 'examined', {'code:9999': 1}),
    (b'V1,V2\n,\n', 'examined', {'text:blank': 1}),
])
def test_single_dat_record_needs_header_evidence_to_be_metadata(tmp_path, data, status, signals):
    path, dct = tmp_path / 'input', tmp_path / 'dictionary'
    dct.write_text('variables\n1 4 r V1\n6 4 r V2\nendvars\n')
    path.write_bytes(data)
    fields = examine(path, '.dat', dct)
    record = {'file': 'survey.dat', 'reader_format': '.dat'}
    scan._field_counts(record, fields)
    assert record['status'] == status and record['fields'] == 2
    assert all(f['rows'] == 1 for f in fields)
    assert fields[1]['signals'] == signals


@pytest.mark.parametrize('payload', [b'', b' \r\n\t\n'])
def test_blank_dat_has_no_verified_header(tmp_path, payload):
    path, dct = tmp_path / 'input', tmp_path / 'dictionary'
    dct.write_text('variables\n1 4 r V1\n6 4 r V2\nendvars\n')
    path.write_bytes(payload)
    with pytest.raises(scan.Unsupported, match='unsupported_layout'):
        examine(path, '.dat', dct)


def test_undocumented_dat_evidence_never_enters_survey_counts(tmp_path, monkeypatch):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    plain = b'private,9999,0\r\nrefused,NA,1\r\n'
    archive = _zip([('legacy.dat', plain + b'\x1a'), ('again.dat', plain + b'\x1a'),
                    ('middle.dat', plain + b'\x1a\nother,1,2'),
                    ('embedded.dat', plain + b'value,9999,\x1a'),
                    ('repeated.dat', plain + b'\x1a\r\n\x1a'),
                    ('short.dat', plain + b'no,header\n\x1a'),
                    ('wide.dat', b'a,' * 1024 + b'0\n')])
    manifest = dict([_tracked(root, cache, 'A/old/Data/legacy.zip', archive)])
    report = _audit_containers(monkeypatch, root, cache, dest, manifest)
    assert report['counts']['no_dictionary'] == 7
    assert report['counts']['fields'] == report['counts']['signals'] == 0
    assert not report['evidence'] and not _load(dest / 'member_fields.jsonl')
    records = _load(dest / 'members.jsonl')
    assert 'private' not in json.dumps(records)
    first, again, middle, embedded, repeated, short, wide, _ = records
    assert first['dat_probe']['terminal_dos_marker']
    cols = first['dat_probe']['columns']
    assert len(cols) == 3 and all(c['variable'] is None and c['rows'] == 2 for c in cols)
    assert cols[1]['signals'] == {'code:9999': 1, 'text:placeholder': 1}
    assert again['dat_probe_of'] == first['file']
    for entry in (middle, embedded, repeated):
        assert entry['dat_probe_gap'] == 'ambiguous_dos_marker'
    assert 'dat_probe_gap' in short and 'dat_probe' not in short
    assert wide['dat_probe_gap'] == 'dat_probe_budget'


def test_dictionary_recovers_only_uniquely_aligned_extra_commas(tmp_path):
    path, dct = tmp_path / 'survey.dat', tmp_path / 'survey.dct'
    dct.write_text('variables\n1 30 c A\n32 4 r B\n37 30 c C\n68 4 r D\nendvars\n')
    header = b'A,B,C,D\n'
    row = b'private,text,here,9999,description,2\n'
    raw = header + row + b'ok,1,other,8888\n'
    path.write_bytes(raw)
    fields = examine(path, '.dat', dct)
    assert all(f['rows'] == 2 and f['dat_realigned_rows'] == 1 for f in fields)
    record = {'file': 'survey.dat', 'reader_format': '.dat'}
    scan._field_counts(record, fields)
    assert record['status'] == 'examined' and record['dat_realigned_rows'] == 1
    assert fields[1]['signals'] == {'code:9999': 1}
    assert fields[3]['signals'] == {'code:8888': 1}
    assert path.read_bytes() == raw and 'private' not in json.dumps(fields)
    path.write_bytes(header + b'a,1,2,b,9999\n')
    with pytest.raises(scan.Unsupported, match='ambiguous_layout'):
        examine(path, '.dat', dct)
    for tail in (b'a,b,c,d,e\n', b'a,1,2\n', b'a,1,c,missing\n', b'a,b,c,d,1,q,2\n'):
        path.write_bytes(header + row + tail)
        with pytest.raises(scan.Unsupported, match='inconsistent_width'):
            examine(path, '.dat', dct)
    # Valid CSV quoting still belongs to the normal parser.
    path.write_bytes(header + b'"a,b,c",9999,z,1\n')
    fields = examine(path, '.dat', dct)
    assert 'dat_realigned_rows' not in fields[0]
    assert fields[1]['signals'] == {'code:9999': 1}


@pytest.mark.parametrize('candidate', [
    '.', '', '   ', '1e2', '+.5E-2', 'NA', '#N/A', '<NA>', 'null', 'NaN', '.a',
    '?', 'unknown', 'refused', 'inf', '-1e400', 'DonÂ´t know', 'Don´t know',
])
def test_possible_dat_answers_cannot_create_false_alignment(candidate):
    from bench.sentinel_audit.readers import _align_dat_row

    # Either text field could contain the spare comma. Swapping the
    # alternatives must never change whether the layout looks unique.
    for first, second in ((candidate, '9999'), ('9999', candidate)):
        with pytest.raises(scan.Unsupported, match='ambiguous_layout'):
            _align_dat_row(f'a,{first},{second},b,1', 'crcr')


def test_unique_dat_alignment_keeps_ordinary_missing_and_scientific_text(tmp_path):
    path, dct = tmp_path / 'survey.dat', tmp_path / 'survey.dct'
    dct.write_text('variables\n1 30 c A\n32 4 r B\n37 30 c C\n68 4 r D\nendvars\n')
    path.write_bytes(b'A,B,C,D\nprivate,words,9999,x,1\na,.,ok,2\nc,,z,3\nd,9.999e3,q,NA\n')
    fields = examine(path, '.dat', dct)
    assert fields[1]['signals'] == {'code:9999': 2, 'text:placeholder': 1, 'text:blank': 1}
    assert fields[3]['signals'] == {'text:placeholder': 1}
    assert all(f['rows'] == 4 and f['dat_realigned_rows'] == 1 for f in fields)
    assert 'private' not in json.dumps(fields)


def test_ambiguous_dat_never_contributes_to_flat_or_member_coverage(tmp_path, monkeypatch):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    dct = b'variables\n1 30 c A\n32 4 r B\n37 30 c C\n68 4 r D\nendvars\n'
    data = b'A,B,C,D\nfirst,9999,regular,2\na,.,9999,b,1\n'
    manifest = dict([
        _tracked(root, cache, 'A/old/Data/table.dat', data),
        _tracked(root, cache, 'A/old/Data/table.dct', dct),
        _tracked(root, cache, 'A/other/Data/survey.zip',
                 _zip([('table.dat', data), ('table.dct', dct)])),
    ])
    members = _audit_containers(monkeypatch, root, cache, dest, manifest)
    flat, = _load(dest / 'summary.json')
    for result in (flat, members):
        assert result['counts']['ambiguous_layout'] == 1
        assert result['counts']['fields'] == result['counts']['signals'] == 0
        assert not result['evidence']
    assert not _load(dest / 'fields.jsonl') and not _load(dest / 'member_fields.jsonl')
    assert all(row['no_files_examined'] for row in _load(dest / 'coverage.jsonl'))


def test_zips_retain_ordinal_and_companion_without_extracting_by_name(tmp_path, monkeypatch):
    import zipfile
    import stat

    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    nested = _zip([('q.DAT', b'0001 9999\n0002    .\n'),
                   ('q.dct', b'variables\n1 4 n V1\n6 4 n V2\nendvars\n')])
    link = zipfile.ZipInfo('link.csv')
    link.external_attr = stat.S_IFLNK << 16
    archive = _zip([('folder/', b''), ('../response.csv', b'q,x\n99999,2\n'),
                    ('nested.zip', nested), ('other.csv', b'q,x\n99999,2\n'),
                    ('matching.csv', b'a,b\n0,0\n'), (link, b'private'),
                    ('code.sas', b'private'), ('bad.zip', b'private')])
    manifest = dict([
        _tracked(root, cache, 'A/old/Data/first.csv', b'a,b\n0,0\n'),
        _tracked(root, cache, 'A/old/Data/all.zip', archive),
        _tracked(root, cache, 'A/other/Data/repeated.zip', archive),
        _tracked(root, cache, 'A/old/Data/bad.zip', archive + b'bad', 'corrupt'),
    ])
    result = _audit_containers(monkeypatch, root, cache, dest, manifest)
    counts = result['counts']
    # The broken outer copy is revisited. Its completed inner ZIP and
    # successfully examined fields are still credited just once.
    assert counts['container'] == 3 and counts['examined'] == 2
    assert counts['duplicate_container'] == counts['checksum_mismatch'] == 1
    assert counts['duplicate_payload'] == 5
    assert counts['unsupported_member'] == counts['error'] == 2
    assert counts['fields'] == 4 and counts['signals'] == 2
    members = _load(dest / 'members.jsonl')
    assert any(x['file'].endswith('all.zip!3!1') and x['status'] == 'examined' for x in members)
    assert 'response.csv' not in json.dumps(members)
    assert 'private' not in json.dumps(members)
    assert not list(tmp_path.rglob('response.csv'))
    fields = _load(dest / 'member_fields.jsonl')
    assert next(f for f in fields if f['variable'] == 'V2')['signals'] == {
        'code:9999': 1, 'text:placeholder': 1}
    with pytest.raises(ValueError, match='container'):
        scan.scan(root, cache, dest, inventory_only=True, containers=True)


def _tracked_directory(root, cache, name, items):
    raw = json.dumps(items).encode()
    h = hashlib.md5(raw, usedforsecurity=False).hexdigest() + '.dir'
    path = cache / h[:2] / h[2:]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    sidecar = root / (name + '.dvc')
    sidecar.parent.mkdir(parents=True, exist_ok=True)
    doc = f'outs:\n- md5: {h}\n  hash: md5\n  path: {sidecar.stem}\n'.encode()
    sidecar.write_bytes(doc)
    return name + '.dvc', ('git', hashlib.sha1(b'blob %d\0' % len(doc) + doc,
                                              usedforsecurity=False).hexdigest())


def test_directory_manifest_is_verified_and_never_a_wave_file(monkeypatch, tmp_path):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    raw = b'who\tvalue\nA\t99999\n'
    h = hashlib.md5(raw, usedforsecurity=False).hexdigest()
    blob = cache / h[:2] / h[2:]
    blob.parent.mkdir(parents=True)
    blob.write_bytes(raw)
    missing = 'f' * 32
    manifest = dict([
        _tracked_directory(root, cache, 'A/archive', [
            {'relpath': 'survey.tab', 'md5': h},
            {'relpath': 'again.tab', 'md5': h},
            {'relpath': 'unavailable.tab', 'md5': missing}]),
        _tracked_directory(root, cache, 'A/invalid', [{'relpath': 'x', 'md5': '../bad'}]),
    ])
    with pytest.raises(ValueError, match='Invalid DVC file checksum'):
        scan.WaveSources._record(root, manifest, 'A/archive.dvc')
    report = _audit_containers(monkeypatch, root, cache, dest, manifest)
    counts = report['counts']
    assert counts['directory'] == counts['invalid_directory'] == 1
    assert counts['examined'] == counts['duplicate_payload'] == counts['unavailable'] == 1
    assert counts['fields'] == 2 and counts['signals'] == 1
    # A filename is not a wave declaration. No arbitrary visit assignment.
    assert all(not r['rounds'] for r in _load(dest / 'members.jsonl'))
    assert all(r['no_files_examined'] for r in _load(dest / 'coverage.jsonl'))
    with pytest.raises(scan.Unsupported, match='invalid_checksum'):
        with scan._verified(cache, '../invalid', 'md5'):
            pytest.fail('unsafe digest')


def test_lotus_reader_is_limited_to_verified_label_layouts(tmp_path):
    import struct

    def record(kind, data):
        return struct.pack('<HH', kind, len(data)) + data

    path = tmp_path / 'sheet.wk1'
    prefix = record(0, b'\x04\x04') + record(6, struct.pack('<HHHH', 0, 0, 1, 0))
    body = record(15, struct.pack('<BHHB', 0, 0, 0, 39) + b'Private\0')
    body += record(15, struct.pack('<BHHB', 0, 1, 0, 39) + b'9999\0')
    path.write_bytes(prefix + body + record(1, b''))
    results = examine(path, '.wk1')
    assert 'Private' not in json.dumps(results)
    assert results[1]['signals'] == {'code:9999': 1}
    record_info = {'file': 'sheet.wk1', 'reader_format': '.wk1'}
    scan._field_counts(record_info, results)
    assert record_info['status'] == 'single_unverified_row'
    path.write_bytes(prefix + body + record(16, b'') + record(1, b''))
    with pytest.raises(scan.Unsupported, match='unsupported_lotus_record'):
        examine(path, '.wk1')

    def write_label(version, marker):
        path.write_bytes(record(0, version) + record(6, bytes(8)) +
                         record(15, bytes(5) + marker + b'9999\0') + record(1, b''))

    write_label(b'\x06\x04', b'\\')
    assert examine(path, '.wk1')[0]['signals'] == {'code:9999': 1}
    write_label(b'\x00\x00', b"'")
    with pytest.raises(scan.Unsupported, match='unsupported_lotus_version'):
        examine(path, '.wk1')
    write_label(b'\x04\x04', b'')
    with pytest.raises(scan.Unsupported, match='invalid_lotus_prefix'):
        examine(path, '.wk1')


def test_deep_zip_is_reported_as_unexamined(monkeypatch, tmp_path):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    payload = _zip([('never-read.csv', b'v,q\n1,9999\n')])
    for _ in range(4):
        payload = _zip([('child.zip', payload)])
    manifest = dict([_tracked(root, cache, 'A/old/Data/outer.zip', payload)])
    counts = _audit_containers(monkeypatch, root, cache, dest, manifest)['counts']
    assert counts['nesting_limit'] == 1 and counts['fields'] == 0


@pytest.mark.parametrize('limit', ['nesting_limit', 'archive_budget'])
def test_partial_zip_cannot_hide_a_complete_copy(tmp_path, monkeypatch, limit):
    from bench.sentinel_audit import containers

    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    target = _zip([('survey.csv', b'q,a\nprivate,9999\n')])
    inner = _zip([('child.zip', target)])
    nested = inner
    if limit == 'nesting_limit':
        for _ in range(3):
            nested = _zip([('embedded.zip', nested)])
    else:
        # Enough to open the child, but no allowance left for its CSV.
        class SmallBudget(containers._Budget):
            def __init__(self):
                super().__init__()
                self.remaining = len(target)

        monkeypatch.setattr(containers, '_Budget', SmallBudget)
        inner = target
    manifest = dict([
        _tracked(root, cache, 'A/old/Data/outer.zip', nested),
        _tracked(root, cache, 'A/other/Data/fresh.zip', inner),
        _tracked(root, cache, 'A/other/Data/later.zip', inner),
    ])
    counts = _audit_containers(monkeypatch, root, cache, dest, manifest)['counts']
    assert counts[limit] == counts['examined'] == counts['duplicate_container'] == 1
    assert counts['examined_fields'] == counts['fields'] == 2
    members = _load(dest / 'members.jsonl')
    assert not next(x for x in members if x['file'].endswith('outer.zip'))['traversal_complete']
    assert next(x for x in members if x['file'].endswith('fresh.zip'))['traversal_complete']
    assert members[-1]['duplicate_of'].endswith('fresh.zip')
    fields = _load(dest / 'member_fields.jsonl')
    assert fields[1]['signals'] == {'code:9999': 1}
    assert 'private' not in json.dumps(fields)


def test_documentation_never_hides_a_survey_copy(tmp_path, monkeypatch):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    text = b'q,v\n1,9999\n'
    archive = _zip([('responses.csv', text)])
    manifest = dict([
        _tracked(root, cache, 'A/old/Documentation/first.zip', archive),
        _tracked(root, cache, 'A/old/Documentation/second.zip', archive),
        _tracked(root, cache, 'A/other/Data/survey.zip', archive),
        _tracked(root, cache, 'A/other/Data/windows.zip',
                 _zip([(r'DoCuMentAtion\form.csv', b'q,v\n1,8888\n')])),
    ])
    counts = _audit_containers(monkeypatch, root, cache, dest, manifest)['counts']
    assert counts['documentation'] == 2
    assert counts['examined'] == counts['duplicate_container'] == counts['examined_signals'] == 1
    assert counts['examined_fields'] == 2
    members = _load(dest / 'members.jsonl')
    assert next(x for x in members if x['status'] == 'examined')['file'].endswith('survey.zip!1')
    assert members[-2]['documentation']


@pytest.mark.parametrize('bad', [
    '', '.', ' ', 'folder/item.csv', r'folder\item.csv', './folder//item.csv',
    'folder', '/absolute', '../up', 'a/../b', r'C:\input', 'bad\x00name',
])
def test_invalid_manifest_paths_rejected_before_any_member(tmp_path, monkeypatch, bad):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    items = [{'relpath': 'folder/item.csv', 'md5': 'a' * 32},
             {'relpath': bad, 'md5': 'b' * 32}]
    manifest = dict([_tracked_directory(root, cache, 'A/old/Data/bundle', items)])
    counts = _audit_containers(monkeypatch, root, cache, dest, manifest)['counts']
    assert counts == {'invalid_directory': 1, 'fields': 0, 'signals': 0}
    records = _load(dest / 'members.jsonl')
    assert len(records) == 1 and 'item.csv' not in json.dumps(records)


def test_zip_allows_different_payloads_under_one_name(tmp_path, monkeypatch):
    root, cache, dest = tmp_path / 'repo', tmp_path / 'cache', tmp_path / 'audit'
    with pytest.warns(UserWarning, match='Duplicate name'):
        archive = _zip([('same.csv', b'a,b\n1,8888\n'), ('same.csv', b'a,b\n2,9999\n')])
    manifest = dict([_tracked(root, cache, 'A/old/Data/archive.zip', archive)])
    counts = _audit_containers(monkeypatch, root, cache, dest, manifest)['counts']
    assert counts['examined'] == counts['examined_signals'] == 2
    first, second, _ = _load(dest / 'members.jsonl')
    assert first['file'].endswith('!1') and second['file'].endswith('!2')


def test_value_stats_are_private_and_opt_in(monkeypatch):
    """#1983 phase 2c: max, min, sum and mass points, exact across chunks."""
    from bench.sentinel_audit import signals
    from bench.sentinel_audit.readers import _inspect_chunks

    q = pd.Series([3, 99999, 3, 7, 99999, 99999, np.nan, 2.5], name='q')
    assert 'value_stats' not in profile(q)
    monkeypatch.setattr(signals, 'VALUE_STATS', True)
    stats = profile(q)['value_stats']
    assert (stats['n'], stats['max'], stats['min'], stats['sum']) == (7, 99999.0, 2.5, 300012.5)
    whole = signals.final_value_stats(stats)
    assert whole['mass_points'][:2] == [dict(value=99999.0, n=3, share=round(3 / 7, 6)),
                                        dict(value=3.0, n=2, share=round(2 / 7, 6))]
    assert whole['mass_exact']
    frame = pd.DataFrame({'q': q})
    chunks = [(0, frame.iloc[i:i + 3], None, None) for i in range(0, len(q), 3)]
    field, = _inspect_chunks(chunks)
    merged = signals.final_value_stats(field['value_stats'])
    assert merged['chunks'] == 3 and merged['mass_exact']
    assert {k: merged[k] for k in ('n', 'max', 'min', 'sum', 'mass_points')} == \
        {k: whole[k] for k in ('n', 'max', 'min', 'sum', 'mass_points')}
    # A chunk with more distinct values than are kept makes the merge inexact.
    wide = pd.Series(np.arange(200, dtype=float), name='w')
    field, = _inspect_chunks([(0, wide.iloc[:100].to_frame(), None, None),
                              (0, wide.iloc[100:].to_frame(), None, None)])
    assert not signals.final_value_stats(field['value_stats'])['mass_exact']
    # Never into the public field record.
    import io
    cols, values = io.StringIO(), io.StringIO()
    scan._write_field(cols, None, 'A/w/Data/x.dta', dict(field), values)
    assert 'value_stats' not in json.loads(cols.getvalue())
    assert json.loads(values.getvalue())['max'] == 199.0
    cols = io.StringIO()
    scan._write_field(cols, None, 'A/w/Data/x.dta', dict(field))
    assert 'value_stats' not in json.loads(cols.getvalue())


def test_shards_merge_to_the_unsharded_inventory(tmp_path, monkeypatch):
    from bench.sentinel_audit import signals

    root, cache = tmp_path / 'repo', tmp_path / 'cache'
    labelled = tmp_path / 'labelled.dta'
    pd.DataFrame({'q': np.array([98, 1, 98, 9999], dtype='int16'),
                  'r': np.array([0.5, 97, 2, 3], dtype='float64')}).to_stata(
        labelled, version=118, write_index=False,
        value_labels={'q': {98: 'Ne sait pas', 1: 'Oui', 9999: '9999. Missing'}})
    raw = b'who\tvalue\nA\t998\n'
    h = hashlib.md5(raw, usedforsecurity=False).hexdigest()
    (cache / h[:2]).mkdir(parents=True)
    (cache / h[:2] / h[2:]).write_bytes(raw)
    manifest = dict([
        _tracked(root, cache, 'A/w1/Data/one.csv', b'id,q\n9998,6\n2,97\n'),
        _tracked(root, cache, 'A/w1/Data/labelled.dta', labelled.read_bytes()),
        _tracked(root, cache, 'A/w2/Data/bad.tab', b'a\tb\n0\t1', 'corrupt'),
        _tracked(root, cache, 'A/w2/Documentation/form.pdf', b'ignore'),
        _tracked(root, cache, 'B/x/Data/extra.csv', b'q,extra\n3,9\n'),
        _tracked_directory(root, cache, 'C/archive', [{'relpath': 'm.tab', 'md5': h}]),
        _tracked(root, cache, 'A/w3/Data/two.csv', b'p,z\n-98,1\n1,2\n'),
    ])
    monkeypatch.setattr(scan, '_git_manifest', lambda root: manifest)
    country = SimpleNamespace(waves=['w1', 'w2', 'w3', 'w4'], wave_folder_map={})
    monkeypatch.setattr(scan, 'll', SimpleNamespace(countries=lambda: ['A'],
                                                    Country=lambda name: country))
    monkeypatch.setattr(signals, 'LABEL_TEXT', True)
    monkeypatch.setattr(signals, 'VALUE_STATS', True)
    whole = scan.scan(root, cache, tmp_path / 'whole', containers=True, label_text=True,
                      value_stats=True)
    parts = [tmp_path / f'part{k}' for k in range(3)]
    for k, part in enumerate(parts):
        scan.scan(root, cache, part, shard=(k, 3), label_text=True, value_stats=True)
    with pytest.raises(ValueError, match='every shard'):
        scan.merge(root, cache, parts[:2], tmp_path / 'short')
    merged = scan.merge(root, cache, parts[::-1], tmp_path / 'merged', containers=True)
    assert merged == whole
    for name in ('files', 'fields', 'labels', 'values', 'coverage', 'members', 'member_fields',
                 'member_labels'):
        assert ((tmp_path / 'merged' / f'{name}.jsonl').read_text()
                == (tmp_path / 'whole' / f'{name}.jsonl').read_text()), name
    assert _load(tmp_path / 'merged' / 'summary.json') == [whole]
    labels = _load(tmp_path / 'whole' / 'labels.jsonl')
    assert {(x['variable'], x['code'], x['hint'], x['exact'], x['n']) for x in labels} == {
        ('q', 98, 'unknown', 'unknown', 2), ('q', 9999, 'missing', None, 1)}
    assert all('label_text' not in f for f in _load(tmp_path / 'whole' / 'fields.jsonl'))
    assert all('value_stats' not in f for name in ('fields', 'member_fields')
               for f in _load(tmp_path / 'whole' / f'{name}.jsonl'))
    maxima = {(x['file'], x['variable']): x['max'] for x in _load(tmp_path / 'whole' / 'values.jsonl')}
    assert maxima[('A/w1/Data/labelled.dta', 'q')] == 9999.0
    signals_seen = Counter()
    for f in _load(tmp_path / 'whole' / 'fields.jsonl'):
        signals_seen.update(f['signals'])
    assert {k for k in signals_seen if k.startswith('code:')} == {
        'code:9998', 'code:97', 'code:98', 'code:9999', 'code:-98'}


def test_fetch_warms_only_opened_blobs_through_the_library_reader(tmp_path, monkeypatch):
    import yaml
    from bench.sentinel_audit import fetch

    root, remote, cache = tmp_path / 'repo', tmp_path / 'remote', tmp_path / 'cache'
    member = b'who\tvalue\nA\t9998\n'
    hm = hashlib.md5(member, usedforsecurity=False).hexdigest()
    (remote / hm[:2]).mkdir(parents=True)
    (remote / hm[:2] / hm[2:]).write_bytes(member)
    manifest = dict([
        _tracked(root, remote, 'A/w/Data/one.csv', b'q,r\n97,1\n'),
        _tracked(root, remote, 'A/w/Documentation/form.pdf', b'not opened'),
        _tracked(root, remote, 'A/w/Data/lost.dta', b'never stored', 'absent'),
        _tracked_directory(root, remote, 'A/archive', [
            {'relpath': 'm.tab', 'md5': hm}, {'relpath': 'gone.tab', 'md5': 'e' * 32}]),
    ])
    calls = []

    def pull(path):  # stands in for the direct GET of _ensure_dvc_pulled
        calls.append(Path(path).name)
        md5 = yaml.safe_load(Path(str(path) + '.dvc').read_text())['outs'][0]['md5']
        blob = remote / md5[:2] / md5[2:]
        if blob.is_file():
            (cache / md5[:2]).mkdir(parents=True, exist_ok=True)
            (cache / md5[:2] / md5[2:]).write_bytes(blob.read_bytes())

    monkeypatch.setattr(fetch, '_ensure_dvc_pulled', pull)
    monkeypatch.setattr(fetch, '_DVC_CACHE_DIR', cache)
    monkeypatch.setattr(fetch, '_git_manifest', lambda root: manifest)
    monkeypatch.setattr(fetch, 'countries_root', lambda: root)
    summary = fetch.fetch(tmp_path / 'log')
    assert summary['counts'] == dict(fetched=2, unavailable=1, member_fetched=1,
                                     member_unavailable=1)
    assert 'form.pdf' not in calls
    again = fetch.fetch(tmp_path / 'again')
    assert again['counts'] == dict(cached=2, unavailable=1, member_cached=1,
                                   member_unavailable=1)
    # The scan reads what was fetched, after its own checksum test.
    monkeypatch.setattr(scan, '_git_manifest', lambda root: manifest)
    monkeypatch.setattr(scan, 'll', SimpleNamespace(countries=lambda: [], Country=None))
    result = scan.scan(root, cache, tmp_path / 'audit', containers=True)
    assert result['counts']['examined'] == 1 and result['counts']['unavailable'] == 1
    assert result['containers']['counts']['examined'] == 1
