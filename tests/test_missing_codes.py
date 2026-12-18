"""Missing-value codes (GH #1983): vocabulary, configuration, hashing, report.

Configuration-only and synthetic; reads no survey data.  The decode itself is
not here yet: these pin the pieces it will stand on.
"""
from __future__ import annotations

import inspect
import textwrap

import pytest

from lsms_library import missing_codes as mc


# -- tier A: the closed list ------------------------------------------------

@pytest.mark.parametrize('label, code, expected', [
    ("Don't know", 98, ('unknown',)),
    ('98. Ne sait pas', 98, ('unknown',)),
    ('9999. (Don´t know)', 9999, ('unknown',)),
    ('NSP - 99', 99, ('unknown',)),
    ('Manquant', 9, ('missing',)),
    ('non déclaré', 99999, ('missing',)),
    ('Non concerné', 9997, ('skip',)),
    ('N/A', 96, ('skip',)),
    ("Don't know / Refused", 98, ('unknown', 'refusal')),
    ('NSP/NR', 99, None),               # bare NR is tier B
    ('na', 9, None),                    # bare na is tier B
    ('missing year', 9999, None),       # not the whole label
    ('Refused to accept storybooks', 3, None),
    ('no aplica/no habla con esas personas', 7, None),
    ('98. Ne sait pas', 99, None),      # echoes a different code
    ('DO NOT READ: Refused', 7, ('refusal',)),
    ('Janvier', 1, None),
    (None, 1, None),
])
def test_tier_a_meanings(label, code, expected):
    assert mc.tier_a_meanings(label, code) == expected


def test_census_uses_the_library_rule():
    from bench.sentinel_audit import census
    assert census.proposed_kinds is mc.tier_a_meanings


# -- rule (b): role from the variable's own dictionary ----------------------

def test_role_decode_when_every_label_is_nonresponse():
    got = mc.classify_dictionary({99999: 'non déclaré'})
    assert got == dict(role='decode', labels=1, codes={99999: ('missing',)})


def test_role_keep_when_any_label_is_substantive():
    months = {i: m for i, m in enumerate(['Janvier', 'Février', 'Mars'], 1)}
    got = mc.classify_dictionary({**months, 9999: 'Ne sait pas'})
    assert got['role'] == 'keep' and got['codes'] == {9999: ('unknown',)}


def test_top_code_label_keeps_the_variable():
    # Niger MS01Q06A: "95 ans & plus" is an answer, so the age is not decoded
    # by rule (b) even though NSP and Manquant are tier A.
    got = mc.classify_dictionary({95: '95 ans & plus', 98: 'NSP', 99: 'Manquant'})
    assert got['role'] == 'keep'
    assert got['codes'] == {98: ('unknown',), 99: ('missing',)}


def test_a_category_built_from_codes_is_kept():
    # Malawi ag_g13c: 3 "NOT APPLICABLE" means the crop has no shell.
    got = mc.classify_dictionary({1: 'S: SHELLED', 2: 'U: UNSHELLED', 3: 'NOT APPLICABLE'})
    assert got['role'] == 'keep'


def test_no_tier_a_label_returns_none():
    assert mc.classify_dictionary({1: 'Oui', 2: 'Non'}) is None


def test_stata_tags_alone_never_make_a_variable_decode():
    got = mc.classify_dictionary({'.n': 'Ne sait pas', '.a': 'Non reponse'})
    assert got['role'] == 'keep'
    assert set(got['codes']) == {'.n', '.a'}


# -- the generated table ----------------------------------------------------

def _entry(**kw):
    base = dict(file='2014-15/Data/x.dta', variable='q', role='decode', labels=1,
                codes={99999: ('missing',)})
    base.update(kw)
    return mc.TierAEntry(**base)


def test_tier_a_round_trip(tmp_path):
    entries = [_entry(), _entry(variable='u', role='keep', labels=15,
                                codes={99: ('missing',), 98: ('unknown', 'refusal'),
                                       '.a': ('missing',), 9999.9: ('missing',)})]
    p = tmp_path / mc.GENERATED_FILE
    p.write_text(mc.dump_tier_a(entries, header='generated'))
    got = mc.load_tier_a(p)
    assert got[('2014-15/Data/x.dta', 'q')] == entries[0]
    assert got[('2014-15/Data/x.dta', 'u')].codes == entries[1].codes
    assert p.read_text().startswith('# generated\nschema: 1\n')


@pytest.mark.parametrize('body', [
    'schema: 2\nfiles: {}\n',
    'schema: 1\nfiles:\n  a.dta:\n    q: {role: maybe, labels: 1, codes: {9: missing}}\n',
    'schema: 1\nfiles:\n  a.dta:\n    q: {role: decode, labels: 1, codes: {}}\n',
    'schema: 1\nfiles:\n  a.dta:\n    q: {role: decode, labels: 1, codes: {9: absent}}\n',
    'schema: 1\nfiles:\n  a.dta:\n    q: {role: decode, labels: 1, codes: {9: missing}, note: x}\n',
])
def test_tier_a_refusals(tmp_path, body):
    p = tmp_path / mc.GENERATED_FILE
    p.write_text(body)
    with pytest.raises(mc.MissingCodeConfigError):
        mc.load_tier_a(p)


# -- curated decisions: evidence is required --------------------------------

_GOOD = """
decisions:
  - file: 2014-15/Data/EACIS04_p1.dta
    variable: s04q04
    codes: [9999, 9999.9]
    meaning: missing
    tier: B
    evidence:
      - kind: issue
        locator: GH 2020, field maximum and questionnaire
"""


def _write(tmp_path, text):
    p = tmp_path / mc.CURATED_FILE
    p.write_text(textwrap.dedent(text))
    return p


def test_decision_loads(tmp_path):
    (d,) = mc.load_decisions(_write(tmp_path, _GOOD))
    assert d.codes == (9999, 9999.9) and d.meanings == ('missing',) and d.tier == 'B'


def test_decision_with_meaning_list_and_when(tmp_path):
    text = _GOOD.replace('meaning: missing', 'meaning: [unknown, refusal]') + \
        '    when: {variable: ms13q03b, equals: 99}\n'
    (d,) = mc.load_decisions(_write(tmp_path, text))
    assert d.meanings == ('unknown', 'refusal')
    assert d.when == {'variable': 'ms13q03b', 'equals': 99}


@pytest.mark.parametrize('edit', [
    lambda t: t.replace("""    evidence:
      - kind: issue
        locator: GH 2020, field maximum and questionnaire
""", ''),                                                     # no evidence
    lambda t: t.replace('evidence:\n      - kind: issue\n        locator: GH 2020, field maximum and questionnaire',
                        'evidence: []'),                      # empty evidence
    lambda t: t.replace('kind: issue', 'kind: hunch'),       # unknown kind
    lambda t: t.replace('        locator: GH 2020, field maximum and questionnaire\n', ''),
    lambda t: t.replace('tier: B', 'tier: A'),                # tier A is generated
    lambda t: t.replace('meaning: missing', 'meaning: absent'),
    lambda t: t.replace('codes: [9999, 9999.9]', 'codes: []'),
    lambda t: t + '    reviewer: me\n',                      # unknown key
    lambda t: t + '    pair: {variable: q, policy: drop}\n',
    lambda t: t + '    when: {variable: q}\n',
])
def test_decision_refusals(tmp_path, edit):
    with pytest.raises(mc.MissingCodeConfigError):
        mc.load_decisions(_write(tmp_path, edit(_GOOD)))


def test_config_error_is_not_a_builtin_failure():
    # GH #1546: a refusal must never be read as a failed build.
    for builtin in (FileNotFoundError, KeyError, ValueError, RuntimeError):
        assert not issubclass(mc.MissingCodeConfigError, builtin)
        assert not issubclass(mc.MissingCodeError, builtin)


# -- hashing by name --------------------------------------------------------

def test_hash_parts_absent_files_add_nothing(tmp_path):
    (tmp_path / '_').mkdir()
    assert mc.config_hash_parts(tmp_path) == []


def test_hash_parts_follow_content(tmp_path):
    (tmp_path / '_').mkdir()
    (tmp_path / '_' / mc.GENERATED_FILE).write_text('schema: 1\nfiles: {}\n')
    first = mc.config_hash_parts(tmp_path)
    assert len(first) == 1 and first[0].startswith('mcodes:missing_codes_tier_a.yml=')
    (tmp_path / '_' / mc.CURATED_FILE).write_text('decisions: []\n')
    assert len(mc.config_hash_parts(tmp_path)) == 2
    (tmp_path / '_' / mc.GENERATED_FILE).write_text('schema: 1\nfiles: {} # edit\n')
    assert mc.config_hash_parts(tmp_path)[1] != first[0]


def test_wave_input_hash_folds_the_parts():
    from lsms_library.country import Wave
    assert 'config_hash_parts(self.country.file_path)' in inspect.getsource(Wave._input_hash)


# -- the report -------------------------------------------------------------

@pytest.fixture(autouse=True)
def _clean_ledger():
    mc._clear_missing_code_reports()
    yield
    mc._clear_missing_code_reports()


def _report(**kw):
    base = dict(country='Mali', table='food_acquired', wave='2014-15', file='f.dta',
                variable='q', code=9999, meanings=('missing',), tier='A', cells=3,
                site='decode')
    base.update(kw)
    return base


def test_reports_filed_and_filtered():
    mc.file_report(_report())
    mc.file_report(_report(table='sample'))
    mc.file_report(_report())  # a duplicate is filed once
    assert len(mc.missing_code_reports()) == 2
    assert len(mc.missing_code_reports(country='Mali', table='sample')) == 1
    assert mc.missing_code_reports(country='Niger') == []


def test_tier_a_and_b_are_silent(recwarn):
    mc.file_report(_report(tier='A'))
    mc.file_report(_report(tier='B', code=999))
    assert not [w for w in recwarn if issubclass(w.category, mc.SuspectCodeWarning)]


def test_tier_c_warns_and_strict_raises(monkeypatch):
    with pytest.warns(mc.SuspectCodeWarning):
        mc.file_report(_report(tier='C', code=888))
    monkeypatch.setenv('LSMS_CODES_STRICT', 'yes')
    with pytest.raises(mc.MissingCodeError):
        mc.file_report(_report(tier='C', code=777))
    monkeypatch.setenv('LSMS_CODES_STRICT', '0')
    assert not mc.codes_strict()


def test_stamp_round_trip_and_replay_filters_waves():
    stamp = mc.encode_audit([_report(), _report(wave='2017-18', code=99)])
    rows = mc.decode_audit(stamp)
    assert len(rows) == 2 and mc.encode_audit(rows) == stamp
    mc.replay_missing_code_audit(rows, 'Mali', 'food_acquired', waves=['2017-18'])
    got = mc.missing_code_reports()
    assert [r['wave'] for r in got] == ['2017-18'] and got[0]['from_cache'] is True


def test_decode_audit_tolerates_garbage():
    assert mc.decode_audit(None) == [] and mc.decode_audit(b'not json') == []


# -- reading a dictionary and generating a table ------------------------------

def test_read_value_labels_and_generate(tmp_path):
    import pandas as pd
    import pyreadstat
    df = pd.DataFrame({'qty': [1.0, 99999.0, 3.0], 'month': [1.0, 2.0, 98.0],
                       'plain': [1.0, 2.0, 3.0]})
    blob = tmp_path / 'blob_without_suffix'
    path = tmp_path / 'x.dta'
    pyreadstat.write_dta(df, str(path), variable_value_labels={
        'qty': {99999: 'non déclaré'},
        'month': {1: 'Janvier', 2: 'Février', 98: 'Ne sait pas'}})
    blob.write_bytes(path.read_bytes())
    labels = mc.read_value_labels(blob, '.dta')
    assert labels['qty'] == {99999: 'non déclaré'} and 'plain' not in labels
    got = {v: mc.classify_dictionary(lab) for v, lab in labels.items()}
    assert got['qty']['role'] == 'decode' and got['month']['role'] == 'keep'
    entries = [mc.TierAEntry('2011-12/Data/x.dta', v, g['role'], g['labels'], g['codes'])
               for v, g in got.items()]
    out = tmp_path / mc.GENERATED_FILE
    out.write_text(mc.dump_tier_a(entries))
    table = mc.load_tier_a(out)
    assert table[('2011-12/Data/x.dta', 'qty')].codes == {99999: ('missing',)}
    assert table[('2011-12/Data/x.dta', 'month')].codes == {98: ('unknown',)}


def test_every_shipped_tier_a_table_loads():
    from pathlib import Path
    from lsms_library.paths import countries_root
    tables = sorted(Path(countries_root()).glob('*/_/' + mc.GENERATED_FILE))
    assert tables
    for p in tables:
        text = p.read_text()
        assert text.startswith('# GENERATED by scripts/generate_missing_codes.py'), p
        for (file, _), entry in mc.load_tier_a(p).items():
            assert (p.parent.parent / (file + '.dvc')).is_file(), (p, file)
