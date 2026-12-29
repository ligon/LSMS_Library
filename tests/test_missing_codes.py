"""Missing-value codes (GH #1983): vocabulary, configuration, hashing, report.

Configuration-only and synthetic; reads no survey data.  The decode itself is
the decode tests below are synthetic too (a temporary country tree).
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


# -- the decode -------------------------------------------------------------

import numpy as np            # noqa: E402
import pandas as pd           # noqa: E402

_FILE = '2011-12/Data/ali_p2.dta'

_TIER_A = f"""
schema: 1
files:
  "{_FILE}":
    "q03a": {{role: decode, labels: 1, codes: {{99999: missing}}}}
    "u03": {{role: keep, labels: 3, codes: {{99: missing}}}}
    "hours": {{role: keep, labels: 2, codes: {{98: unknown}}}}
"""

_CURATED = f"""
decisions:
  - file: {_FILE}
    variable: q03a
    codes: [999]
    meaning: missing
    tier: B
    when: {{variable: u03, equals: 99}}
    evidence:
      - kind: documentation
        locator: synthetic
  - file: {_FILE}
    variable: v03
    codes: [999999]
    meaning: unknown
    tier: B
    evidence:
      - kind: field-maximum
        locator: synthetic
  - file: {_FILE}
    variable: hours
    codes: [888]
    meaning: missing
    tier: C
    evidence:
      - kind: mass-point
        locator: synthetic
"""


@pytest.fixture
def tree(tmp_path, monkeypatch):
    """A one-country config tree holding both decision files."""
    root = tmp_path / 'countries'
    (root / 'Testland' / '_').mkdir(parents=True)
    (root / 'Testland' / '_' / mc.GENERATED_FILE).write_text(textwrap.dedent(_TIER_A))
    (root / 'Testland' / '_' / mc.CURATED_FILE).write_text(textwrap.dedent(_CURATED))
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    mc._load_country.cache_clear()
    yield root
    mc._load_country.cache_clear()


def _raw():
    return pd.DataFrame({
        'q03a': [999.0, 999.0, 99999.0, 5.0, np.nan],
        'u03': [99, 1, 99, 99, 1],
        'v03': [999999, 10, 20, 30, 40],
        'hours': [888, 7, 98, 8, 9],
    })


def test_decode_tiers(tree):
    out, mask, reports = mc.decode(_raw(), 'Testland', _FILE)
    # tier A decode; tier B with its when:; the 999 in a known unit is kept
    assert out['q03a'].isna().tolist() == [True, False, True, False, True]
    assert out['v03'].isna().tolist() == [True, False, False, False, False]
    # keep variables and tier C are never decoded
    assert out['u03'].tolist() == [99, 1, 99, 99, 1]
    assert out['hours'].tolist() == [888, 7, 98, 8, 9]
    assert sorted(mask.columns) == ['q03a', 'v03']
    by = {(r['variable'], r['code']): (r['tier'], r['cells']) for r in reports}
    assert by == {('q03a', 99999): ('A', 1), ('q03a', 999): ('B', 1),
                  ('v03', 999999): ('B', 1), ('hours', 888): ('C', 1)}


def test_decode_reads_the_raw_frame_once(tree):
    # The when: companion is read before anything is decoded, and a cell
    # equal to the code in another variable is not touched.
    raw = _raw()
    out, _, _ = mc.decode(raw, 'Testland', _FILE)
    assert raw['q03a'].tolist()[:3] == [999.0, 999.0, 99999.0]  # input unchanged
    assert out['u03'].eq(99).sum() == 3


def test_decode_label_text_in_a_decode_variable(tree):
    raw = _raw().astype({'q03a': object})
    raw.loc[2, 'q03a'] = 'non déclaré'          # from_dta substitutes the label
    out, _, reports = mc.decode(raw, 'Testland', _FILE)
    assert pd.isna(out.loc[2, 'q03a'])
    assert any(r['site'] == 'decode-label' and r['code'] == 99999 for r in reports)


def test_when_in_label_mode(tree):
    raw = _raw().astype({'u03': object})
    raw.loc[[0, 2, 3], 'u03'] = 'manquant'
    out, _, _ = mc.decode(raw, 'Testland', _FILE)
    assert out['q03a'].isna().tolist() == [True, False, True, False, True]


def test_when_variable_absent_is_refused(tree):
    with pytest.raises(mc.MissingCodeConfigError):
        mc.decode(_raw().drop(columns='u03'), 'Testland', _FILE)


def test_a_labelled_code_in_the_curated_file_is_refused(tree):
    cur = tree / 'Testland' / '_' / mc.CURATED_FILE
    cur.write_text(cur.read_text().replace('codes: [999]\n', 'codes: [99999]\n', 1))
    mc._load_country.cache_clear()
    with pytest.raises(mc.MissingCodeConfigError):
        mc.country_specs('Testland')


def test_served_value(tree):
    cur = tree / 'Testland' / '_' / mc.CURATED_FILE
    cur.write_text(cur.read_text().replace('codes: [999999]\n',
                                           'codes: [999999]\n    served: Unknown\n'))
    mc._load_country.cache_clear()
    out, _, _ = mc.decode(_raw(), 'Testland', _FILE)
    assert out['v03'].tolist() == ['Unknown', 10, 20, 30, 40]


def test_unrelated_file_is_untouched(tree):
    raw = _raw()
    out, mask, reports = mc.decode(raw, 'Testland', 'other.dta')
    assert out is raw and mask is None and reports == []


def _put_source(tree, monkeypatch):
    path = tree / 'Testland' / _FILE
    path.parent.mkdir(parents=True)
    _raw().to_csv(path.with_suffix('.csv'), index=False)
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    return path.with_suffix('.csv')


def test_get_dataframe_decodes_and_native_reads_do_not(tree, monkeypatch):
    from lsms_library.local_tools import get_dataframe
    src = _put_source(tree, monkeypatch)
    (tree / 'Testland' / '_' / mc.GENERATED_FILE).write_text(
        textwrap.dedent(_TIER_A).replace('ali_p2.dta', 'ali_p2.csv'))
    (tree / 'Testland' / '_' / mc.CURATED_FILE).write_text(
        textwrap.dedent(_CURATED).replace('ali_p2.dta', 'ali_p2.csv'))
    mc._load_country.cache_clear()
    with pytest.warns(mc.SuspectCodeWarning):
        df = get_dataframe(src)
    assert df['q03a'].isna().sum() == 3
    raw = get_dataframe(src, missing_codes=False)
    assert raw['q03a'].isna().sum() == 1 and raw['v03'].iloc[0] == 999999


def test_reports_in_a_table_call_are_filed_under_it(tree):
    @mc.table_scope('Testland', 'food_acquired')
    def call():
        mc.record(mc.decode(_raw(), 'Testland', _FILE)[2])
    call()
    got = mc.missing_code_reports('Testland', 'food_acquired')
    assert {r['wave'] for r in got} == {'2011-12'} and len(got) == 4
    assert mc._PENDING == []


def test_script_reads_are_stamped_into_every_write(tree, tmp_path, monkeypatch):
    from lsms_library import local_tools as lt
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    monkeypatch.setattr(mc, '_in_country_script', lambda: True)
    mc.record(mc.decode(_raw(), 'Testland', _FILE)[2])
    assert len(mc._PENDING) == 4 and mc.missing_code_reports() == []
    out = tmp_path / 'data' / 'Testland' / '2011-12' / '_' / 'food_acquired.parquet'
    out.parent.mkdir(parents=True)
    lt.to_parquet(pd.DataFrame({'x': [1]}), out, absolute_path=True)
    second = out.with_name('other.parquet')
    lt.to_parquet(pd.DataFrame({'x': [1]}), second, absolute_path=True)
    assert len(lt.read_parquet_missing_code_audit(second)) == 4   # a second output too
    stamp = lt.read_parquet_missing_code_audit(out)
    assert len(stamp) == 4 and {r['table'] for r in stamp} == {'food_acquired'}
    mc._clear_missing_code_reports()
    mc.replay_missing_code_audit(stamp, 'Testland', 'food_acquired', waves=['2014-15'])
    assert mc.missing_code_reports() == []
    mc.replay_missing_code_audit(stamp, 'Testland', 'food_acquired', waves=['2011-12'])
    assert len(mc.missing_code_reports()) == 4


def test_a_staged_or_private_root_output_is_stamped(tree, tmp_path, monkeypatch):
    # A Country fallback script writes to var/.lsms-country-script-*/ (the
    # parent publishes it), and a prepared make transaction to a private
    # build root: both carry the stamp (GH #1983; Nigeria crop_production
    # and plot_inputs lost theirs before this).
    from lsms_library import local_tools as lt
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    monkeypatch.setattr(mc, '_in_country_script', lambda: True)
    mc.record(mc.decode(_raw(), 'Testland', _FILE)[2])
    staged = (tmp_path / 'data' / 'Testland' / 'var' /
              (lt._COUNTRY_SCRIPT_PREFIX + 'x1') / 'crop_production.parquet')
    private = tmp_path / 'build' / 'Testland' / '2011-12' / '_' / 'crop_production.parquet'
    for out in (staged, private):
        out.parent.mkdir(parents=True)
        lt.to_parquet(pd.DataFrame({'x': [1]}), out, absolute_path=True)
        stamp = lt.read_parquet_missing_code_audit(out)
        assert len(stamp) == 4 and {r['table'] for r in stamp} == {'crop_production'}
    elsewhere = tmp_path / 'build' / 'Nowhere' / '2011-12' / '_' / 'x.parquet'
    elsewhere.parent.mkdir(parents=True)
    lt.to_parquet(pd.DataFrame({'x': [1]}), elsewhere, absolute_path=True)
    assert lt.read_parquet_missing_code_audit(elsewhere) is None


def test_a_stamp_written_in_a_call_holds_that_calls_reports(tree, tmp_path, monkeypatch):
    """GH #1983, decision 2026-12-18: a parquet written inside a table call is
    stamped with that call's reports, not with every report the process filed
    for the table -- which a later read would replay into its own frame."""
    from lsms_library import local_tools as lt
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    mc.file_report(_report(country='Testland', table='food_acquired', wave=None,
                           cells=1000))                  # an earlier call's read
    out = tmp_path / 'data' / 'Testland' / 'var' / 'food_acquired.parquet'
    out.parent.mkdir(parents=True)

    @mc.table_scope('Testland', 'food_acquired')
    def call():
        mc.file_report(_report(country='Testland', table='food_acquired', wave=None))
        lt.to_parquet(pd.DataFrame({'x': [1]}), out, absolute_path=True)
    call()
    stamp = lt.read_parquet_missing_code_audit(out)
    assert [r['cells'] for r in stamp] == [3]


def test_the_country_replays_are_out_of_every_build_fingerprint():
    """GH #1983, decision 2026-12-18 (the #908/#1040 read-gate pattern): the
    prepared-Make replay sits in its own excluded helper, not inline in the
    all-tables ``Country._aggregate_wave_data``, so a later edit to it moves
    no hash.  Measured with a no-op stash-probe: 0 of 456 table, 0 of 1,927
    wave and 0 of 40 btf hashes, against 456, 1,909 and 40 for the same edit
    inside ``_aggregate_wave_data``."""
    import inspect
    from lsms_library import _build_registry as br, country as C
    helpers = ('_replay_missing_code_stamp', '_replay_prepared_missing_codes')
    agg = inspect.unwrap(C.Country._aggregate_wave_data)
    names = {p.split('=', 1)[0] for p in br._closure_parts(agg, set())}
    # Non-vacuity: the walk reaches a fingerprinted callee beside them.  (It
    # named the grain replay until GH #1069 excluded that, 2026-12-20.)
    assert 'lsms_library.country._normalize_dataframe_index' in names
    for fn in helpers:
        assert f'lsms_library.country.{fn}' in br._EXCLUDED_CALLABLES
        assert f'lsms_library.country.{fn}' not in names
    src = inspect.getsource(agg)
    assert '_replay_prepared_missing_codes(' in src
    assert 'replay_missing_code_audit(' not in src


def test_the_prepared_make_replay_delivers_the_stamped_reports(tmp_path):
    """PR #2155 review, round 3, finding 3: the LSMS_BUILD_BACKEND=make
    route replays through ``_replay_prepared_missing_codes``.  Two stamped
    parquets (a transaction output and its published candidate) share one
    report; it is filed once, marked from_cache, under the serving country
    and table, and a report about a wave not served is left out."""
    import types
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq
    from lsms_library import country as C

    def stamped(name, reports):
        table = pa.Table.from_pandas(pd.DataFrame({'x': [1.0]}))
        meta = dict(table.schema.metadata or {})
        meta[mc.AUDIT_KEY] = mc.encode_audit(reports)
        path = tmp_path / name
        pq.write_table(table.replace_schema_metadata(meta), path)
        return path

    a = _report(country='Testland', table='crop_production', wave='2000', variable='q')
    b = _report(country='Testland', table='crop_production', wave='2001', variable='r')
    paths = [stamped('out.parquet', [a, b]), stamped('candidate.parquet', [a])]
    land = types.SimpleNamespace(name='Testland', waves=['2000', '2001'], wave_folder_map={})
    mc._clear_missing_code_reports()
    try:
        C._replay_prepared_missing_codes(land, 'crop_production', paths, ['2000'])
        got = mc.missing_code_reports('Testland', 'crop_production')
        assert [(r['wave'], r['variable'], r['cells'], r['from_cache']) for r in got] == \
            [('2000', 'q', 3, True)]
        assert mc.summary('Testland', 'crop_production')['Testland']['cells'] == 3
    finally:
        mc._clear_missing_code_reports()


def test_summary_and_feature_carrier():
    mc.file_report(_report(cells=5))
    mc.file_report(_report(tier='B', code=999, cells=2, meanings=('unknown', 'refusal')))
    s = mc.summary('Mali', 'food_acquired')
    assert s == {'Mali': {'scope': 'source files read', 'cells': 7, 'by_tier': {'A': 5, 'B': 2},
                          'by_meaning': {'missing': 5, 'unknown+refusal': 2},
                          'variables': 1}}
    assert mc.summary('Mali', 'food_acquired', waves=['2018-19']) is None
    assert mc.merge_attrs([{'missing_codes': s}, {}, {'missing_codes': {'Niger': {}}}]) \
        == {**s, 'Niger': {}}
    from lsms_library.feature import _ATTRS_CARRIERS
    assert 'missing_codes' in [c.name for c in _ATTRS_CARRIERS]


def test_a_cell_counts_once_in_the_summary():
    """PR #2155 review, finding 5: one file read for two waves, or once with
    value labels and once as codes, files the same cells twice.  The summary
    counts each ``(file, variable, code)`` once."""
    mc.file_report(_report(wave='2012Q3', cells=7))
    mc.file_report(_report(wave='2013Q1', cells=7))                  # same file, two rounds
    mc.file_report(_report(site='decode-label', cells=7))           # same cells, as labels
    mc.file_report(_report(code=98, meanings=('unknown',), cells=2))  # another code: counts
    mc.file_report(_report(variable='r', cells=4))                   # another variable: counts
    mc.file_report(_report(file='g.dta', cells=1))                   # another file: counts
    s = mc.summary('Mali', 'food_acquired')['Mali']
    assert s['cells'] == 7 + 2 + 4 + 1
    assert s['by_tier'] == {'A': 14}
    assert s['by_meaning'] == {'missing': 12, 'unknown': 2}
    assert s['variables'] == 3
    # An ambiguous label (two codes share its meaning) keys on its text, so
    # two different label texts with equal counts are two sets of cells.
    mc._clear_missing_code_reports()
    mc.file_report(_report(site='decode-label', code=None, label='DK', cells=3))
    mc.file_report(_report(site='decode-label', code=None, label="Don't know", cells=3))
    assert mc.summary('Mali', 'food_acquired')['Mali']['cells'] == 6
    assert len(mc.missing_code_reports('Mali', 'food_acquired')) == 2


def test_parallel_waves_relay_the_reports():
    from lsms_library import _parallel_waves as pw

    def build(wave):
        mc.file_report(_report(wave=wave))
        mc.record([dict(_report(wave=wave, code=98), table=None)])
        return True, None
    payload = pw._build_captured(build, '2014-15')
    mc._clear_missing_code_reports()
    pw.relay(payload, country='Mali', table='food_acquired')
    assert len(mc.missing_code_reports('Mali', 'food_acquired')) == 1
    assert len(mc.missing_code_reports('Mali')) == 2     # the direct read: table None


def test_a_table_call_summarises_its_own_reports():
    """GH #1983, decision 2026-12-18: a frame's summary describes the call
    that served it.  A nested table call shares the outer call's reports; a
    report filed earlier in the process, by another call, is not counted."""
    mc.file_report(_report(cells=1000, file='g.dta'))   # an earlier call's read
    seen = {}

    @mc.table_scope('Mali', 'food_acquired')
    def inner():
        mc.file_report(_report(cells=5))

    @mc.table_scope('Mali', 'food_expenditures')
    def outer():
        inner()
        seen['in call'] = (mc.has_reports('Mali', 'food_acquired'),
                           mc.summary('Mali', 'food_acquired'))

    outer()
    has, s = seen['in call']
    assert has and s['Mali']['cells'] == 5
    assert not mc.has_reports('Mali', 'food_acquired')       # outside any call
    assert mc.summary('Mali', 'food_acquired')['Mali']['cells'] == 1005  # the process log
    outer()
    assert seen['in call'][1] == s                            # a repeat call agrees


def test_a_relayed_wave_reaches_the_call_though_filed_before():
    """A wave built in a worker relays every report it filed, not a delta of
    the process log, so the parent's call counts a read the process had
    already filed in an earlier call."""
    from lsms_library import _parallel_waves as pw
    mc.file_report(_report())                    # the same read, earlier

    def build(wave):
        mc.file_report(_report(wave=wave))
        return True, None
    payload = pw._build_captured(build, '2014-15')
    assert len(payload['codes']) == 1
    seen = {}

    @mc.table_scope('Mali', 'food_acquired')
    def call():
        pw.relay(payload, country='Mali', table='food_acquired')
        seen['s'] = mc.summary('Mali', 'food_acquired')
    call()
    assert seen['s']['Mali']['cells'] == 3


def test_reporting_is_out_of_the_fingerprint_and_the_decode_is_in():
    from lsms_library import _build_registry as br, local_tools as lt
    names = {p.split('=', 1)[0] for p in br._closure_parts(lt.get_dataframe, set())}
    assert 'lsms_library.missing_codes.decode' in names
    assert 'lsms_library.missing_codes.tier_a_meanings' in names
    for fn in ('record', 'file_report', 'audit_for_write', 'replay_missing_code_audit',
               'summary', 'merge_attrs', '_pick_up_stamp', '_in_country_script',
               'wave_folders', '_outside', 'has_reports', '_warn_unmatched_label'):
        assert f'lsms_library.missing_codes.{fn}' in br._EXCLUDED_CALLABLES
        assert f'lsms_library.missing_codes.{fn}' not in names
    assert {'_MISSING_CODE_LEDGER', '_PENDING', '_SCOPE'} <= br._EXCLUDED_CONSTANTS


def test_niger_2011_12_unit_99_decision():
    """The shipped Niger entry: 999 is missing with unit 99, P2 only, for the
    own-production and gift counts.  The purchase count ms13q03a decodes 999 in
    any unit since the GH #2161 ruling (2026-12-21), so its entry has no
    condition."""
    file = '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p2.dta'
    mc._load_country.cache_clear()
    specs = mc.country_specs('Niger')
    assert {d.variable for d in specs[file].decisions if d.when} == {'ms13q04a', 'ms13q05a'}
    p1 = specs['2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p1.dta']
    assert not [d for d in p1.decisions if d.when]          # 999+99 is P2 only
    raw = pd.DataFrame({'ms13q03a': [999.0, 999.0, 99999.0, 12.0],
                        'ms13q03b': [99, 2, 1, 99],
                        'ms13q04a': [999.0] * 4, 'ms13q04b': [1] * 4,
                        'ms13q05a': [999.0] * 4, 'ms13q05b': [99, 99, 1, 1],
                        # every decision's variable must be in the frame (finding 2a)
                        'ms13q03c': [100.0] * 4, 'ms13q04c': [100.0] * 4,
                        'ms13q05c': [100.0] * 4})
    out, _, _ = mc.decode(raw, 'Niger', file)
    assert out['ms13q03a'].isna().tolist() == [True, True, True, False]    # GH #2161
    assert out['ms13q04a'].isna().tolist() == [False] * 4
    assert out['ms13q05a'].isna().tolist() == [True, True, False, False]


def test_a_direct_read_is_filed_under_no_table(tree):
    mc.record(mc.decode(_raw(), 'Testland', _FILE)[2])
    got = mc.missing_code_reports('Testland')
    assert len(got) == 4 and {r['table'] for r in got} == {None} and mc._PENDING == []


def test_a_wave_build_labels_its_reads():
    class _C:
        name = 'Testland'

    class _W:
        country = _C()
        year = '2008-09'

        @mc.wave_scope
        def grab_data(self, request):
            mc.record([dict(_report(country='Testland', file='2008-15/Data/x.dta', wave=None))])
    _W().grab_data('household_roster')
    (r,) = mc.missing_code_reports('Testland', 'household_roster')
    assert r['wave'] == '2008-09'


def test_a_label_that_is_not_a_wave_is_never_filtered_out():
    rows = [_report(wave='2008-15'), _report(wave='2010-11', code=98), _report(wave='2012-13', code=97)]
    mc.replay_missing_code_audit(rows, 'Mali', 'food_acquired', waves=['2012-13'],
                                 all_waves=['2008-09', '2010-11', '2012-13'])
    assert sorted(r['wave'] for r in mc.missing_code_reports()) == ['2008-15', '2012-13']
    assert mc.summary('Mali', 'food_acquired', waves=['2012-13'],
                      all_waves=['2008-09', '2010-11', '2012-13'])['Mali']['cells'] == 6


def test_a_folder_label_is_kept_only_for_a_wave_that_reads_it():
    # Nigeria: rounds 2010Q3/2011Q1 read folder 2010-11; a report labelled
    # with the folder belongs to a request for either round, and to no other.
    folders = {'2010Q3': '2010-11', '2011Q1': '2010-11', '2012Q3': '2012-13',
               '2013Q1': '2012-13'}
    rows = [_report(wave='2010-11'), _report(wave='2012-13', code=98),
            _report(wave='1999', code=97)]
    mc.replay_missing_code_audit(rows, 'Mali', 'food_acquired', waves=['2011Q1'],
                                 all_waves=folders)
    assert sorted(r['wave'] for r in mc.missing_code_reports()) == ['1999', '2010-11']
    assert mc.summary('Mali', 'food_acquired', waves=['2010Q3'],
                      all_waves=folders)['Mali']['cells'] == 6
    assert mc.summary('Mali', 'food_acquired', waves=['2013Q1'],
                      all_waves=folders)['Mali']['cells'] == 3    # '1999' only

    class _C:
        waves = ['2008-09', '2010-11', '2019-20']
        wave_folder_map = {'2008-09': '2008-15', '2010-11': '2008-15'}
    assert mc.wave_folders(_C()) == {'2008-09': '2008-15', '2010-11': '2008-15',
                                     '2019-20': '2019-20'}


def test_served_applies_only_to_its_decision(tree):
    cur = tree / 'Testland' / '_' / mc.CURATED_FILE
    cur.write_text(cur.read_text().replace('    when: {variable: u03, equals: 99}\n',
                                           '    when: {variable: u03, equals: 99}\n    served: -1\n'))
    mc._load_country.cache_clear()
    out, _, _ = mc.decode(_raw(), 'Testland', _FILE)
    assert out['q03a'].iloc[0] == -1 and pd.isna(out['q03a'].iloc[2])   # 99999 is tier A: NA


def test_locate_through_a_symlinked_root(tmp_path, monkeypatch):
    real = tmp_path / 'real' / 'Testland' / '2011-12'
    real.mkdir(parents=True)
    (tmp_path / 'link').symlink_to(tmp_path / 'real')
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(tmp_path / 'link'))
    assert mc.locate(real / 'Data' / 'x.dta') == ('Testland', '2011-12/Data/x.dta')
    assert mc.locate(tmp_path / 'link' / 'Testland' / 'y.dta') == ('Testland', 'y.dta')
    assert mc.locate(tmp_path / 'elsewhere.dta') is None


def test_a_file_with_keep_entries_and_a_decision_loads(tree):
    cur = tree / 'Testland' / '_' / mc.CURATED_FILE
    cur.write_text(cur.read_text().replace(f'file: {_FILE}\n    variable: hours',
                                           'file: keep_only.dta\n    variable: hours'))
    gen = tree / 'Testland' / '_' / mc.GENERATED_FILE
    gen.write_text(gen.read_text() + '  "keep_only.dta":\n    "hours": {role: keep, labels: 2, codes: {98: unknown}}\n')
    mc._load_country.cache_clear()
    assert mc.country_specs('Testland')['keep_only.dta'].decisions
