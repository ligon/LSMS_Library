"""PR #2155 review, findings 1, 2 and 8 (issue #1983).

1. A code a float32 column cannot hold is stored as its float32 neighbour
   (99889988 -> 99889984); ruling 1 counts that representation as the code.
2. A curated decision that can find nothing is refused: (a) its variable is
   absent from the file; (b) its code may be label text on a read that
   converts value labels, and the decision does not say what that text is.
8. ``load_decisions`` refuses ``codes: [true]``, strings, and a malformed top
   level with ``MissingCodeConfigError``, never a bare ``TypeError``.
"""
from __future__ import annotations

import textwrap
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc

_FILE = '2002/Data/demo.dta'
_EVIDENCE = """    evidence:
      - kind: documentation
        locator: synthetic
"""


def _tree(root: Path, tier_a: str, curated: str | None = None) -> Path:
    base = root / 'Testland' / '_'
    base.mkdir(parents=True, exist_ok=True)
    (base / mc.GENERATED_FILE).write_text(textwrap.dedent(tier_a))
    if curated is not None:
        (base / mc.CURATED_FILE).write_text(textwrap.dedent(curated))
    mc._load_country.cache_clear()
    return root


@pytest.fixture
def root(tmp_path, monkeypatch):
    croot = tmp_path / 'countries'
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(croot))
    mc._load_country.cache_clear()
    mc._clear_missing_code_reports()
    yield croot
    mc._load_country.cache_clear()
    mc._clear_missing_code_reports()


_TIER_A = f"""
schema: 1
files:
  "{_FILE}":
    "months": {{role: decode, labels: 1, codes: {{99889988: refusal}}}}
    "twin": {{role: decode, labels: 2, codes: {{99999998: refusal, 99999999: missing}}}}
    "half": {{role: decode, labels: 1, codes: {{2049: missing}}}}
    "kept": {{role: keep, labels: 6, codes: {{99889988: refusal}}}}
"""


# -- 1. float32 -------------------------------------------------------------

def _f32():
    return pd.DataFrame({
        'months': np.array([3, 99889984, 99889988, np.nan], dtype=np.float32),
        'twin': np.array([1e8, 1e8, 5, 6], dtype=np.float32),
        'half': np.array([2048, 7, 8, 9], dtype=np.float16),
        'kept': np.array([99889984, 1, 2, 3], dtype=np.float32),
    })


def test_a_float32_column_decodes_the_codes_float32_value(root):
    _tree(root, _TIER_A)
    raw = _f32()
    assert raw['months'].iloc[1] == raw['months'].iloc[2] == np.float32(99889984)
    out, _, reports = mc.decode(raw, 'Testland', _FILE)
    assert out['months'].isna().tolist() == [False, True, True, True]
    by = {(r['variable'], r['code']): r['cells'] for r in reports}
    assert by[('months', 99889988)] == 2
    # float16 cannot hold 2049 either; it stores 2048
    assert out['half'].isna().tolist() == [True, False, False, False]
    assert by[('half', 2049)] == 1
    # a keep variable is never decoded, whatever its precision
    assert out['kept'].tolist() == raw['kept'].tolist()


def test_two_codes_sharing_a_float32_value_decode_neither(root):
    # 99999998 and 99999999 are both 1e8 in float32, an ordinary number.
    _tree(root, _TIER_A)
    out, _, reports = mc.decode(_f32(), 'Testland', _FILE)
    assert out['twin'].notna().all()
    assert not [r for r in reports if r['variable'] == 'twin']


@pytest.mark.parametrize('dtype', ['float64', 'int64', 'Int64', 'Float64'])
def test_a_wider_column_holding_the_float32_value_is_left_alone(root, dtype):
    _tree(root, _TIER_A)
    raw = pd.DataFrame({'months': pd.array([99889984, 3], dtype=dtype),
                        'twin': [1, 2], 'half': [1, 2], 'kept': [1, 2]})
    out, mask, reports = mc.decode(raw, 'Testland', _FILE)
    assert out['months'].tolist() == [99889984, 3]
    assert mask is None and reports == []


@pytest.mark.parametrize('make', [
    lambda a: pd.Series(a, dtype='Float32'),
    lambda a: pd.Series(a, dtype=np.float32).astype('category'),
    lambda a: pd.Series(list(a.astype(np.float32)) + ['refusal'], dtype=object)[:len(a)],
])
def test_other_float32_carriers(root, make):
    _tree(root, _TIER_A)
    months = make(np.array([99889984.0, 3.0]))
    raw = pd.DataFrame({'months': months, 'twin': [1, 2], 'half': [1, 2], 'kept': [1, 2]})
    out, _, _ = mc.decode(raw, 'Testland', _FILE)
    assert out['months'].isna().tolist() == [True, False]


def test_a_listed_float32_value_keeps_its_own_report(root):
    # Mali lists 9999.900390625 beside 9999.9; those cells stay attributed to
    # the listed value, so the shipped reports do not move.
    _tree(root, _EMPTY_A, _curated().replace('codes: [97]',
                                             'codes: [9999, 9999.9, 9999.900390625]'))
    raw = pd.DataFrame({'q': np.array([9999.9, 9999, 1], dtype=np.float32), 'u': [1, 2, 3]})
    out, _, reports = mc.decode(raw, 'Testland', _FILE)
    assert out['q'].isna().tolist() == [True, True, False]
    assert sorted((r['code'], r['cells']) for r in reports) == [(9999, 1), (9999.900390625, 1)]


def test_get_dataframe_decodes_a_float32_stata_column(root, monkeypatch):
    """End to end through the Stata reader, which keeps float32."""
    from lsms_library.local_tools import get_dataframe
    _tree(root, _TIER_A)
    path = root / 'Testland' / _FILE
    path.parent.mkdir(parents=True)
    _f32().drop(columns='half').to_stata(path, write_index=False)
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    stored = get_dataframe(path, missing_codes=False)
    assert stored['months'].dtype == np.float32
    assert stored['months'].eq(np.float32(99889984)).sum() == 2
    for convert in (True, False):
        got = get_dataframe(path, convert_categoricals=convert)
        assert got['months'].isna().sum() == 3, convert


# -- 2a. a decision variable absent from its file ---------------------------

_CURATED_Q = f"""
decisions:
  - file: {_FILE}
    variable: q
    codes: [97]
    meaning: missing
    tier: B
{_EVIDENCE}"""


def test_a_decision_whose_variable_is_absent_is_refused(root):
    _tree(root, _TIER_A, _CURATED_Q)
    raw = _f32()
    with pytest.raises(mc.MissingCodeConfigError, match=r"'q' is not in the file"):
        mc.decode(raw, 'Testland', _FILE)
    # A case-only difference is the same variable, as before.
    out, _, _ = mc.decode(raw.assign(Q=[97, 1, 2, 3]), 'Testland', _FILE)
    assert out['Q'].isna().tolist() == [True, False, False, False]


@pytest.fixture
def fake_country(tmp_path, monkeypatch):
    """A synthetic country built through the real YAML path (GH #1281's fixture)."""
    from lsms_library import country as C
    from lsms_library.paths import countries_root, data_root
    croot, droot = tmp_path / 'countries', tmp_path / 'data'
    for k, v in {'LSMS_COUNTRIES_ROOT': croot, 'LSMS_DATA_DIR': droot,
                 'LSMS_ISSUES_LOG': tmp_path / 'issues.log', 'LSMS_BUILD_WORKERS': 1,
                 'LSMS_BUILD_BACKEND': 'dvc', 'LSMS_ALLOW_INTREE_SOURCES': 1}.items():
        monkeypatch.setenv(k, str(v))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()
    mc._load_country.cache_clear()

    def no_dvc(*args, **kwargs):
        raise C.DvcException('synthetic country has no DVC repository')

    monkeypatch.setattr(C, 'Repo', no_dvc)
    top = croot / 'Testland1983'
    (top / '_').mkdir(parents=True)
    (top / '_' / 'data_scheme.yml').write_text(
        "Country: Testland1983\nWaves: ['2000']\n"
        "Data Scheme:\n  facts:\n    index: (t, i)\n    x: float\n    y: float\n")
    (top / '2000' / '_').mkdir(parents=True)
    (top / '2000' / 'Data').mkdir()
    pd.DataFrame({'hhid': ['a', 'b'], 'source_x': [97.0, 3.0], 'source_y': [1.0, 2.0]}).to_csv(
        top / '2000' / 'Data' / 'facts.csv', index=False)
    (top / '2000' / '_' / 'data_info.yml').write_text(
        "facts:\n  file: ../Data/facts.csv\n  idxvars:\n    i: hhid\n"
        "  myvars:\n    x: source_x\n    y: source_y\n")
    (top / '_' / mc.CURATED_FILE).write_text(
        "decisions:\n  - file: 2000/Data/facts.csv\n    variable: source_z\n"
        "    codes: [97]\n    meaning: missing\n    tier: B\n" + _EVIDENCE)
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            yield top, (lambda: C.Country('Testland1983', preload_panel_ids=False))
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()
        mc._load_country.cache_clear()


def test_the_refusal_reaches_the_caller_of_a_table(fake_country):
    """No handler on the build path reads the refusal as a failed build."""
    top, country = fake_country
    with pytest.raises(mc.MissingCodeConfigError, match='source_z'):
        country().facts()
    cur = top / '_' / mc.CURATED_FILE
    cur.write_text(cur.read_text().replace('source_z', 'source_x'))
    mc._load_country.cache_clear()
    assert country().facts()['x'].isna().tolist() == [True, False]


# -- 2b. a tier-B code that may be label text --------------------------------

def _labelled(read: str):
    """A unit-like variable: 97 is labelled "NR" (not tier A), 1 and 2 are units."""
    codes = pd.Series([97, 1, 2, 97, 5])
    if read == 'codes':
        return pd.DataFrame({'q': codes, 'u': [1, 1, 1, 2, 2]})
    return pd.DataFrame({'q': codes.astype(object).replace({97: 'NR', 1: 'Kg', 2: 'Tas'}),
                         'u': [1, 1, 1, 2, 2]})


def _curated(extra: str = '', when: bool = False) -> str:
    w = '    when: {variable: u, equals: 1}\n' if when else ''
    return f"""
decisions:
  - file: {_FILE}
    variable: q
    codes: [97]
    meaning: missing
    tier: B
{w}{extra}{_EVIDENCE}"""


_EMPTY_A = f"""
schema: 1
files:
  "{_FILE}":
    "z": {{role: keep, labels: 2, codes: {{-1: unknown}}}}
"""


def test_a_labelled_code_without_its_label_is_refused_on_a_label_read(root):
    _tree(root, _EMPTY_A, _curated())
    out, _, _ = mc.decode(_labelled('codes'), 'Testland', _FILE)       # code read: fine
    assert out['q'].isna().tolist() == [True, False, False, True, False]
    with pytest.raises(mc.MissingCodeConfigError, match='value_labels'):
        mc.decode(_labelled('labels'), 'Testland', _FILE)


@pytest.mark.parametrize('when', [False, True])
def test_a_declared_label_makes_the_two_reads_agree(root, when):
    _tree(root, _EMPTY_A, _curated('    value_labels: {97: NR}\n', when))
    by_codes, mask_c, rep_c = mc.decode(_labelled('codes'), 'Testland', _FILE)
    by_labels, mask_l, rep_l = mc.decode(_labelled('labels'), 'Testland', _FILE)
    assert by_codes['q'].isna().tolist() == by_labels['q'].isna().tolist() \
        == [True, False, False, not when, False]
    pd.testing.assert_frame_equal(mask_c, mask_l)
    assert [(r['site'], r['code'], r['cells']) for r in rep_l] == \
        [('decode-label', 97, 1 if when else 2)]
    assert rep_l[0]['label'] == 'NR'
    assert [(r['site'], r['code']) for r in rep_c] == [('decode', 97)]
    mc._clear_missing_code_reports()
    for r in rep_c + rep_l:
        mc.file_report(dict(r, table='t'), emit=False)
    assert mc.summary('Testland', 't')['Testland']['cells'] == (1 if when else 2)


def test_null_states_the_code_has_no_label(root):
    _tree(root, _EMPTY_A, _curated('    value_labels: {97: null}\n'))
    out, mask, _ = mc.decode(_labelled('labels'), 'Testland', _FILE)
    assert mask is None and out['q'].tolist()[0] == 'NR'


def test_a_wrong_stated_label_warns_and_names_the_text(root):
    # PR #2155 review, round 2, finding 4: the file labels 97 "NR" and the
    # decision says "N.R.".  Nothing is decoded on the label read; it warns.
    _tree(root, _EMPTY_A, _curated("    value_labels: {97: 'N.R.'}\n"))
    with pytest.warns(mc.ValueLabelWarning, match=r"'NR'") as caught:
        out, mask, _ = mc.decode(_labelled('labels'), 'Testland', _FILE)
    assert "'N.R.'" in str(caught[0].message) and 'code 97' in str(caught[0].message)
    assert mask is None and out['q'].tolist()[0] == 'NR'       # warns; serves as before


def test_a_right_or_unneeded_stated_label_does_not_warn(root):
    _tree(root, _EMPTY_A, _curated('    value_labels: {97: NR}\n'))
    with warnings.catch_warnings():
        warnings.simplefilter('error', mc.ValueLabelWarning)
        mc.decode(_labelled('labels'), 'Testland', _FILE)          # the label matches
        mc.decode(_labelled('codes'), 'Testland', _FILE)           # a code read
        _tree(root, _EMPTY_A, _curated("    value_labels: {97: 'N.R.'}\n"))
        # Code absent and every text tier A: nothing is unexplained.
        mc.decode(pd.DataFrame({'q': pd.Series([3, 'non déclaré'], dtype=object),
                                'u': [1, 1]}), 'Testland', _FILE)


def test_a_right_label_whose_code_is_absent_also_warns(root):
    # The stated text is right ("NR"), but this file holds no 97 at all.  A
    # label read cannot tell that from a wrong text, so the warning fires
    # here too (documented in the guide; no shipped decision has the key).
    _tree(root, _EMPTY_A, _curated('    value_labels: {97: NR}\n'))
    raw = pd.DataFrame({'q': pd.Series(['Kg', 'Tas', 5], dtype=object), 'u': [1, 1, 1]})
    with pytest.warns(mc.ValueLabelWarning, match="'Kg', 'Tas'"):
        out, mask, _ = mc.decode(raw, 'Testland', _FILE)
    assert mask is None


def test_a_numeric_match_outside_when_still_finds_the_code(root):
    # PR #2155 review, round 3, nit: ``found`` counts the code's numeric
    # cells, and is taken BEFORE the ``when:`` filter.  Here 97 sits as a
    # plain number where the unit is 2, so ``when: u == 1`` decodes nothing,
    # but the code is in the column and the stated label is not wrong.
    _tree(root, _EMPTY_A, _curated('    value_labels: {97: NR}\n', when=True))
    raw = pd.DataFrame({'q': pd.Series(['Kg', 'Tas', 97], dtype=object), 'u': [1, 1, 2]})
    with warnings.catch_warnings():
        warnings.simplefilter('error', mc.ValueLabelWarning)
        out, mask, _ = mc.decode(raw, 'Testland', _FILE)
    assert mask is None and out['q'].tolist() == ['Kg', 'Tas', 97]


def test_an_unlabelled_code_on_a_labelled_variable_is_matched_as_a_number(root):
    # Niger 2011-12 P2: the quantity carries one label (99999 "non declare",
    # tier A) and the decision's 999 is unlabelled.  No declaration needed.
    _tree(root, _EMPTY_A, _curated())
    raw = pd.DataFrame({'q': pd.Series([97, 1, 'non déclaré', 97], dtype=object),
                        'u': [1, 1, 1, 1]})
    out, _, reports = mc.decode(raw, 'Testland', _FILE)
    assert out['q'].isna().tolist() == [True, False, False, True]
    raw = pd.DataFrame({'q': pd.Series([3, 1, 'non déclaré', 4], dtype=object),
                        'u': [1, 1, 1, 1]})
    mc.decode(raw, 'Testland', _FILE)          # code absent, every text tier A: no refusal


# -- 8. load_decisions ------------------------------------------------------

@pytest.mark.parametrize('body', [
    '- not a mapping\n',
    '- file: f.dta\n  variable: q\n  codes: [97]\n',     # decisions: forgotten
    'decisions: {file: f}\n',
    _curated().replace('codes: [97]', 'codes: [true]'),
    _curated().replace('codes: [97]', 'codes: [NR]'),
    _curated().replace('codes: [97]', 'codes: [.nan]'),
    _curated().replace('codes: [97]', "codes: ['.a']"),
    _curated('    value_labels: {98: NR}\n'),
    _curated('    value_labels: [NR]\n'),
    _curated('    value_labels: {97: 5}\n'),
    _curated(when=True).replace('equals: 1', 'equals: true'),
])
def test_load_decisions_refuses(tmp_path, body):
    path = tmp_path / mc.CURATED_FILE
    path.write_text(textwrap.dedent(body))
    with pytest.raises(mc.MissingCodeConfigError):
        mc.load_decisions(path)


def test_load_decisions_reads_value_labels(tmp_path):
    path = tmp_path / mc.CURATED_FILE
    path.write_text(textwrap.dedent(_curated('    value_labels: {97.0: NR}\n')))
    (d,) = mc.load_decisions(path)
    assert d.codes == (97,) and d.value_labels == {97: 'NR'}


# -- the shipped decisions --------------------------------------------------

def _shipped():
    from lsms_library.paths import countries_root
    croot = Path(countries_root())
    for path in sorted(croot.glob(f'*/_/{mc.CURATED_FILE}')):
        for d in mc.load_decisions(path):
            yield path.parent.parent.name, croot / path.parent.parent.name / d.file, d


def _check_curated_file(country, path, d):
    sidecar = path.with_name(path.name + '.dvc')
    assert path.exists() or sidecar.exists(), (country, d.file)
    assert path.name in {p.name for p in path.parent.iterdir()} \
        or sidecar.name in {p.name for p in path.parent.iterdir()}, (country, d.file)
    assert not d.value_labels


def test_every_curated_decision_names_a_file_the_library_can_fetch():
    """Config only: a typo'd ``file:`` decodes nothing, silently.  Each file
    exists, or has the ``.dvc`` sidecar ``get_dataframe`` fetches through, at
    exactly that spelling (a case variant is a different key)."""
    # GH #2275. Check the main and secondary salary decisions separately.
    # Burkina Faso has two files per job in the second round.
    shipped = []
    salaries = []
    malawi = []
    for country, path, d in _shipped():
        if country in {'Burkina_Faso', 'Mali', 'Niger'} and d.variable in {'s04q43', 's04q58'}:
            _check_curated_file(country, path, d)
            assert d.codes == (9999,)
            salaries.append((country, d.variable))
        elif country == 'Malawi' and d.variable == 'hh_e25':
            _check_curated_file(country, path, d)
            assert d.codes == (9999,)
            assert d.tier == 'B' and d.meanings == ('missing',)
            assert d.pair == {'variable': 'hh_e26b', 'policy': 'keep'}
            malawi.append(d.file)
        else:
            shipped.append((country, path, d))
    assert sorted(malawi) == [
        '2016-17/Data/Cross_Sectional/hh_mod_e.dta',
        '2016-17/Data/Panel/hh_mod_e_16.dta',
        '2019-20/Data/Cross_Sectional/HH_MOD_E.dta',
        '2019-20/Data/Panel/hh_mod_e_19.dta',
    ]
    assert sorted(salaries) == sorted(
        (country, variable)
        for country, n in [('Burkina_Faso', 3), ('Mali', 2), ('Niger', 2)]
        for variable in ['s04q43', 's04q58'] for _ in range(n)
    )
    # (32 of them: Niger ECVMA parcels, GH #2361 to #2364, 2026-12-23.)
    # 44, plus 111 for GH #2161 (2026-12-21); less 5 where item 10 was applied
    # to Niger (2026-12-22: 9 removed, 4 added), plus 6 asset ages (2026-12-22);
    # plus 6 for GH #2187 (Niger ECVMA Section 1 areas, 2026-12-21, 2026-12-22);
    # less 2 Uganda CEB07 decisions and Nigeria's s8q4, served as recorded
    # (2026-12-22, evening); plus 6 Nigeria asset-age decisions (item I, the
    # same evening: 99, and 98 beside the owner code, in three files).
    # plus Niger as03bq05 98 (C/K, 2026-12-22).
    # plus Niger as02cq05a 998 for hid 15312 (C/K, 2026-12-22).
    # plus Niger ms07q04 98 (C/K, 2026-12-22).
    # less 6 Ethiopia hours-98 decisions, served as recorded (C/K, 2026-12-22).
    # plus 2 for GH #2214 (Mali 2014-15 s2d quantity and value, 2026-12-22).
    # plus 1 for GH #2352 (Nigeria 2012Q3 s7bq5a 999, 2026-12-24).
    # plus 3 for GH #2214 (a purchase payment s16bq09c of 9,999 in Togo 2018,
    # Benin 2021-22 and Senegal 2018-19, maintainer ruling 2026-12-24).
    # plus 2 for GH #2426 (Cote d'Ivoire 2018-19 s16bq03a 3,650 and s16bq09a 3,600,
    # the gram fillers, maintainer ruling 2026-12-24).
    # plus 2 for GH #2395 (Niger ECVMA input payments, 2026-12-24).
    # Mali EAC-I 2014-15 adds nine quantity and two payment decisions
    # under #2482. Both payment decisions describe the same variable.
    # GH #2391 adds gift quantity and value in the same EAC-I file.
    # plus 30 for GH #2219 (Niger: 14 CS07 community-price #1088 decisions,
    # 15 ECVMA crop_production #865/#1436/#1462/#1560 decisions, 1 EHCVM
    # 2021-22 plot_inputs #865 decision).
    # plus 6 for GH #2774 (Senegal 2021-22 s16a: five of non-family pay, one of
    # family days, rulings 2026-12-31).
    assert sorted((d.variable, d.codes) for country, _, d in shipped
                  if country == 'Senegal'
                  and d.file == '2021-22/Data/s16a_me_sen2021.dta') == [
        (f's16aq{cell}', (9999,)) for cell in ('37b_1', '39c_1', '41c_1', '43c_1', '43c_2', '43c_3')]
    assert sorted((d.variable, d.codes) for country, path, d in shipped
                  if country == 'Mali' and path.name == 'EACIS2D_p2.dta'
                  and d.variable.startswith('s2dq07')) == [
        ('s2dq07a', (9999,)), ('s2dq07c', (999999,))]
    # GH #2747, ledger §6. Both sold kg codes belong to one 16D decision.
    senegal_16d = [d for country, _, d in shipped
                   if country == 'Senegal' and d.file == '2021-22/Data/s16d_me_sen2021.dta']
    assert sorted((d.variable, d.codes) for d in senegal_16d) == [
        ('s16dq02a', (9999,)), ('s16dq03a', (9999,)), ('s16dq05a', (9999,)),
        ('s16dq05c', (9999, 999999)), ('s16dq06', (9999,)), ('s16dq13a', (9999,)),
    ]
    assert all(d.tier == 'B' and d.meanings == ('missing',) for d in senegal_16d)
    assert len(shipped) == 164 + 32 + 1 + 3 + 2 + 2 + 11 + 2 + 30 + 6 + 6
    for country, path, d in shipped:
        _check_curated_file(country, path, d)


@pytest.mark.requires_s3
def test_every_curated_decision_names_a_variable_of_its_file():
    from lsms_library.local_tools import get_dataframe
    seen: dict = {}
    for country, path, d in _shipped():
        if path not in seen:
            seen[path] = set(get_dataframe(path, convert_categoricals=False,
                                           missing_codes=False).columns)
        assert mc._column(pd.DataFrame(columns=sorted(seen[path])), d.variable), \
            (country, d.file, d.variable)


def _calls_separate_amount(py: Path) -> bool:
    import ast
    for node in ast.walk(ast.parse(py.read_text())):
        if isinstance(node, ast.Call):
            f = node.func
            if (isinstance(f, ast.Name) and f.id == 'separate_amount') or \
                    (isinstance(f, ast.Attribute) and f.attr == 'separate_amount'):
                return True
    return False


def test_a_separate_amount_pair_has_a_hook_that_separates_it():
    """PR #2155 review, round 2, finding 3.  ``pair: {policy: ...}`` is
    documentation: nothing in the library reads it, and the wave hook does the
    work.  So the two must agree, in both directions: every wave with a
    ``separate-amount`` decision has a ``_/*.py`` that calls
    ``separate_amount``, and every wave whose hook calls it declares one (a
    ``keep`` there would be a silent no-op)."""
    from lsms_library.paths import countries_root
    croot = Path(countries_root())
    declared = {(c, d.file.split('/')[0]) for c, _, d in _shipped()
                if d.pair and d.pair['policy'] == 'separate-amount'}
    hooked = {(py.parts[-4], py.parts[-3]) for py in croot.glob('*/*/_/*.py')
              if _calls_separate_amount(py)}
    country_hooked = {py.parts[-3] for py in croot.glob('*/_/*.py')
                      if _calls_separate_amount(py)}
    assert declared, 'no separate-amount decision: this test checks nothing'
    assert hooked <= declared, 'a hook separates amounts its wave does not declare'
    assert country_hooked <= {c for c, _ in declared}, country_hooked
    assert {(c, w) for c, w in declared if c not in country_hooked} <= hooked, \
        'a separate-amount decision whose wave has no hook calling separate_amount'


# -- derivation_inputs reads natively on every route (merge with #2147) ------

@pytest.mark.parametrize('waves, wave, takes_wave', [
    ('all', None, 'default'),      # GH #2147's bare call of an all-waves entry
    (['2018-19'], None, 'required'),
    ('all', '2018-19', 'required'),
    ('all', None, 'none'),
])
def test_derivation_inputs_read_natively_on_every_route(monkeypatch, waves, wave, takes_wave):
    import importlib
    from types import SimpleNamespace
    # `lsms_library.derivations` is shadowed on the package by a function.
    derivations = importlib.import_module('lsms_library.derivations')
    seen = []

    if takes_wave == 'default':
        def fn(wave=None):
            seen.append(mc._NATIVE.get()); return pd.DataFrame({'x': [1]})
    elif takes_wave == 'required':
        def fn(wave):
            seen.append(mc._NATIVE.get()); return pd.DataFrame({'x': [1]})
    else:
        def fn():
            seen.append(mc._NATIVE.get()); return pd.DataFrame({'x': [1]})

    monkeypatch.setattr(derivations, 'resolve_callable', lambda spec: fn)
    record = SimpleNamespace(inputs='x:y', waves=waves, key='::t::k')
    derivations.call_inputs(record, wave=wave)
    assert seen and all(seen)
    assert mc._NATIVE.get() is False
