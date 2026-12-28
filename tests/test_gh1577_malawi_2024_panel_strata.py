"""Malawi 2024-25: the IHPS design stratum, one spelling, and ``ihps_strata`` (GH #1577).

Ruling (@ligon, 2026-12-11, "serve correct panel stratum"): an IHPS panel
household is served the panel cover's own six-class region x urban/rural
stratum, as its value labels decode it, and the panel path never passes
through the ``district`` table.  In 2024-25 that is the Panel file's
``strata`` override in the ``sample`` block: it gives the 1,948 retained
households the six strata, while every IHS6 household, the 815 refreshment
interviews included, keeps the IHS6 district (Malawi/_/CONTENTS.org, "The
IHPS design stratum").  Nothing pinned the override until the MW7 review
(nit 2): deleting it served the district again and no test failed.

One spelling (ruling @ligon 2026-12-12, "regularize spellings of strata"):
the file's ``North_Urban`` ... ``South_Rural`` are served in 2013-14's
spelling, ``North - Urban`` ... ``South - Rural`` (with ``Center``). The
2026-12-27 ruling moves the lookup to the country strata table. The
wave still refuses unexpected source spellings before that lookup.

Ruling B (c) (@ligon 2026-12-12): ``ihps_strata`` carries the same recorded
stratum on all 2,763 IHPS 2024 households -- the rows ``ihps_weight`` is on
-- so the IHPS 2024 cross-section's design can be rebuilt; the 815
refreshment households keep the IHS6 district in ``strata``.

The config tier needs no microdata; the data tier is gated ``requires_s3``
and asserts on counts and on the six class labels, never on household ids.
"""
import pandas as pd
import pytest
import yaml

from lsms_library import Country, local_tools
from lsms_library.local_tools import format_id
from lsms_library.paths import countries_root

MALAWI = countries_root() / 'Malawi'
WAVE = '2024-25'
PANEL_COVER = 'Panel/hh_mod_a_filt_24.dta'
# 2013-14's spelling (pool run mwa-measure-1, 2026-12-12).
CLASSES = {f'{r} - {u}' for r in ('North', 'Center', 'South') for u in ('Urban', 'Rural')}
# As the 2024-25 Panel file's value labels spell them (pool run mw24r23-stratacheck-1).
FILE_CLASSES = {f'{r}_{u}' for r in ('North', 'Center', 'South') for u in ('Urban', 'Rural')}
FOLD = ['strata', {'mappings': ['strata', 'Alternate Spelling', 'Preferred Label']}]

requires_s3 = pytest.mark.requires_s3


def _sample_block():
    return yaml.safe_load((MALAWI / WAVE / '_' / 'data_info.yml').read_text())['sample']


def _read(monkeypatch, wave, field, labels, *, panel=True):
    """Exercise the file override, formatter and table with an invented cover."""
    plan = wave.column_mapping('sample', wave.resources['sample'])
    file = PANEL_COVER if panel else 'Cross_Sectional/hh_mod_a_filt.dta'
    source = 'strata' if panel else 'district'
    frame = pd.DataFrame({'id': range(1, len(labels) + 1), source: labels})
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda *a, **kw: frame.copy())
    spec = plan[file]['myvars'][field]
    return local_tools.df_data_grabber(file, {'i': 'id'}, **{field: spec})[field]


def test_panel_file_overrides_strata_with_its_own_column_folded():
    (panel, overrides), = _sample_block()['file'][1].items()
    assert panel == PANEL_COVER
    # Its own `strata`, through the spelling fold only: no `district` mapping.
    assert overrides.get('strata') == FOLD


def test_ihps_strata_is_read_from_the_panel_file_only():
    """The IHS6 cover has a `strata` variable of its own (pool run
    mwa-measure4-1): a myvars entry would read it on every IHS6 row."""
    (_, overrides), = _sample_block()['file'][1].items()
    assert overrides.get('ihps_strata') == FOLD
    assert 'ihps_strata' not in _sample_block()['myvars']


def test_ihs6_households_keep_the_district():
    assert _sample_block()['myvars']['strata'] == [
        'district', {'mappings': ['district', 'Alternate Spelling', 'Preferred Label']}]


@pytest.mark.parametrize('field', ['strata', 'ihps_strata'])
def test_the_fold_is_one_to_one_onto_2013_14_spelling(monkeypatch, field):
    country = Country('Malawi', preload_panel_ids=False)
    table = country.categorical_mapping['strata']
    spelling = table.set_index('Alternate Spelling', verify_integrity=True)['Preferred Label']
    assert set(spelling.index) == FILE_CLASSES
    labels = sorted(FILE_CLASSES)
    out = _read(monkeypatch, country[WAVE], field, labels + [pd.NA, None, float('nan')])
    served = dict(zip(labels, out.iloc[:6]))
    assert served == spelling.to_dict()
    assert set(served.values()) == CLASSES and len(set(served.values())) == 6
    assert all(served[label].replace(' - ', '_') == label for label in served)
    assert len(out) == 9 and out.iloc[6:].isna().all()


@pytest.mark.parametrize('field', ['strata', 'ihps_strata'])
def test_the_fold_refuses_an_unknown_label_and_not_as_a_builtin(monkeypatch, field):
    wave = Country('Malawi', preload_panel_ids=False)[WAVE]
    for label in ('Central_Urban', 'North - Urban', 'Mzimba', 'North_urban', 'South_Rural ', 'North'):
        with pytest.raises(Exception) as info:
            _read(monkeypatch, wave, field, [label])
        # Never a builtin a fallback handler could read as absence.
        assert type(info.value).__name__ == 'IhpsStratumSpellingError'
        assert not isinstance(info.value, (ValueError, KeyError, RuntimeError))


def test_the_resolved_table_controls_both_fields_but_no_ihs6_district(monkeypatch):
    wave = Country('Malawi', preload_panel_ids=False)[WAVE]
    tables = wave.categorical_mapping.copy()
    table = tables['strata'].copy()
    table.loc[table['Alternate Spelling'].eq('North_Urban'), 'Preferred Label'] = 'Test spelling'
    tables['strata'] = table
    monkeypatch.setattr(type(wave), 'categorical_mapping', property(lambda self: tables))
    for field in ('strata', 'ihps_strata'):
        assert _read(monkeypatch, wave, field, ['North_Urban']).tolist() == ['Test spelling']
    got = _read(monkeypatch, wave, 'strata', ['Mzimba', 'Nkhatabay', None], panel=False)
    assert got.iloc[:2].tolist() == ['Mzimba', 'Nkhata Bay']
    assert pd.isna(got.iloc[2])


def test_the_panel_columns_stay_missing_without_a_stratum_source(monkeypatch):
    wave = Country('Malawi', preload_panel_ids=False)[WAVE]
    plan = wave.column_mapping('sample', wave.resources['sample'])[PANEL_COVER]['myvars']
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda *a, **kw: pd.DataFrame({'id': [1, 2]}))
    columns = {field: plan[field] for field in ('strata', 'ihps_strata')}
    got = local_tools.df_data_grabber(PANEL_COVER, {'i': 'id'}, missing_ok=True, **columns)
    assert len(got) == 2 and got.isna().all().all()


def test_the_hook_moves_ihps_strata_with_the_id_and_weight():
    import ast
    tree = ast.parse((MALAWI / WAVE / '_' / 'mapping.py').read_text())
    hook, = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'sample']
    moved = [ast.literal_eval(n.iter) for n in ast.walk(hook) if isinstance(n, ast.For)]
    assert moved == [('ihps_hhid', 'ihps_weight', 'ihps_strata')]


def test_ihps_strata_is_declared_optional():
    scheme = yaml.safe_load((MALAWI / '_' / 'data_scheme.yml').read_text())
    assert scheme['Data Scheme']['sample']['ihps_strata'] == {'type': 'str', 'optional': True}


@pytest.fixture(scope='module')
def sample_2024():
    import lsms_library as ll
    try:
        return ll.Country('Malawi').sample(waves=[WAVE]).reset_index()
    except FileNotFoundError as exc:  # pragma: no cover
        pytest.skip(f'Malawi {WAVE} source unavailable: {exc}')


@requires_s3
def test_retained_households_are_served_the_six_design_strata(sample_2024):
    s = sample_2024
    retained = ~s['i'].astype(str).str.startswith('cs-24-')
    assert int(retained.sum()) == 1948
    strata = s.loc[retained, 'strata'].astype('string')
    assert int(strata.isna().sum()) == 0
    assert set(strata) == CLASSES
    # A recorded value: no derivation key on any 2024-25 row.
    if 'Derivation' in s:
        assert int(s['Derivation'].notna().sum()) == 0


@requires_s3
def test_ihs6_rows_never_carry_a_design_stratum(sample_2024):
    s = sample_2024
    ihs6 = s['i'].astype(str).str.startswith('cs-24-')
    assert int(ihs6.sum()) == 12888
    assert int(s.loc[ihs6, 'strata'].astype('string').isin(CLASSES | FILE_CLASSES).sum()) == 0
    # ... because they carry the IHS6 district, the 815 refreshment interviews included
    same = s.loc[ihs6, 'strata'].astype('string') == s.loc[ihs6, 'District'].astype('string')
    assert int(same.sum()) == 12888


@requires_s3
def test_ihps_strata_is_on_exactly_the_ihps_weight_rows(sample_2024):
    s = sample_2024
    has_weight = s['ihps_weight'].notna()
    has_strata = s['ihps_strata'].notna()
    assert int(has_weight.sum()) == 2763
    assert (has_weight == has_strata).all()
    assert set(s.loc[has_strata, 'ihps_strata'].astype('string')) == CLASSES
    retained = ~s['i'].astype(str).str.startswith('cs-24-')
    assert (s.loc[retained, 'ihps_strata'].astype('string')
            == s.loc[retained, 'strata'].astype('string')).all()
    refresh = has_strata & ~retained
    assert int(refresh.sum()) == 815


@requires_s3
def test_both_panel_fields_match_the_released_label_by_interview(sample_2024):
    cover = local_tools.get_dataframe(MALAWI / WAVE / 'Data' / PANEL_COVER,
                                      columns=['case_id', 'y4_hhid', 'y5_hhid', 'strata', 'wt_cross'])
    source = cover.strata.astype('string')
    assert set(source) == FILE_CLASSES
    expected = source.str.replace('_', ' - ', regex=False).to_numpy()
    shared = cover.y4_hhid.map(format_id).isna()
    keys = cover.y5_hhid.map(format_id).where(~shared, 'cs-24-' + cover.case_id.map(format_id))
    rename = Country('Malawi').updated_ids[WAVE]
    keys = keys.map(lambda k: rename.get(k, k))
    matched = sample_2024.set_index('i').reindex(keys)
    counts = (keys.nunique(), matched.ihps_strata.eq(expected).sum(),
              matched.ihps_weight.eq(cover.wt_cross.to_numpy()).sum())
    assert counts == (2763, 2763, 2763)
    retained = (~shared).to_numpy()
    agreements = matched.strata.iloc[retained].eq(expected[retained]).sum()
    assert agreements == 1948


@requires_s3
def test_refresh_ihps_strata_is_the_panel_cover_through_the_ihs6_case_id(sample_2024):
    """Against the Panel cover itself, joined through its `case_id` (the IHS6
    key of a refreshment household, CONTENTS.org 2026-11-25)."""
    cover = local_tools.get_dataframe(str(MALAWI / WAVE / 'Data' / PANEL_COVER))
    refresh = cover['y4_hhid'].map(format_id).isna()
    assert int(refresh.sum()) == 815
    expected = pd.Series(
        cover.loc[refresh, 'strata'].astype(str).str.replace('_', ' - ', regex=False).to_numpy(),
        index=('cs-24-' + cover.loc[refresh, 'case_id'].map(format_id)).to_numpy())
    s = sample_2024.set_index('i')
    got = s.loc[expected.index, 'ihps_strata'].astype('string')
    assert got.notna().all()
    assert (got.to_numpy() == expected.to_numpy()).all()
    # ... while their `strata` stays the IHS6 district (ruling B (c))
    assert (s.loc[expected.index, 'strata'].astype('string')
            == s.loc[expected.index, 'District'].astype('string')).all()
