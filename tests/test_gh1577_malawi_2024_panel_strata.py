"""Malawi 2024-25: retained IHPS households carry the IHPS design stratum (GH #1577).

Ruling (@ligon, 2026-12-11, "serve correct panel stratum"): an IHPS panel
household is served the panel cover's own six-class region x urban/rural
stratum, as its value labels decode it, and the panel path never passes
through the ``district`` table.  In 2024-25 that is the Panel file's
``strata: strata`` override in the ``sample`` block: it gives the 1,948
retained households ``North_Urban`` ... ``South_Rural`` (spelled as the file
spells them, ``Center_`` included, not folded to 2013-14's ``North - Urban``
or ``Central``), while every IHS6
household, the 815 refreshment interviews included, keeps the IHS6 district
(Malawi/_/CONTENTS.org, "The IHPS design stratum").  Nothing pinned the
override until the MW7 review (nit 2): deleting it served the district again
and no test failed.

The config tier needs no microdata; the data tier is gated ``requires_s3``
and asserts on counts and on the six class labels, never on household ids.
"""
import pytest
import yaml

from lsms_library.paths import countries_root

MALAWI = countries_root() / 'Malawi'
WAVE = '2024-25'
PANEL_COVER = 'Panel/hh_mod_a_filt_24.dta'
# As the Panel file's value labels spell them (pool run mw24r23-stratacheck-1, 2026-12-11).
CLASSES = {f'{r}_{u}' for r in ('North', 'Center', 'South') for u in ('Urban', 'Rural')}

requires_s3 = pytest.mark.requires_s3


def _sample_block():
    return yaml.safe_load((MALAWI / WAVE / '_' / 'data_info.yml').read_text())['sample']


def test_panel_file_overrides_strata_with_its_own_bare_column():
    (panel, overrides), = _sample_block()['file'][1].items()
    assert panel == PANEL_COVER
    # Bare: no `district` mapping on the panel path.
    assert overrides.get('strata') == 'strata'


def test_ihs6_households_keep_the_district():
    assert _sample_block()['myvars']['strata'] == [
        'district', {'mappings': ['district', 'Alternate Spelling', 'Preferred Label']}]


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


@requires_s3
def test_ihs6_rows_never_carry_a_design_stratum(sample_2024):
    s = sample_2024
    ihs6 = s['i'].astype(str).str.startswith('cs-24-')
    assert int(ihs6.sum()) == 12888
    assert int(s.loc[ihs6, 'strata'].astype('string').isin(CLASSES).sum()) == 0
    # ... because they carry the IHS6 district, the 815 refreshment interviews included
    same = s.loc[ihs6, 'strata'].astype('string') == s.loc[ihs6, 'District'].astype('string')
    assert int(same.sum()) == 12888
