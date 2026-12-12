"""Malawi 2024-25 ``cluster_features``: the IHS6 cover, coordinate-free (GH #1275).

Ruling R23 (a), @ligon 2026-12-11: "Expose a coordinate-free IHS6-only
``cluster_features`` for the 806 EAs with consistent cover labels.  Retained
IHPS stays unmatched (``m=NA`` with the #1424 warning).  Sample membership and
weights are unchanged."

So the 2024-25 block reads the IHS6 cross-section cover alone, labels ``v``
through the wave's ``cs_i`` exactly as ``sample`` does (GH #1136), serves the
cover's Region / District / reside, and declares no coordinate: neither release
ships geovariables.  The retained IHPS EAs get no row, because the Panel
cover's labels are the household's current location and disagree within a
baseline EA (Malawi/_/CONTENTS.org, 2026-12-11 R23 entry).

The config tier needs no microdata.  The data tier builds the country tables
and is gated ``requires_s3``; it asserts on counts, never on ids.
"""
import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root

MALAWI = countries_root() / 'Malawi'
WAVE = '2024-25'
PREFIX = 'cs-24-'
XS_COVER = 'Cross_Sectional/hh_mod_a_filt.dta'

requires_s3 = pytest.mark.requires_s3


def _block():
    info = yaml.safe_load((MALAWI / WAVE / '_' / 'data_info.yml').read_text())
    return info['cluster_features']


# --- config --------------------------------------------------------------------

def test_the_block_reads_the_ihs6_cover_alone():
    """One file, no Panel override and no ``dfs:``: a retained IHPS EA cannot
    reach the table, and nothing is merged."""
    block = _block()
    assert block['file'] == XS_COVER
    assert 'dfs' not in block


def test_v_follows_i_through_cs_i_as_in_sample():
    """The same spec ``sample`` uses, so the two tables name the IHS6 EAs alike."""
    block = _block()
    info = yaml.safe_load((MALAWI / WAVE / '_' / 'data_info.yml').read_text())
    assert block['idxvars']['i'] == ['case_id', {'mapping': 'cs_i'}]
    assert block['idxvars']['v'] == ['ea_id', {'mapping': 'cs_i'}]
    assert info['sample']['myvars']['v'] == block['idxvars']['v']


def test_recorded_labels_only_and_no_coordinate():
    """Region / District / Rural as the older waves serve them; no Latitude or
    Longitude, and nothing constructed."""
    assert _block()['myvars'] == {'Region': 'region', 'District': 'district', 'Rural': 'reside'}


def test_coordinates_are_not_made_optional_for_one_wave():
    """The country scheme still requires the coordinates (other waves serve
    them); 2024-25 lacks them as 2004-05 does, and Site B reports it."""
    scheme = yaml.safe_load((MALAWI / '_' / 'data_scheme.yml').read_text())
    cols = scheme['Data Scheme']['cluster_features']
    for col in ('Latitude', 'Longitude'):
        spec = cols[col]
        assert not (isinstance(spec, dict) and spec.get('optional')), col


# --- data ----------------------------------------------------------------------

@pytest.fixture(scope='module')
def served():
    import lsms_library as ll
    c = ll.Country('Malawi')
    try:
        cf = c.cluster_features(waves=[WAVE]).reset_index()
        s = c.sample(waves=[WAVE]).reset_index()
    except FileNotFoundError as exc:  # pragma: no cover
        pytest.skip(f'Malawi {WAVE} source unavailable: {exc}')
    return cf, s


@requires_s3
def test_806_ihs6_clusters_with_one_label_each(served):
    cf, _ = served
    v = cf['v'].astype(str)
    assert len(cf) == 806 and v.is_unique
    assert int((~v.str.startswith(PREFIX)).sum()) == 0
    for col in ('Region', 'District', 'Rural'):
        assert int(cf[col].isna().sum()) == 0, col
    for col in ('Latitude', 'Longitude'):
        if col in cf:
            assert cf[col].isna().all(), col


@requires_s3
def test_the_clusters_are_samples_ihs6_clusters_and_no_ihps_one(served):
    """Every IHS6 cluster of ``sample`` has a row; the 51 retained IHPS EAs
    (bare ``v``) have none, by ruling."""
    cf, s = served
    sv = set(s['v'].astype(str))
    ihs6 = {x for x in sv if x.startswith(PREFIX)}
    assert set(cf['v'].astype(str)) == ihs6
    assert len(sv - ihs6) == 51
