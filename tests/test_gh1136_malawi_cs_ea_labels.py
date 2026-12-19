"""Malawi: a cross-section EA carries its households' ``cs-YY-`` prefix (GH #1136).

Ruling (@ligon, 2026-12-11): "If we're already using a cs- prefix for
households, we should simply do the same for the EAs."  Read as one rule,
``v`` follows ``i``: Malawi's household prefix is round-scoped (``cs-17-`` /
``cs-19-`` / ``cs-24-`` on the cross-section halves of 2016-17, 2019-20 and
2024-25, through each wave's ``cs_i``, GH #1278), and an EA carries the prefix
exactly when its households do.  2004-05, 2010-11 and every IHPS panel EA stay
bare.  The IHS4 / IHS5 / IHS6 EA serials come from three independent sample
lists, so a bare id one of them shares with another, or with an IHS3 / IHPS
EA, names different EAs (Malawi/_/CONTENTS.org, "2026-12-11 -- v follows i").

The config tier needs no microdata.  The data tier builds the country tables
and is gated ``requires_s3``; like the other Malawi tests it asserts on counts,
never on ids (the CI logs are public).
"""
import ast
import importlib.util

import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root

MALAWI = countries_root() / 'Malawi'
PREFIX = {'2016-17': 'cs-17-', '2019-20': 'cs-19-', '2024-25': 'cs-24-'}
PANEL_COVER = {'2016-17': 'Panel/hh_mod_a_filt_16.dta',
               '2019-20': 'Panel/hh_mod_a_filt_19.dta',
               '2024-25': 'Panel/hh_mod_a_filt_24.dta'}
XS_COVER = 'Cross_Sectional/hh_mod_a_filt.dta'
# Where each mixed wave declares `v` from its two covers.
BLOCKS = {'2016-17': ['sample', 'cluster_features'],
          '2019-20': ['sample', 'cluster_features'],
          '2024-25': ['sample']}
SPEC = ['ea_id', {'mapping': 'cs_i'}]

requires_s3 = pytest.mark.requires_s3


def _info(wave):
    return yaml.safe_load((MALAWI / wave / '_' / 'data_info.yml').read_text())


def _block(info, table):
    """The block that reads the household cover (``df_main`` of a ``dfs:``)."""
    block = info[table]
    return block['df_main'] if 'dfs' in block else block


def _mapping(wave):
    spec = importlib.util.spec_from_file_location(
        f'malawi_{wave.replace("-", "_")}_mapping_1136',
        MALAWI / wave / '_' / 'mapping.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# --- config: v is labelled where i is, by the same formatter --------------

@pytest.mark.parametrize('wave, table', [(w, t) for w in BLOCKS for t in BLOCKS[w]])
def test_v_goes_through_cs_i_wherever_i_does(wave, table):
    """One formatter, so `i` and `v` cannot drift apart: the cross-section
    file labels both through `cs_i`; the Panel file overrides both back to
    its bare columns."""
    block = _block(_info(wave), table)
    files = block['file']
    assert files[0] == XS_COVER
    (panel_name, overrides), = files[1].items()
    assert panel_name == PANEL_COVER[wave]
    assert block['idxvars']['i'] == ['case_id', {'mapping': 'cs_i'}]
    declared = {**block.get('idxvars', {}), **block.get('myvars', {})}
    assert declared['v'] == SPEC, f'{wave} {table}: v is {declared["v"]!r}'
    assert overrides['v'] == 'ea_id', f'{wave} {table}: the Panel EA must stay bare'
    assert not str(overrides['i']).startswith('case_id')


@pytest.mark.parametrize('wave', sorted(PREFIX))
def test_cs_i_is_the_waves_prefix(wave):
    """The prefix `v` gets is the one `i` gets, because it is the same
    callable; this pins which prefix that is."""
    cs_i = _mapping(wave).cs_i
    assert cs_i(pd.Series(['10101018'])) == PREFIX[wave] + '10101018'


@pytest.mark.parametrize('wave', ['2004-05', '2010-11', '2013-14'])
def test_single_survey_waves_keep_a_bare_v(wave):
    """No household of these waves is prefixed, so neither is an EA."""
    info = _info(wave)
    for table in ('sample', 'cluster_features'):
        block = _block(info, table)
        declared = {**block.get('idxvars', {}), **block.get('myvars', {})}
        assert 'mapping' not in str(declared.get('v')), (wave, table)


def test_community_prices_2019_prefixes_only_its_ihs5_half():
    """2019-20 is the one Malawi community_prices wave with two halves; its
    script and the derivation's `inputs` callable must label them alike, or
    `derivation_inputs` stops joining the served rows."""
    spec = importlib.util.spec_from_file_location(
        'malawi_country_1136', MALAWI / '_' / 'malawi.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    inputs = {rel: cols.get('v_prefix', '') for rel, cols, _ in mod._CK_PRICE_SOURCES['2019-20']}
    assert inputs == {'Cross_Sectional/com_ck.dta': PREFIX['2019-20'],
                      'Panel/com_ck_19.dta': ''}
    for wave in ('2010-11', '2013-14'):
        assert all('v_prefix' not in cols for _, cols, _ in mod._CK_PRICE_SOURCES[wave])

    tree = ast.parse((MALAWI / '2019-20' / '_' / 'community_prices.py').read_text())
    pairs = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Tuple) and len(node.elts) == 2 and all(
                isinstance(e, ast.Constant) and isinstance(e.value, str) for e in node.elts):
            pairs[node.elts[0].value.removeprefix('../Data/')] = node.elts[1].value
    assert pairs == inputs

    block = mod._price_block(
        pd.DataFrame({'ea_id': ['101', None], 'com_ck00a': [1, 1], 'ckb': [5.0, 6.0],
                      'ckc': [None, None], 'ckd': [2, 2], 'cka': [1, 1]}),
        t='2019-20', **mod._CK_PRICE_SOURCES['2019-20'][0][1])
    assert block['v'].iloc[0] == 'cs-19-101'
    assert pd.isna(block['v'].iloc[1])


# --- data: the served tables -------------------------------------------------

@pytest.fixture(scope='module')
def malawi():
    import lsms_library as ll
    return ll.Country('Malawi')


def _build(malawi, table):
    try:
        return getattr(malawi, table)().reset_index()
    except FileNotFoundError as exc:  # pragma: no cover
        pytest.skip(f'Malawi {table} source unavailable: {exc}')


@requires_s3
def test_v_follows_i_in_sample(malawi):
    """Per wave: `v` carries the wave's prefix exactly when `i` does, and no
    other wave's prefix appears anywhere."""
    s = _build(malawi, 'sample')
    s['t'] = s['t'].astype(str)
    for wave, x in s.groupby('t'):
        i, v = x['i'].astype(str), x['v'].astype('string')
        n_null = int(v.isna().sum())
        assert n_null == 0, f'{wave}: {n_null} households with no v'
        p = PREFIX.get(wave)
        if p is None:
            n_pref = int(v.str.startswith('cs-').sum() + i.str.startswith('cs-').sum())
            assert n_pref == 0, f'{wave}: {n_pref} prefixed ids in a single-survey wave'
            continue
        n_disagree = int((i.str.startswith(p) != v.str.startswith(p)).sum())
        assert n_disagree == 0, f'{wave}: {n_disagree} households where v does not follow i'
        n_foreign = int((v.str.startswith('cs-') & ~v.str.startswith(p)).sum())
        assert n_foreign == 0, f'{wave}: {n_foreign} v carry another wave\'s prefix'


@requires_s3
def test_no_cluster_mixes_the_halves(malawi):
    """The point of the label: in a mixed wave no `v` holds households of
    both the cross-section and the panel (2016-17 had one before GH #1136)."""
    s = _build(malawi, 'sample')
    s['t'] = s['t'].astype(str)
    for wave, p in PREFIX.items():
        x = s[s['t'] == wave]
        xs = x['i'].astype(str).str.startswith(p)
        n_mixed = int(x.groupby('v')['i'].agg(
            lambda ids: ids.astype(str).str.startswith(p).nunique() > 1).sum())
        assert n_mixed == 0, f'{wave}: {n_mixed} clusters hold both halves'
        n_xs, n_panel = int(xs.sum()), int((~xs).sum())
        assert n_xs > 0 and n_panel > 0, f'{wave}: {n_xs} cross-section, {n_panel} panel'


@requires_s3
def test_community_prices_2019_v_is_a_sample_cluster(malawi):
    """`market=` and any (t, v) join reach community_prices through the
    cluster keyspace; every 2019-20 price cluster must be a served cluster."""
    cp = _build(malawi, 'community_prices')
    s = _build(malawi, 'sample')
    cv = set(cp.loc[cp['t'].astype(str) == '2019-20', 'v'].astype(str))
    sv = set(s.loc[s['t'].astype(str) == '2019-20', 'v'].astype(str))
    n_unknown = len(cv - sv)
    assert n_unknown == 0, f'{n_unknown} 2019-20 price clusters are not sample clusters'
    n_xs = sum(x.startswith(PREFIX['2019-20']) for x in cv)
    assert 0 < n_xs < len(cv), f'{n_xs} of {len(cv)} price clusters are IHS5'
