"""Malawi 2016-17 / 2019-20: the IHPS design stratum carried forward (GH #1577 ruling A (a)).

Ruling (@ligon, 2026-12-12): the IHPS panel rows of ``sample()`` in 2016-17
and 2019-20 -- whose covers ship no stratum -- get the 2013-14 six-class
design stratum (``stratum`` of ``HH_MOD_A_FILT_13.dta``) of their EA, a
REGISTERED derivation, ``Malawi::sample::ihps-stratum-by-baseline-ea``,
stamped in ``Derivation``.  The IHS4 / IHS5 cross-section rows keep the
recorded district.  A panel EA with no single 2013-14 stratum is refused,
with no fallback.

Ruling "Fix v and stratum" (@ligon, 2026-12-12): the EA is the household's
DRAW EA, the first 8 digits of ``case_id``, and where the released ``ea_id``
differs -- one 2019-20 row, household 312011040112 -- ``v`` is the draw EA,
a second registered derivation, ``Malawi::sample::ihps-v-draw-ea``, whose key
rides beside the stratum's (``derivations.MULTI_SEP``).  The guard is on
identity: any other set of corrected ``(case_id, panel id)`` pairs is refused,
even at the same count.

Three tiers: config (YAML, registry, source text), unit (the hook on an
invented frame and an invented 2013-14 cover; no microdata), and served
(``requires_s3``: counts and class labels; the one household id asserted is
the corrected household's, which is what the identity guard pins).  The
served oracle is 2013-14's OWN served ``sample()``, not the registry's
``inputs`` callable, which shares the function under test.
"""
import ast
import importlib.util

import pandas as pd
import pytest
import yaml

from lsms_library import local_tools
from lsms_library.paths import countries_root

MALAWI = countries_root() / 'Malawi'
KEY = 'Malawi::sample::ihps-stratum-by-baseline-ea'
V_KEY = 'Malawi::sample::ihps-v-draw-ea'
CARRIED = {'2016-17': 2508, '2019-20': 3178}
# The corrected households, by identity: (case_id, the wave's own panel id).
CORRECTED = {'2016-17': frozenset(), '2019-20': frozenset({('312011040112', '2197-001')})}
# The same guard for the invented frames below: their second household.
SYNTHETIC = {'2016-17': frozenset(), '2019-20': frozenset({('202020200002', '0002-001')})}
CLASSES = {f'{r} - {u}' for r in ('North', 'Center', 'South') for u in ('Urban', 'Rural')}
BASELINE = '../../2013-14/Data/HH_MOD_A_FILT_13.dta'

requires_s3 = pytest.mark.requires_s3


def _has(derivation, key):
    """Rows whose ``Derivation`` holds *key*, alone or among ``MULTI_SEP``-joined
    keys; a missing value holds none (so an all-NA column is all False)."""
    from lsms_library.derivations import MULTI_SEP
    return derivation.map(
        lambda v: (not pd.isna(v)) and key in str(v).split(MULTI_SEP)).astype(bool)


def _malawi_module():
    spec = importlib.util.spec_from_file_location('_t1577_malawi', MALAWI / '_' / 'malawi.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# -- config ------------------------------------------------------------------

@pytest.mark.parametrize('wave', sorted(CARRIED))
def test_the_baseline_cover_is_declared_so_its_sidecar_is_hashed(wave):
    block = yaml.safe_load((MALAWI / wave / '_' / 'data_info.yml').read_text())['sample']
    assert block['ihps_2013_stratum'] == {'file': BASELINE}
    declared = set(local_tools._collect_file_paths_from_block(block))
    assert BASELINE in declared
    (_, overrides), = block['file'][1].items()
    assert overrides['_ihps_case_id'] == 'case_id'      # the draw-EA helper
    assert overrides['v'] == 'ea_id'                    # corrected by the hook, not here
    target = (MALAWI / wave / 'Data' / BASELINE).resolve()
    assert target == (MALAWI / '2013-14' / 'Data' / 'HH_MOD_A_FILT_13.dta').resolve()
    assert target.with_name(target.name + '.dvc').exists()
    # The cross-section rows keep the district.
    assert block['myvars']['strata'] == [
        'district', {'mappings': ['district', 'Alternate Spelling', 'Preferred Label']}]


@pytest.mark.parametrize('wave', sorted(CARRIED))
def test_the_wave_hook_is_a_thin_caller_of_the_country_rule(wave):
    tree = ast.parse((MALAWI / wave / '_' / 'mapping.py').read_text())
    hook, = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'sample']
    calls = [n.func.id for n in ast.walk(hook)
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)]
    assert calls == ['_carry_ihps_stratum']


@pytest.mark.parametrize('wave', ['2004-05', '2010-11', '2013-14', '2024-25'])
def test_no_other_wave_carries_the_stratum(wave):
    path = MALAWI / wave / '_' / 'mapping.py'
    text = path.read_text() if path.exists() else ''
    assert 'carry_ihps_stratum' not in text
    info = (MALAWI / wave / '_' / 'data_info.yml').read_text()
    assert 'ihps_2013_stratum' not in info


def test_the_registry_entry():
    from lsms_library.derivations import derivation_records, resolve_callable
    r = derivation_records('Malawi')[KEY]
    assert (r.table, r.waves, r.columns, r.rows) == (
        'sample', ['2016-17', '2019-20'], ['strata'], {'SampleComponent': 'IHPS'})
    assert set(r.bases) == {'questionnaire', 'derived-from-data', 'modelling-choice'}
    m = _malawi_module()
    assert m.IHPS_STRATUM_KEY == KEY
    assert resolve_callable(r.function).__name__ == 'derive_ihps_stratum_by_baseline_ea'
    assert resolve_callable(r.inputs).__name__ == 'inputs_ihps_stratum_by_baseline_ea'


def test_the_v_correction_is_registered():
    import lsms_library as ll
    from lsms_library.derivations import derivation_records, resolve_callable
    r = derivation_records('Malawi')[V_KEY]
    assert (r.table, r.waves, r.columns, r.rows) == ('sample', ['2019-20'], ['v'], {})
    assert set(r.bases) == {'questionnaire', 'derived-from-data', 'modelling-choice'}
    m = _malawi_module()
    assert m.IHPS_V_KEY == V_KEY
    assert m.IHPS_V_CORRECTIONS == CORRECTED
    assert resolve_callable(r.function).__name__ == 'derive_ihps_v_draw_ea'
    assert resolve_callable(r.inputs).__name__ == 'inputs_ihps_v_draw_ea'
    assert {KEY, V_KEY} <= set(ll.derivations('Malawi').index)


def test_only_the_panel_component_carries_the_stratum():
    from lsms_library.sampling import sampling_records
    records = sampling_records('Malawi')
    for wave in CARRIED:
        assert records[wave].strata_holds is None, wave
        parts = records[wave].served_strata_by_component
        assert parts["IHPS"]["derivation"] == KEY
        assert parts["IHS"]["holds"] == "geographic-proxy"
        assert "derivation" not in parts["IHS"]


# -- unit: the hook on invented frames -----------------------------------------

def _cover(rows):
    return pd.DataFrame(rows, columns=['ea_id', 'stratum'])


def _frame(wave='2016-17', released_v='20202020'):
    """Two IHPS rows and one IHS row; the second household's ``case_id`` puts
    it in EA 20202020, released in *released_v*."""
    idx = pd.MultiIndex.from_tuples(
        [(wave, '0001-001'), (wave, '0002-001'), (wave, 'cs-17-10101017')],
        names=['t', 'i'])
    return pd.DataFrame({'SampleComponent': ['IHPS', 'IHPS', 'IHS'],
                         'v': ['10101017', released_v, 'cs-17-10101017'],
                         'strata': ['Chitipa', 'Lilongwe', 'Chitipa'],
                         'District': ['Chitipa', 'Lilongwe', 'Chitipa'],
                         '_ihps_case_id': [101010170001.0, '202020200002', None]},
                        index=idx)


def _module(monkeypatch, cover):
    """The country module, reading *cover* and guarding the invented ids."""
    m = _malawi_module()
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda *a, **k: cover.copy())
    monkeypatch.setattr(m, 'IHPS_V_CORRECTIONS', SYNTHETIC)
    return m


def _run(monkeypatch, cover, frame=None):
    m = _module(monkeypatch, cover)
    return m, m.carry_ihps_stratum(_frame() if frame is None else frame, country_dir='/nowhere')


def test_panel_rows_take_their_eas_2013_14_stratum(monkeypatch):
    cover = _cover([(10101017, 'North - Rural'), (10101017, 'North - Rural'),
                    (20202020, 'Center - Urban'), (99999999, 'South - Urban')])
    m, out = _run(monkeypatch, cover)
    assert out['strata'].tolist() == ['North - Rural', 'Center - Urban', 'Chitipa']
    assert out['Derivation'].tolist()[:2] == [KEY, KEY]
    assert pd.isna(out['Derivation'].iloc[2])
    assert out['District'].tolist() == _frame()['District'].tolist()
    assert out['v'].tolist() == _frame()['v'].tolist()
    assert '_ihps_case_id' not in out.columns


def test_a_released_ea_other_than_the_draw_ea_is_corrected(monkeypatch):
    """2019-20 asserts one correction: the row's ``v`` and stratum become its
    draw EA's, and it carries both keys."""
    from lsms_library.derivations import MULTI_SEP
    cover = _cover([(10101017, 'North - Rural'), (20202020, 'South - Rural'),
                    (30303030, 'South - Urban')])
    m, out = _run(monkeypatch, cover, _frame('2019-20', released_v='30303030'))
    assert out['v'].tolist() == ['10101017', '20202020', 'cs-17-10101017']
    assert out['strata'].tolist() == ['North - Rural', 'South - Rural', 'Chitipa']
    assert out['Derivation'].iloc[1] == MULTI_SEP.join(sorted([KEY, V_KEY]))
    assert out['Derivation'].iloc[0] == KEY


@pytest.mark.parametrize('wave, released_v', [('2016-17', '30303030'),   # 1, asserted 0
                                              ('2019-20', '20202020'),   # 0, asserted 1
                                              ('2013-14', '20202020')])  # not a carried wave
def test_a_correction_count_other_than_the_asserted_one_is_refused(monkeypatch, wave, released_v):
    cover = _cover([(10101017, 'North - Rural'), (20202020, 'South - Rural'),
                    (30303030, 'South - Urban')])
    m = _module(monkeypatch, cover)
    with pytest.raises(m.IhpsStratumError) as info:
        m.carry_ihps_stratum(_frame(wave, released_v), country_dir='/nowhere')
    assert not isinstance(info.value, (ValueError, KeyError, RuntimeError))


def test_the_right_count_on_the_wrong_household_is_refused(monkeypatch):
    """The guard is on identity: one corrected row, as asserted, but the
    first household instead of the asserted second one.  The message names
    both the extra and the missing household."""
    cover = _cover([(10101017, 'North - Rural'), (20202020, 'South - Rural'),
                    (30303030, 'South - Urban')])
    m = _module(monkeypatch, cover)
    frame = _frame('2019-20', released_v='20202020')          # the asserted one stays
    frame.iloc[0, frame.columns.get_loc('v')] = '30303030'    # another one moves
    with pytest.raises(m.IhpsStratumError) as info:
        m.carry_ihps_stratum(frame, country_dir='/nowhere')
    assert "('101010170001', '0001-001')" in str(info.value)   # not asserted
    assert "('202020200002', '0002-001')" in str(info.value)   # asserted, not found


@pytest.mark.parametrize('row, value', [(1, '20202020002'), (1, None), (2, '101010170001')])
def test_a_bad_or_stray_case_id_is_refused(monkeypatch, row, value):
    """A panel ``case_id`` that is not 12 digits, or an IHS row carrying the
    Panel-only helper."""
    m = _module(monkeypatch, _cover([(10101017, 'North - Rural'), (20202020, 'Center - Urban')]))
    frame = _frame()
    frame.iloc[row, frame.columns.get_loc('_ihps_case_id')] = value
    with pytest.raises(m.IhpsStratumError):
        m.carry_ihps_stratum(frame, country_dir='/nowhere')


@pytest.mark.parametrize('cover', [
    _cover([(10101017, 'North - Rural')]),                                   # EA absent
    _cover([(10101017, 'North - Rural'), (20202020, 'Center - Urban'),
            (20202020, 'Center - Rural')]),                                  # two strata
    _cover([(10101017, 'North - Rural'), (20202020, None)]),                 # missing
])
def test_an_ea_without_one_stratum_is_refused(monkeypatch, cover):
    m = _malawi_module()
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda *a, **k: cover.copy())
    with pytest.raises(m.IhpsStratumError) as info:
        m.carry_ihps_stratum(_frame(), country_dir='/nowhere')
    assert '20202020' in str(info.value)
    assert not isinstance(info.value, (ValueError, KeyError, RuntimeError))


def test_a_prefixed_or_missing_panel_v_is_refused(monkeypatch):
    m = _malawi_module()
    cover = _cover([(10101017, 'North - Rural'), (20202020, 'Center - Urban')])
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda *a, **k: cover.copy())
    for v in ('cs-17-20202020', None):
        frame = _frame()
        frame.iloc[1, frame.columns.get_loc('v')] = v
        with pytest.raises(m.IhpsStratumError):
            m.carry_ihps_stratum(frame, country_dir='/nowhere')


# -- served --------------------------------------------------------------------

@pytest.fixture(scope='module')
def served():
    import lsms_library as ll
    try:
        return ll.Country('Malawi').sample().reset_index()
    except FileNotFoundError as exc:  # pragma: no cover
        pytest.skip(f'Malawi source unavailable: {exc}')


@requires_s3
@pytest.mark.parametrize('wave', sorted(CARRIED))
def test_the_key_is_on_exactly_the_panel_rows(served, wave):
    s = served[served['t'] == wave]
    panel = s['SampleComponent'].eq('IHPS').fillna(False).astype(bool)
    assert int(panel.sum()) == CARRIED[wave]
    keyed = _has(s['Derivation'], KEY)
    assert keyed[panel].all() and not keyed[~panel].any()
    assert int(_has(s['Derivation'], V_KEY).sum()) == len(CORRECTED[wave])
    assert s.loc[~panel, 'Derivation'].isna().all()
    assert not s.loc[panel, 'i'].astype(str).str.startswith('cs-').any()
    assert set(s.loc[panel, 'strata']) == CLASSES
    # The cross-section keeps the recorded district.
    assert (s.loc[~panel, 'strata'].astype('string')
            == s.loc[~panel, 'District'].astype('string')).all()


@requires_s3
def test_the_key_is_on_no_other_wave(served):
    other = served[~served['t'].isin(list(CARRIED))]
    # The IHS2 label lookup is separate from both IHPS derivations.
    changed = other['t'].eq('2004-05') & other['strata'].isin(
        ['Lilongwe', 'Zomba', 'Blantyre'])
    assert changed.sum() == 1680
    assert other.loc[changed, 'Derivation'].dropna().value_counts().to_dict() == {
        'Malawi::sample::ihs2-stratum-label': 1680}
    assert other.loc[~changed, 'Derivation'].isna().all()


@requires_s3
@pytest.mark.parametrize('wave', sorted(CARRIED))
def test_each_panel_ea_serves_2013_14s_own_stratum(served, wave):
    """Oracle: 2013-14's served ``sample()`` (its own recorded ``stratum``)."""
    base = served[served['t'] == '2013-14'].groupby('v')['strata'].agg(set)
    assert (base.map(len) == 1).all()
    base = base.map(lambda x: next(iter(x)))
    s = served[(served['t'] == wave) & served['SampleComponent'].eq('IHPS')]
    by_ea = s.groupby('v')['strata'].agg(set)
    assert len(by_ea) == 102
    assert (by_ea.map(len) == 1).all()
    assert (by_ea.map(lambda x: next(iter(x))) == base.reindex(by_ea.index)).all()


@requires_s3
@pytest.mark.parametrize('column', ['strata', 'v'])
def test_every_linked_household_keeps_its_stratum_and_v(served, column):
    """Oracle independent of the rule's code: among households served IHPS
    rows in 2013-14, 2016-17 and 2019-20, none changes stratum or ``v``.
    Before the ruling "Fix v and stratum" one did (312011040112, released in
    another EA in 2019-20); a rule keyed on anything but the draw EA -- the
    cover's current region x reside, say -- moves hundreds."""
    waves = ['2013-14'] + sorted(CARRIED)
    s = served[served['t'].isin(waves) & served['SampleComponent'].fillna('IHPS').eq('IHPS')]
    wide = s.pivot_table(index='i', columns='t', values=column, aggfunc='first')
    linked = wide.dropna()
    assert len(linked) > 1000
    assert int((linked.nunique(axis=1) > 1).sum()) == 0


@requires_s3
def test_the_summary_counts_a_two_key_row_under_each_key(served):
    summary = served.attrs['derivations']['Malawi']
    assert summary[KEY]['rows'] == sum(CARRIED.values())
    assert summary[V_KEY]['rows'] == sum(map(len, CORRECTED.values()))
    assert summary[V_KEY]['columns'] == ['v']


@requires_s3
def test_the_corrected_row_is_the_measured_household(served):
    """Pins WHICH household is corrected, not how many: the served (walked)
    ``i`` and the registry inputs' ``case_id`` are both 312011040112."""
    import lsms_library as ll
    keyed = served[_has(served['Derivation'], V_KEY)]
    assert set(zip(keyed['t'], keyed['i'].astype(str))) == {('2019-20', '312011040112')}
    inputs = ll.Country('Malawi').derivation_inputs(V_KEY).reset_index()
    assert set(inputs['case_id'].astype(str)) == {c for c, _ in CORRECTED['2019-20']}
    assert set(inputs['ea_id'].astype(str)) == {'31441389'}
    assert set(keyed['v'].astype(str)) == {'31201104'}


@requires_s3
@pytest.mark.parametrize('wave', ['2019-20', None])
def test_derivation_inputs_join_the_corrected_rows(served, wave):
    import lsms_library as ll
    inputs = ll.Country('Malawi').derivation_inputs(V_KEY, wave=wave)
    keyed = served[_has(served['Derivation'], V_KEY)].set_index(['t', 'i'])
    assert len(keyed) == sum(map(len, CORRECTED.values()))
    assert set(inputs.index) == set(keyed.index)
    joined = keyed.join(inputs, how='inner')
    assert len(joined) == len(keyed)
    assert (joined['v'].astype(str) == joined['case_id'].astype(str).str[:8]).all()
    assert (joined['v'].astype(str) != joined['ea_id'].astype(str)).all()


@requires_s3
@pytest.mark.parametrize('wave', sorted(CARRIED))
def test_derivation_inputs_join_the_keyed_rows(served, wave):
    import lsms_library as ll
    inputs = ll.Country('Malawi').derivation_inputs(KEY, wave=wave)
    keyed = served[(served['t'] == wave) & _has(served['Derivation'], KEY)].set_index(['t', 'i'])
    assert inputs.index.is_unique
    assert set(inputs.index) == set(keyed.index)
    joined = keyed.join(inputs, how='inner')
    assert len(joined) == CARRIED[wave]
    assert (joined['strata'] == joined['stratum']).all()
    assert (joined['v'].astype(str) == joined['case_id'].astype(str).str[:8]).all()
    assert int((joined['v'].astype(str) != joined['ea_id'].astype(str)).sum()) == len(CORRECTED[wave])
