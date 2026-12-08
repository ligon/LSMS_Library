"""Invented W4 source fixtures. No survey file or shared cache is needed."""
import hashlib
import importlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools as lt, paths


VIEW = 'food_own_gift_7d'
PP, PH = '2018Q3', '2019Q1'
mod = importlib.import_module('lsms_library.countries.Nigeria.2018-19._.' + VIEW)
root = Path(mod.__file__).resolve().parents[2]


def source(t):
    p = mod._SOURCES[t][1]
    rows = [
        (1, 10, 1, 5, 90, 0, .5, 2, 0),
        (2, 10, 1, 4, 90, 2, '', '', 1),
        (3, 10, 2, '', '', '', '', '', ''),
        (4, 10, 1, 4, '', '', 1, -2, 0),
        (5, 10, 1, 4, 999, '', 1, 1, 2),
    ]
    return pd.DataFrame(rows, columns=mod._operands(p))


@pytest.mark.parametrize('t,prefix', [(PP, 's7b'), (PH, 's10b')])
def test_only_selected_fields_reproduce_their_own_amounts(t, prefix):
    raw = source(t)
    result = mod._physical_quantities(raw, t).reset_index()
    d = result.set_index(['i', 's'])
    assert result.t.unique().tolist() == [t]
    assert set(result.i) == {'1', '2', '4', '5'}
    assert d.loc[('1', 'produced'), ['u', 'Quantity', 'Quantity_kg', 'Operand']].tolist() == [
        'small heap', 2, 1, prefix + 'q6a']
    assert d.loc[('1', 'inkind'), ['Quantity', 'Quantity_kg', 'QuantityStatus', 'Operand']].tolist() == [
        0, 0, 'zero', prefix + 'q7a']
    assert d.loc[('2', 'produced'), 'QuantityStatus'] == 'blank'
    assert pd.isna(d.loc[('2', 'produced'), 'Quantity'])
    assert d.loc[('2', 'inkind'), ['u', 'Quantity', 'MetricStatus']].tolist() == [
        'large heap', 1, 'unavailable_factor']
    assert pd.isna(d.loc[('2', 'inkind'), 'Quantity_kg'])
    assert d.loc[('2', 'inkind'), 'FactorStatus'] == 'blank'
    assert d.loc[('4', 'produced'), ['u', 'QuantityStatus', 'UnitStatus']].tolist() == [
        'Unknown', 'invalid', 'blank']
    assert pd.isna(d.loc[('4', 'inkind'), 'Quantity_kg'])
    assert d.loc[('5', 'inkind'), ['u', 'Quantity', 'UnitStatus']].tolist() == [
        f'Unknown [Nigeria {t} {prefix}q2b=999]', 2, 'unmapped']
    assert pd.isna(d.loc[('5', 'inkind'), 'Quantity_kg'])
    assert set(result.ConsumptionSource) == {'Own production', 'Gifts or other source'}
    assert result.RecallDays.dtype == pd.Int64Dtype() and result.RecallDays.eq(7).all()
    assert 'Expenditure' not in result
    garbage_purchase = raw.assign(**{prefix + k: 'UNREAD' for k in ('q5a', 'q8', 'q9a', 'q10')})
    pd.testing.assert_frame_equal(mod._physical_quantities(raw, t),
                                  mod._physical_quantities(garbage_purchase, t))


@pytest.mark.parametrize('fault,match', [
    ('no_header', r'2019Q1.*s10bq7a'),
    ('screen', r'2019Q1.*invalid Q1'),
    ('no_screen_positive', r'2019Q1.*without Q1 Yes'),
    ('duplicate', r'2019Q1.*duplicate affirmative'),
    ('sum', r'2019Q1.*exceed Q2'),
])
def test_unsupported_or_contradictory_records_refuse_with_visit(fault, match):
    d = source(PH)
    if fault == 'no_header':
        d = d.drop(columns='s10bq7a')
    elif fault == 'screen':
        d.loc[0, 's10bq1'] = float('nan')
    elif fault == 'no_screen_positive':
        d.loc[2, 's10bq6a'] = 1
    elif fault == 'duplicate':
        d = pd.concat([d, d.iloc[[0]]])
    else:
        d.loc[0, 's10bq7a'] = 4
    with pytest.raises(mod.OwnGiftUnavailableError, match=match):
        mod._physical_quantities(d, PH)


def test_missing_visit_does_not_become_an_empty_view(monkeypatch):
    def unavailable(_):
        raise FileNotFoundError('invented')
    monkeypatch.setattr(mod, '_open_source_blob', unavailable)
    with pytest.raises(mod.OwnGiftUnavailableError, match=r'2018Q3.*sect7b_plantingw4.csv'):
        mod._build()


@pytest.fixture
def template(tmp_path, monkeypatch):
    # An isolated country config with the real producer and real trusted
    # static label infrastructure. Only the two invented objects below
    # exist in its private L1. No sample producer reads any survey file.
    croot, droot = tmp_path / 'countries', tmp_path / 'data'
    dvc = croot / '.dvc'
    dvc.mkdir(parents=True)
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')
    cfg = croot / 'Nigeria'
    (cfg / '_').mkdir(parents=True)
    for filename in ('nigeria.py', 'categorical_mapping.org', 'data_scheme.yml', 'Makefile'):
        shutil.copyfile(root / '_' / filename, cfg / '_' / filename)
    (cfg / '_' / 'panel_ids.json').write_text('{}')
    (cfg / '_' / 'updated_ids.json').write_text('{}')
    for folder in ('2010-11', '2012-13', '2015-16', '2018-19', '2023-24'):
        (cfg / folder / '_').mkdir(parents=True)
    shutil.copyfile(mod.__file__, cfg / '2018-19' / '_' / (VIEW + '.py'))
    data = cfg / '2018-19' / 'Data'
    data.mkdir()
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(croot))
    monkeypatch.setenv('LSMS_DATA_DIR', str(droot))
    monkeypatch.setenv('LSMS_SKIP_AUTH', '1')
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path / 'issues.log'))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    l1 = droot / 'dvc-cache'
    monkeypatch.setattr(lt, '_DVC_CACHE_DIR', l1)
    paths.countries_root.cache_clear()
    paths.data_root.cache_clear()

    def write(t, frame):
        name = Path(mod._SOURCES[t][0]).name
        byte = frame.to_csv(index=False).encode()
        digest = hashlib.md5(byte, usedforsecurity=False).hexdigest()
        target = l1 / digest[:2] / digest[2:]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(byte)
        (data / (name + '.dvc')).write_text(f'outs:\n- md5: {digest}\n  size: {len(byte)}\n  hash: md5\n  path: {name}\n')

    for t in (PP, PH):
        write(t, source(t))
    c = ll.Country('Nigeria')
    # Give the ordinary household-table finalizer an invented warm sample,
    # without calling the stock (all-visit) cover/roster production route.
    smp = pd.DataFrame([(t, i, '1/2/3', 1., 1., 'a', 'Rural', 'Completed')
                         for t in c.waves for i in ('1', '2', '4', '5')],
                       columns=['t', 'i', 'v', 'weight', 'panel_weight', 'strata', 'Rural', 'InterviewResult'])
    var = droot / 'Nigeria' / 'var'
    var.mkdir(parents=True, exist_ok=True)
    lt.to_parquet(smp.set_index(['t', 'i']), var / 'sample.parquet', absolute_path=True,
                  cache_hash=c._table_cache_hash('sample', c.waves), cache_waves=c.waves)
    try:
        yield c, write, droot
    finally:
        paths.countries_root.cache_clear()
        paths.data_root.cache_clear()


def test_stock_make_wave_cold_and_fresh_process_warm(template):
    c, write, droot = template
    # Bind the production rule, not an invented recipe or a Python fallback.
    make_dir = c.file_path / '_'
    assert (make_dir / 'Makefile').read_bytes() == (root / '_' / 'Makefile').read_bytes()
    for folder in ('2015-16', '2023-24'):
        unsupported = subprocess.run(
            ['make', '-n', f'../{folder}/_/{VIEW}.parquet'], cwd=make_dir,
            capture_output=True, text=True, env={**os.environ, 'LC_ALL': 'C'},
        )
        assert unsupported.returncode == 2 and 'No rule to make target' in unsupported.stderr
    ph = source(PH)
    ph.loc[0, 's10bq2b'] = 300
    write(PH, ph)
    wave_file = droot / 'Nigeria' / '2018-19' / '_' / (VIEW + '.parquet')
    assert not wave_file.exists()
    cold = c[PP].grab_data(VIEW)
    assert len(cold) == 8 and set(cold.index.get_level_values('t')) == {PP}
    assert {'Operand', 'QuantityStatus', 'FactorStatus'} <= set(cold.columns)
    assert set(pd.read_parquet(wave_file).index.get_level_values('t')) == {PP, PH}
    assert not (c.file_path / '2018-19' / '_' / wave_file.name).exists()
    assert not (droot / 'Nigeria' / 'var' / wave_file.name).exists()
    stamp = wave_file.stat().st_mtime_ns
    (droot / 'dvc-cache').rename(droot / 'detached-invented-operands')
    child = """
import pathlib
import pandas as pd
import lsms_library as ll
assert pathlib.Path(ll.__file__).resolve().is_relative_to(pathlib.Path.cwd())
view = ll.Country('Nigeria')['2019Q1'].grab_data('food_own_gift_7d').reset_index()
assert len(view) == 8 and set(view.t) == {'2019Q1'}
assert {'Operand', 'QuantityStatus', 'FactorStatus'} <= set(view.columns)
row = view.loc[(view.i == '1') & (view.s == 'produced')].iloc[0]
assert (row.u, row.UnitStatus, row.Operand) == ('Unknown [Nigeria 2019Q1 s10bq2b=300]', 'unmapped', 's10bq6a')
assert pd.isna(row.Quantity_kg)
"""
    subprocess.run([sys.executable, '-B', '-c', child], check=True,
                   cwd=Path(__file__).resolve().parents[1])
    assert wave_file.stat().st_mtime_ns == stamp


def test_public_country_singleton_noargs_and_warm_readback(template):
    c, _, droot = template
    assert VIEW in c.data_scheme
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        one = c.food_own_gift_7d(waves=[PP])
        full = c.food_own_gift_7d()
        stored = droot / 'Nigeria' / 'var' / (VIEW + '.parquet')
        published = stored.stat().st_mtime_ns
        assert set(lt.read_parquet_cache_waves(stored)) >= {PP, PH}
        assert {'Operand', 'RecallDays', 'QuantityStatus'} <= set(pd.read_parquet(stored).columns)
        # Detach only our invented operands, keeping sidecars and hash valid.
        (droot / 'dvc-cache').rename(droot / 'not-visible-to-reader')
        second = ll.Country('Nigeria').food_own_gift_7d(waves=[PP])
        assert stored.stat().st_mtime_ns == published
    assert set(one.index.get_level_values('t')) == {PP}
    assert set(full.index.get_level_values('t')) == {PP, PH}
    assert 'v' in full.index.names and set(full.index.get_level_values('v')) == {'1/2/3'}
    assert len(one) == 8 and len(full) == 16
    pd.testing.assert_frame_equal(one.reset_index(), second.reset_index())
    assert {'QuantityStatus', 'ConsumptionSource', 'Operand', 'RecallDays', 'UnitStatus',
            'MetricStatus', 'FactorStatus', 'TotalStatus', 'ItemStatus'} <= set(second.columns)
    cache = list((droot / 'Nigeria').rglob(VIEW + '.parquet'))
    assert cache and any('var' in p.parts for p in cache)
    assert not (droot / 'Nigeria' / 'var' / 'food_acquired.parquet').exists()


def test_public_feature_keeps_disclosure_and_period_is_not_an_alternate_route(template):
    c, _, _ = template
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        assembled = ll.Feature(VIEW)(['Nigeria'], currency=None)
        with pytest.raises((TypeError, ValueError), match='period'):
            c.food_own_gift_7d(waves=[PP], period='day')
    assert len(assembled) == 16
    assert set(assembled.index.get_level_values('country')) == {'Nigeria'}
    assert set(assembled.index.get_level_values('t')) == {PP, PH}
    assert set(assembled.index.names) == {'country', 't', 'i', 'v', 'j', 'u', 's'}
    assert set(assembled.index.get_level_values('s')) == {'produced', 'inkind'}
    assert {'Operand', 'RecallDays', 'QuantityStatus'} <= set(assembled.columns)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        assert c.food_own_gift_7d(waves=['2015Q3']).empty


def test_public_unit_decoding_does_not_borrow_another_quarters_label(template):
    c, write, data_root = template
    for t in (PP, PH):
        frame = source(t)
        prefix = mod._SOURCES[t][1]
        frame.loc[0, prefix + 'q2b'] = 300
        write(t, frame)

    def selected(df, t):
        flat = df.reset_index()
        rows = flat.loc[flat.t.eq(t) & flat.i.eq('1') & flat.s.eq('produced')]
        assert len(rows) == 1
        return rows.iloc[0]

    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        cold_subset = c.food_own_gift_7d(waves=[PH])
        both = c.food_own_gift_7d()
        wave_result = c[PH].grab_data(VIEW)
        feature = ll.Feature(VIEW)(['Nigeria'], currency=None)
        (data_root / 'dvc-cache').rename(data_root / 'unavailable-source')
        fresh_warm = ll.Country('Nigeria').food_own_gift_7d(waves=[PH])

    assert set(cold_subset.index.get_level_values('t')) == {PH}
    pp = selected(both, PP)
    assert (pp.u, pp.UnitStatus, pp.Quantity, pp.Quantity_kg) == ('Spoon', 'decoded', 2, 1)
    for result in [cold_subset, both, wave_result, feature, fresh_warm]:
        ph = selected(result, PH)
        assert (ph.u, ph.UnitStatus, ph.Quantity, ph.MetricStatus) == (
            'Unknown [Nigeria 2019Q1 s10bq2b=300]', 'unmapped', 2, 'unavailable_unit')
        assert pd.isna(ph.Quantity_kg)
    blank = both.reset_index().loc[lambda x: x.t.eq(PH) & x.i.eq('4')]
    assert not blank.empty and blank.u.eq('Unknown').all() and blank.UnitStatus.eq('blank').all()


@pytest.mark.parametrize('fault', ['missing', 'duplicate'])
def test_public_cold_header_failure_does_not_publish_partial_coverage(template, capfd, fault):
    c, write, data_root = template
    raw = source(PH)
    if fault == 'missing':
        broken = raw.drop(columns='s10bq7a')
    else:
        broken = pd.concat([raw, raw[['s10bq7a']]], axis=1)
    write(PH, broken)
    with pytest.raises((subprocess.CalledProcessError, RuntimeError)):
        c.food_own_gift_7d(waves=[PP])
    failure = capfd.readouterr().err
    assert f'2019Q1: {fault} W4 operand header' in failure and 's10bq7a' in failure
    assert not list((data_root / 'Nigeria').rglob(VIEW + '.parquet'))
