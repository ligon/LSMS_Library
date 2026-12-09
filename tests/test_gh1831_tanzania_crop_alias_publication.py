"""Check whether a late mixed UPD/modern request preserves a wider cache."""
import json
import multiprocessing as mp
from pathlib import Path

import pytest

from lsms_library import _country_publication, country
from tests.test_gh1831_tanzania_crop_publication import (
    ALL, MODERN, TABLE, crop, instrument, measure, pytestmark, receipt,
)

def test_mixed_alias_narrow_request_preserves_owned_wider_file(crop, monkeypatch):
    assert _country_publication.supports_cooperative_publication()
    short = [ALL[0], MODERN[0]]
    model = crop.fresh()
    key = model._table_cache_hash(TABLE, ALL)
    assert key == model._table_cache_hash(TABLE, short)
    assert model[ALL[0]].wave_folder == "2008-15"
    assert TABLE not in model[ALL[0]].data_scheme
    assert TABLE in model[MODERN[0]].data_scheme
    ctx = mp.get_context('fork')
    ready, release = ctx.Event(), ctx.Event()
    child_out = crop.scratch / 'generated-narrow.json'

    def at_writer():
        ready.set()
        assert release.wait(60), 'parent writer did not finish'

    def narrower():
        with pytest.MonkeyPatch.context() as child:
            trace = instrument(crop, child, at_writer)
            trace['returned'] = measure(crop.fresh().crop_production(waves=short))
            child_out.write_text(json.dumps(trace))

    child = ctx.Process(target=narrower)
    child.start()
    try:
        assert ready.wait(45) and not crop.target.exists()
        with monkeypatch.context() as local:
            wide = instrument(crop, local)
            measure_wide = measure(crop.fresh().crop_production())
        assert measure_wide == (6, MODERN, 210.)
        assert receipt(crop.target) == (key.encode(), ALL)
        before = crop.target.read_bytes()
    finally:
        release.set()
        child.join(60)
        if child.is_alive():
            child.terminate()
            child.join(5)
    assert child.exitcode == 0
    trace = json.loads(child_out.read_text())
    assert trace['returned'] == [3, [MODERN[0]], 60.]
    assert trace['owned'] == [MODERN[0]] and not trace['make']
    assert wide['owned'] == MODERN and not wide['make']
    current, coverage = receipt(crop.target)
    assert current == key.encode()
    after = crop.target.read_bytes()
    report = {
        'wide_trace': wide, 'wide_return': measure_wide, 'installed_before': ALL,
        'narrow_trace': trace, 'installed_after': coverage, 'same_bytes': before == after,
    }
    # Store only generated aggregate observations, not private rows.
    (crop.scratch / 'mixed-alias-observation.json').write_text(json.dumps(report, indent=2) + '\n')
    assert coverage == ALL and before == after, report
    assert wide['writers'] == [(key, ALL, True)]
    assert trace['writers'] == [[key, short, True]]



def stage_file(crop, target, physical_output=False):
    """A real fresh stage catalogue, never a stage execution."""
    path = crop.tz.parent / 'dvc.yaml'
    output = f'        output: Tanzania/2008-15/_/{TABLE}.parquet\n' if physical_output else ''
    path.write_text(
        'stages:\n  materialize:\n    foreach:\n      crop:\n'
        f'        country: Tanzania\n        wave: {target}\n        table: {TABLE}\n'
        + output +
        '    do:\n      outs: ["${item.country}/${item.wave}/_/${item.table}.parquet"]\n'
    )


@pytest.mark.parametrize('conflict', [
    'yaml', 'script-hidden-by-mask', 'stage-by-folder', 'stage-by-unselected-alias', 'old-remap',
])
def test_nonstock_or_uncertain_pooled_alias_is_not_ownership(crop, conflict):
    root = crop.tz / '2008-15' / '_'
    known = crop.fresh()
    assert known._owned_tanzania_upd_absences(TABLE, ALL) == frozenset(ALL[:4])
    if conflict == 'yaml':
        (root / 'data_info.yml').write_text('{}')
    elif conflict == 'script-hidden-by-mask':
        config = crop.tz / '_' / 'data_scheme.yml'
        text = config.read_text()
        anchor = 'Logical Table Waves:\n'
        assert text.count(anchor) == 1
        config.write_text(text.replace(anchor, anchor + '  crop_production: ["2019-20", "2020-21"]\n', 1))
        (root / (TABLE + '.py')).write_text('raise AssertionError("do not run a hidden producer")\n')
        assert TABLE not in crop.fresh()[ALL[0]].data_scheme
    elif conflict.startswith('stage-'):
        # The ordinary logical resolver may have already cached an empty map.
        assert not known._resolve_materialize_stages(TABLE, ALL[:1])
        folder = conflict == 'stage-by-folder'
        stage_file(crop, '2008-15' if folder else ALL[1], physical_output=not folder)
        assert not known._resolve_materialize_stages(TABLE, ALL[:1])
    else:
        script = crop.tz / '_' / 'tanzania.py'
        with script.open('a') as dst:
            dst.write('\nwave_folder_map = dict(wave_folder_map, **{"2012-13": "2012-13"})\n')
    assert crop.fresh()._owned_tanzania_upd_absences(TABLE, [ALL[0], MODERN[0]]) == frozenset()


@pytest.mark.parametrize('change', ['stage', 'alternate-make'])
def test_late_authority_change_refuses_aliased_publication(crop, monkeypatch, change):
    original = country.to_parquet
    request = crop.fresh()
    gen = request._table_cache_hash(TABLE, ALL)
    injected = []

    def write(frame, target, *args, **kwargs):
        if Path(target) == crop.target:
            assert kwargs.get('_publish_prepared_country') is not None
            if change == 'stage':
                stage_file(crop, '2008-15')
            else:
                (crop.tz / '_/GNUmakefile').symlink_to('not-present')
            assert request._table_cache_hash(TABLE, ALL) == gen
            injected.append(True)
        return original(frame, target, *args, **kwargs)

    monkeypatch.setattr(country, 'to_parquet', write)
    with pytest.raises(country.CountryInputGenerationError, match='crop alias absence changed'):
        request.crop_production(waves=[ALL[0], MODERN[0]])
    assert injected == [True] and not crop.target.exists()



def test_reused_country_cannot_reenroll_removed_alias_recipe(crop, monkeypatch):
    request = crop.fresh()
    assert request._owned_tanzania_upd_absences(TABLE, ALL) == frozenset(ALL[:4])
    registry = crop.tz / '_' / 'data_scheme.yml'
    old = registry.read_text()
    entry = '  crop_production:\n    absent_alias_groups:\n      "2008-15": ["2008-09", "2010-11", "2012-13", "2014-15"]\n'
    assert old.count(entry) == 1
    registry.write_text(old.replace(entry, '  crop_production:\n', 1))
    crop.seed_sample()  # Sample's own generation also includes the live registry.
    assert 'absent_alias_groups' in request.resources['Independent Wave Leaves'][TABLE]
    assert not crop.fresh()._owned_tanzania_upd_absences(TABLE, ALL)
    gen = request._table_cache_hash(TABLE, ALL)
    trace = instrument(crop, monkeypatch)
    selected = [ALL[0], MODERN[0]]
    assert measure(request.crop_production(waves=selected)) == (3, MODERN[:1], 60.)
    assert receipt(crop.target) == (gen.encode(), selected)
    assert trace['owned'] == MODERN[:1] and not trace['make']
    assert trace['writers'] == [(gen, selected, False)]



def test_unstatable_old_operand_is_not_absence(crop, monkeypatch):
    old_source = crop.tz / '2008-15/_/data_info.yml'
    original_stat = Path.lstat

    def deny_info(path, *args, **kwargs):
        if path == old_source:
            raise PermissionError('invented unstatable path')
        return original_stat(path, *args, **kwargs)

    assert crop.fresh()._owned_tanzania_upd_absences(TABLE, ALL)
    monkeypatch.setattr(Path, 'lstat', deny_info)
    assert not crop.fresh()._owned_tanzania_upd_absences(TABLE, ALL)
