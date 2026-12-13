"""Real generated Tanzania fallback, with the shared write isolated."""
import multiprocessing as mp
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import country
from tests.test_gh1196_parquet_index_policy import _exact
from tests.test_gh1831_tanzania_crop_publication import (
    ALL, MODERN, TABLE, crop, instrument, measure, pytestmark, receipt,
)

OLD = ALL[:2]


@pytest.fixture(autouse=True)
def stock_auxiliary_folders(crop):
    # The Makefile glob also discovers these two unregistered stock roots.
    # They have no crop driver, but adding one changes the discovered graph.
    for name in ('2014-15-EXT', '2016-FTFISS'):
        (crop.tz / name).mkdir()


def test_private_old_only_answer_preserves_legacy_shape_and_live_waves(crop):
    scheme = crop.tz / '_' / 'data_scheme.yml'
    current = scheme.read_text()
    # The pin is the only new registry authority. Its omission executes the
    # actual legacy fallback against a separate invented cold cache state.
    entry = next(line for line in current.splitlines(keepends=True) if 'old_answer_compiler:' in line)
    scheme.write_text(current.replace(entry, '', 1))
    crop.seed_sample()
    legacy = crop.fresh().crop_production(waves=OLD)
    assert legacy.empty and ('Derivation' in legacy.columns)
    assert receipt(crop.target)[1] == OLD
    crop.target.rename(crop.scratch / 'invented-legacy.parquet')
    public_wave_files = [
        crop.target.parents[1] / w / '_' / crop.target.name for w in MODERN
    ]
    markers = [(wave.stat().st_ino, wave.read_bytes()) for wave in public_wave_files]
    scheme.write_text(current)
    crop.seed_sample()
    answer = crop.fresh().crop_production(waves=OLD)
    _exact(answer, legacy)
    assert not crop.target.exists()
    assert markers == [(wave.stat().st_ino, wave.read_bytes()) for wave in public_wave_files]


def test_private_old_only_cannot_interrupt_wider_country(crop, monkeypatch):
    key = crop.fresh()._table_cache_hash(TABLE, ALL)
    ctx = mp.get_context('fork')
    ready, release = ctx.Event(), ctx.Event()
    measured = crop.scratch / 'invented-old.pkl'
    def old_only():
        original = country.get_dataframe

        def read(path, *a, **k):
            frame = original(path, *a, **k)
            path = Path(path)
            if path.name == crop.target.name and path.parent.name == 'var':
                assert path != crop.target and path.is_relative_to(crop.target.parents[2])
                assert any(part.startswith('.lsms_make_') for part in path.parts)
                assert measure(frame) == (6, MODERN, 210.)
                ready.set()
                assert release.wait(125)
            return frame

        with pytest.MonkeyPatch.context() as local:
            local.setattr(country, 'get_dataframe', read)
            result = crop.fresh().crop_production(waves=OLD)
            result.to_pickle(measured)  # only the fixture's generated result

    process = ctx.Process(target=old_only)
    process.start()
    try:
        assert ready.wait(180), 'private compiler did not supply its frame'
        assert not crop.target.exists()
        assert all(not (crop.target.parents[1] / wave / '_' / crop.target.name).exists() for wave in MODERN)
        with monkeypatch.context() as local:
            wide = instrument(crop, local)
            assert measure(crop.fresh().crop_production()) == (6, MODERN, 210.)
        assert receipt(crop.target) == (key.encode(), ALL)
        incumbent = (crop.target.stat().st_ino, crop.target.read_bytes())
        # Sample is joined by the ordinary parent, not read by the
        # private compiler or guarded as one of its original inputs.
        crop.seed_sample()
    finally:
        release.set()
        process.join(125)
        if process.is_alive():
            process.terminate()
            process.join(5)
    assert process.exitcode == 0
    result = pd.read_pickle(measured)
    assert result.empty and 'Derivation' in result
    assert receipt(crop.target) == (key.encode(), ALL)
    assert (crop.target.stat().st_ino, crop.target.read_bytes()) == incumbent
    assert wide['writers'] == [(key, ALL, True)]



@pytest.mark.parametrize('change', [
    'extra-root', 'stock-aux-script', 'nested-script', 'modern-yaml', 'ambiguous-root',
])
def test_private_old_answer_requires_exact_discovered_graph(crop, change):
    request = crop.fresh()
    contract = request._owned_wave_contract(TABLE)
    assert contract
    scope = country._OwnedWaveScope(
        request, TABLE, request._table_cache_hash(TABLE, ALL), *contract, {})
    assert request._owns_tanzania_old_crop_answer(TABLE, scope)
    if change == 'modern-yaml':
        config = crop.tz / MODERN[0] / '_' / 'data_info.yml'
        with config.open('a') as out:
            out.write('\ncrop_production: {}\n')
    elif change == 'ambiguous-root':
        (crop.tz / '2024-25 (notes)').mkdir()
    else:
        root_name = {'extra-root': '2024-25', 'stock-aux-script': '2014-15-EXT'}.get(change, MODERN[0])
        folder = crop.tz / root_name / 'other'
        folder.mkdir(parents=True)
        (folder / (TABLE + '.py')).write_text('raise AssertionError("do not run this fixture")\n')
    assert not request._owns_tanzania_old_crop_answer(TABLE, scope)
