"""The admitted old livestock labels have no physical producer, not zero rows."""
from pathlib import Path

import pytest

from lsms_library import country
from tests.test_gh1831_tanzania_livestock_publication import ALL, MODERN, TABLE, pytestmark, stock


SELECTED = [ALL[0], MODERN[0]]


def stage_file(stock):
    # A stage on an unselected old logical sibling invalidates the same
    # physical UPD ownership proof, even if the ordinary memo says no stage.
    (stock.tz.parent / 'dvc.yaml').write_text(
        'stages:\n  materialize:\n    foreach:\n      introduced:\n'
        '        country: Tanzania\n        wave: "2010-11"\n        table: livestock\n'
        '    do:\n      outs:\n        - Tanzania/2008-15/_/livestock.parquet\n')


@pytest.mark.parametrize('conflict', ('yaml', 'script', 'linked-script', 'linked-folder',
                                      'stage', 'alternate-make', 'logical-mask'))
def test_upd_livestock_proof_declines_changed_ownership(stock, conflict):
    old = stock.tz / '2008-15' / '_'
    request = stock.fresh()
    assert request._owned_tanzania_upd_absences(TABLE, SELECTED) == frozenset([ALL[0]])
    assert not request._owns_tanzania_old_crop_answer(TABLE, object())
    if conflict == 'yaml':
        (old / 'data_info.yml').write_text('{}\n')
    elif conflict == 'script':
        (old / 'livestock.py').write_text('# New producer declaration, never run by the test.\n')
    elif conflict == 'linked-script':
        (old / 'livestock.py').symlink_to('fixture-missing-producer')
    elif conflict == 'linked-folder':
        moved = old.parent.with_name('fixture-physical-upd')
        old.parent.rename(moved)
        old.parent.symlink_to(moved, target_is_directory=True)
    elif conflict == 'stage':
        assert not request._resolve_materialize_stages(TABLE, SELECTED)
        stage_file(stock)
        assert not request._resolve_materialize_stages(TABLE, SELECTED)
    elif conflict == 'alternate-make':
        (stock.tz / '_' / 'GNUmakefile').symlink_to('fixture-missing-make')
    else:
        registry = stock.tz / '_' / 'data_scheme.yml'
        text = registry.read_text()
        marker = 'Logical Table Waves:\n'
        assert text.count(marker) == 1
        registry.write_text(text.replace(marker, marker + '  livestock: ["2019-20", "2020-21"]\n'))
        (old / 'livestock.py').write_text('# This logical mask must not prove physical absence.\n')
        assert TABLE not in stock.fresh()[ALL[0]].data_scheme
    assert not request._owned_tanzania_upd_absences(TABLE, SELECTED)
    assert not stock.fresh()._owned_tanzania_upd_absences(TABLE, SELECTED)


@pytest.mark.parametrize('change', ('unselected-stage', 'alternate-make', 'generation'))
def test_late_upd_livestock_change_refuses_publication(stock, monkeypatch, change):
    actual_write = country.to_parquet
    with stock.managed('late-upd-livestock') as target:
        request = stock.fresh()
        key = request._table_cache_hash(TABLE, SELECTED)
        assert key
        calls = []

        def write(frame, path, *args, **kwargs):
            if Path(path) == target:
                assert kwargs.get('_publish_prepared_country') is not None
                assert kwargs['cache_hash'] == key and kwargs['cache_waves'] == SELECTED
                calls.append(True)
                if change == 'unselected-stage':
                    stage_file(stock)
                elif change == 'alternate-make':
                    (stock.tz / '_' / 'GNUmakefile').symlink_to('fixture-missing-make')
                else:
                    producer = stock.tz / MODERN[0] / '_' / 'livestock.py'
                    with producer.open('a') as script:
                        script.write('\n# Invented changed opening input.\n')
                assert (request._table_cache_hash(TABLE, SELECTED) == key) == (change != 'generation')
            return actual_write(frame, path, *args, **kwargs)

        monkeypatch.setattr(country, 'to_parquet', write)
        error = 'inputs changed' if change == 'generation' else 'UPD alias absence changed'
        with pytest.raises(country.CountryInputGenerationError, match=error):
            request.livestock(waves=SELECTED)
        assert calls == [True] and not target.exists()
