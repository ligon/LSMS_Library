"""One-role, local-only recovery keeps the stock Stata reader and custody."""
import hashlib
import os
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from lsms_library import local_tools as lt
from lsms_library.paths import countries_root


@pytest.fixture
def no_network_fallback(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail('optional local source read entered a fetch/stream route')

    monkeypatch.setattr(lt, '_ensure_dvc_pulled', unexpected)
    monkeypatch.setattr(lt, 'DVCFS', SimpleNamespace(open=unexpected))
    monkeypatch.setattr(lt, '_try_get_data_file', unexpected)


def _make_stata(path, marker):
    pd.DataFrame({'marker': [marker]}).to_stata(path, write_index=False)
    return path.read_bytes()


def _role(tmp_path, monkeypatch, *, marker=15, stale=False):
    path = tmp_path / 'source.dta'
    good = _make_stata(tmp_path / 'canonical.dta', marker)
    md5 = hashlib.md5(good, usedforsecurity=False).hexdigest()
    (tmp_path / 'source.dta.dvc').write_text(
        f'outs:\n- md5: {md5}\n  path: source.dta\n')
    cache = tmp_path / 'l1'
    monkeypatch.setattr(lt, '_DVC_CACHE_DIR', cache)
    packed = cache / 'files' / 'md5' / md5[:2] / md5[2:]
    packed.parent.mkdir(parents=True)
    packed.write_bytes(_make_stata(tmp_path / 'other.dta', 88) if stale else good)
    return path, packed, good, md5


def test_untracked_local_role_decodes_one_held_descriptor(tmp_path, monkeypatch, no_network_fallback):
    path = tmp_path / 'direct.dta'
    _make_stata(path, 12)
    ordinary_open = Path.open
    opens = []

    def spy(where, *args, **kwargs):
        if where == path:
            opens.append(where)
        return ordinary_open(where, *args, **kwargs)

    monkeypatch.setattr(Path, 'open', spy)
    with lt.local_source_only(path) as admitted:
        assert not admitted.decoded
        relative = os.path.relpath(path, Path.cwd())
        assert lt.get_dataframe(relative).marker.tolist() == [12]
        assert lt.get_dataframe(path).marker.tolist() == [12]
        assert admitted.decoded
    assert opens == [path]


def test_sidecar_l1_wins_over_workspace_copy_and_keeps_stock_capture(tmp_path, monkeypatch, no_network_fallback):
    path, packed, good, md5 = _role(tmp_path, monkeypatch)
    _make_stata(path, 99)
    with lt.local_source_only(path) as admitted, lt._capture_dvc_l1_stata(
            path, expected_address=md5) as existing:
        assert lt.get_dataframe(path).marker.tolist() == [15]
    assert admitted.decoded and admitted.path == packed
    assert existing == {'sha256': hashlib.sha256(good).hexdigest()}


def test_polluted_workspace_copy_without_l1_is_not_an_available_source(tmp_path, monkeypatch, no_network_fallback):
    path, packed, _, _ = _role(tmp_path, monkeypatch)
    packed.unlink()
    _make_stata(path, 99)
    with pytest.raises(lt.LocalSourceUnavailable, match='no admitted local source'):
        with lt.local_source_only(path):
            pytest.fail('not a local source')


def test_addressed_local_object_must_match_its_declared_bytes(tmp_path, monkeypatch, no_network_fallback):
    path, _, _, _ = _role(tmp_path, monkeypatch, stale=True)
    with lt.local_source_only(path) as admitted:
        with pytest.raises(lt.LocalSourceUnavailable, match='do not match the declared source'):
            lt.get_dataframe(path)
        assert not admitted.decoded


def test_unknown_role_does_not_trigger_lookup_or_enter_later_unscoped_call(tmp_path, no_network_fallback):
    path = tmp_path / 'direct.dta'
    other = tmp_path / 'other.dta'
    _make_stata(path, 13)
    _make_stata(other, 14)
    with lt.local_source_only(path) as admitted:
        with pytest.raises(lt.LocalSourceUnavailable, match='outside the bound local source role'):
            lt.get_dataframe(other)
        assert not admitted.decoded
    assert lt.get_dataframe(other).marker.tolist() == [14]


def test_in_tree_policy_holds_for_an_untracked_source(tmp_path, monkeypatch, no_network_fallback):
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(tmp_path))
    monkeypatch.delenv('LSMS_ALLOW_INTREE_SOURCES', raising=False)
    countries_root.cache_clear()
    path = tmp_path / 'direct.dta'
    _make_stata(path, 5)
    try:
        with pytest.raises(lt.LocalSourceUnavailable, match='local source not admitted'):
            with lt.local_source_only(path):
                pytest.fail('raw workspace source should not be admitted')
    finally:
        countries_root.cache_clear()


def test_change_while_open_withholds_completed_read_evidence(tmp_path, no_network_fallback):
    path = tmp_path / 'direct.dta'
    _make_stata(path, 12)
    with pytest.raises(lt.LocalSourceUnavailable, match='changed while open'):
        with lt.local_source_only(path) as admitted:
            assert lt.get_dataframe(path).marker.tolist() == [12]
            st = path.stat()
            os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))
    assert not admitted.decoded


def test_real_bad_stata_reports_the_stock_decode_failure_not_local_miss(tmp_path, no_network_fallback):
    path = tmp_path / 'bad.dta'
    path.write_bytes(b'this is a fixture, not Stata\n')
    with lt.local_source_only(path) as admitted:
        with pytest.raises(ValueError, match='no Stata header'):
            lt.get_dataframe(path)
    assert not admitted.decoded


@pytest.mark.parametrize('declared', ['noncanonical', '1234'])
def test_invalid_sidecar_address_never_selects_a_cache_layout(
        tmp_path, monkeypatch, declared, no_network_fallback):
    role = tmp_path / 'source.dta'
    (tmp_path / 'source.dta.dvc').write_text(
        f'outs:\n- md5: {declared}\n  path: source.dta\n')

    class NoLayout:
        def __truediv__(self, part):
            pytest.fail('cache path constructed before address validation')

    monkeypatch.setattr(lt, '_DVC_CACHE_DIR', NoLayout())
    with pytest.raises(lt.LocalSourceUnavailable, match='no admitted local source'):
        with lt.local_source_only(role):
            pytest.fail('invalid address was admitted')


def test_resolved_workspace_alias_remains_inadmissible(tmp_path, no_network_fallback):
    original = tmp_path / 'tracked.dta'
    _make_stata(original, 77)
    (tmp_path / 'tracked.dta.dvc').write_text(
        'outs:\n- md5: 914dc8bca735f764e3520064c4ed9ccd\n  path: tracked.dta\n')
    alias = tmp_path / 'alias.dta'
    try:
        alias.symlink_to(original)
    except (OSError, NotImplementedError):
        pytest.skip('workspace aliases unavailable on this filesystem')
    with pytest.raises(lt.LocalSourceUnavailable, match='tracked workspace copy'):
        with lt.local_source_only(alias):
            pytest.fail('workspace alias was admitted')


@pytest.mark.parametrize("invalid", [
    {"columns": "marker"}, {"columns": []},
    {"columns": ["marker"], "stata_missing_map": {"absent": {".d": "unasked"}}},
])
def test_invalid_repeat_projection_clears_the_prior_receipt(
        tmp_path, monkeypatch, no_network_fallback, invalid):
    path, _, good, md5 = _role(tmp_path, monkeypatch)
    with lt.local_source_only(path) as admitted, lt._capture_dvc_l1_stata(
            path, expected_address=md5) as receipt:
        assert lt.get_dataframe(path, columns=["marker"]).marker.tolist() == [15]
        assert admitted.decoded and receipt == {"sha256": hashlib.sha256(good).hexdigest()}
        with pytest.raises(ValueError):
            lt.get_dataframe(path, **invalid)
        assert not admitted.decoded and receipt == {}
        assert lt.get_dataframe(path, columns=["marker"]).marker.tolist() == [15]
        assert admitted.decoded and receipt == {"sha256": hashlib.sha256(good).hexdigest()}
