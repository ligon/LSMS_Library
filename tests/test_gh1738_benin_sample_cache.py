"""Benin's 2021–22 sample is built with both selected maps (#1738)."""
import json
from pathlib import Path

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import country as C, local_tools as tools, paths

OLD, NEW = "2018-19", "2021-22"
STRATUM = "Benin::sample::region-milieu-stratum"
INFERRED = "Benin::panel_ids::same-key-roster-continuation"
MAPS = ("panel_ids", "updated_ids")
BEFORE, AFTER = (1, 2), (3, 4)


def _pair(folder, slots, names=MAPS):
    folder.mkdir(parents=True, exist_ok=True)
    links = {f"E2_98765{n:03d}": f"98765{n:03d}" for n in slots}
    pair = {"panel_ids": {f"{NEW},{k}": f"{OLD},{v}" for k, v in links.items()},
            "updated_ids": {OLD: {}, NEW: links}}
    for name in names:
        (folder / f"{name}.json").write_text(json.dumps(pair[name]), encoding="utf-8")


@pytest.fixture
def sample_maps(tmp_path, monkeypatch):
    """Real wave hook and both parquet tiers, with invented files and rows only."""
    root, data = tmp_path / "countries", tmp_path / "data"
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(root))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    monkeypatch.setenv("LSMS_ISSUES_LOG", str(tmp_path / "issues.log"))
    monkeypatch.setattr(C, "_REBUILD_HISTORY", {})
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.delenv("VAR_DIR", raising=False)
    paths.countries_root.cache_clear()
    paths.data_root.cache_clear()
    country = root / "Benin"
    private = data / "Benin" / "_"
    _pair(country / "_", BEFORE)
    assert paths.countries_root() == root and paths.data_root("Benin") == private.parent
    sample = {"index": "(i, t)", "v": "str", "strata": "str",
              "weight": "float", "panel_weight": "float"}
    scheme = {"Country": "Benin", "Waves": [OLD, NEW],
              "Data Scheme": {"sample": sample, "panel_ids": {}}}
    (country / "_/data_scheme.yml").write_text(yaml.safe_dump(scheme))
    info = {"file": "invented.csv", "idxvars": {"i": ["grappe", "menage"]},
            "myvars": {"PanelHH": "flag", "strata": "stratum", "v": "cluster",
                       "weight": "poids", "panel_weight": "poids"}}
    for wave in (OLD, NEW):
        directory = country / wave / "_"
        directory.mkdir(parents=True)
        block = {} if wave == OLD else {"sample": info}
        (directory / "data_info.yml").write_text(yaml.safe_dump(block))
    (country / NEW / "_/mapping.py").write_text(
        'from importlib import import_module\n'
        'hook = import_module("lsms_library.countries.Benin.2021-22._.mapping")\n'
        'i, sample = hook.i, hook.sample\n')

    class NoStages:
        def __init__(self, *args, **kwargs):
            pass

        def close(self):
            pass

    reads = []
    reader = tools.get_dataframe

    def read(path, **kwargs):
        if Path(path).name == "invented.csv":
            reads.append(NEW)
            return pd.DataFrame({
                "grappe": 98765, "menage": [1, 2, 3, 4], "cluster": "98765",
                "flag": ["Panel", "Non panel"] * 2,
                "stratum": "Example", "poids": [2., 3., 4., 5.],
            })
        assert Path(path).is_relative_to(tmp_path)
        return reader(path, **kwargs)

    monkeypatch.setattr(C, "Repo", NoStages)
    monkeypatch.setattr(C.Country, "_resolve_materialize_stages", lambda *args: [])
    monkeypatch.setattr(tools, "_warm_dvc_cache_for_feature", lambda *args, **kw: None)
    monkeypatch.setattr(tools, "get_dataframe", read)
    yield private, reads
    paths.countries_root.cache_clear()
    paths.data_root.cache_clear()


def _check(frame, slots, *, raw=False):
    # Both links carry the proxy. Only the inferred link has a second key.
    # Counts stay constant under the swap, so compare household by household.
    rows = frame.reset_index().sort_values("weight")
    assert rows["t"].tolist() == [NEW] * 4
    assert rows.v.notna().all() and rows.v.nunique() == 1
    expected = [2., 3., 4., 5.]
    assert rows.weight.tolist() == pytest.approx(expected if raw else [x / 3.5 for x in expected])
    linked = [expected[n - 1] for n in sorted(slots)]
    scale = 1 if raw else sum(linked) / len(linked)
    assert rows.panel_weight.dropna().tolist() == pytest.approx([x / scale for x in linked])
    assert rows["i"].tolist() == [
        ("" if not raw and n in slots else "E2_") + f"98765{n:03d}" for n in range(1, 5)]
    assert rows.panel_weight.notna().tolist() == [n in slots for n in range(1, 5)]
    assert rows.Derivation.tolist() == [
        f"{INFERRED}+{STRATUM}" if n == slots[1] else STRATUM for n in range(1, 5)]


@pytest.mark.parametrize("first", ["wave", "country", "feature"])
def test_rebuild_after_paired_replacement_and_removal(sample_maps, monkeypatch, first):
    private, reads = sample_maps
    model = ll.Country("Benin")
    wave = model[NEW]
    feature = ll.Feature("sample")

    def sample(route):
        if route == "wave":
            return wave.grab_data("sample")
        if route == "feature":
            return feature(["Benin"], waves=[NEW])
        return model.sample(waves=[NEW])

    for kind, selected in (("bundled", BEFORE), ("private", BEFORE),
                           ("private", AFTER), ("removed", BEFORE)):
        if kind == "private":
            _pair(private, selected)
        elif kind == "removed":
            for name in MAPS:
                (private / f"{name}.json").unlink()
        count = len(reads)
        _check(sample(first), selected, raw=first == "wave")
        assert len(reads) > count
        count = len(reads)
        for route in ("wave", "country", "feature"):
            _check(sample(route), selected, raw=route == "wave")
        _check(ll.Country("Benin").sample(waves=[NEW]), selected)
        assert len(reads) == count
        if selected == AFTER:
            with monkeypatch.context() as m:
                m.setenv("LSMS_NO_CACHE", "1")
                _check(ll.Country("Benin").sample(waves=[NEW]), selected)
            assert len(reads) > count


@pytest.mark.parametrize("name", MAPS)
def test_private_half_update_cannot_reuse_the_previous_sample(sample_maps, name):
    private, _ = sample_maps
    model = ll.Country("Benin", preload_panel_ids=False)
    wave = model[NEW]
    _check(model.sample(waves=[NEW]), BEFORE)
    _check(wave.grab_data("sample"), BEFORE, raw=True)
    _pair(private, AFTER, [name])
    with pytest.raises(ValueError, match="paired same-key"):
        wave.grab_data("sample")
    with pytest.raises(ValueError, match="paired same-key"):
        model.sample(waves=[NEW])
    _pair(private, AFTER)
    _check(model.sample(waves=[NEW]), AFTER)
    _check(wave.grab_data("sample"), AFTER, raw=True)

    # A private file can also become malformed while its sibling remains
    # valid. The installed copy must not be used to conceal the damage.
    (private / f"{name}.json").write_text("[]")
    with pytest.raises(C.CrosswalkFormatError, match=name):
        wave.grab_data("sample")
    with pytest.raises(C.CrosswalkFormatError, match=name):
        model.sample(waves=[NEW])
    _pair(private, AFTER, [name])
    _check(wave.grab_data("sample"), AFTER, raw=True)
    _check(model.sample(waves=[NEW]), AFTER)

    # Removing just one override must switch to its installed counterpart.
    (private / f"{name}.json").unlink()
    with pytest.raises(ValueError, match="paired same-key"):
        wave.grab_data("sample")
    with pytest.raises(ValueError, match="paired same-key"):
        model.sample(waves=[NEW])
    remaining = next(m for m in MAPS if m != name)
    _pair(private, BEFORE, [remaining])
    _check(wave.grab_data("sample"), BEFORE, raw=True)
    _check(model.sample(waves=[NEW]), BEFORE)


def test_earlier_sample_and_other_wave_tables_ignore_private_maps(sample_maps):
    private, _ = sample_maps
    model = ll.Country("Benin", preload_panel_ids=False)

    def keys():
        return (model[NEW]._input_hash("sample"), model._table_cache_hash("sample", [NEW]),
                model[OLD]._input_hash("sample"), model[NEW]._input_hash("household_roster"))

    bundled = keys()
    assert all(bundled)
    for name in MAPS:
        _pair(private, BEFORE, [name])
        matching = keys()
        _pair(private, AFTER, [name])
        edited = keys()
        assert matching[2:] == edited[2:] == bundled[2:]
        for i in (0, 1):
            assert len({bundled[i], matching[i], edited[i]}) == 3
        (private / f"{name}.json").unlink()
        assert keys() == bundled


def test_removed_override_cannot_leave_a_pre_fix_wave_valid(sample_maps, monkeypatch):
    private, reads = sample_maps
    _pair(private, AFTER)
    model = ll.Country("Benin", preload_panel_ids=False)
    wave = model[NEW]
    # Reproduce the pre-fix Wave payload, which omitted both map selectors.
    with monkeypatch.context() as old:
        old.setattr(model, "_panel_json_hash_parts", lambda: [])
        _check(wave.grab_data("sample"), AFTER, raw=True)
    for name in MAPS:
        (private / f"{name}.json").unlink()
    count = len(reads)
    _check(wave.grab_data("sample"), BEFORE, raw=True)
    assert len(reads) > count
