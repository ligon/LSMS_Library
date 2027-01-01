"""Keep private ID maps, the country cache and raw Make rows in step."""
import json

import pandas as pd
import pytest

from lsms_library import country as C, local_tools as L
from tests.test_gh1039_make_backend_no_country_rule import (
    _COUNTRY_SCRIPT, _SCHEME, fakeland, needs_make,
)
from tests.test_gh1590_wave_failure_manifest import BAD, GOOD, survey
from tests.test_make_country_wave_subset import MAKEFILE


def _panel(survey):
    private = survey.panel()
    bundled = survey.country_path / "_"
    (bundled / "panel_ids.json").write_text("{}")
    (bundled / "updated_ids.json").write_text(
        json.dumps({GOOD: {"synthetic": "registered"}}))
    private.unlink()
    private.with_name("panel_ids.json").unlink()
    return private


def _mapping(path, key):
    path.write_text(json.dumps({GOOD: {"synthetic": key}}))
    path.with_name("panel_ids.json").write_text(
        json.dumps({GOOD + ",synthetic": "earlier," + key}))


def _ids(frame):
    return frame.index.get_level_values("i").tolist()


def test_initially_absent_json_can_supersede_a_legacy_walk_then_disappear(survey):
    private = survey.panel()
    membership = private.with_name("panel_ids.json")
    private.unlink()
    membership.unlink()
    legacy = pd.DataFrame({
        "t": [GOOD], "i": ["synthetic"], "previous_i": ["legacy"],
    }).set_index(["t", "i"])
    L.to_parquet(legacy, membership.with_suffix(".parquet"), absolute_path=True)

    reader = survey.country()
    assert _ids(reader.facts(waves=[GOOD])) == ["legacy"]
    _mapping(private, "revised")
    assert _ids(reader.facts(waves=[GOOD])) == ["revised"]
    private.unlink()
    membership.unlink()
    assert _ids(reader.facts(waves=[GOOD])) == ["legacy"]
    assert _ids(survey.country().facts(waves=[GOOD])) == ["legacy"]


def test_reused_reader_and_fresh_reader_follow_new_edits_and_removal(survey):
    private = _panel(survey)
    reader = survey.country()
    raw = reader[GOOD]._input_hash("facts")
    hashes = []
    for name in ("registered", "alternative-one", "alternative-two", "registered"):
        if name != "registered":
            _mapping(private, name)
        elif private.exists():
            private.unlink()
            private.with_name("panel_ids.json").unlink()
        hashes.append(reader._table_cache_hash("facts", [GOOD]))
        assert _ids(reader.facts(waves=[GOOD])) == [name]
        assert _ids(survey.country().facts(waves=[GOOD])) == [name]
        assert reader[GOOD]._input_hash("facts") == raw
    assert len(set(hashes)) == 3
    assert hashes[0] == hashes[-1]


def test_derivation_inputs_see_private_changes_without_a_sample_read(survey, monkeypatch):
    private = _panel(survey)
    reader = survey.country()
    monkeypatch.setattr(reader, "derivations", lambda: {"source": {}})

    def raw(*args, **kwargs):
        return pd.DataFrame({"i": ["synthetic"], "t": [GOOD]}).set_index(["t", "i"])

    monkeypatch.setattr(C, "_call_derivation_inputs", raw)

    assert _ids(reader.derivation_inputs("source")) == ["registered"]
    _mapping(private, "revised")
    assert _ids(reader.derivation_inputs("source")) == ["revised"]
    assert reader.panel_ids == {GOOD + ",synthetic": "earlier,revised"}


@pytest.mark.parametrize("converted", [False, True])
def test_trusted_country_hit_walks_once_including_swap(survey, converted, monkeypatch):
    private = _panel(survey)
    mapping = {"synthetic": "registered", "left": "right", "right": "left"}
    private.write_text(json.dumps({GOOD: mapping}))
    raw = pd.DataFrame({"i": list(mapping), "t": GOOD, "x": [2., 3., 5.]}).set_index(["t", "i"])
    frame = L.id_walk(raw, {GOOD: mapping}, state="raw") if converted else raw
    survey.cache.parent.mkdir(exist_ok=True, parents=True)
    L.to_parquet(frame, survey.cache, absolute_path=True, cache_waves=[GOOD])

    def no_hash(*args):
        pytest.fail("trusting the cache bypasses the table hash")

    reader = survey.country()
    reader.assume_cache_fresh = True
    monkeypatch.setattr(reader, "_own_table_cache_hash", no_hash)
    monkeypatch.setattr(reader, "_panel_source_keys", no_hash)
    for _ in range(2):
        served = reader.facts(waves=[GOOD])
        assert served.x.droplevel("t").to_dict() == {"registered": 2., "left": 5., "right": 3.}
    assert not survey.reads


def _make_panel(fakeland, script):
    root = fakeland.country_dir / "_"
    (root / "data_scheme.yml").write_text(
        _SCHEME + "  panel_ids: {}\n  updated_ids: {}\n")
    (root / "panel_ids.json").write_text("{}")
    (root / "updated_ids.json").write_text(
        json.dumps({"2001": {"c1": "renamed"}}))
    return fakeland.build(makefile=MAKEFILE, country_script=script)


@needs_make
def test_fresh_trusting_reader_agrees_with_real_make_product(fakeland, monkeypatch):
    built = _make_panel(fakeland, _COUNTRY_SCRIPT)
    cold = built.build_me()
    assert _ids(cold) == ["renamed"]
    assert _ids(pd.read_parquet(fakeland.var)) == ["c1"]
    original = fakeland.var.read_bytes()
    monkeypatch.delenv("LSMS_BUILD_BACKEND")
    for preload in (False, True):
        reader = C.Country(built.name, preload_panel_ids=preload, assume_cache_fresh=True)
        pd.testing.assert_frame_equal(reader.build_me(), cold)
        assert fakeland.var.read_bytes() == original


def test_broken_private_pair_fails_and_recovers_on_same_reader(survey):
    private = _panel(survey)
    reader = survey.country()
    assert _ids(reader.facts(waves=[GOOD])) == ["registered"]
    private.write_text("{incomplete")
    with pytest.raises(json.JSONDecodeError):
        reader.facts(waves=[GOOD])
    _mapping(private, "repaired")
    assert _ids(reader.facts(waves=[GOOD])) == ["repaired"]


def test_public_diagnostic_must_not_stamp_obsolete_household_ids(survey):
    private = _panel(survey)
    reader = survey.country()
    assert _ids(reader.facts(waves=[GOOD])) == ["registered"]
    private.write_text(json.dumps({GOOD: {"synthetic": "private"}}))
    assert reader.test_all_data_schemes() == {}
    assert _ids(survey.country().facts(waves=[GOOD])) == ["private"]
    assert _ids(reader.facts(waves=[GOOD])) == ["private"]


def test_property_load_after_repair_belongs_to_the_repaired_inputs(survey):
    private = _panel(survey)
    reader = survey.country()
    assert _ids(reader.facts(waves=[BAD])) == ["synthetic"]
    private.write_text("{incomplete")
    with pytest.raises(json.JSONDecodeError):
        reader.facts(waves=[GOOD])
    _mapping(private, "repaired")
    assert reader.updated_ids[GOOD]["synthetic"] == "repaired"
    private.unlink()
    private.with_name("panel_ids.json").unlink()
    assert _ids(reader.facts(waves=[GOOD])) == ["registered"]
    assert _ids(survey.country().facts(waves=[GOOD])) == ["registered"]


_WALKED_SCRIPT = '''\
import os
from pathlib import Path
import pandas as pd
from lsms_library import Country
from lsms_library.local_tools import id_walk, to_parquet

out = Path(os.environ["LSMS_DATA_DIR"]) / "Fakeland" / "var" / "build_me.parquet"
out.parent.mkdir(parents=True, exist_ok=True)
frame = pd.DataFrame({"t": ["2001"], "i": ["c1"], "x": [7.0]}).set_index(["t", "i"])
reader = Country("Fakeland")
walked = id_walk(frame, reader.updated_ids, state="raw")
if reader.panel_ids:
    assert reader.panel_ids["2001,c1"] == "earlier," + walked.index[0][1]
    walked["x"] = 2.0
to_parquet(walked, out, absolute_path=True)
'''


@needs_make
def test_isolated_make_country_producer_walks_with_the_private_pair(fakeland, monkeypatch):
    reader = _make_panel(fakeland, _WALKED_SCRIPT)
    assert _ids(reader.build_me()) == ["renamed"]
    source = fakeland.var.parent.parent / "_"
    source.mkdir(exist_ok=True)
    maps = {"panel_ids.json": {"2001,c1": "earlier,override"},
            "updated_ids.json": {"2001": {"c1": "override"}}}
    for name, values in maps.items():
        (source / name).write_text(json.dumps(values))
    linked = reader.build_me()
    assert _ids(linked) == ["override"]
    assert linked.x.tolist() == [2.0]
    assert _ids(C.Country("Fakeland").build_me()) == ["override"]
    monkeypatch.delenv("LSMS_BUILD_BACKEND")
    for trust in (True, False):
        assert _ids(C.Country("Fakeland", assume_cache_fresh=trust).build_me()) == ["override"]
    for name, values in maps.items():
        assert json.loads((source / name).read_text()) == values
    # Only membership changes. The same ID now has the unlinked payload.
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "make")
    (source / "panel_ids.json").unlink()
    for country in (reader, C.Country("Fakeland")):
        unlinked = country.build_me()
        assert _ids(unlinked) == ["override"]
        assert unlinked.x.tolist() == [7.0]


@needs_make
@pytest.mark.parametrize("initial", [False, True])
def test_make_verifies_live_crosswalk_before_promoting(fakeland, initial):
    reader = _make_panel(fakeland, _COUNTRY_SCRIPT)
    source = fakeland.var.parent.parent / "_" / "panel_ids.json"
    source.parent.mkdir(parents=True, exist_ok=True)
    if initial:
        source.write_text("{}")
    with reader._make_build_root("build_me") as (root, _, verify, _, _):
        copy = root / "Fakeland" / "_" / "panel_ids.json"
        assert copy.exists() == initial
        if initial:
            assert not copy.samefile(source)
        source.write_text(json.dumps({"2001,c1": "earlier,other"}))
        with pytest.raises(RuntimeError, match="changed during Make build"):
            verify()


def test_trusted_hit_keeps_the_optional_legacy_map_policy_on_first_call(survey):
    path = survey.panel()
    path.unlink()
    path.with_name("panel_ids.json").unlink()
    # The legacy builder needs previous_i. A missing column is one of
    # the optional absences already supported by the ordinary reader.
    raw = pd.DataFrame({"i": ["synthetic"], "t": [GOOD], "x": [3.]}).set_index(["t", "i"])
    L.to_parquet(raw, path.with_name("panel_ids.parquet"), absolute_path=True)
    assert _ids(survey.country().facts(waves=[GOOD])) == ["synthetic"]
    reader = survey.country()
    reader.assume_cache_fresh = True
    for _ in range(2):
        assert _ids(reader.facts(waves=[GOOD])) == ["synthetic"]
