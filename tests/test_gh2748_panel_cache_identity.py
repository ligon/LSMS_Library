"""Keep private ID maps, the country cache and raw Make rows in step."""
import json

import pandas as pd
import pytest

from lsms_library import country as C, local_tools as L
from tests.test_gh1039_make_backend_no_country_rule import (
    _COUNTRY_SCRIPT, _SCHEME, fakeland, needs_make,
)
from tests.test_gh1590_wave_failure_manifest import GOOD, survey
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
    for _ in range(2):
        served = reader.facts(waves=[GOOD])
        assert served.x.droplevel("t").to_dict() == {"registered": 2., "left": 5., "right": 3.}
    assert not survey.reads


@needs_make
def test_fresh_trusting_reader_agrees_with_real_make_product(fakeland, monkeypatch):
    root = fakeland.country_dir / "_"
    (root / "data_scheme.yml").write_text(
        _SCHEME + "  panel_ids: {}\n  updated_ids: {}\n")
    (root / "panel_ids.json").write_text("{}")
    (root / "updated_ids.json").write_text(
        json.dumps({"2001": {"c1": "renamed"}}))
    built = fakeland.build(makefile=MAKEFILE, country_script=_COUNTRY_SCRIPT)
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
