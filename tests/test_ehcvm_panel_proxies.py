"""2021–22 panel proxies follow the registered links in Senegal, Niger, Mali and Togo."""
from importlib import import_module
import json

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import paths
from lsms_library.errors import CrosswalkFormatError
from tests._held_checks import private_held_check

OLD, NEW = "2018-19", "2021-22"
BASELINES = {"Senegal": OLD, "Niger": OLD, "Mali": OLD, "Togo": "2018"}


@pytest.fixture
def crosswalk(tmp_path, monkeypatch):
    """Override only the map consulted by the imported hook."""
    def prepare(country, text):
        hook = import_module(f"lsms_library.countries.{country}.{NEW}._.mapping").sample
        path = tmp_path / country / "_" / "panel_ids.json"
        path.parent.mkdir(parents=True)
        path.write_text(text, encoding="utf-8")
        monkeypatch.setattr(paths, "countries_root", lambda: tmp_path)
        monkeypatch.setattr(paths, "data_root", lambda c: tmp_path / "data" / c)
        return hook
    return prepare


@pytest.mark.parametrize("country", BASELINES)
@pytest.mark.parametrize("as_index", [False, True])
def test_original_source_keys_only(country, as_index, crosswalk):
    # A rename, an identity link, a source from Niger's older panel and a
    # same-number newcomer. Only the first two are in this panel.
    old = BASELINES[country]
    sample = crosswalk(country, json.dumps({
        f"{NEW},a": f"{old},z", f"{NEW},b": f"{old},b", "2014-15,c": "2011-12,d",
    }))
    frame = pd.DataFrame({
        "i": ["z", "c", "a", "b"], "t": NEW, "strata": ["A", "B", "A", "B"],
        "weight": [7., 5., 2., 4.], "panel_weight": [7., 5., 2., 4.],
    }, index=[3, 1, 4, 2])
    if country == "Togo":  # its hook also reads the weights file's own flag
        frame["WeightsPanel"] = 1
    if as_index:
        frame = frame.set_index(["t", "i"])
    original = frame.copy()
    out = sample(frame)
    pd.testing.assert_frame_equal(frame, original)
    pd.testing.assert_frame_equal(out.drop(columns=["panel_weight", "Derivation"]),
                                  frame.drop(columns=["panel_weight", "WeightsPanel"], errors="ignore"))
    assert out.Derivation.notna().all()
    wanted = frame.panel_weight.where([False, False, True, True])
    pd.testing.assert_series_equal(out.panel_weight, wanted)


def test_no_weight_is_imputed_when_the_source_is_missing(crosswalk):
    sample = crosswalk("Mali", json.dumps({f"{NEW},a": f"{OLD},a"}))
    cover = pd.DataFrame({"i": ["a"], "strata": ["A"]})
    result = sample(cover)
    assert result.columns.tolist() == ["i", "strata", "Derivation"]
    assert sample(cover.assign(weight=3., panel_weight=float("nan"))).panel_weight.isna().all()


@pytest.mark.parametrize("text", [
    '{}', '{"2014-15,a":"2011-12,b"}', '{"2021-22,a":"2018-19,"}',
    '{"2021-22,a":"2018-19, "}', '{"2021-22,a":"2018-19,,"}',
    '{"2021-22, ":"2018-19,b"}', '{"2021-22, a":"2018-19,b"}',
    '{"2021-22,a":"2014-15,b"}', '{"2021-22,a":null}',
    '{"2021-22,a":"2018-19,b","2021-22,a":"2018-19,c"}',
])
def test_unusable_crosswalk_fails_loudly(text, crosswalk):
    sample = crosswalk("Niger", text)
    with pytest.raises(CrosswalkFormatError, match="panel_ids.json"):
        sample(pd.DataFrame({"i": ["a"], "strata": ["A"], "panel_weight": [3.]}))


@pytest.mark.parametrize("country", BASELINES)
def test_private_map_precedes_the_config_and_rejects_corruption(country, crosswalk, tmp_path):
    old = BASELINES[country]
    sample = crosswalk(country, json.dumps({f"{NEW},a": f"{old},a"}))
    frame = pd.DataFrame({"i": ["a", "b"], "strata": ["A", "A"], "panel_weight": [2., 3.],
                          **({"WeightsPanel": 1} if country == "Togo" else {})})
    private = tmp_path / "data" / country / "_" / "panel_ids.json"
    private.parent.mkdir(parents=True)
    assert sample(frame).panel_weight.notna().tolist() == [True, False]
    private.write_text(json.dumps({f"{NEW},b": f"{old},a"}), encoding="utf-8")
    assert sample(frame).panel_weight.notna().tolist() == [False, True]
    wrong = "2018-19" if old == "2018" else "2018"
    private.write_text(json.dumps({f"{NEW},b": f"{wrong},a"}), encoding="utf-8")
    with pytest.raises(CrosswalkFormatError, match="panel_ids.json"):
        sample(frame)
    private.write_text("{}", encoding="utf-8")
    with pytest.raises(CrosswalkFormatError, match="panel_ids.json"):
        sample(frame)


@pytest.mark.parametrize("country", BASELINES)
def test_only_the_affected_sample_hashes_follow_private_maps(country, tmp_path, monkeypatch):
    old = BASELINES[country]
    c = ll.Country(country)
    monkeypatch.setattr(paths, "data_root", lambda name="": tmp_path / name)
    path = tmp_path / country / "_" / "panel_ids.json"
    path.parent.mkdir(parents=True)

    def hashes():
        return (c[NEW]._input_hash("sample"), c._table_cache_hash("sample", c.waves),
                c[old]._input_hash("sample"), c[NEW]._input_hash("household_roster"))

    shipped = hashes()
    assert all(shipped)
    path.write_text(json.dumps({f"{NEW},a": f"{old},z"}), encoding="utf-8")
    first = hashes()
    path.write_text(json.dumps({f"{NEW},b": f"{old},z"}), encoding="utf-8")
    second = hashes()
    for a, b, d in zip(shipped[:2], first[:2], second[:2]):
        assert len({a, b, d}) == 3
    assert shipped[2:] == first[2:] == second[2:]
    path.unlink()
    assert hashes() == shipped
    path.with_name("updated_ids.json").write_text(
        json.dumps({NEW: {"a": "renamed"}}), encoding="utf-8")
    renamed = hashes()
    assert renamed[0] == shipped[0] and renamed[1] != shipped[1]
    assert renamed[2:] == shipped[2:]


def _same_sample(left, right):
    """Compare the complete sample without formatting any index or row on failure."""
    return (left.index.identical(right.index) and left.columns.identical(right.columns)
            and left.flags == right.flags and left.equals(right))


@pytest.mark.requires_s3
@pytest.mark.parametrize("country", BASELINES)
@private_held_check
def test_served_proxy_matches_recurrence_even_for_one_wave(country):
    # Independent check on the public IDs after the walk. The user can
    # request just the later wave without building the earlier sample.
    old = BASELINES[country]
    late = ll.Country(country).sample(waves=[NEW]).xs(NEW, level="t").sort_index()
    both = ll.Country(country).sample(waves=[old, NEW])
    unchanged = _same_sample(late, both.xs(NEW, level="t").sort_index())
    assert unchanged
    linked = late.index.get_level_values("i").isin(
        both.xs(old, level="t").index.get_level_values("i"))
    mixed = linked.any() and not linked.all()
    positive = late.weight.notna().all() and late.weight.gt(0).all()
    assert mixed and positive
    if country == "Togo":  # GH #2748: no proxy on the 26 linked against the survey's flag
        gen = import_module("lsms_library.countries.Togo._.panel_ids")
        named = {gen._id_2018(*k) for k in {*gen.LINKED_BY_NAME, (76, 5), (377, 3)}}
        linked &= ~late.index.get_level_values("i").isin(named)
    expected = late.weight.where(linked)
    expected = expected / expected.mean()
    actual = late.panel_weight
    matches = (actual.dtype == expected.dtype and actual.index.identical(expected.index)
               and np.allclose(actual.to_numpy(dtype=float, na_value=np.nan),
                               expected.to_numpy(dtype=float, na_value=np.nan),
                               equal_nan=True, rtol=1e-6, atol=0))
    assert matches


@pytest.mark.requires_s3
@pytest.mark.parametrize("name", ["Senegal", "Togo"])
@private_held_check
def test_reused_country_refreshes_the_id_walk_before_publishing(name, tmp_path, monkeypatch, request):
    # Isolate both L2 caches and the two private maps. A removed link gets
    # its own ID, so a stale in-memory walk is visible even if the *count*
    # of eligible households is right.
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    paths.data_root.cache_clear()
    request.addfinalizer(paths.data_root.cache_clear)
    private = paths.data_root(name) / "_"
    isolated = private.is_relative_to(tmp_path)
    assert isolated
    private.mkdir(parents=True, exist_ok=True)
    country = ll.Country(name, preload_panel_ids=True)

    def later(c):
        return c.sample(waves=[NEW]).xs(NEW, level="t").sort_index()

    initial = later(country)
    links = country.panel_ids.copy()
    updates = {k: v.copy() for k, v in country.updated_ids.items()}
    key = next((k for k in links if k.startswith(f"{NEW},")), None)
    present = key is not None and NEW in updates
    assert present
    source = key.split(",", 1)[1]
    prior = links.pop(key).split(",", 1)[1]
    consistent = updates[NEW].get(source, source) == prior and prior in initial.index
    assert consistent
    replacement = "test-unlinked"
    updates[NEW][source] = replacement
    panel, renames = private / "panel_ids.json", private / "updated_ids.json"
    panel.write_text(json.dumps(links), encoding="utf-8")
    renames.write_text(json.dumps(updates), encoding="utf-8")

    revised = later(country)
    moved = (prior not in revised.index and replacement in revised.index
             and replacement not in initial.index)
    assert moved
    weights_ok = (pd.isna(revised.at[replacement, "panel_weight"])
                  and revised.at[replacement, "weight"] == initial.at[prior, "weight"])
    fresh_agrees = _same_sample(revised, later(ll.Country(name)))
    assert weights_ok and fresh_agrees

    panel.unlink()
    renames.unlink()
    reused_ok = _same_sample(initial, later(country))
    fresh_ok = _same_sample(initial, later(ll.Country(name)))
    assert reused_ok and fresh_ok
