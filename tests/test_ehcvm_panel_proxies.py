"""2021–22 panel proxies follow the registered links in Senegal, Niger and Mali."""
from importlib import import_module
import json

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import paths
from lsms_library.errors import CrosswalkFormatError

COUNTRIES = ("Senegal", "Niger", "Mali")
OLD, NEW = "2018-19", "2021-22"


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


@pytest.mark.parametrize("country", COUNTRIES)
@pytest.mark.parametrize("as_index", [False, True])
def test_original_source_keys_only(country, as_index, crosswalk):
    # A rename, an identity link, a source from Niger's older panel and a
    # same-number newcomer. Only the first two are in this panel.
    sample = crosswalk(country, json.dumps({
        f"{NEW},a": f"{OLD},z", f"{NEW},b": f"{OLD},b", "2014-15,c": "2011-12,d",
    }))
    frame = pd.DataFrame({
        "i": ["z", "c", "a", "b"], "t": NEW, "strata": ["A", "B", "A", "B"],
        "weight": [7., 5., 2., 4.], "panel_weight": [7., 5., 2., 4.],
    }, index=[3, 1, 4, 2])
    if as_index:
        frame = frame.set_index(["t", "i"])
    original = frame.copy()
    out = sample(frame)
    pd.testing.assert_frame_equal(frame, original)
    pd.testing.assert_frame_equal(out.drop(columns=["panel_weight", "Derivation"]),
                                  frame.drop(columns="panel_weight"))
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


def test_private_map_precedes_the_config_and_rejects_corruption(crosswalk, tmp_path):
    sample = crosswalk("Mali", json.dumps({f"{NEW},a": f"{OLD},a"}))
    frame = pd.DataFrame({"i": ["a", "b"], "strata": ["A", "A"], "panel_weight": [2., 3.]})
    private = tmp_path / "data/Mali/_/panel_ids.json"
    private.parent.mkdir(parents=True)
    assert sample(frame).panel_weight.notna().tolist() == [True, False]
    private.write_text(json.dumps({f"{NEW},b": f"{OLD},a"}), encoding="utf-8")
    assert sample(frame).panel_weight.notna().tolist() == [False, True]
    private.write_text("{}", encoding="utf-8")
    with pytest.raises(CrosswalkFormatError, match="panel_ids.json"):
        sample(frame)


@pytest.mark.parametrize("country", COUNTRIES)
def test_only_the_affected_sample_hashes_follow_private_maps(country, tmp_path, monkeypatch):
    c = ll.Country(country)
    monkeypatch.setattr(paths, "data_root", lambda name="": tmp_path / name)
    path = tmp_path / country / "_" / "panel_ids.json"
    path.parent.mkdir(parents=True)

    def hashes():
        return (c[NEW]._input_hash("sample"), c._table_cache_hash("sample", c.waves),
                c[OLD]._input_hash("sample"), c[NEW]._input_hash("household_roster"))

    shipped = hashes()
    assert all(shipped)
    path.write_text(json.dumps({f"{NEW},a": f"{OLD},z"}), encoding="utf-8")
    first = hashes()
    path.write_text(json.dumps({f"{NEW},b": f"{OLD},z"}), encoding="utf-8")
    second = hashes()
    for a, b, d in zip(shipped[:2], first[:2], second[:2]):
        assert len({a, b, d}) == 3
    assert shipped[2:] == first[2:] == second[2:]
    path.unlink()
    assert hashes() == shipped


@pytest.mark.requires_s3
@pytest.mark.parametrize("country", COUNTRIES)
def test_served_proxy_matches_recurrence_even_for_one_wave(country):
    # Independent check on the public IDs after the walk. The user can
    # request just the later wave without building the earlier sample.
    late = ll.Country(country).sample(waves=[NEW]).xs(NEW, level="t").sort_index()
    both = ll.Country(country).sample(waves=[OLD, NEW])
    pd.testing.assert_frame_equal(late, both.xs(NEW, level="t").sort_index())
    linked = late.index.get_level_values("i").isin(
        both.xs(OLD, level="t").index.get_level_values("i"))
    assert linked.any() and not linked.all()
    assert late.weight.notna().all() and late.weight.gt(0).all()
    expected = late.weight.where(linked)
    pd.testing.assert_series_equal(late.panel_weight, (expected / expected.mean()).rename("panel_weight"),
                                   check_exact=False, rtol=1e-6, atol=0)
