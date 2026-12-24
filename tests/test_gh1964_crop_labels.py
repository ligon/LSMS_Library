"""GH #1964 (ruling 2026-12-21): ``labels=`` on ``crop_production`` and
``plot_inputs`` relabels the declared ``crop`` alias of ``j`` through
``Country._relabel_j``'s existing contract.

Before the fix the relabel looked only for a ``j`` level, so a table spelling
it ``crop`` was served unchanged with no warning, at Country and Feature level
(Nigeria ``labels='Aggregate'`` returned its 77 Preferred crop labels).

Data-free: invented frames served through the real accessor, with only the
cache read and the label table patched (the pattern of
``test_gh1710_asset_aggregate_labels.py``).
"""
from contextlib import ExitStack
import warnings
from unittest.mock import patch

import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

from lsms_library import Country, Feature, catalog, paths
from lsms_library.country import LabelPassThroughWarning, _j_alias_level
from lsms_library.errors import LabelUnavailableError

W1 = "2018-19"
CROP_LEVELS = ["t", "i", "plot", "crop", "u"]
INPUT_LEVELS = ["t", "i", "crop", "u"]
CROPS = [("hh1", "p1", "Maize", 10.0), ("hh1", "p1", "Sorghum", 5.0),
         ("hh2", "p1", "Yam", 7.0), ("hh2", "p2", "Cassava", 3.0),
         ("hh3", "p1", "Cowpea", 4.0)]          # Cowpea is not in the crosswalk
AGG = {"Maize": "Cereals", "Sorghum": "Cereals", "Yam": "Roots", "Cassava": "Roots"}


def crop_production():
    frame = pd.DataFrame([(W1, i, p, c, "kg", q) for i, p, c, q in CROPS],
                         columns=CROP_LEVELS + ["Quantity"]).set_index(CROP_LEVELS)
    return frame.astype({"Quantity": "Float64"})


def plot_inputs():
    frame = pd.DataFrame([(W1, i, c, "kg", q) for i, _, c, q in CROPS],
                         columns=INPUT_LEVELS + ["Quantity"]).set_index(INPUT_LEVELS)
    return frame.astype({"Quantity": "Float64"})


def food_items(aggregate=True):
    table = pd.DataFrame({"Preferred Label": list(AGG), "Aggregate Label": list(AGG.values()),
                          "Code": [1, 2, 3, 4]})
    return table if aggregate else table.drop(columns="Aggregate Label")


@pytest.fixture
def installed(tmp_path, monkeypatch):
    root, data = tmp_path / "countries", tmp_path / "data"
    data.mkdir()
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(root))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    for option in ("LSMS_GRAIN_STRICT", "LSMS_NO_CACHE", "LSMS_LABELS_STRICT",
                   "LSMS_QUANTITY_STRICT", "LSMS_READ_STRICT"):
        monkeypatch.delenv(option, raising=False)
    caches = (paths.countries_root, paths.data_root, catalog._country_dirs,
              catalog._all_features)
    for cache in caches:
        cache.cache_clear()
    for cname in ("Nigeria", "Mali"):
        scheme = root / cname / "_" / "data_scheme.yml"
        scheme.parent.mkdir(parents=True)
        scheme.write_text(
            f"Waves: [{W1}]\nData Scheme:\n"
            "  crop_production:\n    index: (t, i, plot, crop, u)\n    Quantity: float\n"
            "  plot_inputs:\n    index: (t, i, crop, u)\n    Quantity: float\n")
    yield root
    for cache in caches:
        cache.cache_clear()


def phase(tables=None):
    tables = tables or {"Nigeria": {"food_items": food_items()},
                        "Mali": {"food_items": food_items(aggregate=False)}}
    raw = {"crop_production": crop_production(), "plot_inputs": plot_inputs()}

    def read(self, method, cache_path, waves):
        return self._restrict_to_waves(raw[method].copy(deep=True), waves), None, None

    stack = ExitStack()
    stack.enter_context(patch.object(Country, "categorical_mapping",
                                     property(lambda self: tables[self.name])))
    stack.enter_context(patch.object(Country, "_read_l2_country_cache", read))
    return stack


def test_the_alias_is_the_declared_one():
    frame = crop_production()
    assert _j_alias_level("crop_production", frame) == "crop"
    assert _j_alias_level("plot_inputs", plot_inputs()) == "crop"
    assert _j_alias_level("food_acquired", frame) is None          # no alias declared
    assert _j_alias_level("crop_production",
                          frame.rename_axis(index={"crop": "j"})) is None  # already j


@pytest.mark.parametrize("table", ["crop_production", "plot_inputs"])
def test_a_second_plain_call_parses_no_yaml(installed, table):
    """Review of #2365, finding 1: the crop branch runs on every call (the
    default is labels='Preferred'), so it must read the cached aliases.  On
    the reviewed head it parsed data_info.yml on each call (0.17 s), making
    small tables 3 to 6 times slower."""
    import yaml
    real = yaml.safe_load
    parses = []

    def counting(stream, *args, **kwargs):
        parses.append(getattr(stream, "name", type(stream).__name__))
        return real(stream, *args, **kwargs)

    with phase():
        c = Country("Nigeria")
        first = getattr(c, table)()                # warms every cached reader
        with patch.object(yaml, "safe_load", counting):
            again = getattr(c, table)()
    assert parses == []
    assert_frame_equal(again, first)


@pytest.mark.parametrize("table", ["crop_production", "plot_inputs"])
def test_country_relabels_the_crop_level(installed, table):
    with phase():
        c = Country("Nigeria")
        fine = getattr(c, table)()
        for same in (None, "Preferred", "Preferred Label"):
            assert_frame_equal(getattr(c, table)(labels=same), fine)
        with pytest.warns(LabelPassThroughWarning, match="Cowpea"):
            agg = getattr(c, table)(labels="Aggregate")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", LabelPassThroughWarning)
            assert_frame_equal(agg, getattr(c, table)(labels="Aggregate Label"))
            assert_frame_equal(agg, getattr(c, table)(labels={"j": "Aggregate"}))
    assert list(agg.index.names) == list(fine.index.names)          # still `crop`
    crops = fine.index.get_level_values("crop")
    relabelled = [AGG.get(c, c) for c in crops]
    # GH #1964 rulings: rows of two source crops on one key are summed
    # (test_gh1964_relabel_sum.py); every other row keeps its default value.
    assert set(agg.index.get_level_values("crop")) == set(relabelled)
    assert agg["Quantity"].sum() == fine["Quantity"].sum()
    assert agg.xs(("hh1", "Cereals"), level=["i", "crop"])["Quantity"].tolist() == [15.0]
    assert agg.attrs["labels_unmatched"]["n_unmatched"] == 1
    assert agg.attrs["labels_unmatched"]["examples"] == ["Cowpea"]


def test_a_country_without_the_column_is_refused_and_feature_drops_it(installed):
    with phase():
        with pytest.raises(LabelUnavailableError, match="Aggregate"):
            Country("Mali").crop_production(labels="Aggregate")
        with pytest.raises(LabelUnavailableError, match="NUMERIC"):
            Country("Nigeria").crop_production(labels="Code")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            pooled = Feature("crop_production")(["Nigeria", "Mali"], labels="Aggregate")
    assert pooled.attrs["labels_unavailable"] == ["Mali"]
    assert pooled.index.get_level_values("country").unique().tolist() == ["Nigeria"]
    assert "j" in pooled.index.names and "crop" not in pooled.index.names
    # The issue's reproducer: Feature used to return the Preferred labels.
    assert set(pooled.index.get_level_values("j")) == {"Cereals", "Roots", "Cowpea"}


@pytest.mark.parametrize("table", ["crop_production", "plot_inputs"])
def test_a_relabel_that_merges_two_crops_sums_them(installed, table):
    """Maize and Sorghum share household hh1 (and plot p1), so both become
    Cereals on one key.  Their other columns agree, so the rulings of
    2026-12-21 serve them as one row, the quantities summed
    (test_gh1964_relabel_sum.py has the rules); nothing is collapsed."""
    with phase():
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            pooled = Feature(table)(["Nigeria"], labels="Aggregate")
    assert pooled.xs("Cereals", level="j")["Quantity"].tolist() == [15.0]
    assert pooled["Quantity"].sum() == sum(q for *_, q in CROPS)
    assert not [w for w in caught if w.category.__name__ == "GrainCollapseWarning"]


def test_feature_default_is_unchanged(installed):
    with phase():
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            pooled = Feature("crop_production")(["Nigeria", "Mali"])
    assert set(pooled.index.get_level_values("j")) == {c for _, _, c, _ in CROPS}
    assert "labels_unavailable" not in pooled.attrs


def test_a_table_with_neither_j_nor_an_alias_is_untouched(installed):
    """A table outside the alias declaration keeps its old behaviour."""
    assert _j_alias_level("household_roster", crop_production()) is None
