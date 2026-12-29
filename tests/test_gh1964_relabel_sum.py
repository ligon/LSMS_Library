"""GH #1964 (rulings 2026-12-21 and 2026-12-22): ``labels=`` on
``crop_production`` and ``plot_inputs`` serves as one the rows its crop
relabel puts on one key.

The rules (``lsms_library/_relabel_sum.py``), for a group of rows from
distinct source crops on one key (the served index, plus ``u`` where ``u`` is
a column): rows that differ only in ``additive: true`` columns are summed
(``min_count=1``), rows that agree in every column included (ruling
2026-12-22, which retired ``::<table>::relabel-dedup``), ``Derivation`` the
union of the rows' keys plus ``::<table>::relabel-sum`` where some additive
column summed two or more recorded values; rows that differ in any other
column -- a missing value against a recorded one included -- are left as the
relabel served them.  ``crop_production``'s ``Area_ha`` is additive (ruling
2026-12-22).

Data-free: invented frames, through the function and through the real
accessor with only the cache read and the label table patched (the pattern of
``test_gh1964_crop_labels.py``).
"""
from contextlib import ExitStack
import json
import warnings
from unittest.mock import patch

import numpy as np
import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

from lsms_library import Country, Feature, catalog, paths
from lsms_library import _relabel_sum as RS
import lsms_library.derivations  # noqa: F401  (the submodule, not ll.derivations)
import sys
D = sys.modules["lsms_library.derivations"]
from lsms_library.country import _attach_table_derivations

W = "2018-19"
CROP_KEY = "::crop_production::relabel-sum"
INPUT_KEY = "::plot_inputs::relabel-sum"
RETIRED = ("::crop_production::relabel-dedup", "::plot_inputs::relabel-dedup")


def frame(rows, levels, columns, dtypes=None):
    df = pd.DataFrame(rows, columns=levels + columns).set_index(levels)
    return df.astype(dtypes or {})


def run(before, mapping, *, table="plot_inputs", level="crop", labels="Aggregate"):
    after = before.rename(index=mapping, level=level)
    return RS.sum_relabel_collisions(before, after, country="Nigeria", table=table,
                                     level=level, labels=labels)


def record(out, table="plot_inputs"):
    return out.attrs[RS.ATTRS_KEY]["Nigeria"][table]


LEVELS = ["t", "i", "plot_id", "input", "crop"]
COLS = ["Quantity", "u", "Purchased", "Quantity_purchased"]
F64 = {"Quantity": "Float64", "Quantity_purchased": "Float64", "Purchased": "boolean"}
MAIZE = {"Maize": "Maize", "Maize (unshelled, on the cob)": "Maize"}
NUTS = {"Groundnuts (shelled)": "Groundnuts", "Groundnuts (unshelled)": "Groundnuts"}


def nigeria():
    """Nigeria plot_inputs' two collisions (one 2010Q3 household, one 2015Q3 household; ids invented)."""
    return frame([
        ("2010Q3", "hhA", "1", "Seed", "Maize", 6.0, "other specify", False, np.nan),
        ("2010Q3", "hhA", "1", "Seed", "Maize (unshelled, on the cob)", 6.0,
         "other specify", True, 6.0),
        ("2015Q3", "hhB", "2", "Seed", "Groundnuts (shelled)", 2.0, "Tiya", False, np.nan),
        ("2015Q3", "hhB", "2", "Seed", "Groundnuts (unshelled)", 4.0, "Tiya", False, np.nan),
        ("2015Q3", "hhB", "2", "Fertilizer", "Groundnuts (shelled)", 1.0, "kg", True, 1.0),
    ], LEVELS, COLS, F64)


def test_the_additive_columns_are_the_declared_ones():
    """Ruling 4: the sum reads `additive: true` from data_info.yml, nothing else.
    `Area_ha` since the ruling of 2026-12-22."""
    RS.additive_columns.cache_clear()
    assert set(RS.additive_columns("plot_inputs")) == {
        "Quantity", "Quantity_purchased", "Value_purchased", "Value_received_as_gift"}
    assert set(RS.additive_columns("crop_production")) == {
        "Quantity", "Quantity_kg", "Quantity_sold", "Quantity_sold_kg", "Value_sold",
        "Value_harvested", "Value_seed", "Value_given", "Value_lost", "Area_ha"}
    assert RS.additive_columns("food_acquired") == ()


def test_in_kind_gifts_do_not_become_purchase_expenditures():
    df = nigeria().iloc[2:4].copy()
    df["Value_received_as_gift"] = [150.0, 300.0]
    df["Value_purchased"] = np.nan
    out = run(df, NUTS)
    assert len(out) == 1
    assert out["Value_received_as_gift"].iloc[0] == 450.0
    assert pd.isna(out["Value_purchased"].iloc[0])


def test_agreeing_group_sums_and_a_disagreeing_one_is_left():
    """Rule 1: hhB's groundnut forms agree and sum (2 + 4); hhA's maize
    forms disagree on Purchased and are served as the relabel left them."""
    out = run(nigeria(), {**MAIZE, **NUTS})
    nuts = out.xs(("hhB", "Seed", "Groundnuts"), level=["i", "input", "crop"])
    assert len(nuts) == 1 and nuts["Quantity"].iloc[0] == 6.0
    assert nuts["Purchased"].iloc[0] == False                       # noqa: E712
    assert pd.isna(nuts["Quantity_purchased"].iloc[0])               # all NA stays NA
    assert nuts[D.COLUMN].iloc[0] == INPUT_KEY
    maize = out.xs(("hhA", "Maize"), level=["i", "crop"])
    assert sorted(maize["Purchased"].tolist()) == [False, True]
    assert maize[D.COLUMN].isna().all()
    assert len(out) == 4
    report = record(out)
    assert (report["groups"], report["summed"], report["left"]) == (2, 1, 1)
    assert report["rows_merged"] == 1 and report["keyed_sum"] == 1
    assert report["summed_identical"] == 0 and "deduplicated" not in report
    # Quantity_purchased differs too, but it is additive: only Purchased vetoes.
    assert report["left_columns"] == {"Purchased": 1}
    assert report["by_wave"]["2010Q3"]["left"] == 1
    assert report["by_wave"]["2015Q3"]["summed"] == 1


def test_missing_against_recorded_is_a_disagreement():
    before = nigeria().iloc[2:4].copy()
    before["Improved"] = pd.array([pd.NA, False], dtype="boolean")
    out = run(before, NUTS)
    assert len(out) == 2 and record(out)["left_columns"] == {"Improved": 1}


def test_only_the_identical_unit_label_sums():
    """Rule 2: `u` is part of the key, a column here as in Nigeria."""
    before = nigeria().iloc[2:4].copy()
    before["u"] = ["Tiya", "kg"]
    out = run(before, NUTS)
    assert len(out) == 2 and RS.ATTRS_KEY not in out.attrs


def test_identical_rows_are_summed():
    """Ruling 2026-12-22: rows of two source crops that agree in every column
    are two records that happen to agree, summed like any other group (3 + 3),
    stamped relabel-sum, and counted as summed_identical."""
    before = nigeria().iloc[2:4].copy()
    before["Quantity"] = pd.array([3.0, 3.0], dtype="Float64")
    out = run(before, NUTS)
    assert out["Quantity"].tolist() == [6.0] and out[D.COLUMN].tolist() == [INPUT_KEY]
    report = record(out)
    assert (report["summed"], report["summed_identical"], report["keyed_sum"],
            report["rows_merged"]) == (1, 1, 1, 1)
    assert report["by_wave"]["2015Q3"]["summed_identical"] == 1
    assert "deduplicated" not in report
    assert "deduplicated_groups" not in report["by_wave"]["2015Q3"]


def test_the_record_is_plain_json_and_survives_to_parquet(tmp_path):
    """A user's ``df.to_parquet()`` json-dumps ``df.attrs`` with no ``default=``
    (pandas ``io/parquet.py``), so the record may hold builtins only -- here an
    identical group, a summed one and a left one, the last two with no unit."""
    before = frame([
        ("2010Q3", "hhA", "1", "Seed", "Maize", 6.0, None, False, np.nan),
        ("2010Q3", "hhA", "1", "Seed", "Maize (unshelled, on the cob)", 6.0,
         None, True, 6.0),
        ("2015Q3", "hhB", "2", "Seed", "Groundnuts (shelled)", 3.0, None, False, np.nan),
        ("2015Q3", "hhB", "2", "Seed", "Groundnuts (unshelled)", 3.0, None, False, np.nan),
        ("2015Q3", "hhB", "2", "Fertilizer", "Groundnuts (shelled)", 1.0, "kg", True, 1.0),
        ("2015Q3", "hhB", "2", "Fertilizer", "Groundnuts (unshelled)", 2.0, "kg", True, 1.0),
    ], LEVELS, COLS, {**F64, "u": "string"})
    out = run(before, {**MAIZE, **NUTS})
    report = record(out)
    assert (report["summed"], report["summed_identical"], report["left"]) == (2, 1, 1)
    assert report["left_examples"][0]["key"]["u"] is None
    assert json.loads(json.dumps(out.attrs))[RS.ATTRS_KEY] == out.attrs[RS.ATTRS_KEY]
    path = tmp_path / "relabelled.parquet"
    out.to_parquet(path)
    assert pd.read_parquet(path).attrs[RS.ATTRS_KEY] == out.attrs[RS.ATTRS_KEY]


def test_a_derivation_key_is_provenance_not_a_difference():
    """Identical values under different keys: still identical, keys unioned."""
    before = nigeria().iloc[2:4].copy()
    before["Quantity"] = pd.array([3.0, 3.0], dtype="Float64")
    before[D.COLUMN] = pd.array(["Nigeria::plot_inputs::x", pd.NA], dtype="string")
    out = run(before, NUTS)
    assert out["Quantity"].tolist() == [6.0]
    assert out[D.COLUMN].tolist() == [f"{INPUT_KEY}+Nigeria::plot_inputs::x"]
    assert record(out)["summed_identical"] == 1


def test_a_group_with_one_differing_row_is_not_identical():
    """Three forms, two identical and one not: the group sums, all three."""
    levels = ["t", "i", "plot_id", "j", "u"]
    before = frame([(W, "h", "p", "A", "kg", 3.0), (W, "h", "p", "B", "kg", 3.0),
                    (W, "h", "p", "C", "kg", 1.0)], levels, ["Quantity"],
                   {"Quantity": "Float64"})
    out = run(before, {"A": "X", "B": "X", "C": "X"}, table="crop_production", level="j")
    assert out["Quantity"].tolist() == [7.0] and out[D.COLUMN].tolist() == [CROP_KEY]
    assert record(out, "crop_production")["rows_merged"] == 2
    assert record(out, "crop_production")["summed_identical"] == 0


def test_an_all_missing_group_keeps_its_values_without_a_key():
    """Uganda's all-blank groups: summed (min_count=1), so NA stays NA, one
    row is served, and no key is stamped (no two recorded values added)."""
    before = nigeria().iloc[2:4].copy()
    before["Quantity"] = pd.array([pd.NA, pd.NA], dtype="Float64")
    out = run(before, NUTS)
    assert len(out) == 1 and pd.isna(out["Quantity"].iloc[0])
    assert pd.isna(out["Quantity_purchased"].iloc[0])
    assert D.COLUMN not in out.columns
    report = record(out)
    assert (report["summed"], report["summed_identical"], report["keyed_sum"]) == (1, 1, 0)


def test_an_identical_group_with_no_additive_column_is_one_row_without_a_key():
    """Nothing to add, so nothing is summed and nothing is stamped: the rows
    agree, one is served, and no Derivation column is added (the retired
    relabel-dedup stamped every such group)."""
    before = nigeria().iloc[2:4][["u", "Purchased"]].copy()
    out = run(before, NUTS)
    assert len(out) == 1 and out["Purchased"].tolist() == [False]
    assert D.COLUMN not in out.columns
    report = record(out)
    assert (report["summed"], report["summed_identical"], report["keyed_sum"]) == (1, 1, 0)
    assert report["additive"] == []


def test_a_zero_harvest_group_keeps_its_value_and_is_stamped():
    """Groups with no harvest keep their values: 0 + 0 is 0.  Two recorded
    values were added, so the row carries the sum key."""
    before = nigeria().iloc[2:4].copy()
    before["Quantity"] = pd.array([0.0, 0.0], dtype="Float64")
    out = run(before, NUTS)
    assert out["Quantity"].tolist() == [0.0] and out[D.COLUMN].tolist() == [INPUT_KEY]


def test_a_single_recorded_value_sums_without_a_key():
    before = nigeria().iloc[2:4].copy()
    before["Quantity"] = pd.array([pd.NA, 4.0], dtype="Float64")
    out = run(before, NUTS)
    assert out["Quantity"].tolist() == [4.0]
    assert D.COLUMN not in out.columns       # no row keyed: no column added
    assert (record(out)["summed"], record(out)["keyed_sum"]) == (1, 0)


def test_rows_of_one_source_crop_are_not_a_relabel_collision():
    before = nigeria().iloc[[2, 2]].copy()
    out = run(before, NUTS)
    assert len(out) == 2
    assert record(out)["left_one_source_crop"] == 1
    assert record(out)["left_mixed"] == 0


def test_a_mixed_group_is_left_warned_and_counted_as_mixed():
    """Review of #2365, finding 2: two rows of one source crop and one of
    another on one key.  The relabel put the second crop on a key the first
    already repeated, so the group is not summed (that would also merge the
    repeated rows, which the relabel did not make); it is left, it warns, and
    it is counted as `left_mixed`, not as one source crop."""
    before = nigeria().iloc[[2, 2, 3]].copy()      # shelled twice, unshelled once
    out, seen = collisions(lambda: run(before, NUTS))
    assert len(out) == 3                           # left as the relabel served it
    assert out["Quantity"].tolist() == [2.0, 2.0, 4.0]
    assert len(seen) == 1
    msg = str(seen[0].message)
    for part in ("1 group(s) put a source crop on a key", "2015Q3: 1", "'left_mixed'"):
        assert part in msg, part
    report = record(out)
    assert (report["left"], report["left_mixed"], report["left_disagree"],
            report["left_one_source_crop"], report["summed"]) == (1, 1, 0, 0, 0)
    assert report["by_wave"]["2015Q3"]["left_mixed"] == 1
    assert report["left_examples"][0]["mixed"] is True
    assert report["left_examples"][0]["one_source_crop"] is False


def test_an_area_sums_with_the_harvest():
    """Ruling 2026-12-22: crop_production's Area_ha is additive (EthiopiaRHS's
    is each crop's share of its plots).  Equal or different, areas add, so a
    yield is kept; a missing area beside a recorded one sums to that one
    (min_count=1).  A non-additive column still leaves the group."""
    levels = ["t", "i", "plot_id", "j", "u"]
    before = frame([(W, "h", "p", "Avocado", "kg", 5.0, 0.4, 100.0, 2.0),
                    (W, "h", "p", "Pawpaw", "kg", 3.0, 0.4, 50.0, 2.0)],
                   levels, ["Quantity", "Area_ha", "Value_sold", "KgFactor"],
                   {"Quantity": "Float64", "Area_ha": "Float64", "Value_sold": "Float64",
                    "KgFactor": "Float64"})
    fruit = {"Avocado": "Other Fruits", "Pawpaw": "Other Fruits"}
    out = run(before, fruit, table="crop_production", level="j")
    assert out["Area_ha"].tolist() == [0.8]
    assert out["Quantity"].tolist() == [8.0] and out["Value_sold"].tolist() == [150.0]
    assert out[D.COLUMN].tolist() == [CROP_KEY]
    before["Area_ha"] = pd.array([0.4, 0.2], dtype="Float64")
    out = run(before, fruit, table="crop_production", level="j")
    assert out["Area_ha"].tolist() == [pytest.approx(0.6)] and len(out) == 1
    before["Area_ha"] = pd.array([0.4, pd.NA], dtype="Float64")
    out = run(before, fruit, table="crop_production", level="j")
    assert out["Area_ha"].tolist() == [0.4] and out["Quantity"].tolist() == [8.0]
    before["KgFactor"] = pd.array([2.0, 1.0], dtype="Float64")
    out = run(before, fruit, table="crop_production", level="j")
    assert len(out) == 2
    assert record(out, "crop_production")["left_columns"] == {"KgFactor": 1}


def test_an_identical_crop_group_doubles_harvest_and_area_alike():
    """EthiopiaRHS's 47 harvested identical groups: both columns double, so the
    yield (Quantity / Area_ha) is the one each row recorded."""
    levels = ["t", "i", "v", "j", "u"]
    before = frame([("1997", "h", "v", "Maize", "kg", 200.0, 0.25),
                    ("1997", "h", "v", "Sorghum", "kg", 200.0, 0.25)],
                   levels, ["Quantity", "Area_ha"], {"Quantity": "Float64", "Area_ha": "Float64"})
    out = run(before, {"Maize": "Cereals", "Sorghum": "Cereals"},
              table="crop_production", level="j")
    assert out["Quantity"].tolist() == [400.0] and out["Area_ha"].tolist() == [0.5]
    assert (out["Quantity"] / out["Area_ha"]).tolist() == [800.0]
    assert record(out, "crop_production")["summed_identical"] == 1


def test_ghanalss_crops_map_one_to_one_under_every_label_column():
    """The premise of declaring ``Area_ha`` additive (ruling 2026-12-22).
    GhanaLSS 1987-88 and 1988-89 serve Q2's acres harvested, which overlap
    where a household intercrops (its crop areas sum to a median 2.0 times
    its farmed acres where any line is intercropped, measured 2026-12-22),
    so they must never be summed.  They are not, because no label
    column gives two of its crops one label.  Config only: the real relabel,
    on every crop code's label, under every text column of its label table."""
    c = Country("GhanaLSS")
    mapping = c.categorical_mapping
    crops = sorted(mapping["agric_crop"]["Label"].dropna().astype(str).str.strip())
    assert len(crops) == 32
    frame_ = pd.DataFrame({"Quantity": 1.0},
                          index=pd.MultiIndex.from_product([["h"], crops], names=["i", "j"]))
    table = mapping["harmonize_food"]
    columns = [x for x in table.columns
               if x != "Preferred Label" and not pd.api.types.is_numeric_dtype(table[x])]
    assert "Aggregate Label" in columns
    for col in columns:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            out = c._relabel_j(frame_, col, reaggregate=False, level="j")
        assert out.index.is_unique, (col, out.index[out.index.duplicated()].tolist())


def test_existing_derivation_keys_are_kept_in_the_union():
    before = nigeria().iloc[2:4].copy()
    before[D.COLUMN] = pd.array(["Nigeria::plot_inputs::x", pd.NA], dtype="string")
    out = run(before, NUTS)
    assert out[D.COLUMN].tolist() == [f"{INPUT_KEY}+Nigeria::plot_inputs::x"]


@pytest.mark.parametrize("table,labels", [("food_acquired", "Aggregate"),
                                          ("plot_inputs", None),
                                          ("plot_inputs", "Preferred Label")])
def test_out_of_scope_calls_are_untouched(table, labels):
    before = nigeria()
    after = before.rename(index={**MAIZE, **NUTS}, level="crop")
    out = RS.sum_relabel_collisions(before, after, country="Nigeria", table=table,
                                    level="crop", labels=labels)
    assert out is after and RS.ATTRS_KEY not in out.attrs


def test_derivation_inputs_are_the_rows_before_the_merge():
    RS._RELABEL_ROWS.clear()
    run(nigeria(), {**MAIZE, **NUTS})
    assert not hasattr(RS, "plot_inputs_dedup_inputs")
    rows = RS.plot_inputs_inputs()
    assert sorted(rows["crop"]) == ["Groundnuts (shelled)", "Groundnuts (unshelled)"]
    assert rows["Quantity"].tolist() == [2.0, 4.0]
    assert set(rows["label"]) == {"Groundnuts"} and set(rows["country"]) == {"Nigeria"}
    assert rows.attrs["id_converted"] is True
    assert len(RS.plot_inputs_inputs(wave="2010Q3")) == 0
    assert len(RS.crop_production_inputs()) == 0
    twin = nigeria().iloc[2:4].copy()
    twin["Quantity"] = pd.array([3.0, 3.0], dtype="Float64")
    run(twin, NUTS)
    rows = RS.plot_inputs_inputs(wave="2015Q3")
    assert rows["crop"].tolist() == ["Groundnuts (shelled)", "Groundnuts (unshelled)"]
    assert rows["Quantity"].tolist() == [3.0, 3.0]


def test_the_entries_are_registered_and_resolve():
    records = D.framework_records()
    assert not set(RETIRED) & set(records)       # retired 2026-12-22
    assert not hasattr(RS, "RELABEL_DEDUP_KEYS")
    assert "Area_ha" in records[CROP_KEY].columns
    for key in (CROP_KEY, INPUT_KEY):
        rec = records[key]
        assert D.resolve_callable(rec.function) is RS.sum_relabel_collisions
        assert callable(D.resolve_callable(rec.inputs))
        assert all(a["basis"] == "modelling-choice" for a in rec.assumptions)


def test_a_default_frame_does_not_list_the_entry():
    """The attach lists every registered entry at rows 0; the relabel-sum one
    is unlisted unless a row carries it (the GH #2147 pattern)."""
    for table in ("crop_production", "plot_inputs"):
        df = nigeria()
        _attach_table_derivations(df, "Nigeria", table)
        summary = (df.attrs.get(D.ATTRS_KEY) or {}).get("Nigeria") or {}
        assert not ({RS.RELABEL_SUM_KEYS[table], *RETIRED} & set(summary))


# --- through the accessor ---------------------------------------------------

def j_crops():
    """A country indexing crop_production by `j` (Uganda's spelling)."""
    return frame([(W, "h1", "p1", "Avocado", "kg", 5.0, 120.0),
                  (W, "h1", "p1", "Pawpaw", "kg", 3.0, 120.0),
                  (W, "h2", "p1", "Avocado", "kg", 5.0, 120.0),
                  (W, "h2", "p1", "Pawpaw", "kg", 3.0, 20.0)],
                 ["t", "i", "plot_id", "j", "u"], ["Quantity", "KgFactor"],
                 {"Quantity": "Float64", "KgFactor": "Float64"})


def alias_inputs():
    return nigeria().droplevel("plot_id").rename(index={"2010Q3": W, "2015Q3": W},
                                                 level="t")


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
    for cname, scheme_text in (
            ("Nigeria", "  plot_inputs:\n    index: (t, i, input, crop)\n"
                        "    Quantity: float\n"
                        "  crop_production:\n    index: (t, i, plot_id, j, u)\n"
                        "    Quantity: float\n"),
            ("Uganda", "  crop_production:\n    index: (t, i, plot_id, j, u)\n"
                       "    Quantity: float\n")):
        scheme = root / cname / "_" / "data_scheme.yml"
        scheme.parent.mkdir(parents=True)
        scheme.write_text(f"Waves: [{W}]\nData Scheme:\n" + scheme_text)
    yield root
    for cache in caches:
        cache.cache_clear()


def phase(raw=None):
    labels = pd.DataFrame({
        "Preferred Label": [*MAIZE, *NUTS, "Avocado", "Pawpaw"],
        "Aggregate Label": [*MAIZE.values(), *NUTS.values(), "Other Fruits", "Other Fruits"]})
    raw = raw or {("Nigeria", "plot_inputs"): alias_inputs(),
                  ("Uganda", "crop_production"): j_crops()}

    def read(self, method, cache_path, waves):
        return self._restrict_to_waves(raw[self.name, method].copy(deep=True), waves), None, None

    stack = ExitStack()
    stack.enter_context(patch.object(Country, "categorical_mapping",
                                     property(lambda self: {"food_items": labels})))
    stack.enter_context(patch.object(Country, "_read_l2_country_cache", read))
    return stack


def test_the_accessor_sums_on_the_crop_alias(installed):
    with phase(), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        c = Country("Nigeria")
        fine = c.plot_inputs()
        agg = c.plot_inputs(labels="Aggregate")
    assert len(fine) == 5 and len(agg) == 4
    assert agg.xs("Groundnuts", level="crop")["Quantity"].tolist() == [6.0, 1.0]
    assert agg.attrs["derivations"]["Nigeria"][INPUT_KEY]["rows"] == 1
    assert INPUT_KEY not in (fine.attrs.get("derivations") or {}).get("Nigeria", {})
    assert RS.ATTRS_KEY not in fine.attrs
    assert agg.attrs[RS.ATTRS_KEY]["Nigeria"]["plot_inputs"]["left"] == 1


def test_the_accessor_sums_on_j(installed):
    """h1's two fruits agree on KgFactor and sum; h2's do not and are left."""
    with phase(), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        agg = Country("Uganda").crop_production(labels="Aggregate")
    assert agg.xs("h1", level="i")["Quantity"].tolist() == [8.0]
    assert sorted(agg.xs("h2", level="i")["Quantity"].tolist()) == [3.0, 5.0]
    assert agg.attrs[RS.ATTRS_KEY]["Uganda"]["crop_production"]["left_columns"] == {
        "KgFactor": 1}


def test_feature_keeps_a_summed_country_under_strict_and_drops_a_left_one(
        installed, monkeypatch):
    """Nigeria's `u` is a column, so Feature promotes it and collapses a key
    that is still repeated: the left hhA-shaped group stays loud (and fatal
    under LSMS_GRAIN_STRICT); with it removed, the summed frame passes."""
    monkeypatch.setenv("LSMS_GRAIN_STRICT", "1")
    with phase(), warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        loud = Feature("plot_inputs")(["Nigeria"], labels="Aggregate")
    assert len(loud) == 0
    assert any("GrainCollapseError" in str(w.message) for w in caught)
    with phase() as stack, warnings.catch_warnings():
        warnings.simplefilter("ignore")
        only_nuts = alias_inputs().iloc[2:]
        stack.enter_context(patch.object(
            Country, "_read_l2_country_cache",
            lambda self, method, cache_path, waves: (only_nuts.copy(deep=True), None, None)))
        kept = Feature("plot_inputs")(["Nigeria"], labels="Aggregate")
    assert set(kept.index.get_level_values("country")) == {"Nigeria"}
    assert kept.xs("Groundnuts", level="j")["Quantity"].tolist() == [6.0, 1.0]
    # The record survives Feature's concat (feature._ATTRS_CARRIERS).
    assert kept.attrs[RS.ATTRS_KEY]["Nigeria"]["plot_inputs"]["summed"] == 1


def test_an_identical_pair_sums_through_the_accessor_and_feature(installed):
    """An identical pair is summed with the sum key (ruling 2026-12-22), stated
    in the derivations summary, and counted in a record Feature carries."""
    twin = j_crops().iloc[:2].copy()
    twin["Quantity"] = pd.array([3.0, 3.0], dtype="Float64")
    raw = {("Uganda", "crop_production"): twin}
    with phase(raw), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        agg = Country("Uganda").crop_production(labels="Aggregate")
        fine = Country("Uganda").crop_production()
        assembled = Feature("crop_production")(["Uganda"], labels="Aggregate")
    assert agg["Quantity"].tolist() == [6.0]
    assert agg[D.COLUMN].tolist() == [CROP_KEY]
    assert agg.attrs["derivations"]["Uganda"][CROP_KEY]["rows"] == 1
    assert not set(RETIRED) & set(agg.attrs["derivations"]["Uganda"])
    assert len(fine) == 2 and RS.ATTRS_KEY not in fine.attrs
    assert assembled["Quantity"].tolist() == [6.0]
    rec = assembled.attrs[RS.ATTRS_KEY]["Uganda"]["crop_production"]
    assert (rec["summed"], rec["summed_identical"]) == (1, 1)
    assert rec["labels"] == "Aggregate"


def test_two_countries_records_survive_the_concat(installed):
    """Two countries' records differ, so the concat drops them unless the
    carrier re-attaches them (one country alone keeps its attrs anyway)."""
    twin = j_crops().iloc[:2].copy()
    twin["Quantity"] = pd.array([3.0, 3.0], dtype="Float64")
    raw = {("Uganda", "crop_production"): twin, ("Nigeria", "crop_production"): j_crops()}
    with phase(raw), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assembled = Feature("crop_production")(["Uganda", "Nigeria"], labels="Aggregate")
    rec = assembled.attrs[RS.ATTRS_KEY]
    assert rec["Uganda"]["crop_production"]["summed_identical"] == 1
    assert (rec["Nigeria"]["crop_production"]["summed"],
            rec["Nigeria"]["crop_production"]["left"]) == (1, 1)


def test_a_labels_frame_round_trips_parquet(installed, tmp_path):
    """The Country frame and the two-country Feature frame, with every attrs
    record they carry, survive a user's ``to_parquet`` -- this record included."""
    twin = j_crops().iloc[:2].copy()
    twin["Quantity"] = pd.array([3.0, 3.0], dtype="Float64")
    raw = {("Uganda", "crop_production"): twin, ("Nigeria", "crop_production"): j_crops()}
    with phase(raw), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        agg = Country("Uganda").crop_production(labels="Aggregate")
        assembled = Feature("crop_production")(["Uganda", "Nigeria"], labels="Aggregate")
    for name, df in (("country", agg), ("feature", assembled)):
        path = tmp_path / f"{name}.parquet"
        df.to_parquet(path)
        assert pd.read_parquet(path).attrs[RS.ATTRS_KEY] == df.attrs[RS.ATTRS_KEY]


# --- a left group warns (ruling 2026-12-21) ---------------------------------

def collisions(call):
    """Run *call* with every warning recorded; return its result and the
    LabelCollisionWarnings it raised."""
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        out = call()
    return out, [w for w in seen if issubclass(w.category, RS.LabelCollisionWarning)]


def test_a_left_group_warns_naming_country_table_wave_and_count():
    out, seen = collisions(lambda: run(nigeria(), {**MAIZE, **NUTS}))
    assert len(seen) == 1
    msg = str(seen[0].message)
    for part in ("Nigeria plot_inputs(labels='Aggregate')", "1 group(s)", "'crop'",
                 "2010Q3: 1", "Purchased (1)", "'labels_collisions'", "'left_disagree'"):
        assert part in msg, part
    assert "2015Q3" not in msg                  # its group was summed, not left
    report = record(out)
    assert report["left_disagree"] == 1
    assert report["by_wave"]["2010Q3"]["left_disagree"] == 1
    assert report["by_wave"]["2015Q3"]["left_disagree"] == 0
    assert len(out) == 4                        # the left group is still served twice


def test_the_count_is_per_wave():
    two = pd.concat([nigeria().iloc[:2],
                     nigeria().iloc[:2].rename(index={"2010Q3": "2012Q3"}, level="t"),
                     nigeria().iloc[:2].rename(index={"hhA": "hhA2"}, level="i")])
    out, seen = collisions(lambda: run(two, MAIZE))
    assert len(seen) == 1
    assert "3 group(s)" in str(seen[0].message)
    assert "2010Q3: 2, 2012Q3: 1" in str(seen[0].message)
    assert {w: r["left_disagree"] for w, r in record(out)["by_wave"].items()} == {
        "2010Q3": 2, "2012Q3": 1}


def test_every_call_that_serves_one_warns():
    for _ in range(3):
        assert len(collisions(lambda: run(nigeria(), {**MAIZE, **NUTS}))[1]) == 1


def _identical_pair():
    before = nigeria().iloc[2:4].copy()
    before["Quantity"] = pd.array([3.0, 3.0], dtype="Float64")
    return before


@pytest.mark.parametrize("make,mapping", [
    (lambda: nigeria().iloc[2:4].copy(), NUTS),     # summed
    (_identical_pair, NUTS),                       # identical, summed
    (lambda: nigeria().iloc[[2, 2]].copy(), NUTS),  # one source crop, left
    (lambda: nigeria(), {}),                        # no key repeats
], ids=["summed", "identical-summed", "one-source-crop", "no-collision"])
def test_no_warning_without_a_left_group_of_distinct_crops(make, mapping):
    out, seen = collisions(lambda: run(make(), mapping))
    assert seen == []
    if RS.ATTRS_KEY in out.attrs:              # and nothing counted as one
        report = record(out)
        assert report["left_disagree"] == 0
        assert all(r["left_disagree"] == 0 for r in report["by_wave"].values())


def test_no_warning_outside_the_two_tables_or_without_labels():
    before = nigeria()
    after = before.rename(index={**MAIZE, **NUTS}, level="crop")
    for table, labels in (("food_acquired", "Aggregate"), ("plot_inputs", None),
                          ("plot_inputs", "Preferred Label")):
        _, seen = collisions(lambda: RS.sum_relabel_collisions(
            before, after, country="Nigeria", table=table, level="crop", labels=labels))
        assert seen == []


@pytest.mark.parametrize("lever", ["LSMS_LABELS_STRICT", "LSMS_GRAIN_STRICT",
                                   "LSMS_READ_STRICT", "LSMS_QUANTITY_STRICT"])
def test_no_strict_lever_makes_it_fatal(monkeypatch, lever):
    """The ruling: no strict lever yet.  It warns, and the frame is served."""
    monkeypatch.setenv(lever, "1")
    out, seen = collisions(lambda: run(nigeria(), {**MAIZE, **NUTS}))
    assert len(seen) == 1 and len(out) == 4


def test_its_own_class_beside_the_other_label_warnings():
    from lsms_library import country as C
    cls = RS.LabelCollisionWarning
    assert C.LabelCollisionWarning is cls and issubclass(cls, RuntimeWarning)
    for other in (C.LabelPassThroughWarning, C.LabelAmbiguousWarning,
                  C.GrainCollapseWarning):
        assert not issubclass(cls, other) and not issubclass(other, cls)


def test_the_accessor_warns_on_j_and_on_the_crop_alias(installed):
    with phase():
        _, on_j = collisions(lambda: Country("Uganda").crop_production(labels="Aggregate"))
        _, alias = collisions(lambda: Country("Nigeria").plot_inputs(labels="Aggregate"))
        _, plain = collisions(lambda: Country("Uganda").crop_production())
    assert len(on_j) == 1 and len(alias) == 1 and plain == []
    assert "Uganda crop_production(labels='Aggregate')" in str(on_j[0].message)
    assert f"{W}: 1" in str(on_j[0].message) and "KgFactor (1)" in str(on_j[0].message)
    assert "Nigeria plot_inputs(labels='Aggregate')" in str(alias[0].message)
    assert "'crop'" in str(alias[0].message)


def test_single_country_feature_warns_and_carries_the_count(installed):
    with phase():
        out, seen = collisions(
            lambda: Feature("crop_production")(["Uganda"], labels="Aggregate"))
    assert len(seen) == 1
    assert "Uganda crop_production(labels='Aggregate')" in str(seen[0].message)
    rec = out.attrs[RS.ATTRS_KEY]["Uganda"]["crop_production"]
    assert rec["left_disagree"] == 1 and rec["by_wave"][W]["left_disagree"] == 1
