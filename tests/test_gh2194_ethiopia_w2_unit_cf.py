"""Ethiopia W2 auxiliary conversion-table unit code and its candidate factor -- GH #2194.

``sect9_ph_w2`` carries ``ph_s9q04_b_cf``, "Conversion factor unit code (for
merging with Crop_CF_Wave2)".  ``crop_production`` serves it as recorded on
every W2 §9 line that records it (``Unit_cf_code``) with its value label
(``Unit_cf``).  On a harvest whose reported unit is Other (Specify) it names the
unit the write-in describes, and :func:`ethiopia.crop_cf_candidates` offers the
national Crop_CF factor for (original crop code, that unit code) at READ time,
never stored and never on a kilogram rung (the GH #852 convention).  The reported
unit and quantity are unchanged; a sale keeps its own unit.

Two tiers: synthetic (no microdata), and ``requires_s3`` tests of the served
table and the function against the files, which pin the issue's counts.
"""
from __future__ import annotations

import importlib.util
import re
import sys
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root

ROOT = countries_root() / "Ethiopia"
NEW = ["Unit_cf_code", "Unit_cf"]
OTHER = "Other (Specify)"


@pytest.fixture(scope="module")
def eth():
    path = ROOT / "_" / "ethiopia.py"
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("ethiopia_2194_test", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


# ---------------------------------------------------------------------------
# synthetic: the builder
# ---------------------------------------------------------------------------

W2 = dict(hhid="household_id", holder_id="holder_id", parcel_id="parcel_id",
          field_id="field_id", crop_code="crop_code", quantity="qty",
          s_crop_code="crop_code", s_sold_flag="sold", s_qty="sqty", s_value="sval",
          kg_estimate="est", unit_cf="cf")


def _harvest(rows):
    return pd.DataFrame(rows, columns=["household_id", "holder_id", "parcel_id", "field_id",
                                       "crop_code", "qty", "est", "cf"])


def _sale(rows=()):
    return pd.DataFrame(list(rows), columns=["holder_id", "crop_code", "sold", "sqty", "sval"]
                        ).assign(household_id=lambda d: "H" + d["holder_id"].astype(str))


def _build(eth, harvest, units, cf_labels, colmap=W2, sale=None):
    return eth.crop_production_for_wave(
        "2013-14", harvest, None, _sale() if sale is None else sale, colmap,
        unit_labels=pd.Series(units, dtype=object), unit_cf_labels=pd.Series(cf_labels, dtype=object))


ROWS = [("H", "1", 1, 1, 1, 3.0, 40.0, 106),        # Other, code 106 MADABERIA/...
        ("H", "1", 1, 2, 2, 2.0, 30.0, 999),        # Other, a code with no table row
        ("H", "1", 1, 3, 3, 4.0, 20.0, np.nan),     # Other, no code: missing stays missing
        ("H", "1", 1, 4, 5, 5.0, 5.0, 1),           # Kg, the code restates the unit
        ("H", "1", 1, 5, 7, 1.0, 9.0, 20)]          # a code with no value label
UNITS = ["14. Others(Specify)", "14. Others(Specify)", "14. Others(Specify)", "1. Kilogram",
         "1. Kilogram"]
LABELS = ["MADABERIA/NUSE/SHERA/CHERET", "SOME UNIT", np.nan, "KILOGRAM", 20.0]


def test_the_code_and_its_label_are_served_as_recorded(eth):
    df = _build(eth, _harvest(ROWS), UNITS, LABELS)
    flat = df.reset_index()
    assert flat["u"].tolist() == [OTHER, OTHER, OTHER, "Kg", "Kg"]        # unchanged
    assert flat["Quantity"].tolist() == [3.0, 2.0, 4.0, 5.0, 1.0]
    assert str(df["Unit_cf_code"].dtype) == "Int64" and str(df["Unit_cf"].dtype) == "string"
    assert flat["Unit_cf_code"].tolist()[:2] == [106, 999] and pd.isna(flat["Unit_cf_code"][2])
    assert flat["Unit_cf_code"].tolist()[3:] == [1, 20]
    # a label is text the file attaches; an unlabelled code has none
    assert flat["Unit_cf"].tolist()[:2] == ["MADABERIA/NUSE/SHERA/CHERET", "SOME UNIT"]
    assert pd.isna(flat["Unit_cf"][2]) and flat["Unit_cf"][3] == "KILOGRAM" and pd.isna(flat["Unit_cf"][4])
    assert list(df.columns[-4:]) == ["Quantity_kg_estimate", "Quantity_kg_estimate_source"] + NEW


def test_without_the_key_nothing_else_moves(eth):
    df = _build(eth, _harvest(ROWS), UNITS, LABELS)
    colmap = {k: v for k, v in W2.items() if k != "unit_cf"}
    without = eth.crop_production_for_wave(
        "2013-14", _harvest(ROWS), None, _sale(), colmap,
        unit_labels=pd.Series(UNITS, dtype=object))
    assert not set(NEW) & set(without.columns)
    pd.testing.assert_frame_equal(df.drop(columns=NEW), without)


def test_the_exact_repeat_rule(eth):
    """A record repeating another in every column is dropped once; one differing
    only in its auxiliary code is a different record, refused (one W2 line)."""
    rows = [ROWS[0], ROWS[0], ROWS[3]]
    with pytest.warns(eth.Sect9RepeatRecordWarning, match="dropped 1"):
        df = _build(eth, _harvest(rows), [UNITS[0]] * 2 + [UNITS[3]], [LABELS[0]] * 2 + [LABELS[3]])
    assert df["Unit_cf_code"].tolist() == [106, 1]
    assert df["Unit_cf"].tolist() == ["MADABERIA/NUSE/SHERA/CHERET", "KILOGRAM"]
    other = list(ROWS[0][:-1]) + [107]
    with pytest.raises(ValueError, match="does not identify every"):
        _build(eth, _harvest([ROWS[0], tuple(other)]), [UNITS[0]] * 2, [LABELS[0], "TASA"])


def test_a_farm_level_row_has_no_code(eth):
    rows = [("H", "1", 1, 1, 1, 3.0, 40.0, 106), ("H", "1", 1, 2, 1, 2.0, 30.0, 106)]
    df = _build(eth, _harvest(rows), [UNITS[0]] * 2, [LABELS[0]] * 2,
                sale=_sale([("1", 1, 1, 1.0, 20.0)])).reset_index()
    farm = df[df["plot_id"] == "Farm-level"]
    assert len(farm) == 1 and farm[NEW].isna().all().all()


# ---------------------------------------------------------------------------
# synthetic: the candidate factor (read time)
# ---------------------------------------------------------------------------

def _table(eth, rows):
    """A Crop_CF-shaped table: what ``_crop_cf_table`` returns, national rows."""
    t = pd.DataFrame(rows, columns=["crop_code", "unit_cd", "u", "KgFactor"])
    t["crop_code"] = t["crop_code"].astype("Int64")
    t["unit_cd"] = t["unit_cd"].astype("Int64")
    return t.assign(_national=True, Source="WB Crop_CF Wave 2", region=pd.NA)


def _served(eth, rows, units, labels):
    return _build(eth, _harvest(rows), units, labels)


CF_ROWS = [("H", "1", 1, 1, 1, 3.0, 40.0, 106),     # a match: 3 x 12.5 = 37.5 vs 40
           ("H", "1", 1, 2, 2, 2.0, 30.0, 999),     # an unmatched code
           ("H", "1", 1, 3, 3, 4.0, 20.0, np.nan),  # no code
           ("H", "1", 1, 4, 4, 2.0, 1.0, 106),      # a match far from the field weight
           ("H", "1", 1, 5, 5, 6.0, 6.0, 1),        # KILOGRAM at 5 kg: screened out
           ("H", "1", 1, 6, 6, 3.0, 9.0, 1),        # Kg harvest: not an Other row
           ("H", "1", 1, 7, 7, 3.0, 9.0, 117)]      # matched, factor not positive
CF_UNITS = ["14. Others(Specify)"] * 5 + ["1. Kilogram", "14. Others(Specify)"]
CF_LABELS = ["MADABERIA/NUSE/SHERA/CHERET", "SOME UNIT", np.nan, "MADABERIA/NUSE/SHERA/CHERET",
             "KILOGRAM", "KILOGRAM", "KUBAYA/CUP"]
CF_TABLE = [(1, 106, "Madaberia/Nuse/Shera/Cheret", 12.5), (4, 106, "Madaberia/Nuse/Shera/Cheret", 12.5),
            (5, 1, "Kg", 5.0), (6, 1, "Kg", 1.0), (7, 117, "Kubaya/Cup", 0.0)]


def test_candidates_cover_the_other_rows_only(eth):
    cp = _served(eth, CF_ROWS, CF_UNITS, CF_LABELS)
    c = eth.crop_cf_candidates(cp, table=_table(eth, CF_TABLE))
    obs = c.index.get_level_values("production_obs").tolist()
    assert obs == [f"reported:crop_code:{k}" for k in (1, 2, 3, 4, 5, 7)]       # not the Kg row
    assert (c.index.get_level_values("u") == OTHER).all()
    assert c["candidate_status"].tolist() == [
        "candidate", "no_factor", "no_unit_code", "candidate", "screened", "factor_not_positive"]
    f = c["KgFactor_candidate"]
    assert f.iloc[0] == 12.5 and f.iloc[3] == 12.5
    assert f.iloc[[1, 2, 4, 5]].isna().all()                                    # missing stays missing
    assert c["crop_code"].tolist() == [1, 2, 3, 4, 5, 7]
    assert c["Quantity"].tolist() == [3.0, 2.0, 4.0, 2.0, 6.0, 3.0]              # the reported harvest
    assert c["Quantity_kg_candidate"].iloc[0] == pytest.approx(37.5)
    assert c["candidate_over_estimate"].iloc[0] == pytest.approx(37.5 / 40.0)
    # a large disagreement with the field weight is shown, not hidden
    assert c["candidate_over_estimate"].iloc[3] == pytest.approx(25.0)
    assert c["Source"].iloc[0] == "WB Crop_CF Wave 2, national mean_cf_nat"
    # provenance only where a factor is offered
    offered = (c["candidate_status"] == "candidate").to_numpy()
    assert c["Source"].notna().to_numpy().tolist() == offered.tolist()
    assert c["KgFactor_candidate"].notna().to_numpy().tolist() == offered.tolist()


def test_the_screen_judges_the_factor_against_the_auxiliary_unit(eth):
    """A 5 kg 'KILOGRAM' is refused because the factor converts the auxiliary
    unit; judged against the reported 'Other (Specify)' it would pass."""
    cp = _served(eth, CF_ROWS[4:5], CF_UNITS[4:5], CF_LABELS[4:5])
    c = eth.crop_cf_candidates(cp, table=_table(eth, CF_TABLE))
    assert c["candidate_status"].tolist() == ["screened"]
    assert c["cf_unit"].tolist() == ["Kg"]


def test_a_unit_label_that_disagrees_with_the_table_is_not_offered(eth):
    cp = _served(eth, CF_ROWS[:1], CF_UNITS[:1], ["TASA/TANIKA/SHEMBER/SELEMON"])
    c = eth.crop_cf_candidates(cp, table=_table(eth, CF_TABLE))
    assert c["candidate_status"].tolist() == ["unit_label_differs"]
    assert c["KgFactor_candidate"].isna().all()


def test_a_missing_code_is_never_matched(eth):
    """pandas merges a missing key onto a missing key, so a table row with no
    unit code would otherwise hand its factor to a harvest that records none."""
    table = _table(eth, CF_TABLE + [(3, None, "Unknown", 9.0)])
    cp = _served(eth, CF_ROWS[2:3], CF_UNITS[2:3], CF_LABELS[2:3])
    c = eth.crop_cf_candidates(cp, table=table)
    assert c["candidate_status"].tolist() == ["no_unit_code"]
    assert c["KgFactor_candidate"].isna().all() and c["Source"].isna().all()


def test_regional_rows_are_never_read(eth):
    table = pd.concat([_table(eth, CF_TABLE),
                       _table(eth, [(1, 106, "Madaberia/Nuse/Shera/Cheret", 99.0)])
                       .assign(_national=False, region=3)], ignore_index=True)
    table["region"] = table["region"].astype("Int64")
    cp = _served(eth, CF_ROWS[:1], CF_UNITS[:1], CF_LABELS[:1])
    assert eth.crop_cf_candidates(cp, table=table)["KgFactor_candidate"].tolist() == [12.5]


def test_no_kilogram_rung_reads_the_code(eth):
    from lsms_library.transformations import harvest_kg, harvest_kg_factors

    cp = _served(eth, CF_ROWS, CF_UNITS, CF_LABELS)
    bare = cp.drop(columns=NEW)
    pd.testing.assert_frame_equal(harvest_kg_factors(cp), harvest_kg_factors(bare))
    pd.testing.assert_frame_equal(harvest_kg(cp), harvest_kg(bare))


def test_a_sale_on_an_other_harvest_keeps_its_own_unit(eth):
    """A 4 kg sale of an Other harvest: its value attaches, its quantity is served
    in its own unit (kilos, not the harvest's; GH #1959 (c),
    sale-quantity-in-sale-unit), and the factor converts only the harvest."""
    cp = _build(eth, _harvest(CF_ROWS[:1]), CF_UNITS[:1], CF_LABELS[:1],
                sale=_sale([("1", 1, 1, 4.0, 20.0)]))
    row = cp.reset_index().iloc[0]
    assert row["u"] == OTHER and row["Value_sold"] == 20.0
    assert row["Quantity_sold"] == 4.0 and row["Unit_sold"] == "Kg"
    assert "sale-quantity-in-sale-unit" in row["Derivation"]
    c = eth.crop_cf_candidates(cp, table=_table(eth, CF_TABLE))
    assert not {"Quantity_sold", "Unit_sold", "Value_sold"} & set(c.columns)
    assert c["Quantity_kg_candidate"].tolist() == [pytest.approx(37.5)]     # 3 x 12.5, not 4


def test_the_function_refuses_a_frame_without_the_code(eth):
    cp = _served(eth, CF_ROWS[:1], CF_UNITS[:1], CF_LABELS[:1]).drop(columns=NEW)
    with pytest.raises(KeyError, match="Unit_cf_code"):
        eth.crop_cf_candidates(cp, table=_table(eth, CF_TABLE))


# ---------------------------------------------------------------------------
# config
# ---------------------------------------------------------------------------

class _SchemeLoader(yaml.SafeLoader):
    pass


_SchemeLoader.add_constructor("!make", lambda loader, node: {"__make__": True})


def test_both_columns_are_declared_optional():
    with open(ROOT / "_" / "data_scheme.yml", encoding="utf-8") as f:
        scheme = yaml.load(f, Loader=_SchemeLoader)["Data Scheme"]["crop_production"]
    with open(countries_root().parent / "data_info.yml", encoding="utf-8") as f:
        canon = yaml.load(f, Loader=_SchemeLoader)["Columns"]["crop_production"]
    for col, typ in zip(NEW, ["int", "str"]):
        assert scheme[col] == {"type": typ, "optional": True}, col
        assert canon[col]["type"] == typ and canon[col]["optional"] is True, col


@pytest.mark.parametrize("wave", ["2011-12", "2013-14", "2015-16", "2018-19", "2021-22"])
def test_only_w2_names_the_auxiliary_code(wave):
    src = (ROOT / wave / "_" / "crop_production.py").read_text(encoding="utf-8")
    assert re.findall(r"unit_cf='([^']+)'", src) == (["ph_s9q04_b_cf"] if wave == "2013-14" else [])


# ---------------------------------------------------------------------------
# the served table and the function, against the files (the issue's counts)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def served():
    import lsms_library as ll

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Ethiopia").crop_production()


def _w2_lines():
    from lsms_library.local_tools import format_id, get_dataframe

    fn = str(ROOT / "2013-14" / "Data" / "sect9_ph_w2.dta")
    raw = get_dataframe(fn, convert_categoricals=False)
    lab = get_dataframe(fn, convert_categoricals=True)
    keep = ~raw.duplicated(keep="first").to_numpy()
    raw, lab = raw[keep], lab[keep]
    fid = lambda col: raw[col].apply(format_id).astype(str)
    return pd.DataFrame({
        "plot_id": fid("holder_id") + "_" + fid("parcel_id") + "_" + fid("field_id"),
        "production_obs": "reported:crop_code:" + pd.to_numeric(raw["crop_code"], errors="coerce")
                          .astype("Int64").astype("string"),
        "raw_code": pd.to_numeric(raw["ph_s9q04_b_cf"], errors="coerce").astype("Int64"),
        "raw_label": lab["ph_s9q04_b_cf"].map(lambda x: x if isinstance(x, str) else None).astype("string"),
        "raw_crop_label": lab["crop_code"].astype("string"),
    })


@pytest.mark.requires_s3
def test_served_code_is_the_section9_value_row_for_row(served):
    flat = served.reset_index()
    assert flat.loc[flat["t"] != "2013-14", NEW].isna().all().all()
    w2 = flat[(flat["t"] == "2013-14") & (flat["plot_id"] != "Farm-level")]
    m = w2.merge(_w2_lines(), on=["plot_id", "production_obs"], how="left",
                 validate="one_to_one", indicator=True)
    assert (m["_merge"] == "both").all()
    assert m["Unit_cf_code"].equals(m["raw_code"].rename("Unit_cf_code"))
    assert m["Unit_cf"].fillna("<NA>").tolist() == m["raw_label"].fillna("<NA>").tolist()
    assert int(m["Unit_cf_code"].notna().sum()) == 22224
    # outside Other the code restates the unit, but for three unlabelled harvest units
    other = m["u"] == OTHER
    assert int((m["Unit_cf_code"].notna() & ~other).sum()) == 19371
    assert int((m["Unit_cf_code"].notna() & (m["u"] == "Unknown")).sum()) == 3


@pytest.mark.requires_s3
def test_the_issue_counts(served, eth):
    c = eth.crop_cf_candidates(served)
    pos = c[c["Quantity"].astype("float64") > 0]
    assert len(pos) == 4321
    assert int(pos["Unit_cf_code"].notna().sum()) == 2853
    cand = pos[pos["candidate_status"] == "candidate"]
    assert len(cand) == 2853 and (cand["KgFactor_candidate"] > 0).all()
    r = cand["candidate_over_estimate"].astype("float64")
    assert r.notna().sum() == 2853
    assert r.median() == pytest.approx(1.1402622910796618)
    assert int(((r >= 0.5) & (r <= 2)).sum()) == 2044
    assert int(((r >= 10) | (r <= 0.1)).sum()) == 235
    # missing keys stay missing
    assert pos.loc[pos["Unit_cf_code"].isna(), "KgFactor_candidate"].isna().all()


@pytest.mark.requires_s3
def test_the_crop_and_unit_labels_of_both_files_agree_on_every_candidate(served, eth):
    from lsms_library.local_tools import get_dataframe

    c = eth.crop_cf_candidates(served)
    cand = c[c["candidate_status"] == "candidate"].reset_index()
    lines = _w2_lines()
    m = cand.merge(lines, on=["plot_id", "production_obs"], how="left", validate="one_to_one")
    fn = str(ROOT / "2013-14" / "Data" / "Crop_CF_Wave2.dta")
    raw = get_dataframe(fn, convert_categoricals=False)
    lab = get_dataframe(fn, convert_categoricals=True)
    cf = pd.DataFrame({"crop_code": pd.to_numeric(raw["crop_code"]).astype("Int64"),
                       "unit_cd": pd.to_numeric(raw["unit_cd"]).astype("Int64"),
                       "cf_crop_label": lab["crop_code"].astype("string"),
                       "cf_unit_label": lab["unit_cd"].astype("string")})
    m = m.merge(cf, left_on=["crop_code", "Unit_cf_code"], right_on=["crop_code", "unit_cd"],
                how="left", validate="many_to_one")
    norm = lambda s: s.astype("string").str.replace(r"^\s*\d+\.\s*", "", regex=True).str.strip().str.casefold()
    assert len(m) == 2853
    assert (norm(m["raw_crop_label"]) == norm(m["cf_crop_label"])).fillna(False).all()
    assert (norm(m["Unit_cf"]) == norm(m["cf_unit_label"])).fillna(False).all()


@pytest.mark.requires_s3
def test_a_sale_keeps_its_own_unit(served):
    """W2 records a sale in kilos; no Other harvest is served a sold quantity
    in any other unit, so the candidate factor has no sale to reach."""
    flat = served.reset_index()
    w2o = flat[(flat["t"] == "2013-14") & (flat["u"] == OTHER)]
    assert set(w2o.loc[w2o["Quantity_sold"].notna(), "Unit_sold"]) <= {"Kg"}
