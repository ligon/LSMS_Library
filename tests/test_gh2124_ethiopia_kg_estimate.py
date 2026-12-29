"""Ethiopia ``crop_production`` serves the §9 field kilogram estimate -- GH #2124.

ESS §9 asks, beside the harvest in its own unit, the enumerator's estimate of
that harvest in kilograms: W2/W3 Q5 ``ph_s9q05``, W4/W5 Q6 ``s9q06``.  It is
served AS RECORDED on its §9 line in ``Quantity_kg_estimate``, with
``Quantity_kg_estimate_source`` naming file and variable.  It is NOT
``Quantity_kg`` (which ``harvest_kg`` reads first), and no kilogram rung reads
it; ``ethiopia.kg_estimate_receipt`` sets it beside the factor ``harvest_kg``
applies.

Two tiers: synthetic (no microdata) for the builder's rules, and
``requires_s3`` tests of the served table against §9 read directly, which pin
the issue's counts.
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
NEW = ["Quantity_kg_estimate", "Quantity_kg_estimate_source"]
#: wave -> (§9 file, household id, crop code, harvest, unit, estimate, line id)
S9 = {
    "2013-14": ("sect9_ph_w2.dta", "household_id2", "crop_code", "ph_s9q04_a", "ph_s9q04_b", "ph_s9q05", "crop_code"),
    "2015-16": ("sect9_ph_w3.dta", "household_id2", "crop_code", "ph_s9q04_a", "ph_s9q04_b", "ph_s9q05", "crop_code"),
    "2018-19": ("sect9_ph_w4.dta", "household_id", "s9q00b", "s9q05a", "s9q05b", "s9q06", "crop_id"),
    "2021-22": ("sect9_ph_w5.dta", "household_id", "s9q00b", "s9q05a", "s9q05b", "s9q06", "crop_id"),
}


@pytest.fixture(scope="module")
def eth():
    """Import ``Ethiopia/_/ethiopia.py`` as a module, wherever the tree is."""
    path = ROOT / "_" / "ethiopia.py"
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("ethiopia_2124_test", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


# ---------------------------------------------------------------------------
# synthetic: the builder's rules
# ---------------------------------------------------------------------------

W13 = dict(hhid="household_id", holder_id="holder_id", parcel_id="parcel_id",
           field_id="field_id", crop_code="crop_code", quantity="qty",
           s_crop_code="crop_code", s_sold_flag="sold", s_qty="sqty", s_value="sval")
W45 = dict(W13, production_id="crop_id")
SRC2, SRC4 = "sect9_ph_w2.dta:ph_s9q05", "sect9_ph_w4.dta:s9q06"
W13E = dict(W13, kg_estimate="est", kg_estimate_source=SRC2)
W45E = dict(W45, kg_estimate="est", kg_estimate_source=SRC4)


def _harvest(rows):
    return pd.DataFrame(rows, columns=["household_id", "holder_id", "parcel_id", "field_id",
                                       "crop_code", "crop_id", "qty", "est"])


def _sale(rows=()):
    return pd.DataFrame(list(rows), columns=["holder_id", "crop_code", "sold", "sqty", "sval"]
                        ).assign(household_id=lambda d: "H" + d["holder_id"].astype(str))


def _build(eth, harvest, colmap=W13E, sale=None, units=None, wave="2013-14"):
    units = pd.Series(["1. Kilogram"] * len(harvest), dtype=object) if units is None else units
    return eth.crop_production_for_wave(
        wave, harvest, None, _sale() if sale is None else sale, colmap, unit_labels=units)


#: The issue's cases on one plot: a conflicting kg pair, a quintal, an unsized
#: local unit with an estimate, a missing estimate and a recorded 0.
CASES = [("H", "1", 1, 1, 1, 1, 10.0, 50.0),       # Kg 10, estimate 50: conflict
         ("H", "1", 1, 1, 2, 1, 2.0, 180.0),       # 2 quintals, estimate 180, not 200
         ("H", "1", 1, 1, 3, 1, 3.0, 7.0),         # 3 Esir, estimate 7
         ("H", "1", 1, 1, 5, 1, 4.0, np.nan),      # no estimate
         ("H", "1", 1, 1, 7, 1, 5.0, 0.0)]         # a recorded 0
CASE_UNITS = pd.Series(["1. Kilogram", "2. KUINTAL", "ESIR", "1. Kilogram", "1. Kilogram"],
                       dtype=object)


def test_kurbet_is_distinct_from_quintal(eth):
    labels = pd.Series(["6. KURBET", "Kurbet", "2. KUINTAL", "Quntal", "Quintal"])
    assert eth._clean_unit_label(labels).tolist() == [
        "Kurbet", "Kurbet", "Quintal", "Quintal", "Quintal"]


def test_the_estimate_is_served_as_recorded_on_its_line(eth):
    df = _build(eth, _harvest(CASES), units=CASE_UNITS)
    flat = df.reset_index()
    assert flat["Quantity"].tolist() == [10.0, 2.0, 3.0, 4.0, 5.0]       # untouched
    assert flat["u"].tolist() == ["Kg", "Quintal", "Esir", "Kg", "Kg"]
    est = df["Quantity_kg_estimate"]
    assert str(est.dtype) == "Float64"
    assert est.iloc[:3].tolist() == [50.0, 180.0, 7.0]
    assert pd.isna(est.iloc[3]) and est.iloc[4] == 0.0                   # a 0 is a 0
    src = df["Quantity_kg_estimate_source"]
    assert str(src.dtype) == "string"
    assert src.isna().tolist() == [False, False, False, True, False]
    assert set(src.dropna()) == {SRC2}
    assert "Quantity_kg" not in df.columns
    assert list(df.columns[-2:]) == NEW


def test_without_the_key_nothing_else_moves(eth):
    """W1 names no estimate, and no other column of any wave moves with it."""
    harvest = _harvest(CASES)
    with_est = _build(eth, harvest, units=CASE_UNITS)
    without = _build(eth, harvest, colmap=W13, units=CASE_UNITS)
    assert not set(NEW) & set(without.columns)
    pd.testing.assert_frame_equal(with_est.drop(columns=NEW), without)


def test_the_source_defaults_to_the_variable(eth):
    colmap = {k: v for k, v in W13E.items() if k != "kg_estimate_source"}
    df = _build(eth, _harvest(CASES[:1]), colmap=colmap)
    assert df["Quantity_kg_estimate_source"].tolist() == ["est"]


def test_a_repeat_record_carries_one_estimate(eth):
    """#1461's rule: a record repeating an earlier one in EVERY column is dropped."""
    harvest = _harvest([("H", "1", 1, 1, 7, 1, 2.0, 20.0), ("H", "1", 1, 1, 7, 1, 2.0, 20.0),
                        ("H", "1", 1, 2, 8, 1, 3.0, 30.0)])
    with pytest.warns(eth.Sect9RepeatRecordWarning, match="dropped 1 §9 records"):
        df = _build(eth, harvest)
    assert df["Quantity_kg_estimate"].tolist() == [20.0, 30.0]


def test_a_record_differing_only_in_its_estimate_is_not_a_repeat(eth):
    """The repeat rule is exact: a different estimate is a different record,
    and two records of one W1-W3 line are refused, never reduced."""
    harvest = _harvest([("H", "1", 1, 1, 7, 1, 2.0, 20.0), ("H", "1", 1, 1, 7, 1, 2.0, 25.0)])
    with pytest.raises(ValueError, match="does not identify every"):
        _build(eth, harvest)


def test_two_lines_of_one_code_keep_their_own_estimates(eth):
    harvest = _harvest([("H", "1", 1, 1, 7, 1, 2.0, 30.0), ("H", "1", 1, 1, 7, 2, 2.0, 40.0)])
    df = _build(eth, harvest, colmap=W45E, wave="2018-19")
    got = df.reset_index().set_index("production_obs")["Quantity_kg_estimate"].to_dict()
    assert got == {"reported:crop_id:1": 30.0, "reported:crop_id:2": 40.0}
    assert set(df["Quantity_kg_estimate_source"]) == {SRC4}


def test_a_farm_level_row_is_not_a_section9_line(eth):
    """A sale on two lines has its own Farm-level row (GH #1457): no estimate."""
    harvest = _harvest([("H", "1", 1, 1, 7, 1, 5.0, 50.0), ("H", "1", 1, 1, 7, 2, 6.0, 60.0)])
    sale = _sale([("1", 7, 1, 1.0, 20.0)])
    df = _build(eth, harvest, colmap=W45E, sale=sale, wave="2018-19").reset_index()
    farm = df[df["plot_id"] == "Farm-level"]
    assert len(farm) == 1 and farm[NEW].isna().all().all()
    assert df.loc[df["plot_id"] != "Farm-level", "Quantity_kg_estimate"].tolist() == [50.0, 60.0]
    assert str(df["Quantity_kg_estimate"].dtype) == "Float64"
    assert str(df["Quantity_kg_estimate_source"].dtype) == "string"


def test_padding_adds_only_what_the_frame_lacks(eth):
    out = pd.DataFrame({"Quantity": [1.0], "Quantity_kg_estimate": pd.array([2.0], "Float64"),
                        "Quantity_kg_estimate_source": pd.array(["x"], "string")})
    farm = pd.DataFrame({"Quantity": [np.nan, np.nan]})
    padded = eth._pad_sect9_line_columns(farm, out)
    assert padded[NEW].isna().all().all()
    assert [str(padded[c].dtype) for c in NEW] == ["Float64", "string"]
    assert eth._pad_sect9_line_columns(farm, out[["Quantity"]]) is farm


# ---------------------------------------------------------------------------
# no kilogram rung reads it; the receipt sets it beside the factor applied
# ---------------------------------------------------------------------------

QUINTAL = {"Quintal": 100.0}     # what Country stamps from the global u_kg (GH #931)


def _cases(eth):
    return _build(eth, _harvest(CASES), units=CASE_UNITS)


def _esir(cp):
    """A shipped table weighing the Esir line's crop at 2.5 kg an Esir."""
    j = cp.index.get_level_values("j")[2]
    return pd.DataFrame({"KgFactor": [2.5], "Source": ["test"]},
                        index=pd.MultiIndex.from_tuples([(j, "Esir")], names=["j", "u"]))


def test_no_kilogram_rung_reads_the_estimate(eth):
    from lsms_library.transformations import harvest_kg, harvest_kg_factors

    cp = _cases(eth)
    bare = cp.drop(columns=NEW)
    for kw in ({}, {"unit_kg": QUINTAL}, {"unit_kg": QUINTAL, "shipped_factors": _esir(cp)}):
        pd.testing.assert_frame_equal(harvest_kg_factors(cp, **kw), harvest_kg_factors(bare, **kw))
        pd.testing.assert_frame_equal(harvest_kg(cp, **kw), harvest_kg(bare, **kw))
        assert "survey_kg" not in set(harvest_kg_factors(cp, **kw)["KgFactorSource"])


def test_the_receipt_sets_the_estimate_beside_the_factor_applied(eth):
    from lsms_library.transformations import harvest_kg_factors

    cp = _cases(eth)
    for kw in ({"unit_kg": QUINTAL}, {"unit_kg": QUINTAL, "shipped_factors": _esir(cp)}):
        r = eth.kg_estimate_receipt(cp, **kw)
        f = harvest_kg_factors(cp, **kw)
        keep = cp["Quantity_kg_estimate"].notna().to_numpy()
        assert r.index.equals(cp.index[keep])                    # keyed to the served rows
        assert r["Quantity_kg_estimate"].tolist() == [50.0, 180.0, 7.0, 0.0]
        np.testing.assert_array_equal(r["kg_per_unit"].to_numpy(), f["kg_per_unit"].to_numpy()[keep])
        assert r["KgFactorSource"].tolist() == f["KgFactorSource"].to_numpy()[keep].tolist()
        assert r["Quantity_kg_applied"].iloc[0] == pytest.approx(10.0)       # Kg x 1
        assert r["Quantity_kg_applied"].iloc[1] == pytest.approx(200.0)      # 100 kg a quintal
        assert r["estimate_ratio"].iloc[:2].tolist() == pytest.approx([5.0, 0.9])
    bare = eth.kg_estimate_receipt(cp, unit_kg=QUINTAL)
    shipped = eth.kg_estimate_receipt(cp, unit_kg=QUINTAL, shipped_factors=_esir(cp))
    assert bare["KgFactorSource"].iloc[2] != "shipped"
    assert shipped["KgFactorSource"].iloc[2] == "shipped"
    assert shipped["Quantity_kg_applied"].iloc[2] == pytest.approx(7.5)
    assert shipped["estimate_ratio"].iloc[2] == pytest.approx(7.0 / 7.5)


def test_the_receipt_refuses_a_frame_without_the_estimate(eth):
    with pytest.raises(KeyError, match="Quantity_kg_estimate"):
        eth.kg_estimate_receipt(_cases(eth).drop(columns=NEW))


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
    for col, typ in zip(NEW, ["float", "str"]):
        assert scheme[col] == {"type": typ, "optional": True}, col
        assert canon[col]["type"] == typ and canon[col]["optional"] is True, col


def test_site_q_screens_the_estimate_in_both_tails(monkeypatch):
    """Ruling 2026-12-21 (GH #2124): Site Q screens the estimate, both tails,
    on the usual ladder; it names the rows and changes no value."""
    from lsms_library import quantity_audit as qa

    assert "Quantity_kg_estimate" in qa._SCREENED_COLUMNS["crop_production"]
    assert "Quantity_kg_estimate" in qa._NEAR_ZERO_COLUMNS["crop_production"]
    monkeypatch.delenv("LSMS_QUANTITY_STRICT", raising=False)
    qa._clear_quantity_reports()
    rows = [{"t": "2018-19", "i": f"h{k:03d}", "plot_id": "1", "j": "Maize", "u": "Quintal",
             "Quantity": 2.0, "Quantity_kg_estimate": 100.0 * (1 + k % 10)} for k in range(60)]
    rows += [{"t": "2018-19", "i": "high", "plot_id": "1", "j": "Maize", "u": "Quintal",
              "Quantity": 2.0, "Quantity_kg_estimate": 11_740_000.0},
             {"t": "2018-19", "i": "low", "plot_id": "1", "j": "Maize", "u": "Quintal",
              "Quantity": 2.0, "Quantity_kg_estimate": 5e-8}]
    df = pd.DataFrame(rows).set_index(["t", "i", "plot_id", "j", "u"])
    df["Quantity_kg_estimate"] = df["Quantity_kg_estimate"].astype("Float64")
    before = df.copy()
    with pytest.warns(qa.QuantityImplausibleWarning):
        out = qa.check_quantities(df, country="T", table="crop_production")
    assert out is df
    pd.testing.assert_frame_equal(df, before)
    reps = [r for r in qa.quantity_reports(country="T", table="crop_production")
            if r["column"] == "Quantity_kg_estimate"]
    named = {(r["direction"], o["i"]) for r in reps for o in r["offenders"]}
    assert named == {("high", "high"), ("low", "low")}
    monkeypatch.setenv("LSMS_QUANTITY_STRICT", "1")
    with pytest.raises(qa.QuantityImplausibleError):
        qa.check_quantities(df, country="T", table="crop_production")
    qa._clear_quantity_reports()


@pytest.mark.usefixtures("site_q_detail")
def test_site_q_prints_the_estimate_as_kilograms_not_harvest_units(monkeypatch):
    """The estimate is a kilogram total judged in its HARVEST-unit cell; the
    warning must not read 11,740,000 kg as 11,740,000 quintals (the GH #1560 F2
    relabel, extended).  Wording only: the cells, reference and every report
    field are what they are without the relabel."""
    from lsms_library import quantity_audit as qa

    monkeypatch.delenv("LSMS_QUANTITY_STRICT", raising=False)
    rows = [{"t": "2018-19", "i": f"h{k:03d}", "plot_id": "1", "j": "Mango", "u": "Quintal",
             "Quantity": 2.0, "Quantity_kg_estimate": 100.0 * (1 + k % 10)} for k in range(60)]
    rows.append({"t": "2018-19", "i": "high", "plot_id": "1", "j": "Mango", "u": "Quintal",
                 "Quantity": 2.0, "Quantity_kg_estimate": 11_740_000.0})
    df = pd.DataFrame(rows).set_index(["t", "i", "plot_id", "j", "u"])

    def run():
        qa._clear_quantity_reports()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            qa.check_quantities(df, country="T", table="crop_production")
        msgs = [str(w.message) for w in caught if "'Quantity_kg_estimate'" in str(w.message)]
        reps = [r for r in qa.quantity_reports(country="T", table="crop_production")
                if r["column"] == "Quantity_kg_estimate"]
        qa._clear_quantity_reports()
        return msgs, reps

    msgs, reps = run()
    assert len(msgs) == 1
    msg = msgs[0]
    assert "harvest_u=Quintal 11,740,000 kg estimated (x" in msg
    assert "TOTAL kilograms estimated" in msg and "cell keyed on t,harvest_u,j" in msg
    assert " u=Quintal" not in msg and "Unit_sold" not in msg
    offender = reps[0]["offenders"][0]
    assert (offender["u"], offender["rung"], offender["value"]) == ("Quintal", "t,u,j", 11_740_000.0)
    monkeypatch.setattr(qa, "_KG_TOTAL_ON_HARVEST_U",
                        {k: v for k, v in qa._KG_TOTAL_ON_HARVEST_U.items()
                         if k[1] != "Quantity_kg_estimate"})
    plain_msgs, plain_reps = run()
    assert plain_reps == reps
    assert " u=Quintal 11,740,000 (x" in plain_msgs[0]


@pytest.mark.parametrize("wave", ["2011-12"] + sorted(S9))
def test_each_wave_names_its_own_question(wave):
    src = (ROOT / wave / "_" / "crop_production.py").read_text(encoding="utf-8")
    names = re.findall(r"kg_estimate='([^']+)'", src)
    sources = re.findall(r"kg_estimate_source='([^']+)'", src)
    if wave == "2011-12":
        assert names == [] and sources == []
    else:
        fn, *_, est, _ = S9[wave]
        assert names == [est] and sources == [f"{fn}:{est}"]


# ---------------------------------------------------------------------------
# the served table, against §9 read directly (the issue's counts)
# ---------------------------------------------------------------------------

def _lines(wave):
    """One row per §9 line after the #1461 repeat rule, keyed independently."""
    from lsms_library.local_tools import format_id, get_dataframe

    fn, hh, code, qty, unit, est, line = S9[wave]
    raw = get_dataframe(str(ROOT / wave / "Data" / fn), convert_categoricals=False)
    raw = raw[~raw.duplicated(keep="first")]
    fid = lambda col: raw[col].apply(format_id).astype(str)
    out = pd.DataFrame({
        "t": wave,
        "plot_id": fid("holder_id") + "_" + fid("parcel_id") + "_" + fid("field_id"),
        "production_obs": f"reported:{line}:" + pd.to_numeric(raw[line], errors="coerce")
                          .astype("Int64").astype("string"),
        "raw_unit": pd.to_numeric(raw[unit], errors="coerce"),
        "raw_quantity": pd.to_numeric(raw[qty], errors="coerce"),
        "raw_estimate": pd.to_numeric(raw[est], errors="coerce"),
    })
    return out.dropna(subset=["production_obs"])


@pytest.fixture(scope="module")
def served():
    import lsms_library as ll

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Ethiopia").crop_production()


#: wave -> (positive estimate on a positive harvest, kg pairs, equal, >2x apart,
#:          quintal pairs, quintal >2x from 100 kg).  GH #2124's table.
COUNTS = {"2013-14": (26132, 9147, 8773, 272, 5067, 275),
          "2015-16": (25747, 3746, 3746, 0, 3951, 210),
          "2018-19": (14016, 2580, 2555, 18, 2896, 160),
          "2021-22": (11576, 3231, 3231, 0, 2058, 0)}


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", sorted(S9))
def test_served_estimate_is_the_section9_value_row_for_row(served, wave):
    flat = served.reset_index()
    flat = flat[flat["t"] == wave]
    farm = (flat["plot_id"] == "Farm-level").to_numpy()
    assert flat.loc[farm, NEW].isna().all().all()
    s9 = flat[~farm]
    m = s9.merge(_lines(wave), on=["t", "plot_id", "production_obs"], how="left",
                 validate="one_to_one", indicator=True)
    assert (m["_merge"] == "both").all()
    got = m["Quantity_kg_estimate"].astype("float64").to_numpy()
    want = m["raw_estimate"].to_numpy(dtype="float64")
    np.testing.assert_array_equal(got, want)
    fn, *_, est, _ = S9[wave]
    assert set(m["Quantity_kg_estimate_source"].dropna()) == {f"{fn}:{est}"}
    assert m["Quantity_kg_estimate_source"].isna().tolist() == np.isnan(want).tolist()
    if wave == "2013-14":
        kurbet = m["raw_unit"].eq(6).fillna(False)
        assert int(kurbet.sum()) == 3
        assert m["u"].eq("Kurbet").fillna(False).tolist() == kurbet.tolist()
        quintal = m["raw_unit"].eq(2).fillna(False)
        assert m["u"].eq("Quintal").fillna(False).tolist() == quintal.tolist()
        rows = m[kurbet]
        np.testing.assert_array_equal(rows["Quantity"].to_numpy(float),
                                      rows["raw_quantity"].to_numpy(float))
        assert sorted(zip(rows["Quantity"], rows["Quantity_kg_estimate"])) == [
            (1, 28), (1, 30), (6, 30)]
        assert rows[["Unit_cf_code", "Unit_cf"]].isna().all().all()
    else:
        assert not m["u"].eq("Kurbet").any()


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", sorted(S9))
def test_the_issue_counts_from_the_served_table(served, wave):
    flat = served.reset_index()
    g = flat[(flat["t"] == wave) & (flat["plot_id"] != "Farm-level")]
    q = g["Quantity"].astype("float64")
    e = g["Quantity_kg_estimate"].astype("float64")
    both = (q > 0) & (e > 0)
    kg = both & (g["u"] == "Kg")
    r = e[kg] / q[kg]
    # GH #2254. Retain the exact historical #2124 comparison on the union
    # of the two labels under the old assumption, then test the split.
    qn = both & g["u"].isin(["Quintal", "Kurbet"])
    rq = e[qn] / (100.0 * q[qn])
    outside = (rq < 0.5) | (rq > 2)
    got = (int(both.sum()), int(kg.sum()), int((r == 1).sum()), int(((r < 0.5) | (r > 2)).sum()),
           int(qn.sum()), int(outside.sum()))
    assert got == COUNTS[wave]
    if wave == "2013-14":
        quintal = g.loc[qn, "u"].eq("Quintal")
        assert (int(quintal.sum()), int((outside & quintal).sum())) == (5064, 272)
        assert (int((~quintal).sum()), int((outside & ~quintal).sum())) == (3, 3)


def test_historical_discrepancies_total_645_of_13972():
    assert sum(c[5] for c in COUNTS.values()) == 645
    assert sum(c[4] for c in COUNTS.values()) == 13972


@pytest.mark.requires_s3
def test_w1_has_no_estimate_and_the_receipt_covers_every_estimate(served, eth):
    flat = served.reset_index()
    assert flat.loc[flat["t"] == "2011-12", NEW].isna().all().all()
    r = eth.kg_estimate_receipt(served)
    assert len(r) == int(served["Quantity_kg_estimate"].notna().sum())
    assert "survey_kg" not in set(r["KgFactorSource"])
