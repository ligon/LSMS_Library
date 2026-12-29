"""Tanzania Section J totals and source scales (GH #1993).

Run the data-enabled test with -s to see aggregate evidence. The comparisons
use the raw questions before reshape. Neither Q2 nor Q2b is a source value.
"""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe, id_walk
from lsms_library.paths import countries_root
from lsms_library.quantity_audit import audit_quantities

# Code to kg within mass, litres within volume. Never convert mass to volume.
_SCALE = {1: 1., 2: .001, 3: 1., 4: .001}
_FILES = (
    ("2008-15", "upd4_hh_j1.dta", "r_hhid", "hj_"),
    ("2019-20", "HH_SEC_J1.dta", "sdd_hhid", "hh_j"),
    ("2020-21", "hh_sec_j1.dta", "y5_hhid", "hh_j"),
    ("2020-21", "hh_sec_ja1.dta", "y5_hhid", "hh_ja"),
)


def _compare(d, prefix):
    """One check per household-item. Multiple legs can only be checked jointly."""
    def pair(question):
        col = prefix + question
        return d[col + "_1"], pd.to_numeric(d[col + "_2"]).astype(float)

    unit, total = pair("02")
    use_b = pd.Series(False, index=d.index)
    if prefix == "hh_ja":
        # Only a known nonmetric Q2 code calls for its metric restatement.
        use_b = unit.isin(range(5, 21))
        b_unit, b_total = pair("02b")
        unit, total = unit.where(~use_b, b_unit), total.where(~use_b, b_total)

    # In the UPD file Q5 is purchase location, not own production.
    fields = ("03", "06", "07") if prefix == "hj_" else ("03", "05", "06")
    units, quantities = zip(*(pair(field) for field in fields))
    qty = pd.concat(quantities, axis=1, ignore_index=True)
    positive = qty.gt(0)
    src = pd.concat(units, axis=1, ignore_index=True).where(positive)
    legs = positive.sum(axis=1)
    spent = d[prefix + "04"].gt(0)
    partial = spent & ~positive[0]
    metric = (legs.gt(0) & ~partial & total.gt(0) & unit.isin(_SCALE)
              & (src.isin(list(_SCALE)) | ~positive).all(axis=1))
    mass = unit.isin([1, 2]) & ~src.isin([3, 4]).any(axis=1)
    volume = unit.isin([3, 4]) & ~src.isin([1, 2]).any(axis=1)
    same_kind = metric & (mass | volume)
    factors = src.apply(lambda col: col.map(_SCALE))
    scaled = qty * factors
    combined = scaled.where(same_kind, axis=0).sum(axis=1, min_count=1)
    consistent = np.isclose(combined, total * unit.map(_SCALE), rtol=1e-6, atol=0)
    single = metric & legs.eq(1)
    # Screen for the same reported number and the two opposed code scales.
    # A kg/ml pair can trigger this test. Its physical agreement is undefined.
    repeats = single & qty.where(positive).max(axis=1).eq(total)
    coarse = src.isin([1, 3]).any(axis=1)
    conflict = repeats & coarse & unit.isin([2, 4])
    return pd.DataFrame({
        "legs": legs, "metric": metric, "Q2b": use_b & metric,
        "paid": spent & positive[0],
        "source_scale": scaled.max(axis=1).where(single),
        "kind": np.select([metric & mass, metric & volume, metric],
                          ["mass", "volume", "mixed"], default="unavailable"),
        "agrees": pd.Series(consistent, index=d.index, dtype="boolean").where(same_kind),
        "conflict": conflict,
        "reverse": repeats & ~coarse & unit.isin([1, 3]),
    })


def _upd_items(raw):
    """Count repeated descendant copies once, as in #114."""
    one = raw.drop(columns="UPHI").drop_duplicates()
    if one.duplicated(["round", "r_hhid", "hj_00"]).any():
        raise ValueError("Conflicting UPD answers within a household, item and round")
    return one


def _answers(prefix="hh_ja", **values):
    """Invented answers, with no implied purchase from a blank field."""
    fields = ["02_1", "02_2", "03_1", "03_2", "04", "06_1", "06_2"]
    fields += ["07_1", "07_2"] if prefix == "hj_" else ["05_1", "05_2"]
    if prefix == "hh_ja":
        fields += ["02b_1", "02b_2"]
    fields = [prefix + col for col in fields]
    return pd.DataFrame(values).reindex(columns=fields)


@pytest.mark.parametrize("prefix", ["hj_", "hh_j", "hh_ja"])
def test_mass_volume_and_cross_dimension_pairs(prefix):
    raw = _answers(prefix, **{
        prefix + "02_1": [2, 2, 4, 4, 2, 1, 1],
        prefix + "02_2": [2000, 2000, 500, 500, 500, 3, 1],
        prefix + "03_1": [1, 1, 3, 3, 3, 2, 3],
        prefix + "03_2": [2, 2000, .5, 500, 500, 3, 1],
        prefix + "04": [0, 10, 0, 0, 0, 0, 0],
    })
    before = raw.copy()
    got = _compare(raw, prefix)
    assert got.kind.tolist() == ["mass", "mass", "volume", "volume", "mixed", "mass", "mixed"]
    assert got.agrees.iloc[:4].tolist() == [True, False, True, False]
    assert got.agrees.iloc[[4, 6]].isna().all()
    assert got.index[got.conflict].tolist() == [1, 3, 4]
    assert got.index[got.reverse].tolist() == [5]
    assert got.index[got.paid & got.conflict].tolist() == [1]
    assert got.source_scale.tolist() == [2, 2000, .5, 500, 500, .003, 1]
    pd.testing.assert_frame_equal(raw, before)


def test_q2b_only_on_j1a_nonmetric_q2_and_no_guessed_missing_total():
    raw = _answers(hh_ja02_1=[5, 1, None, 2, 5, 99],
                   hh_ja02_2=[1, 3, None, None, 1, 1],
                   hh_ja02b_1=[2, 2, 2, 2, None, 2], hh_ja02b_2=[3] * 6,
                   hh_ja05_1=[1] * 6, hh_ja05_2=[3] * 6)
    got = _compare(raw, "hh_ja")
    assert got.index[got.Q2b].tolist() == [0]
    assert got.index[got.conflict].tolist() == [0]
    assert got.agrees.iloc[1]
    assert not got.metric.iloc[2:].any()


def test_only_complete_sources_can_be_compared_and_multiple_are_summed():
    raw = _answers("hj_", hj_02_1=[2] * 5, hj_02_2=[1000] * 5,
                   hj_06_1=[1] * 5, hj_06_2=[1000, .75, 1000, 1000, 1000],
                   hj_07_1=[None, 2, 2, None, 5], hj_07_2=[None, 250, 100, None, 1],
                   hj_04=[0, 0, 0, 25, 0])
    got = _compare(raw, "hj_")
    assert got.legs.tolist() == [1, 2, 2, 1, 2]
    assert got.agrees.iloc[:3].tolist() == [False, True, False]
    # Spend without a purchase quantity, or an unconverted second source.
    assert not got.metric.iloc[3:].any()
    assert got.index[got.conflict].tolist() == [0]


def test_upd_counts_agreeing_copies_once_within_round():
    raw = pd.DataFrame({"round": [1, 1, 2], "r_hhid": ["a"] * 3, "hj_00": [201] * 3,
                        "UPHI": ["x", "y", "z"], "hj_06_2": [1, 1, 2]})
    assert len(_upd_items(raw)) == 2
    with pytest.raises(ValueError, match="Conflicting UPD"):
        _upd_items(raw.assign(hj_06_2=[1, 2, 2]))


def _native(country):
    # Import the existing catalog resolver only when reading the released files.
    import sys
    from unittest.mock import patch

    # The country module appends to sys.path at import.
    with patch.object(sys, "path", sys.path.copy()):
        from lsms_library.countries.Tanzania._.tanzania import harmonized_food_labels

    root = countries_root() / "Tanzania"
    names = harmonized_food_labels(root / "_" / "categorical_mapping.org")
    frames = []
    for folder, file, hh, prefix in _FILES:
        path = root / folder / "Data" / file
        d = get_dataframe(path, convert_categoricals=False)
        upd = folder == "2008-15"
        item = "hj_00" if upd else "itemcode"
        labels = get_dataframe(path, categories_only=True)[item].copy()
        if upd:
            d = _upd_items(d)
            # The wave producer supplies this one missing name (UPQ p. 87).
            labels[1083] = "WHEAT, BARLEY, GRAIN, AND OTHER CEREALS"
        checks = _compare(d, prefix)
        checks = checks.loc[checks.legs.gt(0)].copy()
        rows = d.loc[checks.index]
        checks["form"] = "J1A" if prefix == "hh_ja" else "J1"
        checks["t"] = rows["round"].map(
            {1: "2008-09", 2: "2010-11", 3: "2012-13", 4: "2014-15"}) if upd else folder
        checks["i"] = rows[hh].map(format_id)
        checks["j"] = rows[item].map(labels).str.strip().map(names)
        frames.append(checks)

    raw = pd.concat(frames, ignore_index=True)
    assert not raw[["i", "t", "j"]].isna().any().any()
    walked = id_walk(raw.set_index(["t", "i", "j"]), country.updated_ids, state="raw")
    assert walked.index.is_unique
    return walked.reset_index()


def _exposure(country, native):
    """Attach the published optional amounts and the separate Site Q flags."""
    acquired = country.food_acquired()
    optional = ll.Feature("food_expenditures")(
        ["Tanzania"], basis="total", valuation="median_price").reset_index()
    totals = optional.groupby("t").Expenditure.sum()
    # All non-purchases in these files are unvalued. Each (t,i,j,s) has
    # just one unit, so the expenditure view can be joined back exactly.
    keys = ["t", "i", "j", "s"]
    raw = acquired.reset_index()
    noncash = raw.loc[raw.s.isin(["produced", "inkind"])]
    assert noncash.Expenditure.isna().all()
    priced = noncash.drop(columns="Expenditure").merge(
        optional[keys + ["Expenditure"]], on=keys, validate="one_to_one")
    priced = priced.loc[priced.u.eq("Kg")]
    z = priced.merge(native, on=["t", "i", "j"], how="left", validate="many_to_one")
    assert z.form.notna().all()

    # Site Q lacks s. A flagged single-source item may match only one row.
    reports = audit_quantities(acquired, "Quantity", country="Tanzania", table="food_acquired")
    high = {(r["wave"], o["i"], o["j"], o["u"], o["value"])
            for r in reports for o in r["offenders"]}
    single = z.metric & z.legs.eq(1)
    assert not z.loc[single].duplicated(["t", "i", "j"]).any()
    matches = np.isclose(z.loc[single, "Quantity"].astype(float),
                         z.loc[single, "source_scale"], rtol=1e-6, atol=0)
    assert int((~matches).sum()) == 0
    fields = ["t", "i", "j", "u", "Quantity"]
    flagged = pd.Series([key in high for key in z[fields].itertuples(index=False, name=None)],
                        index=z.index)
    exposure = z.assign(
        priced_kg=1, eligible=single, via_Q2b=single & z.Q2b,
        kg_g=z.conflict & z.kind.eq("mass"), litre_ml=z.conflict & z.kind.eq("volume"),
        mixed=z.conflict & z.kind.eq("mixed"), site_q_high=z.conflict & flagged,
        reverse=z.reverse,
        conflict_TZS=z.Expenditure.where(z.conflict, 0),
    )
    cols = ["priced_kg", "eligible", "via_Q2b", "kg_g", "litre_ml", "mixed",
            "site_q_high", "reverse", "conflict_TZS"]
    report = exposure.groupby(["t", "form"])[cols].sum()
    report["wave_TZS"] = report.index.get_level_values("t").map(totals)
    report["pct_wave"] = 100 * report.conflict_TZS / report.wave_TZS
    return report


@pytest.mark.requires_s3
def test_released_totals():
    country = ll.Country("Tanzania")
    native = _native(country)
    mass, volume = native.kind.eq("mass"), native.kind.eq("volume")
    counts = native.assign(
        sources=np.where(native.legs.eq(1), "single", "multiple"),
        mass=mass, mass_agree=mass & native.agrees, volume=volume,
        vol_agree=volume & native.agrees, mixed=native.kind.eq("mixed"),
        unavailable=~native.metric, paid_up=native.paid & native.conflict,
        paid_down=native.paid & native.reverse,
    )
    cols = ["mass", "mass_agree", "volume", "vol_agree", "mixed", "unavailable",
            "conflict", "reverse", "paid_up", "paid_down"]
    print("Native household-items with a positive source. Only mass and volume can agree.")
    print("Conflict and reverse count matching numbers with opposite scales on single sources.")
    print(counts.groupby(["t", "form", "sources"])[cols].sum().to_string())
    report = _exposure(country, native)
    print("Imputed own or gift exposure. Each share uses the entire optional wave total.")
    print(report.to_string(float_format=lambda x: f"{x:.2f}"))
    # Ruling Q-2084r (2026-12-21, "Blank and count, like R11"): median_price
    # leaves unvalued a produced or gifted row whose own quantity Site Q
    # flags, so no forward row Site Q flags high is priced any more (13
    # before) and 78 Kg rows leave this table (was 64,349 priced, 62,418
    # eligible; forward 10 / 6 / 5, kg_g 19, mixed 2; Q2b 2,358).
    assert report.priced_kg.sum() == 64271
    assert report.eligible.sum() == 62345
    assert report.site_q_high.sum() == 0
    affected = report[["kg_g", "litre_ml", "mixed"]].sum(axis=1)
    assert affected[affected.gt(0)].to_dict() == {
        ("2008-09", "J1"): 4, ("2014-15", "J1"): 1, ("2020-21", "J1A"): 3,
    }
    assert report.kg_g.sum() == 8 and report.mixed.sum() == 0
    assert report.via_Q2b.sum() == 2346


if __name__ == "__main__":
    import warnings
    from collections import Counter

    # The analyst command prints counts. Library warnings can name respondents.
    with warnings.catch_warnings(record=True) as notices:
        test_released_totals()
    print("Library warning counts", dict(Counter(w.category.__name__ for w in notices)))
