"""GH #2361, #2362, #2363: Niger ECVMA (2011-12, 2014-15) parcel use, amounts
and second visit in ``plot_features``, built by ``niger.ecvma_parcel_answers``.

1. the builder on synthetic rosters (data-free);
2. the declarations and the decision list (data-free);
3. both wave scripts run on the held files (data-gated: skipped without them).
"""
from __future__ import annotations

import importlib.util
import runpy

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

NIGER = countries_root() / "Niger"
OLD = ("2011-12", "2014-15")
ROSTER = dict(field_no="f", parcel_no="p", area_gps="gps", tenure="ten", distance="km",
              transport="mode", minutes="min", not_measured_reason="why", sale_price="sale",
              rental_value="rent", rent_or_pledge="paid", current_use="use",
              nonuse_reason="nonuse")
WORK = dict(field_no="f", parcel_no="p", rainy_use="rains", rainy_area="worked")
SECOND = dict(field_no="f", parcel_no="p", area_gps="gps", rainy_use="rains",
              surveyed_before="before")
NAN = np.nan


@pytest.fixture(scope="module")
def niger():
    spec = importlib.util.spec_from_file_location("niger_2361", NIGER / "_" / "niger.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _decode(niger, t, frame, names):
    """What the default read returns: every mapped code NA."""
    out = frame.copy()
    for column, name in names.items():
        out[column] = out[column].where(~out[column].isin(list(niger.ECVMA_ANSWER_CODES[t][name])))
    return out


def _build(niger, first=None, work=None, second=None, t="2014-15", decode=True):
    """One parcel per row; ``i`` is the household.  Defaults: an owned, used
    parcel worked over 5,000 m2, listed once at the second visit."""
    base = dict(i="1", f=1, p=1, gps=8000, ten=1, km=2, mode=1, min=10, why=NAN, sale=50000,
                rent=5000, paid=NAN, use=1, nonuse=NAN)
    one = pd.DataFrame([{**base, **r} for r in (first or [{}])])
    wrk = pd.DataFrame([{**dict(i="1", f=1, p=1, rains=1, worked=5000), **r}
                        for r in ([{}] if work is None else work)],
                       columns=["i", "f", "p", "rains", "worked"])
    two = pd.DataFrame([{**dict(i="1", f=1, p=1, gps=8000, rains=1, before=1), **r}
                        for r in ([{}] if second is None else second)],
                       columns=["i", "f", "p", "gps", "rains", "before"])
    index = pd.MultiIndex.from_tuples(
        [(t, r.i, f"{r.f}_{r.p}") for r in one.itertuples()], names=["t", "i", "plot_id"])
    df = pd.DataFrame({"Area": np.arange(len(one), dtype=float)}, index=index)
    dec = (lambda x, names: _decode(niger, t, x, names)) if decode else (lambda x, names: x)
    second_map = SECOND if t == "2014-15" else {k: v for k, v in SECOND.items()
                                               if k != "surveyed_before"}
    return niger.ecvma_parcel_answers(
        t, df,
        roster=(dec(one, {"km": "distance", "min": "minutes", "sale": "sale_price",
                          "rent": "rental_value", "paid": "rent_or_pledge"}), one, one["i"], ROSTER),
        work=(dec(wrk, {"worked": "rainy_area"}), wrk, wrk["i"], WORK),
        second=(dec(two, {"gps": "second_gps"}), two, two["i"], second_map))


def _one(niger, **kw):
    return _build(niger, **kw).iloc[0]


# --------------------------------------------------------------------------
# 1. the builder
# --------------------------------------------------------------------------

def test_existing_columns_rows_and_order_are_untouched(niger):
    out = _build(niger, first=[{"p": 2}, {"p": 1}, {"i": "0"}])
    assert out["Area"].tolist() == [0.0, 1.0, 2.0]
    assert out.index.get_level_values("plot_id").tolist() == ["1_2", "1_1", "1_1"]
    assert list(out.columns) == ["Area", *niger.ECVMA_PARCEL_COLUMNS]
    assert out["RainySeasonUse"].tolist() == ["no_record", "yes", "no_record"]


def test_square_metres_become_hectares(niger):
    r = _one(niger)
    assert r["RainySeasonArea"] == pytest.approx(0.5) and r["RainySeasonAreaStatus"] == "recorded"
    assert r["SecondVisitGPSArea"] == pytest.approx(0.8)


@pytest.mark.parametrize("rains,worked,use,area,status", [
    (1, 5000, "yes", 0.5, "recorded"),
    (1, 0, "yes", 0.0, "zero"),                 # a recorded 0 is kept, and named
    (1, NAN, "yes", None, "blank"),
    (2, NAN, "no", None, "not_asked"),
    (9, NAN, "missing_code", None, "blank"),
    (NAN, NAN, "blank", None, "blank"),
    (1, 999998, "yes", None, "dont_know"),
    (1, 999999, "yes", None, "missing_code"),
    (1, 999, "yes", None, "missing_code"),
    (1, 999990, "yes", None, "code_like"),
])
def test_rainy_season_use_and_area(niger, rains, worked, use, area, status):
    r = _one(niger, work=[{"rains": rains, "worked": worked}])
    assert r["RainySeasonUse"] == use and r["RainySeasonAreaStatus"] == status
    assert (None if pd.isna(r["RainySeasonArea"]) else r["RainySeasonArea"]) == area


def test_a_parcel_without_a_2a_row_is_no_record(niger):
    r = _one(niger, work=[])
    assert r["RainySeasonUse"] == r["RainySeasonAreaStatus"] == "no_record"
    assert pd.isna(r["RainySeasonArea"])


@pytest.mark.parametrize("t,tenure,owner,holder", [
    ("2011-12", 1, True, False), ("2011-12", 2, False, True), ("2011-12", 3, False, True),
    ("2011-12", 4, False, False), ("2011-12", 5, False, False),
    ("2014-15", 1, True, False), ("2014-15", 2, True, False), ("2014-15", 3, False, True),
    ("2014-15", 4, False, True), ("2014-15", 5, False, False), ("2014-15", 6, False, False)])
def test_amounts_are_asked_by_tenure(niger, t, tenure, owner, holder):
    r = _one(niger, t=t, first=[dict(ten=tenure, sale=NAN, rent=NAN, paid=NAN)])
    word = {True: "blank", False: "not_asked"}
    assert r["ParcelSalePriceStatus"] == r["ParcelRentalValueStatus"] == word[owner]
    assert r["ParcelRentOrPledgeStatus"] == word[holder]


@pytest.mark.parametrize("t,column,code,status", [
    ("2011-12", "sale", 9999998, "dont_know"), ("2011-12", "sale", 9999999, "missing_code"),
    ("2011-12", "rent", 9999995, "code_like"), ("2011-12", "rent", 9999990, "code_like"),
    ("2011-12", "rent", 99995, "code_like"), ("2014-15", "sale", 99999998, "dont_know"),
    ("2014-15", "sale", 99999989, "code_like"), ("2014-15", "rent", 99999, "missing_code"),
    ("2014-15", "rent", 98999998, "code_like")])
def test_amount_codes_are_na_and_named(niger, t, column, code, status):
    name = {"sale": "ParcelSalePrice", "rent": "ParcelRentalValue"}[column]
    r = _one(niger, t=t, first=[{column: code}])
    assert pd.isna(r[name]) and r[f"{name}Status"] == status


def test_the_three_amounts_stay_apart_and_a_zero_is_kept(niger):
    out = _build(niger, first=[dict(sale=0, rent=7000), dict(p=2, ten=3, sale=NAN, rent=NAN, paid=900)])
    assert out["ParcelSalePrice"].iloc[0] == 0 and out["ParcelSalePriceStatus"].iloc[0] == "zero"
    assert out["ParcelRentalValue"].iloc[0] == 7000 and pd.isna(out["ParcelRentOrPledge"].iloc[0])
    assert out["ParcelRentOrPledge"].iloc[1] == 900 and pd.isna(out["ParcelRentalValue"].iloc[1])


def test_a_code_the_read_did_not_decode_raises(niger):
    with pytest.raises(ValueError, match="disagree"):
        _build(niger, first=[dict(sale=99999998)], decode=False)


def test_a_decoded_cell_the_map_does_not_name_raises(niger, monkeypatch):
    codes = {t: {k: dict(v) for k, v in m.items()} for t, m in niger.ECVMA_ANSWER_CODES.items()}
    real = niger.ECVMA_ANSWER_CODES
    del codes["2014-15"]["sale_price"][99999998]
    decode = _decode

    def patched(module, t, frame, names):
        monkeypatch.setattr(niger, "ECVMA_ANSWER_CODES", real)
        out = decode(module, t, frame, names)
        monkeypatch.setattr(niger, "ECVMA_ANSWER_CODES", codes)
        return out

    monkeypatch.setitem(globals(), "_decode", patched)
    with pytest.raises(ValueError, match="disagree"):
        _build(niger, first=[dict(sale=99999998)])


def test_access_and_reasons(niger):
    r = _one(niger, first=[dict(km=999, min=999, mode=9, why=2, use=2, nonuse=1)])
    assert pd.isna(r["DistanceFromHome"]) and pd.isna(r["TravelMinutes"])
    assert r["TransportMode"] == "missing_code" and r["NotMeasuredReason"] == "outside_locality"
    assert r["CurrentUse"] == "no" and r["NonUseReason"] == "fallow"
    with pytest.raises(ValueError, match="outside its map"):
        _build(niger, first=[dict(why=5)])


def test_second_visit_link(niger):
    out = _build(niger, first=[{}, {"p": 2}, {"p": 3}, {"i": "2"}],
                 second=[{}, {"p": 2}, {"p": 2, "gps": NAN, "rains": NAN, "before": NAN}])
    assert out["SecondVisitLink"].tolist() == ["unique", "ambiguous", "no_parcel", "no_household"]
    rest = [c for c in out.columns if c.startswith("SecondVisit") and c != "SecondVisitLink"]
    assert out[rest].iloc[0].notna().all()
    assert out[rest].iloc[1:].isna().all().all()       # served on a unique link only


@pytest.mark.parametrize("first,second,comparison,status", [
    (8000, 8000, "same", "recorded"), (8000, 9000, "different", "recorded"),
    (8000, 0, "first_only", "zero"), (0, 9000, "second_only", "recorded"),
    (0, 0, "neither", "zero"), (999999, 7, "neither", "filler_7"),
    (999, 1, "neither", "filler_1"), (8000, 999999, "first_only", "missing_code"),
    (8000, NAN, "first_only", "blank")])
def test_second_visit_gps(niger, first, second, comparison, status):
    r = _one(niger, first=[dict(gps=first)], second=[dict(gps=second)])
    assert r["SecondVisitGPSComparison"] == comparison and r["SecondVisitGPSStatus"] == status


def test_surveyed_before_is_2014_only(niger):
    assert _one(niger, second=[dict(before=2)])["SecondVisitSurveyedBefore"] == "no"
    assert pd.isna(_one(niger, t="2011-12")["SecondVisitSurveyedBefore"])


def test_a_repeated_parcel_in_section_2a_raises(niger):
    with pytest.raises(ValueError, match="repeated"):
        _build(niger, work=[{}, {}])


# --------------------------------------------------------------------------
# 2. declarations
# --------------------------------------------------------------------------

def test_every_column_is_declared_optional(niger):
    with (NIGER / "_" / "data_scheme.yml").open() as fh:
        scheme = load_yaml(fh)["Data Scheme"]["plot_features"]
    with (countries_root().parent / "data_info.yml").open() as fh:
        canonical = load_yaml(fh)["Columns"]["plot_features"]
    for column, kind in niger.ECVMA_PARCEL_COLUMNS.items():
        assert scheme[column] == {"type": kind, "optional": True}
        assert canonical[column]["optional"] is True and canonical[column]["type"] == kind
        assert "note" in canonical[column]
    assert {c for c in niger.ECVMA_PARCEL_COLUMNS if canonical[c].get("monetary")} == {
        "ParcelSalePrice", "ParcelRentalValue", "ParcelRentOrPledge"}


# --------------------------------------------------------------------------
# 3. the held files
# --------------------------------------------------------------------------

#: Served rows by status, from the held files.
SERVED = {
    "2011-12": {
        "RainySeasonUse": dict(yes=6174, no=295, blank=193, missing_code=2),
        "RainySeasonAreaStatus": dict(recorded=5807, blank=339, not_asked=295, zero=150,
                                      missing_code=40, dont_know=33),
        "ParcelSalePriceStatus": dict(recorded=3824, dont_know=1452, not_asked=1293,
                                      missing_code=54, zero=37, code_like=4),
        "ParcelRentalValueStatus": dict(recorded=3516, not_asked=1293, missing_code=1270,
                                        code_like=277, dont_know=226, zero=82),
        "ParcelRentOrPledgeStatus": dict(not_asked=6377, recorded=266, zero=15,
                                         missing_code=4, dont_know=2),
        "SecondVisitLink": dict(unique=6661, no_parcel=3),
        "SecondVisitGPSComparison": dict(same=2661, neither=1928, second_only=1528,
                                         different=485, first_only=59),
    },
    "2014-15": {
        "RainySeasonUse": dict(yes=5126, no=300, no_record=208),
        "RainySeasonAreaStatus": dict(recorded=4743, not_asked=300, zero=290, no_record=208,
                                      missing_code=89, dont_know=2, code_like=2),
        "ParcelSalePriceStatus": dict(recorded=2852, dont_know=1972, not_asked=758, zero=24,
                                      missing_code=19, code_like=9),
        "ParcelRentalValueStatus": dict(recorded=2703, dont_know=2130, not_asked=758, zero=22,
                                        missing_code=17, code_like=4),
        "ParcelRentOrPledgeStatus": dict(not_asked=5470, recorded=150, zero=12, code_like=2),
        "SecondVisitLink": dict(unique=4794, no_household=683, no_parcel=147, ambiguous=10),
        "SecondVisitGPSComparison": dict(same=3061, neither=1175, second_only=401,
                                         different=115, first_only=42),
    },
}


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", OLD)
def test_the_wave_script_on_the_held_files(wave, monkeypatch):
    """Runs the shipped script; its parquet write is captured, not made."""
    import lsms_library.local_tools as tools
    built = []
    monkeypatch.setattr(tools, "to_parquet", lambda df, *a, **k: built.append(df))
    monkeypatch.chdir(NIGER / wave / "_")
    try:
        runpy.run_path("plot_features.py", run_name="__main__")
    except (FileNotFoundError, OSError) as exc:
        pytest.skip(f"Niger {wave} sources unavailable: {exc}")
    (df,) = built
    for column, counts in SERVED[wave].items():
        assert df[column].value_counts().to_dict() == counts, column
    for column in ("ParcelSalePrice", "ParcelRentalValue", "ParcelRentOrPledge", "RainySeasonArea"):
        served = df[f"{column}Status"].isin(["recorded", "zero"])
        assert (df[column].notna() == served).all(), column
    linked = df["SecondVisitLink"] == "unique"
    assert (df["SecondVisitGPSStatus"].notna() == linked).all()
