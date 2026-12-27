"""GH #2361, #2362, #2363: Niger ECVMA (2011-12, 2014-15) parcel use, amounts
and second visit in ``plot_features``, built by ``niger.ecvma_parcel_answers``;
and the GH #2364 area rulings, ``niger.ecvma_area_rulings``.

1. the builder on synthetic rosters (data-free);
2. the declarations and the decision list (data-free);
3. both wave scripts and the positive activity crosswalk on the held files.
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
# 1b. the GH #2364 rulings
# --------------------------------------------------------------------------

#: Written out here, not read from the module: the ruling names these parcels.
TEN = {("18304", "1_1"), ("18304", "2_1"), ("18306", "1_1"), ("18309", "1_1"),
       ("18310", "1_1"), ("18318", "1_1"),
       ("15306", "1_1"), ("15306", "1_2"), ("15306", "2_1"), ("15306", "3_1")}
FLAGGED = {
    "2011-12": {("6913", "2_1"): "gps_suspect", ("7306", "2_1"): "gps_suspect",
                ("7605", "2_1"): "gps_suspect"},
    "2014-15": {("1520010", "1_1"): "report_suspect", ("2090060", "2_1"): "unclear",
                **{key: "report_suspect" for key in (
                    ("2600010", "2_1"), ("2600060", "2_1"), ("2600060", "3_1"),
                    ("2600070", "1_1"), ("2600080", "2_1"), ("2700030", "1_1"),
                    ("2700060", "2_1"), ("2700060", "3_1"), ("2700080", "1_1"))}},
}


def test_the_ruled_parcels_are_these(niger):
    assert set(niger.ECVMA_SECOND_VISIT_AREA) == TEN and len(TEN) == 10
    assert {t: {k: v[2] for k, v in m.items()} for t, m in niger.ECVMA_AREA_CHECK.items()} == FLAGGED


def _ruled_frame(niger, t):
    """The parcels the rulings name, plus one they do not, at recorded values."""
    rows = {key: (est / 10000, gps / 10000, NAN)
            for key, (est, gps, _) in niger.ECVMA_AREA_CHECK[t].items()}
    if t == "2011-12":
        rows.update({key: (1.0, first / 10000, second / 10000)
                     for key, (first, second) in niger.ECVMA_SECOND_VISIT_AREA.items()})
    rows[("1", "1_1")] = (2.0, 0.0013, 1.3744)      # looks like grappe 183's slip; not named
    df = pd.DataFrame.from_dict(rows, orient="index",
                                columns=["AreaSelfReported", "MeasuredArea", "SecondVisitGPSArea"])
    df.index = pd.MultiIndex.from_tuples([(t, *k) for k in rows], names=["t", "i", "plot_id"])
    df.insert(0, "Area", df["MeasuredArea"])
    return df


def test_ten_parcels_take_the_second_figure_and_no_other(niger):
    before = _ruled_frame(niger, "2011-12")
    out = niger.ecvma_area_rulings("2011-12", before)
    moved = out.index[out["Area"] != before["Area"]].droplevel("t")
    assert set(moved) == set(niger.ECVMA_SECOND_VISIT_AREA) and len(moved) == 10
    keyed = out["Derivation"].notna()
    assert set(out.index[keyed].droplevel("t")) == set(moved)
    assert (out.loc[keyed, "Derivation"] == niger.ECVMA_SECOND_VISIT_AREA_KEY).all()
    assert (out.loc[keyed, "Area"] == out.loc[keyed, "SecondVisitGPSArea"]).all()
    assert out["MeasuredArea"].equals(before["MeasuredArea"])
    assert out["AreaSelfReported"].equals(before["AreaSelfReported"])


@pytest.mark.parametrize("t,counts", [
    ("2011-12", dict(gps_suspect=3)), ("2014-15", dict(report_suspect=10, unclear=1))])
def test_area_check_flags_and_changes_nothing(niger, t, counts):
    before = _ruled_frame(niger, t)
    out = niger.ecvma_area_rulings(t, before)
    assert out["AreaCheck"].value_counts().to_dict() == counts
    assert out.loc[out["AreaCheck"].notna(), "Derivation"].isna().all()
    flagged = out["AreaCheck"].notna()
    assert out.loc[flagged, "Area"].equals(before.loc[flagged, "Area"])
    assert pd.isna(out.loc[(t, "1", "1_1"), "AreaCheck"])


@pytest.mark.parametrize("t,column", [("2011-12", "MeasuredArea"), ("2011-12", "SecondVisitGPSArea"),
                                      ("2014-15", "AreaSelfReported")])
def test_a_ruled_figure_that_changed_or_is_gone_raises(niger, t, column):
    df = _ruled_frame(niger, t)
    key = next(iter(niger.ECVMA_SECOND_VISIT_AREA if t == "2011-12" else niger.ECVMA_AREA_CHECK[t]))
    with pytest.raises(ValueError, match="no longer has"):
        niger.ecvma_area_rulings(t, df.drop(index=(t, *key)))
    df.loc[(t, *key), column] += 1
    with pytest.raises(ValueError, match="no longer has"):
        niger.ecvma_area_rulings(t, df)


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


def test_the_amounts_make_plot_features_monetary_for_every_country():
    """So ``Feature('plot_features')`` gains a ``currency`` level everywhere;
    the guide says so (docs/guide/niger-parcels.md)."""
    from lsms_library.currency import is_monetary_table
    assert is_monetary_table("plot_features") and is_monetary_table("plot_features", "Uganda")


# --------------------------------------------------------------------------
# 3. the held files
# --------------------------------------------------------------------------

#: Served rows by status, from the held files.
SERVED = {
    "2011-12": {
        "CurrentUse": dict(yes=6444, no=220),
        "NonUseReason": dict(fallow=88, other=80, lent_out=40, pledged_out=9, rented_out=3),
        "NotMeasuredReason": dict(in_locality_too_far=1203, household_unavailable=898, other=870,
                                  outside_locality=394, missing_code=21),
        "TransportMode": dict(on_foot=5477, cart=548, motorcycle=219, donkey=148, car=133,
                              bicycle=74, other=62, missing_code=3),
        "SecondVisitSurveyedBefore": {},
        "SecondVisitRainySeasonUse": dict(yes=6201, no=460),
        "SecondVisitGPSStatus": dict(recorded=4674, missing_code=1470, zero=512, filler_1=5),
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
        "SecondVisitGPSComparison": dict(same=2661, neither=1929, second_only=1535,
                                         different=478, first_only=58),
    },
    "2014-15": {
        "CurrentUse": dict(yes=5144, no=488, missing_code=2),
        "NonUseReason": dict(other=267, fallow=117, lent_out=67, pledged_out=21, rented_out=16,
                             missing_code=2),
        "NotMeasuredReason": dict(household_unavailable=675, other=660, in_locality_too_far=181,
                                  outside_locality=147, missing_code=56),
        "TransportMode": dict(on_foot=4763, cart=435, motorcycle=256, donkey=56, bicycle=50,
                              car=47, other=21, missing_code=6),
        "SecondVisitSurveyedBefore": dict(yes=4522, no=266, missing_code=6),
        "SecondVisitRainySeasonUse": dict(yes=4381, no=406, missing_code=7),
        "SecondVisitGPSStatus": dict(recorded=3577, zero=1164, filler_7=46, filler_1=4,
                                     missing_code=3),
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

#: Answers served, their sum and their maximum.
ACCESS = {"2011-12": {"DistanceFromHome": (6653, 34535, 800), "TravelMinutes": (6647, 296438, 652)},
          "2014-15": {"DistanceFromHome": (5631, 16920, 70), "TravelMinutes": (5629, 175342, 840)}}
#: Parcels by (CurrentUse, RainySeasonUse) where the two disagree.  2011-12's
#: current use covers the past dry season too; 2014-15's 43 are contradictions.
USES_DISAGREE = {"2011-12": (207, 0), "2014-15": (24, 43)}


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
    for column, (n, total, top) in ACCESS[wave].items():
        x = df[column].dropna()
        assert (len(x), round(x.sum()), x.max()) == (n, total, top), column
    now, rains = df["CurrentUse"], df["RainySeasonUse"]
    assert (int(((now == "yes") & (rains == "no")).sum()),
            int(((now == "no") & (rains == "yes")).sum())) == USES_DISAGREE[wave]
    for column in ("ParcelSalePrice", "ParcelRentalValue", "ParcelRentOrPledge", "RainySeasonArea"):
        served = df[f"{column}Status"].isin(["recorded", "zero"])
        assert (df[column].notna() == served).all(), column
    assert set(df.index[df["Derivation"].notna()].droplevel("t")) == (TEN if wave == "2011-12" else set())
    assert df["AreaCheck"].dropna().droplevel("t").to_dict() == FLAGGED[wave]
    if wave == "2011-12":       # GPS = 1: no reading, so Area is the farmer's estimate
        for key, ha in ((("5814", "3_1"), 1.3375), (("6918", "3_1"), 1.0), (("18316", "2_1"), 1.4107)):
            row = df.loc[(wave, *key)]
            assert row["Area"] == pytest.approx(ha) and pd.isna(row["MeasuredArea"])
            assert bool(row["GPSMeasured"]) and pd.isna(row["Derivation"])
    linked = df["SecondVisitLink"] == "unique"
    assert (df["SecondVisitGPSStatus"].notna() == linked).all()


@pytest.mark.requires_s3
def test_derivation_inputs_reproduce_the_ten_areas(niger):
    try:
        rows = niger.inputs_ecvma_second_visit_area("2011-12")
    except (FileNotFoundError, OSError) as exc:
        pytest.skip(f"Niger 2011-12 sources unavailable: {exc}")
    assert set(rows.index.droplevel("t")) == set(niger.ECVMA_SECOND_VISIT_AREA) and len(rows) == 10
    area = niger.derive_ecvma_second_visit_area(rows["as01q09_second_visit"])
    for key, (first, second) in niger.ECVMA_SECOND_VISIT_AREA.items():
        assert area[("2011-12", *key)] == second / 10000
        assert rows.loc[("2011-12", *key), "as01q09"] == first


def _second_visit_roster(niger, wave, updated_ids):
    """Include keys outside plot_features, carrying multiplicity through the ID walk."""
    from lsms_library.local_tools import get_dataframe, id_walk

    if wave == "2011-12":
        source = NIGER / wave / "Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p2_en.dta"
        field, parcel, gps, rainy = "as01q03", "as01q05", "as01q09", "as02aq04"
    else:
        source = NIGER / wave / "Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS1P2.dta"
        field, parcel, gps, rainy = "AS01Q01", "AS01Q03", "AS01Q07", "AS01Q10B"
    raw = get_dataframe(source, convert_categoricals=False, missing_codes=False)
    decoded = get_dataframe(source, convert_categoricals=False)
    if wave == "2011-12":
        hh = raw["hid"].map(niger.i, na_action="ignore")
    else:
        household = raw[["GRAPPE", "MENAGE", "EXTENSION"]]
        assert household.notna().all().all()
        hh = household.apply(niger.i, axis=1)
    keys = niger._ecvma_keys(raw, hh, field, parcel)
    complete = keys.notna().all(axis=1)
    assert (~complete).sum() == (1630 if wave == "2011-12" else 0)
    area, status = niger._ecvma_status(wave, "second_gps", decoded[gps], raw[gps])
    second = keys.assign(t=wave, area=area, status=status, use=raw[rainy],
                         before=raw["AS01Q10A"] if wave == "2014-15" else pd.NA)
    if wave == "2014-15":
        # An order above the last first-visit number is only a consistency check.
        # Compare within the native household before the panel walk.
        first = get_dataframe(source.with_name("ECVMA2_AS1P1.dta"), convert_categoricals=False)
        last = first.groupby(["GRAPPE", "MENAGE", "EXTENSION"])["AS01QA"].max()
        limit = household.join(last.rename("last"), on=list(household))["last"]
        second["above_last"] = raw["AS01QA"].gt(limit).astype("boolean").where(limit.notna())
    return id_walk(second[complete].set_index(["t", "i", "plot_id"]), updated_ids, state="raw")


@pytest.mark.requires_s3
def test_positive_activity_outside_the_first_roster(niger):
    """GH #2363. Each count is of distinct keys, even on repeated work lines (#2249)."""
    import lsms_library as ll

    def table(name):
        data = ll.Feature(name)(["Niger"], waves=list(OLD))
        return data.reset_index().set_index(["t", "i", "plot_id"])

    def positive(data, column):
        values = data[column].astype(float)
        parcel = data.index.get_level_values("plot_id") != "Farm-level"
        return data.index[parcel & np.isfinite(values) & (values > 0)].unique()

    plots = table("plot_features")
    work = positive(table("plot_labor"), "PersonDays")
    harvest = positive(table("crop_production"), "Quantity")
    updated_ids = ll.Country("Niger").updated_ids
    # For work, harvest and their union, count positive keys, keys off the
    # first list and how many of those appear once on the second list.
    # The last two counts split those matches by positive GPS and a "no"
    # answer to prior coverage. These groups can overlap.
    expected = {
        "2011-12": [(6407, 1, 1, 1, None), (5097, 3, 0, 0, None), (6412, 4, 1, 1, None)],
        "2014-15": [(5240, 87, 62, 26, 12), (4233, 90, 53, 19, 11), (5287, 123, 68, 26, 13)],
    }
    for wave in OLD:
        first = plots.xs(wave, level="t", drop_level=False)
        second = _second_visit_roster(niger, wave, updated_ids)
        repeated = second.index.duplicated(keep=False)
        unique = second[~repeated]
        assert first.index.is_unique
        ambiguous = second.index[repeated].unique()
        assert len(ambiguous) == (0 if wave == "2011-12" else 10)
        assert ambiguous.isin(first.index).all()
        assert ambiguous.isin(work).all() and ambiguous.isin(harvest).all()
        assert np.array_equal(first.index.isin(unique.index), first["SecondVisitLink"] == "unique")
        assert np.array_equal(first.index.isin(ambiguous), first["SecondVisitLink"] == "ambiguous")
        assert len(unique.index.difference(first.index)) == (1 if wave == "2011-12" else 140)

        def matches(keys, counts):
            active = keys[keys.get_level_values("t") == wave]
            absent = active.difference(first.index)
            linked = unique[unique.index.isin(absent)]
            assert (len(active), len(absent), len(linked), linked["area"].gt(0).sum(),
                    linked["before"].eq(2).sum() if wave == "2014-15" else None) == counts
            assert linked["use"].eq(1).fillna(False).all()
            return linked

        # Keep the intersection in each activity, then count it once in the union.
        matches(work, expected[wave][0])
        matches(harvest, expected[wave][1])
        linked = matches(work.union(harvest), expected[wave][2])
        first_no = first["RainySeasonUse"].eq("no")
        later = first.loc[first_no & first.index.isin(harvest), "SecondVisitRainySeasonUse"]
        responses = later.astype("string").fillna("unlinked").value_counts().to_dict()
        if wave == "2011-12":
            assert responses == {"yes": 87}
            assert linked["before"].isna().all()
            assert linked["status"].tolist() == ["recorded"]
        else:
            assert responses == {"yes": 28, "no": 4, "unlinked": 1}
            assert linked["before"].value_counts().to_dict() == {1: 55, 2: 13}
            above = linked[linked["above_last"].fillna(False)]
            assert above["before"].value_counts().to_dict() == {1: 19, 2: 10}
            assert above.loc[above["before"].eq(2), "area"].eq(0).sum() == 10
            assert linked["status"].value_counts().to_dict() == {
                "recorded": 26, "zero": 41, "filler_1": 1}
            assert linked["area"].eq(0).sum() == 41 and linked["area"].isna().sum() == 1
            assert (linked["before"].eq(2) & linked["area"].gt(0)).sum() == 2
            assert first["SecondVisitSurveyedBefore"].eq("no").sum() == 266
