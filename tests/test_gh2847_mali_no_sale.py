"""GH #2847: Mali ``crop_production`` serves "did not sell" as 0 in all four waves.

Rulings of 2026-12-31 (D1, D2, D3), which replace the 2026-11-04 ruling for the EHCVM
waves and make 2017-18 serve a ``Non`` on every row of its crop.  The gate files are
read here directly; nothing is imported from ``Mali/_/``.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import df_from_orgfile, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import gross_crop_revenue

MALI = countries_root() / "Mali"
pytestmark = pytest.mark.requires_s3

#: Sale gate: (file, variable), and the ``Non`` answers it holds.
GATES = {
    "2014-15": ("EACIS3A_p2.dta", "s3aq22", 9117),      # per harvest line
    "2017-18": ("eaci17_s7gp2.dta", "s7gq20", 13012),   # per household and crop
    "2018-19": ("s16c_me_mli2018.dta", "s16cq15", 5275),  # per harvest line
    "2021-22": ("s16d_me_mli2021.dta", "s16dq04", 3928),  # per household and crop
}
#: Served rows by ``Sale_response``.  2014-15: 9,117 ``Non`` lines on 9,112 served rows
#: (repeated lines of one plot and crop are one row).  2017-18: 13,012 ``Non`` records
#: on 19,983 field rows, 8,806 of them the single-plot rows that were 0 before.
#: 2021-22: 3,928 ``Non`` records on 4,604 rows, 181 of them a Farm-level derived harvest.
#: A ``Non`` on a crop whose harvest was unfinished at the interview is 0 too, under
#: its own name (``gate-no-harvest-unfinished``: no sale to date).
UNFINISHED = "gate-no-harvest-unfinished"
NO = ["gate-no", UNFINISHED]
RESPONSES = {
    "2014-15": {"gate-no": 8962, UNFINISHED: 150, "reported": 1191, "contradicts-gate": 34,
                "coded": 3, "NA": 1},
    "2017-18": {"gate-no": 19907, UNFINISHED: 76, "gate-yes-blank": 2500, "blank": 1005,
                "reported": 846, "NA": 586, "contradicts-gate": 1},
    "2018-19": {"gate-no": 5035, UNFINISHED: 240, "reported": 2111, "not-asked": 606},
    "2021-22": {"gate-no": 4181, UNFINISHED: 423, "NA": 1754, "reported": 1140},
}
#: The unfinished-harvest rows: (rows, household-crops, households, rows also keyed
#: ``harvest-to-date``, which needs a recorded harvest quantity).
UNFINISHED_ROWS = {"2014-15": (150, 110, 87, 0), "2017-18": (76, 54, 46, 67),
                   "2018-19": (240, 222, 183, 238), "2021-22": (423, 269, 237, 223)}
#: Rows whose two sale cells went from NA to 0.  2014-15 already served its ``Non``.
NEW_ZEROS = {"2014-15": 0, "2017-18": 11177, "2018-19": 5275, "2021-22": 4604}
ZEROS_BEFORE = {"2014-15": (9502, 9390), "2017-18": (8864, 8806), "2018-19": (0, 0), "2021-22": (0, 0)}
#: Totals no "No" may move (Quantity_sold, Value_sold).
TOTALS = {"2014-15": (63935.5, 64380352.0), "2017-18": (824765.73, 210354955.0),
          "2018-19": (1731297.85, 623474428.0), "2021-22": (1348585.25, 418697975.0)}
#: gross_crop_revenue: households listed, of which positive, mean over positives; the
#: households omitted (a zero beside a sale of unknown size) and kept as a lower bound
#: (a positive sum beside one).  Second rulings of 2026-12-31: a coded amount, a sold
#: quantity with no receipt and a harvested crop with no sale record are such sales
#: too, so 5, 10 and 1 more households leave (2014-15, 2017-18, 2021-22); the counts by
#: rule are pinned in ``tests/test_gh2847_revenue_unknown_sale.py``.
REVENUE = {"2014-15": (2284, 398, 161760), "2017-18": (4937, 555, 379018),
           "2018-19": (3101, 1232, 506067), "2021-22": (2400, 820, 510607)}
D3_OMITTED = {"2014-15": 5, "2017-18": 840, "2021-22": 1}
D3_LOWER_BOUND = {"2014-15": 1, "2017-18": 5, "2018-19": 1}
#: Households listed under D1 alone (the plain sum): what D3 starts from.
REVENUE_D1 = {"2014-15": 2289, "2017-18": 5777, "2018-19": 3101, "2021-22": 2401}


@pytest.fixture(scope="module")
def served():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Mali").crop_production().reset_index()


def _wave(served, t):
    return served[served.t == t]


def _raw(t, name=None):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return get_dataframe(str(MALI / t / "Data" / (name or GATES[t][0])))


@pytest.mark.parametrize("t", list(GATES))
def test_the_gate_file_holds_the_non_answers(t):
    _, variable, expected = GATES[t]
    assert int(_raw(t)[variable].astype("string").str.strip().eq("Non").sum()) == expected


@pytest.mark.parametrize("t", list(GATES))
def test_rows_by_response(served, t):
    got = _wave(served, t)["Sale_response"].fillna("NA").value_counts().to_dict()
    assert got == RESPONSES[t]


@pytest.mark.parametrize("t", list(GATES))
def test_a_gate_no_row_is_zero_and_zero_without_an_amount_is_a_gate_no(served, t):
    rows = _wave(served, t)
    no = rows["Sale_response"].isin(NO).fillna(False)
    assert rows.loc[no, ["Quantity_sold", "Value_sold"]].eq(0).all(axis=None)
    # A zero has no unit, factor, kilograms or state of its own.
    for column in ("Unit_sold", "KgFactor_sold", "Quantity_sold_kg", "Condition_sold"):
        if column in rows:
            assert rows.loc[no, column].isna().all(), column
    # Every other zero is one the file records.
    other_zero = (rows["Quantity_sold"].eq(0) | rows["Value_sold"].eq(0)) & ~no
    assert set(rows.loc[other_zero, "Sale_response"]) <= {"reported", "contradicts-gate"}
    # Nothing but a recorded amount or a No fills a sale cell.
    empty = rows["Sale_response"].isin(["gate-yes-blank", "blank", "not-asked", "coded"]) \
        | rows["Sale_response"].isna()
    assert rows.loc[empty.fillna(True), ["Quantity_sold", "Value_sold"]].isna().all(axis=None)
    zeros_q, zeros_v = ZEROS_BEFORE[t]
    assert int(rows["Quantity_sold"].eq(0).sum()) == zeros_q + NEW_ZEROS[t]
    assert int(rows["Value_sold"].eq(0).sum()) == zeros_v + NEW_ZEROS[t]


@pytest.mark.parametrize("t", list(GATES))
def test_no_recorded_amount_moved(served, t):
    rows = _wave(served, t)
    quantity, value = TOTALS[t]
    assert rows["Quantity_sold"].sum() == pytest.approx(quantity, abs=1e-3)
    assert rows["Value_sold"].sum() == pytest.approx(value, abs=1e-6)


@pytest.mark.parametrize("t", ["2017-18", "2021-22"])
def test_a_household_crop_no_is_on_every_row_of_the_crop(served, t):
    rows = _wave(served, t)
    field = rows[rows["perennial"].ne(True).fillna(True)]
    per_crop = field.groupby(["i", "crop"])["Sale_response"].agg(
        lambda s: frozenset(s.fillna("NA")))
    with_no = per_crop[per_crop.map(lambda s: bool(s & set(NO)))]
    # One answer per household and crop: every row of the crop carries the same one.
    assert with_no.map(lambda s: s in (frozenset({"gate-no"}), frozenset({UNFINISHED}))).all()
    # Rows on several plots, which no single-plot rule reached.
    several = field[field["Sale_response"].isin(NO)].groupby(["i", "crop"]).size()
    assert int((several > 1).sum()) > 300


def test_2017_a_non_reaches_every_plot_and_a_leger_oui_stays_unknown(served):
    """Oracle from eaci17_s7gp2 and eaci17_s7fp2, keyed as #1457's test keys them."""
    table = df_from_orgfile(str(MALI / "_" / "categorical_mapping.org"), name="harmonize_food")
    label = dict(zip(table["Code"].astype(str).str.strip(), table["Preferred Label"]))

    def hh(df):
        return ("EACI17_" + df["grappe"].astype("Int64").astype("string")
                + df["exploitation"].astype("Int64").astype("string").str.zfill(3))

    s7g = _raw("2017-18")
    answers = pd.DataFrame({
        "i": hh(s7g).values,
        "crop": s7g["s7gq01"].astype("string").str.strip().map(label).values,
        "gate": s7g["s7gq20"].astype("string").str.strip().values,
        "amount": (pd.to_numeric(s7g["s7gq21a"], errors="coerce").notna()
                   | pd.to_numeric(s7g["s7gq22"], errors="coerce").notna()).values})
    assert int((answers.gate.eq("Oui") & ~answers.amount).sum()) == 1607   # the Leger form
    per_crop = answers.groupby(["i", "crop"]).agg(
        gates=("gate", lambda s: frozenset(s.fillna("blank"))), amount=("amount", "any")).reset_index()
    rows = _wave(served, "2017-18")
    field = rows[rows["perennial"].ne(True).fillna(True) & rows["plot_id"].ne("Farm-level")]
    both = field.merge(per_crop, on=["i", "crop"], how="left")
    plain_no = both.gates.map(lambda s: s == frozenset({"Non"})) & ~both.amount.fillna(False).astype(bool)
    assert int(plain_no.sum()) == 19983
    assert both.loc[plain_no, "Sale_response"].isin(NO).all()
    assert both.loc[plain_no, ["Quantity_sold", "Value_sold"]].eq(0).all(axis=None)
    assert not both.loc[~plain_no, "Sale_response"].isin(NO).any()
    oui_blank = both.gates.map(lambda s: s == frozenset({"Oui"})) & ~both.amount.fillna(False).astype(bool)
    assert int(oui_blank.sum()) == 2500
    assert both.loc[oui_blank, "Sale_response"].eq("gate-yes-blank").all()
    assert both.loc[oui_blank, ["Quantity_sold", "Value_sold"]].isna().all(axis=None)


def test_2018_a_skipped_gate_is_not_asked_and_an_unfinished_non_is_a_no(served):
    s16c = _raw("2018-19")
    gate = s16c["s16cq15"].astype("string").str.strip()
    finished = s16c["s16cq10"].astype("string").str.strip()
    # The 606 blank gates are the form's own skips: a nil harvest (236) and a harvest
    # not begun, 16C.11 = 100 (370).  None is an unanswered question.
    blank = gate.isna()
    assert int(blank.sum()) == 606
    assert int((blank & finished.eq("Recolte nulle")).sum()) == 236
    assert int((blank & finished.eq("Non")
                & pd.to_numeric(s16c["s16cq11"], errors="coerce").eq(100)).sum()) == 370
    # 240 lines answer Non while the harvest is unfinished; they are in the 5,275.
    assert int((gate.eq("Non") & finished.eq("Non")).sum()) == 240
    rows = _wave(served, "2018-19")
    assert len(rows) == len(s16c)


@pytest.mark.parametrize("t", list(GATES))
def test_a_non_on_an_unfinished_harvest_is_zero_under_its_own_name(served, t):
    rows = _wave(served, t)
    unfinished = rows[rows["Sale_response"].eq(UNFINISHED).fillna(False)]
    keyed = unfinished["Derivation"].astype("string").str.contains("harvest-to-date", regex=False)
    assert (len(unfinished), len(unfinished.drop_duplicates(["i", "crop"])),
            unfinished["i"].nunique(), int(keyed.fillna(False).sum())) == UNFINISHED_ROWS[t]
    assert unfinished[["Quantity_sold", "Value_sold"]].eq(0).all(axis=None)


def test_the_unfinished_lines_are_the_files(served):
    """Line-grain waves: the row's own "harvest finished?" answer (3A.05, 16C.10)."""
    s3a = _raw("2014-15")
    non = s3a["s3aq22"].astype("string").str.strip().eq("Non")
    assert int((non & s3a["s3aq05"].astype("string").str.strip().eq("Non")).sum()) == 150
    s16c = _raw("2018-19")
    both = (s16c["s16cq15"].astype("string").str.strip().eq("Non")
            & s16c["s16cq10"].astype("string").str.strip().eq("Non"))
    assert int(both.sum()) == 240
    # One served row per source line in both: the counts are the rows'.
    for t, n in (("2014-15", 150), ("2018-19", 240)):
        assert int(_wave(served, t)["Sale_response"].eq(UNFINISHED).sum()) == n


def test_2021_crop_production_and_crop_disposition_agree_on_every_answer(served):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        disposition = ll.Country("Mali").crop_disposition(waves=["2021-22"]).reset_index()
    sold = disposition[disposition["use"].eq("sold")]
    assert sold["Response"].value_counts().to_dict() == {"gate-no": 3928, "reported": 1140}
    rows = _wave(served, "2021-22")
    per_crop = rows.groupby(["i", "crop"]).agg(
        responses=("Sale_response", lambda s: frozenset(s.dropna())),
        quantity=("Quantity_sold", lambda s: s.sum(min_count=1)),
        value=("Value_sold", lambda s: s.sum(min_count=1))).reset_index()
    both = sold.merge(per_crop, on=["i", "crop"], how="outer", indicator=True)
    # Every s16d record has a served crop (D2 has no case here); 1,294 served crops
    # have no s16d record and say nothing about a sale.
    assert both["_merge"].value_counts().to_dict() == {"both": 5068, "right_only": 1294, "left_only": 0}
    silent = both[both["_merge"].eq("right_only")]
    assert silent["responses"].map(len).eq(0).all() and silent["value"].isna().all()
    no = both[both["Response"].eq("gate-no")]
    assert no["responses"].map(lambda s: s in (frozenset({"gate-no"}), frozenset({UNFINISHED}))).all()
    assert int(no["responses"].map(lambda s: s == frozenset({UNFINISHED})).sum()) == 269
    assert no["quantity"].eq(0).all() and no["value"].eq(0).all()
    assert no["Quantity"].eq(0).all() and no["Value"].eq(0).all()
    reported = both[both["Response"].eq("reported")]
    assert reported["responses"].map(lambda s: s == frozenset({"reported"})).all()
    assert reported["value"].fillna(0).sum() == pytest.approx(reported["Value"].fillna(0).sum())


def test_revenue_counts_a_household_that_sold_nothing_and_omits_an_unknown_sale(served):
    frame = served.set_index(["t", "i", "plot_id", "crop"])
    revenue = gross_crop_revenue(frame)
    series = revenue["Gross_crop_revenue"]
    for t, (households, positive, mean_positive) in REVENUE.items():
        wave = series.xs(t, level="t")
        assert len(wave) == households, t
        assert int(wave.gt(0).sum()) == positive, t
        assert round(wave[wave.gt(0)].mean()) == mean_positive, t
        assert wave.sum() == pytest.approx(TOTALS[t][1]), t
    unknown = revenue.attrs["gross_crop_revenue_unknown"]
    assert unknown["zero_omitted"] == D3_OMITTED and unknown["positive_lower_bound"] == D3_LOWER_BOUND
    assert revenue["Derivation"].notna().groupby(level="t").sum().to_dict() == {
        t: D3_LOWER_BOUND.get(t, 0) for t in REVENUE}
    plain = gross_crop_revenue(frame.drop(columns="Sale_response"))["Gross_crop_revenue"]
    assert plain.groupby(level="t").size().to_dict() == REVENUE_D1
    # D3 removes zeros only.
    dropped = plain.index.difference(series.index)
    assert plain.loc[dropped].eq(0).all()
    assert len(dropped) == sum(D3_OMITTED.values())
