"""GH #2214 (maintainer rulings 2026-12-24): seventeen Cote d'Ivoire purchase lines corrected.

"Yes, go on the 16 payments": correct them, marked, with the original available.  Two
operations, two registered derivations (``CotedIvoire/_/derivations.yml``), one pinned list
(``CotedIvoire/_/cotedivoire.py``):

* ``herbicide-purchase-thousandfold``: 2018-19 grappe 761 menage 3, 140,000 litres of
  herbicide bought for 280,000,000 CFA, served as 140 litres for 280,000.  The quantity used
  (140,000 grams) stays as filed.
* ``fertilizer-payment-at-sack-price``: fifteen inorganic fertilizer lines bought by the
  kilogram and paid at a 50 kg sack's price per kilogram (eleven in 2018-19, four in 2021-22,
  1062/10 among them by its own ruling, "correct it"), served with the payment divided by 50.
  A sixteenth, ruled later the same day: 2021-22 1021/11, 10 Sac(50kg) of NPK bought and
  500 kg used, for 7,500,000 (750,000 a sack); its pin also holds the quantity used.

A pinned list, not a rule: the ruling names the lines, and the searches that found them (here
``_search`` and ``_sack_search``) would move with the medians and already takes in a line nobody ruled on (Mali
2018-19 414/4, which stays as filed; ``test_gh2214_value_purchased.py``'s oracle serves Mali's
payments as recorded).  Each pin carries the filed answers it must still find, so an edited
source file raises rather than correcting another line.

``TestPins`` and ``TestDerive`` read no survey file.  ``TestReleased`` (``requires_s3``) reads
the released files and the served table.

Mutants these tests kill, with the CIV tests of ``test_gh2214_value_purchased.py``,
``test_ehcvm_plot_inputs_identity.py`` and ``test_derivations.py`` (measured, ledger
``sweep-ehcvm-payments-20261223.md`` §9b): the 1062/10 pin dropped; the divisor 40; the
herbicide's payment not divided; no mark; 1037/1's urea pinned as 1037/2's; the "pinned twice"
guard off; the mark dropped by 2018-19's keep list; 2021-22 not calling the correction; the
inputs keyed on the unit as filed instead of as served.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.derivations import derivation_records, resolve_callable
from lsms_library.paths import countries_root

MODULE = "lsms_library.countries.CotedIvoire._.cotedivoire"
HERBICIDE = "CotedIvoire::plot_inputs::herbicide-purchase-thousandfold"
SACK = "CotedIvoire::plot_inputs::fertilizer-payment-at-sack-price"
S16B = {"2018-19": "Data/Menage/s16b_me_CIV2018.dta", "2021-22": "Data/s16b_me_civ2021.dta"}

#: The ruled lines, written out here and not read from the module:
#: (wave, grappe, menage, s16bq01) -> (key, filed s16bq09a, filed s16bq09c).
RULED = {
    ("2018-19", 761, 3, 8): (HERBICIDE, 140000.0, 280000000.0),
    ("2018-19", 761, 3, 3): (SACK, 500.0, 8500000.0),
    ("2018-19", 1037, 2, 5): (SACK, 1000.0, 13450000.0),
    ("2018-19", 1037, 2, 3): (SACK, 300.0, 3615000.0),
    ("2018-19", 789, 1, 3): (SACK, 325.0, 4306250.0),
    ("2018-19", 789, 1, 5): (SACK, 300.0, 5340000.0),
    ("2018-19", 785, 2, 3): (SACK, 516.0, 6900000.0),
    ("2018-19", 785, 2, 5): (SACK, 152.0, 2280000.0),
    ("2018-19", 1049, 9, 3): (SACK, 1450.0, 18850000.0),
    ("2018-19", 1049, 9, 5): (SACK, 1200.0, 16500000.0),
    ("2018-19", 1037, 1, 3): (SACK, 300.0, 3615000.0),
    ("2018-19", 1037, 1, 5): (SACK, 1000.0, 13450000.0),
    ("2021-22", 620, 10, 5): (SACK, 500.0, 8500000.0),
    ("2021-22", 1016, 6, 5): (SACK, 1250.0, 31250000.0),
    ("2021-22", 1031, 10, 3): (SACK, 350.0, 6650000.0),
    ("2021-22", 1062, 10, 3): (SACK, 125.0, 1500000.0),
    ("2021-22", 1021, 11, 5): (SACK, 10.0, 7500000.0),
}
#: Unit bought on each ruled line: 4 Litre for the herbicide, 2 Kilogramme for the rest but
#: 1021/11, which bought 8 Sac(50kg).
UNIT = {HERBICIDE: 4, SACK: 2}
SACK_UNIT = {("2021-22", 1021, 11, 5): 8}
#: The quantity used and its unit, pinned where the ruling's reason is the quantity stated twice.
USED = {("2021-22", 1021, 11, 5): (500.0, 2)}
#: What each operation divides: (quantity bought, payment).
DIVIDE = {HERBICIDE: (1000, 1000), SACK: (1, 50)}


def _names():
    """The country module's namespace, loaded by path as the registry loads it."""
    return resolve_callable(f"{MODULE}:derive_herbicide_purchase_thousandfold").__globals__


def _module_pins():
    names = _names()
    out = {}
    for key, pins in ((HERBICIDE, names["HERBICIDE_PURCHASES"]),
                      (SACK, names["SACK_PRICE_PAYMENTS"])):
        for wave, lines in pins.items():
            for grappe, menage, code, quantity, unit, paid, *used in lines:
                assert (wave, grappe, menage, code) not in out, "a line pinned twice"
                out[wave, grappe, menage, code] = (key, quantity, paid, unit, tuple(used))
    return out


class TestPins:

    def test_the_pins_are_the_ruled_seventeen_lines(self):
        pins = _module_pins()
        assert {k: v[:3] for k, v in pins.items()} == RULED
        assert all(v[3] == SACK_UNIT.get(k, UNIT[v[0]]) for k, v in pins.items())
        assert {k: v[4] for k, v in pins.items() if v[4]} == USED
        assert len(pins) == 17
        assert sum(v[0] == HERBICIDE for v in pins.values()) == 1
        assert sum(k[0] == "2018-19" and v[0] == SACK for k, v in pins.items()) == 11
        assert sum(k[0] == "2021-22" for k in pins) == 5

    def test_both_operations_are_registered(self):
        records = derivation_records("CotedIvoire")
        for key, columns in ((HERBICIDE, ["Quantity_purchased", "Value_purchased"]),
                             (SACK, ["Value_purchased"])):
            rec = records[key]
            assert list(rec.columns) == columns
            assert sorted(rec.waves) == sorted({k[0] for k, v in RULED.items() if v[0] == key})
            assert callable(resolve_callable(rec.function))
            assert callable(resolve_callable(rec.inputs))
            bases = {a["basis"] for a in rec.assumptions}
            assert {"derived-from-data", "modelling-choice"} <= bases


def _codes(rows):
    columns = ["grappe", "menage", "s16bq01", "s16bq08", "s16bq09a", "s16bq09b", "s16bq09c",
               "s16bq03a", "s16bq03b"]
    return pd.DataFrame([row + (None,) * (len(columns) - len(row)) for row in rows],
                        columns=columns)


def _frame(codes, index=None):
    # Two dtypes, as the scripts hold them when the corrections run: 2018-19's columns are
    # float64 (its tail makes them Float64), 2021-22's payment is already Float64.
    frame = pd.DataFrame({
        "Quantity": [10.0] * len(codes),
        "Quantity_purchased": codes["s16bq09a"].astype("float64").to_numpy(),
        "Value_purchased": pd.array(codes["s16bq09c"], dtype="Float64")})
    if index is not None:
        frame.index = pd.MultiIndex.from_tuples(index, names=["t", "i", "input", "crop", "u"])
    return frame


HERB_LINE = (761, 3, 8, 1, 140000.0, 4, 280000000.0)
OTHER_LINE = (761, 3, 3, 1, 500.0, 2, 8500000.0)
STRANGER = (12, 1, 8, 1, 3.0, 4, 7500.0)


class TestDerive:

    def test_the_pinned_line_is_corrected_and_marked_and_nothing_else(self, monkeypatch):
        names = _names()
        # The synthetic file holds one of 2018-19's eleven fertilizer pins; a pin with no line
        # raises (test_a_missing_or_repeated_line_raises), so pin that one alone here.
        monkeypatch.setitem(names, "SACK_PRICE_PAYMENTS",
                            {"2018-19": ((761, 3, 3, 500.0, 2, 8500000.0),)})
        codes = _codes([STRANGER, HERB_LINE, OTHER_LINE])
        frame = _frame(codes)
        out = names["derive_herbicide_purchase_thousandfold"](frame, codes, "2018-19")
        assert out["Quantity_purchased"].tolist() == [3.0, 140.0, 500.0]
        assert out["Value_purchased"].tolist() == [7500.0, 280000.0, 8500000.0]
        assert out["Derivation"].isna().tolist() == [True, False, True]
        assert out["Derivation"].iloc[1] == HERBICIDE
        pd.testing.assert_frame_equal(out.drop(columns="Derivation").iloc[[0, 2]],
                                      frame.iloc[[0, 2]])
        pd.testing.assert_frame_equal(out["Quantity"].to_frame(), frame["Quantity"].to_frame())
        assert out.dtypes.drop("Derivation").equals(frame.dtypes)
        out = names["derive_fertilizer_payment_at_sack_price"](out, codes, "2018-19")
        assert out["Value_purchased"].tolist() == [7500.0, 280000.0, 170000.0]
        assert out["Quantity_purchased"].tolist() == [3.0, 140.0, 500.0]
        assert out["Derivation"].tolist()[1:] == [HERBICIDE, SACK]

    def test_a_wave_with_no_pins_is_returned_unchanged_but_for_the_column(self):
        names = _names()
        codes = _codes([HERB_LINE])
        frame = _frame(codes)
        out = names["derive_herbicide_purchase_thousandfold"](frame, codes, "2021-22")
        pd.testing.assert_frame_equal(out.drop(columns="Derivation"), frame)
        assert out["Derivation"].isna().all()

    @pytest.mark.parametrize("column,value", [("s16bq09c", 280000005.0), ("s16bq09a", 14000.0),
                                              ("s16bq09b", 1), ("s16bq08", 2)])
    def test_an_edited_filed_answer_raises(self, column, value):
        names = _names()
        codes = _codes([HERB_LINE])
        codes.loc[0, column] = value
        with pytest.raises(names["PurchaseCorrectionError"], match="the file has changed"):
            names["derive_herbicide_purchase_thousandfold"](_frame(codes), codes, "2018-19")

    def test_a_missing_or_repeated_line_raises(self):
        names = _names()
        for rows in ([STRANGER], [HERB_LINE, HERB_LINE]):
            codes = _codes(rows)
            with pytest.raises(names["PurchaseCorrectionError"], match="applied lines, not 1"):
                names["derive_herbicide_purchase_thousandfold"](_frame(codes), codes, "2018-19")

    def test_a_pin_with_the_quantity_used_checks_it(self, monkeypatch):
        """1021/11: the reason is the quantity stated twice, so its pin holds the use too."""
        names = _names()
        line = (1021, 11, 5, 1, 10.0, 8, 7500000.0, 500.0, 2)
        monkeypatch.setitem(names, "SACK_PRICE_PAYMENTS",
                            {"2021-22": ((1021, 11, 5, 10.0, 8, 7500000.0, 500.0, 2),)})
        codes = _codes([STRANGER, line])
        out = names["derive_fertilizer_payment_at_sack_price"](_frame(codes), codes, "2021-22")
        assert out["Value_purchased"].tolist() == [7500.0, 150000.0]
        assert out["Derivation"].tolist()[1] == SACK
        for column, value in (("s16bq03a", 50.0), ("s16bq03b", 8)):
            edited = codes.copy()
            edited.loc[1, column] = value
            with pytest.raises(names["PurchaseCorrectionError"], match="s16bq03a, s16bq03b"):
                names["derive_fertilizer_payment_at_sack_price"](_frame(edited), edited, "2021-22")
        monkeypatch.setitem(names, "SACK_PRICE_PAYMENTS",
                            {"2021-22": ((1021, 11, 5, 10.0, 8, 7500000.0, 500.0),)})
        with pytest.raises(names["PurchaseCorrectionError"], match="6 or 8 fields"):
            names["derive_fertilizer_payment_at_sack_price"](_frame(codes), codes, "2021-22")

    def test_a_line_pinned_twice_raises(self, monkeypatch):
        """1037/1 and 1037/2 file identical lines; a mistyped pin must not find the other."""
        names = _names()
        twin = (1037, 2, 3, 1, 300.0, 2, 3615000.0)
        codes = _codes([twin, (1037, 1, 3, 1, 300.0, 2, 3615000.0)])
        pins = {"2018-19": ((1037, 2, 3, 300.0, 2, 3615000.0), (1037, 2, 3, 300.0, 2, 3615000.0))}
        monkeypatch.setitem(names, "SACK_PRICE_PAYMENTS", pins)
        with pytest.raises(names["PurchaseCorrectionError"], match="pinned twice"):
            names["derive_fertilizer_payment_at_sack_price"](_frame(codes), codes, "2018-19")

    def test_a_pinned_line_on_a_repeated_key_raises(self):
        """Core would choose the served row of a repeated key; a correction must not ride on it."""
        names = _names()
        codes = _codes([HERB_LINE, STRANGER])
        key = ("2018-19", "761003", "Herbicide", "(not crop-specific)", "Gramme")
        with pytest.raises(names["PurchaseCorrectionError"], match="repeated key"):
            names["derive_herbicide_purchase_thousandfold"](_frame(codes, [key, key]), codes,
                                                            "2018-19")

    def test_an_existing_key_is_kept_beside_the_new_one(self):
        names = _names()
        codes = _codes([HERB_LINE])
        frame = _frame(codes).assign(Derivation=pd.array(["A::b::c"], dtype="string"))
        out = names["derive_herbicide_purchase_thousandfold"](frame, codes, "2018-19")
        assert out["Derivation"].tolist() == [f"A::b::c+{HERBICIDE}"]

    def test_the_error_is_not_read_as_a_failed_build(self):
        """GH #1546: a builtin build failure may be read as absence; this must not be."""
        err = _names()["PurchaseCorrectionError"]
        assert not issubclass(err, (FileNotFoundError, KeyError, ValueError, RuntimeError))


def _search(native, labels):
    """How the fifteen fertilizer lines were found (not the selection): inorganic fertilizer
    bought by the kilogram, 100 kg or more, at 20-90 times the median price per kilogram of the
    same input and unit over the wave's applied purchases."""
    q = pd.to_numeric(native["s16bq09a"], errors="coerce")
    v = pd.to_numeric(native["s16bq09c"], errors="coerce")
    k = (q > 0) & (v > 0) & native["s16bq02"].eq(1) & native["s16bq08"].eq(1)
    price = (v / q).where(k)
    ratio = price / price.groupby([native["s16bq01"], native["s16bq09b"]]).transform("median")
    fertilizer = labels["s16bq01"].astype("string").str.lower().str.contains(
        r"inorg|ur[ée]e|npk|\bdap\b|phosphat", regex=True).fillna(False).to_numpy()
    hit = k & fertilizer & native["s16bq09b"].eq(2) & ratio.between(20, 90) & (q >= 100)
    return set(zip(native.loc[hit, "grappe"].astype(int), native.loc[hit, "menage"].astype(int),
                   native.loc[hit, "s16bq01"].astype(int)))


def _sack_search(native, labels):
    """How 1021/11 was found: an applied purchase of inorganic fertilizer bought by a sack unit
    (Sac(50kg), Sac(100kg)) at 20 or more times the median price per sack of the same input and
    unit."""
    q = pd.to_numeric(native["s16bq09a"], errors="coerce")
    v = pd.to_numeric(native["s16bq09c"], errors="coerce")
    k = (q > 0) & (v > 0) & native["s16bq02"].eq(1) & native["s16bq08"].eq(1)
    sack = labels["s16bq09b"].astype("string").str.contains(r"^Sac\(", regex=True).fillna(False)
    fertilizer = labels["s16bq01"].astype("string").str.lower().str.contains(
        r"inorg|ur[ée]e|npk|\bdap\b|phosphat", regex=True).fillna(False)
    price = (v / q).where(k & sack.to_numpy() & fertilizer.to_numpy())
    ratio = price / price.groupby([native["s16bq01"], native["s16bq09b"]]).transform("median")
    hit = ratio.ge(20).fillna(False)
    return set(zip(native.loc[hit, "grappe"].astype(int), native.loc[hit, "menage"].astype(int),
                   native.loc[hit, "s16bq01"].astype(int)))


_SERVED = {}


def _served():
    if "frame" not in _SERVED:
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            country = ll.Country("CotedIvoire")
            _SERVED["frame"] = country.plot_inputs()
            _SERVED["country"] = country
    return _SERVED["frame"]


@pytest.mark.requires_s3
class TestReleased:

    @pytest.mark.parametrize("wave", sorted(S16B))
    def test_the_pins_hold_and_match_the_search(self, wave):
        from lsms_library.local_tools import get_dataframe
        path = str(countries_root() / "CotedIvoire" / wave / S16B[wave])
        native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
        labels = get_dataframe(path, convert_categoricals=True, missing_codes=False)
        names = _names()
        applied = native["s16bq02"].eq(1).to_numpy()
        for pins in (names["HERBICIDE_PURCHASES"], names["SACK_PRICE_PAYMENTS"]):
            mask = names["_pinned_lines"](native[applied], pins.get(wave, ()), wave, "test")
            assert int(mask.sum()) == len(pins.get(wave, ()))
        fertilizer = {(g, m, c) for (w, g, m, c), v in RULED.items() if w == wave and v[0] == SACK}
        sacks = {(g, m, c) for (w, g, m, c) in SACK_UNIT if w == wave}
        assert _search(native, labels) == fertilizer - sacks
        assert _sack_search(native, labels) == sacks

    def test_exactly_the_ruled_rows_are_marked_and_corrected(self):
        served = _served()
        # The s16b line corrections of questions 35 / 41 (::plot_inputs::..., GH #2214 part 2)
        # carry keys of their own, on other lines: tests/test_gh2214_s16b_corrections.py.
        marked = served[served["Derivation"].isin([SACK, HERBICIDE]).fillna(False)]
        assert len(marked) == 17
        assert marked["Derivation"].value_counts().to_dict() == {SACK: 16, HERBICIDE: 1}
        got = {}
        rows = marked.reset_index()   # the served index is (i, t, v, ...): read it by name
        for t, i, key, q, v in zip(rows["t"], rows["i"], rows["Derivation"],
                                   rows["Quantity_purchased"], rows["Value_purchased"]):
            got[t, i] = got.get((t, i), []) + [(key, float(q), float(v))]
        want = {}
        for (wave, grappe, menage, _), (key, quantity, paid) in RULED.items():
            i = ("E2_" if wave == "2021-22" else "") + f"{grappe}{menage:03d}"
            divide = DIVIDE[key]
            want[wave, i] = want.get((wave, i), []) + [(key, quantity / divide[0],
                                                        paid / divide[1])]
        assert {k: sorted(v) for k, v in got.items()} == {k: sorted(v) for k, v in want.items()}

    def test_the_herbicide_keeps_its_quantity_used_and_units(self):
        served = _served()
        row = served[served["Derivation"].eq(HERBICIDE).fillna(False)]
        assert len(row) == 1
        assert row.index.get_level_values("i").tolist() == ["761003"]
        assert row.index.get_level_values("u").tolist() == ["Gramme"]
        assert row["Quantity"].tolist() == [140000.0]
        assert row["Unit_purchased"].tolist() == ["Litre"]
        assert row["Quantity_purchased"].tolist() == [140.0]
        assert row["Value_purchased"].tolist() == [280000.0]

    @pytest.mark.parametrize("key", [HERBICIDE, SACK])
    def test_derivation_inputs_return_the_filed_values_on_the_served_rows(self, key):
        served = _served()
        country = _SERVED["country"]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            inputs = country.derivation_inputs(key)
        marked = served[served["Derivation"].eq(key).fillna(False)]
        # Joined by name, as derivation_inputs promises: the served index also carries v.
        names = list(inputs.index.names)
        assert names == ["t", "i", "input", "crop", "u"]
        marked = marked.reset_index().set_index(names)
        assert inputs.index.is_unique
        assert set(inputs.index) == set(marked.index)
        joined = inputs.join(marked[["Quantity_purchased", "Value_purchased"]], how="inner")
        assert len(joined) == len(marked)
        divide = DIVIDE[key]
        np.testing.assert_allclose(joined["s16bq09c"].astype(float) / divide[1],
                                   joined["Value_purchased"].astype(float))
        np.testing.assert_allclose(joined["s16bq09a"].astype(float) / divide[0],
                                   joined["Quantity_purchased"].astype(float))
        filed = {(t, int(g), int(m), int(c)): (float(q), float(v)) for (t, *_), g, m, c, q, v in zip(
            inputs.index, inputs["grappe"], inputs["menage"], inputs["s16bq01"],
            inputs["s16bq09a"], inputs["s16bq09c"])}
        assert filed == {k: v[1:] for k, v in RULED.items() if v[0] == key}

    def test_no_other_row_is_marked_in_any_wave(self):
        served = _served()
        keys = served["Derivation"].astype("string").fillna("").str.split("+")
        marked = keys.map(lambda k: bool({SACK, HERBICIDE} & set(k))).astype(bool)
        assert set(served.index.get_level_values("t")[marked]) == {"2018-19", "2021-22"}
        assert int(marked.sum()) == len(RULED)
