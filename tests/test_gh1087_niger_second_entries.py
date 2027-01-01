"""Niger CS07: a record entered twice serves its FIRST entry -- GH #1087.

Ruling @ligon 2026-11-04, option (c).  2011-12 ``ecvmacoms07_p2`` re-ships 150 of
its 232 grappes and 2014-15 grappe 212 has two ``numquest``: duplicate entries of
one questionnaire, not second readings.  A second entry's slot that repeats a
first-entry row is a copy (GH #840).  One that repeats nothing is not served, and
every served row of its record says so in ``second_entry_disagrees``.  2018-19 s05
is a different mechanism and keeps ``obs`` 3 / 4.

GH #2335 changes the served unit for 40 first-entry readings after that
comparison. In the additional 2014-15 visit keep both questionnaires
and check 43 more reviewed readings. Check the native inputs throughout.

Two tiers: config and synthetic (no microdata), and ``TestServed``, whose oracle
reads the raw grids through ``get_dataframe`` and imports nothing from ``Niger/_/``.
"""
from __future__ import annotations

import os

import pandas as pd
import pytest
import yaml

from lsms_library.derivations import records_for, resolve_callable
from lsms_library.paths import countries_root
from tests._cs07_checks import private_cs07_check

COUNTRY = "Niger"
KEY = "Niger::community_prices::first-entry-of-duplicate"
GRAMS = "Niger::community_prices::inferred-grams"
TIYA_KG = "Niger::community_prices::full-tiya-kilograms"
TIYA_BOWL = "Niger::community_prices::full-tiya-bowl"
TIYA_WITHHELD = "Niger::community_prices::full-tiya-weight-withheld"
SECOND_GRID = "NER_2014_ECVMA-II_v02_M_STATA8/COMPRIXC07P2.dta"
FLAG = "second_entry_disagrees"
LEVELS = ["t", "v", "j", "u", "variety", "visit", "obs"]

#: wave -> (file, passage), (price, quantity, unit) of each slot.  Written out:
#: this is the oracle's reading of the instrument, not the build's.
GRIDS = {
    "2011-12": ([("NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta", 1),
                 ("NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta", 2)],
                [("cs07q03", "cs07q04", "cs07q05"),
                 ("cs07q06", "cs07q07", "cs07q08"),
                 ("cs07q09", "cs07q10", "cs07q11")]),
    "2014-15": ([("NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta", 1)],
                [("cs07q04", "cs07q05", "cs07q03"),
                 ("cs07q06", "cs07q07", "cs07q03"),
                 ("cs07q08", "cs07q09", "cs07q03")]),
}
#: "No answer" codes on a CS07 price and on a CS07 quantity (GH #1088).
PRICE_CODES = {9999.0, 99999.0}
QTY_CODES = PRICE_CODES | {9999.9, 9999.900390625}


@pytest.fixture(scope="module")
def niger():
    """``Niger/_/niger.py``, imported as the wave scripts do; it reads no data at
    import."""
    import sys
    sys.path.insert(0, str(countries_root() / COUNTRY / "_"))
    try:
        import niger as module
    finally:
        sys.path.pop(0)
    return module


def _slots(**over):
    """Long slots as ``_community_price_slots`` returns them."""
    base = dict(v="1", j="Mil", u="Kg", variety="7011", visit=1, obs=1, slot=1,
                rank=0, source_row=0, Description="mil", Price=100.0, Quantity=2.0)
    return {**base, **over}


class TestRule:
    def test_second_entry_is_not_served_and_flags_its_whole_record(self, niger):
        out = niger.derive_cs07_first_entry(pd.DataFrame([
            _slots(),
            _slots(obs=2, slot=2, Price=150.0),
            _slots(obs=4, slot=1, rank=1, source_row=1, u="Gramme"),
        ])).set_index("obs")
        assert sorted(out.index) == [1, 2]
        # Slot 2 has no second-entry counterpart: the flag is the record's.
        assert out[FLAG].tolist() == [True, True]
        assert not {"rank", "slot", "source_row"} & set(out.columns)

    @pytest.mark.parametrize("other", [{"v": "2"}, {"variety": "7012"}, {"visit": 2}])
    def test_the_record_is_grappe_variety_passage(self, niger, other):
        out = niger.derive_cs07_first_entry(pd.DataFrame([
            _slots(),
            _slots(**other),
            _slots(obs=4, slot=1, rank=1, source_row=1, u="Gramme"),
        ]))
        assert out[FLAG].tolist() == [True, False]

    def test_obs_is_the_slot_and_nothing_flags_without_a_second(self, niger):
        out = niger.derive_cs07_first_entry(pd.DataFrame([
            _slots(), _slots(obs=3, slot=3, Price=125.0)]))
        assert out["obs"].tolist() == [1, 3]
        assert out[FLAG].dtype == "boolean" and not out[FLAG].any()

    def test_a_record_with_no_first_entry_row_serves_nothing(self, niger):
        # The 99999 case: the first entry's slot never reaches the frame.
        out = niger.derive_cs07_first_entry(pd.DataFrame([
            _slots(obs=4, slot=1, rank=1, source_row=1)]))
        assert out.empty

    def test_the_tail_passes_the_flag_and_fills_na_where_unset(self, niger):
        frame = niger.derive_cs07_first_entry(pd.DataFrame([_slots()]))
        out = niger._finish_community_prices(frame, "2011-12")
        assert out[FLAG].tolist() == [False]
        s05 = pd.DataFrame([_slots()]).drop(columns=["slot", "rank", "source_row"])
        out = niger._finish_community_prices(s05, "2018-19")
        assert out[FLAG].dtype == "boolean" and out[FLAG].isna().all()

    def test_s05_keeps_its_second_records(self, niger):
        # A different mechanism (GH #823 D5): two readings per key, obs 3 / 4.
        codes = pd.DataFrame({
            "grappe": [1, 1], "vague": [1, 1], "Existe": [1, 1], "s05q01": [1, 1],
            "s05q02": [1000, 1000], "s05q03": [100.0, 110.0], "s05q04": [100.0, 100.0],
        })
        labels = codes.assign(s05q01="Mil")
        out = niger._s05_community_prices(codes, labels, {1: "Mil"}, {1000: "Kg"})
        assert sorted(out["obs"]) == [1, 2, 3]
        assert FLAG not in out.columns


def test_inferred_grams_require_the_reviewed_slots_and_answers(niger, monkeypatch):
    wave = "2014-15"
    rows = [_slots(v=str(i), variety="7042", Quantity=1000) for i in range(20)]
    rows += [
        _slots(variety="7042", Quantity=1, slot=2),
        _slots(variety="7042", Quantity=999, slot=3),
        _slots(variety="7042", Quantity=1000, Price=1, v="20"),
        _slots(variety="7042", Quantity=1000, visit=2),
        _slots(variety="7031", Quantity=1000),
        _slots(variety="7042", Quantity=pd.NA, v="21"),
        _slots(variety="7042", Quantity=1000, u="Gramme", v="22"),
        _slots(variety="7011", Quantity=1),
        _slots(variety="7011", Quantity=1000, v="23"),
    ]
    first = niger.derive_cs07_first_entry(pd.DataFrame(rows))
    fields = ["v", "variety", "visit", "obs", "Price", "Quantity"]
    signature = niger._reviewed_answers_digest(first.iloc[:20][fields], wave)
    monkeypatch.setitem(niger._CS07_GRAMS_SHA256, wave, signature)
    out = niger.derive_cs07_inferred_grams(first.iloc[::-1], wave).sort_index()
    assert out["u"].iloc[:20].eq("Gramme").all()
    assert out["Derivation"].iloc[:20].tolist() == [GRAMS] * 20
    assert out["Derivation"].iloc[20:].isna().all()
    pd.testing.assert_frame_equal(out.iloc[20:][first.columns], first.iloc[20:])
    # Same count with a different slot or answer, or a new conflict.
    for field, value in [("v", "24"), ("Quantity", 1001), (FLAG, True)]:
        changed = first.copy()
        changed.loc[0, field] = value
        with pytest.raises(AssertionError, match="GH #2335"):
            niger.derive_cs07_inferred_grams(changed, wave)
    with pytest.raises(AssertionError, match="GH #2335"):
        niger.derive_cs07_inferred_grams(first.iloc[1:], wave)


def test_2014_visit2_grams_require_both_comparisons_and_an_uncontested_form(niger, monkeypatch):
    # An exact one-kg quote in a different community, plus a reported
    # gram quote close on both weight and price. Keep both controls.
    rows = [_slots(v=str(i), variety="7042", Quantity=1000, visit=2) for i in range(43)]
    rows += [_slots(v="50", variety="7042", Quantity=1, visit=2),
             _slots(v="51", variety="7042", Quantity=950, visit=2, u="Gramme")]
    data = niger.derive_cs07_first_entry(pd.DataFrame(rows))
    fields = ["v", "variety", "visit", "obs", "Price", "Quantity"]
    signature = niger._reviewed_answers_digest(data.iloc[:43][fields], "2014-15/P2")
    monkeypatch.setitem(niger._CS07_GRAMS_SHA256, "2014-15/P2", signature)
    got = niger.derive_cs07_inferred_grams(data, "2014-15")
    assert got["u"].iloc[:43].eq("Gramme").all()
    assert got["Derivation"].iloc[:43].tolist() == [GRAMS] * 43
    assert got["Derivation"].iloc[43:].isna().all()
    pd.testing.assert_frame_equal(got.iloc[43:][data.columns], data.iloc[43:])
    for i, field, value in [(0, FLAG, pd.NA), (0, "obs", 3), (0, "Quantity", 1001),
                            (43, "v", "0"), (44, "Price", 115), (44, "Quantity", 700)]:
        changed = data.copy()
        changed.loc[i, field] = value
        with pytest.raises(AssertionError, match="GH #2335"):
            niger.derive_cs07_inferred_grams(changed, "2014-15")


class TestBlindSpot:
    """Disclosed in the docstring and CONTENTS.org: a second entry that blanks a
    price is not a disagreement the flag can see.  2 records, 3 slots in the held
    files.  Pinned so that extending the rule is a decision and not an accident."""

    TRIPLES = [("cs07q04", "cs07q05", "cs07q03"), ("cs07q06", "cs07q07", "cs07q03"),
               ("cs07q08", "cs07q09", "cs07q03")]

    @pytest.mark.parametrize("blank", [0.0, 99999.0, float("nan")])
    def test_a_blanked_price_does_not_flag(self, niger, blank):
        from lsms_library import missing_codes as mc
        nan = float("nan")
        codes = pd.DataFrame(
            [(1, 1, 701, 7011, 1, 100.0, 2.0, 150.0, 3.0, nan, nan),
             (1, 2, 701, 7011, 1, 100.0, 2.0, blank, 3.0, nan, nan)],
            columns=["grappe", "numquest", "cs07q01", "cs07q02", "cs07q03",
                     "cs07q04", "cs07q05", "cs07q06", "cs07q07", "cs07q08", "cs07q09"])
        labels = codes.assign(cs07q01="Mil", cs07q02="mil vendu au kilo", cs07q03="Kg")
        rel = "2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta"
        labels, _, _ = mc.decode(labels, COUNTRY, rel)
        codes, _, _ = mc.decode(codes, COUNTRY, rel)
        out = niger._community_price_triples(labels, {"Mil": "Millet"}, {"Kg": "Kg"},
                                             self.TRIPLES, codes=codes)
        assert out["Price"].tolist() == [100.0, 150.0]
        assert not out[FLAG].any()


class TestDeclared:
    def test_the_column_is_optional_on_the_country_scheme(self):
        with open(countries_root() / COUNTRY / "_" / "data_scheme.yml",
                  encoding="utf-8") as f:
            text = f.read()
        # The !make tag on panel_ids is not safe_load-able; read the one block.
        entry = yaml.safe_load(text.replace("!make", "make"))["Data Scheme"]["community_prices"]
        assert entry[FLAG] == {"type": "bool", "optional": True}
        assert FLAG not in entry["index"]

    def test_the_rule_is_a_registered_deletion(self):
        record = records_for(COUNTRY, "community_prices")[KEY]
        assert record["rows"] == 0
        assert sorted(record["waves"]) == sorted(GRIDS)
        assert callable(resolve_callable(record["function"]))
        assert callable(resolve_callable(record["inputs"]))

    def test_the_inputs_callable_reads_what_the_scripts_read(self, niger):
        assert {w: [tuple(t) for t in g[1]] for w, g in GRIDS.items()} == \
            {w: [tuple(t) for t in niger.CS07_TRIPLES[w]] for w in GRIDS}
        assert {w: list(g[0]) for w, g in GRIDS.items()} == \
            {w: list(niger._CS07_FILES[w]) for w in GRIDS}
        assert niger._CS07_2014_P2 == SECOND_GRID
        from lsms_library.local_tools import scan_script_data_refs
        script = countries_root() / COUNTRY / "2014-15" / "_" / "community_prices.py"
        refs = list(scan_script_data_refs(script))
        for path in (GRIDS["2014-15"][0][0][0], SECOND_GRID):
            assert sum(str(ref).endswith(path) for ref in refs) == 1


def _raw(wave, name):
    """Codes and labels of one held CS07 file."""
    from lsms_library.local_tools import get_dataframe
    path = str(countries_root() / COUNTRY / wave / "Data" / name)
    return (get_dataframe(path, convert_categoricals=False).reset_index(drop=True),
            get_dataframe(path, convert_categoricals=True).reset_index(drop=True))


def _oracle(wave):
    """(grappe, variety, passage, slot) -> (price, quantity, unit code, label) by
    entry, read off the raw grids: entries are ranked by (numquest, file order)
    after byte-identical rows are dropped, and a slot counts only if it has a price
    and a unit that names one (the build's own two no-price rules)."""
    rows = []
    for name, passage in GRIDS[wave][0]:
        codes, labels = _raw(wave, name)
        keep = ~codes.duplicated()
        codes, labels = codes[keep], labels[keep]
        order = (codes.sort_values("numquest", kind="stable").index
                 if "numquest" in codes else codes.index)
        rank = (codes.loc[order].groupby(["grappe", "cs07q02"]).cumcount()
                .reindex(codes.index))
        for slot, (pc, qc, uc) in enumerate(GRIDS[wave][1], start=1):
            price = pd.to_numeric(codes[pc], errors="coerce")
            qty = pd.to_numeric(codes[qc], errors="coerce")
            qty = qty.where((qty > 0) & ~qty.isin(QTY_CODES))
            # 'manquant' / 'produit absent' mark no price, and a blank unit is
            # dropped by the tail.  A label test, so the unit table is not read.
            unit = labels[uc].astype("string").str.strip().str.lower()
            has_unit = unit.notna() & ~unit.isin(["manquant", "produit absent"])
            ok = price.notna() & (price > 0) & ~price.isin(PRICE_CODES) & has_unit
            rows.append(pd.DataFrame({
                "v": codes["grappe"].map(lambda g: str(int(g))),
                "variety": pd.to_numeric(codes["cs07q02"]).astype("Int64").astype(str),
                "visit": passage, "slot": slot, "rank": rank,
                "Price": price, "Quantity": qty, "unit": unit,
                "label": labels["cs07q02"].astype("string").str.strip(),
            })[ok])
    return pd.concat(rows, ignore_index=True)


def _disagreeing(oracle):
    """The second-entry slots that repeat no first-entry row in slot, price,
    quantity, unit and label."""
    key = ["v", "variety", "visit", "slot"]
    content = ["Price", "Quantity", "unit", "label"]
    first = oracle[oracle["rank"] == 0]
    second = oracle[oracle["rank"] > 0]
    m = second.merge(first, on=key, how="left", suffixes=("", "_1"), indicator=True)
    same = pd.Series(True, index=m.index)
    for c in content:
        a, b = m[c].astype("object"), m[c + "_1"].astype("object")
        same &= (a == b).fillna(False).astype(bool) | (a.isna() & b.isna())
    return m[~(same & m["_merge"].eq("both"))]


@pytest.fixture(scope="module")
@private_cs07_check
def served():
    # No skip on a failed build: TestServed is `requires_s3`, so reaching here means
    # the data is available, and a build that raises must fail this file.
    import lsms_library as ll
    country = ll.Country(COUNTRY)
    df = country.community_prices()
    return country, df


def _original_scope(frame):
    """Exclude the additional 2014-15 grid from the original #1087 checks."""
    return frame[~((frame.index.get_level_values("t") == "2014-15")
                   & (frame.index.get_level_values("visit") == 2))]


@pytest.mark.requires_s3
class TestServed:
    @pytest.mark.parametrize("wave", sorted(GRIDS))
    @private_cs07_check
    def test_every_served_row_is_a_first_entry_reading(self, served, wave):
        _, df = served
        got = _original_scope(df).xs(wave, level="t").reset_index()
        oracle = _oracle(wave)
        first = oracle[oracle["rank"] == 0].rename(columns={"slot": "obs"})
        key = ["v", "variety", "visit", "obs"]
        assert set(got["obs"]) <= {1, 2, 3}
        merged = got.merge(first, on=key, how="left", suffixes=("", "_o"),
                           validate="one_to_one")
        assert merged["Price_o"].notna().all()
        assert (merged["Price"].astype(float) == merged["Price_o"].astype(float)).all()
        # And nothing the first entry prices is missing.
        assert len(got) == len(first)

    @pytest.mark.parametrize("wave", sorted(GRIDS))
    @private_cs07_check
    def test_the_flag_is_on_exactly_the_records_that_disagree(self, served, wave):
        _, df = served
        got = _original_scope(df).xs(wave, level="t").reset_index()
        rec = ["v", "variety", "visit"]
        flagged = {tuple(r) for r in got.loc[got[FLAG].astype(bool), rec].to_numpy()}
        expected = {tuple(r) for r in _disagreeing(_oracle(wave))[rec].to_numpy()}
        with_rows = {tuple(r) for r in got[rec].to_numpy()}
        assert flagged == expected & with_rows
        assert not got[FLAG].isna().any()

    @private_cs07_check
    def test_the_flag_is_na_where_second_records_are_served(self, served):
        _, df = served
        s05 = df.xs("2018-19", level="t")
        assert s05[FLAG].isna().all()
        assert set(s05.index.get_level_values("obs")) == {1, 2, 3, 4}

    @pytest.mark.parametrize("wave,counts", [("2011-12", {1: 4, 2: 16}), ("2014-15", {1: 20})])
    @private_cs07_check
    def test_only_reviewed_kg_slots_change_unit_and_return_raw_answers(self, served, wave, counts):
        country, df = served
        assert df.attrs["derivations"][COUNTRY][GRAMS]["rows"] == 83
        original = _original_scope(df)
        assert original["Derivation"].eq(GRAMS).sum() == 40
        got = original.xs(wave, level="t").reset_index()
        oracle = _oracle(wave)
        first = oracle[oracle["rank"] == 0].rename(columns={"slot": "obs"})
        key = ["v", "variety", "visit", "obs"]
        rows = got.merge(first, on=key, suffixes=("", "_o"), validate="one_to_one")
        assert len(rows) == len(first) == len(got)
        # #2636 retains the unresolved visit-1 answer separately.
        withheld = rows["Derivation"].eq(TIYA_WITHHELD).fillna(False)
        assert withheld.sum() == (1 if wave == "2014-15" else 0)
        assert rows["Quantity"].loc[withheld].isna().all()
        reported = rows["Quantity"].where(~withheld, rows["Quantity_native"])
        pd.testing.assert_series_equal(reported.astype("Float64"),
                                       rows["Quantity_o"].astype("Float64"),
                                       check_names=False, check_exact=True)
        # Use the source description independently of the builder's code list.
        kg = rows["unit"].eq("kilogramme")
        q = rows["Quantity_o"]
        by_kilo = rows["label"].str.contains("au kilo", case=False, na=False)
        candidates = rows[kg & by_kilo & q.between(500, 2000) & q.ne(999)]
        assert len(candidates) == (20 if wave == "2011-12" else 23)
        bounds = (rows[kg & q.eq(1)].groupby(["variety", "visit"])["Price_o"]
                  .agg(["min", "max"]))
        priced = candidates.join(bounds, on=["variety", "visit"])
        chosen = priced[priced["Price_o"].between(priced["min"], priced["max"])]
        assert chosen.groupby("visit").size().to_dict() == counts
        assert not chosen[FLAG].any()
        changed = rows.index.isin(chosen.index)
        assert rows.loc[changed, "Derivation"].tolist() == [GRAMS] * 20
        assert rows.loc[~changed & ~withheld, "Derivation"].isna().all()
        assert rows.loc[changed, "u"].eq("Gramme").all()
        assert rows.loc[kg & ~changed, "u"].eq("Kg").all()

        inputs = country.derivation_inputs(GRAMS, wave=wave)
        assert len(inputs) == (20 if wave == "2011-12" else 63)
        raw = _original_scope(inputs).reset_index()
        assert raw["t"].eq(wave).all() and raw["u"].eq("Kg").all()
        if wave == "2014-15":
            from lsms_library.local_tools import get_dataframe
            path = str(countries_root() / COUNTRY / wave / "Data" / GRIDS[wave][0][0][0])
            native = get_dataframe(path, convert_categoricals=False,
                                   missing_codes=False).reset_index(drop=True)
            expected = native.iloc[raw["source_row"]].reset_index(drop=True)
            pd.testing.assert_frame_equal(raw[native.columns], expected, check_dtype=False, check_exact=True)
            assert raw.filter(regex="^CS07Q").isna().all().all()
            for prefix in ("cs07q", "CS07Q"):
                for suffix in ("01", "02", "03"):
                    assert str(inputs[prefix + suffix].dtype) == "Int64"
        linked = chosen.merge(raw, on=key, validate="one_to_one", suffixes=("", "_raw"))
        assert len(linked) == len(raw) == 20
        for slot, (p, q, u) in enumerate(GRIDS[wave][1], start=1):
            part = linked[linked["obs"] == slot]
            assert part[u].eq(1).all()
            assert part[p].eq(part["Price"]).all()
            assert part[q].eq(part["Quantity"]).all()

    @private_cs07_check
    def test_2014_visit2_keeps_every_priced_slot_and_its_original_basis(self, served):
        country, df = served
        wave = "2014-15"
        native, labels = _raw(wave, SECOND_GRID)
        codes = native.rename(columns=str.lower)
        labels = labels.rename(columns=str.lower)
        assert codes["passage"].eq(2).all() and len(codes) == 19800
        assert not codes.duplicated(["grappe", "numquest", "cs07q02"]).any()
        # Every form contains all 90 varieties, so order within variety
        # gives the form ordinal independently of the builder.
        forms = codes.groupby(["grappe", "numquest"]).size()
        assert len(forms) == 220 and forms.eq(90).all()
        ordinal = (codes.sort_values("numquest").groupby(["grappe", "cs07q02"])
                   .cumcount().reindex(codes.index))
        disputed = codes.groupby("grappe")["numquest"].transform("nunique").gt(1)
        pieces = []
        for slot, (p, q, u) in enumerate(GRIDS[wave][1], start=1):
            pieces.append(pd.DataFrame({
                "v": codes["grappe"].astype(int).astype(str),
                "variety": codes["cs07q02"].astype(int).astype(str),
                "obs": slot + 3 * ordinal,
                "reported": codes[u].map({1: "Kg", 2: "Gramme", 10: "Unité"}),
                "label": labels["cs07q02"].astype("string").str.strip(),
                "price": codes[p], "qty": codes[q].where(codes[q].gt(0)),
                "disputed": disputed, "row": codes.index,
            })[codes[p].gt(0)])
        key = ["v", "variety", "obs"]
        got = df.xs((wave, 2), level=("t", "visit")).reset_index()
        oracle = pd.concat(pieces, ignore_index=True)
        rows = got.merge(oracle, on=key, validate="one_to_one")
        assert len(got) == len(oracle) == len(rows) == 14033
        assert rows["v"].nunique() == 215 and rows["disputed"].sum() == 64
        assert (rows[FLAG].isna() == rows["disputed"]).all() and not rows[FLAG].any()
        assert rows["Description"].astype("string").equals(rows["label"])
        assert rows["Quantity"].isna().sum() == 79
        assert rows.loc[rows["Quantity"].eq(999), "u"].tolist() == ["Gramme"] * 2
        for left, right in [("Price", "price"), ("Quantity", "qty")]:
            pd.testing.assert_series_equal(rows[left].astype("Float64"), rows[right].astype("Float64"),
                                           check_names=False, check_exact=True)
        # Compare each sold-by-kilo candidate with other quotes for this
        # variety. No dependence on the builder's code list or digest.
        kg = rows["reported"].eq("Kg")
        large = kg & rows["qty"].between(500, 2000) & rows["qty"].ne(999)
        candidates = rows[large & rows["label"].str.contains("au kilo", case=False)]
        assert len(candidates) == 47
        approved = []
        for r in candidates.itertuples():
            same = rows[rows["variety"].eq(r.variety)]
            one = (same["reported"].eq("Kg") & same["qty"].eq(1)
                   & same["price"].eq(r.price) & same["v"].ne(r.v))
            gram = (same["reported"].eq("Gramme") & same["qty"].between(.9 * r.qty, 1.1 * r.qty)
                    & same["price"].between(.9 * r.price, 1.1 * r.price))
            if one.any() and gram.any():
                approved.append(r.Index)
        assert len(approved) == 43
        changed = rows.index.isin(approved)
        assert not rows.loc[changed, "disputed"].any()
        assert rows.loc[changed, "Derivation"].tolist() == [GRAMS] * 43
        # #2636 replaces the unit only on the separately reviewed slots.
        tiya = rows["Derivation"].isin([TIYA_KG, TIYA_BOWL])
        assert tiya.sum() == 7 and rows["u_native"].notna().eq(tiya).all()
        assert rows.loc[~changed & ~tiya, "Derivation"].isna().all()
        basis = rows["u_native"].fillna(rows["u"])
        assert basis.eq(rows["reported"].mask(changed, "Gramme")).all()
        inputs = country.derivation_inputs(GRAMS, wave=wave).xs(2, level="visit").reset_index()
        linked = rows[changed].merge(inputs, on=key, validate="one_to_one", suffixes=("", "_src"))
        assert len(linked) == len(inputs) == 43 and linked["u_src"].eq("Kg").all()
        assert linked["row"].eq(linked["source_row"]).all()
        expected = native.iloc[linked["row"]].reset_index(drop=True)
        pd.testing.assert_frame_equal(linked[native.columns], expected, check_dtype=False, check_exact=True)
        assert linked.filter(regex="^cs07q").isna().all().all()
        assert linked["CS07Q03"].eq(1).all()

    @private_cs07_check
    def test_pooled_grams_inputs_preserve_each_answer(self, served):
        country, _ = served
        pooled = country.derivation_inputs(GRAMS)
        assert len(pooled) == 83 and pooled.index.is_unique
        # Lower-case cs07q03 is a price in 2011-12 and a unit code in
        # 2014-15 visit 1. Combining the waves must preserve both.
        assert str(pooled["cs07q03"].dtype) == "Float64"
        for wave in GRIDS:
            source = country.derivation_inputs(GRAMS, wave=wave)
            pd.testing.assert_frame_equal(pooled.loc[source.index, source.columns], source,
                                          check_dtype=False, check_exact=True)

    @pytest.mark.parametrize("wave", sorted(GRIDS))
    @private_cs07_check
    def test_the_registered_inputs_are_the_slots_that_left(self, served, wave):
        country, df = served
        got = country.derivation_inputs(KEY, wave=wave).reset_index()
        expected = _disagreeing(_oracle(wave))
        key = ["v", "variety", "visit", "slot"]
        assert sorted(map(tuple, got[key].astype(str).to_numpy())) == \
            sorted(map(tuple, expected[key].astype(str).to_numpy()))
        # The source row is there under its own names, and it holds the price.
        for row, (_, want) in zip(got.sort_values(key).itertuples(),
                                  expected.sort_values(key).iterrows()):
            price_col = GRIDS[wave][1][row.slot - 1][0]
            assert float(getattr(row, price_col)) == float(want["Price"])

    @private_cs07_check
    def test_the_deletion_is_disclosed_on_the_frame(self, served):
        _, df = served
        assert df.attrs["derivations"][COUNTRY][KEY]["rows"] == 0
