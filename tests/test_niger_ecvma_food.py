"""Niger ECVMA food consumption by passage and source (GH #1997)."""

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import diagnostics, local_tools
from lsms_library.paths import countries_root
from lsms_library.recall import recall_records
from lsms_library.transformations import (
    PURCHASE_GAP_DONOR_CLASSES,
    UnpriceableRowsWarning,
    food_kg_factors,
    food_prices_from_acquired,
    food_quantities_from_acquired,
)
from lsms_library.yaml_utils import load_yaml


EARLY = ("2011-12", "2014-15")
LATE = ("2018-19", "2021-22")
DIR = countries_root() / "Niger" / "_"


def test_declared_visits_and_scheduled_exposure():
    scheme = load_yaml(DIR / "data_scheme.yml")["Data Scheme"]["food_acquired"]
    assert scheme["index"] == "(t, v, i, j, u, s, visit)"
    records = recall_records("Niger")
    assert set(records) == set(EARLY + LATE)
    for t, record in records.items():
        assert record.recall_days == 7
        assert record.n_asks == (2 if t in EARLY else 1)
        assert record.ask_count_basis == ("measured" if t in EARLY else "declared")
        assert record.basis == "questionnaire"
        for column in ("Quantity", "Expenditure"):
            assert record.exposure_days(column) == (14 if t in EARLY else 7)


def test_household_dictionaries_cover_the_two_instruments():
    foods = local_tools.code_label_map("ecvma_food", [str(DIR)],
                                       value="Preferred Label", dual_keys=False)
    assert set(foods) == set(map(str, range(701, 826)))
    assert len(set(foods.values())) == 125
    assert [foods[str(c)] for c in (701, 703, 711, 746, 779)] == [
        "Maïs en grain", "Riz", "Pain", "Piment", "Huile de palme"]
    assert foods["787"] != foods["791"]  # lait caillé / yaourt
    assert foods["793"] == "Sucre (poudre ou morceaux)"
    for wave, maximum in zip(EARLY, (14, 33)):
        units = local_tools.code_label_map(f"ecvma_units_{wave[:4]}", [str(DIR)],
                                          dual_keys=False)
        assert set(units) == set(map(str, range(1, maximum + 1))) | {"99"}
        assert units["2"] == "Tiya"
        assert units["99"] == "Unknown"


@pytest.mark.parametrize("wave", EARLY)
def test_wave_reads_both_real_bindings_with_fictitious_grids(monkeypatch, wave):
    """Run the YAML and formatting hooks including the actual household key."""
    seen = []
    first = wave == "2011-12"

    def source(path, *, convert_categoricals, **kwargs):
        assert convert_categoricals is False  # P2 passage label can be empty
        visit = 1 + len(seen)
        name = f"ecvmaali_p{visit}.dta" if first else f"ECVMA2_MS12P{visit}.dta"
        assert str(path).endswith("/" + name)
        seen.append(visit)
        d = pd.DataFrame({
            "grappe": 2, "menage": 1, "extension": [0, 0, 2], "passage": visit,
            "q01": [703, 808, 703], "q02": 1,
            "q03a": [2, np.nan, 3], "q03b": [2, np.nan, 5], "q03c": [200, 90, 225],
            "q04a": [1, np.nan, 0], "q04b": [3, np.nan, np.nan], "q04c": [150, 40, 0],
            "q05a": [3, np.nan, 4], "q05b": [4, np.nan, 99], "q05c": [140, 0, 0],
        })
        if first:
            d["hid"] = [201, 201, 202]
            d.loc[2, "menage"] = 2
            d.loc[2, "q03b"] = 7
        elif visit == 2:
            # Missing product stub, NO second grid for the split-off.
            d.loc[2, d.columns.str.startswith("q")] = np.nan
        prefix = "ms13" if first else "ms12"
        d = d.rename(columns=lambda c: (prefix + c) if c.startswith("q") else c)
        if not first:
            d.columns = d.columns.str.upper()
        return d

    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    monkeypatch.setattr(local_tools, "get_dataframe", source)
    got = ll.Country("Niger")[wave].food_acquired()
    assert seen == [1, 2]
    assert got.index.is_unique
    f = got.reset_index()
    parent, other = ("201", "202") if first else ("20010", "20012")
    assert set(f.i) == {parent, other}
    assert set(f[f.i.eq(other)].visit) == ({1, 2} if first else {1})
    assert set(f.visit) == {1, 2}
    meals = f[f.j.eq("Boule de mil avec du lait")]
    assert meals.Quantity.isna().all() and meals.u.eq("Unknown").all()
    assert meals.groupby("s").Expenditure.sum().to_dict() == {
        "purchased": 180, "produced": 80}
    p = f[f.i.eq(parent) & f.j.eq("Riz") & f.visit.eq(1)].set_index("s")
    assert p.u.to_dict() == {"purchased": "Tiya", "produced": "Panier", "inkind": "Tongolo"}
    assert p.Quantity.to_dict() == {"purchased": 2, "produced": 1, "inkind": 3}
    assert p.Expenditure.to_dict() == {"purchased": 200, "produced": 150, "inkind": 140}
    assert f[f.i.eq(other) & f.s.eq("purchased")].u.eq("Kg").all()
    z = f[f.i.eq(other) & f.s.eq("inkind")]
    assert z.u.eq("Unknown").all() and z.Quantity.eq(4).all() and z.Expenditure.eq(0).all()


def _wide(wave, visit, block, triples):
    d = pd.DataFrame(np.nan, index=range(len(triples)),
                     columns=[k + b for k in "QUV" for b in ("03", "04", "05")])
    d[["Q" + block, "U" + block, "V" + block]] = triples
    return d.assign(t=wave, v="1", i=d.index.astype(str), Product=702, Consumed=1,
                    visit=visit).set_index(["t", "v", "i"])


def _read_as_served(df):
    """The wide grid as get_dataframe hands it to the hook: the exact codes of
    Niger/_/missing_codes.yml and the tier-A table decoded (GH #1983)."""
    from lsms_library import missing_codes
    wave = df.index.get_level_values("t")[0]
    visit = int(df["visit"].iloc[0])
    if wave == "2011-12":
        file = f"2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p{visit}.dta"
        names = {k + b: f"ms13q{b}{s}" for k, s in zip("QUV", "abc") for b in ("03", "04", "05")}
    else:
        file = f"2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_MS12P{visit}.dta"
        names = {k + b: f"MS12Q{b}{s}" for k, s in zip("QUV", "ABC") for b in ("03", "04", "05")}
    out, _, _ = missing_codes.decode(df.rename(columns=names), "Niger", file)
    return out.rename(columns={v: k for k, v in names.items()})


@pytest.fixture(scope="module")
def reshape():
    hook = ll.Country("Niger").formatting_functions["food_acquired"]
    return lambda df: hook(_read_as_served(df))


@pytest.mark.parametrize("visit", [1, 2])
@pytest.mark.parametrize("block", ["03", "04", "05"])
def test_fractional_tiya_labels_keep_the_size_without_leading_digits(reshape, visit, block):
    # MS12 uses the same codes on the three sources in both passages.
    d = _wide("2014-15", visit, block, [(3, 2, 90), (4, 22, 60), (5, 23, 45)])
    out = reshape(d).sort_index(level="i")
    assert out.index.get_level_values("u").tolist() == [
        "Tiya", "Tiya (1/2, en cup)", "Tiya (1/4, en cup)"]
    assert out.Quantity.tolist() == [3, 4, 5]
    assert out.Expenditure.tolist() == [90, 60, 45]
    assert diagnostics.food_acquired_u_code_leaks("Niger", df=out) == []


@pytest.mark.parametrize("wave,visit,block,missing", [
    *(("2011-12", 1, b, 999999) for b in ("03", "04", "05")),
    *(("2011-12", 2, b, 9999999) for b in ("03", "04", "05")),
    *(("2014-15", 1, b, 99999999) for b in ("03", "04")),
])
def test_money_is_exact_and_independent_of_quantity(reshape, wave, visit, block, missing):
    df = _wide(wave, visit, block, [(1, 2, x) for x in (missing - 1, missing, missing + 1)])
    out = reshape(df).sort_index(level="i")
    assert out.Quantity.tolist() == [1, 1, 1]
    assert out.Expenditure.isna().tolist() == [False, True, False]
    assert out.Expenditure.dropna().tolist() == [missing - 1, missing + 1]


@pytest.mark.parametrize("block", ["03", "04", "05"])
def test_quantity_is_exact_and_keeps_the_bill(reshape, block):
    controls = [(999, 9, 90), (999, 99, 91), (9998, 2, 92), (9999, 2, 93),
                (10000, 2, 94), (99999, 10, 95), (99999, 99, 9999999)]
    out = reshape(_wide("2011-12", 2, block, controls)).sort_index(level="i")
    assert out.Expenditure.tolist() == [90, 91, 92, 93, 94, 95]
    # GH #2161 (maintainer ruling 2026-12-21) decodes the P2 purchase count
    # ms13q03a = 999 whatever its unit; the received and produced counts keep
    # GH #1997's rule (999 is missing only beside unit 99).  P1 has no 999
    # decision: its one purchase count of 999 (999 g, in a continuum of gram
    # readings) is served under item 10 of the same rulings (2026-12-22).
    known_999 = block == "03"
    assert out.Quantity.isna().tolist() == [known_999, True, False, True, False, True]
    assert out.Quantity.dropna().tolist() == [999, 9998, 10000][known_999:]
    out = reshape(_wide("2011-12", 1, block, [(999, 99, 100), (9999, 2, 101)]))
    assert out.Quantity.dropna().tolist() == [999]
    assert out.Expenditure.sum() == 201


@pytest.mark.parametrize("dtype", ["Int64", "Float64", "float64"])
@pytest.mark.parametrize("block", ["03", "04", "05"])
def test_masking_999_requires_explicit_code_99(reshape, dtype, block):
    df = _wide("2011-12", 2, block,
               [(999, None, 90), (999, 99, 91), (999, 9, 92), (99999, None, 93)])
    df["U" + block] = pd.array(df["U" + block], dtype=dtype)
    out = reshape(df).sort_index(level="i")
    assert out.Expenditure.tolist() == [90, 91, 92, 93]
    if block == "03":   # GH #2161: the P2 purchase count 999 is missing in any unit
        assert out.Quantity.isna().all()
    else:
        assert out.Quantity.isna().tolist() == [False, True, False, True]
        assert out.Quantity.dropna().tolist() == [999, 999]
    assert out.index.get_level_values("u")[0] == "Unknown"


@pytest.mark.parametrize("dtype", ["Int64", "Float64", "float64"])
def test_positive_amount_needs_an_explicit_consumption_yes(reshape, dtype):
    df = _wide("2011-12", 2, "03", [(1, 9, 10), (1, 9, 20)])
    df["Consumed"] = pd.array([1, None], dtype=dtype)
    with pytest.raises(Exception, match="positive food report without consumption Yes") as error:
        reshape(df)
    assert error.type.__name__ == "EcvmaFoodError"


def test_no_cross_wave_or_cross_field_nines_heuristic(reshape):
    for visit, block in [(1, "03"), (2, "05")]:
        row = reshape(_wide("2014-15", visit, block, [(9999, 2, 9999999)]))
        assert row.Quantity.item() == 9999 and row.Expenditure.item() == 9999999
    row = reshape(_wide("2014-15", 1, "05", [(9999, 2, 150)]))
    assert row.Quantity.isna().all() and row.Expenditure.item() == 150


def test_same_amounts_on_unrelated_lines_are_reported_and_retained(reshape):
    for t, b, amount in [("2011-12", "03", 999995), ("2014-15", "04", 12000000)]:
        with pytest.warns(UserWarning, match=f"XOF {amount}"):
            row = reshape(_wide(t, 1, b, [(2, 2, amount)]))
        assert row.Expenditure.item() == amount


@pytest.mark.parametrize("wave,block,item,count,unit,reported,key", [
    ("2011-12", "03", 704, 2, 13, 999995, "flour-payment-missing"),
    ("2014-15", "04", 731, 1, 2, 12000000, "beans-own-value"),
])
def test_only_the_reviewed_food_amount_is_inferred(reshape, wave, block, item,
                                                   count, unit, reported, key):
    def grid(visit, source):
        return _wide(wave, visit, source, [(count, unit, reported)]).assign(Product=item)

    exact = grid(1, block)
    corrected = reshape(exact)
    assert corrected.Quantity.item() == count
    assert corrected.Derivation.item() == "Niger::food_acquired::" + key
    classification = PURCHASE_GAP_DONOR_CLASSES[corrected.Derivation.item()]
    if block == "03":
        assert classification == "withheld"
        assert corrected.index.get_level_values("s").item() == "purchased"
        assert corrected.Expenditure.isna().all()
    else:
        assert classification == "own-evidence"
        assert corrected.index.get_level_values("s").item() == "produced"
        assert corrected.Expenditure.item() == 600
    for column in ["Product", "Q" + block, "U" + block, "V" + block]:
        changed = exact.copy()
        changed[column] += 1
        row = reshape(changed)
        assert row.Derivation.isna().all()
        assert row.Expenditure.item() == changed["V" + block].item()
    for other in [grid(2, block), grid(1, "05")]:
        row = reshape(other)
        assert row.Derivation.isna().all()
        assert row.Expenditure.item() == reported
    repeated = pd.concat([exact, exact.rename(index={"0": "1"}, level="i")])
    with pytest.raises(Exception, match="ambiguous first-passage value"):
        reshape(repeated)


def test_nominal_sack_sensitivity(reshape):
    with pytest.warns(UserWarning, match="nominal"):
        out = reshape(_wide("2011-12", 1, "03", [(2, 5, 400), (1, 6, 600)]))
    assert out.Quantity.sum() == 3 and out.Expenditure.sum() == 1000
    assert set(out.index.get_level_values("u")) == {"Sac de 50 kg", "Sac de 100 kg"}
    assert (food_kg_factors(out).kg_per_unit * out.Quantity).sum() == 200


CUBE = "Cube alimentaire (Maggi, Jumbo, )"


def test_only_inferred_cube_weight_is_withheld():
    guard = ll.Country("Niger")._no_kg_factor_cells()
    assert guard == ((CUBE, "Unité"), (CUBE, "Sachet"))
    rows = [("2011-12", str(i), j, u, 1., price)
            for i in range(20) for j in (CUBE, "Mil")
            for u, price in (("Kg", 100.), ("Unité", 25.), ("Sachet", 50.),
                             ("Gramme", .10))]
    food = pd.DataFrame(rows, columns=["t", "i", "j", "u", "Quantity", "Expenditure"])
    count = food.j.eq(CUBE) & food.u.isin(["Unité", "Sachet"])
    measured = count & food.i.eq("0")
    food.loc[measured, "Quantity_kg"] = [.01, .08]  # synthetic direct measurements
    food = food.set_index(["t", "i", "j", "u"])
    base = food_kg_factors(food)
    guarded = food_kg_factors(food, no_kg=guard)
    target = (count & ~measured).to_numpy()
    assert base.kg_per_unit[target].notna().all()
    assert guarded.kg_per_unit[target].isna().all()
    assert guarded.KgFactorSource[target].eq("none").all()
    assert guarded.kg_per_unit[measured.to_numpy()].tolist() == [.01, .08]
    assert guarded.KgFactorSource[measured.to_numpy()].eq("survey_kg").all()
    pd.testing.assert_series_equal(guarded.kg_per_unit[~target], base.kg_per_unit[~target])
    pd.testing.assert_series_equal(guarded.KgFactorSource[~target], base.KgFactorSource[~target])
    # A missing weight leaves the native count and unit value available.
    native = food_prices_from_acquired(food, units="unitvalue", no_kg=guard)
    assert len(native) == len(food)
    pd.testing.assert_frame_equal(native, food_prices_from_acquired(food, units="unitvalue"))
    with pytest.warns(UnpriceableRowsWarning):
        prices = food_prices_from_acquired(food, units="kgvalue", no_kg=guard)
    assert set(prices.index) == set(food.index[~target])
    retained = food_quantities_from_acquired(food, units="kgs", no_kg=guard)
    carried = retained[retained.index.get_level_values("u") != "kg"]
    assert set(carried.index) == set(food.index[target])
    assert carried.Quantity.eq(1).all()


@pytest.mark.parametrize("column,bad", [("Consumed", 2), ("Product", 999),
                                        ("visit", 0), ("U03", 35)])
def test_refuse_undecodable_positive_lines(reshape, column, bad):
    df = _wide("2014-15", 1, "03", [(1, 2, 80)])
    df[column] = bad
    with pytest.raises(Exception, match="Niger/2014-15") as error:
        reshape(df)
    assert error.type.__name__ == "EcvmaFoodError"


@pytest.mark.requires_s3
def test_passage_and_value_reconciliation():
    country = ll.Country("Niger")
    lines = country.food_acquired().reset_index()
    assert lines.groupby("t").size().to_dict() == {
        "2011-12": 174111, "2014-15": 144396, "2018-19": 108333, "2021-22": 131545}
    assert lines[lines.t.isin(LATE)].visit.eq(1).all()
    for label, count in (("Tiya (1/2, en cup)", 2362), ("Tiya (1/4, en cup)", 501)):
        selected = lines.loc[lines.u.eq(label)]
        assert len(selected) == count
        assert selected.t.eq("2014-15").all()
    e = lines[lines.t.isin(EARLY)]
    assert e.Derivation.notna().sum() == 2
    assert e.Quantity_kg.isna().all()
    cubes = lines[lines.j.eq(CUBE) & lines.u.eq("Unité")]
    assert cubes.groupby("t").size().to_dict() == {"2011-12": 5275, "2014-15": 5898}
    assert cubes.groupby("t").Quantity.sum().to_dict() == {"2011-12": 75151, "2014-15": 82407}
    assert cubes.groupby("t").Expenditure.sum().tolist() == [1615615, 1909175]
    sachets = lines[lines.j.eq(CUBE) & lines.u.eq("Sachet")]
    assert sachets.groupby("t").size().to_dict() == {"2011-12": 253, "2014-15": 278}
    assert sachets.groupby("t").Quantity.sum().tolist() == [1391, 1301]
    assert sachets.groupby("t").Expenditure.sum().tolist() == [130465, 140540]
    assert e.groupby(["t", "visit", "s"]).Expenditure.sum().to_dict() == {
        ("2011-12", 1, "purchased"): 70426630 - 999995, ("2011-12", 1, "produced"): 7597655,
        ("2011-12", 1, "inkind"): 3051515, ("2011-12", 2, "purchased"): 63493740,
        ("2011-12", 2, "produced"): 11705655, ("2011-12", 2, "inkind"): 3959890,
        ("2014-15", 1, "purchased"): 56411875, ("2014-15", 1, "produced"): 28073775 - 12000000 + 600,
        ("2014-15", 1, "inkind"): 2916610, ("2014-15", 2, "purchased"): 59161885,
        ("2014-15", 2, "produced"): 7252675, ("2014-15", 2, "inkind"): 1174135}
    p = e[e.s.eq("purchased") & e.Expenditure.gt(0)]
    assert p.groupby(["t", "visit"]).size().tolist() == [73652, 80870, 64245, 66073]
    assert p.groupby("t").i.nunique().tolist() == [3966, 3613]
    # prepared foods + unknown counts + the P2 purchase count of 999 in a known
    # unit that GH #2161 decodes (the P1 one, 999 g, is served: item 10)
    assert p.Quantity.isna().sum() == 12838 + 149 + 1
    assert p.groupby(["t", "i"]).visit.nunique().eq(1).groupby(level="t").sum().tolist() == [10, 486]
    # #2025 and #2026. Check the source and item separately from the total.
    for wave, item, source, field, original, count, unit, key in [
        ("2011-12", "Farine de blé local ou importé", "purchased",
         "ms13q03c", 999995, 2, "Tas", "flour-payment-missing"),
        ("2014-15", "Niébé/Haricots secs", "produced",
         "MS12Q04C", 12000000, 1, "Tiya", "beans-own-value"),
    ]:
        rule = "Niger::food_acquired::" + key
        hit = e[e.t.eq(wave) & e.visit.eq(1) & e.j.eq(item)
                & e.s.eq(source) & e.Derivation.eq(rule)]
        assert len(hit) == 1
        assert hit.Quantity.item() == count and hit.u.item() == unit
        if wave == "2011-12":
            assert hit.Expenditure.isna().all()
        else:
            assert hit.Expenditure.item() == 600
        raw = country.derivation_inputs(rule)
        assert len(raw) == 1
        assert raw.loc[(wave, hit.i.item(), 1), field] == original
    sacks = e[e.t.eq("2011-12") & e.u.isin(["Sac de 50 kg", "Sac de 100 kg"])]
    assert len(sacks) == 286
    assert (sacks.Quantity * sacks.u.map({"Sac de 50 kg": 50, "Sac de 100 kg": 100})).sum() == 191800
    pay = country.food_expenditures(waves=list(EARLY))
    assert pay.groupby(level="t").Expenditure.sum().tolist() == [133920370 - 999995, 115573760]
    total = country.food_expenditures(waves=list(EARLY), basis="total")
    assert total.groupby(level="t").Expenditure.sum().tolist() == [
        160235085 - 999995, 154990955 - 12000000 + 600,
    ]
    week = country.food_expenditures(waves=list(EARLY), period="week")
    pd.testing.assert_series_equal(week.Expenditure, pay.Expenditure / 2)
