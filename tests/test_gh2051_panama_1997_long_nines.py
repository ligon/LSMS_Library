"""Panama ENV-97 (#2051). Screen reader values and check the existing food rule.

The typed Stata inventory belongs to #709/#1983. A reader null alone does
not identify the source storage type or the reason for a missing answer.
Keep comparisons in memory and report only aggregate results.
"""
from collections import Counter
import hashlib
import json
import runpy
import sys

import numpy as np
import pandas as pd
import pytest

from bench.sentinel_audit import signals
from bench.sentinel_audit.census import _script_sites
from lsms_library import Country, local_tools as lt
from lsms_library.paths import countries_root


FOOD = "Data/GAST-A.DTA"
AMOUNTS = ("ga106a", "ga106c", "ga110a")
FLAGS = ("ga111a", "ga111b", "ga111c", "ga111d")
# SHA-256 of the sorted file,checksum CSV from WaveSources.files().
MANIFEST = "8e743214e3eed05b88f65eac40bbe6c107dfc96250d65f12af00745046cb9003"


def _long_nines(column):
    """Use every signal, even when a different signal wins the review category."""
    return {
        key: n for key, n in signals.profile(column)["signals"].items()
        if key.startswith("code:") and "9999" in key.replace(".", "")
    }


def _positions(column, counts):
    """Resolve the profiler's tokens in reader precision, including numeric text."""
    codes = signals._screen(column.dtype == np.dtype("float32"))
    values = column if column.dtype.kind in "iuf" else column.map(signals._as_number)
    return values.isin([v for v, token in codes.items() if "code:" + token in counts])


def test_screen_separates_reader_nulls_text_and_subthreshold_matches():
    single = float(np.float32(9999.9))
    amounts = pd.Series([np.nan, -9999, 99.99, 9999.5, 9999.9, single,
                         np.nextafter(9999.9, np.inf), 0, np.inf])
    counts = _long_nines(amounts)
    assert counts == {"code:-9999": 1, "code:99.99": 1, "code:9999.9": 1,
                      "code:float32:9999.9": 1}
    hits = _positions(amounts, counts)
    assert amounts[hits & amounts.lt(9999)].tolist() == [-9999, 99.99]
    assert amounts[hits & amounts.ge(9999)].tolist() == [9999.9, single]
    singles = pd.Series([9999.9, np.nextafter(np.float32(single), np.float32(0))],
                        dtype="float32")
    assert _positions(singles, _long_nines(singles)).tolist() == [True, False]
    text = pd.Series(["invented-form", "999999999999", "9_999", "NaN", None])
    assert _long_nines(text) == {"code:999999999999": 1}
    assert _positions(text, _long_nines(text)).tolist() == [False, True, False, False, False]


def test_food_script_keeps_paired_amounts_and_distinguishes_value_units(monkeypatch):
    """Exercise the actual selection, cutoff and both unit masks without survey data."""
    raw = pd.DataFrame([
        # form, purchased quantity/unit/payment, obtained quantity/unit
        ("fiction-both", 9999.9, 13, 9999.99, 9999.9, 13),
        ("fiction-paid", 9999.9, 13, 6, 4, 77),
        ("fiction-qty", 3, 13, 9999.99, 9999.5, 13),
        ("fiction-drop", 3, 77, 9999.99, 0, 13),
        ("fiction-money", 3, 77, 8, 0, 13),
        ("fiction-built", 9999.9, np.nan, 7, 0, 13),
        ("fiction-low", 99.99, 13, 999.99, 0, 13),
        ("fiction-edge", 9999, 13, 9999, 9999, 13),
        ("fiction-multi", np.nan, 13, np.nan, 5, 13),
    ], columns=["form", "ga106a", "ga106b", "ga106c", "ga110a", "ga110b"])
    raw["ga100"] = 20  # Published item code for rice.
    raw[list(FLAGS)] = [1, 2, 2, 2]
    raw.loc[raw.form.eq("fiction-multi"), list(FLAGS)] = [1, 2, 1, 1]

    def read(path, *, convert_categoricals):
        assert path == "../" + FOOD and convert_categoricals is False
        return raw.copy()

    folder = countries_root() / "Panama/1997/_"
    monkeypatch.chdir(folder)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(lt, "get_dataframe", read)
    script = runpy.run_path(str(folder / "food_acquired.py"))
    assert set(script["cols"]) == set(raw.columns)
    food = script["out"].reset_index()
    obtained = food.loc[food.s.ne("purchased")].set_index("s")
    assert obtained.i.eq("fiction-multi").all() and obtained.index.is_unique
    assert obtained.Quantity.to_dict() == {"produced": 5, "other": 10}
    served = food.loc[food.s.eq("purchased")].set_index("i")
    order = ["fiction-paid", "fiction-qty", "fiction-money", "fiction-built", "fiction-low"]
    assert served.index.is_unique and set(served.index) == set(order)
    assert served.loc["fiction-money", "u"] == "value"
    assert served.loc["fiction-built", "u"] == "Value"
    np.testing.assert_allclose(served.loc[order, ["Quantity", "Expenditure", "Price"]], [
        [np.nan, 6, np.nan], [3, np.nan, np.nan], [np.nan, 8, np.nan],
        [7, 7, 1], [99.99, 999.99, 999.99 / 99.99],
    ])


def _bindings(wave):
    """Review declarations and literal script reads. Dynamic paths need manual review."""
    uses = wave.sources.uses()
    sample = uses[uses.feature.eq("sample") & uses.feature_wave.eq("1997")]
    assert {
        ("Data/INFORM.DTA", "form"), ("Data/INFORM.DTA", "upm"),
        ("Data/E97BASE2.DTA", "form"), ("Data/E97BASE2.DTA", "upm"),
        ("Data/E97BASE2.DTA", "factor2"),
    } <= set(zip(sample.file, sample.variable))
    # A whole-file declaration with no variable list also needs review.
    other = {(file, name.casefold() if isinstance(name, str) else None)
             for file, name in zip(uses.file, uses.variable)}
    root = countries_root()
    food = set()
    for script in (root / "Panama").glob("**/_/*.py"):
        sites, names = _script_sites(script, root)
        for site in sites:
            if not site["file"].startswith("Panama/1997/Data/"):
                continue
            file = site["file"].removeprefix("Panama/1997/")
            if script == wave.file_path / "_/food_acquired.py" and file == FOOD:
                assert site["convert"] == ["codes"]
                food.update(names)
            else:
                other.update((file, name) for name in names)
    return food, other


def _check_reads(path, native, masks):
    """Compare only candidate positions and existing nulls in the affected fields."""
    labels = lt.get_dataframe(path, categories_only=True)
    if not isinstance(labels, dict):
        pytest.fail("Expected value-label metadata")
    for name, hit in masks.items():
        if labels.get(name) and native[name][hit].isin(labels[name]).any():
            pytest.fail("Review a value label on a matched code")
    for categorical, decode in [(False, True), (True, False), (True, True)]:
        view = lt.get_dataframe(path, convert_categoricals=categorical, missing_codes=decode)
        if not native.index.equals(view.index):
            pytest.fail("Reader indexes differ")
        for name, hit in masks.items():
            before, after = native[name], view[name]
            same = after[hit].eq(before[hit]).fillna(False)
            if not after[before.isna()].isna().all() or not same.all():
                pytest.fail("Candidate values or existing reader nulls changed")


@pytest.fixture(scope="module")
def env97():
    """Scope the observations in both held tests to the reviewed Stata inputs."""
    wave = Country("Panama")["1997"]
    files = wave.sources.files()
    files = files[files.file.str.lower().str.endswith(".dta")].sort_values("file")
    manifest = files[["file", "checksum"]].to_csv(index=False, lineterminator="\n")
    assert hashlib.sha256(manifest.encode()).hexdigest() == MANIFEST, "Review ENV-97 inputs"
    return wave, files.file


@pytest.mark.requires_s3
def test_held_inventory_including_fields_with_reader_nulls(env97):
    wave, files = env97
    food, other = _bindings(wave)
    totals = Counter()
    for file in files:
        path = wave.file_path / file
        native = lt.get_dataframe(path, convert_categoricals=False, missing_codes=False)
        if not native.columns.is_unique:
            pytest.fail("Ambiguous input columns")
        if file == FOOD:
            # The literal names intersect the actual input schema at precisely
            # the columns exercised by the synthetic script test.
            selected = food.intersection(native.columns)
            assert selected == {"form", "ga100", "ga106b", "ga110b", *AMOUNTS, *FLAGS}
        totals.update(files=1, fields=len(native.columns))
        masks = {}
        with_nulls = False
        for name, column in native.items():
            if column.dtype == np.dtype("float64"):
                totals["legacy_literal"] += int(column.eq(float(2**333)).sum())
            counts = _long_nines(column)
            if not counts:
                continue
            n = sum(counts.values())
            masks[name] = _positions(column, counts)
            if int(masks[name].sum()) != n:
                pytest.fail("Candidate positions disagree with the profiler")
            totals.update(hit_fields=1, hits=n, codes=len(counts))
            if column.hasnans:
                with_nulls = True
                totals.update(null_fields=1, hits_in_null_fields=n)
            if file == "Data/PERSONA.DTA":
                if not column.hasnans or not all("." in key for key in counts):
                    pytest.fail("Review PERSONA matches and reader nulls")
                totals.update(persona_fields=1, persona_hits=n)
            if (file, name.casefold()) in other or (file, None) in other:
                pytest.fail("Review a match with another input binding")
            if file == FOOD and name in food:
                assert name in AMOUNTS
                if not column[masks[name]].ge(9999).all():
                    pytest.fail("A bound match falls outside the food cutoff")
                totals.update(bound_fields=1, bound_hits=n)
            elif file == FOOD:
                assert name in {"ga105", "ga109a"}
                totals[name] += n
        if masks:
            totals.update(hit_files=1, null_files=int(with_nulls))
            _check_reads(path, native, masks)

    assert totals == Counter(files=17, fields=2901, legacy_literal=0,
                             hit_files=12, hit_fields=336, hits=28_445, codes=340,
                             null_files=11, null_fields=331, hits_in_null_fields=28_398,
                             persona_fields=40, persona_hits=457,
                             bound_fields=3, bound_hits=14_474, ga105=8999, ga109a=1183)


def _assert_amounts(expected, actual):
    """Compare unique mapped keys, missingness and amounts without displaying rows."""
    if not expected.index.is_unique or not actual.index.is_unique:
        raise AssertionError("Ambiguous household/item keys")
    if len(expected) != len(actual) or not expected.index.isin(actual.index).all():
        raise AssertionError("Delivered household/item keys differ")
    aligned = actual.reindex(expected.index)
    if not np.allclose(expected.to_numpy(dtype=float, na_value=np.nan),
                       aligned.to_numpy(dtype=float, na_value=np.nan),
                       rtol=1e-12, atol=1e-12, equal_nan=True):
        raise AssertionError("Delivered amounts differ at matching keys")


def test_payment_comparison_detects_a_swap_with_the_same_total():
    payments = pd.Series([3., 7.], index=["fiction-amber", "fiction-violet"])
    _assert_amounts(payments, payments.iloc[::-1])
    with pytest.raises(AssertionError, match="amounts differ"):
        _assert_amounts(payments, payments.copy().set_axis(payments.index[::-1]))
    with pytest.raises(AssertionError, match="keys differ"):
        _assert_amounts(payments, payments.iloc[:0])


@pytest.mark.requires_s3
def test_held_food_pairs_by_household_and_mapped_item(env97):
    wave, _ = env97
    panama = wave.country
    raw = lt.get_dataframe(wave.file_path / FOOD, convert_categoricals=False, missing_codes=False)
    labels = panama.categorical_mapping["harmonize_food"]
    codes = pd.to_numeric(labels["1997"], errors="coerce")
    # The wave's item_map assigns the final label in file order for repeated codes.
    items = dict(zip(codes.dropna(), labels.loc[codes.notna(), "Preferred Label"]))
    raw.index = pd.MultiIndex.from_arrays([raw.form.map(lt.format_id), raw.ga100.map(items)],
                                          names=["i", "j"])
    if not raw.index.is_unique or any((level < 0).any() for level in raw.index.codes):
        pytest.fail("Unmapped or ambiguous native household/item keys")

    hits = {c: _positions(raw[c], _long_nines(raw[c])) for c in AMOUNTS}
    assert [int(hits[c].sum()) for c in AMOUNTS] == [5712, 7614, 1148]
    for c, hit in hits.items():
        # 9999.5 lies outside the screen but inside the existing rule.
        if not (raw[c].ge(9999) & ~hit).equals(raw[c].eq(9999.5)):
            pytest.fail("Review the non-screened amounts above the cutoff")

    quantity_hit, payment_hit = hits["ga106a"], hits["ga106c"]
    valor = raw.ga106b.eq(77)
    below = payment_hit & raw.ga106a.gt(0) & raw.ga106a.lt(9999)
    paired = {
        "both": int((quantity_hit & payment_hit).sum()),
        "payment": int((quantity_hit & raw.ga106c.gt(0) & raw.ga106c.lt(9999)).sum()),
        "quantity_unit_77": int((below & valor).sum()),
        "quantity_other": int((below & ~valor).sum()),
    }
    assert paired == {"both": 5634, "payment": 78,
                      "quantity_unit_77": 206, "quantity_other": 1774}

    food = panama.food_acquired(waves=["1997"]).reset_index().set_index(["i", "j"])
    purchases = food.loc[food.s.eq("purchased")]
    paid = raw.ga106c.where(raw.ga106c.lt(9999) & raw.ga106c.ne(0))
    quantity = raw.ga106a.where(raw.ga106a.lt(9999) & raw.ga106a.ne(0) & ~valor)
    units = json.loads((countries_root() / "Panama/_/units.json").read_text())["units"]
    no_unit = raw.ga106b.map({row["Unitcode"]: row["Translation"] for row in units}).isna()
    constructed = paid.notna() & quantity.isna() & no_unit
    quantity = quantity.mask(constructed, paid)
    expected = pd.DataFrame({"Expenditure": paid, "Quantity": quantity,
                             "Price": paid / quantity}).dropna(how="all")
    _assert_amounts(expected, purchases[expected.columns])
    for label, mask in [("value", valor & paid.notna()), ("Value", constructed)]:
        matches = purchases.u.eq(label).fillna(False)
        if not matches.equals(mask.reindex(purchases.index).astype(matches.dtype)):
            pytest.fail("Survey and constructed monetary units differ")
    expenditures = panama.food_expenditures(waves=["1997"]).reset_index().set_index(["i", "j"])
    _assert_amounts(paid.dropna(), expenditures.Expenditure)

    # The two flags mapped to 'other' can both contribute. Unflagged
    # amounts go to 'produced'.
    other = food.loc[~food.s.eq("purchased").fillna(False)]
    obtained = raw.ga110a.where(raw.ga110a.gt(0) & raw.ga110a.lt(9999) & raw.ga110b.ne(77))
    flags = raw[list(FLAGS)].eq(1)
    copies = {"produced": flags.ga111a | ~flags.any(axis=1),
              "inkind": flags.ga111b,
              "other": flags.ga111c.astype(int) + flags.ga111d.astype(int)}
    if not other.s.isin(copies).all() or other[["Expenditure", "Price"]].notna().any().any():
        pytest.fail("Unexpected obtained source, payment or price")
    for source, count in copies.items():
        expected = (obtained * count).where(count.gt(0)).dropna()
        _assert_amounts(expected, other.loc[other.s.eq(source), "Quantity"])
