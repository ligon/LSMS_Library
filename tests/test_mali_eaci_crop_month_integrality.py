"""Generated Mali EAC-I month cases on the stock crop finalizer."""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.countries.Mali._ import mali


WAVES = ("2014-15", "2017-18")
MONTH_COLUMNS = ["planting_month", "harvest_month"]
# Stable ordinal, decoded operand, expected validated month.
FINITE_CASES = {
    "abbreviated_unbound": ("Ao", None),
    "accented_february": (" FÉVRIER ", 2),
    "accentless_february": ("fevrier", 2),
    "accented_august": (" Août ", 8),
    "accentless_august": ("AOUT", 8),
    "accented_december": ("Décembre", 12),
    "accentless_december": ("decembre", 12),
    "blank": ("", None),
    "declared_missing": ("Manquant", None),
    "english_unknown": ("April", None),
    "fraction": (4.5, None),
    "fraction_text": ("12.9", None),
    "fraction_close": ("1.0000000000000001", None),
    "fraction_below_range": ("0.99999999999999999", None),
    "integer": (4, 4),
    "integer_decimal_text": ("4.0", 4),
    "integer_long_text": ("12.000000000000000000", 12),
    "integer_scientific_text": ("1.2e1", 12),
    "integer_unchanged_text_grammar": ("1_2", 12),
    "invalid_underscore_text": ("1__2", None),
    "missing_number": (np.nan, None),
    "not_known": ("NSP", None),
    "missing_code_98": (98, None),
    "missing_code_99": ("99.0", None),
    "out_of_range": (13, None),
    "typo_sentinel": ("Manqant", None),
}
NONFINITE_CASES = {
    "binary_negative_infinity": (float("-inf"), None),
    "binary_positive_infinity": (float("inf"), None),
    "decimal_overflow": ("1e309", None),
    "text_nan": ("NaN", None),
    "text_negative_infinity": ("-Inf", None),
    "text_positive_infinity": ("Infinity", None),
}


def _fixture(wave, cases):
    bare = {"t": wave, "plot_id": "1_1", "crop": "Mil", "u": "Kg",
            "Quantity": 21, "Quantity_sold": 2, "Unit_sold": "Kg",
            "KgFactor": 1, "KgFactor_sold": 1, "Value_sold": 20,
            "perennial": False, "intercropped": False}
    rows = [bare | {"i": label, "planting_month": value, "harvest_month": value}
            for label, (value, _) in cases.items()]
    rows.extend([
        bare | {"i": "duplicate", "planting_month": 4.5, "harvest_month": "12.9"},
        bare | {"i": "duplicate", "planting_month": "Août", "harvest_month": 9},
        bare | {"i": "tree_duration", "plot_id": "Farm-level", "crop": "Manguier",
                "perennial": True, "months_harvested": 3,
                "planting_month": pd.NA, "harvest_month": pd.NA},
    ])
    return pd.DataFrame(rows)


def _serve(wave, cases, producer=mali.crop_production_finalize):
    result = producer(_fixture(wave, cases))
    assert result.index.is_unique and len(result) == len(cases) + 2
    assert all(str(result[c].dtype) == "Int64" for c in MONTH_COLUMNS)
    return result


def _calendar(result):
    return {name: [None if pd.isna(v) else int(v) for v in row]
            for name, row in zip(result.index.get_level_values("i"),
                                 result[MONTH_COLUMNS].itertuples(index=False, name=None),
                                 strict=True)}


def _assert_controls(result):
    rows = result.reset_index().set_index("i")
    duplicate = rows.loc["duplicate"]
    assert duplicate["Quantity"] == 42 and duplicate["Quantity_sold"] == 4
    assert duplicate["Value_sold"] == 40 and duplicate["KgFactor_sold"] == 1
    tree = rows.loc["tree_duration"]
    assert tree["months_harvested"] == 3 and tree["Quantity"] == 21


@pytest.mark.parametrize("wave", WAVES)
def test_crop_months_require_integral_finite_codes(wave, monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("an already-decoded invented fixture reached source access")

    # The stock crop finalizer resolves packaged mappings from the wave script cwd.
    monkeypatch.chdir(Path(mali.__file__).resolve().parents[1] / wave / "_")
    monkeypatch.setattr(local_tools, "get_dataframe", refuse)
    monkeypatch.delenv("LSMS_GRAIN_STRICT", raising=False)
    cases = FINITE_CASES | NONFINITE_CASES
    result = _serve(wave, cases)
    expected = {name: [month, month] for name, (_, month) in cases.items()}
    assert _calendar(result) == expected | {"duplicate": [8, 9], "tree_duration": [None, None]}
    _assert_controls(result)
