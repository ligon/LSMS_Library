"""GH #1994. A diagnostic, separate from the GH #1707 no-round guard.

Run this file with Python from an authorized checkout for aggregate JSON.
The exercise leaves both case-sensitive source columns untouched.
"""
import importlib.util
import json

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.ehcvm import derive_ehcvm_purchase_value
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml


def _folder():
    return countries_root() / "Mali" / "2018-19"


def _mapper():
    spec = importlib.util.spec_from_file_location(
        "_gh1994_mali", _folder() / "_" / "mapping.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _matches(quantity, size):
    # Compare the original double to two targets. Rounding the answer
    # itself would count other nearby doubles as exact matches.
    target = 1.4 * size.astype("float64")
    value = quantity.astype("float64")
    return value.eq(target), value.eq(target.astype("float32").astype("float64"))


def test_exact_reference_precision_and_neighbors():
    direct = 1.4 * 3
    single = float(np.float32(direct))
    values = pd.Series([direct, single, 7., np.nextafter(single, np.inf), np.nan])
    double, rounded = _matches(values, pd.Series([3, 3, 5, 3, 3]))
    assert double.tolist() == [True, False, True, False, False]
    assert rounded.tolist() == [False, True, True, False, False]
    assert (double | rounded).sum() == 3


def test_case_sensitive_quantity_binding_and_no_round_selection(monkeypatch):
    info = load_yaml(_folder() / "_" / "data_info.yml")["food_acquired"]
    assert info["myvars"]["Quantity"] == "s07bq03a"
    mapper = _mapper()
    raw = pd.DataFrame({
        "vague": [np.nan, 1., 2.], "s07bq01": 1, "s07bq03b": 100,
        "s07bq03c": 0, "s07bq04": np.nan, "s07bq05": np.nan,
        "s07bq07a": np.nan, "s07bq08": np.nan,
        "s07bq03a": [7., float(np.float32(1.4 * 3)), 1.4 * 3],
        "s07Bq03a": [np.nan, 2., np.nan],
    })
    assert mapper.rice_ration_rows(raw).tolist() == [True, False, False]
    monkeypatch.setattr(mapper, "_rice_ration_raw", lambda: raw)
    wide = pd.DataFrame({"Quantity": raw.s07bq03a, "j": "Rice"}).set_index("j")
    marked = mapper._withhold_rice_ration_block(wide)
    assert marked.index.get_level_values("j").tolist() == [mapper._WITHHELD_J, "Rice", "Rice"]
    alternative = raw.s07Bq03a.fillna(raw.s07bq03a)
    with pytest.raises(mapper.RiceRationBlockError):
        mapper._withhold_rice_ration_block(wide.assign(Quantity=alternative.to_numpy()))


def rice_diagnostic():
    """Compare the fields in place and price the alternative only in memory."""
    mapper = _mapper()
    raw = mapper._rice_ration_raw()
    labels = get_dataframe(_folder() / "Data" / "s07b_me_mli2018.dta")
    keys = ["grappe", "menage"]
    welfare = get_dataframe(_folder() / "Data" / "ehcvm_welfare_mli2018.dta",
                            convert_categoricals=False)[keys + ["hhsize"]]
    block = mapper.rice_ration_rows(raw)
    lower, upper = raw.s07bq03a, raw.s07Bq03a
    assert upper.notna().equals(raw.vague.eq(1))
    assert lower.notna().all() and len(raw) == len(labels)

    def purchases(total):
        net = (total - raw.s07bq04.fillna(0) - raw.s07bq05.fillna(0)).clip(lower=0)
        amount = derive_ehcvm_purchase_value(
            net, labels.s07bq03b, labels.s07bq03c, raw.s07bq07a,
            labels.s07bq07b, labels.s07bq07c, raw.s07bq08)
        return pd.Series(amount, index=raw.index).where(~block & net.gt(0))

    configured = purchases(lower)
    alternative = purchases(upper.fillna(lower))
    cell = (raw.s07bq01.eq(1) & raw.s07bq03b.eq(100) & raw.s07bq03c.eq(0))
    selected = raw.loc[cell & ~block].assign(
        configured=configured, alternative=alternative)
    rice = selected.merge(welfare, on=keys, how="left", validate="one_to_one")
    assert rice.hhsize.notna().all()
    direct, single = _matches(rice.s07bq03a, rice.hhsize)
    other_direct, other_single = _matches(rice.s07Bq03a, rice.hhsize)
    matched = direct | single
    overlap = rice.s07Bq03a.notna()
    differing = matched & overlap & rice.s07bq03a.ne(rice.s07Bq03a)
    return {
        "withheld": int(block.sum()),
        "all_foods": {
            "overlap": int(upper.notna().sum()),
            "different": int((upper.notna() & upper.ne(lower)).sum()),
            "different_amount": int(configured.fillna(0).ne(alternative.fillna(0)).sum()),
            "configured_XOF": float(configured.sum()),
            "sensitivity_XOF": float(alternative.sum()),
        },
        "rice_kg_with_round": {
            "rows": len(rice), "exact_double": int(direct.sum()),
            "exact_single": int(single.sum()), "either": int(matched.sum()),
            "priced_matches": int(rice.configured[matched].gt(0).sum()),
            "matched_XOF": float(rice.configured[matched].sum()),
            "total_XOF": float(rice.configured.sum()),
            "round_1_rows": int(overlap.sum()),
            "round_1_configured": int((matched & overlap).sum()),
            "round_1_alternative": int((other_direct | other_single).sum()),
            "differing_matches": int(differing.sum()),
            "configured_larger": int((differing & rice.s07bq03a.gt(rice.s07Bq03a)).sum()),
            "differing_priced": int(rice.configured[differing].gt(0).sum()),
            "differing_configured_XOF": float(rice.configured[differing].sum()),
            "differing_sensitivity_XOF": float(rice.alternative[differing].sum()),
        },
    }


@pytest.mark.requires_s3
def test_rice_precision_in_held_file():
    stats = rice_diagnostic()
    assert stats["withheld"] == 3357
    assert stats["rice_kg_with_round"] == {
        "rows": 2617, "exact_double": 284, "exact_single": 1063, "either": 1063,
        "priced_matches": 609, "matched_XOF": pytest.approx(2569529.80, abs=.01),
        "total_XOF": pytest.approx(5183535.41, abs=.01),
        "round_1_rows": 1104, "round_1_configured": 392, "round_1_alternative": 33,
        "differing_matches": 359, "configured_larger": 351,
        "differing_priced": 222,
        "differing_configured_XOF": pytest.approx(1037552.72, abs=.01),
        "differing_sensitivity_XOF": pytest.approx(350232.50, abs=.01),
    }
    food = stats["all_foods"]
    assert (food["overlap"], food["different"], food["different_amount"]) == (69701, 1730, 879)
    assert food["sensitivity_XOF"] == pytest.approx(92395245.93, abs=.01)
    served = ll.Feature("food_expenditures")(["Mali"], waves=["2018-19"])
    assert served.Expenditure.sum() == pytest.approx(food["configured_XOF"], abs=.01)


if __name__ == "__main__":
    print(json.dumps(rice_diagnostic(), indent=2, allow_nan=False))
