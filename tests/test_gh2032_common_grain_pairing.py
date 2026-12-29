"""GH #2032: Feature's common-grain sum records which keys paired a quantity
with an amount that no single row of the group recorded (report only)."""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import feature as F

KEYS = ["t", "v", "i", "j", "u", "s"]
ROWS = [  # the issue's synthetic example: A never pairs, B pairs twice, C once
    ("A", 1, 2., np.nan), ("A", 2, np.nan, 2000.),
    ("B", 1, 1., 100.), ("B", 2, 1., 100.),
    ("C", 1, 1., 100.), ("C", 2, np.nan, 900.),
    ("D", 1, 1., 100.),                   # one visit: nothing summed
]


def _native(rows=ROWS, wave="2011-12"):
    raw = pd.DataFrame(rows, columns=["i", "visit", "Quantity", "Expenditure"])
    return raw.assign(t=wave, v="1", j="Mil", u="Kg", s="purchased").set_index(
        KEYS + ["visit"])


def _common(frame):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return F._harmonize_country_frame(frame, KEYS, "Niger", "food_acquired")


def test_the_issue_example_is_recorded_and_totals_are_unchanged():
    native = _native()
    common = _common(native)
    rec = common.attrs[F.PAIRING_ATTR]
    assert rec["groups_summed"] == 3
    assert rec["quantity_with_amount_only"] == 1          # A
    assert rec["pair_with_partial"] == 1                  # C
    assert rec["keys"] == [["2011-12", "1", "A", "Mil", "Kg", "purchased"]]
    assert rec["keys_truncated"] is False
    assert rec["by_wave"] == {"2011-12": {"quantity_with_amount_only": 1,
                                          "pair_with_partial": 1}}
    assert common.Quantity.sum() == native.Quantity.sum()
    assert common.Expenditure.sum() == native.Expenditure.sum()
    assert common.xs("A", level="i").Expenditure.item() == 2000.
    assert len(common) == 4


@pytest.mark.parametrize("rows,disjoint,partial", [
    ([("B", 1, 1., 100.), ("B", 2, 1., 100.)], 0, 0),            # fully paired visits
    ([("A", 1, 2., np.nan), ("A", 2, np.nan, 2000.)], 1, 0),     # disjoint partial pair
    ([("C", 1, 1., 100.), ("C", 2, np.nan, 900.)], 0, 1),        # pair + amount only
])
def test_each_shape(rows, disjoint, partial):
    rec = _common(_native(rows)).attrs[F.PAIRING_ATTR]
    assert (rec["quantity_with_amount_only"], rec["pair_with_partial"]) == (disjoint, partial)


def test_a_single_visit_frame_is_not_collapsed_and_carries_nothing():
    common = _common(_native([("B", 1, 1., 100.), ("C", 1, 1., 100.)]))
    assert F.PAIRING_ATTR not in common.attrs


def test_the_key_list_is_capped():
    rows = [(f"h{k}", v, q, e) for k in range(F._PAIRING_KEY_CAP + 5)
            for v, q, e in ((1, 1., np.nan), (2, np.nan, 5.))]
    rec = _common(_native(rows)).attrs[F.PAIRING_ATTR]
    assert rec["quantity_with_amount_only"] == F._PAIRING_KEY_CAP + 5
    assert len(rec["keys"]) == F._PAIRING_KEY_CAP and rec["keys_truncated"] is True


class _MultiVisit:
    def __init__(self, name):
        self.name = name

    def food_acquired(self, currency=None, **kwargs):
        df = _native(wave="2018" if self.name == "Togo" else "2011-12")
        if self.name == "Togo":                       # single visit: nothing summed
            df = df.xs(1, level="visit", drop_level=False)
        if currency == "index":                       # as the Country method does
            df = df.assign(currency="XOF").set_index("currency", append=True)
        return df


def test_feature_carries_the_record_for_kept_countries(monkeypatch):
    import lsms_library as ll
    monkeypatch.setattr(ll, "Country", lambda name, **kw: _MultiVisit(name))
    f = F.Feature("food_acquired")
    object.__setattr__(f, "_countries", ["Niger", "Togo"])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = f()
    rec = out.attrs[F.PAIRING_ATTR]
    assert set(rec) == {"Niger"}
    assert rec["Niger"]["quantity_with_amount_only"] == 1
    assert rec["Niger"]["pair_with_partial"] == 1
