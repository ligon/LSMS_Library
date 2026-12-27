"""Metrology price fits refuse Feature common-grain cross-visit sums (issue 2032)."""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import feature as F


KEYS = ["t", "v", "i", "j", "u", "s"]


def _native(rows, *, wave="2011-12"):
    raw = pd.DataFrame(rows, columns=["i", "visit", "Quantity", "Expenditure"])
    return raw.assign(t=wave, v="1", j="Mil", u="Kg", s="purchased").set_index(KEYS + ["visit"])


def _common(frame, *, country="Niger"):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return F._harmonize_country_frame(frame, KEYS, country, "food_acquired")


@pytest.mark.parametrize("shape, rows", [
    ("disjoint_partial_pairs", [("A", 1, 2.0, np.nan), ("A", 2, np.nan, 2000.0), ("B", 1, 1.0, 100.0)]),
    ("pair_plus_value_only", [("C", 1, 1.0, 100.0), ("C", 2, np.nan, 900.0), ("B", 1, 1.0, 100.0)]),
    ("fully_paired_repeated_visits", [("B", 1, 1.0, 100.0), ("B", 2, 1.0, 400.0)]),
])
def test_common_grain_collapsed_frames_are_refused_by_cd_and_hcd(shape, rows):
    collapsed = _common(_native(rows))
    with pytest.raises(ValueError, match="common-grain summed food_acquired"):
        ll.Metrology.capeau_dercon(collapsed, country="Niger", unit="kg")
    with pytest.raises(ValueError, match="common-grain summed food_acquired"):
        ll.Metrology.hierarchical_capeau_dercon(
            collapsed, country="Niger", unit="kg", penalties=[(1.0, None)]
        )


def test_safe_native_path_preserves_prices_counts_and_memberships_across_all_shapes():
    # Issue 2032 example: A has disjoint partial visits, B has two paired visits
    # at 100, C has one paired visit at 100 plus a value-only visit.
    rows = [
        ("A", 1, 2.0, np.nan), ("A", 2, np.nan, 2000.0),
        ("B", 1, 1.0, 100.0),  ("B", 2, 1.0, 100.0),
        ("C", 1, 1.0, 100.0),  ("C", 2, np.nan, 900.0),
    ]
    native = _native(rows)
    collapsed = _common(native)
    with pytest.raises(ValueError, match="groups_summed=3"):
        ll.Metrology.capeau_dercon(collapsed, country="Niger", unit="kg")

    fit = ll.Metrology.capeau_dercon(native, country="Niger", unit="kg")
    assert fit.manifest["options"]["observations"] == 3
    assert fit.prices()["price"].item() == pytest.approx(100.0)
    meas = fit.measurements("food_acquired", role="acquisition")
    eval_by_visit = {
        (idx[meas.index.names.index("i")], idx[meas.index.names.index("visit")]): status
        for idx, status in meas["evaluation"].items()
    }
    assert eval_by_visit == {
        ("A", 1): "unknown",
        ("A", 2): "unknown",
        ("B", 1): "in_fit",
        ("B", 2): "in_fit",
        ("C", 1): "in_fit",
        ("C", 2): "unknown",
    }

    # Repeated paired visits with distinct unit values (100 and 400): native CD
    # fits both observations (geometric mean 200), not the arithmetic sum (250).
    paired_two = _native([("B", 1, 1.0, 100.0), ("B", 2, 1.0, 400.0)])
    fit_two = ll.Metrology.capeau_dercon(paired_two, country="Niger", unit="kg")
    assert fit_two.manifest["options"]["observations"] == 2
    assert fit_two.prices()["price"].item() == pytest.approx(200.0)
    assert (fit_two.measurements("food_acquired", role="acquisition")["evaluation"] == "in_fit").all()


def test_single_visit_control_passes_both_native_and_feature_and_sliced_multi_country(monkeypatch):
    single_rows = [("B", 1, 1.0, 100.0), ("D", 1, 2.0, 200.0)]
    native_single = _native(single_rows, wave="2018")
    common_single = _common(native_single, country="Togo")

    fit_native = ll.Metrology.capeau_dercon(native_single, country="Togo", unit="kg")
    fit_common = ll.Metrology.capeau_dercon(common_single, country="Togo", unit="kg")
    assert fit_native.manifest["options"]["observations"] == fit_common.manifest["options"]["observations"] == 2
    assert fit_native.prices()["price"].item() == pytest.approx(100.0)
    assert fit_common.prices()["price"].item() == pytest.approx(100.0)
    assert (fit_common.measurements("food_acquired", role="acquisition")["evaluation"] == "in_fit").all()

    class _Provider:
        def __init__(self, name):
            self.name = name

        def food_acquired(self, currency=None, **kwargs):
            df = (native_single if self.name == "Togo"
                  else _native([("A", 1, 2.0, np.nan), ("A", 2, np.nan, 2000.0), ("B", 1, 1.0, 100.0)]))
            if currency == "index":
                df = df.assign(currency="XOF").set_index("currency", append=True)
            return df

    monkeypatch.setattr(ll, "Country", lambda name, **kw: _Provider(name))
    feat = F.Feature("food_acquired")
    object.__setattr__(feat, "_countries", ["Niger", "Togo"])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pooled = feat()

    with pytest.raises(ValueError, match="Niger"):
        ll.Metrology.capeau_dercon(pooled, unit="kg")

    # Slicing to the uncollapsed single-visit country succeeds even though pandas
    # preserves pooled.attrs['common_grain_pairing'] = {'Niger': ...}.
    togo_slice = pooled.loc[["Togo"]]
    fit_togo = ll.Metrology.capeau_dercon(togo_slice, unit="kg")
    assert fit_togo.manifest["options"]["observations"] == 2
    assert fit_togo.prices()["price"].item() == pytest.approx(100.0)

    # Single-label .loc['Togo'] drops the country index level; passing the
    # registered country name still succeeds.
    fit_togo_dropped = ll.Metrology.capeau_dercon(
        pooled.loc["Togo"], unit="kg", country="Togo"
    )
    assert fit_togo_dropped.prices()["price"].item() == pytest.approx(100.0)

    # Dropping the country index level via .loc['Niger'] and passing an
    # unrecognized country alias still refuses rather than bypassing the record.
    with pytest.raises(ValueError, match="Niger"):
        ll.Metrology.capeau_dercon(
            pooled.loc["Niger"], unit="kg", country="NER"
        )
