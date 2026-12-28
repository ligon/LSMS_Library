"""Parametrized cross-country collision, slice-invariance, and pooling opt-in suite.

Exercises every public table transform in ``lsms_library.transformations`` plus
``lsms_library.visualizations`` (``lorenz_curve``, ``population_pyramid``) on
two synthetic countries with deliberately colliding ``(t, v, i, plot_id)`` keys
and divergent local currency scales (``1000 XOF`` vs ``6 GHS``).

Charter: ``.coder/charter-global-household-ids.md`` (C1, C4, D4).
Ledger: ``.coder/ledger/ws27-country-preserving-transforms.md``.
"""
from __future__ import annotations

import inspect
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as T
from lsms_library import visualizations

WAVE = "2018-19"


# ---------------------------------------------------------------------------
# Synthetic two-country fixtures with colliding (t, v, i, plot_id) & 1000 vs 6
# currency scale
# ---------------------------------------------------------------------------

def _food(scale: float) -> pd.DataFrame:
    """12 households with colliding (t, v, i), divergent currency scale & container mass."""
    sac_kg = 25.0 if scale > 100 else 50.0
    rows = []
    for h in range(12):
        base = dict(t=WAVE, v="100", i=f"10000{h}")
        for j, p_kg in (("Rice", 1.0), ("Beans", 2.0)):
            for u, kg in (("Kg", 1.0), ("Sac", sac_kg)):
                qty = float(1 + (h % 3))
                rows.append(
                    dict(
                        base,
                        j=j,
                        u=u,
                        s="purchased",
                        Quantity=qty,
                        Expenditure=qty * kg * p_kg * scale * (1.0 + 0.01 * h),
                        Price=kg * p_kg * scale,
                        Days=float(1 + (h % 6)),
                    )
                )
                rows.append(
                    dict(
                        base,
                        j=j,
                        u=u,
                        s="produced",
                        Quantity=qty,
                        Expenditure=np.nan,
                        Price=np.nan,
                        Days=float(1 + (h % 4)),
                    )
                )
        # Purchase-gap row on first two households
        rows.append(
            dict(
                base,
                j="Rice",
                u="Kg",
                s="purchased",
                Quantity=2.0,
                Expenditure=np.nan if h < 2 else 2.0 * scale,
                Price=np.nan,
                Days=2.0,
            )
        )
    return pd.DataFrame(rows).set_index(["t", "v", "i", "j", "u", "s"])


def _crop(scale: float) -> pd.DataFrame:
    sac_kg = 20.0 if scale > 100 else 50.0
    rows = []
    for h in range(12):
        for p in ("p1", "p2"):
            for u, kg in (("Kg", 1.0), ("Sac", sac_kg)):
                qty = float(2 + (h % 3))
                val = qty * kg * scale
                rows.append(
                    dict(
                        t=WAVE,
                        v="100",
                        i=f"10000{h}",
                        plot_id=p,
                        j="Maize" if p == "p1" else "Beans",
                        u=u,
                        Quantity=qty,
                        Expenditure=val,
                        Quantity_sold=qty,
                        Unit_sold=u,
                        Value_sold=val,
                    )
                )
    return pd.DataFrame(rows).set_index(["t", "v", "i", "plot_id", "j", "u"])


def _plots(scale: float) -> pd.DataFrame:
    area_mult = 1.0 if scale > 100 else 3.5
    rows = [
        dict(t=WAVE, i=f"10000{h}", plot_id=p, Area=area_mult * (h + 1.0))
        for h in range(12)
        for p in ("p1", "p2")
    ]
    return pd.DataFrame(rows).set_index(["t", "i", "plot_id"])


def _inputs(scale: float) -> pd.DataFrame:
    sac_kg = 20.0 if scale > 100 else 50.0
    rows = [
        dict(
            t=WAVE,
            i=f"10000{h}",
            plot_id=p,
            input=inp,
            j="Maize",
            u=u,
            Quantity=float(1 + (h % 3)),
            Expenditure=float(1 + (h % 3)) * kg * scale,
        )
        for h in range(12)
        for p in ("p1", "p2")
        for inp in ("Urea", "Seed")
        for u, kg in (("Kg", 1.0), ("Sac", sac_kg))
    ]
    return pd.DataFrame(rows).set_index(["t", "i", "plot_id", "input", "j", "u"])


def _labor(scale: float) -> pd.DataFrame:
    mult = 1.0 if scale > 100 else 4.0
    rows = [
        dict(t=WAVE, i=f"10000{h}", plot_id="p1", source=src, PersonDays=mult * (h + 1.0))
        for h in range(6)
        for src in ("family", "hired")
    ]
    return pd.DataFrame(rows).set_index(["t", "i", "plot_id", "source"])


def _livestock(scale: float) -> pd.DataFrame:
    mult = 1.0 if scale > 100 else 3.0
    rows = [
        dict(
            t=WAVE,
            i=f"10000{h}",
            animal=animal,
            HeadCount=mult * (h + 1.0),
            HeadSold=mult,
            ValuePerAnimal=10.0 * scale,
        )
        for h in range(6)
        for animal in ("Cattle", "Sheep")
    ]
    return pd.DataFrame(rows).set_index(["t", "i", "animal"])


def _roster(scale: float) -> pd.DataFrame:
    """Country A has MonthsSpent filtering pid '3'; Country B has all-NaN MonthsSpent."""
    has_ms = scale > 100
    rows = []
    for h in range(6):
        for p in range(4):
            rows.append(
                dict(
                    t=WAVE,
                    v="100",
                    i=f"10000{h}",
                    pid=str(p),
                    Sex="FM"[p % 2],
                    Age=float(4 + 14 * p + (0 if has_ms else 2)),
                    MonthsSpent=(0.0 if p == 3 else 12.0) if has_ms else np.nan,
                )
            )
    return pd.DataFrame(rows).set_index(["t", "v", "i", "pid"])


def _coping(scale: float) -> pd.DataFrame:
    offset = 1 if scale > 100 else 3
    rows = [
        dict(t=WAVE, i=f"10000{h}", Strategy=s, Days=float((h + offset) % 7))
        for h in range(6)
        for s in T._RCSI_WFP_WEIGHTS
    ]
    return pd.DataFrame(rows).set_index(["t", "i", "Strategy"])


def _assets(scale: float) -> pd.DataFrame:
    col = "Quantity" if scale > 100 else "Value"
    k = 1 if scale > 100 else 3
    rows = [
        {
            "t": WAVE,
            "i": f"10000{h}",
            "j": item,
            col: float(((h * (idx + 2) * k + h * h * idx) % 7) > 2),
        }
        for h in range(14)
        for idx, item in enumerate(("Radio", "Bike", "Hoe", "TV", "Bed"))
    ]
    return pd.DataFrame(rows).set_index(["t", "i", "j"])


def _anthropometry(scale: float) -> pd.DataFrame:
    delta = 0.0 if scale > 100 else 1.4
    rows = [
        dict(
            t=WAVE,
            i=f"10000{h}",
            pid=str(p),
            Weight=10.5 + 0.4 * p + delta,
            Height=81.0 + 1.5 * p,
            Age_months=22.0 + p,
            Sex="M" if p % 2 == 0 else "F",
        )
        for h in range(4)
        for p in range(2)
    ]
    return pd.DataFrame(rows).set_index(["t", "i", "pid"])


HDDS_MAP = {
    **{g: [] for g in T.HDDS_GROUPS},
    T.HDDS_GROUPS[0]: ["Rice"],
    T.HDDS_GROUPS[1]: ["Beans"],
}
FCS_MAP = {
    **{g: [] for g in T.FCS_WFP_WEIGHTS},
    "Main staples": ["Rice"],
    "Pulses": ["Beans"],
}

SCALES = {"BFA": 1000.0, "GHA-LSS": 6.0}


def _pool(makers, order=("BFA", "GHA-LSS")):
    ms = makers if isinstance(makers, tuple) else (makers,)
    return [pd.concat({c: m(SCALES[c]) for c in order}, names=["country"]) for m in ms]


def _single(makers, country: str):
    ms = makers if isinstance(makers, tuple) else (makers,)
    return [m(SCALES[country]) for m in ms]


# Every public table transform in lsms_library.transformations:
REDUCER_SPECS = {
    "roster_to_characteristics": (_roster, T.roster_to_characteristics),
    "food_expenditures_from_acquired": (_food, T.food_expenditures_from_acquired),
    "food_expenditures_valued": (
        _food,
        lambda d: T.food_expenditures_from_acquired(
            d, basis="total", valuation=("own_price", "median_price"), threshold=3
        ),
    ),
    "food_quantities_kgs": (_food, lambda d: T.food_quantities_from_acquired(d, "kgs")),
    "food_quantities_units": (_food, lambda d: T.food_quantities_from_acquired(d, "units")),
    "food_prices_kgvalue": (_food, lambda d: T.food_prices_from_acquired(d, "kgvalue")),
    "food_prices_unitvalue": (_food, lambda d: T.food_prices_from_acquired(d, "unitvalue")),
    "harvest_kg": (_crop, T.harvest_kg),
    "yield_kg_parcel": ((_crop, _plots), T.yield_kg),
    "yield_kg_plot": ((_crop, _plots), lambda c, p: T.yield_kg(c, p, on="plot")),
    "total_labor_days": (_labor, T.total_labor_days),
    "total_family_labor_days": (_labor, T.total_family_labor_days),
    "total_hired_labor_days": (_labor, T.total_hired_labor_days),
    "nitrogen_kg": (_inputs, T.nitrogen_kg),
    "seed_kg": (_inputs, T.seed_kg),
    "tlu": (_livestock, T.tlu),
    "livestock_engaged": (_livestock, T.livestock_engaged),
    "dependency_ratio": (_roster, T.dependency_ratio),
    "rcsi": (_coping, T.rcsi),
    "farm_size": (_plots, T.farm_size),
    "nb_plots": (_plots, T.nb_plots),
    "gross_crop_revenue": (_crop, T.gross_crop_revenue),
    "livestock_sales_value": (_livestock, T.livestock_sales_value),
    "hdds": (_food, lambda d: T.hdds(d, groups=HDDS_MAP)),
    "fcs": (_food, lambda d: T.fcs(d, groups=FCS_MAP, days="Days")),
    "fertilizer_rate_parcel": ((_inputs, _plots), T.fertilizer_rate),
    "fertilizer_rate_plot": ((_inputs, _plots), lambda i, p: T.fertilizer_rate(i, p, on="plot")),
    "crop_diversity": (_crop, T.crop_diversity),
    "asset_index": (_assets, T.asset_index),
}

ROW_SPECS = {
    "food_kg_factors": (_food, T.food_kg_factors),
    "food_acquired_valued_median": (
        _food,
        lambda d: T.food_acquired_valued(d, "median_price", threshold=3),
    ),
    "food_acquired_valued_own": (_food, lambda d: T.food_acquired_valued(d, "own_price")),
    "food_acquired_valued_gap": (
        _food,
        lambda d: T.food_acquired_valued(d, "purchase_gap_median"),
    ),
    "harvest_kg_factors": (_crop, T.harvest_kg_factors),
    "sold_kg_factors": (_crop, T.sold_kg_factors),
    "median_price_valuation": (
        _crop,
        lambda d: T.median_price_valuation(d, ["v"], threshold=2),
    ),
    "anthropometry_zscores": (
        _anthropometry,
        lambda d: T.anthropometry_zscores(
            d, lambda ind, sex, x: (1.0, 80.0 if ind == "haz" else 11.0, 0.1), flag=False
        ),
    ),
    "rcsi_phase": (
        _coping,
        lambda d: T.rcsi_phase(d[[c for c in ("country", "Days") if c in d.columns]]).to_frame(),
    ),
}

NON_POOLING_PUBLIC_TRANSFORMS = {
    "age_intervals",
    "catch_all_units",
    "conversion_to_kgs",
    "dummies",
    "format_interval",
    "is_use_answer_label",
    "legacy_area_output",
    "legacy_locality",
    "merge_unit_kg_attrs",
    "merge_valuation_attrs",
    "pp_ph_area_t",
    "purchase_gap_fill_columns",
    "validate_acquisition_source",
}


def _spec_target_names(specs: dict) -> set[str]:
    found: set[str] = set()
    public_t = {
        name
        for name, fn in vars(T).items()
        if inspect.isfunction(fn) and fn.__module__ == T.__name__ and not name.startswith("_")
    }
    for _, fn in specs.values():
        if fn.__module__ == T.__name__ and fn.__name__ in public_t:
            found.add(fn.__name__)
        else:
            found.update(name for name in fn.__code__.co_names if name in public_t)
    return found


def test_all_public_transformations_covered_by_collision_suite():
    """Every public function in lsms_library.transformations is exercised by a registered spec."""
    public = {
        name
        for name, fn in vars(T).items()
        if inspect.isfunction(fn)
        and fn.__module__ == T.__name__
        and not name.startswith("_")
    }
    exercised = _spec_target_names(REDUCER_SPECS) | _spec_target_names(ROW_SPECS)
    assert NON_POOLING_PUBLIC_TRANSFORMS.isdisjoint(exercised)
    assert public == (exercised | NON_POOLING_PUBLIC_TRANSFORMS)


def _align_characteristics(got: pd.DataFrame, want: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    if "log HSize" in want.columns:
        counts = [c for c in want.columns if c != "log HSize"]
        want = want.fillna({c: 0 for c in counts}).astype({c: "int64" for c in counts})
        got = got[list(want.columns)]
    return got, want


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("spec_name, spec", sorted(REDUCER_SPECS.items()))
@pytest.mark.parametrize("axis", ["index", "column", "trailing"])
def test_reducers_preserve_country_and_match_independent_slices(spec_name, spec, axis):
    makers, fn = spec
    pooled = _pool(makers, order=("BFA", "GHA-LSS"))
    if axis == "column":
        inputs = [f.reset_index("country") for f in pooled]
    elif axis == "trailing":
        inputs = [f.reorder_levels([*f.index.names[1:], "country"]) for f in pooled]
    else:
        inputs = pooled

    got = fn(*inputs)
    assert got.index.names[0] == "country", spec_name

    # Exact slice invariance against country-less independent calls
    want = pd.concat(
        {c: fn(*_single(makers, c)) for c in ("BFA", "GHA-LSS")},
        names=["country"],
    )
    got_aligned = got.reorder_levels(want.index.names)
    got_aligned, want_aligned = _align_characteristics(got_aligned, want)
    pd.testing.assert_frame_equal(
        got_aligned.sort_index(),
        want_aligned.sort_index(),
        check_index_type=False,
        check_names=False,
        check_exact=True,
    )

    # Country-order reversal invariance
    rev_inputs = _pool(makers, order=("GHA-LSS", "BFA"))
    rev_got = fn(*rev_inputs).reorder_levels(want.index.names)
    rev_got, _ = _align_characteristics(rev_got, want)
    pd.testing.assert_frame_equal(
        rev_got.sort_index(),
        got_aligned.sort_index(),
        check_index_type=False,
        check_names=False,
        check_exact=True,
    )

    # Country-less input with attrs['country'] never fabricates a country index level
    single_with_attr = [f.copy() for f in _single(makers, "BFA")]
    for f in single_with_attr:
        f.attrs["country"] = "BFA"
    single_out = fn(*single_with_attr)
    assert "country" not in single_out.index.names


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("spec_name, spec", sorted(ROW_SPECS.items()))
@pytest.mark.parametrize("axis", ["index", "column", "trailing"])
def test_row_transforms_match_independent_slices_and_preserve_index(spec_name, spec, axis):
    makers, fn = spec
    pooled = _pool(makers, order=("BFA", "GHA-LSS"))
    if axis == "column":
        inputs = [f.reset_index("country") for f in pooled]
    elif axis == "trailing":
        inputs = [f.reorder_levels([*f.index.names[1:], "country"]) for f in pooled]
    else:
        inputs = pooled

    got = fn(*inputs)
    assert got.index.equals(inputs[0].index), spec_name

    for c in ("BFA", "GHA-LSS"):
        want_c = fn(*_single(makers, c))
        if axis in ("index", "trailing"):
            got_c = got.xs(c, level="country")
        else:
            mask = (inputs[0]["country"] == c).to_numpy()
            got_c = got.iloc[mask]
        pd.testing.assert_frame_equal(got_c, want_c, check_exact=True)

    # Reversed country order + interleaved rows invariance
    rev_pooled = _pool(makers, order=("GHA-LSS", "BFA"))
    if len(rev_pooled) == 1:
        interleaved = [pd.concat([rev_pooled[0].iloc[0::2], rev_pooled[0].iloc[1::2]])]
    else:
        interleaved = rev_pooled
    rev_got = fn(*interleaved)
    assert rev_got.index.equals(interleaved[0].index)
    for c in ("BFA", "GHA-LSS"):
        pd.testing.assert_frame_equal(
            rev_got.xs(c, level="country").sort_index(),
            fn(*_single(makers, c)).sort_index(),
            check_exact=True,
        )


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize(
    "spec_name, spec",
    sorted({**REDUCER_SPECS, **ROW_SPECS}.items()),
)
@pytest.mark.parametrize("axis", ["index", "column"])
@pytest.mark.parametrize("bad_val", [None, "   "])
def test_null_or_blank_country_label_is_refused(spec_name, spec, axis, bad_val):
    makers, fn = spec
    frames = [f.reset_index("country") for f in _pool(makers)]
    frames[0].iloc[0, frames[0].columns.get_loc("country")] = bad_val
    if axis == "index":
        frames = [f.set_index("country", append=True) for f in frames]
    with pytest.raises(ValueError, match="non-null"):
        fn(*frames)


def test_auxiliary_audit_and_summary_helpers_refuse_null_and_blank_country():
    from lsms_library import crop_disposition, crop_valuation, quantity_audit

    disp = pd.DataFrame(
        {
            "country": ["Mali", None],
            "t": [WAVE, WAVE],
            "i": ["1", "2"],
            "use": ["sold", "sold"],
            "u": ["Kg", "Kg"],
            "Quantity": [10.0, 20.0],
            "Quantity_kg": [10.0, 20.0],
            "Response": ["yes", "yes"],
        }
    )
    with pytest.raises(ValueError, match="non-null"):
        crop_disposition.summary(disp)
    with pytest.raises(ValueError, match="non-null"):
        crop_valuation.sale_kg_check(disp)

    food_bad = _pool(_food)[0].reset_index("country")
    food_bad.iloc[0, food_bad.columns.get_loc("country")] = "  "
    with pytest.raises(ValueError, match="non-null"):
        quantity_audit.implausible_quantities(food_bad, "Quantity", table="food_acquired")

    inp_bad = _pool(_inputs)[0].reset_index("country").assign(Quantity_purchased=5.0, Unit_purchased="Kg")
    inp_bad.iloc[0, inp_bad.columns.get_loc("country")] = None
    with pytest.raises(ValueError, match="non-null"):
        quantity_audit.implausible_purchases(inp_bad)

    crop_bad = _pool(_crop)[0].reset_index("country").assign(Quantity_kg=10.0, KgFactor=1.0)
    crop_bad.iloc[0, crop_bad.columns.get_loc("country")] = None
    with pytest.raises(ValueError, match="non-null"):
        quantity_audit.survey_kg_price_factors(crop_bad)
    with pytest.raises(ValueError, match="non-null"):
        quantity_audit.reported_kg_factor_price_factors(crop_bad)


def test_rcsi_phase_prefers_named_column_and_refuses_ambiguous_multi_column_frame():
    scored = T.rcsi(_pool(_coping)[0])
    as_col = scored.reset_index("country")
    assert as_col.columns[0] == "country"
    got = T.rcsi_phase(as_col)
    want = T.rcsi_phase(scored).reset_index("country", drop=True)
    pd.testing.assert_series_equal(got, want)

    # Fully reset frame with ['country', 't', 'i', 'rCSI'] picks 'rCSI', NOT 't'!
    full_reset = scored.reset_index()
    assert list(full_reset.columns) == ["country", "t", "i", "rCSI"]
    pd.testing.assert_series_equal(
        T.rcsi_phase(full_reset),
        want.reset_index(drop=True),
    )

    # Ambiguous multi-column frame without 'rCSI' raises ValueError
    ambig = full_reset.rename(columns={"rCSI": "score"})
    with pytest.raises(ValueError, match="multiple non-country columns"):
        T.rcsi_phase(ambig)


def test_median_price_valuation_numerical_oracle_and_kg_qty_guards():
    # 1. Numerical oracle for Ethiopia's 100 kg Quintal via attrs['unit_kg'] on 1-country slice
    eth_rows = pd.DataFrame(
        [
            dict(t=WAVE, v="100", i=f"100{h}", plot_id="p1", j="Teff", u="Quintal",
                 Quantity=2.0, Quantity_sold=1.0, Unit_sold="Quintal", Value_sold=5000.0)
            for h in range(3)
        ]
    ).set_index(["t", "v", "i", "plot_id", "j", "u"])
    pooled = pd.concat({"Ethiopia": eth_rows}, names=["country"])
    pooled.attrs["unit_kg"] = {"Ethiopia": {"quintal": 100.0}, "Other": {"quintal": 50.0}}
    sliced = pooled.loc[["Ethiopia"]]
    sliced.attrs = {"unit_kg": pooled.attrs["unit_kg"]}  # no scalar attrs['country']
    got = T.median_price_valuation(sliced, ["v"], threshold=2)
    assert np.allclose(got["_unit_price"].to_numpy(), 50.0)
    assert np.allclose(got["Value"].to_numpy(), 100.0)
    assert isinstance(got.attrs["sold_quantity_conversion"], dict)
    assert "Ethiopia" not in got.attrs["sold_quantity_conversion"]  # whole-frame flat dict (GH #2138)

    # 2. Explicit kg_qty guards: duplicate index, ndarray, country-as-column, and ambiguous pooled Series
    dup_df = pd.concat([eth_rows.iloc[[0]], eth_rows.iloc[[0]], eth_rows.iloc[[1]]])
    dup_kg = pd.Series([100.0, 200.0, 100.0], index=dup_df.index)
    out_dup = T.median_price_valuation(dup_df, ["v"], kg_qty=dup_kg, threshold=2)
    assert out_dup.attrs["sold_quantity_conversion"] == {"mode": "explicit", "rows": 3}

    with pytest.raises(ValueError, match="duplicate index keys"):
        T.median_price_valuation(dup_df, ["v"], kg_qty=dup_kg.iloc[[2, 0, 1]], threshold=2)

    out_arr = T.median_price_valuation(eth_rows, ["v"], kg_qty=np.array([100.0, 100.0, 100.0]), threshold=2)
    assert np.allclose(out_arr["_unit_price"].to_numpy(), 50.0)

    multi_crop = pd.concat({"Ethiopia": eth_rows, "Uganda": eth_rows.assign(Value_sold=10000.0)}, names=["country"])
    local_kg = pd.Series([100.0, 100.0, 100.0], index=eth_rows.index)
    with pytest.raises(ValueError, match="must carry a 'country' index level"):
        T.median_price_valuation(multi_crop, ["v"], kg_qty=local_kg, threshold=2)
    with pytest.raises(ValueError, match="must carry a 'country' index level"):
        T.median_price_valuation(multi_crop.reset_index("country"), ["v"], kg_qty=local_kg, threshold=2)

    qual_kg = pd.concat(
        {
            "Ethiopia": pd.Series([100.0, 100.0, 100.0], index=eth_rows.index),
            "Uganda": pd.Series([50.0, 50.0, 50.0], index=eth_rows.index),
        },
        names=["country"],
    )
    out_col_kg = T.median_price_valuation(
        multi_crop.reset_index("country"), ["v"], kg_qty=qual_kg, threshold=2
    )
    assert np.allclose(out_col_kg["_unit_price"].iloc[:3].to_numpy(), 50.0)
    assert np.allclose(out_col_kg["_unit_price"].iloc[3:].to_numpy(), 200.0)


# ---------------------------------------------------------------------------
# D4: pool_countries=True opt-ins on cross-household estimators
# ---------------------------------------------------------------------------

def test_conversion_to_kgs_and_food_kg_factors_direct_currency_cancellation_and_provenance():
    """Tests B1 (asymmetric support & same-wave currency cancellation), M1 (spread gate), and M2 (older rows)."""
    asym_a = pd.DataFrame(
        [
            dict(t=WAVE, v="100", i=f"10000{h}", j="Rice", u="Kg", s="purchased",
                 Quantity=1.0, Expenditure=1000.0, Quantity_kg=1.0)
            for h in range(5)
        ]
    ).set_index(["t", "v", "i", "j", "u", "s"])
    asym_b = pd.DataFrame(
        [
            dict(t=WAVE, v="100", i=f"10000{h}", j="Rice", u="Sac", s="purchased",
                 Quantity=1.0, Expenditure=300.0, Quantity_kg=np.nan)
            for h in range(5)
        ]
    ).set_index(["t", "v", "i", "j", "u", "s"])
    asym = pd.concat({"BFA": asym_a, "GHA-LSS": asym_b}, names=["country"])
    assert T.conversion_to_kgs(asym, index=["t", "i"], pool_countries=True) == {}
    assert T.conversion_to_kgs(asym, index=["t", "i"], item_col="j", pool_countries=True) == {}
    assert T.conversion_to_kgs(asym.reset_index("country"), index=["t", "i"], item_col="j", pool_countries=True) == {}

    def _country_food(scale: float, sac_kg: float) -> pd.DataFrame:
        rows = []
        for h in range(6):
            base = dict(t=WAVE, v="100", i=f"10000{h}")
            rows.append(dict(base, j="Rice", u="Kg", s="purchased", Quantity=2.0, Expenditure=2.0 * scale))
            rows.append(dict(base, j="Rice", u="Sac", s="purchased", Quantity=1.0, Expenditure=sac_kg * scale))
            mult = 10.0 if h >= 3 else 1.0
            rows.append(dict(base, j="Beans", u="Kg", s="purchased", Quantity=1.0, Expenditure=1.0 * scale * mult))
            rows.append(dict(base, j="Beans", u="Tin", s="purchased", Quantity=1.0, Expenditure=5.0 * scale))
        return pd.DataFrame(rows).set_index(["t", "v", "i", "j", "u", "s"])

    pooled_1 = pd.concat({"BFA": _country_food(1000.0, 50.0), "GHA-LSS": _country_food(6.0, 52.0)}, names=["country"])
    pooled_2 = pd.concat({"BFA": _country_food(1000.0, 50.0), "GHA-LSS": _country_food(60.0, 52.0)}, names=["country"])

    for idx_arg in (["t", "i"], ["country", "t", "i"]):
        item_map_1 = T.conversion_to_kgs(pooled_1, index=idx_arg, item_col="j", pool_countries=True)
        item_map_2 = T.conversion_to_kgs(pooled_2, index=idx_arg, item_col="j", pool_countries=True)
        assert np.isclose(item_map_1[("Rice", "Sac")], 51.0)
        assert np.isclose(item_map_2[("Rice", "Sac")], 51.0)
        unit_map_1 = T.conversion_to_kgs(pooled_1, index=idx_arg, item_col=None, pool_countries=True)
        unit_map_2 = T.conversion_to_kgs(pooled_2, index=idx_arg, item_col=None, pool_countries=True)
        assert np.isclose(unit_map_1["Sac"], unit_map_2["Sac"])

    col_map = T.conversion_to_kgs(pooled_1.reset_index("country"), index=["t", "i"], item_col="j", pool_countries=True)
    assert np.isclose(col_map[("Rice", "Sac")], 51.0)

    fkf = T.food_kg_factors(pooled_1, baseline_max_spread=2.0, pool_countries=True)
    beans_tin = fkf.xs("Beans", level="j").xs("Tin", level="u")
    assert bool(beans_tin["baseline_refused_spread"].all())
    assert fkf.attrs["kg_factor_baseline_gate"]["rows_refused"] == len(beans_tin)

    nsu_a = _country_food(1000.0, 50.0).assign(
        Quantity_kg=1.0, Derivation="BFA::food_acquired::nsu-national-unit-weight"
    )
    nsu_b_old = _country_food(6.0, 52.0).assign(Quantity_kg=np.nan, Derivation=pd.NA)
    nsu_b_new = nsu_b_old.rename(index={WAVE: "2020-21"}, level="t").assign(
        Quantity_kg=1.0, Derivation="GHA::food_acquired::nsu-national-unit-weight"
    )
    nsu_pooled = pd.concat({"BFA": nsu_a, "GHA-LSS": pd.concat([nsu_b_old, nsu_b_new])}, names=["country"])
    older_mask, _ = T._rows_older_than_their_table(nsu_pooled)
    assert older_mask is not None
    assert not older_mask[: len(nsu_a)].any()
    assert older_mask[len(nsu_a) : len(nsu_a) + len(nsu_b_old)].all()
    assert not older_mask[len(nsu_a) + len(nsu_b_old) :].any()


def test_food_acquired_valued_pool_countries_keeps_households_and_clusters_apart():
    """Tests threshold=10 village non-merging (6+6 >= 10), purchase_gap_median 3-other-HH rule, and fill columns."""
    bfa_rows = (
        [dict(t=WAVE, v="100", i=f"1000{h:02d}", j="Maize", u="Kg", s="purchased", Quantity=1.0, Expenditure=400.0) for h in range(6)]
        + [dict(t=WAVE, v="200", i=f"2000{h:02d}", j="Maize", u="Kg", s="purchased", Quantity=1.0, Expenditure=400.0) for h in range(10)]
        + [dict(t=WAVE, v="100", i="199999", j="Maize", u="Kg", s="produced", Quantity=1.0, Expenditure=np.nan)]
        + [dict(t=WAVE, v="100", i=f"10000{h}", j="Rice", u="Kg", s="purchased", Quantity=1.0, Expenditure=500.0) for h in range(3)]
    )
    civ_rows = (
        [dict(t=WAVE, v="100", i=f"1000{h:02d}", j="Maize", u="Kg", s="purchased", Quantity=1.0, Expenditure=800.0) for h in range(6)]
        + [dict(t=WAVE, v="200", i=f"2000{h:02d}", j="Maize", u="Kg", s="purchased", Quantity=1.0, Expenditure=1000.0) for h in range(10)]
        + [dict(t=WAVE, v="100", i="199999", j="Maize", u="Kg", s="produced", Quantity=1.0, Expenditure=np.nan)]
        + [dict(t=WAVE, v="100", i="100000", j="Rice", u="Kg", s="purchased", Quantity=2.0, Expenditure=np.nan)]
        + [dict(t=WAVE, v="100", i="100000", j="Rice", u="Kg", s="produced", Quantity=3.0, Expenditure=np.nan)]
    )
    bfa = pd.DataFrame(bfa_rows).set_index(["t", "v", "i", "j", "u", "s"])
    civ = pd.DataFrame(civ_rows).set_index(["t", "v", "i", "j", "u", "s"])
    pooled = pd.concat({"BFA": bfa, "CIV": civ}, names=["country"])

    geo = pd.DataFrame(
        {"District": ["D1", "D2", "D1", "D2"], "Region": ["R1", "R1", "R1", "R1"]},
        index=pd.MultiIndex.from_tuples(
            [("BFA", WAVE, "100"), ("BFA", WAVE, "200"), ("CIV", WAVE, "100"), ("CIV", WAVE, "200")],
            names=["country", "t", "v"],
        ),
    )

    own_pooled = T.food_acquired_valued(pooled, "own_price", pool_countries=True)
    assert own_pooled.loc[("CIV", WAVE, "100", "100000", "Rice", "Kg", "produced"), "ValuationSource"] == "none"

    med_pool = T.food_acquired_valued(pooled, "median_price", geo=geo, threshold=10, pool_countries=True)
    assert np.isclose(
        float(med_pool.loc[("BFA", WAVE, "100", "199999", "Maize", "Kg", "produced"), "Expenditure"]),
        400.0,
    )
    assert np.isclose(
        float(med_pool.loc[("CIV", WAVE, "100", "199999", "Maize", "Kg", "produced"), "Expenditure"]),
        1000.0,
    )

    gap_sep = T.food_acquired_valued(pooled, "purchase_gap_median", geo=geo, pool_countries=False)
    assert gap_sep.loc[("CIV", WAVE, "100", "100000", "Rice", "Kg", "purchased"), "ValuationSource"] == "none"
    fills_sep = T.purchase_gap_fill_columns(gap_sep)
    assert set(fills_sep) == {"Filled_v", "Filled_District", "Filled_Region", "Filled_national"}

    gap_pool = T.food_acquired_valued(pooled, "purchase_gap_median", geo=geo, pool_countries=True)
    civ_gap = gap_pool.loc[("CIV", WAVE, "100", "100000", "Rice", "Kg", "purchased")]
    assert civ_gap["ValuationSource"] == "purchase_gap_median"
    assert civ_gap["valuation_level"] == "pooled"
    assert int(civ_gap["valuation_households"]) == 3
    assert np.isclose(float(civ_gap["Expenditure"]), 1000.0)
    assert gap_pool.attrs["valuation_pool_countries"] is True
    fills_pool = T.purchase_gap_fill_columns(gap_pool)
    assert "Filled_pooled" in fills_pool
    assert np.isclose(float(fills_pool["Filled_pooled"].sum()), 1000.0)

    two_donor_pooled = pooled.drop(index=("BFA", WAVE, "100", "100002", "Rice", "Kg", "purchased"))
    gap_two = T.food_acquired_valued(two_donor_pooled, "purchase_gap_median", geo=geo, pool_countries=True)
    assert gap_two.loc[("CIV", WAVE, "100", "100000", "Rice", "Kg", "purchased"), "ValuationSource"] == "none"

    mixed_i = pd.DataFrame({"country": ["BFA", "BFA", "BFA"], "i": [1, "1", "2"]})
    assert len(set(T._household_codes(mixed_i))) == 3


def test_median_price_valuation_pool_countries_scopes_clusters_and_pools_fallback():
    bfa = pd.DataFrame(
        [
            dict(t=WAVE, v="100", i=f"10000{h}", plot_id="p1", j="Maize", u="Kg",
                 Quantity=2.0, Quantity_sold=1.0, Unit_sold="Kg", Value_sold=300.0)
            for h in range(4)
        ]
    ).set_index(["t", "v", "i", "plot_id", "j", "u"])
    bfa_millet = pd.DataFrame(
        [
            dict(t=WAVE, v="100", i="100009", plot_id="p1", j="Millet", u="Kg",
                 Quantity=1.0, Quantity_sold=1.0, Unit_sold="Kg", Value_sold=700.0)
        ]
    ).set_index(["t", "v", "i", "plot_id", "j", "u"])
    civ = pd.DataFrame(
        [
            dict(t=WAVE, v="100", i=f"10000{h}", plot_id="p1", j="Maize", u="Kg",
                 Quantity=2.0, Quantity_sold=1.0, Unit_sold="Kg", Value_sold=500.0)
            for h in range(4)
        ]
        + [
            dict(t=WAVE, v="100", i="100000", plot_id="p2", j="Millet", u="Kg",
                 Quantity=2.0, Quantity_sold=np.nan, Unit_sold="Kg", Value_sold=np.nan)
        ]
    ).set_index(["t", "v", "i", "plot_id", "j", "u"])
    pooled = pd.concat({"BFA": pd.concat([bfa, bfa_millet]), "CIV": civ}, names=["country"])

    sep = T.median_price_valuation(pooled, ["v"], threshold=3, pool_countries=False)
    assert np.isnan(float(sep.loc[("CIV", WAVE, "100", "100000", "p2", "Millet", "Kg"), "Value"]))

    shared = T.median_price_valuation(pooled, ["v"], threshold=3, pool_countries=True)
    assert np.isclose(
        float(shared.loc[("BFA", WAVE, "100", "100000", "p1", "Maize", "Kg"), "_unit_price"]),
        300.0,
    )
    assert np.isclose(
        float(shared.loc[("CIV", WAVE, "100", "100000", "p1", "Maize", "Kg"), "_unit_price"]),
        500.0,
    )
    assert np.isclose(
        float(shared.loc[("CIV", WAVE, "100", "100000", "p2", "Millet", "Kg"), "Value"]),
        1400.0,
    )


def test_asset_index_pool_countries_ownership_rules_and_categorical_index():
    countryless_nan_q = _assets(1000.0).assign(Quantity=np.nan, Value=100.0)
    empty_out = T.asset_index(countryless_nan_q)
    pd.testing.assert_frame_equal(empty_out, pd.DataFrame(columns=["Asset_index"]))

    bfa_q = _assets(1000.0)[["Quantity"]]
    gha_v = _assets(1000.0).assign(Value=lambda d: d["Quantity"] * 50.0)[["Value"]]
    civ_pres = _assets(1000.0)[[]].iloc[:18]
    pooled_three = pd.concat({"BFA": bfa_q, "GHA-LSS": gha_v, "CIV": civ_pres}, names=["country"])
    out_three_sep = T.asset_index(pooled_three, pool_countries=False)
    assert set(out_three_sep.index.get_level_values("country")) == {"BFA", "GHA-LSS", "CIV"}
    pd.testing.assert_frame_equal(out_three_sep.xs("CIV", level="country"), T.asset_index(civ_pres))
    out_three_pool = T.asset_index(pooled_three, pool_countries=True)
    assert set(out_three_pool.index.get_level_values("country")) == {"BFA", "GHA-LSS", "CIV"}

    pooled_pres = pd.concat({"BFA": bfa_q, "CIV": civ_pres}, names=["country"])
    out_pres = T.asset_index(pooled_pres, pool_countries=True)
    assert set(out_pres.index.get_level_values("country")) == {"BFA", "CIV"}

    manual_rows = []
    for (c, t_val, i_val, j_val), row in pooled_pres.iterrows():
        own = (1 if (row["Quantity"] > 0) else 0) if c == "BFA" else 1
        manual_rows.append(dict(t=t_val, i=f"{c}:{i_val}", j=j_val, Quantity=float(own)))
    manual_df = pd.DataFrame(manual_rows).set_index(["t", "i", "j"])
    oracle = T.asset_index(manual_df)
    for (c, t_val, i_val), score in out_pres["Asset_index"].items():
        assert np.isclose(float(score), float(oracle.loc[(t_val, f"{c}:{i_val}"), "Asset_index"]))

    cat_idx = pooled_pres.index.set_levels(
        pd.CategoricalIndex(pooled_pres.index.levels[0], categories=["BFA", "CIV", "UNUSED"]),
        level="country",
    )
    pooled_cat = pooled_pres.copy()
    pooled_cat.index = cat_idx
    out_cat = T.asset_index(pooled_cat, pool_countries=True)
    assert "UNUSED" not in set(out_cat.index.get_level_values("country").astype(str))
    assert len(out_cat) == len(out_pres)


@pytest.mark.parametrize(
    "call",
    [
        lambda: T.conversion_to_kgs(_food(1.0), pool_countries="yes"),
        lambda: T.food_kg_factors(_food(1.0), pool_countries="yes"),
        lambda: T.food_acquired_valued(_food(1.0), "own_price", pool_countries="yes"),
        lambda: T.median_price_valuation(_crop(1.0), ["v"], pool_countries="yes"),
        lambda: T.asset_index(_assets(1.0), pool_countries="yes"),
    ],
)
def test_pool_countries_requires_bool(call):
    with pytest.raises(TypeError, match="pool_countries must be a boolean"):
        call()


# ---------------------------------------------------------------------------
# C4: visualizations.lorenz_curve & population_pyramid country/currency rules
# ---------------------------------------------------------------------------

def test_lorenz_curve_by_country_matches_independent_country_curves_exactly():
    mpl = pytest.importorskip("matplotlib")
    mpl.use("Agg")
    import matplotlib.pyplot as plt

    bfa_food = _food(1000.0).assign(currency="XOF").set_index("currency", append=True)
    gha_food = _food(6.0).assign(currency="GHS").set_index("currency", append=True)
    pooled_food = pd.concat({"BFA": bfa_food, "GHA-LSS": gha_food}, names=["country"])

    ax1 = visualizations.lorenz_curve(
        pooled_food[["Expenditure"]], per="household", weights=False, by="country"
    )
    drawn = {
        line.get_label().split(",")[0]: (line.get_xdata(), line.get_ydata(), line.get_label())
        for line in ax1.lines
        if not line.get_label().startswith("_")
    }
    assert set(drawn) == {"BFA", "GHA-LSS"}

    for cname, single_df in (("BFA", bfa_food), ("GHA-LSS", gha_food)):
        ax_s = visualizations.lorenz_curve(single_df[["Expenditure"]], per="household", weights=False)
        fx, fy = ax_s.lines[1].get_xdata(), ax_s.lines[1].get_ydata()
        np.testing.assert_allclose(drawn[cname][0], fx, atol=1e-12)
        np.testing.assert_allclose(drawn[cname][1], fy, atol=1e-12)
        plt.close(ax_s.figure)
    plt.close(ax1.figure)

    multi_wave = pd.concat(
        [
            pooled_food[["Expenditure"]].reset_index("t"),
            pooled_food[["Expenditure"]]
            .reset_index("t")
            .assign(t="2014-15")
            .rename(index={"XOF": "OLD1", "GHS": "OLD2"}, level="currency"),
        ]
    )
    ax_col_t = visualizations.lorenz_curve(
        multi_wave, wave=WAVE, per="household", weights=False, by="country"
    )
    drawn_col_t = {
        line.get_label().split(",")[0]: (line.get_xdata(), line.get_ydata())
        for line in ax_col_t.lines
        if not line.get_label().startswith("_")
    }
    np.testing.assert_allclose(drawn_col_t["BFA"][1], drawn["BFA"][1], atol=1e-12)
    plt.close(ax_col_t.figure)


def test_lorenz_curve_currency_verification_and_pooling_guards():
    mpl = pytest.importorskip("matplotlib")
    mpl.use("Agg")
    import matplotlib.pyplot as plt

    hh_a = pd.DataFrame(
        {"t": WAVE, "i": [f"10000{h}" for h in range(5)], "Expenditure": [10.0 * (h + 1) for h in range(5)]}
    ).set_index(["t", "i"])
    hh_b = pd.DataFrame(
        {"t": WAVE, "i": [f"10000{h}" for h in range(5)], "Expenditure": [50.0 * (h + 1) for h in range(5)]}
    ).set_index(["t", "i"])

    for frame in (
        pd.concat({"Uganda": hh_a.assign(currency="UGX"), "Mali": hh_b.assign(currency="XOF")}, names=["country"]),
        pd.concat({"Uganda": hh_a, "Mali": hh_b}, names=["country"]),
    ):
        with pytest.raises(ValueError, match="multiple currencies"):
            visualizations.lorenz_curve(frame, per="household", weights=False, pool_countries=True)

    blank_curr = pd.concat(
        {"Ethiopia": hh_a.assign(Currency="ETB"), "Uganda": hh_b.assign(Currency="   ")},
        names=["country"],
    )
    with pytest.raises(ValueError, match="unlabelled/missing-currency"):
        visualizations.lorenz_curve(blank_curr, per="household", weights=False, pool_countries=True)

    partial_na_long = pd.DataFrame(
        {
            "country": ["Uganda", "Uganda", "Mali", "Mali"],
            "t": [WAVE, WAVE, WAVE, WAVE],
            "i": ["1001", "1001", "1001", "1002"],
            "j": ["Rice", "Beans", "Rice", "Rice"],
            "Expenditure": [100.0, 900.0, 200.0, 400.0],
            "currency": ["USD-real-2017", pd.NA, "USD-real-2017", "USD-real-2017"],
        }
    ).set_index(["country", "t", "i", "j"])
    with pytest.raises(ValueError, match="unlabelled/missing-currency"):
        visualizations.lorenz_curve(partial_na_long, per="household", weights=False, pool_countries=True)

    lcu_bad = pd.concat(
        {"Uganda": hh_a.assign(currency="LCU-real-2017"), "Mali": hh_b.assign(currency="LCU-real-2017")},
        names=["country"],
    )
    with pytest.raises(ValueError, match="deflates each country's own local currency"):
        visualizations.lorenz_curve(lcu_bad, per="household", weights=False, pool_countries=True)

    lcu_ok = pd.concat(
        {"Mali": hh_a.assign(currency="LCU-real-2017"), "Niger": hh_b.assign(currency="LCU-real-2017")},
        names=["country"],
    )
    ax_lcu = visualizations.lorenz_curve(lcu_ok, per="household", weights=False, pool_countries=True)
    plt.close(ax_lcu.figure)

    xof_shared = pd.concat({"Mali": hh_a, "Niger": hh_b}, names=["country"])
    ax_xof = visualizations.lorenz_curve(xof_shared, per="household", weights=False, pool_countries=True)
    assert "10 households" in " ".join(t.get_text() for t in ax_xof.figure.texts + ax_xof.texts)
    plt.close(ax_xof.figure)

    attrs_usd = pd.concat({"Uganda": hh_a.copy(), "Mali": hh_b.copy()}, names=["country"])
    attrs_usd.attrs["currency"] = "USD-real-2017"
    ax_attr = visualizations.lorenz_curve(attrs_usd, per="household", weights=False, pool_countries=True)
    assert "10 households" in " ".join(t.get_text() for t in ax_attr.figure.texts + ax_attr.texts)
    plt.close(ax_attr.figure)

    conv_fx = pd.concat({"Uganda": hh_a.copy(), "Mali": hh_b.copy()}, names=["country"])
    conv_fx.attrs["conversion"] = {"to": "FX", "source": "lsms_library/conversion/conversion_factors.org"}
    ax_conv = visualizations.lorenz_curve(conv_fx, per="household", weights=False, pool_countries=True)
    assert "10 households" in " ".join(t.get_text() for t in ax_conv.figure.texts + ax_conv.texts)
    plt.close(ax_conv.figure)

    conv_conflict = conv_fx.copy()
    conv_conflict.attrs = {"currency": "XOF", "conversion": {"to": "FX"}}
    with pytest.raises(ValueError, match="conflicting currency"):
        visualizations.lorenz_curve(conv_conflict, per="household", weights=False, pool_countries=True)

    bool_curr = pd.concat({"Uganda": hh_a.assign(currency=False), "Mali": hh_b.assign(currency=False)}, names=["country"])
    with pytest.raises(ValueError, match="string currency code"):
        visualizations.lorenz_curve(bool_curr, per="household", weights=False, pool_countries=True)


def test_population_pyramid_wave_slicing_and_multi_country_by_guards():
    mpl = pytest.importorskip("matplotlib")
    mpl.use("Agg")
    import matplotlib.pyplot as plt

    eth_r = _roster(1.0).rename(index={WAVE: "2021-22"}, level="t")
    uga_r = _roster(2.0).rename(index={WAVE: "2019-20"}, level="t")
    staggered = pd.concat({"Ethiopia": eth_r, "Uganda": uga_r}, names=["country"])
    with pytest.raises(ValueError, match="holds 2 countries"):
        visualizations.population_pyramid(staggered, weights=False)

    three = pd.concat(
        {"BFA": _roster(1.0), "GHA-LSS": _roster(2.0), "CIV": _roster(3.0)},
        names=["country"],
    )
    with pytest.raises(ValueError, match="holds 3 values"):
        visualizations.population_pyramid(three, weights=False, by="country")

    ax = visualizations.population_pyramid(
        three, weights=False, by=("country", ["BFA", "GHA-LSS"])
    )
    expected_n = len(_roster(1.0)) + len(_roster(2.0))
    subtitle_texts = " ".join(t.get_text() for t in ax.texts)
    assert f"{expected_n:,} people" in subtitle_texts
    plt.close(ax.figure)


def test_charts_refuse_null_and_blank_country_labels():
    mpl = pytest.importorskip("matplotlib")
    mpl.use("Agg")

    for bad in (None, "  "):
        r = _pool(_roster)[0].reset_index("country")
        r.iloc[0, r.columns.get_loc("country")] = bad
        with pytest.raises(ValueError, match="non-null"):
            visualizations.population_pyramid(r, weights=False, by="country")

        f = _pool(_food)[0].reset_index("country")
        f.iloc[0, f.columns.get_loc("country")] = bad
        with pytest.raises(ValueError, match="non-null"):
            visualizations.lorenz_curve(f, per="household", weights=False, by="country")


def test_round2_part_a_review_regressions():
    """R2 regressions: duplicate target/reordered kg_qty, own_price 1 vs '1', catch-all nesting,
    all-refused spread gate, converted Currency/currency precedence, integer wave t=2020,
    redenomination wave-less guard, pyramid missing-by count, and audit entry-point country checks.
    """
    mpl = pytest.importorskip("matplotlib")
    mpl.use("Agg")
    import matplotlib.pyplot as plt
    from lsms_library import crop_valuation, quantity_audit

    # 1. M1: duplicate target rows with country column + unique kg_qty raises; reordered MultiIndex levels align
    crop_a = _crop(1.0).iloc[:2]
    crop_dup_target = pd.concat({"Ethiopia": pd.concat([crop_a.iloc[[0]], crop_a.iloc[[0]], crop_a.iloc[[1]]])}, names=["country"])
    uniq_kg = pd.Series([100.0, 50.0], index=pd.concat({"Ethiopia": crop_a}, names=["country"]).index)
    with pytest.raises(ValueError, match="duplicate index keys"):
        T.median_price_valuation(crop_dup_target.reset_index("country"), ["v"], kg_qty=uniq_kg, threshold=2)

    multi_c = pd.concat({"Ethiopia": _crop(1.0).iloc[:3], "Uganda": _crop(2.0).iloc[:3]}, names=["country"])
    reordered_kg = pd.Series(
        np.full(len(multi_c), 100.0),
        index=multi_c.index.reorder_levels(["t", "country", "v", "i", "plot_id", "j", "u"]),
    )
    got_idx = T.median_price_valuation(multi_c, ["v"], kg_qty=reordered_kg, threshold=2)
    got_col = T.median_price_valuation(multi_c.reset_index("country"), ["v"], kg_qty=reordered_kg, threshold=2)
    np.testing.assert_allclose(got_idx["_unit_price"].to_numpy(), got_col["_unit_price"].to_numpy())

    # 2. M2: food_acquired_valued own_price keeps integer 1 and string '1' distinct within one country
    mi_own = pd.MultiIndex(
        levels=[
            pd.Index([WAVE], name="t"),
            pd.Index(["100"], name="v"),
            pd.Index([1, "1"], dtype=object, name="i"),
            pd.Index(["Rice"], name="j"),
            pd.Index(["Kg"], name="u"),
            pd.Index(["purchased", "produced"], name="s"),
        ],
        codes=[
            np.array([0, 0]),
            np.array([0, 0]),
            np.array([0, 1]),
            np.array([0, 0]),
            np.array([0, 0]),
            np.array([0, 1]),
        ],
        names=["t", "v", "i", "j", "u", "s"],
    )
    own_df = pd.DataFrame({"Quantity": [1.0, 2.0], "Expenditure": [500.0, np.nan]}, index=mi_own)
    own_out = T.food_acquired_valued(own_df, "own_price")
    assert own_out["ValuationSource"].iloc[1] == "none"
    assert np.isnan(float(own_out["Expenditure"].iloc[1]))

    # 3. Minor 1 & Minor 6: all-refused spread gate (no surviving control item) + pooled catch-all nesting
    wild_rows = []
    for h in range(6):
        mult = 100.0 if h >= 3 else 1.0
        wild_rows.append(dict(t=WAVE, v="100", i=f"10000{h}", j="Beans", u="Kg", s="purchased", Quantity=1.0, Expenditure=10.0 * mult))
        wild_rows.append(dict(t=WAVE, v="100", i=f"10000{h}", j="Beans", u="Tin", s="purchased", Quantity=1.0, Expenditure=50.0))
        wild_rows.append(dict(t=WAVE, v="100", i=f"10000{h}", j="Beans", u="Other (Specify)", s="purchased", Quantity=1.0, Expenditure=30.0))
    wild_df = pd.DataFrame(wild_rows).set_index(["t", "v", "i", "j", "u", "s"])
    pooled_wild = pd.concat({"Ethiopia": wild_df, "Uganda": wild_df.copy()}, names=["country"])
    fkf_wild = T.food_kg_factors(pooled_wild, baseline_max_spread=2.0, pool_countries=True)
    tin_rows = fkf_wild.xs("Tin", level="u")
    assert bool(tin_rows["baseline_refused_spread"].all())
    assert fkf_wild.attrs["kg_factor_baseline_gate"]["rows_refused"] == len(tin_rows)
    catch_by_wave = fkf_wild.attrs["kg_factor_catch_all"]["by_wave"]
    assert set(catch_by_wave.keys()) == {"Ethiopia", "Uganda"}
    assert WAVE in catch_by_wave["Ethiopia"]

    # 4. M4, Gemini M1/M2 & Minors: integer wave t=2020 on long frame, converted Currency+currency, wave-less GhanaLSS
    long_int_t = pd.DataFrame(
        {
            "country": ["Mali", "Mali", "Niger", "Niger"],
            "t": [2020, 2020, 2020, 2020],
            "i": ["h1", "h2", "h1", "h2"],
            "j": ["Rice", "Rice", "Rice", "Rice"],
            "Expenditure": [100.0, 300.0, 200.0, 500.0],
            "Currency": ["XOF", "XOF", "ETB", "ETB"],
            "currency": ["USD-real-2017"] * 4,
        }
    ).set_index(["country", "t", "i", "j"])
    long_int_t.attrs["conversion"] = {"to": "USD-real-2017", "source": "test"}
    ax_int = visualizations.lorenz_curve(long_int_t, per="household", weights=False, pool_countries=True)
    assert "4 households" in " ".join(t.get_text() for t in ax_int.figure.texts + ax_int.texts)
    plt.close(ax_int.figure)

    # Integer wave t=2020 with mixed currencies in long frame MUST raise (never silently drop _currency on merge!)
    long_int_bad = pd.DataFrame(
        {
            "t": [2020, 2020],
            "i": ["h1", "h2"],
            "j": ["Rice", "Rice"],
            "Expenditure": [100.0, 300.0],
            "currency": ["UGX", "USD"],
        }
    ).set_index(["t", "i", "j"])
    with pytest.raises(ValueError, match="cannot pool multiple currencies"):
        visualizations.lorenz_curve(long_int_bad, per="household", weights=False)

    # Wave-less GhanaLSS (redenomination GHC vs GHS) + GhanaSPS (GHS) without explicit currency is refused under pool_countries=True
    waveless_gha = pd.DataFrame(
        {
            "country": ["GhanaLSS", "GhanaLSS", "GhanaSPS", "GhanaSPS"],
            "i": ["h1", "h2", "h1", "h2"],
            "Expenditure": [100.0, 200.0, 150.0, 300.0],
        }
    ).set_index(["country", "i"])
    with pytest.raises(ValueError, match="unlabelled/missing-currency|same non-null currency"):
        visualizations.lorenz_curve(waveless_gha, per="household", weights=False, pool_countries=True)

    # Pyramid by='Rural' with missing group rows excludes missing rows from drawn people count
    pyr_df = _roster(1.0).reset_index()
    pyr_df["Rural"] = ["Rural"] * 4 + ["Urban"] * 4 + [np.nan] * (len(pyr_df) - 8)
    pyr_df = pyr_df.set_index(["t", "v", "i", "pid"])
    ax_pyr = visualizations.population_pyramid(pyr_df, weights=False, by="Rural")
    assert "8 people" in " ".join(t.get_text() for t in ax_pyr.texts)
    plt.close(ax_pyr.figure)

    # 5. Minor 4: audit_quantities and gross_output_check reject blank country labels
    bad_cp = _pool(_crop)[0].reset_index("country")
    bad_cp.iloc[0, bad_cp.columns.get_loc("country")] = "   "
    with pytest.raises(ValueError, match="non-null"):
        quantity_audit.audit_quantities(bad_cp, "Quantity", country="Ethiopia", table="crop_production")
    with pytest.raises(ValueError, match="non-empty string"):
        quantity_audit.audit_quantities(_crop(1.0), "Quantity", country="   ", table="crop_production")

    bad_cd = pd.DataFrame(
        {"country": ["   "], "t": [WAVE], "i": ["h1"], "crop": ["Maize"], "use": ["sold"], "u": ["Kg"],
         "Quantity": [1.0], "Value": [10.0], "Response": ["reported"], "ValuationSource": ["reported"]}
    ).set_index(["t", "i", "crop", "use", "u"])
    with pytest.raises(ValueError, match="non-null"):
        crop_valuation.gross_output_check(bad_cd)

    # 6. R3 regressions: swapped-level unequal-denominator kg_qty, Country+Series Lorenz currency/country guard,
    #    empty country-bearing asset_index names, and all-null 't' long frame in lorenz_curve
    swap_rows = pd.DataFrame(
        [
            dict(t=WAVE, v="1", i="2", plot_id="p1", j="Maize", u="Sac", Quantity=1.0, Quantity_sold=1.0, Unit_sold="Sac", Value_sold=100.0),
            dict(t=WAVE, v="2", i="1", plot_id="p1", j="Maize", u="Sac", Quantity=1.0, Quantity_sold=1.0, Unit_sold="Sac", Value_sold=100.0),
        ]
    ).set_index(["t", "v", "i", "plot_id", "j", "u"])
    kg_orig = pd.Series([10.0, 100.0], index=swap_rows.index)
    kg_swapped = kg_orig.swaplevel("v", "i").iloc[::-1]
    got_swap = T.median_price_valuation(swap_rows, ["v"], kg_qty=kg_swapped, threshold=1)
    np.testing.assert_allclose(got_swap["_unit_price"].to_numpy(), [10.0, 1.0])

    dup_swap_rows = pd.concat([swap_rows, swap_rows])
    dup_kg_swapped = pd.concat([kg_orig, kg_orig]).swaplevel("v", "i").iloc[::-1]
    with pytest.raises(ValueError, match="duplicate index keys"):
        T.median_price_valuation(dup_swap_rows, ["v"], kg_qty=dup_kg_swapped, threshold=1)

    # Country + pooled/mixed-currency Series on lorenz_curve('Uganda', value=series)
    pooled_ser = pd.Series(
        [100.0, 200.0],
        index=pd.MultiIndex.from_tuples(
            [("Uganda", WAVE, "h1", "Rice"), ("Ethiopia", WAVE, "h2", "Rice")],
            names=["country", "t", "i", "j"],
        ),
        name="Expenditure",
    )
    with pytest.raises(ValueError, match="carries rows for"):
        visualizations.lorenz_curve("Uganda", value=pooled_ser, per="household", weights=False)

    mixed_curr_ser = pd.Series(
        [100.0, 200.0],
        index=pd.MultiIndex.from_tuples(
            [(WAVE, "h1", "Rice", "UGX"), (WAVE, "h2", "Rice", "ETB")],
            names=["t", "i", "j", "currency"],
        ),
        name="Expenditure",
    )
    with pytest.raises(ValueError, match="cannot pool multiple currencies"):
        visualizations.lorenz_curve("Uganda", value=mixed_curr_ser, per="household", weights=False)

    # Empty country-bearing asset_index preserves ['country', 't', 'i'] index names on both pool_countries modes
    no_var_assets = pd.concat(
        {"BFA": _assets(1.0).assign(Quantity=0.0), "CIV": _assets(2.0).assign(Quantity=0.0)},
        names=["country"],
    )
    empty_sep_ai = T.asset_index(no_var_assets, pool_countries=False)
    empty_pool_ai = T.asset_index(no_var_assets, pool_countries=True)
    assert empty_sep_ai.empty and list(empty_sep_ai.index.names) == ["country", "t", "i"]
    assert empty_pool_ai.empty and list(empty_pool_ai.index.names) == ["country", "t", "i"]

    # All-null 't' long frame keeps observations rather than dropping everything on groupby(dropna=True)
    all_null_t_long = pd.DataFrame(
        {
            "t": [pd.NA, pd.NA],
            "i": ["h1", "h2"],
            "j": ["Rice", "Rice"],
            "Expenditure": [100.0, 300.0],
        }
    ).set_index(["t", "i", "j"])
    ax_null_t = visualizations.lorenz_curve(all_null_t_long, per="household", weights=False)
    assert "2 households" in " ".join(t.get_text() for t in ax_null_t.figure.texts + ax_null_t.texts)
    plt.close(ax_null_t.figure)

    # 7. R4 regressions: GhanaLSS multi-wave Series (redenomination GHC vs GHS), categorical int wave labels,
    #    deterministic full-SVD asset_index at 550x60 (exact equality), and empty asset_index column 'i' parity.
    gha_ser = pd.Series(
        [100.0, 250.0, 120.0, 400.0],
        index=pd.MultiIndex.from_tuples(
            [
                ("2005-06", "h1"),
                ("2005-06", "h2"),
                ("2016-17", "h1"),
                ("2016-17", "h2"),
            ],
            names=["t", "i"],
        ),
        name="Expenditure",
    )
    with pytest.warns(UserWarning, match="covers 2 waves"):
        ax_gha_latest = visualizations.lorenz_curve("GhanaLSS", value=gha_ser, per="household", weights=False)
    plt.close(ax_gha_latest.figure)

    ax_gha_overlay = visualizations.lorenz_curve(
        "GhanaLSS", wave=["2005-06", "2016-17"], value=gha_ser, per="household", weights=False
    )
    plt.close(ax_gha_overlay.figure)

    # Categorical integer wave labels in _resolve_household_currency_table / _attach_household_currency
    cat_int_t_df = pd.DataFrame(
        {
            "t": pd.Categorical([2018, 2018, 2019, 2019], categories=[2018, 2019]),
            "i": ["h1", "h2", "h1", "h2"],
            "j": ["Rice"] * 4,
            "Expenditure": [100.0, 250.0, 150.0, 350.0],
            "currency": ["USD-real-2017"] * 4,
        }
    ).set_index(["t", "i", "j"])
    ax_cat_int = visualizations.lorenz_curve(cat_int_t_df, wave=["2018", "2019"], per="household", weights=False)
    plt.close(ax_cat_int.figure)

    # 550 households x 60 asset types: exact slice invariance with deterministic full-SVD PCA
    rng = np.random.default_rng(20261227)
    n_hh_big, n_items_big = 550, 60
    big_mat = rng.integers(0, 2, size=(n_hh_big, n_items_big)).astype(float)
    hh_ids_big = [f"hh_{k:04d}" for k in range(n_hh_big)]
    item_ids_big = [f"asset_{m:02d}" for m in range(n_items_big)]
    big_idx = pd.MultiIndex.from_product([[WAVE], hh_ids_big, item_ids_big], names=["t", "i", "j"])
    big_single = pd.DataFrame({"Quantity": big_mat.ravel()}, index=big_idx)
    big_uga_expected = T.asset_index(big_single)
    big_pooled = pd.concat({"Uganda": big_single, "Ethiopia": big_single.copy()}, names=["country"])
    big_got = T.asset_index(big_pooled, pool_countries=False)
    pd.testing.assert_frame_equal(big_got.xs("Uganda", level="country"), big_uga_expected, check_exact=True)

    # Empty country-bearing asset_index indexed by ('country', 't', 'j') with data column 'i'
    empty_col_i = pd.DataFrame(
        {"Quantity": [0.0, 0.0], "i": ["x", "y"]},
        index=pd.MultiIndex.from_tuples([("BFA", WAVE, "Radio"), ("CIV", WAVE, "Radio")], names=["country", "t", "j"]),
    )
    e_sep = T.asset_index(empty_col_i, pool_countries=False)
    e_pool = T.asset_index(empty_col_i, pool_countries=True)
    assert list(e_sep.index.names) == ["country", "t"]
    assert list(e_pool.index.names) == ["country", "t"]

    # Unselected older wave mixing currencies within a household does not block default wave=None Series Lorenz
    unselected_old_mixed = pd.Series(
        [50.0, 60.0, 100.0, 300.0],
        index=pd.MultiIndex.from_tuples(
            [
                ("2015-16", "h1", "Rice", "UGX"),
                ("2015-16", "h1", "Beans", "USD"),
                ("2018-19", "h1", "Rice", "UGX"),
                ("2018-19", "h2", "Rice", "UGX"),
            ],
            names=["t", "i", "j", "currency"],
        ),
        name="Expenditure",
    )
    with pytest.warns(UserWarning, match="covers 2 waves"):
        ax_old_mixed = visualizations.lorenz_curve("Uganda", value=unselected_old_mixed, per="household", weights=False)
    plt.close(ax_old_mixed.figure)
    with pytest.raises(ValueError, match="mix multiple currencies"):
        visualizations.lorenz_curve("Uganda", wave="2015-16", value=unselected_old_mixed, per="household", weights=False)

    # 8. R8 regressions:
    # (a) asset_index with opposite unordered Categorical 'j' orders and zero asset-count correlation
    from types import SimpleNamespace

    patterns = [(0, 0)] * 2 + [(0, 1)] * 8 + [(1, 0)] * 8 + [(1, 1)] * 2
    rows_cat_a, rows_cat_b = [], []
    for k, (x0, x1) in enumerate(patterns):
        rows_cat_a.append(("2020", f"h{k:02d}", "ItemA", float(x0)))
        rows_cat_a.append(("2020", f"h{k:02d}", "ItemB", float(x1)))
        rows_cat_b.append(("2020", f"h{k:02d}", "ItemB", float(x1)))
        rows_cat_b.append(("2020", f"h{k:02d}", "ItemA", float(x0)))
    df_cat_a = pd.DataFrame(rows_cat_a, columns=["t", "i", "j", "Quantity"])
    df_cat_a["j"] = pd.Categorical(df_cat_a["j"], categories=["ItemA", "ItemB"], ordered=False)
    df_cat_a = df_cat_a.set_index(["t", "i", "j"])
    df_cat_b = pd.DataFrame(rows_cat_b, columns=["t", "i", "j", "Quantity"])
    df_cat_b["j"] = pd.Categorical(df_cat_b["j"], categories=["ItemB", "ItemA"], ordered=False)
    df_cat_b = df_cat_b.set_index(["t", "i", "j"])

    ai_ab = T.asset_index(pd.concat({"Mali": df_cat_a, "Niger": df_cat_b}, names=["country"]), pool_countries=False)
    ai_ba = T.asset_index(pd.concat({"Niger": df_cat_b, "Mali": df_cat_a}, names=["country"]), pool_countries=False)
    pd.testing.assert_frame_equal(ai_ab.xs("Mali", level="country"), ai_ba.xs("Mali", level="country"), check_exact=True)
    pd.testing.assert_frame_equal(ai_ab.xs("Niger", level="country"), ai_ba.xs("Niger", level="country"), check_exact=True)
    ai_pool_ab = T.asset_index(pd.concat({"Mali": df_cat_a, "Niger": df_cat_b}, names=["country"]), pool_countries=True)
    ai_pool_ba = T.asset_index(pd.concat({"Niger": df_cat_b, "Mali": df_cat_a}, names=["country"]), pool_countries=True)
    pd.testing.assert_frame_equal(ai_pool_ab.xs("Mali", level="country"), ai_pool_ba.xs("Mali", level="country"), check_exact=True)

    # (b) Pooled geo= passed alongside country-less df: slices by df.attrs['country'] or refuses when ambiguous
    from lsms_library._pooled import UnmatchedCountryWarning

    mali_food_rows = (
        [
            ("2020", "v1", "h_prod", "Rice", "Kg", "produced", 1.0, np.nan),
            ("2020", "v1", "h_gap", "Rice", "Kg", "purchased", 1.0, np.nan),
        ]
        + [("2020", "v2", f"d{k}", "Rice", "Kg", "purchased", 1.0, 10.0) for k in range(12)]
        + [("2020", "v3", f"s{k}", "Rice", "Kg", "purchased", 1.0, 50.0) for k in range(20)]
    )
    mali_fa = pd.DataFrame(
        mali_food_rows, columns=["t", "v", "i", "j", "u", "s", "Quantity", "Expenditure"]
    ).set_index(["t", "v", "i", "j", "u", "s"])
    geo_mn = pd.DataFrame(
        {"Region": ["R_Mali", "R_Mali", "R_Mali_South", "R_Niger_1", "R_Niger_2", "R_Niger_South"]},
        index=pd.MultiIndex.from_tuples(
            [
                ("Mali", "2020", "v1"),
                ("Mali", "2020", "v2"),
                ("Mali", "2020", "v3"),
                ("Niger", "2020", "v1"),
                ("Niger", "2020", "v2"),
                ("Niger", "2020", "v3"),
            ],
            names=["country", "t", "v"],
        ),
    )
    geo_nm = pd.concat([geo_mn.iloc[3:], geo_mn.iloc[:3]])
    for val_mode, target_row in (("median_price", 0), ("purchase_gap_median", 1)):
        with pytest.raises(ValueError, match="geo= holds multiple countries"):
            T.food_acquired_valued(mali_fa.copy(), val_mode, geo=geo_mn)
        mali_fa_attr = mali_fa.copy()
        mali_fa_attr.attrs["country"] = "Mali"
        out_mn = T.food_acquired_valued(mali_fa_attr, val_mode, geo=geo_mn)
        out_nm = T.food_acquired_valued(mali_fa_attr, val_mode, geo=geo_nm)
        assert np.isclose(float(out_mn["Expenditure"].iloc[target_row]), 10.0)
        assert np.isclose(float(out_nm["Expenditure"].iloc[target_row]), 10.0)
        togo_fa_attr = mali_fa.copy()
        togo_fa_attr.attrs["country"] = "Togo"
        with pytest.warns(UnmatchedCountryWarning, match="no rows for 'Togo'"):
            out_togo = T.food_acquired_valued(togo_fa_attr, val_mode, geo=geo_mn)
        assert np.isclose(float(out_togo["Expenditure"].iloc[target_row]), 50.0)

    # (c) Country-table Lorenz route (default value=None and named value='food_expenditures') rejects mixed currencies
    import lsms_library as ll

    mixed_fe_tbl = pd.DataFrame(
        {"Expenditure": [100.0, 200.0]},
        index=pd.MultiIndex.from_tuples(
            [("2020", "h1", "Rice", "UGX"), ("2020", "h2", "Rice", "USD")],
            names=["t", "i", "j", "currency"],
        ),
    )
    fake_country = type(
        "_StubCountry",
        (ll.Country,),
        {
            "waves": ["2020"],
            "data_scheme": ["food_expenditures"],
            "__init__": lambda self: setattr(self, "name", "Uganda"),
            "food_expenditures": lambda self, **kw: mixed_fe_tbl.copy(),
            "sample": lambda self: pd.DataFrame({"weight": [1.0, 1.0]}, index=pd.MultiIndex.from_tuples([("h1", "2020"), ("h2", "2020")], names=["i", "t"])),
        },
    )()
    for v_arg in (None, "food_expenditures"):
        with pytest.raises(ValueError, match="cannot pool multiple currencies"):
            visualizations.lorenz_curve(fake_country, value=v_arg, per="household", weights=False)

    # (d) Excluded country with mixed-currency household does NOT block by=('country', ['Mali', 'Niger'])
    three_ctry_long = pd.DataFrame(
        {
            "country": ["Mali", "Mali", "Niger", "Niger", "Uganda", "Uganda"],
            "t": ["2018-19"] * 6,
            "i": ["h1", "h2", "h1", "h2", "h1", "h1"],
            "j": ["Rice", "Rice", "Rice", "Rice", "Rice", "Beans"],
            "Expenditure": [100.0, 300.0, 150.0, 400.0, 50.0, 60.0],
            "currency": ["XOF", "XOF", "XOF", "XOF", "UGX", "USD"],
        }
    ).set_index(["country", "t", "i", "j"])
    ax_excl_ctry = visualizations.lorenz_curve(
        three_ctry_long, by=("country", ["Mali", "Niger"]), per="household", weights=False
    )
    plt.close(ax_excl_ctry.figure)

    # 9. R9 & R10 regressions:
    # (a) 4-household and 6-household identity-matrix asset_index (plus mixed int 1 vs str '1' keys)
    #     with opposing unordered Categorical household IDs 'i' and item IDs 'j'
    for hh_order_a in (["a", "b", "c", "d"], ["a", "b", "c", "d", "e", "f"], [1, "1", 2, "2", 3, "3"]):
        hh_order_b = list(reversed(hh_order_a))
        items_k = [1, "1", 2, "2", 3, "3"][: len(hh_order_a)] if isinstance(hh_order_a[0], int) else [f"item{m}" for m in range(len(hh_order_a))]
        items_k_rev = list(reversed(items_k))
        rows_i_a, rows_i_b = [], []
        for r_idx, hh_lbl in enumerate(hh_order_a):
            for c_idx, it_lbl in enumerate(items_k):
                val = 1.0 if r_idx == c_idx else 0.0
                rows_i_a.append(("2020", hh_lbl, it_lbl, val))
        for hh_lbl in hh_order_b:
            orig_r = next(idx for idx, x in enumerate(hh_order_a) if type(x) is type(hh_lbl) and x == hh_lbl)
            for it_lbl in items_k_rev:
                orig_c = next(idx for idx, x in enumerate(items_k) if type(x) is type(it_lbl) and x == it_lbl)
                val = 1.0 if orig_r == orig_c else 0.0
                rows_i_b.append(("2020", hh_lbl, it_lbl, val))
        df_ia = pd.DataFrame(rows_i_a, columns=["t", "i", "j", "Quantity"])
        df_ia["i"] = pd.Categorical(df_ia["i"], categories=hh_order_a, ordered=False)
        df_ia["j"] = pd.Categorical(df_ia["j"], categories=items_k, ordered=False)
        df_ia = df_ia.set_index(["t", "i", "j"])
        df_ib = pd.DataFrame(rows_i_b, columns=["t", "i", "j", "Quantity"])
        df_ib["i"] = pd.Categorical(df_ib["i"], categories=hh_order_b, ordered=False)
        df_ib["j"] = pd.Categorical(df_ib["j"], categories=items_k_rev, ordered=False)
        df_ib = df_ib.set_index(["t", "i", "j"])

        for p_mode in (False, True):
            got_i_mn = T.asset_index(pd.concat({"Mali": df_ia, "Niger": df_ib}, names=["country"]), pool_countries=p_mode)
            got_i_nm = T.asset_index(pd.concat({"Niger": df_ib, "Mali": df_ia}, names=["country"]), pool_countries=p_mode)
            for c_name in ("Mali", "Niger"):
                s_mn = got_i_mn.xs(c_name, level="country")
                s_nm = got_i_nm.xs(c_name, level="country")
                map_mn = {(row_k[0], type(row_k[1]).__name__, str(row_k[1])): float(v) for row_k, v in s_mn["Asset_index"].items()}
                map_nm = {(row_k[0], type(row_k[1]).__name__, str(row_k[1])): float(v) for row_k, v in s_nm["Asset_index"].items()}
                assert map_mn == map_nm

    # (b) Empty pooled food_expenditures_from_acquired with multi-country geo preserves valuation_geo_levels,
    #     1-level malformed geo raises "(t, v)" ValueError, and array-valued df.attrs never raises ambiguous truth value
    empty_pooled_fa = pd.concat({"Mali": mali_fa, "Niger": mali_fa}, names=["country"]).iloc[:0]
    for v_m, b_m in (("median_price", "total"), ("purchase_gap_median", "purchased")):
        empty_fe = T.food_expenditures_from_acquired(empty_pooled_fa, basis=b_m, valuation=v_m, geo=geo_mn)
        assert empty_fe.empty
        assert empty_fe.attrs["valuation_geo_levels"] == ["v", "Region"]

    bad_1lvl_geo = pd.DataFrame({"Region": ["R1"]}, index=pd.Index(["Mali"], name="country"))
    with pytest.raises(ValueError, match=r"geo= must be indexed by \(t, v\)"):
        T.food_acquired_valued(mali_fa.copy(), "median_price", geo=bad_1lvl_geo)

    legacy_fa = mali_fa.reset_index("u").rename(columns={"Expenditure": "value_purchase"})
    legacy_fa.attrs["country"] = "Mali"
    legacy_fa.attrs["arr_meta"] = np.array([1, 2, 3])
    out_arr = T.food_acquired_valued(legacy_fa, "median_price", geo=geo_mn)
    assert np.isclose(float(out_arr["Expenditure"].iloc[0]), 10.0)
    out_fe_arr = T.food_expenditures_from_acquired(legacy_fa, basis="total", valuation="median_price", geo=geo_mn)
    assert not out_fe_arr.empty
