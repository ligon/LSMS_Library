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


def test_all_public_transformations_covered_by_collision_suite():
    """Every public function in lsms_library.transformations is exercised or accounted for."""
    public = {
        name
        for name, fn in vars(T).items()
        if inspect.isfunction(fn)
        and fn.__module__ == T.__name__
        and not name.startswith("_")
    }
    covered = (
        {name.split("_")[0] for name in ()}
        | {
            "roster_to_characteristics",
            "food_expenditures_from_acquired",
            "food_quantities_from_acquired",
            "food_prices_from_acquired",
            "harvest_kg",
            "yield_kg",
            "total_labor_days",
            "total_family_labor_days",
            "total_hired_labor_days",
            "nitrogen_kg",
            "seed_kg",
            "tlu",
            "livestock_engaged",
            "dependency_ratio",
            "rcsi",
            "rcsi_phase",
            "farm_size",
            "nb_plots",
            "gross_crop_revenue",
            "livestock_sales_value",
            "hdds",
            "fcs",
            "fertilizer_rate",
            "crop_diversity",
            "asset_index",
            "food_kg_factors",
            "food_acquired_valued",
            "harvest_kg_factors",
            "sold_kg_factors",
            "median_price_valuation",
            "anthropometry_zscores",
        }
        | NON_POOLING_PUBLIC_TRANSFORMS
    )
    assert public == covered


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
    )

    # Country-less input with attrs['country'] never fabricates a country index level
    single_with_attr = [f.copy() for f in _single(makers, "BFA")]
    for f in single_with_attr:
        f.attrs["country"] = "BFA"
    single_out = fn(*single_with_attr)
    assert "country" not in single_out.index.names


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("spec_name, spec", sorted(ROW_SPECS.items()))
@pytest.mark.parametrize("axis", ["index", "column"])
def test_row_transforms_match_independent_slices_and_preserve_index(spec_name, spec, axis):
    makers, fn = spec
    pooled = _pool(makers, order=("BFA", "GHA-LSS"))
    inputs = [f.reset_index("country") for f in pooled] if axis == "column" else pooled

    got = fn(*inputs)
    assert got.index.equals(inputs[0].index), spec_name

    for c in ("BFA", "GHA-LSS"):
        want_c = fn(*_single(makers, c))
        if axis == "index":
            got_c = got.xs(c, level="country")
        else:
            mask = (inputs[0]["country"] == c).to_numpy()
            got_c = got.iloc[mask]
        pd.testing.assert_frame_equal(got_c, want_c)


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize(
    "spec_name, spec",
    sorted({**REDUCER_SPECS, **ROW_SPECS}.items()),
)
@pytest.mark.parametrize("axis", ["index", "column"])
def test_null_country_label_is_refused(spec_name, spec, axis):
    makers, fn = spec
    frames = [f.reset_index("country") for f in _pool(makers)]
    frames[0].iloc[0, frames[0].columns.get_loc("country")] = None
    if axis == "index":
        frames = [f.set_index("country", append=True) for f in frames]
    with pytest.raises(ValueError, match="non-null"):
        fn(*frames)


def test_rcsi_phase_ignores_country_column_when_selecting_score():
    scored = T.rcsi(_pool(_coping)[0])
    as_col = scored.reset_index("country")
    assert as_col.columns[0] == "country"
    got = T.rcsi_phase(as_col)
    want = T.rcsi_phase(scored).reset_index("country", drop=True)
    pd.testing.assert_series_equal(got, want)


def test_median_price_valuation_single_country_slice_uses_country_unit_kg():
    crop_eth = _crop(10.0)
    pooled = pd.concat({"Ethiopia": crop_eth}, names=["country"])
    pooled.attrs["unit_kg"] = {"Ethiopia": {"sac": 100.0}, "Other": {"sac": 45.0}}
    sliced = pooled.loc[["Ethiopia"]]
    sliced.attrs = {"unit_kg": pooled.attrs["unit_kg"]}  # no scalar attrs['country']
    got = T.median_price_valuation(sliced, ["v"], threshold=2)
    ref_in = crop_eth.copy()
    ref_in.attrs = {"country": "Ethiopia", "unit_kg": pooled.attrs["unit_kg"]}
    want = T.median_price_valuation(ref_in, ["v"], threshold=2)
    pd.testing.assert_frame_equal(got.droplevel("country"), want)


# ---------------------------------------------------------------------------
# D4: pool_countries=True opt-ins on cross-household estimators
# ---------------------------------------------------------------------------

def test_food_kg_factors_pool_countries_cancels_currency_and_pools_container_mass():
    """Two countries with different currency scales (1000 vs 6) share a 50 kg 'Sac'.

    Give each country only 3 purchase reports (below min_reports=5 alone when pooled by wave,
    or with min_reports=3 across two distinct waves/countries) and verify that
    pool_countries=True cancels each country's local currency per (country, t, item)
    and recovers 50.0 kg/Sac without currency contamination.
    """
    def _small_food(scale: float) -> pd.DataFrame:
        rows = []
        for h in range(6):
            base = dict(t=WAVE, v="100", i=f"10000{h}")
            # Baseline Kg purchases (6 reports >= min_baseline=5)
            rows.append(
                dict(
                    base, j="Rice", u="Kg", s="purchased",
                    Quantity=2.0, Expenditure=2.0 * scale,
                )
            )
            # Only 3 Sac reports per country (< min_reports=5 if min_reports=5 in single wave;
            # with min_reports=3 each country qualifies at 50 kg/Sac despite 1000 vs 6 currency!)
            if h < 3:
                rows.append(
                    dict(
                        base, j="Rice", u="Sac", s="purchased",
                        Quantity=1.0, Expenditure=50.0 * scale,
                    )
                )
        return pd.DataFrame(rows).set_index(["t", "v", "i", "j", "u", "s"])

    # Country A has 50 kg Sac at 1000 XOF/kg; Country B has NO Kg baseline of its own in wave 2,
    # only 1 unpriced Sac row that borrows the pooled 50 kg/Sac factor under pool_countries=True!
    a = _small_food(1000.0)
    b = pd.DataFrame(
        [
            dict(t="2020-21", v="100", i="100000", j="Rice", u="Kg", s="purchased",
                 Quantity=1.0, Expenditure=6.0),
            dict(t="2020-21", v="100", i="100000", j="Rice", u="Sac", s="produced",
                 Quantity=2.0, Expenditure=np.nan),
        ]
    ).set_index(["t", "v", "i", "j", "u", "s"])
    pooled = pd.concat({"BFA": a, "GHA-LSS": b}, names=["country"])

    separate = T.food_kg_factors(pooled, min_reports=3, pool_countries=False)
    assert np.isnan(
        float(separate.loc[("GHA-LSS", "2020-21", "100", "100000", "Rice", "Sac", "produced"), "kg_per_unit"])
    )

    shared = T.food_kg_factors(pooled, min_reports=3, pool_countries=True)
    val = float(
        shared.loc[("GHA-LSS", "2020-21", "100", "100000", "Rice", "Sac", "produced"), "kg_per_unit"]
    )
    assert np.isclose(val, 50.0)

    # Also works when country is a column and preserves input index
    as_col = pooled.reset_index("country")
    shared_col = T.food_kg_factors(as_col, min_reports=3, pool_countries=True)
    assert shared_col.index.equals(as_col.index)
    assert np.isclose(shared_col["kg_per_unit"].to_numpy(), shared["kg_per_unit"].to_numpy(), equal_nan=True).all()


def test_food_acquired_valued_pool_countries_keeps_households_and_clusters_apart():
    """Under pool_countries=True, own_price and sub-national v stay country-scoped while national pools."""
    # Common currency (e.g. XOF across BFA & CIV):
    # BFA h0 buys Rice in Kg at 400 XOF and has no produced row;
    # CIV h0 (same t, v='100', i='100000'!) only has produced Rice in Kg and NO purchase in CIV.
    rows_bfa = [
        dict(t=WAVE, v="100", i=f"10000{h}", j="Rice", u="Kg", s="purchased",
             Quantity=1.0, Expenditure=400.0)
        for h in range(4)
    ]
    rows_civ = [
        dict(t=WAVE, v="100", i="100000", j="Rice", u="Kg", s="produced",
             Quantity=3.0, Expenditure=np.nan),
    ]
    bfa = pd.DataFrame(rows_bfa).set_index(["t", "v", "i", "j", "u", "s"])
    civ = pd.DataFrame(rows_civ).set_index(["t", "v", "i", "j", "u", "s"])
    pooled = pd.concat({"BFA": bfa, "CIV": civ}, names=["country"])

    # 1. own_price under pool_countries=True MUST NOT treat BFA's (100, 100000) as CIV's own household!
    own_pooled = T.food_acquired_valued(pooled, "own_price", pool_countries=True)
    assert own_pooled.xs("CIV", level="country")["ValuationSource"].iloc[0] == "none"

    # 2. median_price under threshold=10 (so BFA's 4 rows in v='100' don't clear v threshold=10,
    #    falling through to national): default pool_countries=False leaves CIV unvalued ('none'),
    #    whereas pool_countries=True values CIV from the cross-country fallback at 400 * 3 = 1200!
    med_sep = T.food_acquired_valued(pooled, "median_price", threshold=10, pool_countries=False)
    assert med_sep.xs("CIV", level="country")["ValuationSource"].iloc[0] == "none"

    med_pool = T.food_acquired_valued(pooled, "median_price", threshold=10, pool_countries=True)
    civ_row = med_pool.xs("CIV", level="country").iloc[0]
    assert civ_row["ValuationSource"] == "median_price"
    assert np.isclose(civ_row["Expenditure"], 1200.0)


def test_median_price_valuation_pool_countries_scopes_clusters_and_pools_fallback():
    bfa = pd.DataFrame(
        [
            dict(t=WAVE, v="100", i=f"10000{h}", plot_id="p1", j="Maize", u="Kg",
                 Quantity=2.0, Quantity_sold=1.0, Unit_sold="Kg", Value_sold=300.0)
            for h in range(4)
        ]
    ).set_index(["t", "v", "i", "plot_id", "j", "u"])
    # CIV shares v='100', has 4 sales at 500 on Maize (clears threshold=3 in its OWN v='100'!),
    # plus 1 unsold Millet row that has no CIV donors at all (only BFA has a Millet donor at 700).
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
    # Maize in BFA v='100' stays 300/kg and CIV v='100' stays 500/kg (clusters did NOT merge!)
    assert np.isclose(
        float(shared.loc[("BFA", WAVE, "100", "100000", "p1", "Maize", "Kg"), "_unit_price"]),
        300.0,
    )
    assert np.isclose(
        float(shared.loc[("CIV", WAVE, "100", "100000", "p1", "Maize", "Kg"), "_unit_price"]),
        500.0,
    )
    # Unsold CIV Millet borrows BFA's 700/kg at the cross-country fallback (2 kg * 700 = 1400)
    assert np.isclose(
        float(shared.loc[("CIV", WAVE, "100", "100000", "p2", "Millet", "Kg"), "Value"]),
        1400.0,
    )


def test_asset_index_pool_countries_keeps_colliding_households_distinct():
    pooled = _pool(_assets)[0]  # 14 colliding (t, i) households in BFA (Quantity) & GHA-LSS (Value)
    sep = T.asset_index(pooled, pool_countries=False)
    out = T.asset_index(pooled, pool_countries=True)
    assert out.index.names == ["country", "t", "i"]
    assert len(out) == 28  # 14 BFA + 14 GHA-LSS, zero households merged!
    assert np.isclose(float(out["Asset_index"].mean()), 0.0, atol=1e-10)
    assert not out.equals(sep)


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

def test_lorenz_curve_by_country_preserves_colliding_households_on_long_and_hh_frames():
    mpl = pytest.importorskip("matplotlib")
    mpl.use("Agg")
    import matplotlib.pyplot as plt

    pooled_food = pd.concat(
        {
            "BFA": _food(1000.0).assign(currency="XOF").set_index("currency", append=True),
            "GHA-LSS": _food(6.0).assign(currency="GHS").set_index("currency", append=True),
        },
        names=["country"],
    )
    # 1. Item-grain Feature('food_expenditures')-shaped frame with by='country' succeeds
    #    despite colliding (t, i) and distinct per-country currencies (each curve is its own currency).
    ax1 = visualizations.lorenz_curve(
        pooled_food[["Expenditure"]], per="household", weights=False, by="country"
    )
    labels1 = [line.get_label() for line in ax1.lines if not line.get_label().startswith("_")]
    assert len(labels1) == 2
    assert any(lbl.startswith("BFA,") for lbl in labels1)
    assert any(lbl.startswith("GHA-LSS,") for lbl in labels1)
    plt.close(ax1.figure)

    # 2. Household-grain frame with colliding (t, i) across countries + by='country'
    hh_bfa = pd.DataFrame(
        {"t": WAVE, "i": [f"10000{h}" for h in range(6)], "Expenditure": [100.0 * (h + 1) for h in range(6)], "size": 4}
    ).set_index(["t", "i"])
    hh_gha = pd.DataFrame(
        {"t": WAVE, "i": [f"10000{h}" for h in range(6)], "Expenditure": [10.0 * (h + 1) ** 2 for h in range(6)], "size": 3}
    ).set_index(["t", "i"])
    hh_pooled = pd.concat({"BFA": hh_bfa, "GHA-LSS": hh_gha}, names=["country"])

    ax2 = visualizations.lorenz_curve(hh_pooled, weights=False, by="country")
    labels2 = [line.get_label() for line in ax2.lines if not line.get_label().startswith("_")]
    assert len(labels2) == 2
    plt.close(ax2.figure)


def test_lorenz_curve_refuses_mixed_currencies_and_supports_common_numeraire_pooling():
    mpl = pytest.importorskip("matplotlib")
    mpl.use("Agg")
    import matplotlib.pyplot as plt

    hh_a = pd.DataFrame(
        {"t": WAVE, "i": [f"10000{h}" for h in range(5)], "Expenditure": [10.0 * (h + 1) for h in range(5)]}
    ).set_index(["t", "i"])
    hh_b = pd.DataFrame(
        {"t": WAVE, "i": [f"10000{h}" for h in range(5)], "Expenditure": [50.0 * (h + 1) for h in range(5)]}
    ).set_index(["t", "i"])

    # Mixed currencies ('UGX' vs 'XOF') refused even under pool_countries=True
    mixed = pd.concat(
        {
            "Uganda": hh_a.assign(currency="UGX"),
            "Mali": hh_b.assign(currency="XOF"),
        },
        names=["country"],
    )
    with pytest.raises(ValueError, match="multiple currencies"):
        visualizations.lorenz_curve(mixed, per="household", weights=False, pool_countries=True)

    # Even on a country-less frame, mixing currencies on one curve raises ValueError
    single_mixed = pd.DataFrame(
        {
            "t": [WAVE, WAVE, WAVE],
            "i": ["h1", "h2", "h3"],
            "Expenditure": [100.0, 200.0, 300.0],
            "currency": ["UGX", "XOF", "UGX"],
        }
    ).set_index(["t", "i"])
    with pytest.raises(ValueError, match="multiple currencies"):
        visualizations.lorenz_curve(single_mixed, per="household", weights=False)

    # Missing currency column under pool_countries=True on multi-country frame is refused
    no_curr = pd.concat({"Uganda": hh_a, "Mali": hh_b}, names=["country"])
    with pytest.raises(ValueError, match="currency"):
        visualizations.lorenz_curve(no_curr, per="household", weights=False, pool_countries=True)

    # Shared converted currency ('USD-real-2017') under pool_countries=True draws all 10 distinct
    # (country, i, t) households without merging colliding (t, i)!
    usd = pd.concat(
        {
            "Uganda": hh_a.assign(currency="USD-real-2017"),
            "Mali": hh_b.assign(currency="USD-real-2017"),
        },
        names=["country"],
    )
    ax = visualizations.lorenz_curve(usd, per="household", weights=False, pool_countries=True)
    fig_texts = " ".join(t.get_text() for t in ax.figure.texts + ax.texts)
    assert "10 households" in fig_texts
    plt.close(ax.figure)


def test_charts_refuse_null_country_labels():
    mpl = pytest.importorskip("matplotlib")
    mpl.use("Agg")

    r = _pool(_roster)[0].reset_index("country")
    r.iloc[0, r.columns.get_loc("country")] = None
    with pytest.raises(ValueError, match="non-null"):
        visualizations.population_pyramid(r, weights=False, by="country")

    f = _pool(_food)[0].reset_index("country")
    f.iloc[0, f.columns.get_loc("country")] = None
    with pytest.raises(ValueError, match="non-null"):
        visualizations.lorenz_curve(f, per="household", weights=False, by="country")
