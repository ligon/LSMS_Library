"""Unimported read-only diagnostic audit for GH #1729 (Guinea-Bissau ``Tonelada`` & ``Litro``).

This module is intentionally **unimported** by all runtime builders (``country.py``,
``transformations.py``, ``ehcvm.py``, ``_build_registry.py``, country modules, and
wave scripts) so that inspecting ``Guinea-Bissau``'s Portuguese unit mass routes
moves zero cache hashes and leaves all served tables unchanged.

Scope (GH #1729):
- **Part A — ``plot_inputs`` (``2018-19`` & ``2021-22`` ``s16b`` / ``s16a``)**:
  - Complete ``input x unit`` breakdown across all three unit columns
    (``u`` / ``s16bq03b``, ``Unit_purchased`` / ``s16bq09b``,
    ``Unit_received_as_gift`` / ``s16bq07b``) for both waves.
  - ``#1482`` tonne-dominance adjudication of every ``'Tonelada'`` row using
    same-wave ``'Quilograma'`` / ``'Litro'`` purchase unit values, same-row
    cross-side unit checks, and ``s16a`` farmer-estimated cultivated plot area.
  - Characterization of ``'Litro'`` across seeds, phytosanitary products,
    organic manure, and inorganic fertilizers (``Urea``, ``Phosphate``,
    ``NPK``, ``DAP``).
  - Exact ``transformations.nitrogen_kg`` counterfactuals under
    ``Tonelada = 1000 kg`` vs ``excluded`` vs ``1 kg`` and ``Litro = 1 kg``
    (both ``volume_as_mass=True`` and ``volume_as_mass=False``).
- **Part B — ``food_acquired`` & ``food_quantities`` ``'Litro'`` (``2018-19`` & ``2021-22``)**:
  - Re-measurement of current conversion behavior across both wired waves
    (including ``2021-22`` even-integer rounding and ``KEY_ZERO_WITHHELD``).
  - Complete per-item ``j`` breakdown with current ``kg_per_unit`` and
    ``KgFactorSource``, single-wave vs pooled price-ratio anchors,
    ``volume_as_mass=False`` and ``units='iu'`` checks, and exact mass/price
    deltas under direct ``1.0 kg/L`` vs FAO/INFOODS item-specific physical
    densities.

No real household identifiers (``grappe``, ``menage``, or ``i``) are emitted
by any public function; row-level diagnostics use 1-based source file positions
(``record_pos``) only.
"""
from __future__ import annotations

import warnings
from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
import pandas as pd

from . import _food_iu
from . import country as _country_mod
from . import local_tools
from . import transformations as T
from .country import Country
from .paths import countries_root

COUNTRY: str = "Guinea-Bissau"
WAVES: tuple[str, str] = ("2018-19", "2021-22")

RAW_S16B_FILES: dict[str, str] = {
    "2018-19": "s16b_me_gnb2018.dta",
    "2021-22": "s16b_me_gnb2021.dta",
}
RAW_S16A_FILES: dict[str, str] = {
    "2018-19": "s16a_me_gnb2018.dta",
    "2021-22": "s16a_me_gnb2021.dta",
}

SERVED_UNIT_COLS: tuple[str, str, str] = (
    "u",
    "Unit_purchased",
    "Unit_received_as_gift",
)
RAW_UNIT_COLS: tuple[str, str, str] = (
    "s16bq03b",
    "s16bq09b",
    "s16bq07b",
)

ORGANIC_INPUT_CODES: frozenset[int] = frozenset({1, 2})
INORGANIC_INPUT_CODES: frozenset[int] = frozenset({3, 4, 5, 6})
PHYTO_INPUT_CODES: frozenset[int] = frozenset({7, 8, 9, 10})

#: 2021-22 Portuguese inorganic fertilizer labels mapped onto 2018-19's
#: ``harmonize_input`` canonical vocabulary (for counterfactual ``nitrogen_kg``).
HARMONIZE_INPUT_2021_PROPOSAL: dict[str, str] = {
    "Fertilizantes inorgânicos - Ureia": "Urea",
    "Fertilizantes inorgânicos - Fosfatos": "Phosphate",
    "Fertilizantes Inorgânicos - NPK / Fórmula Única": "NPK",
}

#: FAO/INFOODS Density Database (v2.0) reference physical densities (kg/L)
#: for every food item served in ``u == 'Litro'`` across Guinea-Bissau
#: 2018-19 and 2021-22.
FAO_INFOODS_LITRO_DENSITIES: dict[str, float] = {
    # Vegetable oils (~0.92 kg/L)
    "Huile de palme raffinée": 0.92,
    "Huile de soja": 0.92,
    "Huile d'arachide": 0.92,
    "Autres huiles n.d.a. (maïs, huile palmiste, etc.)": 0.92,
    "Óleo de palma vermelho (Citi)": 0.92,
    "Óleo de mancarra refinado": 0.92,
    'Óleo de mancarra "Segal"': 0.92,
    "Óleo de semente de algodão": 0.92,
    # Water, juices, vinegars, beers/wines, infusions, soft drinks, liquid seasoning (~1.00 kg/L)
    "Jus de fruits (orange, bissap, gingembre, jus de cajou,etc.)": 1.00,
    "Sumos de frutas (laranja, ondjo, gengibre, sumo de caju, etc.)": 1.00,
    "Sumos de fruta de pacote (compal,amanhecer, bongo...)": 1.00,
    "Vinaigre de citron": 1.00,
    "Vinaigre /moutarde": 1.00,
    "Outros Vinagres": 1.00,
    "Bières et vins traditionnels (dolo, vin de palme, vin de raphia, vin de cajou, etc.)": 1.00,
    "Bières industrielles": 1.00,
    "Cervejas/vinhos industriais": 1.00,
    "Boissons gazeuses (coca, etc.)": 1.00,
    "Eau minérale/ filtrée": 1.00,
    "Autres tisanes et infusions n.d.a. (quinquelibat, citronelle, etc.)": 1.00,
    "Jus en poudre": 1.00,
    "Arôme (Maggi, Jumbo, etc.)": 1.00,
    # Dairy (fluid milk/yogurt 1.03, evaporated 1.07, sweetened condensed 1.30)
    "Lait frais": 1.03,
    "Leite fresco importado": 1.03,
    "Lait caillé, yaourt": 1.03,
    "Autres produits laitiers": 1.03,
    "Lait concentré non-sucré": 1.07,
    "Lait concentré sucré": 1.30,
    "Leite condensado": 1.30,
    # Honey (~1.42 kg/L)
    "Miel": 1.42,
}

#: Agronomic ceiling (kg/ha) above which a seed application rate in tonnes is
#: physically impossible (typical West African rice/cereal seeding rates are
#: 10–120 kg/ha).
SEED_RATE_IMPLAUSIBLE_KG_PER_HA: float = 500.0
#: Agronomic ceiling (kg/ha) above which organic manure/compost application is
#: flagged as implausibly high (typical smallholder manure rates <= 20 t/ha).
ORGANIC_RATE_IMPLAUSIBLE_KG_PER_HA: float = 25000.0
#: Factor band around same-wave kg median purchase unit value that identifies
#: a nominal ``Tonelada`` purchase as a mis-coded ``Quilograma``.
KG_UV_MATCH_BAND: tuple[float, float] = (0.2, 5.0)


def load_country_u_kg_table() -> dict[str, float]:
    """Read ``Guinea-Bissau/_/categorical_mapping.org::u_kg`` via sanctioned helpers.

    Uses ``Country._categorical_key_column`` rather than positional column
    indexing so key-column resolution matches runtime behavior.
    """
    org_path = countries_root() / COUNTRY / "_" / "categorical_mapping.org"
    table = local_tools.df_from_orgfile(str(org_path), name="u_kg")
    key_col = _country_mod._categorical_key_column(table)
    if key_col is None or "Kg" not in table.columns:
        raise ValueError(f"{COUNTRY} u_kg table missing expected Unit/Kg columns")
    out: dict[str, float] = {}
    for unit_lbl, kg_val in zip(table[key_col], pd.to_numeric(table["Kg"], errors="coerce")):
        if pd.notna(unit_lbl) and pd.notna(kg_val):
            out[str(unit_lbl).strip()] = float(kg_val)
    return out


def classify_s16b_input_code(code: Any) -> str:
    """Classify an EHCVM ``s16bq01`` integer code into agronomic input class."""
    if pd.isna(code):
        return "unknown"
    c = int(float(code))
    if c in ORGANIC_INPUT_CODES:
        return "organic_fertilizer"
    if c in INORGANIC_INPUT_CODES:
        return "inorganic_fertilizer"
    if c in PHYTO_INPUT_CODES:
        return "phytosanitary"
    if c >= 11:
        return "seed"
    return "unknown"


def _is_unit(series: pd.Series, token: str) -> pd.Series:
    return series.astype("string").str.strip().str.lower().eq(token.lower()).fillna(False)


def tabulate_input_by_units(
    df: pd.DataFrame,
    *,
    input_col: str,
    unit_cols: Sequence[str],
    applied_mask: pd.Series | np.ndarray | None = None,
) -> dict[str, pd.DataFrame]:
    """Build complete ``input x unit`` count cross-tabs across every unit column.

    Does not mutate ``df``. Includes ``<NA>`` counts for optional unit columns
    and margin totals (``All``).
    """
    work = df.reset_index() if input_col in (df.index.names or []) or any(
        c in (df.index.names or []) for c in unit_cols
    ) else df
    if applied_mask is not None:
        mask = np.asarray(applied_mask, dtype=bool)
        if len(mask) != len(work):
            raise ValueError("applied_mask length must match df length")
        work = work.iloc[np.flatnonzero(mask)]

    if input_col not in work.columns:
        raise ValueError(f"missing input column {input_col!r}")

    inp = work[input_col].astype("string").fillna("<NA>")
    tabs: dict[str, pd.DataFrame] = {}
    for ucol in unit_cols:
        if ucol not in work.columns:
            raise ValueError(f"missing unit column {ucol!r}")
        uvals = work[ucol].astype("string").fillna("<NA>")
        tabs[ucol] = pd.crosstab(inp, uvals, margins=True)
    return tabs


def same_wave_purchase_unit_values(
    raw_num: pd.DataFrame,
    raw_lbl: pd.DataFrame,
) -> pd.DataFrame:
    """Compute same-wave purchase unit values (XOF / native unit) by ``(code, input, unit)``.

    Restricts to applied (``s16bq02 == 1``), purchased (``s16bq08 == 1``) rows
    with strictly positive ``s16bq09a`` and ``s16bq09c``.
    """
    required = {"s16bq01", "s16bq02", "s16bq08", "s16bq09a", "s16bq09b", "s16bq09c"}
    missing = required - set(raw_num.columns)
    if missing:
        raise ValueError(f"raw_num missing required columns: {sorted(missing)}")
    if len(raw_num) != len(raw_lbl):
        raise ValueError("raw_num and raw_lbl must have identical row counts")

    applied = pd.to_numeric(raw_num["s16bq02"], errors="coerce").eq(1)
    bought = pd.to_numeric(raw_num["s16bq08"], errors="coerce").eq(1)
    qp = pd.to_numeric(raw_num["s16bq09a"], errors="coerce")
    vp = pd.to_numeric(raw_num["s16bq09c"], errors="coerce")
    valid = (applied & bought & (qp > 0) & (vp > 0)).to_numpy(dtype=bool)

    cols = ["input_code", "input_label", "unit_purchased", "count", "min_uv", "median_uv", "mean_uv", "max_uv"]
    if not valid.any():
        return pd.DataFrame(columns=cols)

    pos = np.flatnonzero(valid)
    sub = pd.DataFrame(
        {
            "input_code": pd.to_numeric(raw_num["s16bq01"].iloc[pos], errors="coerce").astype("Int64").to_numpy(),
            "input_label": raw_lbl["s16bq01"].iloc[pos].astype("string").to_numpy(),
            "unit_purchased": raw_lbl["s16bq09b"].iloc[pos].astype("string").to_numpy(),
            "uv": (vp.iloc[pos].to_numpy(dtype=float) / qp.iloc[pos].to_numpy(dtype=float)),
        }
    )
    sub = sub.dropna(subset=["input_code", "unit_purchased"])
    if sub.empty:
        return pd.DataFrame(columns=cols)

    agg = (
        sub.groupby(["input_code", "input_label", "unit_purchased"], observed=True, as_index=False)["uv"]
        .agg(count="count", min_uv="min", median_uv="median", mean_uv="mean", max_uv="max")
        .sort_values(["input_code", "unit_purchased"])
        .reset_index(drop=True)
    )
    return agg


def summarize_hh_plot_area(s16a_num: pd.DataFrame) -> pd.DataFrame:
    """Summarize farmer-estimated cultivated plot area (ha) per ``(grappe, menage)``.

    Uses ``s16aq09a`` converted via ``s16aq09b`` (``1 = Ha``, ``2 = m² / 10000``),
    clamping single-parcel estimates outside ``(0, 1000]`` ha to NA (consistent
    with ``guinea_bissau.plot_features_for_wave``). GPS ``s16aq47`` is kept out
    of the sum because GH #1531 documented mixed/unverified units in ``s16aq47``.
    """
    required = {"grappe", "menage", "s16aq09a", "s16aq09b"}
    missing = required - set(s16a_num.columns)
    if missing:
        raise ValueError(f"s16a_num missing required columns: {sorted(missing)}")

    est_raw = pd.to_numeric(s16a_num["s16aq09a"], errors="coerce")
    est_unit = pd.to_numeric(s16a_num["s16aq09b"], errors="coerce")
    est_ha = est_raw.where(est_unit != 2, est_raw / 10000.0)
    est_ha = est_ha.where((est_ha > 0.0) & (est_ha <= 1000.0))

    has_gps = (
        pd.to_numeric(s16a_num["s16aq45"], errors="coerce").eq(1)
        & pd.to_numeric(s16a_num.get("s16aq47", np.nan), errors="coerce").notna()
        if "s16aq45" in s16a_num.columns
        else pd.Series(False, index=s16a_num.index)
    )

    work = pd.DataFrame(
        {
            "grappe": pd.to_numeric(s16a_num["grappe"], errors="coerce"),
            "menage": pd.to_numeric(s16a_num["menage"], errors="coerce"),
            "est_ha": est_ha.to_numpy(dtype=float),
            "has_gps": has_gps.to_numpy(dtype=bool),
        }
    ).dropna(subset=["grappe", "menage"])

    if work.empty:
        return pd.DataFrame(
            columns=["grappe", "menage", "n_plots", "n_est_plots", "est_ha_sum", "n_gps_plots"]
        )

    return work.groupby(["grappe", "menage"], as_index=False).agg(
        n_plots=("est_ha", "size"),
        n_est_plots=("est_ha", "count"),
        est_ha_sum=("est_ha", "sum"),
        n_gps_plots=("has_gps", "sum"),
    )


def adjudicate_tonelada_rows(
    raw_num: pd.DataFrame,
    raw_lbl: pd.DataFrame,
    s16a_num: pd.DataFrame | None = None,
    *,
    wave: str = "2018-19",
) -> pd.DataFrame:
    """Adjudicate every applied ``s16b`` row carrying ``'Tonelada'`` on any unit column.

    Emits anonymized row diagnostics keyed by 1-based ``record_pos`` (never
    ``grappe`` or ``menage``). Compares each row's quantities, cross-side units,
    purchase unit value against same-wave ``'Quilograma'`` / ``'Litro'`` medians,
    and farmer-estimated cultivated plot area to distinguish genuine metric
    tonnes from mis-coded kilograms, litres, or sacks.
    """
    required = {
        "grappe", "menage", "s16bq01", "s16bq02",
        "s16bq03a", "s16bq03b", "s16bq05", "s16bq07a", "s16bq07b",
        "s16bq08", "s16bq09a", "s16bq09b", "s16bq09c",
    }
    missing = required - set(raw_num.columns)
    if missing:
        raise ValueError(f"raw_num missing required columns: {sorted(missing)}")
    if len(raw_num) != len(raw_lbl):
        raise ValueError("raw_num and raw_lbl must have identical row counts")

    applied = pd.to_numeric(raw_num["s16bq02"], errors="coerce").eq(1)
    u_use_ton = _is_unit(raw_lbl["s16bq03b"], "Tonelada")
    u_pur_ton = _is_unit(raw_lbl["s16bq09b"], "Tonelada")
    u_gft_ton = _is_unit(raw_lbl["s16bq07b"], "Tonelada")
    hit = (applied & (u_use_ton | u_pur_ton | u_gft_ton)).to_numpy(dtype=bool)

    uv_ref = same_wave_purchase_unit_values(raw_num, raw_lbl)
    kg_med_by_code = {
        int(r.input_code): float(r.median_uv)
        for r in uv_ref[uv_ref["unit_purchased"] == "Quilograma"].itertuples(index=False)
    }
    lit_med_by_code = {
        int(r.input_code): float(r.median_uv)
        for r in uv_ref[uv_ref["unit_purchased"] == "Litro"].itertuples(index=False)
    }

    hh_area_map: dict[tuple[float, float], tuple[int, float]] = {}
    if s16a_num is not None:
        hh_area = summarize_hh_plot_area(s16a_num)
        for r in hh_area.itertuples(index=False):
            hh_area_map[(float(r.grappe), float(r.menage))] = (int(r.n_plots), float(r.est_ha_sum))

    out_cols = [
        "wave", "record_pos", "input_code", "input_label", "input_class",
        "tonelada_on_use", "tonelada_on_purchase", "tonelada_on_gift",
        "qty_used", "unit_used", "qty_purchased", "unit_purchased", "value_purchased",
        "qty_gift", "unit_gift",
        "purchase_uv_xof", "same_wave_kg_median_uv", "same_wave_litre_median_uv",
        "implied_xof_per_kg_if_tonne", "implied_xof_per_kg_if_50kg", "implied_xof_per_kg_if_1kg",
        "ratio_purchase_uv_to_kg_median",
        "hh_n_plots", "hh_est_area_ha", "implied_use_kg_per_ha_if_tonne",
        "classification",
    ]
    if not hit.any():
        return pd.DataFrame(columns=out_cols)

    rows: list[dict[str, Any]] = []
    for pos0 in np.flatnonzero(hit):
        rn = raw_num.iloc[pos0]
        rl = raw_lbl.iloc[pos0]
        code = int(float(rn["s16bq01"]))
        inp_lbl = str(rl["s16bq01"])
        inp_cls = classify_s16b_input_code(code)

        q_use = float(rn["s16bq03a"]) if pd.notna(rn["s16bq03a"]) else np.nan
        u_use = str(rl["s16bq03b"]) if pd.notna(rl["s16bq03b"]) else None
        q_pur = float(rn["s16bq09a"]) if pd.notna(rn["s16bq09a"]) else np.nan
        u_pur = str(rl["s16bq09b"]) if pd.notna(rl["s16bq09b"]) else None
        v_pur = float(rn["s16bq09c"]) if pd.notna(rn["s16bq09c"]) else np.nan
        q_gft = float(rn["s16bq07a"]) if pd.notna(rn["s16bq07a"]) else np.nan
        u_gft = str(rl["s16bq07b"]) if pd.notna(rl["s16bq07b"]) else None

        p_uv = v_pur / q_pur if (np.isfinite(q_pur) and q_pur > 0 and np.isfinite(v_pur)) else np.nan
        kg_med = kg_med_by_code.get(code, np.nan)
        lit_med = lit_med_by_code.get(code, np.nan)
        ratio_kg = p_uv / kg_med if (np.isfinite(p_uv) and np.isfinite(kg_med) and kg_med > 0) else np.nan

        n_plots, est_ha = hh_area_map.get((float(rn["grappe"]), float(rn["menage"])), (0, np.nan))
        kg_per_ha_ton = (
            (q_use * 1000.0) / est_ha
            if (bool(u_use_ton.iloc[pos0]) and np.isfinite(q_use) and np.isfinite(est_ha) and est_ha > 0)
            else np.nan
        )

        # Classification ladder (evidence-ordered, never guessing silently)
        on_use = bool(u_use_ton.iloc[pos0])
        on_pur = bool(u_pur_ton.iloc[pos0])
        on_gft = bool(u_gft_ton.iloc[pos0])
        if on_use and not np.isfinite(q_use):
            cls = "missing_quantity_tonne"
        elif (
            on_pur
            and not on_use
            and u_use == "Quilograma"
            and np.isfinite(q_use)
            and np.isfinite(q_pur)
            and np.isclose(q_use, q_pur)
            and np.isfinite(ratio_kg)
            and KG_UV_MATCH_BAND[0] <= ratio_kg <= KG_UV_MATCH_BAND[1]
        ):
            cls = "miscoded_kilogram_purchase_uv"
        elif (
            on_use
            and u_pur == "Quilograma"
            and np.isfinite(q_use)
            and np.isfinite(q_pur)
            and np.isclose(q_use, q_pur)
            and np.isfinite(ratio_kg)
            and KG_UV_MATCH_BAND[0] <= ratio_kg <= KG_UV_MATCH_BAND[1]
        ):
            cls = "miscoded_kilogram_use_vs_purchase"
        elif (
            on_use
            and inp_cls == "phytosanitary"
            and u_pur == "Litro"
            and np.isfinite(q_use)
            and np.isfinite(q_pur)
            and np.isclose(q_use, q_pur)
        ):
            cls = "miscoded_litre_use_vs_purchase"
        elif on_use and inp_cls == "seed":
            if (np.isfinite(kg_per_ha_ton) and kg_per_ha_ton > SEED_RATE_IMPLAUSIBLE_KG_PER_HA) or (
                np.isfinite(q_use) and q_use >= 10.0
            ):
                cls = "implausible_seed_tonne"
            else:
                cls = "unverified_seed_tonne"
        elif on_use and inp_cls == "organic_fertilizer":
            if np.isfinite(kg_per_ha_ton) and kg_per_ha_ton > ORGANIC_RATE_IMPLAUSIBLE_KG_PER_HA:
                cls = "implausible_organic_rate"
            else:
                cls = "plausible_organic_or_ambiguous"
        else:
            cls = "ambiguous_tonne"

        rows.append(
            {
                "wave": wave,
                "record_pos": int(pos0 + 1),
                "input_code": code,
                "input_label": inp_lbl,
                "input_class": inp_cls,
                "tonelada_on_use": on_use,
                "tonelada_on_purchase": on_pur,
                "tonelada_on_gift": on_gft,
                "qty_used": q_use,
                "unit_used": u_use,
                "qty_purchased": q_pur,
                "unit_purchased": u_pur,
                "value_purchased": v_pur,
                "qty_gift": q_gft,
                "unit_gift": u_gft,
                "purchase_uv_xof": p_uv,
                "same_wave_kg_median_uv": kg_med,
                "same_wave_litre_median_uv": lit_med,
                "implied_xof_per_kg_if_tonne": (p_uv / 1000.0) if np.isfinite(p_uv) else np.nan,
                "implied_xof_per_kg_if_50kg": (p_uv / 50.0) if np.isfinite(p_uv) else np.nan,
                "implied_xof_per_kg_if_1kg": p_uv,
                "ratio_purchase_uv_to_kg_median": ratio_kg,
                "hh_n_plots": int(n_plots),
                "hh_est_area_ha": est_ha,
                "implied_use_kg_per_ha_if_tonne": kg_per_ha_ton,
                "classification": cls,
            }
        )

    return pd.DataFrame(rows, columns=out_cols)


def audit_litro_plot_inputs(
    raw_num: pd.DataFrame,
    raw_lbl: pd.DataFrame,
    *,
    wave: str = "2018-19",
) -> dict[str, Any]:
    """Characterize ``'Litro'`` rows across all three unit columns in ``s16b``.

    Returns counts by agronomic input class, counts by input label, and an
    anonymized detail table of every inorganic-fertilizer row carrying
    ``'Litro'`` on any unit column alongside same-wave ``Quilograma`` medians.
    """
    required = {
        "s16bq01", "s16bq02", "s16bq03a", "s16bq03b",
        "s16bq07a", "s16bq07b", "s16bq08", "s16bq09a", "s16bq09b", "s16bq09c",
    }
    missing = required - set(raw_num.columns)
    if missing:
        raise ValueError(f"raw_num missing required columns: {sorted(missing)}")
    if len(raw_num) != len(raw_lbl):
        raise ValueError("raw_num and raw_lbl must have identical row counts")

    applied = pd.to_numeric(raw_num["s16bq02"], errors="coerce").eq(1).to_numpy(dtype=bool)
    pos_app = np.flatnonzero(applied)
    rn = raw_num.iloc[pos_app]
    rl = raw_lbl.iloc[pos_app]

    classes = pd.Series(
        [classify_s16b_input_code(c) for c in rn["s16bq01"]],
        index=rn.index,
        dtype="string",
    )
    labels = rl["s16bq01"].astype("string")

    by_class_rows: list[dict[str, Any]] = []
    for cls in ("inorganic_fertilizer", "organic_fertilizer", "phytosanitary", "seed", "unknown"):
        m_cls = classes.eq(cls).to_numpy(dtype=bool)
        if not m_cls.any():
            continue
        by_class_rows.append(
            {
                "input_class": cls,
                "litro_use": int((_is_unit(rl["s16bq03b"], "Litro").to_numpy() & m_cls).sum()),
                "litro_purchase": int((_is_unit(rl["s16bq09b"], "Litro").to_numpy() & m_cls).sum()),
                "litro_gift": int((_is_unit(rl["s16bq07b"], "Litro").to_numpy() & m_cls).sum()),
            }
        )
    by_class = pd.DataFrame(by_class_rows)

    by_input_rows: list[dict[str, Any]] = []
    for code in sorted(pd.to_numeric(rn["s16bq01"], errors="coerce").dropna().astype(int).unique()):
        m_code = pd.to_numeric(rn["s16bq01"], errors="coerce").eq(code).to_numpy(dtype=bool)
        n_use = int((_is_unit(rl["s16bq03b"], "Litro").to_numpy() & m_code).sum())
        n_pur = int((_is_unit(rl["s16bq09b"], "Litro").to_numpy() & m_code).sum())
        n_gft = int((_is_unit(rl["s16bq07b"], "Litro").to_numpy() & m_code).sum())
        if n_use or n_pur or n_gft:
            lbl_first = str(labels.iloc[np.flatnonzero(m_code)[0]])
            by_input_rows.append(
                {
                    "input_code": int(code),
                    "input_label": lbl_first,
                    "input_class": classify_s16b_input_code(code),
                    "litro_use": n_use,
                    "litro_purchase": n_pur,
                    "litro_gift": n_gft,
                }
            )
    by_input = pd.DataFrame(by_input_rows)

    uv_ref = same_wave_purchase_unit_values(raw_num, raw_lbl)
    kg_med_by_code = {
        int(r.input_code): float(r.median_uv)
        for r in uv_ref[uv_ref["unit_purchased"] == "Quilograma"].itertuples(index=False)
    }

    inorg = pd.to_numeric(raw_num["s16bq01"], errors="coerce").isin(INORGANIC_INPUT_CODES)
    any_lit = (
        _is_unit(raw_lbl["s16bq03b"], "Litro")
        | _is_unit(raw_lbl["s16bq09b"], "Litro")
        | _is_unit(raw_lbl["s16bq07b"], "Litro")
    )
    inorg_hit = (applied & inorg.to_numpy(dtype=bool) & any_lit.to_numpy(dtype=bool))
    inorg_rows: list[dict[str, Any]] = []
    for pos0 in np.flatnonzero(inorg_hit):
        r_n = raw_num.iloc[pos0]
        r_l = raw_lbl.iloc[pos0]
        code = int(float(r_n["s16bq01"]))
        qp = float(r_n["s16bq09a"]) if pd.notna(r_n["s16bq09a"]) else np.nan
        vp = float(r_n["s16bq09c"]) if pd.notna(r_n["s16bq09c"]) else np.nan
        p_uv = vp / qp if (np.isfinite(qp) and qp > 0 and np.isfinite(vp)) else np.nan
        kg_med = kg_med_by_code.get(code, np.nan)
        inorg_rows.append(
            {
                "wave": wave,
                "record_pos": int(pos0 + 1),
                "input_code": code,
                "input_label": str(r_l["s16bq01"]),
                "qty_used": float(r_n["s16bq03a"]) if pd.notna(r_n["s16bq03a"]) else np.nan,
                "unit_used": str(r_l["s16bq03b"]) if pd.notna(r_l["s16bq03b"]) else None,
                "qty_purchased": qp,
                "unit_purchased": str(r_l["s16bq09b"]) if pd.notna(r_l["s16bq09b"]) else None,
                "value_purchased": vp,
                "qty_gift": float(r_n["s16bq07a"]) if pd.notna(r_n["s16bq07a"]) else np.nan,
                "unit_gift": str(r_l["s16bq07b"]) if pd.notna(r_l["s16bq07b"]) else None,
                "purchase_uv_xof": p_uv,
                "same_wave_kg_median_uv": kg_med,
                "ratio_purchase_uv_to_kg_median": (
                    p_uv / kg_med if (np.isfinite(p_uv) and np.isfinite(kg_med) and kg_med > 0) else np.nan
                ),
            }
        )
    inorg_detail = pd.DataFrame(inorg_rows)

    return {
        "wave": wave,
        "total_applied_rows": int(len(rn)),
        "litro_use_total": int(_is_unit(rl["s16bq03b"], "Litro").sum()),
        "litro_purchase_total": int(_is_unit(rl["s16bq09b"], "Litro").sum()),
        "litro_gift_total": int(_is_unit(rl["s16bq07b"], "Litro").sum()),
        "by_class": by_class,
        "by_input": by_input,
        "inorganic_litro_detail": inorg_detail,
    }


def nitrogen_kg_counterfactuals(
    plot_inputs_df: pd.DataFrame,
    *,
    base_unit_kg: Mapping[str, float],
) -> pd.DataFrame:
    """Quantify ``transformations.nitrogen_kg`` sensitivity to ``Tonelada`` & ``Litro`` routes.

    Compares ``excluded`` (baseline ``base_unit_kg``), ``Tonelada=1000``,
    ``Tonelada=1``, ``Litro=1 (volume_as_mass=True)``, ``Litro=1 (volume_as_mass=False)``,
    and ``Tonelada=1000 + Litro=1``. Note that ``Litro=1`` via ``unit_kg`` stays active
    even under ``volume_as_mass=False`` (``transformations._seeded_kg_factors`` contract).
    """
    base = {str(k).lower(): float(v) for k, v in base_unit_kg.items()}
    specs: list[tuple[str, dict[str, float], bool]] = [
        ("baseline_excluded", dict(base), True),
        ("tonelada_1000kg", {**base, "tonelada": 1000.0}, True),
        ("tonelada_1kg", {**base, "tonelada": 1.0}, True),
        ("litro_1kg_vol_true", {**base, "litro": 1.0}, True),
        ("litro_1kg_unit_kg_vol_false", {**base, "litro": 1.0}, False),
        ("tonelada_1000kg_plus_litro_1kg", {**base, "tonelada": 1000.0, "litro": 1.0}, True),
    ]

    records: list[dict[str, Any]] = []
    base_hh: int | None = None
    base_total: float | None = None
    for scenario, ukg, vam in specs:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            nkg = T.nitrogen_kg(plot_inputs_df, unit_kg=ukg, volume_as_mass=vam)
        hh_total = int(len(nkg))
        hh_pos = int((nkg["Nitrogen_kg"] > 0).sum()) if len(nkg) else 0
        total_kg = float(nkg["Nitrogen_kg"].sum()) if len(nkg) else 0.0
        if base_hh is None:
            base_hh = hh_total
            base_total = total_kg
        records.append(
            {
                "scenario": scenario,
                "volume_as_mass": vam,
                "households": hh_total,
                "households_positive_n": hh_pos,
                "total_nitrogen_kg": total_kg,
                "delta_households": hh_total - base_hh,
                "delta_nitrogen_kg": total_kg - float(base_total),
            }
        )
    return pd.DataFrame(records)


def build_raw_2021_plot_inputs_counterfactual(
    raw_num: pd.DataFrame,
    raw_lbl: pd.DataFrame,
    *,
    input_map: Mapping[str, str] | None = None,
) -> pd.DataFrame:
    """Build a minimal synthetic-ID ``plot_inputs`` frame from raw 2021-22 ``s16b``.

    Uses anonymized sequential household ids (``syn_hh_<k>``) so no real
    household identifiers enter the counterfactual ``nitrogen_kg`` frame.
    """
    imap = HARMONIZE_INPUT_2021_PROPOSAL if input_map is None else input_map
    applied = pd.to_numeric(raw_num["s16bq02"], errors="coerce").eq(1).to_numpy(dtype=bool)
    pos = np.flatnonzero(applied)
    rn = raw_num.iloc[pos]
    rl = raw_lbl.iloc[pos]

    # Anonymized household key preserving within-household grouping
    hh_pairs = pd.MultiIndex.from_arrays(
        [pd.to_numeric(rn["grappe"], errors="coerce"), pd.to_numeric(rn["menage"], errors="coerce")]
    )
    hh_codes, _ = pd.factorize(hh_pairs, sort=False)
    anon_i = pd.array([f"syn_hh_{int(c)}" for c in hh_codes], dtype="string")

    raw_inp = rl["s16bq01"].astype("string")
    mapped_inp = raw_inp.map(lambda x: imap.get(str(x), str(x)) if pd.notna(x) else pd.NA).astype("string")
    u_lbl = rl["s16bq03b"].astype("string").fillna("Unknown")

    df = pd.DataFrame(
        {
            "t": pd.array(["2021-22"] * len(rn), dtype="string"),
            "i": anon_i,
            "input": mapped_inp.to_numpy(),
            "crop": pd.array(["(not crop-specific)"] * len(rn), dtype="string"),
            "u": u_lbl.to_numpy(),
            "Quantity": pd.to_numeric(rn["s16bq03a"], errors="coerce").astype("Float64").to_numpy(),
        }
    ).set_index(["t", "i", "input", "crop", "u"])
    return df


def _density_category(item: str, densities: Mapping[str, float]) -> str:
    d = densities.get(item)
    if d is None:
        return "Other (1.00)"
    if np.isclose(d, 0.92):
        return "Oils (0.92)"
    if np.isclose(d, 1.00):
        return "Beverages/Water/Vinegar (1.00)"
    if np.isclose(d, 1.42):
        return "Honey (1.42)"
    return "Dairy (1.03-1.30)"


def audit_food_litro(
    fa: pd.DataFrame,
    *,
    unit_kg: Mapping[str, float] | None = None,
    densities: Mapping[str, float] | None = None,
) -> dict[str, Any]:
    """Re-measure how ``food_acquired`` / ``food_quantities`` currently convert ``'Litro'``.

    Pure read-only DataFrame audit (does not mutate ``fa`` and emits no household IDs).
    Measures:
    - Current ``food_kg_factors`` (``volume_as_mass=True`` and ``False``),
      confirming whether ``'Litro'`` hits ``metric`` or falls through to the
      price-ratio inference ladder (``unit`` / ``item_unit`` / ``item_unit_tight``).
    - Complete per-``(t, j, u, KgFactorSource)`` breakdown of all ``'Litro'`` rows,
      including NA withheld rows (``2021-22`` even-integer rounding).
    - Exact counterfactual ``food_quantities(units='kgs')`` and
      ``food_prices(units='kgvalue')`` deltas when ``'litro': 1.0`` is added,
      plus non-``Litro`` spillover verification and FAO/INFOODS physical-density
      comparison.
    - Single-wave vs pooled ``Litro`` price-ratio factors.
    """
    if "u" not in (fa.index.names or []):
        raise ValueError("food_acquired frame must carry 'u' in its index")
    if "t" not in (fa.index.names or []):
        raise ValueError("food_acquired frame must carry 't' in its index")
    if "j" not in (fa.index.names or []):
        raise ValueError("food_acquired frame must carry 'j' in its index")

    ukg = {} if unit_kg is None else {str(k).lower(): float(v) for k, v in unit_kg.items()}
    dens_map = FAO_INFOODS_LITRO_DENSITIES if densities is None else dict(densities)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        kf_def = T.food_kg_factors(fa, unit_kg=ukg, volume_as_mass=True)
        kf_novol = T.food_kg_factors(fa, unit_kg=ukg, volume_as_mass=False)
        fq_def = T.food_quantities_from_acquired(fa, units="kgs", unit_kg=ukg, volume_as_mass=True)
        fq_novol = T.food_quantities_from_acquired(fa, units="kgs", unit_kg=ukg, volume_as_mass=False)
        fp_def = T.food_prices_from_acquired(fa, units="kgvalue", unit_kg=ukg, volume_as_mass=True)

    ukg_litro = {**ukg, "litro": 1.0}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        kf_litro = T.food_kg_factors(fa, unit_kg=ukg_litro, volume_as_mass=True)
        fq_litro = T.food_quantities_from_acquired(fa, units="kgs", unit_kg=ukg_litro, volume_as_mass=True)
        fp_litro = T.food_prices_from_acquired(fa, units="kgvalue", unit_kg=ukg_litro, volume_as_mass=True)

    u_vals = fa.index.get_level_values("u").astype("string")
    is_litro = u_vals.str.lower().str.contains("litro", na=False).to_numpy(dtype=bool)
    litro_unit_labels = sorted(u_vals[is_litro].dropna().unique().tolist())

    # Spillover check on all non-Litro rows
    cur_f = kf_def["kg_per_unit"].to_numpy(dtype=float)[~is_litro]
    new_f = kf_litro["kg_per_unit"].to_numpy(dtype=float)[~is_litro]
    both_nan = np.isnan(cur_f) & np.isnan(new_f)
    non_litro_changed = int(np.sum(~(both_nan | np.isclose(cur_f, new_f, rtol=1e-12, atol=0.0))))

    litro_flat = fa.iloc[np.flatnonzero(is_litro)].reset_index()
    litro_flat["kg_per_unit"] = kf_def["kg_per_unit"].to_numpy(dtype=float)[is_litro]
    litro_flat["KgFactorSource"] = kf_def["KgFactorSource"].astype("string").to_numpy()[is_litro]
    litro_flat["q_num"] = pd.to_numeric(litro_flat["Quantity"], errors="coerce")
    litro_flat["density_kg_per_l"] = litro_flat["j"].astype(str).map(lambda x: float(dens_map.get(x, 1.0)))
    litro_flat["density_category"] = litro_flat["j"].astype(str).map(lambda x: _density_category(x, dens_map))
    litro_flat["kg_current"] = litro_flat["q_num"] * litro_flat["kg_per_unit"]
    litro_flat["kg_1to1"] = litro_flat["q_num"] * 1.0
    litro_flat["kg_phys_density"] = litro_flat["q_num"] * litro_flat["density_kg_per_l"]
    litro_flat["delta_kg_1to1"] = litro_flat["kg_1to1"] - litro_flat["kg_current"]
    litro_flat["delta_kg_phys"] = litro_flat["kg_phys_density"] - litro_flat["kg_current"]

    by_wave_item = (
        litro_flat.groupby(["t", "j", "u", "KgFactorSource"], observed=True, as_index=False)
        .agg(
            rows=("q_num", "size"),
            pos_rows=("q_num", lambda s: int((s > 0).sum())),
            na_rows=("q_num", lambda s: int(s.isna().sum())),
            sum_L=("q_num", "sum"),
            kg_per_unit=("kg_per_unit", "median"),
            density_kg_per_l=("density_kg_per_l", "first"),
            sum_kg_current=("kg_current", "sum"),
            sum_kg_1to1=("kg_1to1", "sum"),
            sum_kg_phys=("kg_phys_density", "sum"),
            delta_kg_1to1=("delta_kg_1to1", "sum"),
            delta_kg_phys=("delta_kg_phys", "sum"),
        )
        .sort_values(["t", "rows", "j"], ascending=[True, False, True])
        .reset_index(drop=True)
    )

    by_wave_category = (
        litro_flat.groupby(["t", "density_category"], observed=True, as_index=False)
        .agg(
            rows=("q_num", "size"),
            pos_rows=("q_num", lambda s: int((s > 0).sum())),
            na_rows=("q_num", lambda s: int(s.isna().sum())),
            sum_L=("q_num", "sum"),
            sum_kg_current=("kg_current", "sum"),
            sum_kg_1to1=("kg_1to1", "sum"),
            sum_kg_phys=("kg_phys_density", "sum"),
        )
        .sort_values(["t", "density_category"])
        .reset_index(drop=True)
    )

    waves_present = sorted(fa.index.get_level_values("t").astype(str).unique().tolist())
    wave_summaries: list[dict[str, Any]] = []
    single_wave_litro_factors: dict[str, dict[str, Any]] = {}

    for w in waves_present:
        sub = litro_flat[litro_flat["t"].astype(str) == w]
        fq_cur_w = fq_def.xs(w, level="t")
        fq_new_w = fq_litro.xs(w, level="t")
        cur_tot_kg = float(fq_cur_w.xs("kg", level="u")["Quantity"].sum()) if "kg" in fq_cur_w.index.get_level_values("u") else 0.0
        new_tot_kg = float(fq_new_w.xs("kg", level="u")["Quantity"].sum()) if "kg" in fq_new_w.index.get_level_values("u") else 0.0

        fp_cur_w = fp_def.xs(w, level="t") if w in fp_def.index.get_level_values("t") else pd.DataFrame(columns=["Price"])
        fp_new_w = fp_litro.xs(w, level="t") if w in fp_litro.index.get_level_values("t") else pd.DataFrame(columns=["Price"])
        cur_price_sum = float(fp_cur_w["Price"].sum()) if len(fp_cur_w) else 0.0
        new_price_sum = float(fp_new_w["Price"].sum()) if len(fp_new_w) else 0.0

        wave_summaries.append(
            {
                "wave": w,
                "litro_rows": int(len(sub)),
                "litro_pos_rows": int((sub["q_num"] > 0).sum()),
                "litro_na_rows": int(sub["q_num"].isna().sum()),
                "litro_items": int(sub["j"].nunique()),
                "litro_sum_L": float(sub["q_num"].sum()),
                "litro_kg_current": float(sub["kg_current"].sum()),
                "litro_kg_1to1": float(sub["kg_1to1"].sum()),
                "litro_kg_phys": float(sub["kg_phys_density"].sum()),
                "delta_litro_kg_1to1": float(sub["delta_kg_1to1"].sum()),
                "delta_litro_kg_phys": float(sub["delta_kg_phys"].sum()),
                "wave_total_food_kg_current": cur_tot_kg,
                "wave_total_food_kg_if_litro_1to1": new_tot_kg,
                "wave_total_food_kg_delta": new_tot_kg - cur_tot_kg,
                "wave_total_food_price_sum_current": cur_price_sum,
                "wave_total_food_price_sum_if_litro_1to1": new_price_sum,
                "wave_total_food_price_sum_delta": new_price_sum - cur_price_sum,
                "rung_counts": {str(k): int(v) for k, v in sub["KgFactorSource"].value_counts().items()},
            }
        )

        fa_w = fa.xs(w, level="t", drop_level=False)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            kf_w = T.food_kg_factors(fa_w, unit_kg=ukg, volume_as_mass=True)
        u_w = kf_w.index.get_level_values("u").astype("string")
        lit_w = kf_w[u_w.str.lower().str.contains("litro", na=False)]
        unit_vals = sorted({float(v) for v in lit_w["kg_unit"].dropna().unique()}) if len(lit_w) else []
        single_wave_litro_factors[w] = {
            "rung_counts": {str(k): int(v) for k, v in lit_w["KgFactorSource"].astype("string").value_counts().items()},
            "kg_unit_values": unit_vals,
        }

    return {
        "litro_in_known_metric": "litro" in T.KNOWN_METRIC,
        "litro_in_fluid_units": "litro" in T._FLUID_UNITS,
        "litro_in_unit_kg": "litro" in ukg,
        "food_iu_explicit_litro": _food_iu.explicit_unit("Litro"),
        "volume_as_mass_false_identical": bool(fq_def.equals(fq_novol)),
        "litro_unit_labels": litro_unit_labels,
        "total_litro_rows": int(len(litro_flat)),
        "total_litro_pos_rows": int((litro_flat["q_num"] > 0).sum()),
        "total_litro_na_rows": int(litro_flat["q_num"].isna().sum()),
        "total_litro_sum_L": float(litro_flat["q_num"].sum()),
        "total_litro_kg_current": float(litro_flat["kg_current"].sum()),
        "total_litro_kg_1to1": float(litro_flat["kg_1to1"].sum()),
        "total_litro_kg_phys": float(litro_flat["kg_phys_density"].sum()),
        "total_delta_kg_1to1": float(litro_flat["delta_kg_1to1"].sum()),
        "total_delta_kg_phys": float(litro_flat["delta_kg_phys"].sum()),
        "pooled_litro_rung_counts": {
            str(k): int(v) for k, v in litro_flat["KgFactorSource"].value_counts().items()
        },
        "pooled_litro_kg_unit_values": sorted(
            {float(v) for v in kf_def.loc[is_litro, "kg_unit"].dropna().unique()}
        ),
        "non_litro_rows_changed_if_litro_1to1": non_litro_changed,
        "kg_factor_sources_current": dict(fq_def.attrs.get("kg_factor_sources", {})),
        "kg_factor_sources_if_litro_1to1": dict(fq_litro.attrs.get("kg_factor_sources", {})),
        "by_wave_summary": pd.DataFrame(wave_summaries),
        "by_wave_item": by_wave_item,
        "by_wave_category": by_wave_category,
        "single_wave_litro_factors": single_wave_litro_factors,
    }


def load_raw_s16b(wave: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load raw ``s16b`` for ``wave`` via sanctioned ``get_dataframe`` (numeric & labelled)."""
    if wave not in RAW_S16B_FILES:
        raise ValueError(f"unsupported Guinea-Bissau wave {wave!r}; expected one of {WAVES}")
    path = str(countries_root() / COUNTRY / wave / "Data" / RAW_S16B_FILES[wave])
    raw_num = local_tools.get_dataframe(path, convert_categoricals=False)
    raw_lbl = local_tools.get_dataframe(path, convert_categoricals=True)
    return raw_num, raw_lbl


def load_raw_s16a(wave: str) -> pd.DataFrame:
    """Load raw numeric ``s16a`` for ``wave`` via sanctioned ``get_dataframe``."""
    if wave not in RAW_S16A_FILES:
        raise ValueError(f"unsupported Guinea-Bissau wave {wave!r}; expected one of {WAVES}")
    path = str(countries_root() / COUNTRY / wave / "Data" / RAW_S16A_FILES[wave])
    return local_tools.get_dataframe(path, convert_categoricals=False)


def audit_held_plot_inputs() -> dict[str, Any]:
    """Run the complete held-data Part A audit across ``2018-19`` and ``2021-22``."""
    gnb = Country(COUNTRY, preload_panel_ids=False)
    base_ukg = gnb._unit_kg_factors()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pi_served = gnb.plot_inputs()

    served_tabs = tabulate_input_by_units(
        pi_served, input_col="input", unit_cols=SERVED_UNIT_COLS
    )
    served_nkg_cf = nitrogen_kg_counterfactuals(pi_served, base_unit_kg=base_ukg)

    # Reconstruct pre-#2214 2018-19 plot_inputs (reverting the two reviewed Tonelada lines)
    pi_pre = pi_served.reset_index().copy()
    if "Derivation" in pi_pre.columns:
        rev_mask = pi_pre["Derivation"].isin(
            {
                "::plot_inputs::use-unit-read-as-kilogram",
                "::plot_inputs::use-tonne-read-as-litre",
            }
        ).fillna(False)
        pi_pre.loc[rev_mask, "u"] = "Tonelada"
    pi_pre_idx = pi_pre.set_index(list(pi_served.index.names))
    pre2214_nkg_cf = nitrogen_kg_counterfactuals(pi_pre_idx, base_unit_kg=base_ukg)

    raw_by_wave: dict[str, dict[str, Any]] = {}
    for w in WAVES:
        raw_num, raw_lbl = load_raw_s16b(w)
        s16a_num = load_raw_s16a(w)
        applied = pd.to_numeric(raw_num["s16bq02"], errors="coerce").eq(1)
        raw_by_wave[w] = {
            "total_rows": int(len(raw_num)),
            "applied_rows": int(applied.sum()),
            "unit_tabs": tabulate_input_by_units(
                raw_lbl,
                input_col="s16bq01",
                unit_cols=RAW_UNIT_COLS,
                applied_mask=applied,
            ),
            "purchase_uv": same_wave_purchase_unit_values(raw_num, raw_lbl),
            "tonelada_rows": adjudicate_tonelada_rows(raw_num, raw_lbl, s16a_num, wave=w),
            "litro_audit": audit_litro_plot_inputs(raw_num, raw_lbl, wave=w),
        }

    rn21, rl21 = load_raw_s16b("2021-22")
    pi21_cf_frame = build_raw_2021_plot_inputs_counterfactual(rn21, rl21)
    raw2021_nkg_cf = nitrogen_kg_counterfactuals(pi21_cf_frame, base_unit_kg=base_ukg)

    return {
        "country": COUNTRY,
        "u_kg_table": load_country_u_kg_table(),
        "unit_kg_factors": base_ukg,
        "served_waves": sorted(pi_served.index.get_level_values("t").astype(str).unique().tolist()),
        "served_rows": int(len(pi_served)),
        "served_unit_tabs": served_tabs,
        "served_nitrogen_counterfactuals": served_nkg_cf,
        "pre2214_nitrogen_counterfactuals": pre2214_nkg_cf,
        "raw2021_nitrogen_counterfactuals": raw2021_nkg_cf,
        "raw_by_wave": raw_by_wave,
    }


def audit_held_food_litro() -> dict[str, Any]:
    """Run the complete held-data Part B audit across ``2018-19`` and ``2021-22``."""
    gnb = Country(COUNTRY, preload_panel_ids=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fa = gnb.food_acquired()
    return audit_food_litro(fa, unit_kg=gnb._unit_kg_factors())
