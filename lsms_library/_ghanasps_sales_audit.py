"""Opt-in native buyer-channel crop-sales diagnostic for GhanaSPS 2017-18 (GH #2071).

Why this module exists
----------------------
``GhanaSPS.crop_production()`` aggregates Section 4O's nine buyer channels
(``2017-18/Data/04o_cropsalesstoresquestions.dta``) into two summary columns:

* ``Value_sold`` — sum across channels of ``quantity * unit_price`` (at source
  dtype precision), set to ``NaN`` when any quantity-bearing channel lacks a
  price;
* ``Quantity_sold`` — sum of channel quantities *only* when every
  quantity-bearing channel reports one named sale unit equal to the row's
  harvest unit ``u``.

Because multi-channel sums drop the per-channel ``Unit_sold``, the library's
standard sold-quantity and sale-price screens in
:mod:`lsms_library.quantity_audit` (which require an explicit ``Unit_sold`` and
deliberately refuse to substitute harvest ``u``) are silent on
``GhanaSPS.crop_production``.  This module inspects the native Section 4O
channels *before* addition while preserving every reported quantity, unit
price, sale unit, and channel value unchanged.

Design guardrails (GH #2071)
----------------------------
* **Read-only & uncoupled**: never imported by runtime builders or country
  hooks, so ``0`` GhanaSPS cache hashes move and served tables stay unchanged.
* **No silent unit inference**: ``sale_unit`` is taken strictly from each
  channel's ``<ch>soldunit`` column and is never inferred from harvest ``u``.
* **No cross-wave plot joins**: plots are linked solely within ``2017-18`` on
  ``(i, plot_id, j)`` and never joined to ``2013-14`` on plot number.
* **No blanket ``10,000`` recode or rank trimming**: screening uses
  leave-one-out ``(crop, sale_unit, channel)`` and ``(crop, sale_unit)``
  distributions, and emits explicit structured alerts whenever a sale lacks a
  comparable unit, sits in a thin reference cell (``n < min_ref``), or has an
  incomplete ``(quantity, unit, price)`` triple.

Returned DataFrames include local verification keys (``i``, ``plot_id``, ``j``).
Keep returned rows private; share aggregate counts and structural summaries only.
"""
from __future__ import annotations

from typing import Mapping

import numpy as np
import pandas as pd

from lsms_library.local_tools import all_dfs_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root

WAVE = "2017-18"

#: The nine Section 4O buyer channels in ``04o_cropsalesstoresquestions.dta``
#: (exact order of ``GhanaSPS/_/ghanasps._CROP_SALE_CHANNELS``).
SALE_CHANNELS: tuple[str, ...] = (
    "samecomm",
    "othercomm",
    "traders",
    "contractors",
    "orgs",
    "agg",
    "outgrow",
    "coop",
    "other",
)

CHANNEL_LABELS: dict[str, str] = {
    "samecomm": "Consumers in this community",
    "othercomm": "Consumers in another community",
    "traders": "Market traders",
    "contractors": "Pre-harvest contractors",
    "orgs": "Sale trade organizations",
    "agg": "Aggregators",
    "outgrow": "Outgrowers",
    "coop": "Cooperative groups",
    "other": "Other",
}

#: Units that do not define a comparable physical scale across sellers.
UNCOMPARABLE_UNITS: frozenset[str] = frozenset({"Other", "Unknown", ""})

DEFAULT_MIN_REF: int = 30
DEFAULT_WARN_RATIO: float = 100.0
DEFAULT_EXTREME_RATIO: float = 1000.0


def _load_ghanasps_mappings() -> tuple[dict[str, str], dict[str, str]]:
    """Load ``harmonize_crop`` and ``harvest_units`` from GhanaSPS org tables."""
    org_path = countries_root() / "GhanaSPS" / "_" / "categorical_mapping.org"
    tables = all_dfs_from_orgfile(org_path)
    crop_map = (
        tables["harmonize_crop"]
        .assign(
            _k=lambda d: d["Alternate Spelling"].astype(str).str.strip(),
            _v=lambda d: d["Preferred Label"].astype(str).str.strip(),
        )
        .set_index("_k")["_v"]
        .to_dict()
    )
    unit_map = (
        tables["harvest_units"]
        .assign(
            _k=lambda d: d["Alternate Spelling"].astype(str).str.strip(),
            _v=lambda d: d["Preferred Label"].astype(str).str.strip(),
        )
        .set_index("_k")["_v"]
        .to_dict()
    )
    return crop_map, unit_map


def _apply_label_map(series: pd.Series, mapping: Mapping[str, str] | None) -> pd.Series:
    """Map non-blank strings through *mapping* without mutating missing values."""
    vals = []
    for raw in series.astype(object):
        if pd.isna(raw):
            vals.append(pd.NA)
            continue
        text = str(raw).strip()
        if not text:
            vals.append(pd.NA)
            continue
        vals.append(mapping.get(text, text) if mapping is not None else text)
    return pd.Series(vals, index=series.index, dtype="object")


def _normalize_harvest_lookup(
    harvest_df: pd.DataFrame,
    *,
    crop_map: Mapping[str, str] | None = None,
    unit_map: Mapping[str, str] | None = None,
) -> pd.DataFrame:
    """Build a unique ``(i, plot_id, j)`` harvest lookup from raw 04n or served data.

    Accepts either:
    * a raw ``04n_harvestquestions.dta`` frame (columns ``FPrimary``, ``plotid``,
      ``cropname``, ``harvestunit``, ``harvestquantity``, optionally
      ``harvestunitother``), applying the exact drop/unit-fold rules of
      ``ghanasps.crop_production``; OR
    * an already-standardized harvest frame carrying ``i``, ``plot_id``, ``j``,
      ``u`` (or ``harvest_unit``), and ``Quantity`` (or ``harvest_quantity``).
    """
    h = harvest_df.reset_index() if isinstance(harvest_df.index, pd.MultiIndex) else harvest_df.copy()

    if {"FPrimary", "plotid", "cropname"}.issubset(h.columns):
        # Raw 04n_harvestquestions.dta path: mirror ghanasps.crop_production's
        # exact keep-rule and harvest-unit handling.
        j = _apply_label_map(h["cropname"], crop_map)
        has_crop = j.notna() & j.astype(str).str.strip().ne("")
        h = h.loc[has_crop].copy()
        j = j.loc[has_crop]

        qty = pd.to_numeric(h["harvestquantity"], errors="coerce").astype(float)
        u_col = "harvestunit" if "harvestunit" in h.columns else "u"
        u = _apply_label_map(h[u_col], unit_map) if u_col in h.columns else pd.Series(pd.NA, index=h.index, dtype="object")
        keep = ~(qty.isna() & u.isna())
        h = h.loc[keep].copy()
        j = j.loc[keep]
        qty = qty.loc[keep]
        u = u.loc[keep].where(u.loc[keep].notna(), "Unknown")

        if "harvestunitother" in h.columns:
            from lsms_library.countries.GhanaSPS._.ghanasps import fold_other_unit

            u = fold_other_unit(u, h["harvestunitother"])

        out = pd.DataFrame({
            "i": h["FPrimary"].map(format_id).astype("string").to_numpy(),
            "plot_id": h["plotid"].map(format_id).astype("string").to_numpy(),
            "j": j.astype("string").to_numpy(),
            "harvest_unit": u.astype("string").to_numpy(),
            "harvest_quantity": qty.to_numpy(dtype=float),
        })
    else:
        required = {"i", "plot_id", "j"}
        missing = required - set(h.columns)
        if missing:
            raise ValueError(
                f"harvest_df missing required columns {sorted(missing)}"
            )
        if "t" in h.columns:
            t_mask = h["t"].astype(str).eq(WAVE)
            if t_mask.any():
                h = h.loc[t_mask].copy()
        u_col = "harvest_unit" if "harvest_unit" in h.columns else ("u" if "u" in h.columns else None)
        q_col = "harvest_quantity" if "harvest_quantity" in h.columns else ("Quantity" if "Quantity" in h.columns else None)
        u_vals = (
            h[u_col].astype("string").replace({"Kg": "Kilogram"})
            if u_col is not None
            else pd.Series(pd.NA, index=h.index, dtype="string")
        )
        q_vals = (
            pd.to_numeric(h[q_col], errors="coerce").astype(float)
            if q_col is not None
            else pd.Series(np.nan, index=h.index, dtype=float)
        )
        out = pd.DataFrame({
            "i": h["i"].map(format_id).astype("string").to_numpy(),
            "plot_id": h["plot_id"].map(format_id).astype("string").to_numpy(),
            "j": h["j"].astype("string").to_numpy(),
            "harvest_unit": u_vals.to_numpy(),
            "harvest_quantity": q_vals.to_numpy(dtype=float),
        })

    if out.duplicated(subset=["i", "plot_id", "j"]).any():
        raise ValueError("harvest_df must be unique on (i, plot_id, j) for 2017-18")
    return out


def extract_ghanasps_4o_channel_sales(
    sales_df: pd.DataFrame | None = None,
    harvest_df: pd.DataFrame | None = None,
    *,
    crop_map: Mapping[str, str] | None = None,
    unit_map: Mapping[str, str] | None = None,
    channels: tuple[str, ...] = SALE_CHANNELS,
) -> pd.DataFrame:
    """Extract all nine Section 4O buyer channels per plot-crop before addition.

    Parameters
    ----------
    sales_df : pd.DataFrame, optional
        Raw ``04o_cropsalesstoresquestions.dta`` frame (or synthetic equivalent
        with ``FPrimary``/``i``, ``plotid``/``plot_id``, ``cropname``/``j``,
        and ``<ch>soldquantity``, ``<ch>soldunit``, ``<ch>soldprice`` columns).
        When ``None``, reads the held ``2017-18/Data/04o_cropsalesstoresquestions.dta``
        via :func:`lsms_library.local_tools.get_dataframe`.
    harvest_df : pd.DataFrame, optional
        Raw ``04n_harvestquestions.dta`` frame or standardized 2017-18 harvest
        frame used solely to record ``matched_delivered_harvest``,
        ``harvest_quantity``, and ``harvest_unit`` for comparison. Never used
        to infer ``sale_unit``. When ``sales_df`` is ``None`` and ``harvest_df``
        is ``None``, reads ``2017-18/Data/04n_harvestquestions.dta``.
    crop_map, unit_map : Mapping[str, str], optional
        Label harmonization dictionaries. Loaded from
        ``GhanaSPS/_/categorical_mapping.org`` when ``sales_df`` is ``None``.
    channels : tuple[str, ...], default SALE_CHANNELS
        Buyer channel prefixes to extract.

    Returns
    -------
    pd.DataFrame
        Long table with one row per non-empty ``(i, plot_id, j, channel)``
        entry, preserving every reported quantity, sale unit, unit price,
        source-precision and float64 channel value, pair completeness status,
        multi-channel / two-unit indicators, and harvest-match flags.
        ``attrs['summary']`` holds aggregate counts.
    """
    loading_held = sales_df is None
    if loading_held:
        gsps_data = countries_root() / "GhanaSPS" / WAVE / "Data"
        sales_df = get_dataframe(gsps_data / "04o_cropsalesstoresquestions.dta")
        if crop_map is None or unit_map is None:
            default_crop_map, default_unit_map = _load_ghanasps_mappings()
            crop_map = default_crop_map if crop_map is None else crop_map
            unit_map = default_unit_map if unit_map is None else unit_map
        if harvest_df is None:
            harvest_df = get_dataframe(gsps_data / "04n_harvestquestions.dta")

    src = sales_df.copy()
    id_col = "FPrimary" if "FPrimary" in src.columns else "i"
    plot_col = "plotid" if "plotid" in src.columns else "plot_id"
    crop_col = "cropname" if "cropname" in src.columns else "j"
    missing_keys = [c for c in (id_col, plot_col, crop_col) if c not in src.columns]
    if missing_keys:
        raise ValueError(f"sales_df missing required key columns: {missing_keys}")

    src["_i"] = src[id_col].map(format_id).astype("string")
    src["_plot_id"] = src[plot_col].map(format_id).astype("string")
    src["_j"] = _apply_label_map(src[crop_col], crop_map).astype("string")

    if harvest_df is not None:
        harv_lookup = _normalize_harvest_lookup(
            harvest_df, crop_map=crop_map, unit_map=unit_map
        )
        harv_lookup = harv_lookup.rename(
            columns={"i": "_i", "plot_id": "_plot_id", "j": "_j"}
        )
        src = src.merge(
            harv_lookup,
            on=["_i", "_plot_id", "_j"],
            how="left",
            indicator="_harvest_match",
            validate="many_to_one",
        )
        src["_matched"] = src["_harvest_match"].eq("both")
    else:
        src["harvest_unit"] = pd.Series(pd.NA, index=src.index, dtype="string")
        src["harvest_quantity"] = np.nan
        src["_matched"] = False

    present_channels = [
        ch
        for ch in channels
        if any(
            f"{ch}sold{suffix}" in src.columns
            for suffix in ("quantity", "unit", "price")
        )
    ]

    pieces: list[pd.DataFrame] = []
    for ch in present_channels:
        q_col = f"{ch}soldquantity"
        u_col = f"{ch}soldunit"
        uo_col = f"{ch}soldunitother"
        p_col = f"{ch}soldprice"

        q_raw = (
            pd.to_numeric(src[q_col], errors="coerce")
            if q_col in src.columns
            else pd.Series(np.nan, index=src.index, dtype=float)
        )
        p_raw = (
            pd.to_numeric(src[p_col], errors="coerce")
            if p_col in src.columns
            else pd.Series(np.nan, index=src.index, dtype=float)
        )
        u_raw_series = (
            src[u_col]
            if u_col in src.columns
            else pd.Series(pd.NA, index=src.index, dtype="object")
        )
        uo_series = (
            src[uo_col]
            if uo_col in src.columns
            else pd.Series(pd.NA, index=src.index, dtype="object")
        )
        u_mapped = _apply_label_map(u_raw_series, unit_map)

        any_datum = q_raw.notna() | p_raw.notna() | u_mapped.notna()
        if not any_datum.any():
            continue

        q_sub = q_raw.loc[any_datum]
        p_sub = p_raw.loc[any_datum]
        # Preserve source dtype multiplication (e.g. float32 * float32 in Stata)
        # alongside exact float64 arithmetic for transparent replay verification.
        val_src = (q_sub * p_sub).astype(float)
        val_f64 = q_sub.astype(float) * p_sub.astype(float)

        u_raw_clean = u_raw_series.loc[any_datum].astype(object)
        u_raw_clean = u_raw_clean.where(
            u_raw_clean.notna() & u_raw_clean.astype(str).str.strip().ne(""),
            pd.NA,
        )
        uo_clean = uo_series.loc[any_datum].astype(object)
        uo_clean = uo_clean.where(
            uo_clean.notna() & uo_clean.astype(str).str.strip().ne(""),
            pd.NA,
        )

        piece = pd.DataFrame({
            "t": WAVE,
            "i": src.loc[any_datum, "_i"].astype("string").to_numpy(),
            "plot_id": src.loc[any_datum, "_plot_id"].astype("string").to_numpy(),
            "j": src.loc[any_datum, "_j"].astype("string").to_numpy(),
            "channel": ch,
            "channel_label": CHANNEL_LABELS.get(ch, ch),
            "quantity_sold": q_sub.astype(float).to_numpy(),
            "sale_unit_raw": pd.Series(u_raw_clean.to_numpy(), dtype="string"),
            "sale_unit": pd.Series(u_mapped.loc[any_datum].to_numpy(), dtype="string"),
            "sale_unit_other": pd.Series(uo_clean.to_numpy(), dtype="string"),
            "unit_price": p_sub.astype(float).to_numpy(),
            "channel_value_source_prec": val_src.to_numpy(dtype=float),
            "channel_value": val_f64.to_numpy(dtype=float),
            "source_dtype_qty": str(q_sub.dtype),
            "source_dtype_price": str(p_sub.dtype),
            "matched_delivered_harvest": src.loc[any_datum, "_matched"].to_numpy(dtype=bool),
            "harvest_quantity": pd.to_numeric(
                src.loc[any_datum, "harvest_quantity"], errors="coerce"
            ).to_numpy(dtype=float),
            "harvest_unit": src.loc[any_datum, "harvest_unit"].astype("string").to_numpy(),
        })
        pieces.append(piece)

    out_cols = [
        "t", "i", "plot_id", "j", "channel", "channel_label",
        "quantity_sold", "sale_unit_raw", "sale_unit", "sale_unit_other",
        "unit_price", "channel_value_source_prec", "channel_value",
        "source_dtype_qty", "source_dtype_price",
        "matched_delivered_harvest", "unlinked_sale",
        "harvest_quantity", "harvest_unit",
        "same_unit_as_harvest", "sold_exceeds_harvest_same_unit",
        "record_n_channels", "record_n_sale_units",
        "is_multi_channel", "is_two_unit_sale",
        "pair_status", "incomplete_pair",
    ]

    if not pieces:
        empty = pd.DataFrame(columns=out_cols)
        empty.attrs["summary"] = {
            "source_rows": int(len(src)),
            "channel_entries": 0,
            "complete_positive_entries": 0,
            "incomplete_pair_entries": 0,
            "records_with_quantity": 0,
            "matched_records_with_quantity": 0,
            "unlinked_records_with_quantity": 0,
            "multi_channel_records": 0,
            "two_unit_records": 0,
            "two_unit_matched_records": 0,
        }
        return empty

    out = pd.concat(pieces, ignore_index=True)
    out["t"] = out["t"].astype("string")
    out["channel"] = out["channel"].astype("string")
    out["channel_label"] = out["channel_label"].astype("string")
    out["source_dtype_qty"] = out["source_dtype_qty"].astype("string")
    out["source_dtype_price"] = out["source_dtype_price"].astype("string")
    out["unlinked_sale"] = (~out["matched_delivered_harvest"]).to_numpy(dtype=bool)

    q_notna = out["quantity_sold"].notna() & np.isfinite(out["quantity_sold"])
    p_notna = out["unit_price"].notna() & np.isfinite(out["unit_price"])
    q_pos = q_notna & out["quantity_sold"].gt(0)
    p_pos = p_notna & out["unit_price"].gt(0)
    u_notna = out["sale_unit"].notna() & out["sale_unit"].str.strip().ne("")

    # Classify each channel entry's (quantity, unit, price) completeness.
    pair_status = pd.Series("complete_positive", index=out.index, dtype="string")
    pair_status.loc[u_notna & ~q_notna & ~p_notna] = "unit_only"
    pair_status.loc[p_notna & ~q_notna] = "missing_quantity"
    pair_status.loc[q_notna & ~p_notna] = "missing_price"
    pair_status.loc[q_notna & p_notna & (~q_pos | ~p_pos)] = "nonpositive_quantity_or_price"
    pair_status.loc[q_pos & p_pos & ~u_notna] = "missing_unit"
    out["pair_status"] = pair_status
    out["incomplete_pair"] = pair_status.ne("complete_positive").to_numpy(dtype=bool)

    # Compare reported sale_unit to harvest_unit (NEVER inferring sale_unit).
    sale_u_named = u_notna & ~out["sale_unit"].isin(UNCOMPARABLE_UNITS)
    same_unit = (
        out["matched_delivered_harvest"]
        & sale_u_named
        & out["harvest_unit"].notna()
        & out["sale_unit"].eq(out["harvest_unit"]).fillna(False)
    )
    out["same_unit_as_harvest"] = same_unit.to_numpy(dtype=bool)
    out["sold_exceeds_harvest_same_unit"] = (
        same_unit
        & q_pos
        & out["harvest_quantity"].notna()
        & out["quantity_sold"].gt(out["harvest_quantity"]).fillna(False)
    ).to_numpy(dtype=bool)

    # Record-level multi-channel & two-unit counts across quantity-bearing channels.
    rec_key = ["i", "plot_id", "j"]
    qty_rows = out.loc[q_notna]
    if not qty_rows.empty:
        rec_stats = (
            qty_rows.groupby(rec_key, sort=False, dropna=False)
            .agg(
                record_n_channels=("channel", "size"),
                record_n_sale_units=(
                    "sale_unit",
                    lambda s: len({str(x) for x in s.dropna() if str(x).strip() != ""}),
                ),
            )
            .reset_index()
        )
        out = out.merge(rec_stats, on=rec_key, how="left", validate="many_to_one")
        out["record_n_channels"] = out["record_n_channels"].fillna(0).astype("int64")
        out["record_n_sale_units"] = out["record_n_sale_units"].fillna(0).astype("int64")
    else:
        out["record_n_channels"] = np.int64(0)
        out["record_n_sale_units"] = np.int64(0)

    out["is_multi_channel"] = out["record_n_channels"].ge(2).to_numpy(dtype=bool)
    out["is_two_unit_sale"] = out["record_n_sale_units"].ge(2).to_numpy(dtype=bool)

    out = out[out_cols]

    # Build aggregate summary metadata.
    if not qty_rows.empty:
        rec_summary = (
            out.loc[q_notna]
            .groupby(rec_key, sort=False, dropna=False)
            .agg(
                matched=("matched_delivered_harvest", "first"),
                n_ch=("record_n_channels", "first"),
                n_u=("record_n_sale_units", "first"),
                miss_p=("unit_price", lambda s: bool(s.isna().any())),
            )
        )
        n_rec_q = int(len(rec_summary))
        n_rec_matched = int(rec_summary["matched"].sum())
        n_rec_unlinked = int((~rec_summary["matched"]).sum())
        n_rec_multi = int((rec_summary["n_ch"] >= 2).sum())
        n_rec_multi_m = int(((rec_summary["n_ch"] >= 2) & rec_summary["matched"]).sum())
        n_rec_two_u = int((rec_summary["n_u"] >= 2).sum())
        n_rec_two_u_m = int(((rec_summary["n_u"] >= 2) & rec_summary["matched"]).sum())
        n_rec_miss_p = int(rec_summary["miss_p"].sum())
        n_rec_miss_p_m = int((rec_summary["miss_p"] & rec_summary["matched"]).sum())
    else:
        n_rec_q = n_rec_matched = n_rec_unlinked = 0
        n_rec_multi = n_rec_multi_m = n_rec_two_u = n_rec_two_u_m = 0
        n_rec_miss_p = n_rec_miss_p_m = 0

    out.attrs["summary"] = {
        "source_rows": int(len(src)),
        "channel_entries": int(len(out)),
        "complete_positive_entries": int(out["pair_status"].eq("complete_positive").sum()),
        "incomplete_pair_entries": int(out["incomplete_pair"].sum()),
        "pair_status_counts": {
            str(k): int(v) for k, v in out["pair_status"].value_counts().items()
        },
        "records_with_quantity": n_rec_q,
        "matched_records_with_quantity": n_rec_matched,
        "unlinked_records_with_quantity": n_rec_unlinked,
        "multi_channel_records": n_rec_multi,
        "multi_channel_matched_records": n_rec_multi_m,
        "two_unit_records": n_rec_two_u,
        "two_unit_matched_records": n_rec_two_u_m,
        "missing_price_records": n_rec_miss_p,
        "missing_price_matched_records": n_rec_miss_p_m,
    }
    return out


def replay_served_crop_sales(channel_df: pd.DataFrame) -> pd.DataFrame:
    """Replay ``ghanasps._sales_from_channels`` at source precision from extracted channels.

    Returns one row per ``(i, plot_id, j)`` with at least one reported channel
    quantity, carrying:
    * ``Value_sold`` — source-precision sum of channel ``q * p`` (``NaN`` if
      any quantity-bearing channel lacks a price);
    * ``Value_sold_f64`` — float64 sum of channel ``q * p`` (same ``NaN`` rule);
    * ``Quantity_sold`` — summed channel quantity *only* when every
      quantity-bearing channel shares one named unit equal to ``harvest_unit``
      (never inferring a sold unit from a harvest unit);
    * ``n_channels``, ``n_sale_units``, ``matched_delivered_harvest``.
    """
    q_notna = channel_df["quantity_sold"].notna() & np.isfinite(channel_df["quantity_sold"])
    sub = channel_df.loc[q_notna].copy()
    if sub.empty:
        return pd.DataFrame(
            columns=[
                "i", "plot_id", "j", "Quantity_sold", "Value_sold",
                "Value_sold_f64", "n_channels", "n_sale_units",
                "matched_delivered_harvest",
            ]
        )

    def _agg_record(grp: pd.DataFrame) -> pd.Series:
        has_missing_price = bool(grp["unit_price"].isna().any())
        val_src = np.nan if has_missing_price else float(grp["channel_value_source_prec"].sum(min_count=1))
        val_f64 = np.nan if has_missing_price else float(grp["channel_value"].sum(min_count=1))
        units = sorted({str(x) for x in grp["sale_unit"].dropna() if str(x).strip() != ""})
        n_units = len(units)
        harv_u = grp["harvest_unit"].iloc[0]
        matched = bool(grp["matched_delivered_harvest"].iloc[0])
        same = (
            matched
            and n_units == 1
            and pd.notna(harv_u)
            and units[0] == str(harv_u)
            and units[0] not in UNCOMPARABLE_UNITS
        )
        qty_sold = float(grp["quantity_sold"].sum(min_count=1)) if same else np.nan
        return pd.Series({
            "Quantity_sold": qty_sold,
            "Value_sold": val_src,
            "Value_sold_f64": val_f64,
            "n_channels": int(len(grp)),
            "n_sale_units": int(n_units),
            "matched_delivered_harvest": matched,
        })

    replayed = (
        sub.groupby(["i", "plot_id", "j"], sort=False, dropna=False)
        .apply(_agg_record, include_groups=False)
        .reset_index()
    )
    return replayed


def _leave_one_out_median_p90(
    df: pd.DataFrame,
    group_cols: list[str],
    val_col: str,
    eligible_mask: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Exact vectorized leave-one-out count, median, and p90 over *eligible_mask*.

    For rows in *eligible_mask*, excludes that row itself from its group's
    reference distribution. For rows outside *eligible_mask*, returns ``(0, nan, nan)``.
    """
    n_rows = len(df)
    ref_n = np.zeros(n_rows, dtype=np.int64)
    ref_med = np.full(n_rows, np.nan, dtype=float)
    ref_p90 = np.full(n_rows, np.nan, dtype=float)

    if not eligible_mask.any():
        return ref_n, ref_med, ref_p90

    work = df.loc[eligible_mask, [*group_cols, val_col]].copy()
    work["_pos"] = np.flatnonzero(eligible_mask)

    for _, grp in work.groupby(group_cols, sort=False, dropna=False):
        positions = grp["_pos"].to_numpy(dtype=np.int64)
        vals = grp[val_col].to_numpy(dtype=float)
        m = len(vals)
        if m <= 1:
            ref_n[positions] = 0
            continue

        order = np.argsort(vals, kind="mergesort")
        sv = vals[order]
        sorted_pos = positions[order]
        k = m - 1  # leave-one-out sample size
        ranks = np.arange(m, dtype=np.int64)

        # Leave-one-out median on sorted array of length m:
        if k % 2 == 1:
            mid = k // 2
            med_vals = np.where(ranks <= mid, sv[mid + 1], sv[mid])
        else:
            lo = k // 2 - 1
            hi = k // 2
            v_lo = np.where(ranks <= lo, sv[lo + 1], sv[lo])
            v_hi = np.where(ranks <= hi, sv[hi + 1], sv[hi])
            med_vals = 0.5 * (v_lo + v_hi)

        # Leave-one-out linear-interpolated 90th percentile (matching np.quantile):
        q_pos = 0.90 * (k - 1)
        i0 = int(np.floor(q_pos))
        i1 = int(np.ceil(q_pos))
        frac = q_pos - i0
        q_lo = np.where(ranks <= i0, sv[i0 + 1], sv[i0])
        q_hi = np.where(ranks <= i1, sv[i1 + 1], sv[i1])
        p90_vals = q_lo + frac * (q_hi - q_lo)

        ref_n[sorted_pos] = k
        ref_med[sorted_pos] = med_vals
        ref_p90[sorted_pos] = p90_vals

    return ref_n, ref_med, ref_p90


def screen_ghanasps_channel_sales(
    channel_df: pd.DataFrame,
    *,
    min_ref: int = DEFAULT_MIN_REF,
    warn_ratio: float = DEFAULT_WARN_RATIO,
    extreme_ratio: float = DEFAULT_EXTREME_RATIO,
    matched_only: bool = False,
    uncomparable_units: frozenset[str] = UNCOMPARABLE_UNITS,
) -> pd.DataFrame:
    """Screen native Section 4O channel quantities and unit prices pre-addition.

    Computes exact leave-one-out reference counts, medians, and 90th percentiles
    across complete positive comparable-unit sales within both:

    1. ``(j, sale_unit, channel)`` — same crop, sale unit, and buyer channel;
    2. ``(j, sale_unit)`` — same crop and sale unit pooled across channels.

    Emits explicit structured alert columns and a comma-separated
    ``alert_codes`` summary for:

    * extreme (``> extreme_ratio``, default ``1000x``) and high
      (``> warn_ratio``, default ``100x``) channel quantity or unit-price ratios
      when ``ref_n >= min_ref``;
    * thin reference cells (``ref_n < min_ref``) on comparable positive sales;
    * uncomparable sale units (``Other``, ``Unknown``, or missing);
    * incomplete ``(quantity, unit, price)`` triples;
    * multi-channel two-unit records, unlinked sales, and same-unit
      ``quantity_sold > harvest_quantity`` rows.

    Does NOT mutate ``channel_df`` or alter any reported quantity, price, unit,
    or value.
    """
    if min_ref < 1:
        raise ValueError("min_ref must be at least 1")
    if warn_ratio <= 0 or extreme_ratio <= 0:
        raise ValueError("warn_ratio and extreme_ratio must be positive")

    required = {
        "i", "plot_id", "j", "channel", "quantity_sold", "sale_unit",
        "unit_price", "channel_value_source_prec", "channel_value",
        "matched_delivered_harvest", "unlinked_sale",
        "same_unit_as_harvest", "sold_exceeds_harvest_same_unit",
        "is_multi_channel", "is_two_unit_sale", "pair_status", "incomplete_pair",
    }
    missing = required - set(channel_df.columns)
    if missing:
        raise ValueError(
            f"screen_ghanasps_channel_sales: missing required columns {sorted(missing)}"
        )

    out = channel_df.copy()
    if matched_only:
        out = out.loc[out["matched_delivered_harvest"].to_numpy(dtype=bool)].reset_index(drop=True)
    else:
        out = out.reset_index(drop=True)

    n_rows = len(out)
    if n_rows == 0:
        for col, dtype in (
            ("comparable_unit", bool),
            ("ch_ref_n", "int64"),
            ("ch_qty_median", float),
            ("ch_qty_p90", float),
            ("ch_qty_ratio", float),
            ("ch_price_median", float),
            ("ch_price_p90", float),
            ("ch_price_ratio", float),
            ("pooled_ref_n", "int64"),
            ("pooled_qty_median", float),
            ("pooled_qty_p90", float),
            ("pooled_qty_ratio", float),
            ("pooled_price_median", float),
            ("pooled_price_p90", float),
            ("pooled_price_ratio", float),
            ("has_channel_ref", bool),
            ("has_pooled_ref", bool),
            ("alert_incomplete_pair", bool),
            ("alert_no_comparable_unit", bool),
            ("alert_thin_channel_ref", bool),
            ("alert_thin_pooled_ref", bool),
            ("alert_qty_gt_100x", bool),
            ("alert_qty_gt_1000x", bool),
            ("alert_price_gt_100x", bool),
            ("alert_price_gt_1000x", bool),
            ("alert_pooled_qty_gt_1000x", bool),
            ("alert_pooled_price_gt_1000x", bool),
            ("has_extreme_channel_alert", bool),
            ("alert_codes", "string"),
            ("has_alert", bool),
        ):
            out[col] = pd.Series(dtype=dtype)
        out.attrs["summary"] = {
            "rows_screened": 0,
            "matched_only": matched_only,
            "min_ref": min_ref,
            "extreme_channel_qty_count": 0,
            "extreme_channel_price_count": 0,
            "extreme_channel_total": 0,
        }
        return out

    complete_pos = out["pair_status"].eq("complete_positive").to_numpy(dtype=bool)
    sale_u = out["sale_unit"].astype("string")
    comparable = (
        sale_u.notna()
        & sale_u.str.strip().ne("")
        & ~sale_u.isin(uncomparable_units)
    ).to_numpy(dtype=bool)
    eligible = complete_pos & comparable & out["j"].notna().to_numpy(dtype=bool)

    ch_n, ch_q_med, ch_q_p90 = _leave_one_out_median_p90(
        out, ["j", "sale_unit", "channel"], "quantity_sold", eligible
    )
    _, ch_p_med, ch_p_p90 = _leave_one_out_median_p90(
        out, ["j", "sale_unit", "channel"], "unit_price", eligible
    )

    pool_n, pool_q_med, pool_q_p90 = _leave_one_out_median_p90(
        out, ["j", "sale_unit"], "quantity_sold", eligible
    )
    _, pool_p_med, pool_p_p90 = _leave_one_out_median_p90(
        out, ["j", "sale_unit"], "unit_price", eligible
    )

    q_arr = out["quantity_sold"].to_numpy(dtype=float)
    p_arr = out["unit_price"].to_numpy(dtype=float)

    with np.errstate(divide="ignore", invalid="ignore"):
        ch_q_ratio = np.where(eligible & (ch_q_med > 0), q_arr / ch_q_med, np.nan)
        ch_p_ratio = np.where(eligible & (ch_p_med > 0), p_arr / ch_p_med, np.nan)
        pool_q_ratio = np.where(eligible & (pool_q_med > 0), q_arr / pool_q_med, np.nan)
        pool_p_ratio = np.where(eligible & (pool_p_med > 0), p_arr / pool_p_med, np.nan)

    has_ch_ref = eligible & (ch_n >= min_ref) & np.isfinite(ch_q_med) & (ch_q_med > 0) & np.isfinite(ch_p_med) & (ch_p_med > 0)
    has_pool_ref = eligible & (pool_n >= min_ref) & np.isfinite(pool_q_med) & (pool_q_med > 0) & np.isfinite(pool_p_med) & (pool_p_med > 0)

    alert_incomplete = out["incomplete_pair"].to_numpy(dtype=bool)
    alert_no_comp_u = complete_pos & ~comparable
    alert_thin_ch = eligible & ~has_ch_ref
    alert_thin_pool = eligible & ~has_pool_ref

    alert_q_100 = has_ch_ref & (ch_q_ratio > warn_ratio)
    alert_q_1000 = has_ch_ref & (ch_q_ratio > extreme_ratio)
    alert_p_100 = has_ch_ref & (ch_p_ratio > warn_ratio)
    alert_p_1000 = has_ch_ref & (ch_p_ratio > extreme_ratio)
    alert_pool_q_1000 = has_pool_ref & (pool_q_ratio > extreme_ratio)
    alert_pool_p_1000 = has_pool_ref & (pool_p_ratio > extreme_ratio)

    sold_gt_harv = out["sold_exceeds_harvest_same_unit"].to_numpy(dtype=bool)
    two_unit = out["is_two_unit_sale"].to_numpy(dtype=bool)
    unlinked = out["unlinked_sale"].to_numpy(dtype=bool)
    pair_statuses = out["pair_status"].astype(str).to_numpy()

    codes_list: list[object] = []
    for k in range(n_rows):
        tags: list[str] = []
        if alert_incomplete[k]:
            tags.append(f"incomplete_pair:{pair_statuses[k]}")
        if alert_no_comp_u[k]:
            tags.append("no_comparable_unit")
        if alert_thin_ch[k]:
            tags.append("thin_channel_reference")
        if alert_thin_pool[k]:
            tags.append("thin_pooled_reference")
        if alert_q_1000[k]:
            tags.append("extreme_quantity_1000x")
        elif alert_q_100[k]:
            tags.append("high_quantity_100x")
        if alert_p_1000[k]:
            tags.append("extreme_price_1000x")
        elif alert_p_100[k]:
            tags.append("high_price_100x")
        if alert_pool_q_1000[k]:
            tags.append("pooled_extreme_quantity_1000x")
        if alert_pool_p_1000[k]:
            tags.append("pooled_extreme_price_1000x")
        if sold_gt_harv[k]:
            tags.append("sold_exceeds_harvest_same_unit")
        if two_unit[k]:
            tags.append("two_unit_multi_channel")
        if unlinked[k]:
            tags.append("unlinked_sale")
        codes_list.append(",".join(tags) if tags else pd.NA)

    out["comparable_unit"] = comparable
    out["ch_ref_n"] = ch_n
    out["ch_qty_median"] = ch_q_med
    out["ch_qty_p90"] = ch_q_p90
    out["ch_qty_ratio"] = ch_q_ratio
    out["ch_price_median"] = ch_p_med
    out["ch_price_p90"] = ch_p_p90
    out["ch_price_ratio"] = ch_p_ratio

    out["pooled_ref_n"] = pool_n
    out["pooled_qty_median"] = pool_q_med
    out["pooled_qty_p90"] = pool_q_p90
    out["pooled_qty_ratio"] = pool_q_ratio
    out["pooled_price_median"] = pool_p_med
    out["pooled_price_p90"] = pool_p_p90
    out["pooled_price_ratio"] = pool_p_ratio

    out["has_channel_ref"] = has_ch_ref
    out["has_pooled_ref"] = has_pool_ref
    out["alert_incomplete_pair"] = alert_incomplete
    out["alert_no_comparable_unit"] = alert_no_comp_u
    out["alert_thin_channel_ref"] = alert_thin_ch
    out["alert_thin_pooled_ref"] = alert_thin_pool
    out["alert_qty_gt_100x"] = alert_q_100
    out["alert_qty_gt_1000x"] = alert_q_1000
    out["alert_price_gt_100x"] = alert_p_100
    out["alert_price_gt_1000x"] = alert_p_1000
    out["alert_pooled_qty_gt_1000x"] = alert_pool_q_1000
    out["alert_pooled_price_gt_1000x"] = alert_pool_p_1000
    out["has_extreme_channel_alert"] = alert_q_1000 | alert_p_1000
    out["alert_codes"] = pd.Series(codes_list, dtype="string")
    out["has_alert"] = out["alert_codes"].notna().to_numpy(dtype=bool)

    out.attrs["summary"] = {
        "rows_screened": int(n_rows),
        "matched_only": bool(matched_only),
        "min_ref": int(min_ref),
        "warn_ratio": float(warn_ratio),
        "extreme_ratio": float(extreme_ratio),
        "complete_positive_rows": int(complete_pos.sum()),
        "comparable_positive_rows": int(eligible.sum()),
        "incomplete_pair_rows": int(alert_incomplete.sum()),
        "no_comparable_unit_rows": int(alert_no_comp_u.sum()),
        "channel_ref_ge_min_rows": int(has_ch_ref.sum()),
        "thin_channel_ref_rows": int(alert_thin_ch.sum()),
        "pooled_ref_ge_min_rows": int(has_pool_ref.sum()),
        "thin_pooled_ref_rows": int(alert_thin_pool.sum()),
        "high_channel_qty_100x_count": int(alert_q_100.sum()),
        "extreme_channel_qty_1000x_count": int(alert_q_1000.sum()),
        "high_channel_price_100x_count": int(alert_p_100.sum()),
        "extreme_channel_price_1000x_count": int(alert_p_1000.sum()),
        "extreme_channel_total": int((alert_q_1000 | alert_p_1000).sum()),
        "pooled_extreme_qty_1000x_count": int(alert_pool_q_1000.sum()),
        "pooled_extreme_price_1000x_count": int(alert_pool_p_1000.sum()),
        "sold_exceeds_harvest_same_unit_rows": int(sold_gt_harv.sum()),
        "two_unit_channel_rows": int(two_unit.sum()),
        "unlinked_channel_rows": int(unlinked.sum()),
    }
    return out


def audit_ghanasps_2017_crop_sales(
    *,
    min_ref: int = DEFAULT_MIN_REF,
    warn_ratio: float = DEFAULT_WARN_RATIO,
    extreme_ratio: float = DEFAULT_EXTREME_RATIO,
    matched_only: bool = False,
) -> pd.DataFrame:
    """Convenience entry point: extract and screen held GhanaSPS 2017-18 Section 4O."""
    extracted = extract_ghanasps_4o_channel_sales()
    screened = screen_ghanasps_channel_sales(
        extracted,
        min_ref=min_ref,
        warn_ratio=warn_ratio,
        extreme_ratio=extreme_ratio,
        matched_only=matched_only,
    )
    screened.attrs["extraction_summary"] = extracted.attrs.get("summary", {})
    return screened
