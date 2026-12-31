"""Source cells behind the three open items of GH #2274 (missing codes, non-ISA countries).

- Guyana 1992: every ``valiNN`` cell of ``DRBLS.dta`` equal to 999, 9,999, 99,999 or
  999,999, whether an ``assets`` value of that size is one cell or a sum, and the other
  values of the same item.
- Panama 2008: the source of every ``food_acquired`` row with ``Quantity == 999``, and the
  effect of mapping both ``s11a11c`` and ``s11a11d`` to ``s='other'``.
- South Africa 1993: the ``dura_n <= 0`` cells of ``M2_NFS4.dta``.

Each trace is compared with the served table key by key (:func:`match_by_key`).  How a
value sits among its peers does not decide whether it was meant as a code; the scanned
questionnaires were not examined.  No builder imports this module.  Ledger:
``.coder/ledger/2274-nonisa-missing-code-residuals.md``.
"""
from __future__ import annotations

from typing import Iterable, Mapping, Sequence

import numpy as np
import pandas as pd

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root

# Exact 46-block suffix -> item-name map from Guyana/_/assets.py (verbatim from
# DRBLS.dta variable labels; blocks 31, 31a, 31b share 'OTHER AUDIO-VISUAL').
GUYANA_DRBLS_ITEMS: dict[str, str] = {
    "01": "AIR CONDITIONER",
    "02": "REFRIGERATOR",
    "03": "COOKING RANGE",
    "04": "MICRO OVEN",
    "05": "ELECTRIC STOVE",
    "06": "GAS STOVE",
    "07": "KEROSENE OIL STOVE",
    "08": "FOOD PROC,MIXER,BLE",
    "09": "DISHWASHER",
    "10": "WASHING MACHINE",
    "11": "DRYING MACHINE",
    "12": "SEWING MACHINE",
    "13": "VACUUM CLEANER",
    "14": "IRON",
    "15": "FAN",
    "16": "BEDS",
    "17": "COTS",
    "18": "SOFA SET",
    "19": "MOTOR CAR",
    "20": "MOTOR CYCLE/SCOOTER",
    "21": "BICYCLE",
    "22": "TELEPHONE",
    "23": "TELEVISION",
    "24": "VIDEO REC/PLAYER",
    "25": "TAPE REC/PLAYER",
    "26": "PHONOGRAPH,DISC PLA",
    "27": "RADIO TURNER",
    "28": "MUSIC SYSTEM",
    "29": "PIANO,HARMONIUM",
    "30": "STRING INSTRUMENT",
    "31": "OTHER AUDIO-VISUAL",
    "31a": "OTHER AUDIO-VISUAL",
    "31b": "OTHER AUDIO-VISUAL",
    "32": "VIDEO CAMERA",
    "33": "MOVIE CAMERA",
    "34": "STILL CAMERA",
    "35": "CLOCK",
    "36": "WATCH",
    "37": "HORSE",
    "38": "BULLOCK",
    "39": "SHEEP/GOAT",
    "40": "CHICKEN/DUCK",
    "41": "DONKEY/MULES",
    "42": "COWS",
    "43": "PIGS",
    "44": "OTHER LIVESTOCK",
}

GUYANA_DEFAULT_TARGETS: tuple[int, ...] = (999, 9999, 99999, 999999)
GUYANA_NEIGHBOR_CHECKPOINTS: tuple[int, ...] = (998, 999, 1000, 9900, 9998, 9999, 10000)

PANAMA_2008_UNIT_CODES: dict[int, str] = {
    12: "gallon",
    13: "gram",
    20: "pound",
    21: "liter",
    27: "ounce",
    39: "unit",
    41: "milliliter",
}

PANAMA_2008_FLAG_TO_S: dict[str, str] = {
    "s11a11a": "produced",
    "s11a11b": "inkind",
    "s11a11c": "other",
    "s11a11d": "other",
}

PANAMA_2008_SENTINEL_THRESHOLD: float = 99999.0

SOUTH_AFRICA_COMPANION_COLUMNS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("M8_HROST.dta", ("gender_c", "age", "rel_head", "educ_c")),
    ("S4_HSV1.dta", ("roof1_c", "wall1_c", "floor1_c", "rooms_to", "ownship_")),
    ("S3_HSV2.dta", ("wsource_", "toilet_c")),
    ("S4_HDEF.dta", ("year1", "month1", "day1")),
    ("M2_NFS4.dta", ("dura_c", "dura_n")),
)


# ---------------------------------------------------------------------------
# Item 1: Guyana 1992 DRBLS.dta
# ---------------------------------------------------------------------------


def _value_counts_float_dict(series: pd.Series) -> dict[float, int]:
    vc = series.value_counts().sort_index()
    return {float(k): int(v) for k, v in vc.items()}


def match_by_key(
    served: pd.DataFrame, expected: pd.DataFrame, value: str, keys: Sequence[str]
) -> dict[str, int]:
    """Compare column *value* of two frames on *keys*; a missing key matches a missing key.

    ``differs`` counts common keys whose values are unequal or missing on one side only.
    Raises ``MergeError`` if *keys* repeat in either frame.
    """
    sides = []
    for frame in (served, expected):
        flat = frame.reset_index()
        side = pd.DataFrame({k: flat[k].astype("string").fillna("<NA>") for k in keys})
        side["value"] = pd.to_numeric(flat[value], errors="coerce").astype("float64")
        sides.append(side)
    joined = sides[0].merge(
        sides[1], on=list(keys), how="outer", validate="one_to_one", indicator=True,
        suffixes=("_served", "_expected"),
    )
    both = joined.loc[joined["_merge"].eq("both")]
    a, b = both["value_served"].to_numpy(dtype=float), both["value_expected"].to_numpy(dtype=float)
    return {
        "common_keys": int(len(both)),
        "served_only": int(joined["_merge"].eq("left_only").sum()),
        "expected_only": int(joined["_merge"].eq("right_only").sum()),
        "differs": int((~np.isclose(a, b, rtol=1e-9, atol=0.0, equal_nan=True)).sum()),
    }


def _refuse_fractional(series: pd.Series, name: str) -> None:
    bad = series.dropna()
    bad = bad.loc[bad % 1 != 0]
    if len(bad):
        raise ValueError(f"{name} holds non-integral codes: {sorted(set(bad))[:5]}")


def trace_guyana_drbls_frame(
    drb_raw: pd.DataFrame,
    covern: pd.DataFrame,
    *,
    targets: Sequence[int] = GUYANA_DEFAULT_TARGETS,
    items: Mapping[str, str] = GUYANA_DRBLS_ITEMS,
    served_assets: pd.DataFrame | None = None,
) -> dict[str, object]:
    """Trace raw ``DRBLS.dta`` cells to the summed ``assets`` rows.

    Every raw row is scanned, including rows with no ``newid`` or one absent from *covern*.
    Values are as recorded for the row, not divided by the number owned.
    """
    if "newid" not in drb_raw.columns:
        raise ValueError("drb_raw missing required column 'newid'")
    req_cov = {"NEWID", "ED", "SN", "HH"}
    if not req_cov.issubset(covern.columns):
        raise ValueError(f"covern missing required columns: {sorted(req_cov - set(covern.columns))}")

    cov = covern.dropna(subset=["NEWID"]).copy()
    cov["NEWID"] = pd.to_numeric(cov["NEWID"], errors="coerce")
    cov = cov.dropna(subset=["NEWID"])
    cov["NEWID"] = cov["NEWID"].astype("int64")
    id_map = cov.drop_duplicates("NEWID").set_index("NEWID")[["ED", "SN", "HH"]]

    drb = drb_raw.reset_index(drop=True)
    drb["newid_int"] = pd.to_numeric(drb["newid"], errors="coerce").astype("Int64")
    drb = drb.join(id_map, on="newid_int")
    drb["in_sample"] = drb["ED"].notna()

    n_raw_rows = int(len(drb_raw))
    n_in_sample = int(drb["in_sample"].sum())
    n_dropped = int((~drb["in_sample"]).sum())
    hh_row_counts = drb.groupby("newid_int").size().to_dict()

    present_blocks: list[tuple[str, str]] = [
        (suf, name)
        for suf, name in items.items()
        if f"item{suf}" in drb.columns and f"vali{suf}" in drb.columns
    ]

    # 1. Raw per-cell scan (pre-join and post-join) across all present blocks.
    raw_cell_rows: list[dict[str, object]] = []
    raw_target_counts: dict[int, dict[str, int]] = {}
    for target in targets:
        n_total_t = 0
        n_in_t = 0
        for suf, name in present_blocks:
            vcol = f"vali{suf}"
            icol = f"item{suf}"
            ycol = f"yri{suf}"
            vals = pd.to_numeric(drb[vcol], errors="coerce")
            hit_mask = vals == float(target)
            if not hit_mask.any():
                continue
            for idx_r in drb.index[hit_mask]:
                in_samp = bool(drb.loc[idx_r, "in_sample"])
                n_total_t += 1
                if in_samp:
                    n_in_t += 1
                qty_val = pd.to_numeric(drb.loc[idx_r, icol], errors="coerce")
                yr_val = (
                    pd.to_numeric(drb.loc[idx_r, ycol], errors="coerce")
                    if ycol in drb.columns
                    else np.nan
                )
                nid = drb.loc[idx_r, "newid_int"]
                raw_cell_rows.append(
                    {
                        "target": int(target),
                        "block": suf,
                        "item_name": name,
                        "in_sample": in_samp,
                        "item_qty": float(qty_val) if pd.notna(qty_val) else np.nan,
                        "value": float(vals.loc[idx_r]),
                        "year_acquired": float(yr_val) if pd.notna(yr_val) else np.nan,
                        "hh_drbls_rows": None if pd.isna(nid) else int(hh_row_counts[nid]),
                    }
                )
        raw_target_counts[int(target)] = {
            "total_raw": n_total_t,
            "in_sample": n_in_t,
            "out_of_sample": n_total_t - n_in_t,
        }
    raw_hits_df = pd.DataFrame(
        raw_cell_rows,
        columns=[
            "target",
            "block",
            "item_name",
            "in_sample",
            "item_qty",
            "value",
            "year_acquired",
            "hh_drbls_rows",
        ],
    )

    # 2. Build in-sample long detail table identically to Guyana/_/assets.py.
    in_df = drb.loc[drb["in_sample"]].copy()
    in_df["_hh_key"] = [
        f"{local_tools.format_id(ed)}-{local_tools.format_id(sn)}-{local_tools.format_id(hh)}"
        for ed, sn, hh in zip(in_df["ED"], in_df["SN"], in_df["HH"])
    ]

    frames: list[pd.DataFrame] = []
    for suf, name in present_blocks:
        vcol = f"vali{suf}"
        icol = f"item{suf}"
        ycol = f"yri{suf}"
        frames.append(
            pd.DataFrame(
                {
                    "_hh_key": in_df["_hh_key"].to_numpy(),
                    "block": suf,
                    "j": name,
                    "Quantity": pd.to_numeric(in_df[icol], errors="coerce").to_numpy(dtype=float),
                    "Value": pd.to_numeric(in_df[vcol], errors="coerce").to_numpy(dtype=float),
                    "Year": (
                        pd.to_numeric(in_df[ycol], errors="coerce").to_numpy(dtype=float)
                        if ycol in in_df.columns
                        else np.full(len(in_df), np.nan, dtype=float)
                    ),
                }
            )
        )
    if frames:
        long_all = pd.concat(frames, ignore_index=True)
    else:
        long_all = pd.DataFrame(columns=["_hh_key", "block", "j", "Quantity", "Value", "Year"])

    owned_mask = ~((long_all["Quantity"].fillna(0.0) == 0.0) & (long_all["Value"].fillna(0.0) == 0.0))
    owned = long_all.loc[owned_mask].copy()

    # Vectorized groupby + per-group decomposition for target & neighbor values.
    grp = owned.groupby(["_hh_key", "j"], observed=True)
    agg = grp[["Quantity", "Value"]].sum(min_count=1)
    agg["n_detail_rows"] = grp.size()
    agg["n_nonnull_val"] = grp["Value"].count()
    valued = owned.loc[owned["Value"].notna()].groupby(["_hh_key", "j"], observed=True)
    agg["n_distinct_blocks"] = valued["block"].nunique().reindex(agg.index, fill_value=0)

    check_values = sorted(set(int(v) for v in targets) | set(GUYANA_NEIGHBOR_CHECKPOINTS))
    agg_decomposition: dict[int, dict[str, int]] = {}
    target_provenance_rows: list[dict[str, object]] = []

    for val in check_values:
        m = agg["Value"] == float(val)
        n_tot = int(m.sum())
        n_single = int((m & (agg["n_nonnull_val"] == 1) & (agg["n_detail_rows"] == 1)).sum())
        n_single_val_multi_row = int(
            (m & (agg["n_nonnull_val"] == 1) & (agg["n_detail_rows"] > 1)).sum()
        )
        n_multi_sum = int((m & (agg["n_nonnull_val"] > 1)).sum())
        n_multi_block = int((m & (agg["n_distinct_blocks"] > 1)).sum())
        agg_decomposition[int(val)] = {
            "total": n_tot,
            "single_cell": n_single,
            "single_nonnull_multi_row": n_single_val_multi_row,
            "multi_cell_sum": n_multi_sum,
            "multi_block_sum": n_multi_block,
        }

        if val in targets and n_tot > 0:
            hit_keys = agg.index[m]
            for hh_key, j_name in hit_keys:
                sub = owned.loc[(owned["_hh_key"] == hh_key) & (owned["j"] == j_name)]
                blocks_tuple = tuple(sorted(set(sub.loc[sub["Value"].notna(), "block"].astype(str))))
                vals_tuple = tuple(float(x) for x in sub["Value"].dropna().tolist())
                qtys_tuple = tuple(float(x) for x in sub["Quantity"].dropna().tolist())
                yrs_tuple = tuple(float(x) for x in sub["Year"].dropna().tolist())
                if len(vals_tuple) == 1:
                    prov = "single_cell" if len(sub) == 1 else "one_value_among_rows"
                elif len(blocks_tuple) > 1:
                    prov = "multi_block_sum"
                else:
                    prov = "multi_row_sum"
                target_provenance_rows.append(
                    {
                        "target": int(val),
                        "j": str(j_name),
                        "provenance": prov,
                        "n_detail_rows": int(len(sub)),
                        "n_nonnull_val": int(len(vals_tuple)),
                        "blocks": blocks_tuple,
                        "contributing_values": vals_tuple,
                        "contributing_quantities": qtys_tuple,
                        "contributing_years": yrs_tuple,
                        "summed_value": float(agg.loc[(hh_key, j_name), "Value"]),
                    }
                )

    agg_provenance_df = pd.DataFrame(
        target_provenance_rows,
        columns=[
            "target",
            "j",
            "provenance",
            "n_detail_rows",
            "n_nonnull_val",
            "blocks",
            "contributing_values",
            "contributing_quantities",
            "contributing_years",
            "summed_value",
        ],
    )

    # 3. The other positive values of the same block, for every in-sample hit.  Cells equal
    #    to the target are left out, so a hit is not its own peer.
    peer_summaries: dict[tuple[str, int], dict[str, object]] = {}
    in_hits = raw_hits_df.loc[raw_hits_df["in_sample"].astype(bool)]
    for (suf, target), hits in in_hits.groupby(["block", "target"]):
        blk = owned.loc[(owned["block"] == suf) & (owned["Value"] > 0.0) & (owned["Value"] != target)]
        years = sorted(set(hits["year_acquired"].dropna()))

        def describe(values: pd.Series) -> dict[str, object]:
            n = len(values)
            return {
                "n_pos": int(n),
                **{f"p{q}": float(values.quantile(q / 100)) if n else np.nan for q in (10, 25, 50, 75, 90)},
                "max": float(values.max()) if n else np.nan,
                "n_gt_target": int((values > target).sum()),
                "share_gt_target": float((values > target).mean()) if n else np.nan,
            }

        pos = blk["Value"]
        peer_summaries[(str(suf), int(target))] = {
            "item_name": str(items[suf]),
            **describe(pos),
            "neighborhood_around_target": _value_counts_float_dict(
                pos.loc[pos.between(target * 0.8, target * 1.2)]
            ),
            "same_year_peers": {
                "years": years, **describe(blk.loc[blk["Year"].isin(years), "Value"]),
            },
        }

    # 4. All-block value continuum neighborhoods around 999 and 9,999.
    all_pos = owned.loc[owned["Value"].notna() & (owned["Value"] > 0.0), "Value"]
    neighborhoods = {
        "900_to_1100": _value_counts_float_dict(all_pos.loc[all_pos.between(900.0, 1100.0)]),
        "9000_to_11000": _value_counts_float_dict(all_pos.loc[all_pos.between(9000.0, 11000.0)]),
    }

    served_summary: dict[str, object] | None = None
    if served_assets is not None:
        sv = pd.to_numeric(served_assets["Value"], errors="coerce")
        served_summary = {
            "n_rows": int(len(served_assets)),
            "value_na_count": int(sv.isna().sum()),
            "checkpoint_counts": {int(v): int((sv == float(v)).sum()) for v in check_values},
            "value_vs_native": match_by_key(
                served_assets, agg.rename_axis(["i", "j"]), "Value", ("i", "j")
            ),
        }

    return {
        "raw_rows": n_raw_rows,
        "in_sample_rows": n_in_sample,
        "dropped_rows": n_dropped,
        "blocks_checked": len(present_blocks),
        "owned_detail_rows": int(len(owned)),
        "native_aggregated_rows": int(len(agg)),
        "native_value_na_count": int(agg["Value"].isna().sum()),
        "raw_negative_value_count": int((owned["Value"] < 0.0).sum()),
        "raw_negative_quantity_count": int((owned["Quantity"] < 0.0).sum()),
        "raw_target_counts": raw_target_counts,
        "raw_hits": raw_hits_df,
        "agg_decomposition": agg_decomposition,
        "agg_provenance": agg_provenance_df,
        "peer_summaries": peer_summaries,
        "neighborhoods": neighborhoods,
        "served_summary": served_summary,
    }


def audit_guyana_1992_drbls_from_source() -> dict[str, object]:
    """Run the Guyana 1992 trace on the held files."""
    croot = countries_root()
    drb_raw = local_tools.get_dataframe(
        str(croot / "Guyana" / "1992" / "Data" / "DRBLS.dta"),
        convert_categoricals=False,
        missing_codes=False,
    )
    drb_dec = local_tools.get_dataframe(
        str(croot / "Guyana" / "1992" / "Data" / "DRBLS.dta"),
        convert_categoricals=False,
        missing_codes=True,
    )
    cov = local_tools.get_dataframe(
        str(croot / "Guyana" / "1992" / "Data" / "COVERN.dta"),
        convert_categoricals=False,
        missing_codes=False,
    )
    served = Country("Guyana").assets()

    decoded_cells: list[dict[str, object]] = []
    for suf in GUYANA_DRBLS_ITEMS:
        for prefix in ("item", "vali", "yri"):
            col = f"{prefix}{suf}"
            if col not in drb_raw.columns:
                continue
            newly_na = drb_raw[col].notna() & drb_dec[col].isna()
            if newly_na.any():
                vals = [float(x) for x in pd.to_numeric(drb_raw.loc[newly_na, col], errors="coerce")]
                decoded_cells.append(
                    {"column": col, "count": int(newly_na.sum()), "decoded_values": vals}
                )

    result = trace_guyana_drbls_frame(drb_raw, cov, served_assets=served)
    result["curated_decoded_cells"] = decoded_cells
    return result


# ---------------------------------------------------------------------------
# Item 2: Panama 2008 05alimentos.dta (Quantity == 999 & s11a11c/s11a11d)
# ---------------------------------------------------------------------------


def _decode_panama_unit(code: object, unit_map: Mapping[int, str]) -> object:
    try:
        if pd.isna(code):
            return pd.NA
        return unit_map.get(int(code), pd.NA)
    except (ValueError, TypeError):
        return pd.NA


def trace_panama_2008_food_frame(
    raw_num: pd.DataFrame,
    *,
    prod_labels: pd.Series | None = None,
    item_map: Mapping[str, str] | None = None,
    unit_map: Mapping[int, str] = PANAMA_2008_UNIT_CODES,
    target_quantity: float = 999.0,
    sentinel_threshold: float = PANAMA_2008_SENTINEL_THRESHOLD,
    served_food: pd.DataFrame | None = None,
) -> dict[str, object]:
    """Trace Panama 2008 ``Quantity == 999`` provenance and ``s11a11c``/``s11a11d`` overlap.

    ``loop`` below repeats ``Panama/2008/_/food_acquired.py``, which writes one row per
    flag set.  ``single`` differs in one respect: a source row enters each ``s`` at most
    once, so a row with both ``s11a11c`` and ``s11a11d`` counts once in ``other``.
    Quantities are in each row's own unit and are not added across items.
    """
    required = {
        "hogar",
        "producto",
        "s11a6a",
        "s11a6b",
        "s11a6c",
        "s11a10a",
        "s11a10b",
        "s11a11a",
        "s11a11b",
        "s11a11c",
        "s11a11d",
    }
    missing = required - set(raw_num.columns)
    if missing:
        raise ValueError(f"raw_num missing required columns: {sorted(missing)}")

    p = raw_num.loc[:, sorted(required)].reset_index(drop=True)
    p["src_row"] = p.index
    if prod_labels is not None:
        if len(prod_labels) != len(p):
            raise ValueError("prod_labels length must match raw_num")
        prod_text = prod_labels.astype(str).str.strip().to_numpy()
    else:
        prod_text = p["producto"].astype(str).str.strip().to_numpy()
    p["_prod_text"] = prod_text

    if item_map is not None:
        p["j"] = pd.Series(prod_text, index=p.index).map(dict(item_map))
    else:
        p["j"] = pd.Series(prod_text, index=p.index)

    p["_hh_key"] = p["hogar"].map(local_tools.format_id)

    sentinel_counts: dict[str, int] = {}
    raw_target_field_counts: dict[str, int] = {}
    for col in ("s11a6a", "s11a6c", "s11a10a"):
        raw_vals = pd.to_numeric(p[col], errors="coerce")
        p[f"{col}_raw"] = raw_vals
        sentinel_counts[col] = int((raw_vals >= sentinel_threshold).sum())
        raw_target_field_counts[col] = int((raw_vals == target_quantity).sum())
        p[col] = raw_vals.where(raw_vals < sentinel_threshold, np.nan)

    p["u_bought"] = p["s11a6b"].map(lambda c: _decode_panama_unit(c, unit_map))
    p["u_obtained"] = p["s11a10b"].map(lambda c: _decode_panama_unit(c, unit_map))

    # --- 1. Replicate current Panama/2008/_/food_acquired.py with provenance ---
    records: list[pd.DataFrame] = []

    buy = p.loc[
        p["s11a6a"].notna() | p["s11a6c"].notna(),
        ["src_row", "_hh_key", "j", "producto", "u_bought", "s11a6a", "s11a6c"],
    ].copy()
    buy = buy.rename(columns={"u_bought": "u", "s11a6a": "Quantity", "s11a6c": "Expenditure"})
    buy["s"] = "purchased"
    buy["flag_src"] = "purchased"
    records.append(buy)

    obtained = p.loc[p["s11a10a"].notna() & (p["s11a10a"] > 0.0)].copy()
    for flag, s_val in PANAMA_2008_FLAG_TO_S.items():
        sub = obtained.loc[
            obtained[flag] == 1,
            ["src_row", "_hh_key", "j", "producto", "u_obtained", "s11a10a"],
        ].copy()
        if sub.empty:
            continue
        sub = sub.rename(columns={"u_obtained": "u", "s11a10a": "Quantity"})
        sub["Expenditure"] = np.nan
        sub["s"] = s_val
        sub["flag_src"] = flag
        records.append(sub)

    flagset = (
        (obtained["s11a11a"] == 1)
        | (obtained["s11a11b"] == 1)
        | (obtained["s11a11c"] == 1)
        | (obtained["s11a11d"] == 1)
    )
    unflagged = obtained.loc[
        ~flagset,
        ["src_row", "_hh_key", "j", "producto", "u_obtained", "s11a10a"],
    ].copy()
    if not unflagged.empty:
        unflagged = unflagged.rename(columns={"u_obtained": "u", "s11a10a": "Quantity"})
        unflagged["Expenditure"] = np.nan
        unflagged["s"] = "produced"
        unflagged["flag_src"] = "unflagged"
        records.append(unflagged)

    out = pd.concat(records, ignore_index=True)
    out = out.loc[out["j"].notna()].copy()
    out["u"] = out["u"].astype("string")
    out["Quantity"] = pd.to_numeric(out["Quantity"], errors="coerce").astype("float64")
    out["Expenditure"] = pd.to_numeric(out["Expenditure"], errors="coerce").astype("float64")
    out.loc[out["Quantity"] == 0.0, "Quantity"] = np.nan
    out.loc[out["Expenditure"] == 0.0, "Expenditure"] = np.nan

    value_only = out["Quantity"].isna() & out["u"].isna() & out["Expenditure"].notna()
    out["is_value_only"] = value_only
    out.loc[value_only, "u"] = "Value"
    out.loc[value_only, "Quantity"] = out.loc[value_only, "Expenditure"]
    out = out.loc[out["Quantity"].notna() | out["Expenditure"].notna()].copy()

    def serve(rows: pd.DataFrame) -> pd.DataFrame:
        g = rows.groupby(["_hh_key", "j", "u", "s"], dropna=False)
        table = g[["Quantity", "Expenditure"]].sum(min_count=1)
        table["n_contributing"] = g.size()
        table["n_source_rows"] = g["src_row"].nunique()
        return table.dropna(subset=["Quantity", "Expenditure"], how="all")

    sim = serve(out)
    single = serve(out.drop_duplicates(["src_row", "s"]))

    # Trace every simulated served row with Quantity == target_quantity.
    m_target = sim["Quantity"] == float(target_quantity)
    target_rows: list[dict[str, object]] = []
    for (hh_key, j_val, u_val, s_val), srow in sim.loc[m_target].iterrows():
        u_cmp = out["u"].isna() if pd.isna(u_val) else (out["u"] == u_val)
        contrib = out.loc[
            (out["_hh_key"] == hh_key) & (out["j"] == j_val) & u_cmp & (out["s"] == s_val)
        ]
        n_contrib = int(len(contrib))
        any_val_only = bool(contrib["is_value_only"].any())
        if n_contrib > 1:
            prov = "multi_row_sum"
        elif any_val_only:
            prov = "value_only_s11a6c"
        elif s_val == "purchased":
            prov = "raw_purchased_single_cell"
        else:
            prov = "raw_nonpurchased_single_cell"

        qty_v = float(srow["Quantity"])
        exp_v = float(srow["Expenditure"]) if pd.notna(srow["Expenditure"]) else np.nan
        # Ratio of the sums; the builder serves the mean of the rows' own ratios.
        price_v = (exp_v / qty_v) if (pd.notna(exp_v) and qty_v > 0.0) else np.nan

        # Peer distribution for same (j, u, s), excluding this target row.
        sim_r = sim.reset_index()
        u_peer_cmp = sim_r["u"].isna() if pd.isna(u_val) else (sim_r["u"] == u_val)
        peers = sim_r.loc[
            (sim_r["j"] == j_val)
            & u_peer_cmp
            & (sim_r["s"] == s_val)
            & ~((sim_r["_hh_key"] == hh_key) & (sim_r["Quantity"] == float(target_quantity)))
        ]
        peer_q = peers["Quantity"].dropna()
        peer_p = (peers["Expenditure"] / peers["Quantity"]).replace([np.inf, -np.inf], np.nan).dropna()

        target_rows.append(
            {
                "j": str(j_val),
                "u": str(u_val) if pd.notna(u_val) else "<NA>",
                "s": str(s_val),
                "quantity": qty_v,
                "expenditure": exp_v,
                "implied_price": price_v,
                "provenance": prov,
                "n_contributing": n_contrib,
                "is_value_only": any_val_only,
                "contributing_productos": tuple(
                    int(x) for x in pd.to_numeric(contrib["producto"], errors="coerce").dropna()
                ),
                "contributing_quantities": tuple(float(x) for x in contrib["Quantity"].dropna()),
                "contributing_flags": tuple(str(x) for x in contrib["flag_src"]),
                "peer_count": int(len(peer_q)),
                "peer_qty_p10": float(peer_q.quantile(0.10)) if len(peer_q) else np.nan,
                "peer_qty_p50": float(peer_q.median()) if len(peer_q) else np.nan,
                "peer_qty_p90": float(peer_q.quantile(0.90)) if len(peer_q) else np.nan,
                "peer_qty_max": float(peer_q.max()) if len(peer_q) else np.nan,
                "peer_n_ge_target": int((peer_q >= float(target_quantity)).sum()),
                "peer_share_ge_target": (
                    float((peer_q >= float(target_quantity)).mean()) if len(peer_q) else np.nan
                ),
                "peer_price_p10": float(peer_p.quantile(0.10)) if len(peer_p) else np.nan,
                "peer_price_p50": float(peer_p.median()) if len(peer_p) else np.nan,
                "peer_price_p90": float(peer_p.quantile(0.90)) if len(peer_p) else np.nan,
            }
        )

    target_df = pd.DataFrame(
        target_rows,
        columns=[
            "j",
            "u",
            "s",
            "quantity",
            "expenditure",
            "implied_price",
            "provenance",
            "n_contributing",
            "is_value_only",
            "contributing_productos",
            "contributing_quantities",
            "contributing_flags",
            "peer_count",
            "peer_qty_p10",
            "peer_qty_p50",
            "peer_qty_p90",
            "peer_qty_max",
            "peer_n_ge_target",
            "peer_share_ge_target",
            "peer_price_p10",
            "peer_price_p50",
            "peer_price_p90",
        ],
    )

    # --- 2. Full 4-flag combination table & s11a11c + s11a11d double-'other' check ---
    obt = obtained.copy()
    obt["f_a"] = (obt["s11a11a"] == 1).astype(int)
    obt["f_b"] = (obt["s11a11b"] == 1).astype(int)
    obt["f_c"] = (obt["s11a11c"] == 1).astype(int)
    obt["f_d"] = (obt["s11a11d"] == 1).astype(int)
    obt["is_harm"] = obt["j"].notna().astype(int)

    if not obt.empty:
        combo_df = (
            obt.groupby(["f_a", "f_b", "f_c", "f_d"], as_index=False)
            .agg(
                raw_rows=("s11a10a", "size"),
                harmonized_rows=("is_harm", "sum"),
            )
            .sort_values(["f_a", "f_b", "f_c", "f_d"])
            .reset_index(drop=True)
        )
    else:
        combo_df = pd.DataFrame(
            columns=["f_a", "f_b", "f_c", "f_d", "raw_rows", "harmonized_rows"]
        )

    both_cd_obt = obt.loc[(obt["f_c"] == 1) & (obt["f_d"] == 1)].copy()
    both_cd_harm = both_cd_obt.loc[both_cd_obt["j"].notna()].copy()
    both_cd_all_rows = p.loc[(p["s11a11c"] == 1) & (p["s11a11d"] == 1)]

    # The library serves a missing ``u`` as 'Unknown', which the wave script does not write.
    def as_served(table: pd.DataFrame) -> pd.DataFrame:
        flat = table.reset_index().rename(columns={"_hh_key": "i"})
        return flat.assign(u=flat["u"].astype("string").fillna("Unknown"))

    # The s='other' quantity of each such row's key: per flag, once per source row, served.
    names = ["i", "j", "u", "s"]
    other = as_served(both_cd_harm.drop(columns="u", errors="ignore").rename(columns={"u_obtained": "u"}))
    other["s"] = "other"
    columns = {"loop_other_quantity": as_served(sim), "single_other_quantity": as_served(single)}
    if served_food is not None:
        columns["served_other_quantity"] = as_served(served_food)
    for column, table in columns.items():
        lookup = table[[*names, "Quantity"]].rename(columns={"Quantity": column})
        other = other.merge(lookup, on=names, how="left", validate="many_to_one")
    dup_other_df = pd.DataFrame(
        {
            "producto": other["producto"].astype("Int64"),
            "j": other["j"],
            "u": other["u"],
            "raw_quantity": other["s11a10a"],
            **{column: other[column] for column in columns},
            "also_produced": other["f_a"].eq(1),
            "also_inkind": other["f_b"].eq(1),
        }
    )

    # Served rows made of several emitted rows: one source row twice, or several source rows.
    multi = sim.loc[sim["n_contributing"] > 1]
    n_multi_double_other = int((multi["n_contributing"] > multi["n_source_rows"]).sum())
    n_multi_product_collapse = int((multi["n_source_rows"] > 1).sum())

    # Distinct canonical s buckets activated per obtained row (measures cross-source replication).
    distinct_s_count = (
        obt["f_a"] + obt["f_b"] + ((obt["f_c"] == 1) | (obt["f_d"] == 1)).astype(int)
    )
    n_cross_source_multiflag = int((distinct_s_count >= 2).sum())

    served_check: dict[str, object] | None = None
    if served_food is not None:
        sf_q = pd.to_numeric(served_food["Quantity"], errors="coerce")
        served_check = {
            "n_rows": int(len(served_food)),
            "target_quantity_count": int((sf_q == float(target_quantity)).sum()),
            **{
                name: match_by_key(served_food, as_served(table), "Quantity", ("i", "j", "u", "s"))
                for name, table in (("loop", sim), ("single", single))
            },
        }

    return {
        "raw_rows": int(len(raw_num)),
        "simulated_served_rows": int(len(sim)),
        "value_only_rows": int(pd.Series(sim.index.get_level_values("u")).eq("Value").sum()),
        "sentinel_ge_99999_counts": sentinel_counts,
        "raw_target_field_counts": raw_target_field_counts,
        "target_quantity": float(target_quantity),
        "target_served_count": int(len(target_df)),
        "target_rows": target_df,
        "obtained_rows_total": int(len(obt)),
        "obtained_rows_harmonized": int(obt["j"].notna().sum()),
        "flag_combinations": combo_df,
        "both_cd_all_rows": int(len(both_cd_all_rows)),
        "both_cd_obtained_rows": int(len(both_cd_obt)),
        "both_cd_harmonized_rows": int(len(both_cd_harm)),
        "double_other_rows": dup_other_df,
        "multi_contributing_groups_total": int(len(multi)),
        "multi_contributing_double_other_groups": n_multi_double_other,
        "multi_contributing_product_collapse_groups": n_multi_product_collapse,
        "cross_source_multiflag_obtained_rows": n_cross_source_multiflag,
        "served_check": served_check,
    }


def audit_panama_2008_alimentos_from_source() -> dict[str, object]:
    """Run the Panama 2008 trace on the held file."""
    croot = countries_root()
    alimentos_path = str(croot / "Panama" / "2008" / "Data" / "05alimentos.dta")
    pan_num = local_tools.get_dataframe(
        alimentos_path, convert_categoricals=False, missing_codes=False
    )
    pan_cat = local_tools.get_dataframe(
        alimentos_path, convert_categoricals=True, missing_codes=False
    )
    food_items = local_tools.df_from_orgfile(
        str(croot / "Panama" / "_" / "categorical_mapping.org"), name="harmonize_food"
    )
    food_items = food_items.loc[:, ["Preferred Label", "2008"]].copy()
    food_items["2008"] = food_items["2008"].astype(str).str.strip()
    food_items = food_items.replace(["", "---", "nan"], pd.NA).dropna()
    item_map = dict(zip(food_items["2008"], food_items["Preferred Label"].str.strip()))

    # Wave-scoped call only (1997/2003 are not required for this 2008 audit).
    served_2008 = Country("Panama")["2008"].grab_data("food_acquired")
    return trace_panama_2008_food_frame(
        pan_num,
        prod_labels=pan_cat["producto"],
        item_map=item_map,
        served_food=served_2008,
    )


# ---------------------------------------------------------------------------
# Item 3: South Africa 1993 M2_NFS4.dta (dura_n <= 0 reconciliation)
# ---------------------------------------------------------------------------


def reconcile_south_africa_dura_n_frame(
    raw_m2: pd.DataFrame,
    *,
    strata: pd.DataFrame | None = None,
    decoded_m2: pd.DataFrame | None = None,
    served_assets: pd.DataFrame | None = None,
) -> dict[str, object]:
    """Trace the ``dura_n <= 0`` cells of ``M2_NFS4.dta`` to the decoded read and ``assets``.

    *decoded_m2* must hold the same rows in the same order as *raw_m2*.
    """
    req = {"hhid", "dura_c", "dura_n"}
    missing = req - set(raw_m2.columns)
    if missing:
        raise ValueError(f"raw_m2 missing required columns: {sorted(missing)}")

    dura_n = pd.to_numeric(raw_m2["dura_n"], errors="coerce")
    dura_c = pd.to_numeric(raw_m2["dura_c"], errors="coerce")
    _refuse_fractional(dura_n, "dura_n")
    _refuse_fractional(dura_c, "dura_c")

    dup_mask = raw_m2.duplicated(subset=["hhid", "dura_c"], keep=False)
    n_dup_rows = int(dup_mask.sum())

    in_strata_count: int | None = None
    missing_from_strata_count: int | None = None
    if strata is not None:
        if "hhid" not in strata.columns:
            raise ValueError("strata missing required column 'hhid'")
        strata_ids = set(strata["hhid"].dropna().tolist())
        in_mask = raw_m2["hhid"].isin(strata_ids)
        in_strata_count = int(in_mask.sum())
        missing_from_strata_count = int((~in_mask).sum())

    le0_mask = dura_n <= 0.0
    le0_counts_by_value = {
        int(val): int((dura_n == float(val)).sum()) for val in (-4, -3, -2, -1, 0)
    }

    le0_frame = pd.DataFrame(
        {
            "dura_n": dura_n.loc[le0_mask].astype(int),
            "dura_c": dura_c.loc[le0_mask].astype(int),
        }
    )
    if not le0_frame.empty:
        by_item = (
            le0_frame.groupby(["dura_n", "dura_c"], as_index=False)
            .size()
            .rename(columns={"size": "count"})
            .sort_values(["dura_n", "dura_c"])
            .reset_index(drop=True)
        )
    else:
        by_item = pd.DataFrame(columns=["dura_n", "dura_c", "count"])

    decoded_by_value: dict[int, int] | None = None
    n_otherwise_changed: int | None = None
    if decoded_m2 is not None:
        for key in ("hhid", "dura_c"):
            if not np.array_equal(raw_m2[key].to_numpy(), decoded_m2[key].to_numpy()):
                raise ValueError(f"raw_m2 and decoded_m2 differ in {key}")
        dec = pd.to_numeric(decoded_m2["dura_n"], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
        raw = dura_n.to_numpy(dtype=float, na_value=np.nan)
        blanked = ~np.isnan(raw) & np.isnan(dec)
        decoded_by_value = {
            int(k): int(v) for k, v in pd.Series(raw[blanked]).value_counts().sort_index().items()
        }
        n_otherwise_changed = int((~blanked & ~np.isclose(raw, dec, equal_nan=True)).sum())

    served_summary: dict[str, object] | None = None
    if served_assets is not None:
        expected = pd.DataFrame(
            {
                "i": raw_m2["hhid"].map(local_tools.format_id),
                "j": raw_m2["dura_c"].map(local_tools.format_id),
                "Quantity": dura_n,
            }
        )
        sq = pd.to_numeric(served_assets["Quantity"], errors="coerce")
        served_summary = {
            "n_rows": int(len(served_assets)),
            "na_count": int(sq.isna().sum()),
            "negative_count": int((sq < 0.0).sum()),
            "zero_count": int((sq == 0.0).sum()),
            "positive_count": int((sq > 0.0).sum()),
            "quantity_vs_raw": match_by_key(served_assets, expected, "Quantity", ("i", "j")),
        }

    return {
        "raw_rows": int(len(raw_m2)),
        "raw_dura_n_na": int(dura_n.isna().sum()),
        "raw_dura_n_le0_total": int(le0_mask.sum()),
        "raw_dura_n_lt0_total": int((dura_n < 0.0).sum()),
        "raw_dura_n_eq0_total": int((dura_n == 0.0).sum()),
        "raw_le0_by_value": le0_counts_by_value,
        "raw_le0_by_item": by_item,
        "duplicate_hhid_dura_c_rows": n_dup_rows,
        "in_strata_rows": in_strata_count,
        "missing_from_strata_rows": missing_from_strata_count,
        "decoded_by_value": decoded_by_value,
        "otherwise_changed_by_decode": n_otherwise_changed,
        "served_summary": served_summary,
    }


def summarize_negative_sentinels_by_column(
    frames_by_file: Mapping[str, pd.DataFrame],
    specs: Iterable[tuple[str, Sequence[str]]] = SOUTH_AFRICA_COMPANION_COLUMNS,
) -> pd.DataFrame:
    """Tabulate negative integer sentinel counts across companion source frames."""
    rows: list[dict[str, object]] = []
    for filename, cols in specs:
        if filename not in frames_by_file:
            continue
        df = frames_by_file[filename]
        for col in cols:
            if col not in df.columns:
                continue
            s = pd.to_numeric(df[col], errors="coerce")
            neg = s.loc[s < 0.0]
            _refuse_fractional(neg, f"{filename}:{col}")
            counts = {int(k): int(v) for k, v in neg.value_counts().sort_index().items()}
            rows.append(
                {
                    "file": filename,
                    "column": col,
                    "n_minus_4": counts.get(-4, 0),
                    "n_minus_3": counts.get(-3, 0),
                    "n_minus_2": counts.get(-2, 0),
                    "n_minus_1": counts.get(-1, 0),
                    "n_other_negative": sum(
                        v for k, v in counts.items() if k not in (-4, -3, -2, -1)
                    ),
                    "n_negative_total": int(len(neg)),
                }
            )
    return pd.DataFrame(
        rows,
        columns=[
            "file",
            "column",
            "n_minus_4",
            "n_minus_3",
            "n_minus_2",
            "n_minus_1",
            "n_other_negative",
            "n_negative_total",
        ],
    )


def audit_south_africa_1993_assets_from_source() -> dict[str, object]:
    """Run the South Africa 1993 trace on the held files; ``za94hh85_V2.pdf`` is not opened."""
    data_dir = countries_root() / "South Africa" / "1993" / "Data"
    raw_m2 = local_tools.get_dataframe(
        str(data_dir / "M2_NFS4.dta"), convert_categoricals=False, missing_codes=False
    )
    dec_m2 = local_tools.get_dataframe(
        str(data_dir / "M2_NFS4.dta"), convert_categoricals=False, missing_codes=True
    )
    strata = local_tools.get_dataframe(
        str(data_dir / "STRATA2.dta"), convert_categoricals=False, missing_codes=False
    )
    served = Country("South Africa").assets()

    frames_by_file: dict[str, pd.DataFrame] = {"M2_NFS4.dta": raw_m2}
    for fn, _cols in SOUTH_AFRICA_COMPANION_COLUMNS:
        if fn in frames_by_file:
            continue
        frames_by_file[fn] = local_tools.get_dataframe(
            str(data_dir / fn), convert_categoricals=False, missing_codes=False
        )

    rec = reconcile_south_africa_dura_n_frame(
        raw_m2, strata=strata, decoded_m2=dec_m2, served_assets=served
    )
    rec["companion_negative_sentinels"] = summarize_negative_sentinels_by_column(frames_by_file)
    return rec
