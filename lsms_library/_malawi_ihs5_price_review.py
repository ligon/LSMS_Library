"""Opt-in review diagnostics for Malawi IHS5/IHPS 2019-20 price and unit conflicts.

Implements read-only, non-mutating review flags for two anomalies documented
during #2484 local-price validation:

* GH #2634 (``community_prices``, Module CK ``com_ck.dta`` / ``com_ck_19.dta``):
  flags available kilogram readings with ``ckb == 1``, ``ckc >= 100`` and
  rate ``<= 1%`` of the leave-one-area-out peer median (apparent field-swap
  candidates), and extreme high-rate outliers (rate ``>= 100x`` peer median),
  while leaving original served ``Price`` and ``NumberOfUnits`` untouched and
  preserving the meaning of ordinary multi-unit and missing-basis responses.
* GH #2635 (``food_acquired``, Module G1 ``HH_MOD_G1.dta`` / ``hh_mod_g1_19.dta``):
  flags equal-numeric-amount (``hh_g03a == hh_g04a > 0``) household food lines
  with positive expenditure where consumed and purchased units disagree across
  a 1000x metric pair (default ``Gram = 18`` vs ``Kilogramme = 1``), separating
  rate-corroborated purchase outliers from uncorroborated equal-amount
  mismatches, while preserving submitted units and payments and never flagging
  legitimate differences where ``quantity_consumed != quantity_purchased``.

Returned frames include local verification keys (``v`` or ``i``). Keep
returned rows private; share aggregate counts only.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from lsms_library.crop_valuation import _other_sellers
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

from lsms_library.countries.Malawi._.malawi import _CK_PRICE_SOURCES, _price_block


WAVE = "2019-20"

_G1_SOURCES = (
    ("cross_section", "Cross_Sectional/HH_MOD_G1.dta", "case_id", "cs-19-"),
    ("panel", "Panel/hh_mod_g1_19.dta", "y4_hhid", ""),
)

_G1_COLUMNS = (
    "hh_g02",
    "hh_g03a",
    "hh_g03b",
    "hh_g03b_label",
    "hh_g04a",
    "hh_g04b",
    "hh_g04b_label",
    "hh_g05",
    "hh_g06a",
    "hh_g07a",
)


def flag_community_kg_quotes(
    df: pd.DataFrame,
    *,
    min_peers: int = 10,
    low_ratio: float = 0.01,
    high_ratio: float = 100.0,
    min_swap_units: float = 100.0,
) -> pd.DataFrame:
    """Attach #2634 review flags to Module CK community price readings.

    Parameters
    ----------
    df : pd.DataFrame
        Source-level Module CK readings with columns ``v``, ``com_ck00a``,
        ``cka``, ``ckb``, ``ckc``, ``ckd``. Not mutated.
    min_peers : int, default 10
        Minimum number of other areas required to evaluate a quote.
    low_ratio : float, default 0.01
        Maximum ``rate_per_kg / peer_median`` for a ``price == 1`` apparent
        swap candidate.
    high_ratio : float, default 100.0
        Minimum ``rate_per_kg / peer_median`` for an extreme high-rate flag.
    min_swap_units : float, default 100.0
        Minimum numeric ``ckc`` for a ``price == 1`` apparent swap candidate.

    Returns
    -------
    pd.DataFrame
        Copy of ``df`` with original ``ckb`` and ``ckc`` preserved unchanged
        and diagnostic columns added: ``price``, ``number_of_units``,
        ``eligible_kg``, ``rate_per_kg``, ``peer_median``, ``peer_count``,
        ``ratio``, ``review_flag``, ``needs_review``, and
        ``swapped_rate_if_reversed``.
    """
    required = {"v", "com_ck00a", "cka", "ckb", "ckc", "ckd"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"flag_community_kg_quotes: missing required columns {sorted(missing)}")

    out = df.copy()
    v = out["v"].astype("string").str.strip()
    item_code = pd.to_numeric(out["com_ck00a"], errors="coerce")
    avail = pd.to_numeric(out["cka"], errors="coerce")
    unit_code = pd.to_numeric(out["ckd"], errors="coerce")
    price = pd.to_numeric(out["ckb"], errors="coerce").astype(float)
    nunits = pd.to_numeric(out["ckc"], errors="coerce").astype(float)

    eligible = (
        v.notna()
        & v.ne("")
        & item_code.notna()
        & avail.eq(1)
        & unit_code.eq(1)
        & price.gt(0)
        & np.isfinite(price)
        & nunits.gt(0)
        & np.isfinite(nunits)
    )

    rate_per_kg = pd.Series(np.nan, index=out.index, dtype=float)
    rate_per_kg.loc[eligible] = price.loc[eligible] / nunits.loc[eligible]

    peer_median = pd.Series(np.nan, index=out.index, dtype=float)
    peer_count = pd.Series(0, index=out.index, dtype="Int64")

    if eligible.any():
        work = pd.DataFrame({
            "_item": item_code.loc[eligible].to_numpy(),
            "_v": v.loc[eligible].to_numpy(),
            "_rate": rate_per_kg.loc[eligible].to_numpy(dtype=float),
        })
        # One median rate per (item_code, area), then leave-one-area-out median.
        votes = (
            work.groupby(["_item", "_v"], sort=False)["_rate"]
            .median()
            .reset_index(name="_ea_rate")
        )
        n = len(votes)
        p_med, p_cnt = _other_sellers(
            votes[["_item"]],
            votes["_v"].to_numpy(),
            np.ones(n, dtype=bool),
            votes["_ea_rate"].to_numpy(dtype=float),
            np.ones(n, dtype=float),
        )
        votes["_peer_median"] = p_med
        votes["_peer_count"] = p_cnt
        aligned = work[["_item", "_v"]].merge(
            votes[["_item", "_v", "_peer_median", "_peer_count"]],
            on=["_item", "_v"],
            how="left",
            validate="many_to_one",
        )
        peer_median.loc[eligible] = aligned["_peer_median"].to_numpy(dtype=float)
        peer_count.loc[eligible] = pd.array(aligned["_peer_count"].to_numpy(), dtype="Int64")

    has_peers = eligible & peer_count.ge(min_peers).fillna(False) & peer_median.gt(0).fillna(False)
    ratio = pd.Series(np.nan, index=out.index, dtype=float)
    ratio.loc[has_peers] = rate_per_kg.loc[has_peers] / peer_median.loc[has_peers]

    is_swap = (
        has_peers
        & price.eq(1.0)
        & nunits.ge(min_swap_units)
        & ratio.le(low_ratio).fillna(False)
    )
    is_extreme_high = has_peers & ratio.ge(high_ratio).fillna(False)

    review_flag = pd.Series(pd.NA, index=out.index, dtype="string")
    review_flag.loc[is_swap] = "price_one_large_units"
    review_flag.loc[is_extreme_high] = "extreme_high_rate"

    swapped_rate = pd.Series(np.nan, index=out.index, dtype=float)
    swapped_rate.loc[is_swap] = nunits.loc[is_swap] / price.loc[is_swap]

    out["price"] = price
    out["number_of_units"] = nunits
    out["eligible_kg"] = eligible.to_numpy(dtype=bool)
    out["rate_per_kg"] = rate_per_kg
    out["peer_median"] = peer_median
    out["peer_count"] = peer_count
    out["ratio"] = ratio
    out["review_flag"] = review_flag
    out["needs_review"] = review_flag.notna().to_numpy(dtype=bool)
    out["swapped_rate_if_reversed"] = swapped_rate
    return out


def review_community_prices_2019(
    *,
    flagged_only: bool = True,
    min_peers: int = 10,
    low_ratio: float = 0.01,
    high_ratio: float = 100.0,
    min_swap_units: float = 100.0,
) -> pd.DataFrame:
    """Read Malawi 2019-20 Module CK files and apply #2634 review flags.

    Reuses ``malawi._CK_PRICE_SOURCES['2019-20']`` and ``malawi._price_block``
    so the ``cs-19-`` cross-section / bare panel EA distinction, availability,
    item labels, and unit labels match served ``community_prices`` exactly.
    """
    data = countries_root() / "Malawi" / WAVE / "Data"
    cols = ["ea_id", "com_ck00a", "cka", "ckb", "ckc", "ckd"]
    pieces = []
    for rel, fields, strip_ck in _CK_PRICE_SOURCES[WAVE]:
        raw = get_dataframe(
            data / rel, columns=cols, convert_categoricals=False, missing_codes=False
        ).reset_index(drop=True)
        block = _price_block(raw, t=WAVE, strip_ck=strip_ck, **fields)
        src = raw.loc[block.index].reset_index(drop=True)
        blk = block.reset_index(drop=True)
        src["source_file"] = rel
        src["t"] = WAVE
        src["v"] = blk["v"]
        src["j"] = blk["j"]
        src["u"] = blk["u"]
        src["Price"] = blk["Price"]
        src["NumberOfUnits"] = blk["NumberOfUnits"]
        src["Available"] = blk["Available"]
        pieces.append(src)

    combined = pd.concat(pieces, ignore_index=True)
    reviewed = flag_community_kg_quotes(
        combined,
        min_peers=min_peers,
        low_ratio=low_ratio,
        high_ratio=high_ratio,
        min_swap_units=min_swap_units,
    )
    summary = {
        "total_rows": int(len(reviewed)),
        "eligible_kg": int(reviewed["eligible_kg"].sum()),
        "eligible_with_min_peers": int(
            (reviewed["eligible_kg"] & reviewed["peer_count"].ge(min_peers).fillna(False)).sum()
        ),
        "flagged_total": int(reviewed["needs_review"].sum()),
        "price_one_large_units": int(
            reviewed["review_flag"].eq("price_one_large_units").fillna(False).sum()
        ),
        "extreme_high_rate": int(
            reviewed["review_flag"].eq("extreme_high_rate").fillna(False).sum()
        ),
        "multi_unit_kg_unflagged": int(
            (
                reviewed["eligible_kg"]
                & reviewed["number_of_units"].gt(1)
                & reviewed["price"].gt(1)
                & ~reviewed["needs_review"]
            ).sum()
        ),
        "missing_basis_priced_unflagged": int(
            (
                reviewed["cka"].eq(1)
                & reviewed["price"].gt(0)
                & reviewed["number_of_units"].isna()
                & ~reviewed["needs_review"]
            ).sum()
        ),
    }
    result = reviewed.loc[reviewed["needs_review"]].reset_index(drop=True) if flagged_only else reviewed
    result.attrs["summary"] = summary
    return result


def flag_food_unit_conflicts(
    df: pd.DataFrame,
    *,
    item_col: str = "hh_g02",
    consumed_qty_col: str = "hh_g03a",
    consumed_unit_col: str = "hh_g03b_label",
    bought_qty_col: str = "hh_g04a",
    bought_unit_col: str = "hh_g04b_label",
    expenditure_col: str = "hh_g05",
    kg_code: int = 1,
    gram_code: int = 18,
    scale_factor: float = 1000.0,
    low_ratio: float = 0.01,
    high_ratio: float = 100.0,
    min_ref_lines: int = 10,
) -> pd.DataFrame:
    """Attach #2635 equal-amount unit-conflict flags to Module G1 food lines.

    Examines rows with equal positive numeric consumed and purchased quantities
    (``hh_g03a == hh_g04a > 0``), positive expenditure (``hh_g05 > 0``), and
    both unit codes in ``{kg_code, gram_code}``. Legitimate rows where
    ``quantity_consumed != quantity_purchased`` (e.g., consuming 50 g from a
    1 kg purchase) are never flagged. Submitted units and payments are never
    modified.

    Item reference rates (currency per large unit) are computed as the median
    over *agreeing* examined lines (same unit recorded for consumed and bought)
    for the same item code.

    Flag values in ``unit_conflict_flag``:

    * ``'gram_consumed_kg_bought_low_rate'`` (or
      ``'small_consumed_large_bought_low_rate'`` for non-mass pairs):
      equal-amount small-consumed / large-bought mismatch whose implied
      purchase rate is ``< low_ratio`` of the item reference median.
    * ``'kg_consumed_gram_bought_high_rate'`` (or
      ``'large_consumed_small_bought_high_rate'`` for non-mass pairs):
      equal-amount large-consumed / small-bought mismatch whose implied
      purchase rate is ``> high_ratio`` of the item reference median.
    * ``'equal_amount_unit_mismatch_uncorroborated'``:
      equal-amount unit mismatch whose purchase rate does not cross the
      outlier threshold (or lacks ``min_ref_lines`` agreeing peers), reflecting
      that equal numeric amounts alone cannot establish which unit field is
      incorrect.
    """
    required = {
        item_col,
        consumed_qty_col,
        consumed_unit_col,
        bought_qty_col,
        bought_unit_col,
        expenditure_col,
    }
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"flag_food_unit_conflicts: missing required columns {sorted(missing)}")

    out = df.copy()
    item = pd.to_numeric(out[item_col], errors="coerce")
    q_cons = pd.to_numeric(out[consumed_qty_col], errors="coerce").astype(float)
    q_buy = pd.to_numeric(out[bought_qty_col], errors="coerce").astype(float)
    u_cons = pd.to_numeric(out[consumed_unit_col], errors="coerce")
    u_buy = pd.to_numeric(out[bought_unit_col], errors="coerce")
    exp = pd.to_numeric(out[expenditure_col], errors="coerce").astype(float)

    pair = [kg_code, gram_code]
    examined = (
        item.notna()
        & q_cons.gt(0)
        & np.isfinite(q_cons)
        & q_buy.gt(0)
        & np.isfinite(q_buy)
        & q_cons.eq(q_buy)
        & exp.gt(0)
        & np.isfinite(exp)
        & u_cons.isin(pair)
        & u_buy.isin(pair)
    )
    agree = examined & u_cons.eq(u_buy)
    mismatch = examined & u_cons.ne(u_buy)

    bought_large = np.where(
        u_buy.eq(kg_code),
        q_buy,
        np.where(u_buy.eq(gram_code), q_buy / scale_factor, np.nan),
    )
    purchase_rate = pd.Series(np.nan, index=out.index, dtype=float)
    purchase_rate.loc[examined] = exp.loc[examined] / bought_large[examined.to_numpy()]

    ref_median = pd.Series(np.nan, index=out.index, dtype=float)
    ref_count = pd.Series(0, index=out.index, dtype="Int64")
    if agree.any():
        stats = (
            pd.DataFrame({"_item": item.loc[agree], "_rate": purchase_rate.loc[agree]})
            .groupby("_item", sort=False)["_rate"]
            .agg(["count", "median"])
        )
        ref_median = item.map(stats["median"]).astype(float)
        ref_count = pd.array(item.map(stats["count"]).fillna(0).astype(np.int64), dtype="Int64")
        ref_count = pd.Series(ref_count, index=out.index, dtype="Int64")

    has_ref = examined & ref_count.ge(min_ref_lines).fillna(False) & ref_median.gt(0).fillna(False)
    rate_ratio = pd.Series(np.nan, index=out.index, dtype=float)
    rate_ratio.loc[has_ref] = purchase_rate.loc[has_ref] / ref_median.loc[has_ref]

    alt_large = np.where(
        u_cons.eq(kg_code),
        q_buy,
        np.where(u_cons.eq(gram_code), q_buy / scale_factor, np.nan),
    )
    alt_rate = pd.Series(np.nan, index=out.index, dtype=float)
    alt_rate.loc[mismatch] = exp.loc[mismatch] / alt_large[mismatch.to_numpy()]
    alt_ratio = pd.Series(np.nan, index=out.index, dtype=float)
    alt_has_ref = mismatch & has_ref
    alt_ratio.loc[alt_has_ref] = alt_rate.loc[alt_has_ref] / ref_median.loc[alt_has_ref]

    is_mass_pair = (kg_code == 1 and gram_code == 18)
    low_label = "gram_consumed_kg_bought_low_rate" if is_mass_pair else "small_consumed_large_bought_low_rate"
    high_label = "kg_consumed_gram_bought_high_rate" if is_mass_pair else "large_consumed_small_bought_high_rate"

    low_conflict = (
        mismatch
        & has_ref
        & u_cons.eq(gram_code)
        & u_buy.eq(kg_code)
        & rate_ratio.lt(low_ratio).fillna(False)
    )
    high_conflict = (
        mismatch
        & has_ref
        & u_cons.eq(kg_code)
        & u_buy.eq(gram_code)
        & rate_ratio.gt(high_ratio).fillna(False)
    )
    uncorroborated = mismatch & ~(low_conflict | high_conflict)

    flag = pd.Series(pd.NA, index=out.index, dtype="string")
    flag.loc[low_conflict] = low_label
    flag.loc[high_conflict] = high_label
    flag.loc[uncorroborated] = "equal_amount_unit_mismatch_uncorroborated"

    out["examined"] = examined.to_numpy(dtype=bool)
    out["purchase_rate"] = purchase_rate
    out["item_ref_median"] = ref_median
    out["item_ref_count"] = ref_count
    out["rate_ratio"] = rate_ratio
    out["alt_rate_if_consumed_unit"] = alt_rate
    out["alt_ratio_if_consumed_unit"] = alt_ratio
    out["unit_conflict_flag"] = flag
    out["unit_conflict"] = mismatch.to_numpy(dtype=bool)
    out["purchase_rate_conflict"] = (low_conflict | high_conflict).to_numpy(dtype=bool)
    return out


def review_food_unit_conflicts_2019(
    *,
    kg_code: int = 1,
    gram_code: int = 18,
    scale_factor: float = 1000.0,
    flagged_only: bool = True,
    low_ratio: float = 0.01,
    high_ratio: float = 100.0,
    min_ref_lines: int = 10,
) -> pd.DataFrame:
    """Read Malawi 2019-20 Module G1 files and apply #2635 unit-conflict flags.

    Reads ``Cross_Sectional/HH_MOD_G1.dta`` and ``Panel/hh_mod_g1_19.dta``
    with numeric value codes (``convert_categoricals=False, missing_codes=False``)
    and mirrors the ``cs-19-`` cross-section / bare panel household namespace.
    """
    data = countries_root() / "Malawi" / WAVE / "Data"
    pieces = []
    for half, rel, id_col, prefix in _G1_SOURCES:
        raw = get_dataframe(
            data / rel,
            columns=[id_col, *_G1_COLUMNS],
            convert_categoricals=False,
            missing_codes=False,
        ).reset_index(drop=True)
        raw["i"] = (prefix + raw[id_col].apply(format_id)).astype("string")
        raw = raw.drop(columns=[id_col])
        raw["t"] = WAVE
        raw["half"] = half
        raw["source_file"] = rel
        pieces.append(raw)

    combined = pd.concat(pieces, ignore_index=True)
    reviewed = flag_food_unit_conflicts(
        combined,
        kg_code=kg_code,
        gram_code=gram_code,
        scale_factor=scale_factor,
        low_ratio=low_ratio,
        high_ratio=high_ratio,
        min_ref_lines=min_ref_lines,
    )

    by_half = {}
    for half, grp in reviewed.groupby("half", sort=False):
        u_cons = pd.to_numeric(grp["hh_g03b_label"], errors="coerce")
        u_buy = pd.to_numeric(grp["hh_g04b_label"], errors="coerce")
        ex = grp["examined"]
        by_half[half] = {
            "examined": int(ex.sum()),
            "small_consumed_large_bought": int((ex & u_cons.eq(gram_code) & u_buy.eq(kg_code)).sum()),
            "large_consumed_small_bought": int((ex & u_cons.eq(kg_code) & u_buy.eq(gram_code)).sum()),
            "purchase_rate_conflicts": int(grp["purchase_rate_conflict"].sum()),
        }

    result = reviewed.loc[reviewed["unit_conflict"]].reset_index(drop=True) if flagged_only else reviewed
    result.attrs["summary"] = {
        "unit_pair": (kg_code, gram_code),
        "by_half": by_half,
        "total_examined": int(reviewed["examined"].sum()),
        "total_unit_conflicts": int(reviewed["unit_conflict"].sum()),
        "total_purchase_rate_conflicts": int(reviewed["purchase_rate_conflict"].sum()),
    }
    return result
