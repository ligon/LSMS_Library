"""Opt-in read-only audit for EthiopiaRHS 1995 ``g``-coded Sugar purchase (GH #1884).

Audits the single ``EthiopiaRHS`` ``1995`` (Round 3, ``food3.dta``) food
purchase carrying numeric unit code ``92`` (mapped to ``g`` via the shared
``EthiopiaRHS/_/categorical_mapping.org::harmonize_unit`` table, which follows
``1997/Data/food4.dta``'s 90-entry dictionary where ``92 = 'Gram'``).

On that row (``q36_1b = 75`` Sugar, ``q36_2a = 0.25``, ``q36_2b = 92``,
``q36_2c = 1.50`` ETB):

* ``food3.dta``'s own Stata value labels define only codes ``1..31`` (ending at
  ``30 = 'Birr'``, ``31 = 'Other'``), so code ``92`` is unlabelled in the
  source file.
* ``1995/Documentation/ERHS_hhquestionnaire_1995.pdf`` prints unit codes
  ``1..30``, ``40..64``, and ``95 = OTHER`` (plus ``65`` in Livestock Section 5)
  and never lists code ``92`` or ``Gram``.
* Held SPSS syntax files (``Codeunit1unit1234.SPS``, ``Codeunit1.SPS``,
  ``Codepridc1item1234.SPS``) do not redefine unit code ``92``; ``food3.dta``'s
  other high codes (``40..98``) follow the unified ``1997`` dictionary.
* Economically, ``1.50 / 0.25 = 6.00`` ETB per native unit matches the ``1995``
  kilogram Sugar median (``6.00 ETB/kg``) and the exact ``(0.25 kg, 1.50 ETB)``
  purchase recorded 17 times in ``1995``, whereas decoding ``92 -> g`` yields
  ``0.00025 kg`` and ``6,000.0 ETB/kg`` — triggering Site Q's high-tail price
  warning, Site Q's low-tail near-zero quantity screen, and
  ``StatedVsInferredKgWarning``.

Because no held ``1995`` unit authority contradicts ``92 = 'Gram'`` or proves
a kilogram entry, this module is strictly read-only and never alters served
quantities, units, prices, or warnings.  No household identifiers are emitted
by default.
"""
from __future__ import annotations

import warnings
from typing import Mapping

import numpy as np
import pandas as pd

from lsms_library import local_tools, quantity_audit as qa, transformations as T
from lsms_library.paths import countries_root

WAVE: str = "1995"
GRAM_UNIT_CODE: int = 92
KG_UNIT_CODE: int = 1
SUGAR_ITEM_CODE_1995: int = 75
GRAM_TO_KG: float = 0.001
DEFAULT_KG_RATIO_BAND: tuple[float, float] = (0.5, 2.0)
DEFAULT_EXTREME_PRICE_RATIO: float = float(qa.QUANTITY_OUTLIER_K)

_ROLE_SPECS: tuple[tuple[str, str, str, str | None], ...] = (
    ("purchased", "q36_2a", "q36_2b", "q36_2c"),
    ("produced", "q36_3a", "q36_3b", None),
    ("inkind", "q36_4a", "q36_4b", None),
)


def load_harmonize_unit_map() -> dict[int, str]:
    """Load EthiopiaRHS ``harmonize_unit`` (numeric code -> Preferred Label)."""
    org_path = countries_root() / "EthiopiaRHS" / "_" / "categorical_mapping.org"
    table = local_tools.df_from_orgfile(str(org_path), name="harmonize_unit")
    codes = pd.to_numeric(table["Code"], errors="coerce")
    return {
        int(c): str(lbl).strip()
        for c, lbl in zip(codes, table["Preferred Label"])
        if pd.notna(c)
    }


def _extract_measured_role_rows(
    raw_food: pd.DataFrame,
    *,
    item_col: str = "q36_1b",
    village_col: str = "q1c",
) -> pd.DataFrame:
    """Flatten q36 purchased/produced/inkind triplets for measured rows.

    Does not mutate ``raw_food`` and omits household identifiers.
    """
    required = {item_col, "q36_2a", "q36_2b", "q36_2c", "q36_3a", "q36_3b", "q36_4a", "q36_4b"}
    missing = required - set(raw_food.columns)
    if missing:
        raise ValueError(f"raw food frame missing required columns: {sorted(missing)}")

    frames = []
    has_village = village_col in raw_food.columns
    for role, qc, uc, ec in _ROLE_SPECS:
        qty = pd.to_numeric(raw_food[qc], errors="coerce")
        exp = (
            pd.to_numeric(raw_food[ec], errors="coerce")
            if ec is not None
            else pd.Series(np.nan, index=raw_food.index, dtype=float)
        )
        measured = (qty.fillna(0.0) > 0.0) | (exp.fillna(0.0) > 0.0)
        if not measured.any():
            continue
        sub = pd.DataFrame(
            {
                "raw_row_pos": np.flatnonzero(measured.to_numpy()),
                "role": role,
                "village": (
                    pd.to_numeric(raw_food.loc[measured, village_col], errors="coerce")
                    if has_village
                    else np.nan
                ),
                "item_code": pd.to_numeric(raw_food.loc[measured, item_col], errors="coerce"),
                "unit_code": pd.to_numeric(raw_food.loc[measured, uc], errors="coerce"),
                "quantity": qty.loc[measured].to_numpy(dtype=float),
                "expenditure": exp.loc[measured].to_numpy(dtype=float),
            }
        )
        frames.append(sub)

    if not frames:
        return pd.DataFrame(
            columns=[
                "raw_row_pos",
                "role",
                "village",
                "item_code",
                "unit_code",
                "quantity",
                "expenditure",
            ]
        )
    return pd.concat(frames, ignore_index=True)


def summarize_unit_codes(
    raw_food: pd.DataFrame,
    *,
    item_col: str = "q36_1b",
    village_col: str = "q1c",
    source_labels: Mapping[int, str] | None = None,
    harmonized_labels: Mapping[int, str] | None = None,
) -> pd.DataFrame:
    """Summarize all numeric unit codes across q36 purchased/produced/inkind roles.

    Returns one row per observed numeric unit code (plus a trailing ``<NA>``
    row when measured rows have missing unit codes), sorted by numeric code.
    """
    flat = _extract_measured_role_rows(raw_food, item_col=item_col, village_col=village_col)
    if flat.empty:
        return pd.DataFrame(
            columns=[
                "unit_code",
                "source_label",
                "harmonized_label",
                "n_total",
                "n_purchased",
                "n_produced",
                "n_inkind",
                "qty_min",
                "qty_median",
                "qty_max",
                "price_per_unit_median",
                "n_villages",
            ]
        )

    src_map = dict(source_labels) if source_labels is not None else {}
    harm_map = dict(harmonized_labels) if harmonized_labels is not None else {}

    rows = []
    for code, grp in flat.groupby("unit_code", dropna=False):
        code_int = int(code) if pd.notna(code) else pd.NA
        purch = grp[grp["role"] == "purchased"]
        valid_p = purch[(purch["quantity"] > 0.0) & (purch["expenditure"] > 0.0)]
        ppu = (valid_p["expenditure"] / valid_p["quantity"]).replace([np.inf, -np.inf], np.nan).dropna()
        pos_q = grp["quantity"].dropna()
        rows.append(
            {
                "unit_code": code_int,
                "source_label": src_map.get(int(code), "") if pd.notna(code) else "",
                "harmonized_label": harm_map.get(int(code), "") if pd.notna(code) else "",
                "n_total": int(len(grp)),
                "n_purchased": int((grp["role"] == "purchased").sum()),
                "n_produced": int((grp["role"] == "produced").sum()),
                "n_inkind": int((grp["role"] == "inkind").sum()),
                "qty_min": float(pos_q.min()) if len(pos_q) else np.nan,
                "qty_median": float(pos_q.median()) if len(pos_q) else np.nan,
                "qty_max": float(pos_q.max()) if len(pos_q) else np.nan,
                "price_per_unit_median": float(ppu.median()) if len(ppu) else np.nan,
                "n_villages": int(grp["village"].dropna().nunique()),
            }
        )

    out = pd.DataFrame(rows)
    out["unit_code"] = pd.array(out["unit_code"], dtype="Int64")
    return out.sort_values("unit_code", na_position="last").reset_index(drop=True)


def audit_gram_coded_purchases(
    raw_food: pd.DataFrame,
    *,
    unit_code: int = GRAM_UNIT_CODE,
    kg_unit_code: int = KG_UNIT_CODE,
    item_col: str = "q36_1b",
    village_col: str = "q1c",
    kg_ratio_band: tuple[float, float] = DEFAULT_KG_RATIO_BAND,
    extreme_price_ratio: float = DEFAULT_EXTREME_PRICE_RATIO,
) -> pd.DataFrame:
    """Audit every measured row carrying ``unit_code`` against same-item ``kg`` purchases.

    Read-only: never modifies ``raw_food`` and never rewrites quantities or
    units.  Household identifiers are not included in the returned frame.
    """
    low_band, high_band = kg_ratio_band
    if low_band <= 0.0 or high_band < low_band:
        raise ValueError("kg_ratio_band must satisfy 0 < low <= high")
    if extreme_price_ratio <= 0.0:
        raise ValueError("extreme_price_ratio must be positive")

    flat = _extract_measured_role_rows(raw_food, item_col=item_col, village_col=village_col)
    target = flat[flat["unit_code"] == unit_code].copy()
    columns = [
        "raw_row_pos",
        "role",
        "village",
        "item_code",
        "unit_code",
        "quantity",
        "expenditure",
        "price_per_unit",
        "implied_price_per_kg_if_gram",
        "item_kg_purchase_count",
        "item_kg_median_price",
        "item_kg_p90_price",
        "exact_qty_exp_kg_matches",
        "ratio_unit_price_to_kg_median",
        "ratio_gram_price_to_kg_median",
        "plausible_kg_in_gram_code",
        "resolution",
    ]
    if target.empty:
        return pd.DataFrame(columns=columns)

    kg_purch = flat[
        (flat["role"] == "purchased")
        & (flat["unit_code"] == kg_unit_code)
        & (flat["quantity"] > 0.0)
        & (flat["expenditure"] > 0.0)
    ].copy()
    if not kg_purch.empty:
        kg_purch["ppkg"] = kg_purch["expenditure"] / kg_purch["quantity"]

    records = []
    for row in target.itertuples(index=False):
        q = float(row.quantity) if pd.notna(row.quantity) else np.nan
        e = float(row.expenditure) if pd.notna(row.expenditure) else np.nan
        is_priced = (row.role == "purchased") and np.isfinite(q) and q > 0.0 and np.isfinite(e) and e > 0.0
        ppu = (e / q) if is_priced else np.nan
        ppkg_g = (e / (q * GRAM_TO_KG)) if is_priced else np.nan

        peers = kg_purch[kg_purch["item_code"] == row.item_code] if not kg_purch.empty else kg_purch
        n_peers = int(len(peers))
        med_kg = float(peers["ppkg"].median()) if n_peers else np.nan
        p90_kg = float(peers["ppkg"].quantile(0.9)) if n_peers else np.nan
        exact_matches = (
            int(
                (
                    np.isclose(peers["quantity"].to_numpy(dtype=float), q, rtol=0.0, atol=1e-9)
                    & np.isclose(peers["expenditure"].to_numpy(dtype=float), e, rtol=0.0, atol=1e-9)
                ).sum()
            )
            if (is_priced and n_peers)
            else 0
        )

        ratio_unit = (ppu / med_kg) if (is_priced and np.isfinite(med_kg) and med_kg > 0.0) else np.nan
        ratio_gram = (ppkg_g / med_kg) if (is_priced and np.isfinite(med_kg) and med_kg > 0.0) else np.nan
        plausible_kg_slip = bool(
            is_priced
            and np.isfinite(ratio_unit)
            and (low_band <= ratio_unit <= high_band)
            and np.isfinite(ratio_gram)
            and (ratio_gram >= extreme_price_ratio)
        )

        records.append(
            {
                "raw_row_pos": int(row.raw_row_pos),
                "role": str(row.role),
                "village": int(row.village) if pd.notna(row.village) else pd.NA,
                "item_code": int(row.item_code) if pd.notna(row.item_code) else pd.NA,
                "unit_code": int(row.unit_code),
                "quantity": q,
                "expenditure": e,
                "price_per_unit": ppu,
                "implied_price_per_kg_if_gram": ppkg_g,
                "item_kg_purchase_count": n_peers,
                "item_kg_median_price": med_kg,
                "item_kg_p90_price": p90_kg,
                "exact_qty_exp_kg_matches": exact_matches,
                "ratio_unit_price_to_kg_median": ratio_unit,
                "ratio_gram_price_to_kg_median": ratio_gram,
                "plausible_kg_in_gram_code": plausible_kg_slip,
                "resolution": "retain_warning_unresolved",
            }
        )

    out = pd.DataFrame(records, columns=columns)
    out["village"] = pd.array(out["village"], dtype="Int64")
    out["item_code"] = pd.array(out["item_code"], dtype="Int64")
    out["unit_code"] = pd.array(out["unit_code"], dtype="Int64")
    return out


def audit_served_gram_price_outliers(
    food_acquired: pd.DataFrame,
    *,
    wave: str = WAVE,
    country: str = "EthiopiaRHS",
) -> dict[str, object]:
    """Reproduce derived ``food_prices`` / ``food_quantities`` and Site Q verdicts on ``wave``.

    Read-only: takes a served ``food_acquired`` frame (does not mutate it),
    runs the library's own ``transformations`` and ``quantity_audit`` routines,
    and returns aggregate counts and scale diagnostics without household IDs.
    """
    fa = food_acquired.copy()
    if "country" not in fa.attrs:
        fa.attrs["country"] = country

    idx = fa.index.to_frame(index=False)
    if "t" not in idx.columns:
        raise ValueError("food_acquired index must include wave level 't'")
    wave_mask = idx["t"].astype(str).eq(str(wave)).to_numpy()
    fa_wave = fa.loc[wave_mask].copy()
    fa_wave.attrs = dict(fa.attrs)

    idx_w = fa_wave.index.to_frame(index=False)
    gram_mask = idx_w["u"].astype(str).str.strip().str.lower().eq("g").to_numpy()

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        kgf = T.food_kg_factors(fa_wave)
        fp_kg = T.food_prices_from_acquired(fa_wave, units="kgvalue")
        fp_unit = T.food_prices_from_acquired(fa_wave, units="unitvalue")
        fq_kg = T.food_quantities_from_acquired(fa_wave, units="kgs")

    stated_warnings = [
        str(w.message)
        for w in caught
        if issubclass(w.category, T.StatedVsInferredKgWarning)
    ]

    price_reports = qa.audit_quantities(fp_kg, "Price", country=country, table="food_prices")
    qty_low_reports = qa.audit_near_zero(fq_kg, "Quantity", country=country, table="food_quantities")

    fp_r = fp_kg.reset_index()
    fp_g = fp_r[fp_r["u"].astype(str).str.strip().str.lower().eq("g")]
    fp_u_r = fp_unit.reset_index()
    fp_u_g = fp_u_r[fp_u_r["u"].astype(str).str.strip().str.lower().eq("g")]
    fp_sug = fp_r[fp_r["j"].astype(str).eq("Sugar")]

    fq_r = fq_kg.reset_index()
    fq_sug = fq_r[fq_r["j"].astype(str).eq("Sugar")]

    kgf_r = kgf.reset_index()
    kgf_g = kgf_r[kgf_r["u"].astype(str).str.strip().str.lower().eq("g")]

    price_offenders = [
        {k: v for k, v in o.items() if k != "i"}
        for rep in price_reports
        if str(rep.get("wave")) == str(wave)
        for o in rep.get("offenders", [])
    ]
    qty_low_offenders = [
        {k: v for k, v in o.items() if k != "i"}
        for rep in qty_low_reports
        if str(rep.get("wave")) == str(wave)
        for o in rep.get("offenders", [])
    ]

    return {
        "wave": str(wave),
        "gram_rows_in_food_acquired": int(gram_mask.sum()),
        "gram_kg_factor_sources": sorted(set(kgf_g["KgFactorSource"].dropna().astype(str))),
        "gram_kg_per_unit_values": sorted(set(float(x) for x in kgf_g["kg_per_unit"].dropna())),
        "gram_max_price_per_kg": float(fp_g["Price"].max()) if len(fp_g) else np.nan,
        "gram_unit_prices": sorted(float(x) for x in fp_u_g["Price"].dropna()),
        "sugar_kgvalue_count": int(len(fp_sug)),
        "sugar_kgvalue_median": float(fp_sug["Price"].median()) if len(fp_sug) else np.nan,
        "sugar_kgvalue_p90": float(fp_sug["Price"].quantile(0.9)) if len(fp_sug) else np.nan,
        "sugar_kgvalue_max": float(fp_sug["Price"].max()) if len(fp_sug) else np.nan,
        "sugar_min_quantity_kg": float(fq_sug["Quantity"].min()) if len(fq_sug) else np.nan,
        "site_q_price_high_count": len(price_offenders),
        "site_q_price_high_offenders": price_offenders,
        "site_q_quantity_low_count": len(qty_low_offenders),
        "site_q_quantity_low_offenders": qty_low_offenders,
        "stated_vs_inferred_warning_fired": bool(stated_warnings),
    }


def audit_1995_food3_from_source() -> dict[str, object]:
    """Read ``EthiopiaRHS/1995/Data/food3.dta`` via sanctioned IO and run full GH #1884 audit."""
    food3_path = countries_root() / "EthiopiaRHS" / WAVE / "Data" / "food3.dta"
    raw = local_tools.get_dataframe(str(food3_path), convert_categoricals=False)
    cat = local_tools.get_dataframe(str(food3_path), convert_categoricals=True)
    harm_u = load_harmonize_unit_map()

    # Infer Stata value labels present in food3.dta without unsanctioned readers:
    # a code has a Stata value label iff its categorical representation is non-numeric.
    source_labels: dict[int, str] = {}
    for _, _, uc, _ in _ROLE_SPECS:
        codes = pd.to_numeric(raw[uc], errors="coerce")
        labels = cat[uc].astype("string")
        valid = codes.notna() & labels.notna()
        for c, lbl in zip(codes[valid], labels[valid]):
            c_int = int(c)
            if c_int in source_labels:
                continue
            s = str(lbl).strip()
            try:
                float(s)
            except ValueError:
                source_labels[c_int] = s

    dist = summarize_unit_codes(
        raw,
        source_labels=source_labels,
        harmonized_labels=harm_u,
    )
    gram_audit = audit_gram_coded_purchases(raw)
    code_92_labelled = GRAM_UNIT_CODE in source_labels

    sugar_kg = raw[
        (raw["q36_1b"] == SUGAR_ITEM_CODE_1995)
        & (raw["q36_2b"] == KG_UNIT_CODE)
        & (raw["q36_2a"] > 0)
        & (raw["q36_2c"] > 0)
    ]
    sugar_ppkg = sugar_kg["q36_2c"] / sugar_kg["q36_2a"]

    return {
        "wave": WAVE,
        "raw_rows": int(len(raw)),
        "source_labelled_unit_codes_max": max(source_labels) if source_labels else None,
        "source_labelled_unit_codes_count": len(source_labels),
        "code_92_labelled_in_food3": code_92_labelled,
        "harmonize_unit_code_92": harm_u.get(GRAM_UNIT_CODE, ""),
        "unit_distribution": dist,
        "gram_rows": gram_audit,
        "sugar_kg_benchmark": {
            "n_raw_purchases": int(len(sugar_kg)),
            "median_etb_per_kg": float(sugar_ppkg.median()) if len(sugar_ppkg) else np.nan,
            "p90_etb_per_kg": float(sugar_ppkg.quantile(0.9)) if len(sugar_ppkg) else np.nan,
            "n_qty_025": int(np.isclose(sugar_kg["q36_2a"], 0.25).sum()),
            "n_qty_025_exp_150": int(
                (np.isclose(sugar_kg["q36_2a"], 0.25) & np.isclose(sugar_kg["q36_2c"], 1.50)).sum()
            ),
        },
    }
