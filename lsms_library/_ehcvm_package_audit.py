"""Pre-conversion audit of EHCVM NSU stated-mass vs national unit-weight cells (GH #2086).

``lsms_library.ehcvm._report_overruled_labels`` compares ``nsu_kg_per_unit``
against ``ehcvm._stated_kg(u)`` only on **consumption** rows where
``nsu-national-unit-weight`` fires.  Section 7B latest-purchase fields
(``s07bq07a/b/c``, ``s07bq08``) can name a ``(product, unit, size)`` cell whose
national NSU median weight disagrees with the package mass stated by the unit
dictionary even when:

- zero consumption rows use that ``(product, unit, size)`` cell; and
- the package-wide ``(unit, size)`` median across all products agrees closely
  with the stated package mass (so a package-wide screen misses the cell).

This module is a read-only diagnostic.  No build path imports it (zero
``Country._table_cache_hash`` or ``Wave._input_hash`` movement), and it mutates
no served ``food_acquired`` quantity, kilogram conversion, or missing bill.
"""
from __future__ import annotations

from collections.abc import Mapping
from numbers import Real

import numpy as np
import pandas as pd

from . import ehcvm
from .ehcvm import (
    NSU_TABLE_WAVE,
    NSU_TABLES,
    STATED_LABEL_TOLERANCE,
    _EXACT_METRIC_LABELS,
    _nsu_codes_carried,
    _nsu_walk,
    _stated_kg,
    nsu_codes_translated,
    nsu_unit_weights,
    served_unit_labels,
    unit_match,
)
from .food_audit import (
    KG_UNIT_CODE,
    LITRE_UNIT_CODE,
    _section_7b_files,
    section_7b_unit_labels,
)
from .local_tools import get_categorical_mapping, get_dataframe
from .paths import countries_root

__all__ = [
    "audit_nsu_stated_package_weights",
    "audit_country_purchase_package_weights",
]


def _normalize_label_map(labels: Mapping | None) -> dict[int, str]:
    """Normalize a ``{code: label}`` dictionary to integer keys and stripped strings."""
    if not labels:
        return {}
    out: dict[int, str] = {}
    for code, text in labels.items():
        if pd.isna(code) or not isinstance(text, str):
            continue
        cleaned = text.strip()
        if cleaned:
            out[int(float(code))] = cleaned
    return out


def _nsu_positive_latest_rows(
    table: pd.DataFrame,
    *,
    product: str,
    unit: str,
    size: str,
    weight: str,
    year: str | None = None,
) -> pd.DataFrame:
    """Filter NSU rows identically to :func:`lsms_library.ehcvm.nsu_unit_weights`."""
    cols = [product, unit, size, weight] + ([year] if year is not None else [])
    tab = table[cols].copy()
    w = pd.to_numeric(tab[weight], errors="coerce")
    keep = (w > 0) & tab[[product, unit, size]].notna().all(axis=1)
    if year is not None:
        yr = pd.to_numeric(tab[year], errors="coerce")
        keep = keep & yr.notna()
        tab = tab[keep].assign(**{weight: w[keep].astype(float), year: yr[keep].astype("int64")})
    else:
        tab = tab[keep].assign(**{weight: w[keep].astype(float)})
    for col in (product, unit, size):
        tab[col] = tab[col].astype(float).astype("int64")
    keys = [product, unit, size]
    if year is not None and len(tab):
        latest = tab.groupby(keys)[year].transform("max")
        tab = tab[tab[year] == latest]
    return tab


def _validate_tolerances(
    factor_tolerance: float,
    rel_tolerance: float | None,
    per_kg: float,
) -> None:
    if (
        isinstance(factor_tolerance, bool)
        or not isinstance(factor_tolerance, Real)
        or not np.isfinite(factor_tolerance)
        or factor_tolerance <= 1.0
    ):
        raise ValueError("factor_tolerance must be finite and greater than 1.0")
    if rel_tolerance is not None and (
        isinstance(rel_tolerance, bool)
        or not isinstance(rel_tolerance, Real)
        or not np.isfinite(rel_tolerance)
        or rel_tolerance <= 0.0
    ):
        raise ValueError("rel_tolerance must be None or finite and positive")
    if (
        isinstance(per_kg, bool)
        or not isinstance(per_kg, Real)
        or not np.isfinite(per_kg)
        or per_kg <= 0.0
    ):
        raise ValueError("per_kg must be finite and positive")


def audit_nsu_stated_package_weights(
    table: pd.DataFrame,
    *,
    product: str,
    unit: str,
    size: str,
    weight: str,
    year: str | None = None,
    per_kg: float = 1000.0,
    nsu_unit_labels: Mapping[int, str] | None = None,
    purchase_unit_labels: Mapping[int, str] | None = None,
    product_labels: Mapping[int, str] | None = None,
    size_labels: Mapping[int, str] | None = None,
    factor_tolerance: float = STATED_LABEL_TOLERANCE,
    rel_tolerance: float | None = None,
    only_stated: bool = True,
) -> pd.DataFrame:
    """Compare per-``(product, unit, size)`` national NSU weights against stated package masses.

    Reuses :func:`lsms_library.ehcvm.nsu_unit_weights` for per-cell national
    medians and :func:`lsms_library.ehcvm._stated_kg` to parse stated package
    masses from **both** ``nsu_unit_labels`` (the NSU table's own unit
    dictionary) and ``purchase_unit_labels`` (Section 7B's ``s07bq07b`` unit
    dictionary).  Also computes the package-wide ``(unit, size)`` median across
    all product cells (``package_median_kg``) so callers can see when a
    package-wide check agrees with the stated mass while an individual product
    cell disagrees.

    Parameters
    ----------
    table
        NSU unit-weight table read in numeric codes (``convert_categoricals=False``).
    product, unit, size, weight, year, per_kg
        Column names and divisor matching :data:`lsms_library.ehcvm.NSU_TABLES`.
    nsu_unit_labels, purchase_unit_labels
        Optional ``{unit_code: label}`` dictionaries from the NSU table and
        Section 7B last-purchase field (``s07bq07b``).
    product_labels, size_labels
        Optional ``{code: label}`` dictionaries for readable reporting.
    factor_tolerance
        Multiplicative discrepancy threshold (default ``STATED_LABEL_TOLERANCE = 2.0``).
        Flags ``nsu_kg / stated_kg > factor_tolerance`` or
        ``nsu_kg / stated_kg < 1 / factor_tolerance``.
    rel_tolerance
        Optional relative-difference sensitivity threshold (e.g. ``0.20`` for
        ``|nsu_kg - stated_kg| / stated_kg > 0.20``).  When ``None``,
        ``exceeds_rel_tolerance`` is ``<NA>``.
    only_stated
        If True (default), retain only cells where at least one dictionary
        states a positive package mass/volume.

    Returns
    -------
    pandas.DataFrame
        Tidy DataFrame indexed by ``(product, unit, size)`` (int64), sorted by
        index, retaining all survey evidence without mutating any values.
    """
    _validate_tolerances(factor_tolerance, rel_tolerance, per_kg)

    weights = nsu_unit_weights(
        table,
        product=product,
        unit=unit,
        size=size,
        weight=weight,
        year=year,
        per_kg=per_kg,
    )
    tab = _nsu_positive_latest_rows(
        table,
        product=product,
        unit=unit,
        size=size,
        weight=weight,
        year=year,
    )

    columns = [
        "product_label",
        "size_label",
        "nsu_unit_label",
        "purchase_unit_label",
        "nsu_kg",
        "nsu_rows",
        "nsu_year",
        "package_median_kg",
        "package_product_cells",
        "nsu_stated_kg",
        "purchase_stated_kg",
        "stated_kg",
        "dictionary_status",
        "dictionary_disagreement",
        "nsu_ratio",
        "purchase_ratio",
        "ratio",
        "rel_diff",
        "package_ratio",
        "package_rel_diff",
        "direction",
        "exceeds_factor_tolerance",
        "package_exceeds_factor_tolerance",
        "exceeds_rel_tolerance",
    ]
    if weights.empty:
        empty_idx = pd.MultiIndex.from_arrays(
            [pd.Index([], dtype="int64"), pd.Index([], dtype="int64"), pd.Index([], dtype="int64")],
            names=["product", "unit", "size"],
        )
        return pd.DataFrame(columns=columns, index=empty_idx)

    grouped = tab.groupby([product, unit, size])
    row_counts = grouped[weight].size()
    row_counts.index.names = ["product", "unit", "size"]
    row_counts = row_counts.reindex(weights.index).astype("int64")

    if year is not None:
        cell_years = grouped[year].max()
        cell_years.index.names = ["product", "unit", "size"]
        cell_years = cell_years.reindex(weights.index).astype("Int64")
    else:
        cell_years = pd.Series(pd.NA, index=weights.index, dtype="Int64")

    # Package-wide (unit, size) median across product cells
    pkg_stats = weights.groupby(level=["unit", "size"]).agg(
        package_median_kg="median",
        package_product_cells="size",
    )
    uz_index = weights.index.droplevel("product")
    pkg_median = pkg_stats["package_median_kg"].reindex(uz_index).to_numpy(dtype=float)
    pkg_cells = pkg_stats["package_product_cells"].reindex(uz_index).to_numpy(dtype="int64")

    u_nsu_map = _normalize_label_map(nsu_unit_labels)
    u_lp_map = _normalize_label_map(purchase_unit_labels)
    p_map = _normalize_label_map(product_labels)
    z_map = _normalize_label_map(size_labels)

    p_codes = weights.index.get_level_values("product").to_numpy()
    u_codes = weights.index.get_level_values("unit").to_numpy()
    z_codes = weights.index.get_level_values("size").to_numpy()

    nsu_u_lab = pd.array([u_nsu_map.get(int(u), pd.NA) for u in u_codes], dtype="string")
    lp_u_lab = pd.array([u_lp_map.get(int(u), pd.NA) for u in u_codes], dtype="string")
    p_lab = pd.array([p_map.get(int(p), pd.NA) for p in p_codes], dtype="string")
    z_lab = pd.array([z_map.get(int(z), pd.NA) for z in z_codes], dtype="string")

    nsu_stated = np.array(
        [_stated_kg(u_nsu_map.get(int(u))) for u in u_codes], dtype=float
    )
    lp_stated = np.array(
        [_stated_kg(u_lp_map.get(int(u))) for u in u_codes], dtype=float
    )
    has_nsu = np.isfinite(nsu_stated) & (nsu_stated > 0)
    has_lp = np.isfinite(lp_stated) & (lp_stated > 0)
    both = has_nsu & has_lp
    agree = both & np.isclose(nsu_stated, lp_stated, rtol=1e-9, atol=0.0)
    disagree = both & ~agree

    dict_status = np.select(
        [agree, disagree, has_nsu & ~has_lp, ~has_nsu & has_lp],
        ["both_agree", "both_disagree", "nsu_only", "purchase_only"],
        default="neither",
    )

    stated = np.where(has_nsu, nsu_stated, np.where(has_lp, lp_stated, np.nan))
    nsu_kg = weights.to_numpy(dtype=float)

    with np.errstate(divide="ignore", invalid="ignore"):
        nsu_ratio = np.where(has_nsu, nsu_kg / nsu_stated, np.nan)
        lp_ratio = np.where(has_lp, nsu_kg / lp_stated, np.nan)
        ratio = np.where(np.isfinite(stated) & (stated > 0), nsu_kg / stated, np.nan)
        rel_diff = np.where(
            np.isfinite(stated) & (stated > 0),
            np.abs(nsu_kg - stated) / stated,
            np.nan,
        )
        nsu_rel = np.where(has_nsu, np.abs(nsu_kg - nsu_stated) / nsu_stated, np.nan)
        lp_rel = np.where(has_lp, np.abs(nsu_kg - lp_stated) / lp_stated, np.nan)
        pkg_ratio = np.where(
            np.isfinite(stated) & (stated > 0), pkg_median / stated, np.nan
        )
        pkg_rel_diff = np.where(
            np.isfinite(stated) & (stated > 0),
            np.abs(pkg_median - stated) / stated,
            np.nan,
        )

    has_stated = np.isfinite(stated) & (stated > 0)
    inv_tol = 1.0 / float(factor_tolerance)

    def _over_factor(r: np.ndarray) -> np.ndarray:
        return np.isfinite(r) & ((r > factor_tolerance) | (r < inv_tol))

    exceeds_factor = _over_factor(ratio) | (
        disagree & (_over_factor(nsu_ratio) | _over_factor(lp_ratio))
    )
    pkg_exceeds_factor = _over_factor(pkg_ratio)

    if rel_tolerance is not None:
        exceeds_rel_mask = (np.isfinite(rel_diff) & (rel_diff > rel_tolerance)) | (
            disagree
            & (
                (np.isfinite(nsu_rel) & (nsu_rel > rel_tolerance))
                | (np.isfinite(lp_rel) & (lp_rel > rel_tolerance))
            )
        )
        exceeds_rel = pd.arrays.BooleanArray(exceeds_rel_mask, ~has_stated)
    else:
        exceeds_rel = pd.array([pd.NA] * len(weights), dtype="boolean")

    eq_stated = has_stated & np.isclose(nsu_kg, stated, rtol=1e-9, atol=0.0)
    direction = pd.array(
        np.select(
            [~has_stated, eq_stated, nsu_kg > stated, nsu_kg < stated],
            [None, "equal", "over", "under"],
            default=None,
        ),
        dtype="string",
    )

    out = pd.DataFrame(
        {
            "product_label": p_lab,
            "size_label": z_lab,
            "nsu_unit_label": nsu_u_lab,
            "purchase_unit_label": lp_u_lab,
            "nsu_kg": nsu_kg,
            "nsu_rows": row_counts.to_numpy(dtype="int64"),
            "nsu_year": cell_years.to_numpy(),
            "package_median_kg": pkg_median,
            "package_product_cells": pkg_cells,
            "nsu_stated_kg": nsu_stated,
            "purchase_stated_kg": lp_stated,
            "stated_kg": stated,
            "dictionary_status": pd.array(dict_status, dtype="string"),
            "dictionary_disagreement": pd.array(disagree, dtype="boolean"),
            "nsu_ratio": nsu_ratio,
            "purchase_ratio": lp_ratio,
            "ratio": ratio,
            "rel_diff": rel_diff,
            "package_ratio": pkg_ratio,
            "package_rel_diff": pkg_rel_diff,
            "direction": direction,
            "exceeds_factor_tolerance": pd.arrays.BooleanArray(exceeds_factor, ~has_stated),
            "package_exceeds_factor_tolerance": pd.arrays.BooleanArray(
                pkg_exceeds_factor, ~has_stated
            ),
            "exceeds_rel_tolerance": exceeds_rel,
        },
        index=weights.index,
    )
    out["nsu_year"] = out["nsu_year"].astype("Int64")
    if only_stated:
        out = out.loc[has_stated].copy()
    return out.sort_index()


def _off_quarter_grid(values: np.ndarray) -> np.ndarray:
    """True where ``values`` is positive and off the 0.25 grid (Niger GH #1708)."""
    x = np.asarray(values, dtype=float)
    with np.errstate(invalid="ignore"):
        return np.isfinite(x) & (x > 0) & (np.abs(4.0 * x - np.round(4.0 * x)) >= 1e-6)


def _exact_metric_codes(country: str, unit_labels: Mapping[int, str]) -> set[int]:
    """Unit codes served as exact metric (Kg, Litre, etc.), plus codes 100 and 101."""
    codes = sorted(unit_labels)
    if not codes:
        return {KG_UNIT_CODE, LITRE_UNIT_CODE}
    served = served_unit_labels(country, [unit_labels[c] for c in codes])
    found = {
        c
        for c, label in zip(codes, served)
        if isinstance(label, str) and label.strip().lower() in _EXACT_METRIC_LABELS
    }
    return found | {KG_UNIT_CODE, LITRE_UNIT_CODE}


def _rekey_older_unit_size(
    unit_codes: pd.Series,
    size_codes: pd.Series,
    country: str,
    wave: str,
) -> tuple[pd.Series, pd.Series]:
    """Map an older wave's ``(unit, size)`` codes onto NSU table codes where needed."""
    spec = NSU_TABLES[country]
    if wave == NSU_TABLE_WAVE or spec.get("unit_codes", "code") != "label":
        return unit_codes, size_codes

    units_carried, sizes_carried, moved = _nsu_codes_carried(country, wave)
    u_arr = pd.to_numeric(unit_codes, errors="coerce").to_numpy(dtype=float)
    z_arr = pd.to_numeric(size_codes, errors="coerce").to_numpy(dtype=float)
    out_u = np.full(len(u_arr), np.nan, dtype=float)
    out_z = np.full(len(z_arr), np.nan, dtype=float)

    carried = np.isin(u_arr, list(units_carried)) & np.isin(z_arr, list(sizes_carried))
    out_u[carried] = u_arr[carried]
    out_z[carried] = z_arr[carried]

    for old_u, new_u in (moved.get("units") or {}).items():
        hit = (u_arr == old_u) & np.isin(z_arr, list(sizes_carried))
        out_u[hit] = float(new_u)
        out_z[hit] = z_arr[hit]
    for (old_u, old_z), (new_u, new_z) in (moved.get("pairs") or {}).items():
        hit = (u_arr == old_u) & (z_arr == old_z)
        out_u[hit] = float(new_u)
        out_z[hit] = float(new_z)

    return pd.Series(out_u, index=unit_codes.index), pd.Series(out_z, index=size_codes.index)


def _component_exposure(
    country: str,
    wave: str,
    path,
    *,
    table_weights_index: pd.MultiIndex,
    product_map: Mapping[int, int] | None,
) -> tuple[pd.DataFrame, dict[int, str]]:
    """Count Section 7B latest-purchase and consumption exposure per NSU cell for one file.

    Reads ``path`` via ``get_dataframe(..., convert_categoricals=False)`` with
    default curated missing-code decoding (respecting Burkina Faso ``#2054``
    panel ``s07bq08 == 9999``).  Also respects Mali ``#1707`` (missing ``vague``
    rice-ration rows) and, for two-lot convertibility in Niger 2018-19,
    excludes ``#1708`` off-quarter-grid computed last-purchase quantities.
    """
    raw = get_dataframe(path, convert_categoricals=False)
    labels = section_7b_unit_labels(country, wave, path)
    cats = get_categorical_mapping(str(path))
    lp_dict = _normalize_label_map(cats.get("s07bq07b"))
    c_dict = _normalize_label_map(cats.get("s07bq03b"))

    # Mali 2018-19 GH #1707 exclusion: rice-ration block has missing vague
    if country == "Mali" and wave == "2018-19" and "vague" in raw.columns:
        active = pd.to_numeric(raw["vague"], errors="coerce").notna().to_numpy(dtype=bool)
    else:
        active = np.ones(len(raw), dtype=bool)

    q3a = pd.to_numeric(raw["s07bq03a"], errors="coerce").to_numpy(dtype=float)
    q4 = pd.to_numeric(raw["s07bq04"], errors="coerce").fillna(0.0).to_numpy(dtype=float)
    q5 = pd.to_numeric(raw["s07bq05"], errors="coerce").fillna(0.0).to_numpy(dtype=float)
    remainder = np.clip(np.nan_to_num(q3a, nan=0.0) - q4 - q5, 0.0, None)

    q7a = pd.to_numeric(raw["s07bq07a"], errors="coerce").to_numpy(dtype=float)
    q8 = pd.to_numeric(raw["s07bq08"], errors="coerce").to_numpy(dtype=float)
    same = np.asarray(
        unit_match(
            labels["s07bq03b"],
            labels["s07bq03c"],
            labels["s07bq07b"],
            labels["s07bq07c"],
        ),
        dtype=bool,
    )

    with np.errstate(invalid="ignore"):
        paid = active & np.isfinite(q7a) & (q7a > 0) & np.isfinite(q8) & (q8 > 0)
        unmatched = paid & (remainder > 0) & (~same)
        cons_pos = active & np.isfinite(q3a) & (q3a > 0)

    p_raw = pd.to_numeric(raw["s07bq01"], errors="coerce")
    if product_map is None:
        p_tab = p_raw
    else:
        p_tab = p_raw.map(lambda v: product_map.get(int(v), np.nan) if pd.notna(v) else np.nan)

    u_lp, z_lp = _rekey_older_unit_size(
        pd.to_numeric(raw["s07bq07b"], errors="coerce"),
        pd.to_numeric(raw["s07bq07c"], errors="coerce"),
        country,
        wave,
    )
    u_c, z_c = _rekey_older_unit_size(
        pd.to_numeric(raw["s07bq03b"], errors="coerce"),
        pd.to_numeric(raw["s07bq03c"], errors="coerce"),
        country,
        wave,
    )

    # Check whether the consumption lot also has a mass scale (exact metric or NSU weight)
    metric_codes = _exact_metric_codes(country, c_dict)
    c_valid = p_tab.notna() & u_c.notna() & z_c.notna()
    c_has_mass = np.zeros(len(raw), dtype=bool)
    if c_valid.any():
        c_keys = pd.MultiIndex.from_arrays(
            [
                p_tab[c_valid].astype("int64"),
                u_c[c_valid].astype("int64"),
                z_c[c_valid].astype("int64"),
            ]
        )
        c_in_table = c_keys.isin(table_weights_index)
        c_is_metric = u_c[c_valid].astype("int64").isin(metric_codes).to_numpy(dtype=bool)
        c_has_mass[c_valid.to_numpy(dtype=bool)] = c_in_table | c_is_metric

    # Niger 2018-19 GH #1708 exclusion on two-lot conversion candidates
    if country == "Niger" and wave == "2018-19":
        flagged_1708 = _off_quarter_grid(q7a)
    else:
        flagged_1708 = np.zeros(len(raw), dtype=bool)
    two_lot = unmatched & c_has_mass & (~flagged_1708)

    lp_valid = p_tab.notna() & u_lp.notna() & z_lp.notna() & paid
    if lp_valid.any():
        lp_frame = pd.DataFrame(
            {
                "product": p_tab[lp_valid].astype("int64").to_numpy(),
                "unit": u_lp[lp_valid].astype("int64").to_numpy(),
                "size": z_lp[lp_valid].astype("int64").to_numpy(),
                "purchase_rows_all": np.ones(int(lp_valid.sum()), dtype="int64"),
                "purchase_rows_unmatched": unmatched[lp_valid.to_numpy(dtype=bool)].astype("int64"),
                "purchase_rows_two_lot_convertible": two_lot[lp_valid.to_numpy(dtype=bool)].astype("int64"),
            }
        )
        lp_agg = lp_frame.groupby(["product", "unit", "size"]).sum()
    else:
        lp_agg = pd.DataFrame(
            columns=[
                "purchase_rows_all",
                "purchase_rows_unmatched",
                "purchase_rows_two_lot_convertible",
            ],
            index=pd.MultiIndex.from_arrays(
                [pd.Index([], dtype="int64")] * 3, names=["product", "unit", "size"]
            ),
        )

    c_hit = p_tab.notna() & u_c.notna() & z_c.notna() & cons_pos
    if c_hit.any():
        c_frame = pd.DataFrame(
            {
                "product": p_tab[c_hit].astype("int64").to_numpy(),
                "unit": u_c[c_hit].astype("int64").to_numpy(),
                "size": z_c[c_hit].astype("int64").to_numpy(),
                "consumption_rows": np.ones(int(c_hit.sum()), dtype="int64"),
            }
        )
        c_agg = c_frame.groupby(["product", "unit", "size"]).sum()
    else:
        c_agg = pd.DataFrame(
            columns=["consumption_rows"],
            index=pd.MultiIndex.from_arrays(
                [pd.Index([], dtype="int64")] * 3, names=["product", "unit", "size"]
            ),
        )

    counts = lp_agg.join(c_agg, how="outer").fillna(0).astype("int64")
    return counts, lp_dict


def audit_country_purchase_package_weights(
    country: str,
    waves=None,
    *,
    factor_tolerance: float = STATED_LABEL_TOLERANCE,
    rel_tolerance: float | None = None,
    only_stated: bool = True,
    by_component: bool = False,
) -> pd.DataFrame:
    """Audit NSU stated-mass vs national unit-weight discrepancies with Section 7B exposure.

    Evaluates every ``(product, unit, size)`` cell in ``country``'s national NSU
    table (:data:`lsms_library.ehcvm.NSU_TABLES`) against the stated package
    masses of both the NSU unit dictionary and Section 7B's ``s07bq07b``
    last-purchase dictionary, and joins exposed Section 7B latest-purchase and
    consumption counts across all requested waves and components (keeping
    Burkina Faso 2021-22 ``Panel`` and ``Cross_Section`` separate during
    counting).

    Parameters
    ----------
    country
        An NSU-wired EHCVM country (e.g. ``'Burkina_Faso'``, ``'Niger'``).
    waves
        Optional iterable of waves to scan (defaults to the country's wired
        NSU waves in chronological order).
    factor_tolerance
        Multiplicative tolerance (default ``STATED_LABEL_TOLERANCE = 2.0``).
    rel_tolerance
        Optional relative-difference sensitivity threshold (e.g. ``0.20``).
    only_stated
        If True (default), keep only cells with a stated package mass/volume.
    by_component
        If False (default), aggregate exposure counts to one row per
        ``(product, unit, size)`` cell across the requested waves/components.
        If True, return one row per ``(t, component, product, unit, size)``
        retaining each component's own dictionary comparison and exposure.

    Returns
    -------
    pandas.DataFrame
        Tidy DataFrame indexed by ``(product, unit, size)`` (or
        ``(t, component, product, unit, size)`` when ``by_component=True``).
        No served ``food_acquired`` value or missing bill is modified.
    """
    if country not in NSU_TABLES:
        raise ValueError(
            f"{country!r} uses no EHCVM unit-weight table. "
            f"Supported countries are {sorted(NSU_TABLES)}"
        )
    _validate_tolerances(factor_tolerance, rel_tolerance, NSU_TABLES[country]["per_kg"])

    spec = NSU_TABLES[country]
    selected_waves = (
        sorted(spec["sources"]) if waves is None else list(waves)
    )
    bad_waves = [w for w in selected_waves if w not in spec["sources"]]
    if bad_waves:
        raise ValueError(
            f"{country}: unsupported NSU waves {bad_waves}; "
            f"wired waves are {sorted(spec['sources'])}"
        )

    root = countries_root() / country
    tab_path = root / NSU_TABLE_WAVE / "Data" / spec["table"]
    tab = get_dataframe(tab_path, convert_categoricals=False, missing_codes=False)
    tab_cats = get_categorical_mapping(str(tab_path))

    nsu_unit_labels = _normalize_label_map(tab_cats.get(spec["unit"]))
    nsu_size_labels = _normalize_label_map(tab_cats.get(spec["size"]))
    nsu_product_labels = _normalize_label_map(tab_cats.get(spec["product"]))
    # Supplement product labels from the 2021-22 Section 7B dictionary when absent
    s07b_21_path = root / NSU_TABLE_WAVE / "Data" / spec["sources"][NSU_TABLE_WAVE]
    s07b_21_cats = get_categorical_mapping(str(s07b_21_path))
    product_labels = {**_normalize_label_map(s07b_21_cats.get("s07bq01")), **nsu_product_labels}
    size_labels = {**_normalize_label_map(s07b_21_cats.get("s07bq07c")), **nsu_size_labels}

    full_weights = nsu_unit_weights(
        tab,
        product=spec["product"],
        unit=spec["unit"],
        size=spec["size"],
        weight=spec["weight"],
        year=spec["year"],
        per_kg=spec["per_kg"],
    )

    count_cols = [
        "purchase_rows_all",
        "purchase_rows_unmatched",
        "purchase_rows_two_lot_convertible",
        "consumption_rows",
    ]

    component_frames: list[pd.DataFrame] = []
    merged_lp_dict: dict[int, str] = {}
    lp_dicts_by_comp: list[dict[int, str]] = []

    for wave in selected_waves:
        if wave == NSU_TABLE_WAVE:
            product_map = None
        else:
            walk = _nsu_walk(country, wave, tab)
            unique_wave = walk.groupby("wave_code")["table_code"].nunique()
            unique_walk = walk[walk["wave_code"].isin(unique_wave[unique_wave == 1].index)]
            product_map = {
                int(w): int(t)
                for w, t in zip(unique_walk["wave_code"], unique_walk["table_code"])
            }

        files = _section_7b_files(country, wave)
        if not files:
            raise ValueError(f"{country}/{wave}: no section 7B source files found")

        for component, path in files:
            counts, lp_dict = _component_exposure(
                country,
                wave,
                path,
                table_weights_index=full_weights.index,
                product_map=product_map,
            )
            lp_dicts_by_comp.append(lp_dict)
            for code, label in lp_dict.items():
                merged_lp_dict.setdefault(code, label)

            if by_component:
                base = audit_nsu_stated_package_weights(
                    tab,
                    product=spec["product"],
                    unit=spec["unit"],
                    size=spec["size"],
                    weight=spec["weight"],
                    year=spec["year"],
                    per_kg=spec["per_kg"],
                    nsu_unit_labels=nsu_unit_labels,
                    purchase_unit_labels=lp_dict,
                    product_labels=product_labels,
                    size_labels=size_labels,
                    factor_tolerance=factor_tolerance,
                    rel_tolerance=rel_tolerance,
                    only_stated=only_stated,
                )
                joined = base.join(counts, how="left")
                for col in count_cols:
                    joined[col] = joined[col].fillna(0).astype("int64")
                joined = joined.reset_index()
                joined.insert(0, "component", component)
                joined.insert(0, "t", wave)
                component_frames.append(
                    joined.set_index(["t", "component", "product", "unit", "size"])
                )
            else:
                component_frames.append(counts)

    if by_component:
        return pd.concat(component_frames).sort_index()

    # Aggregate counts across all requested waves/components
    total_counts = (
        pd.concat(component_frames)
        .groupby(level=["product", "unit", "size"])
        .sum()
        .astype("int64")
    )
    # Prefer the table wave's s07bq07b dictionary when present, supplemented by older waves
    table_lp_dict = _normalize_label_map(s07b_21_cats.get("s07bq07b"))
    purchase_unit_labels = {**merged_lp_dict, **table_lp_dict}

    base = audit_nsu_stated_package_weights(
        tab,
        product=spec["product"],
        unit=spec["unit"],
        size=spec["size"],
        weight=spec["weight"],
        year=spec["year"],
        per_kg=spec["per_kg"],
        nsu_unit_labels=nsu_unit_labels,
        purchase_unit_labels=purchase_unit_labels,
        product_labels=product_labels,
        size_labels=size_labels,
        factor_tolerance=factor_tolerance,
        rel_tolerance=rel_tolerance,
        only_stated=only_stated,
    )
    # Also flag if any component's s07bq07b dictionary disagreed with NSU stated mass
    for lp_dict in lp_dicts_by_comp:
        for u_code, label in lp_dict.items():
            sk = _stated_kg(label)
            if not (np.isfinite(sk) and sk > 0):
                continue
            hit = base.index.get_level_values("unit") == u_code
            if not hit.any():
                continue
            nsu_sk = base.loc[hit, "nsu_stated_kg"].to_numpy(dtype=float)
            mismatch = np.isfinite(nsu_sk) & (nsu_sk > 0) & (~np.isclose(nsu_sk, sk, rtol=1e-9, atol=0.0))
            if mismatch.any():
                idx_bad = base.index[hit][mismatch]
                base.loc[idx_bad, "dictionary_disagreement"] = True
                base.loc[idx_bad, "dictionary_status"] = "both_disagree"

    out = base.join(total_counts, how="left")
    for col in count_cols:
        out[col] = out[col].fillna(0).astype("int64")
    return out.sort_index()
