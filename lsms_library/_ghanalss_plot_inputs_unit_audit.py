"""Opt-in read-only audit of GhanaLSS ``plot_inputs`` cost-only & missing-unit ``u`` records (GH #1118).

Pre-ruling contract and empirical audit for the ``GhanaLSS`` ``1987-88`` (GLSS1)
and ``1988-89`` (GLSS2) Section 9 Part D ``plot_inputs`` table across all three
layers (``Wave`` parquet, ``Country('GhanaLSS').plot_inputs()``, and
``Feature('plot_inputs')(['GhanaLSS'])``).

Why ``GhanaLSS`` is structurally distinct among GH #1118 countries:

* ``u`` is a **value column** on ``Wave`` and ``Country`` (``index = (t, i,
  plot_id, input, j)``, ``columns = ['Quantity', 'u', 'Cost']``), whereas
  ``Feature('plot_inputs')`` promotes ``u`` into the canonical index and fills
  nulls with ``'Unknown'`` via ``data_info.yml`` ``missing_level_sentinels``.
* ``Country._finalize_result`` (GH #1234) invokes ``map_index`` only when
  ``'u' in df.index.names``, so it leaves column ``u`` as ``<NA>`` on
  ``Country('GhanaLSS').plot_inputs()`` while ``_apply_categorical_mappings``
  still remaps ``'Kilogram' -> 'Kg'`` on column ``u``.
* Missing ``u`` values in ``1987-88/_/plot_inputs.py`` and
  ``1988-89/_/plot_inputs.py`` can arise from three distinct mechanisms:
  1. ``not_asked_cost_only``: four crop-specific spend-only blocks (``Seed``,
     ``Transport``, ``Containers``, ``Storage``) and six household-level Q43–44
     expense categories (``Y09D3B.DAT``) where the questionnaire never asked a
     quantity or unit;
  2. ``unmapped_or_blank_unit_code``: blank or unmapped numeric unit codes in
     the three quantity+unit blocks (``Fertilizer`` ``Y09D1B``, ``Manure``
     ``Y09D1C``, ``Pesticide or Herbicide`` ``Y09D2A``);
  3. ``mixed_unit_duplicate_collapse``: duplicate ``(t, i, plot_id, input, j)``
     lines whose non-null units disagree, collapsed with ``Cost`` summed and
     ``Quantity = NaN``, ``u = pd.NA``.

A missing unit whose cause cannot be told from the arguments given is
``cause_indeterminate``: the served frame alone does not separate a blank code
from a mixed-unit collapse.  The options compared here are proposals.

This module is read-only and no ``lsms_library`` runtime module imports it.
"""
from __future__ import annotations

import importlib
import warnings
from collections.abc import Mapping
from typing import Any

import numpy as np
import pandas as pd

from lsms_library import (
    Country,
    Feature,
    country as _country_mod,
    crop_expenditures,
    feature as _feature_mod,
    local_tools,
    quantity_audit,
    transformations,
)
from lsms_library.paths import countries_root

WAVES: tuple[str, ...] = ("1987-88", "1988-89")
FARM_LEVEL: str = "Farm-level"
NOT_CROP_SPECIFIC: str = "(not crop-specific)"
KEY_COLS: tuple[str, ...] = ("t", "i", "plot_id", "input", "j")

CATEGORY_NOT_ASKED: str = "not_asked_cost_only"
CATEGORY_UNMAPPED_OR_BLANK: str = "unmapped_or_blank_unit_code"
CATEGORY_MIXED_DUPLICATE: str = "mixed_unit_duplicate_collapse"
CATEGORY_PRESENT: str = "present_unit"
CATEGORY_INDETERMINATE: str = "cause_indeterminate"

ALL_CATEGORIES: tuple[str, ...] = (
    CATEGORY_NOT_ASKED,
    CATEGORY_UNMAPPED_OR_BLANK,
    CATEGORY_MIXED_DUPLICATE,
    CATEGORY_PRESENT,
    CATEGORY_INDETERMINATE,
)

#: Per-crop Section 9 Part D blocks:
#: (filename, input_label, crop_col, qty_col, unit_col, amt_col)
BLOCKS: tuple[tuple[str, str, str, str | None, str | None, str], ...] = (
    ("Y09D1A.DAT", "Seed", "SEEDCR", None, None, "SEEDAMT"),
    ("Y09D1B.DAT", "Fertilizer", "FERTCR", "FERTQNT", "FERTQNTU", "FERTAMT"),
    ("Y09D1C.DAT", "Manure", "MANUCR", "MANUQNT", "MANUQNTU", "MANUAMT"),
    ("Y09D2A.DAT", "Pesticide or Herbicide", "INSCCR", "INSCQNT", "INSCQNTU", "INSCAMT"),
    ("Y09D2B.DAT", "Transport", "TRANCR", None, None, "TRANAMT"),
    ("Y09D2C.DAT", "Containers", "CONTCR", None, None, "CONTAMT"),
    ("Y09D3A.DAT", "Storage", "STORCR", None, None, "STORAMT"),
)

#: Section 9 Part D Q43-44 household-level expense categories (Y09D3B.DAT).
FARM_LEVEL_EXPENSES: dict[int, str] = {
    1: "Animal rental",
    2: "Equipment rental",
    3: "Maintenance and repair",
    4: "Irrigation",
    5: "Fuel and electricity",
    6: "Other production expense",
}

NEVER_ASKED_CROP_INPUTS: frozenset[str] = frozenset(
    label for _, label, _, _, unit_col, _ in BLOCKS if unit_col is None
)
NEVER_ASKED_HH_INPUTS: frozenset[str] = frozenset(FARM_LEVEL_EXPENSES.values())
NEVER_ASKED_INPUTS: frozenset[str] = NEVER_ASKED_CROP_INPUTS | NEVER_ASKED_HH_INPUTS
QUANTITY_UNIT_INPUTS: frozenset[str] = frozenset(
    label for _, label, _, _, unit_col, _ in BLOCKS if unit_col is not None
)


def load_agric_tables() -> tuple[dict[str, str], dict[str, str]]:
    """Load ``GhanaLSS`` ``agric_crop`` and ``agric_unit`` code maps."""
    org_path = str(countries_root() / "GhanaLSS" / "_" / "categorical_mapping.org")
    crops_df = local_tools.df_from_orgfile(org_path, name="agric_crop", encoding="ISO-8859-1")
    units_df = local_tools.df_from_orgfile(org_path, name="agric_unit", encoding="ISO-8859-1")
    crop_map = (
        crops_df.assign(Code=crops_df["Code"].astype("Int64").astype("string"))
        .set_index("Code")["Label"]
        .to_dict()
    )
    unit_map = (
        units_df.assign(Code=units_df["Code"].astype("Int64").astype("string"))
        .set_index("Code")["Label"]
        .to_dict()
    )
    return crop_map, unit_map


def _decode_series(series: pd.Series, table: Mapping[str, str]) -> pd.Series:
    return series.apply(local_tools.format_id).astype("string").replace(table)


def _strip_partial_ids(record: Any) -> Any:
    """Return an aggregate-only copy of a G11 partial-plot attrs dict (no HH IDs)."""
    if not isinstance(record, dict):
        return record
    cleaned: dict[str, Any] = {}
    for key, val in record.items():
        if key in ("partial", "none") and isinstance(val, dict):
            cleaned[key] = {reason: len(items) for reason, items in val.items()}
        elif isinstance(val, dict):
            cleaned[key] = _strip_partial_ids(val)
        else:
            cleaned[key] = val
    return cleaned


def _u_series(df: pd.DataFrame) -> pd.Series:
    """Extract ``u`` whether it lives in a column or an index level."""
    if "u" in df.columns:
        return df["u"]
    if "u" in (df.index.names or ()):
        return pd.Series(df.index.get_level_values("u"), index=df.index, name="u")
    raise ValueError("DataFrame has no 'u' column or index level")


def _level_series(df: pd.DataFrame, name: str) -> pd.Series:
    if name in (df.index.names or ()):
        return pd.Series(df.index.get_level_values(name), index=df.index, name=name)
    if name in df.columns:
        return df[name]
    raise ValueError(f"DataFrame has no {name!r} index level or column")


def _extract_key_frame(df: pd.DataFrame, key_cols: tuple[str, ...] = KEY_COLS) -> pd.DataFrame:
    return pd.DataFrame({col: _level_series(df, col).astype("string") for col in key_cols}, index=df.index)


def _missing_u_mask(u: pd.Series) -> pd.Series:
    s = u.astype("string")
    return s.isna() | s.str.strip().str.lower().isin(["", "<na>", "nan"])


def classify_precollapse_units(
    precollapse_df: pd.DataFrame,
    *,
    never_asked_inputs: frozenset[str] = NEVER_ASKED_INPUTS,
    quantity_unit_inputs: frozenset[str] = QUANTITY_UNIT_INPUTS,
) -> pd.DataFrame:
    """Classify each pre-collapse row's raw unit status without mutating input.

    Expects columns ``['t', 'i', 'plot_id', 'input', 'j', 'Quantity', 'u', 'Cost']``
    and optional ``raw_u_code`` (formatted raw code before numeric masking).
    Adds ``raw_unit_status`` in ``{'not_asked_cost_only', 'blank_unit_code',
    'unmapped_numeric_code', 'undecoded_text_code', 'present_unit'}``, or
    ``cause_indeterminate`` for a missing unit with no ``raw_u_code`` to read.
    """
    out = precollapse_df.copy()
    inp = out["input"].astype("string")
    u_missing = _missing_u_mask(out["u"])

    status = pd.Series(CATEGORY_PRESENT, index=out.index, dtype="string")
    is_never_asked = inp.isin(never_asked_inputs)
    status.loc[is_never_asked] = CATEGORY_NOT_ASKED

    is_qty_block = inp.isin(quantity_unit_inputs)
    if "raw_u_code" in out.columns:
        raw_u = out["raw_u_code"].astype("string")
        is_blank_raw = _missing_u_mask(raw_u)
        is_num_raw = pd.to_numeric(raw_u, errors="coerce").notna()
        status.loc[is_qty_block & u_missing & is_blank_raw] = "blank_unit_code"
        status.loc[is_qty_block & u_missing & (~is_blank_raw) & is_num_raw] = "unmapped_numeric_code"
        status.loc[is_qty_block & u_missing & (~is_blank_raw) & (~is_num_raw)] = "undecoded_text_code"
    else:
        status.loc[is_qty_block & u_missing] = CATEGORY_INDETERMINATE

    out["raw_unit_status"] = status
    return out


def collapse_precollapse_like_script(precollapse_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    """Collapse pre-collapse rows exactly as ``plot_inputs.py`` does and classify each served row.

    Returns ``(collapsed_df, category_series)`` where ``collapsed_df`` has index
    ``(t, i, plot_id, input, j)`` and columns ``['Quantity', 'u', 'Cost']``, and
    ``category_series`` classifies every served row into one of
    :data:`ALL_CATEGORIES`.

    Like the script, a group with one known unit and one missing unit keeps the
    known unit on the summed quantity; :func:`trace_raw_wave` counts such groups.
    """
    key = list(KEY_COLS)
    work = precollapse_df.copy()
    work["u"] = work["u"].astype("string")
    work = work[work["j"].notna() & (work["j"].astype("string") != "<NA>")].copy()

    g = work.groupby(key, dropna=False)
    out = pd.DataFrame(
        {
            "Cost": g["Cost"].sum(min_count=1),
            "Quantity": g["Quantity"].sum(min_count=1),
            "u": g["u"].first(),
        }
    )
    mixed = (g["u"].nunique(dropna=True) > 1).reindex(out.index, fill_value=False)
    out.loc[mixed, "Quantity"] = np.nan
    out.loc[mixed, "u"] = pd.NA
    out = out.sort_index()
    mixed = mixed.reindex(out.index, fill_value=False)

    categories = classify_served_missing_units(out, mixed_keys=out.index[mixed])
    return out[["Quantity", "u", "Cost"]], categories


def classify_served_missing_units(
    served_df: pd.DataFrame,
    *,
    mixed_keys: pd.Index | set[tuple[str, ...]] | None = None,
    precollapse_df: pd.DataFrame | None = None,
    never_asked_inputs: frozenset[str] = NEVER_ASKED_INPUTS,
    quantity_unit_inputs: frozenset[str] = QUANTITY_UNIT_INPUTS,
) -> pd.Series:
    """Classify every row of a served ``plot_inputs`` frame into the 3 missing-unit categories.

    Returns a ``string`` Series aligned to ``served_df.index`` with values in
    :data:`ALL_CATEGORIES`:

    * ``present_unit``: non-null, non-blank ``u`` (note: on a ``Feature`` frame
      where nulls have already been promoted to ``'Unknown'``, ``'Unknown'`` is
      treated as missing for category attribution when ``Quantity`` is ``NaN``
      or when ``precollapse_df`` / ``mixed_keys`` identifies the row).
    * ``not_asked_cost_only``: missing ``u`` on one of the ten never-asked
      spend-only inputs.
    * ``mixed_unit_duplicate_collapse``: missing ``u`` on a quantity+unit input
      whose pre-collapse duplicate group had ``nunique(u) > 1``.
    * ``unmapped_or_blank_unit_code``: missing ``u`` on a quantity+unit input
      that the lineage says was NOT a mixed-unit duplicate collapse.
    * ``cause_indeterminate``: missing ``u`` on a quantity+unit input with
      neither ``mixed_keys`` nor ``precollapse_df`` given, or on an input this
      module does not know.
    """
    u = _u_series(served_df).astype("string")
    inp = _level_series(served_df, "input").astype("string")
    u_missing = _missing_u_mask(u) | (u == transformations.U_UNKNOWN)

    if precollapse_df is not None and mixed_keys is None:
        work = precollapse_df[
            precollapse_df["j"].notna() & (precollapse_df["j"].astype("string") != "<NA>")
        ].copy()
        work["u"] = work["u"].astype("string")
        g = work.groupby(list(KEY_COLS), dropna=False)
        mixed_series = g["u"].nunique(dropna=True) > 1
        mixed_tuples = {
            tuple(str(x) for x in idx) for idx in mixed_series.index[mixed_series]
        }
    elif mixed_keys is not None:
        mixed_tuples = {tuple(str(x) for x in idx) for idx in mixed_keys}
    else:
        mixed_tuples = None

    categories = pd.Series(CATEGORY_PRESENT, index=served_df.index, dtype="string")
    is_never_asked = inp.isin(never_asked_inputs)
    is_qty_block = inp.isin(quantity_unit_inputs)

    categories.loc[u_missing & is_never_asked] = CATEGORY_NOT_ASKED

    if mixed_tuples is not None:
        keys_df = _extract_key_frame(served_df, KEY_COLS)
        row_tuples = list(keys_df.itertuples(index=False, name=None))
        is_mixed = pd.Series(
            [tuple(str(x) for x in tup) in mixed_tuples for tup in row_tuples],
            index=served_df.index,
            dtype=bool,
        )
        categories.loc[u_missing & is_qty_block & is_mixed] = CATEGORY_MIXED_DUPLICATE
        categories.loc[u_missing & is_qty_block & (~is_mixed)] = CATEGORY_UNMAPPED_OR_BLANK
    else:
        categories.loc[u_missing & is_qty_block] = CATEGORY_INDETERMINATE

    # Fallback for any unknown input label carrying missing u
    unclassified = u_missing & (~is_never_asked) & (~is_qty_block)
    categories.loc[unclassified] = CATEGORY_INDETERMINATE
    return categories


def summarize_missing_unit_categories(
    served_df: pd.DataFrame,
    categories: pd.Series,
) -> pd.DataFrame:
    """Aggregate served rows by ``(t, input, category)`` with zero household IDs."""
    u = _u_series(served_df).astype("string")
    work = pd.DataFrame(
        {
            "t": _level_series(served_df, "t").astype("string").to_numpy(),
            "input": _level_series(served_df, "input").astype("string").to_numpy(),
            "category": categories.astype("string").to_numpy(),
            "Cost": pd.to_numeric(served_df["Cost"], errors="coerce").to_numpy(),
            "qty_notna": pd.to_numeric(served_df["Quantity"], errors="coerce").notna().to_numpy(),
            "u_isna": _missing_u_mask(u).to_numpy(),
            "u_unknown": (u == transformations.U_UNKNOWN).fillna(False).to_numpy(),
        }
    )
    summary = (
        work.groupby(["t", "input", "category"], dropna=False)
        .agg(
            rows=("Cost", "size"),
            cost_sum=("Cost", lambda s: s.sum(min_count=1)),
            cost_notna=("Cost", "count"),
            qty_notna=("qty_notna", "sum"),
            u_isna=("u_isna", "sum"),
            u_unknown=("u_unknown", "sum"),
        )
        .reset_index()
        .sort_values(["t", "category", "input"])
        .reset_index(drop=True)
    )
    return summary


def compare_layer_u_distributions(
    wave_frames: Mapping[str, pd.DataFrame],
    country_df: pd.DataFrame,
    feature_df: pd.DataFrame,
) -> dict[str, Any]:
    """Compare ``u`` value distributions and placement across Wave, Country, and Feature."""
    wave_concat = pd.concat(list(wave_frames.values())) if wave_frames else pd.DataFrame(columns=["u"])

    def _counts(series: pd.Series) -> dict[str, int]:
        s = series.astype("string").fillna("<NA>")
        vc = s.value_counts(dropna=False)
        return {str(k): int(v) for k, v in vc.items()}

    wave_by_t = {w: _counts(_u_series(df)) for w, df in sorted(wave_frames.items())}
    wave_total = _counts(_u_series(wave_concat)) if len(wave_concat) else {}
    country_counts = _counts(_u_series(country_df))
    feature_counts = _counts(_u_series(feature_df))

    all_labels = sorted(set(wave_total) | set(country_counts) | set(feature_counts))
    table = pd.DataFrame(
        [
            {
                "u": lbl,
                **{f"wave_{w}": wave_by_t[w].get(lbl, 0) for w in sorted(wave_frames)},
                "wave_total": wave_total.get(lbl, 0),
                "country": country_counts.get(lbl, 0),
                "feature": feature_counts.get(lbl, 0),
            }
            for lbl in all_labels
        ]
    )

    return {
        "u_table": table,
        "wave_u_location": {
            w: ("index" if "u" in (df.index.names or ()) else "column")
            for w, df in sorted(wave_frames.items())
        },
        "country_u_location": "index" if "u" in (country_df.index.names or ()) else "column",
        "feature_u_location": "index" if "u" in (feature_df.index.names or ()) else "column",
        "wave_null_u": wave_total.get("<NA>", 0),
        "country_null_u": country_counts.get("<NA>", 0),
        "country_unknown_u": country_counts.get(transformations.U_UNKNOWN, 0),
        "feature_null_u": feature_counts.get("<NA>", 0),
        "feature_unknown_u": feature_counts.get(transformations.U_UNKNOWN, 0),
        "feature_canonical_alignment": feature_df.attrs.get("canonical_alignment"),
        "kilogram_to_kg_remapped": (
            wave_total.get("Kilogram", 0)
            if country_counts.get("Kilogram", 0) == 0 and country_counts.get("Kg", 0) == wave_total.get("Kilogram", 0)
            else 0
        ),
    }


def compare_layer_by_key(
    reconstructed: pd.DataFrame, served: pd.DataFrame,
) -> dict[str, int]:
    """Match the raw reconstruction to one served layer KEY BY KEY.

    Marginal unit counts agree under a transposition of costs; this does not.
    ``u`` is compared after the two changes the layers make on purpose, the
    country's ``Kilogram`` -> ``Kg`` and Feature's null -> ``'Unknown'``.
    """
    def _flat(df: pd.DataFrame) -> pd.DataFrame:
        out = _extract_key_frame(df).reset_index(drop=True)
        u = _u_series(df).astype("string").reset_index(drop=True).replace({"Kilogram": "Kg"})
        out["u"] = u.mask(_missing_u_mask(u), transformations.U_UNKNOWN)
        for c in ("Quantity", "Cost"):
            out[c] = pd.to_numeric(df[c], errors="coerce").to_numpy(dtype=float)
        if out.duplicated(list(KEY_COLS)).any():
            raise ValueError("Layer keys are not unique")
        return out

    m = _flat(reconstructed).merge(
        _flat(served), on=list(KEY_COLS), how="outer", suffixes=("", "_served"), indicator=True
    )
    both = m[m["_merge"] == "both"]
    res = {
        "matched": int(len(both)),
        "only_reconstructed": int((m["_merge"] == "left_only").sum()),
        "only_served": int((m["_merge"] == "right_only").sum()),
        "u_mismatch": int((both["u"] != both["u_served"]).sum()),
    }
    for c in ("Quantity", "Cost"):
        same = np.isclose(both[c], both[f"{c}_served"], rtol=1e-9, atol=0.0, equal_nan=True)
        res[f"{c.lower()}_mismatch"] = int((~same).sum())
    return res


def apply_policy_option(
    country_df: pd.DataFrame,
    option: str,
    *,
    categories: pd.Series | None = None,
    mixed_as_unknown: bool = True,
) -> pd.DataFrame:
    """Return a copy of ``country_df`` with ``u`` transformed under Option A, B, or C/baseline.

    Options:
    * ``'baseline'`` / ``'C_readonly'``: no mutation to ``u`` on ``Country``.
    * ``'A'``: ``not_asked_cost_only`` stays ``pd.NA``; ``unmapped_or_blank_unit_code``
      becomes ``U_UNKNOWN``; ``mixed_unit_duplicate_collapse`` becomes ``U_UNKNOWN``
      when ``mixed_as_unknown=True`` else stays ``pd.NA``.  Needs *categories*
      with no ``cause_indeterminate`` row: without lineage a mixed collapse
      would be filled as if it were a blank code.
    * ``'B'``: all null/blank ``u`` rows become ``U_UNKNOWN`` uniformly.
    """
    if "u" not in country_df.columns:
        raise ValueError("apply_policy_option expects 'u' as a column on the Country frame")

    out = country_df.copy()
    out.attrs = dict(country_df.attrs)
    u = out["u"].astype("string")
    u_missing = _missing_u_mask(u)

    if option in ("baseline", "C_readonly"):
        out["u"] = u
        return out

    if option == "B":
        out["u"] = u.mask(u_missing, transformations.U_UNKNOWN)
        return out

    if option == "A":
        if categories is None:
            raise ValueError("Option A needs categories built from raw lineage")
        cats = categories
        if (u_missing & (cats == CATEGORY_INDETERMINATE)).any():
            raise ValueError("Option A cannot place rows whose missing unit has no known cause")
        fill_mask = u_missing & (cats == CATEGORY_UNMAPPED_OR_BLANK)
        if mixed_as_unknown:
            fill_mask = fill_mask | (u_missing & (cats == CATEGORY_MIXED_DUPLICATE))
        out["u"] = u.mask(fill_mask, transformations.U_UNKNOWN)
        return out

    raise ValueError(f"Unsupported policy option: {option!r}")


def evaluate_downstream_consumers(
    frame: pd.DataFrame,
    *,
    country: str = "GhanaLSS",
    include_explicit_fertilizer: bool = True,
) -> dict[str, Any]:
    """Run ``seed_kg``, ``nitrogen_kg``, Site Q ``quantity_audit``, and ``crop_expenditures``."""
    with warnings.catch_warnings(record=True) as w_seed:
        warnings.simplefilter("always")
        skg = transformations.seed_kg(frame)

    with warnings.catch_warnings(record=True) as w_nit:
        warnings.simplefilter("always")
        nkg = transformations.nitrogen_kg(frame)

    with warnings.catch_warnings(record=True) as w_qa:
        warnings.simplefilter("always")
        qa_reports = quantity_audit.audit_quantities(
            frame, "Quantity", country=country, table="plot_inputs"
        )
        quantity_audit.check_quantities(frame, country=country, table="plot_inputs")

    result: dict[str, Any] = {
        "seed_kg_rows": int(len(skg)),
        "seed_kg_sum": float(skg["Seed_kg"].sum()) if len(skg) else 0.0,
        "seed_partial_plots": _strip_partial_ids(skg.attrs.get("seed_partial_plots")),
        "seed_warning_types": [type(w.message).__name__ for w in w_seed],
        "nitrogen_kg_rows": int(len(nkg)),
        "nitrogen_kg_sum": float(nkg["Nitrogen_kg"].sum()) if len(nkg) else 0.0,
        "nitrogen_input_match": nkg.attrs.get("nitrogen_input_match"),
        "nitrogen_assumed_share": nkg.attrs.get("nitrogen_assumed_share"),
        "nitrogen_partial_plots": _strip_partial_ids(nkg.attrs.get("nitrogen_partial_plots")),
        "nitrogen_warning_types": [type(w.message).__name__ for w in w_nit],
        "quantity_audit_report_count": int(len(qa_reports)),
        "quantity_audit_warning_types": [type(w.message).__name__ for w in w_qa],
        "crop_expenditures_supported": bool(crop_expenditures.supports(country)),
        "_frames": {"seed_kg": skg, "nitrogen_kg": nkg},
    }

    if include_explicit_fertilizer:
        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            nkg_exp = transformations.nitrogen_kg(
                frame, nitrogen_content={"fertilizer": 0.20}
            )
        result["nitrogen_kg_explicit_fert_rows"] = int(len(nkg_exp))
        result["nitrogen_kg_explicit_fert_sum"] = (
            float(nkg_exp["Nitrogen_kg"].sum()) if len(nkg_exp) else 0.0
        )
        result["nitrogen_explicit_partial_plots"] = _strip_partial_ids(
            nkg_exp.attrs.get("nitrogen_partial_plots")
        )
        result["_frames"]["nitrogen_kg_explicit_fert"] = nkg_exp

    return result


def compare_policy_options(
    country_df: pd.DataFrame,
    *,
    categories: pd.Series | None = None,
    country: str = "GhanaLSS",
) -> dict[str, Any]:
    """Compare Baseline, Option A (both Category-3 sub-options), and Option B in memory.

    An ``*_equal_to_baseline`` flag is only as strong as the frame behind it;
    ``compared_rows`` gives the rows each one compared (0 = nothing compared).
    """
    canon_levels = list(_country_mod._canonical_index_levels()["plot_inputs"])
    sentinels = _feature_mod._missing_level_sentinels("plot_inputs")

    variants: dict[str, pd.DataFrame] = {
        "baseline": apply_policy_option(country_df, "baseline", categories=categories),
        "option_A_mixed_unknown": apply_policy_option(
            country_df, "A", categories=categories, mixed_as_unknown=True
        ),
        "option_A_mixed_na": apply_policy_option(
            country_df, "A", categories=categories, mixed_as_unknown=False
        ),
        "option_B_all_unknown": apply_policy_option(
            country_df, "B", categories=categories
        ),
    }

    summary: dict[str, Any] = {}
    base_consumers = None
    base_feat = None

    for name, df_var in variants.items():
        u = df_var["u"].astype("string")
        rep: dict[str, Any] = {}
        feat_aligned = _feature_mod._align_to_canonical_levels(
            df_var, canon_levels, sentinels, country, "plot_inputs", report=rep
        )
        consumers = evaluate_downstream_consumers(df_var, country=country)
        feat_consumers = evaluate_downstream_consumers(feat_aligned, country=country)

        if base_consumers is None:
            base_consumers = consumers
            base_feat = feat_aligned

        # The Q43-44 household expenses, whose null unit
        # tests/test_1119_ghanalss_plot_inputs.py pins
        j_vals = _level_series(df_var, "j").astype("string")
        expenses = df_var.loc[j_vals == NOT_CROP_SPECIFIC]
        expenses_keep_null = (
            bool(expenses[["Quantity", "u"]].isna().all(axis=None)) if len(expenses) else None
        )

        summary[name] = {
            "country_null_u": int(_missing_u_mask(u).sum()),
            "country_unknown_u": int((u == transformations.U_UNKNOWN).sum()),
            "feature_promoted_null_u": int(
                rep.get("promoted", {}).get(country, {}).get("u", 0)
            ),
            "feature_frame_equal_to_baseline": bool(feat_aligned.equals(base_feat)),
            "expense_rows_keep_null_unit": expenses_keep_null,
            "compared_rows": {k: int(len(v)) for k, v in consumers["_frames"].items()},
            "seed_kg_equal_to_baseline": bool(
                consumers["_frames"]["seed_kg"].equals(base_consumers["_frames"]["seed_kg"])
                and consumers["seed_partial_plots"] == base_consumers["seed_partial_plots"]
            ),
            "nitrogen_kg_equal_to_baseline": bool(
                consumers["_frames"]["nitrogen_kg"].equals(base_consumers["_frames"]["nitrogen_kg"])
                and consumers["nitrogen_partial_plots"] == base_consumers["nitrogen_partial_plots"]
                and consumers["nitrogen_input_match"] == base_consumers["nitrogen_input_match"]
            ),
            "nitrogen_explicit_equal_to_baseline": bool(
                consumers["_frames"]["nitrogen_kg_explicit_fert"].equals(
                    base_consumers["_frames"]["nitrogen_kg_explicit_fert"]
                )
                and consumers["nitrogen_explicit_partial_plots"]
                == base_consumers["nitrogen_explicit_partial_plots"]
            ),
            "feature_consumers_equal_to_country": bool(
                feat_consumers["_frames"]["seed_kg"].equals(consumers["_frames"]["seed_kg"])
                and feat_consumers["_frames"]["nitrogen_kg"].equals(consumers["_frames"]["nitrogen_kg"])
                and feat_consumers["quantity_audit_report_count"]
                == consumers["quantity_audit_report_count"]
            ),
            "quantity_audit_report_count": consumers["quantity_audit_report_count"],
            "consumers": {k: v for k, v in consumers.items() if k != "_frames"},
        }

    return summary


def trace_raw_wave(wave: str) -> dict[str, Any]:
    """Trace raw ``Y09D1A..Y09D3B.DAT`` rows for one GhanaLSS wave via sanctioned IO.

    Returns aggregate block counts, unmapped numeric unit codes, duplicate-group
    summaries (with zero household IDs), pre-collapse DataFrame, collapsed
    DataFrame, and per-row category labels.
    """
    if wave not in WAVES:
        raise ValueError(f"Expected wave in {WAVES}, got {wave!r}")

    crop_map, unit_map = load_agric_tables()
    wave_root = countries_root() / "GhanaLSS" / wave
    mapping_mod = importlib.import_module(
        f"lsms_library.countries.GhanaLSS.{wave}._.mapping"
    )
    i_helper = mapping_mod.i

    block_rows: list[dict[str, Any]] = []
    frames: list[pd.DataFrame] = []

    for fn, label, crop_col, qty_col, unit_col, amt_col in BLOCKS:
        raw = local_tools.get_dataframe(str(wave_root / "Data" / fn))
        j_dec = _decode_series(raw[crop_col], crop_map)
        valid_j = j_dec.notna() & (j_dec.astype("string") != "<NA>")
        cost = pd.to_numeric(raw[amt_col], errors="coerce")
        qty = (
            pd.to_numeric(raw[qty_col], errors="coerce")
            if qty_col is not None
            else pd.Series(np.nan, index=raw.index, dtype=float)
        )

        if unit_col is not None:
            raw_u_fmt = raw[unit_col].apply(local_tools.format_id).astype("string")
            dec_u = raw_u_fmt.replace(unit_map)
            is_num_after_dec = pd.to_numeric(dec_u, errors="coerce").notna()
            u_clean = dec_u.mask(is_num_after_dec, pd.NA)

            sub_raw = raw_u_fmt[valid_j]
            sub_num = is_num_after_dec[valid_j]
            sub_clean = u_clean[valid_j]
            blank_mask = sub_raw.isna() | (sub_raw == "<NA>") | (sub_raw.str.strip() == "")
            unmapped_mask = (~blank_mask) & sub_num
            raw_num = pd.to_numeric(raw[unit_col], errors="coerce")
            unmapped_codes = {
                str(k): int(v)
                for k, v in sub_raw[unmapped_mask].value_counts(dropna=False).items()
            }
            block_rows.append(
                {
                    "wave": wave,
                    "file": fn,
                    "input": label,
                    "block_kind": "quantity_unit",
                    "raw_rows": int(len(raw)),
                    "valid_j_rows": int(valid_j.sum()),
                    "skipped_j_rows": int((~valid_j).sum()),
                    "u_valid_rows": int(sub_clean.notna().sum()),
                    "blank_u_rows": int(blank_mask.sum()),
                    "unmapped_numeric_u_rows": int(unmapped_mask.sum()),
                    # over ALL raw rows, before format_id: codes it would alter,
                    # and codes not in the table at all
                    "raw_fractional_u_rows": int((raw_num.notna() & (raw_num % 1 != 0)).sum()),
                    "raw_nonnumeric_u_rows": int((raw[unit_col].notna() & raw_num.isna()).sum()),
                    "raw_blank_u_rows": int(raw[unit_col].isna().sum()),
                    "raw_code_not_in_table_rows": int(
                        (raw_num.notna() & ~raw_num.isin([float(k) for k in unit_map])).sum()
                    ),
                    "unmapped_numeric_codes": unmapped_codes,
                }
            )
        else:
            raw_u_fmt = pd.Series(pd.NA, index=raw.index, dtype="string")
            u_clean = pd.Series(pd.NA, index=raw.index, dtype="string")
            block_rows.append(
                {
                    "wave": wave,
                    "file": fn,
                    "input": label,
                    "block_kind": "never_asked_crop",
                    "raw_rows": int(len(raw)),
                    "valid_j_rows": int(valid_j.sum()),
                    "skipped_j_rows": int((~valid_j).sum()),
                    "u_valid_rows": 0,
                    "blank_u_rows": 0,
                    "unmapped_numeric_u_rows": 0,
                    "unmapped_numeric_codes": {},
                }
            )

        out_block = pd.DataFrame(
            {
                "t": wave,
                "i": raw["HID"].apply(i_helper),
                "plot_id": FARM_LEVEL,
                "input": label,
                "j": j_dec,
                "Cost": cost,
                "Quantity": qty,
                "u": u_clean,
                "raw_u_code": raw_u_fmt,
            }
        )
        frames.append(out_block.loc[valid_j])

    d3b = local_tools.get_dataframe(str(wave_root / "Data" / "Y09D3B.DAT"))
    for code, label in FARM_LEVEL_EXPENSES.items():
        cost = pd.to_numeric(d3b[f"CRLABOT{code}"], errors="coerce")
        keep = cost.fillna(0) > 0
        block_rows.append(
            {
                "wave": wave,
                "file": "Y09D3B.DAT",
                "input": label,
                "block_kind": "never_asked_hh_expense",
                "raw_rows": int(len(d3b)),
                "valid_j_rows": int(keep.sum()),
                "skipped_j_rows": int((~keep).sum()),
                "u_valid_rows": 0,
                "blank_u_rows": 0,
                "unmapped_numeric_u_rows": 0,
                "unmapped_numeric_codes": {},
            }
        )
        frames.append(
            pd.DataFrame(
                {
                    "t": wave,
                    "i": d3b.loc[keep, "HID"].apply(i_helper),
                    "plot_id": FARM_LEVEL,
                    "input": label,
                    "j": NOT_CROP_SPECIFIC,
                    "Cost": cost.loc[keep],
                    "Quantity": np.nan,
                    "u": pd.Series(pd.NA, index=d3b.index, dtype="string").loc[keep],
                    "raw_u_code": pd.Series(pd.NA, index=d3b.index, dtype="string").loc[keep],
                }
            )
        )

    precollapse = classify_precollapse_units(pd.concat(frames, ignore_index=True))
    collapsed, categories = collapse_precollapse_like_script(precollapse)

    # Aggregate duplicate-group summary without household identifiers
    g = precollapse.groupby(list(KEY_COLS), dropna=False)
    sizes = g.size()
    dup_keys = sizes[sizes > 1].index
    dup_summary: list[dict[str, Any]] = []
    indexed_pre = precollapse.set_index(list(KEY_COLS))
    for k in dup_keys:
        sub = indexed_pre.loc[[k]]
        units_sorted = sorted(sub["u"].dropna().astype(str).tolist())
        dup_summary.append(
            {
                "wave": wave,
                "input": str(k[3]),
                "j": str(k[4]),
                "n_lines": int(len(sub)),
                "n_distinct_nonnull_u": int(sub["u"].nunique(dropna=True)),
                "units": units_sorted,
                "mixed_units": bool(sub["u"].nunique(dropna=True) > 1),
                "partly_labelled": bool(sub["u"].isna().any() and sub["u"].notna().any()),
            }
        )

    return {
        "wave": wave,
        "block_summary": pd.DataFrame(block_rows),
        "precollapse_rows": int(len(precollapse)),
        "collapsed_rows": int(len(collapsed)),
        "duplicate_groups": int(len(dup_keys)),
        "extra_duplicate_lines": int(len(precollapse) - len(collapsed)),
        "mixed_unit_groups": int(sum(1 for d in dup_summary if d["mixed_units"])),
        "partly_labelled_groups": int(sum(1 for d in dup_summary if d["partly_labelled"])),
        "duplicate_group_details": dup_summary,
        "category_counts": {
            cat: int((categories == cat).sum()) for cat in ALL_CATEGORIES
        },
        "precollapse_df": precollapse,
        "collapsed_df": collapsed,
        "categories": categories,
    }


def run_ghanalss_audit(
    *,
    country_df: pd.DataFrame | None = None,
    feature_df: pd.DataFrame | None = None,
    wave_frames: Mapping[str, pd.DataFrame] | None = None,
) -> dict[str, Any]:
    """Run the complete 3-layer x 3-category ``GhanaLSS`` ``plot_inputs`` audit.

    Accepts pre-loaded ``country_df``, ``feature_df``, and ``wave_frames`` so
    callers and module-scoped pytest fixtures load each API layer at most once.
    """
    raw_traces = {w: trace_raw_wave(w) for w in WAVES}

    gha = Country("GhanaLSS")
    if country_df is None:
        country_df = gha.plot_inputs()
    if feature_df is None:
        feature_df = Feature("plot_inputs")(["GhanaLSS"])
    if wave_frames is None:
        wave_frames = {w: gha[w].grab_data("plot_inputs") for w in WAVES}

    # Walk pre-collapse household IDs through updated_ids so mixed-unit keys align
    # with Country('GhanaLSS').plot_inputs() post-id_walk index keys.
    pre_all = pd.concat([raw_traces[w]["precollapse_df"] for w in WAVES], ignore_index=True)
    # Apply id_walk to the collapsed keys to obtain exact mixed-unit keys post-id_walk
    mixed_frames = []
    for w in WAVES:
        tr = raw_traces[w]
        m_idx = tr["categories"][tr["categories"] == CATEGORY_MIXED_DUPLICATE].index
        if len(m_idx):
            mixed_frames.append(tr["collapsed_df"].loc[m_idx])
    if mixed_frames:
        mixed_df = pd.concat(mixed_frames)
        mixed_walked = local_tools.id_walk(mixed_df, gha.updated_ids)
        mixed_keys_walked = {
            tuple(str(x) for x in tup)
            for tup in _extract_key_frame(mixed_walked, KEY_COLS).itertuples(index=False, name=None)
        }
    else:
        mixed_keys_walked = set()

    walked = local_tools.id_walk(
        pd.concat([raw_traces[w]["collapsed_df"] for w in WAVES]), gha.updated_ids
    )
    by_key = {
        "country": compare_layer_by_key(walked, country_df),
        "feature": compare_layer_by_key(walked, feature_df),
    }

    country_categories = classify_served_missing_units(
        country_df, mixed_keys=mixed_keys_walked
    )
    feature_categories = classify_served_missing_units(
        feature_df, mixed_keys=mixed_keys_walked
    )

    layer_comparison = compare_layer_u_distributions(wave_frames, country_df, feature_df)
    category_table = summarize_missing_unit_categories(country_df, country_categories)
    policy_comparison = compare_policy_options(
        country_df, categories=country_categories, country="GhanaLSS"
    )

    return {
        "raw_traces": raw_traces,
        "layer_comparison": layer_comparison,
        "layer_by_key": by_key,
        "category_table": category_table,
        "country_category_counts": {
            cat: int((country_categories == cat).sum()) for cat in ALL_CATEGORIES
        },
        "feature_category_counts": {
            cat: int((feature_categories == cat).sum()) for cat in ALL_CATEGORIES
        },
        "policy_comparison": policy_comparison,
        "precollapse_total_rows": int(len(pre_all)),
        "served_total_rows": int(len(country_df)),
    }
