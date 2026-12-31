"""Answered-item coverage diagnostics for FIES ``food_security`` (GH #2075).

Read-only diagnostic and read-time metadata layer for the 8-item FAO Food
Insecurity Experience Scale (FIES).  Never alters served boolean item values,
``FIES_score`` values, column schemas, or build/cache hashes.

Partial-score convention
------------------------
Each EHCVM Section 8A wave maps ``s08aq01``..``s08aq08`` (``Oui`` -> ``True``,
``Non`` -> ``False``, ``Ne sait pas`` (98) / ``Refus`` (99) / blank -> ``NA``)
into the 8 canonical FIES boolean columns and computes ``FIES_score`` as:

- the count of ``True`` responses among answered binary items when at least
  one item has a binary answer (``1 <= fies_answered_count <= 8``);
- ``<NA>`` when all 8 items are missing (``fies_answered_count == 0``).

A household with zero binary answers **never** receives ``FIES_score = 0``.
At the ``Wave`` boundary those rows carry all-NA items and ``FIES_score = NA``;
``Country._finalize_result`` then drops all-NA rows via ``dropna(how='all')``.
A served ``FIES_score == 0`` therefore indicates zero affirmative answers among
the items actually answered — either a *complete zero* (8 explicit ``False``)
or a *partial zero* (1–7 explicit ``False`` and 1–7 missing items).

Entry points
------------
- :func:`annotate_fies_coverage` (also re-exported as
  ``lsms_library.fies_item_coverage``): pure DataFrame helper that returns a
  copy of any ``Wave``, ``Country``, or ``Feature`` ``food_security`` frame
  with ``fies_answered_count``, ``fies_missing_count``, ``fies_is_partial``,
  and ``fies_zero_kind``.
- ``df.attrs['fies_coverage']``: per-wave coverage summary attached at read
  time in ``Country._finalize_result`` (including ``unanswered_dropped_rows``
  observed right before ``dropna(how='all')``) and carried across
  ``Feature('food_security')`` via ``feature._ATTRS_CARRIERS``.
- :func:`audit_ehcvm_fies_coverage`: source-backed EHCVM diagnostic over the
  12 EHCVM rounds joining raw Section 8A codes (``missing_codes=False``) and
  ``missing_codes_tier_a.yml`` (refusal vs unknown codes) to distinguish
  answered, refused, and unknown/blank cells and return wholly unanswered keyed
  source rows separately.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from . import local_tools
from .missing_codes import GENERATED_FILE, load_tier_a
from .paths import countries_root

__all__ = [
    "ATTRS_KEY",
    "EHCVM_FIES_ROUNDS",
    "FIES_ITEMS",
    "PARTIAL_SCORE_CONVENTION",
    "RAW_FIES_COLUMNS",
    "annotate_fies_coverage",
    "attach_fies_coverage",
    "audit_ehcvm_fies_coverage",
    "audit_fies_raw_frame",
    "count_unanswered_by_wave",
    "merge_attrs",
    "summarize_fies_coverage",
]

#: ``df.attrs`` key carrying per-wave FIES answered-item coverage summaries.
ATTRS_KEY = "fies_coverage"

#: The 8 canonical FAO FIES binary experience items, in canonical order.
FIES_ITEMS: tuple[str, ...] = (
    "Worried",
    "HealthyDiet",
    "FewFoods",
    "SkippedMeal",
    "AteLess",
    "RanOut",
    "Hungry",
    "WholeDay",
)

#: Raw EHCVM Section 8A item columns corresponding in order to :data:`FIES_ITEMS`.
RAW_FIES_COLUMNS: tuple[str, ...] = tuple(f"s08aq0{k}" for k in range(1, 9))

#: Short machine-readable tag for the FIES partial-score rule.
PARTIAL_SCORE_CONVENTION = "partial_affirmative_count"

#: The 12 EHCVM rounds covered by GH #2075, with their raw Section 8A files.
#: Burkina Faso 2021-22 combines both Panel (WB 6224) and Cross_Section
#: (WB 6277, CS_-prefixed households, GH #1276) in one round.
EHCVM_FIES_ROUNDS: tuple[tuple[str, str, tuple[tuple[str, str], ...]], ...] = (
    ("Benin", "2018-19", (("main", "Data/s08a_me_ben2018.dta"),)),
    ("Benin", "2021-22", (("main", "Data/s08a_me_ben2021.dta"),)),
    ("Burkina_Faso", "2018-19", (("main", "Data/s08a_me_bfa2018.dta"),)),
    (
        "Burkina_Faso",
        "2021-22",
        (
            ("Panel", "Data/Panel/s08a_me_bfa2021.dta"),
            ("Cross_Section", "Data/Cross_Section/s08a_me_bfa2021.dta"),
        ),
    ),
    ("Mali", "2018-19", (("main", "Data/s08a_me_mli2018.dta"),)),
    ("Mali", "2021-22", (("main", "Data/s08a_me_mli2021.dta"),)),
    ("Niger", "2018-19", (("main", "Data/s08a_me_ner2018.dta"),)),
    ("Niger", "2021-22", (("main", "Data/s08a_me_ner2021.dta"),)),
    ("Senegal", "2018-19", (("main", "Data/s08a_me_sen2018.dta"),)),
    ("Senegal", "2021-22", (("main", "Data/s08a_me_sen2021.dta"),)),
    ("CotedIvoire", "2021-22", (("main", "Data/s08a_me_civ2021.dta"),)),
    ("Togo", "2021-22", (("main", "Data/s08a_me_tgo2021.dta"),)),
)


def _has_fies_items(df: pd.DataFrame) -> bool:
    return isinstance(df, pd.DataFrame) and all(c in df.columns for c in FIES_ITEMS)


def _wave_labels_for(df: pd.DataFrame) -> pd.Series:
    if "t" in (df.index.names or ()):
        raw = df.index.get_level_values("t")
        vals = [("(no wave)" if pd.isna(v) else str(v)) for v in raw]
        return pd.Series(vals, index=df.index, dtype="object")
    return pd.Series(["(no wave)"] * len(df), index=df.index, dtype="object")


def annotate_fies_coverage(df: pd.DataFrame) -> pd.DataFrame:
    """Attach answered-item coverage columns onto a copy of a FIES frame.

    Works on any ``Wave``, ``Country``, or ``Feature`` ``food_security``
    DataFrame carrying the 8 canonical FIES boolean columns.  Never mutates
    *df*, never modifies any FIES item or ``FIES_score`` value, and never
    assigns ``FIES_score = 0`` when all 8 items are missing.

    Added columns
    -------------
    ``fies_answered_count`` : ``Int64``
        Number of non-missing binary items among the 8 FIES questions
        (``1..8`` on scored rows, ``0`` when all 8 are ``NA``).
    ``fies_missing_count`` : ``Int64``
        ``8 - fies_answered_count``.
    ``fies_is_partial`` : ``boolean``
        ``True`` whenever ``fies_answered_count < 8``.
    ``fies_zero_kind`` : ``string``
        One of ``'complete_zero'`` (8 answered, score 0),
        ``'partial_zero'`` (1–7 answered, score 0),
        ``'positive'`` (>=1 answered, score > 0), or
        ``'unanswered'`` (0 answered).
    """
    if not _has_fies_items(df):
        missing = [c for c in FIES_ITEMS if c not in df.columns]
        raise ValueError(
            f"annotate_fies_coverage requires the 8 FIES item columns; missing {missing}"
        )

    out = df.copy()
    out.attrs = dict(df.attrs)
    n_items = len(FIES_ITEMS)
    if out.empty:
        out["fies_answered_count"] = pd.Series(pd.array([], dtype="Int64"), index=out.index)
        out["fies_missing_count"] = pd.Series(pd.array([], dtype="Int64"), index=out.index)
        out["fies_is_partial"] = pd.Series(pd.array([], dtype="boolean"), index=out.index)
        out["fies_zero_kind"] = pd.Series(pd.array([], dtype="string"), index=out.index)
        return out

    items = out[list(FIES_ITEMS)]
    answered = items.notna().sum(axis=1).to_numpy(dtype=np.int64)
    missing = n_items - answered
    is_partial = answered < n_items

    if "FIES_score" in out.columns:
        score_num = pd.to_numeric(out["FIES_score"], errors="coerce").to_numpy(
            dtype=float, na_value=np.nan
        )
    else:
        yes_count = items.apply(lambda s: s.eq(True).fillna(False)).sum(axis=1).to_numpy(
            dtype=float
        )
        score_num = np.where(answered > 0, yes_count, np.nan)

    zero_kind = np.full(len(out), "positive", dtype=object)
    unanswered_mask = answered == 0
    is_zero = (answered > 0) & (score_num == 0)
    zero_kind[is_zero & (answered == n_items)] = "complete_zero"
    zero_kind[is_zero & (answered < n_items)] = "partial_zero"
    zero_kind[unanswered_mask] = "unanswered"

    out["fies_answered_count"] = pd.array(answered, dtype="Int64")
    out["fies_missing_count"] = pd.array(missing, dtype="Int64")
    out["fies_is_partial"] = pd.array(is_partial, dtype="boolean")
    out["fies_zero_kind"] = pd.array(zero_kind, dtype="string")
    return out


def count_unanswered_by_wave(df: pd.DataFrame) -> dict[str, int]:
    """Count all-NA FIES rows per wave immediately before ``dropna(how='all')``.

    Returns ``{}`` for frames lacking the 8 canonical FIES columns.
    """
    if not _has_fies_items(df) or df.empty:
        return {}
    all_na = df.isna().all(axis=1).to_numpy(dtype=bool)
    waves = _wave_labels_for(df)
    counts: dict[str, int] = {}
    for wave, pos in waves.groupby(waves, sort=False).indices.items():
        counts[str(wave)] = int(all_na[pos].sum())
    return counts


def summarize_fies_coverage(
    df: pd.DataFrame,
    *,
    unanswered_by_wave: Mapping[str, int] | None = None,
    waves: Iterable[str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Compute per-wave FIES answered-item coverage counts for *df*.

    Returns ``{wave: counts_dict}`` (or ``{}`` if *df* lacks the 8 canonical
    FIES item columns).  Waves present in *unanswered_by_wave* with zero
    surviving scored rows are still represented so wholly unanswered waves
    never disappear silently.
    """
    if not _has_fies_items(df):
        return {}
    allowed = None if waves is None else {str(w) for w in waves}
    unans_map = {
        str(w): int(n)
        for w, n in (unanswered_by_wave or {}).items()
        if allowed is None or str(w) in allowed
    }

    annotated = annotate_fies_coverage(df)
    wave_col = _wave_labels_for(annotated)
    by_wave: dict[str, dict[str, Any]] = {}

    if not annotated.empty:
        for wave, pos in wave_col.groupby(wave_col, sort=False).indices.items():
            w = str(wave)
            if allowed is not None and w not in allowed:
                continue
            ans = annotated["fies_answered_count"].iloc[pos].to_numpy(dtype=np.int64)
            kind = annotated["fies_zero_kind"].iloc[pos].to_numpy(dtype=object)
            scored_mask = ans > 0
            in_frame_unans = int((ans == 0).sum())
            dropped = unans_map.get(w, 0) + in_frame_unans
            scored = int(scored_mask.sum())
            complete = int((ans == len(FIES_ITEMS)).sum())
            partial = int((scored_mask & (ans < len(FIES_ITEMS))).sum())
            comp_zero = int((kind == "complete_zero").sum())
            part_zero = int((kind == "partial_zero").sum())
            one_ans_zero = int(((kind == "partial_zero") & (ans == 1)).sum())
            positive = int((kind == "positive").sum())
            by_wave[w] = {
                "keyed_rows": scored + dropped,
                "scored_rows": scored,
                "complete_rows": complete,
                "partial_rows": partial,
                "zero_score_rows": comp_zero + part_zero,
                "complete_zero_rows": comp_zero,
                "partial_zero_rows": part_zero,
                "single_answer_zero_rows": one_ans_zero,
                "positive_score_rows": positive,
                "unanswered_dropped_rows": dropped,
                "convention": PARTIAL_SCORE_CONVENTION,
            }

    for w, dropped in unans_map.items():
        if w not in by_wave and dropped > 0:
            by_wave[w] = {
                "keyed_rows": int(dropped),
                "scored_rows": 0,
                "complete_rows": 0,
                "partial_rows": 0,
                "zero_score_rows": 0,
                "complete_zero_rows": 0,
                "partial_zero_rows": 0,
                "single_answer_zero_rows": 0,
                "positive_score_rows": 0,
                "unanswered_dropped_rows": int(dropped),
                "convention": PARTIAL_SCORE_CONVENTION,
            }

    return by_wave


def attach_fies_coverage(
    df: pd.DataFrame,
    audited: pd.DataFrame | None = None,
    *,
    country: str,
    unanswered_by_wave: Mapping[str, int] | None = None,
    waves: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Attach ``df.attrs['fies_coverage']`` for ``Country._finalize_result``.

    Metadata only: adds no column, drops no row, mutates no value, and raises
    no warning.
    """
    target = df if audited is None else audited
    summary = summarize_fies_coverage(
        target, unanswered_by_wave=unanswered_by_wave, waves=waves
    )
    if summary:
        df.attrs[ATTRS_KEY] = {country: summary}
    return df


def merge_attrs(sources: Iterable[Any]) -> dict[str, Any]:
    """Union of per-country ``fies_coverage`` records for ``feature._ATTRS_CARRIERS``."""
    merged: dict[str, Any] = {}
    for src in sources:
        attrs = src.attrs if hasattr(src, "attrs") else src
        if not isinstance(attrs, Mapping):
            continue
        payload = attrs.get(ATTRS_KEY)
        if not isinstance(payload, Mapping):
            continue
        for country, record in payload.items():
            if isinstance(record, Mapping):
                merged[country] = {w: dict(c) for w, c in record.items()}
            else:
                merged[country] = record
    return merged


def _tier_a_codes_for_file(country: str, rel_file: str) -> tuple[frozenset[int], frozenset[int]]:
    """Read refusal and unknown numeric codes for ``s08aq01..08`` from tier-A YAML."""
    path = Path(countries_root()) / country / "_" / GENERATED_FILE
    refusal: set[int] = set()
    unknown: set[int] = set()
    if path.is_file():
        entries = load_tier_a(path)
        for col in RAW_FIES_COLUMNS:
            entry = entries.get((rel_file, col))
            if entry is None:
                continue
            for code, meanings in entry.codes.items():
                if isinstance(code, int):
                    if "refusal" in meanings:
                        refusal.add(code)
                    if "unknown" in meanings:
                        unknown.add(code)
    if not refusal:
        refusal.add(99)
    if not unknown:
        unknown.add(98)
    return frozenset(refusal), frozenset(unknown)


def audit_fies_raw_frame(
    raw_df: pd.DataFrame,
    *,
    country: str,
    wave: str,
    component: str = "main",
    refusal_codes: Iterable[int] = (99,),
    unknown_codes: Iterable[int] = (98,),
    item_columns: Iterable[str] = RAW_FIES_COLUMNS,
    key_columns: tuple[str, str] = ("grappe", "menage"),
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    """Classify one raw EHCVM Section 8A frame into scored and unanswered rows.

    Pure helper usable both on held L1 Stata frames (``convert_categoricals=False,
    missing_codes=False``) and on synthetic test frames.

    Returns ``(scored_rows, unanswered_rows, summary)``.  Wholly unanswered
    keyed rows (``n_answered == 0``) always carry ``FIES_score = pd.NA`` and
    are never assigned ``0``.
    """
    cols = [c.lower() for c in item_columns]
    k0, k1 = key_columns[0].lower(), key_columns[1].lower()
    df = raw_df.rename(columns=str.lower).reset_index(drop=True)
    missing_cols = [c for c in (*cols, k0, k1) if c not in df.columns]
    if missing_cols:
        raise ValueError(f"{country} {wave} ({component}): missing columns {missing_cols}")

    keyed_mask = df[k0].notna() & df[k1].notna()
    unkeyed_dropped = int((~keyed_mask).sum())
    keyed = df.loc[keyed_mask].reset_index(drop=True)

    ref_set = {float(c) for c in refusal_codes}
    unk_set = {float(c) for c in unknown_codes}
    mat = keyed[cols].apply(pd.to_numeric, errors="coerce")

    is_yes = mat.eq(1)
    is_no = mat.eq(2)
    is_ans = is_yes | is_no
    is_ref = mat.isin(ref_set)
    is_dk = mat.isin(unk_set)
    is_blank = mat.isna()

    n_yes = is_yes.sum(axis=1).to_numpy(dtype=np.int64)
    n_no = is_no.sum(axis=1).to_numpy(dtype=np.int64)
    n_ans = is_ans.sum(axis=1).to_numpy(dtype=np.int64)
    n_missing = len(cols) - n_ans
    n_ref = is_ref.sum(axis=1).to_numpy(dtype=np.int64)
    n_dk = is_dk.sum(axis=1).to_numpy(dtype=np.int64)
    n_blank = is_blank.sum(axis=1).to_numpy(dtype=np.int64)
    n_dk_or_other = n_missing - n_ref

    scored_mask = n_ans > 0
    unans_mask = ~scored_mask

    fies_score = pd.array(
        [int(y) if ok else pd.NA for y, ok in zip(n_yes, scored_mask)],
        dtype="Int64",
    )
    zero_kind = np.full(len(keyed), "positive", dtype=object)
    zero_mask = scored_mask & (n_yes == 0)
    zero_kind[zero_mask & (n_ans == len(cols))] = "complete_zero"
    zero_kind[zero_mask & (n_ans < len(cols))] = "partial_zero"
    zero_kind[unans_mask] = "unanswered"

    base = pd.DataFrame(
        {
            "country": pd.Series([country] * len(keyed), dtype="string"),
            "t": pd.Series([wave] * len(keyed), dtype="string"),
            "component": pd.Series([component] * len(keyed), dtype="string"),
            "grappe": pd.to_numeric(keyed[k0], errors="coerce").astype("Int64"),
            "menage": pd.to_numeric(keyed[k1], errors="coerce").astype("Int64"),
            "n_answered": pd.array(n_ans, dtype="Int64"),
            "n_missing": pd.array(n_missing, dtype="Int64"),
            "n_yes": pd.array(n_yes, dtype="Int64"),
            "n_no": pd.array(n_no, dtype="Int64"),
            "n_refused": pd.array(n_ref, dtype="Int64"),
            "n_dont_know": pd.array(n_dk, dtype="Int64"),
            "n_blank": pd.array(n_blank, dtype="Int64"),
            "n_dont_know_or_other_missing": pd.array(n_dk_or_other, dtype="Int64"),
            "FIES_score": fies_score,
            "fies_is_partial": pd.array(n_ans < len(cols), dtype="boolean"),
            "fies_zero_kind": pd.array(zero_kind, dtype="string"),
        }
    )

    scored_rows = base.loc[scored_mask].reset_index(drop=True)
    unanswered_rows = base.loc[unans_mask].reset_index(drop=True)
    if len(unanswered_rows):
        u_ref = unanswered_rows["n_refused"].to_numpy(dtype=np.int64)
        u_dk = unanswered_rows["n_dont_know"].to_numpy(dtype=np.int64)
        u_blank = unanswered_rows["n_blank"].to_numpy(dtype=np.int64)
        all_ref = u_ref == len(cols)
        all_unk = u_dk == len(cols)
        all_blank = u_blank == len(cols)
        ukind = np.full(len(unanswered_rows), "mixed_nonresponse", dtype=object)
        ukind[all_ref] = "all_refused"
        ukind[all_unk] = "all_unknown"
        ukind[all_blank] = "all_blank"
        unanswered_rows["all_refused"] = pd.array(all_ref, dtype="boolean")
        unanswered_rows["all_unknown"] = pd.array(all_unk, dtype="boolean")
        unanswered_rows["all_blank"] = pd.array(all_blank, dtype="boolean")
        unanswered_rows["unanswered_kind"] = pd.array(ukind, dtype="string")
    else:
        unanswered_rows["all_refused"] = pd.array([], dtype="boolean")
        unanswered_rows["all_unknown"] = pd.array([], dtype="boolean")
        unanswered_rows["all_blank"] = pd.array([], dtype="boolean")
        unanswered_rows["unanswered_kind"] = pd.array([], dtype="string")

    comp_zero = int((zero_mask & (n_ans == len(cols))).sum())
    part_zero = int((zero_mask & (n_ans < len(cols))).sum())
    part_zero_ref = int((zero_mask & (n_ans < len(cols)) & (n_ref > 0)).sum())
    one_ans_zero = int((zero_mask & (n_ans == 1)).sum())
    summary = {
        "country": country,
        "wave": wave,
        "component": component,
        "raw_rows": int(len(df)),
        "unkeyed_dropped": unkeyed_dropped,
        "keyed_rows": int(len(keyed)),
        "scored_rows": int(scored_mask.sum()),
        "complete_rows": int((scored_mask & (n_ans == len(cols))).sum()),
        "partial_rows": int((scored_mask & (n_ans < len(cols))).sum()),
        "zero_score_rows": comp_zero + part_zero,
        "complete_zero_rows": comp_zero,
        "partial_zero_rows": part_zero,
        "partial_zero_with_refusal": part_zero_ref,
        "single_answer_zero_rows": one_ans_zero,
        "positive_score_rows": int((scored_mask & (n_yes > 0)).sum()),
        "unanswered_rows": int(unans_mask.sum()),
        "all_refused_rows": int(unanswered_rows["all_refused"].sum()),
        "all_unknown_rows": int(unanswered_rows["all_unknown"].sum()),
        "all_blank_rows": int(unanswered_rows["all_blank"].sum()),
        "mixed_nonresponse_rows": int(
            (unanswered_rows["unanswered_kind"] == "mixed_nonresponse").sum()
        ),
        "refusal_cells": int(is_ref.to_numpy().sum()),
        "unknown_cells": int(is_dk.to_numpy().sum()),
    }
    return scored_rows, unanswered_rows, summary


def _normalize_filter(value: str | Iterable[str] | None) -> set[str] | None:
    if value is None:
        return None
    if isinstance(value, str):
        return {value}
    return {str(v) for v in value}


def audit_ehcvm_fies_coverage(
    country: str | Iterable[str] | None = None,
    waves: str | Iterable[str] | None = None,
    *,
    verify_served: bool = True,
) -> dict[str, Any]:
    """Run the source-backed EHCVM Section 8A FIES coverage diagnostic.

    Reads the held Section 8A Stata files for the 12 EHCVM rounds (or the
    requested *country* / *waves* subset) through sanctioned
    ``local_tools.get_dataframe(..., convert_categoricals=False,
    missing_codes=False)`` alongside each country's ``missing_codes_tier_a.yml``
    refusal/unknown dictionary.

    When *verify_served* is ``True``, also cross-checks each round against
    ``Country(c)[w].food_security()`` (preserving all served values) to confirm
    exact agreement on keyed row count, scored row count after
    ``dropna(how='all')``, partial count, zero-score breakdown, and single-item
    zero count.

    Returns a dict with keys:
    - ``by_round``: per-round summary DataFrame (12 rows for full EHCVM sweep)
    - ``by_component``: per-component summary DataFrame (splits Burkina Faso
      2021-22 into ``Panel`` and ``Cross_Section``)
    - ``scored_rows``: row-level scored household-rounds with ``n_answered``,
      ``n_refused``, ``n_dont_know_or_other_missing``, ``FIES_score``,
      ``fies_is_partial``, and ``fies_zero_kind``
    - ``unanswered_rows``: separate DataFrame of wholly unanswered keyed source
      rows (``n_answered == 0``, ``FIES_score = <NA>``), tagging ``all_refused``,
      ``all_unknown``, ``all_blank``, and ``unanswered_kind``
    - ``totals``: aggregate counts dict across all audited rounds
    - ``convention``: :data:`PARTIAL_SCORE_CONVENTION`
    """
    from .country import Country

    c_filter = _normalize_filter(country)
    w_filter = _normalize_filter(waves)
    selected = [
        (c, w, comps)
        for c, w, comps in EHCVM_FIES_ROUNDS
        if (c_filter is None or c in c_filter) and (w_filter is None or w in w_filter)
    ]
    if not selected:
        raise ValueError(
            f"No EHCVM FIES rounds matched country={country!r}, waves={waves!r}"
        )

    round_records: list[dict[str, Any]] = []
    comp_records: list[dict[str, Any]] = []
    scored_parts: list[pd.DataFrame] = []
    unans_parts: list[pd.DataFrame] = []

    sum_keys = (
        "raw_rows",
        "unkeyed_dropped",
        "keyed_rows",
        "scored_rows",
        "complete_rows",
        "partial_rows",
        "zero_score_rows",
        "complete_zero_rows",
        "partial_zero_rows",
        "partial_zero_with_refusal",
        "single_answer_zero_rows",
        "positive_score_rows",
        "unanswered_rows",
        "all_refused_rows",
        "all_unknown_rows",
        "all_blank_rows",
        "mixed_nonresponse_rows",
        "refusal_cells",
        "unknown_cells",
    )

    for c, w, comps in selected:
        round_comp_recs = []
        for comp_name, rel in comps:
            path = Path(countries_root()) / c / w / rel
            raw = local_tools.get_dataframe(
                path, convert_categoricals=False, missing_codes=False
            )
            ref_codes, unk_codes = _tier_a_codes_for_file(c, f"{w}/{rel}")
            s_df, u_df, rec = audit_fies_raw_frame(
                raw,
                country=c,
                wave=w,
                component=comp_name,
                refusal_codes=ref_codes,
                unknown_codes=unk_codes,
            )
            scored_parts.append(s_df)
            unans_parts.append(u_df)
            comp_records.append(rec)
            round_comp_recs.append(rec)

        rrec: dict[str, Any] = {
            "country": c,
            "wave": w,
            "components": "+".join(name for name, _ in comps),
        }
        for k in sum_keys:
            rrec[k] = sum(int(x[k]) for x in round_comp_recs)

        if verify_served:
            wdf = Country(c, preload_panel_ids=False)[w].food_security()
            w_dropped = count_unanswered_by_wave(wdf).get(w, 0)
            w_scored = wdf.dropna(how="all")
            w_sum = summarize_fies_coverage(
                w_scored, unanswered_by_wave={w: w_dropped}
            ).get(w, {})
            checks = {
                "keyed_rows": (len(wdf), rrec["keyed_rows"]),
                "scored_rows": (w_sum.get("scored_rows", 0), rrec["scored_rows"]),
                "partial_rows": (w_sum.get("partial_rows", 0), rrec["partial_rows"]),
                "zero_score_rows": (
                    w_sum.get("zero_score_rows", 0),
                    rrec["zero_score_rows"],
                ),
                "complete_zero_rows": (
                    w_sum.get("complete_zero_rows", 0),
                    rrec["complete_zero_rows"],
                ),
                "partial_zero_rows": (
                    w_sum.get("partial_zero_rows", 0),
                    rrec["partial_zero_rows"],
                ),
                "single_answer_zero_rows": (
                    w_sum.get("single_answer_zero_rows", 0),
                    rrec["single_answer_zero_rows"],
                ),
                "unanswered_rows": (
                    w_sum.get("unanswered_dropped_rows", 0),
                    rrec["unanswered_rows"],
                ),
            }
            mismatches = {k: v for k, v in checks.items() if v[0] != v[1]}
            if mismatches:
                raise AssertionError(
                    f"{c} {w}: served Wave.food_security() disagrees with raw "
                    f"Section 8A counts: {mismatches}"
                )
            rrec["served_verified"] = True
        else:
            rrec["served_verified"] = False

        round_records.append(rrec)

    by_round = pd.DataFrame(round_records)
    by_component = pd.DataFrame(comp_records)
    scored_rows = pd.concat(scored_parts, ignore_index=True)
    unanswered_rows = pd.concat(unans_parts, ignore_index=True)
    totals = {k: int(by_round[k].sum()) for k in sum_keys}
    totals["rounds"] = int(len(by_round))

    return {
        "by_round": by_round,
        "by_component": by_component,
        "scored_rows": scored_rows,
        "unanswered_rows": unanswered_rows,
        "totals": totals,
        "convention": PARTIAL_SCORE_CONVENTION,
    }
