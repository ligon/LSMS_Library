"""Read-only audit of EthiopiaRHS 1994a-1997 food unit codes (GH #1061).

Three parts, none of which edits ``EthiopiaRHS/_/categorical_mapping.org``
(``harmonize_unit``) or a cache:

1. **1994a codes.** Compares every unit code in ``food1.dta`` with that file's own
   labels, ``food4.dta``'s labels, ``Codeunit1unit1234.SPS`` and the active
   ``harmonize_unit``.  238 rows (236 after the collapse) carry one of seven codes
   that the file labels differently from the served 1997 name; 54 more carry a code
   the file does not label and the SPS script moves.  The SPS script is written for
   ``q16_5d`` (Part I, Section 6), not for the food module's ``q36_*`` columns, and it
   disagrees with ``food1.dta`` on ``40`` (``MENELIK``).
2. **1994b and 1995 codes above 31.** Neither file labels them.  Compares code
   frequencies, village and item profiles and unit prices with 1997's.  These are
   comparisons on selected codes from the same rows, not separate tests, and one of
   them uses a hand-set ``40 -> 100``.  They support a common scheme on those codes.
   They do not establish the coding of every code or row.
3. **Sensitivity.** Rebuilds ``1994a`` from ``food1.dta`` under an overlaid code map and
   compares ``food_kg_factors``, ``food_quantities(units='kgs')`` and
   ``food_prices(units='kgvalue')``.  The differences show what depends on the labels.
   No physical weight is checked.

:func:`compare_raw_vs_processed_units` is a tool for the raw archive files.  They are
not held here, so :func:`audit_erhs_1994_unit_scheme` does not call it.

**Zero-mutation / zero-cache-hash contract:** this module is intentionally NOT
imported by ``lsms_library/__init__.py``, ``country.py``, ``transformations.py``,
``ethiopiarhs.py``, or any wave ``mapping.py``.  All held-data reads use
sanctioned helpers (:func:`lsms_library.local_tools.get_dataframe`,
:func:`lsms_library.local_tools.df_from_orgfile`,
:func:`lsms_library.missing_codes.read_value_labels`) via
:func:`lsms_library.paths.countries_root`.
"""
from __future__ import annotations

import importlib.util
import re
import warnings
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from lsms_library import local_tools, transformations as T
from lsms_library.missing_codes import read_value_labels
from lsms_library.paths import countries_root


FOOD_WAVES: tuple[str, ...] = ("1989", "1994a", "1994b", "1995", "1997")
CODED_FOOD_WAVES: tuple[str, ...] = ("1994a", "1994b", "1995", "1997")

WAVE_FOOD_FILES: dict[str, tuple[str, str, str]] = {
    # wave: (filename, item_col, hh_col)
    "1994a": ("food1.dta", "q36_1b", "q5"),
    "1994b": ("food2.dta", "q36_1b", "q2"),
    "1995": ("food3.dta", "q36_1b", "q2"),
    "1997": ("food4.dta", "q36_1", "q1d"),
}

WAVE_SECONDARY_UNIT_COLS: dict[str, tuple[str, ...]] = {
    "1994a": ("q36_14b", "q36_16b"),
    "1994b": ("q36_12b", "q36_14b"),
    "1995": ("q36_12b", "q36_14b"),
    "1997": ("q36_12b", "q36_14b"),
}

#: The 7 codes whose 1994a food1.dta value labels contradict 1997 food4.dta (GH #1061).
LABELLED_COLLISION_CODES_1994A: tuple[int, ...] = (40, 76, 80, 81, 82, 85, 86)

#: Unlabelled 1994a codes recoded by Codeunit1unit1234.SPS that also collide with
#: 1997 labels in harmonize_unit (code 37 is also recoded by SPS to 108, but is
#: unlisted in harmonize_unit so it stays raw '37').
UNLABELLED_SPS_COLLISION_CODES_1994A: tuple[int, ...] = (41, 67, 69, 72, 73, 74, 75)

#: Codes 32..36, 38 and 39: frequent in 1994a, and moved to 40+ by Codeunit1unit1234.SPS.
R1_EXCLUSIVE_CODES: tuple[int, ...] = (32, 33, 34, 35, 36, 38, 39)

#: Codes >= 40 with no 1994a row that are frequent in 1997.
UNIFIED_EXCLUSIVE_HIGH_CODES: tuple[int, ...] = (
    43, 51, 52, 53, 54, 55, 65, 66, 70, 77, 79, 95,
)

#: Counterfactual 1994a overrides using literal food1.dta title-cased labels.
COUNTERFACTUAL_1994A_SEVEN_LITERAL: dict[int, str] = {
    40: "Menelik",
    76: "Sifet",
    80: "Folle",
    81: "Jebena",
    82: "Weket",
    85: "Sale",
    86: "Tchibit",
}

#: Counterfactual 1994a overrides aligning the 7 labelled codes with existing
#: harmonize_unit Preferred Label spellings where the same physical unit exists
#: in 1994b-1997 (40->Minilik, 81->Kettle/Jebena/Pot, 82->Woket, 85->Sale) and
#: introducing new labels only for R1-only units (76->Sifet, 80->Folle, 86->Tchibit).
COUNTERFACTUAL_1994A_SEVEN_CANONICAL: dict[int, str] = {
    40: "Minilik",
    76: "Sifet",
    80: "Folle",
    81: "Kettle/Jebena/Pot",
    82: "Woket",
    85: "Sale",
    86: "Tchibit",
}

#: Extended counterfactual: canonical 7-code fix plus unlabelled SPS-recoded
#: collisions (73->Gebete/Buchu, 75->Bere'lei, and 41/67/69/72/74 left as raw
#: integer codes rather than mislabelled with 1997 names).
COUNTERFACTUAL_1994A_FULL_R1_COLLISIONS: dict[int, str] = {
    **COUNTERFACTUAL_1994A_SEVEN_CANONICAL,
    73: "Gebete/Buchu",
    75: "Bere'lei",
    41: "41",
    67: "67",
    69: "69",
    72: "72",
    74: "74",
}

_RECODE_BLOCK_RE = re.compile(
    r"RECODE\s+(?P<var>[A-Za-z_]\w*)(?P<body>.*?)(?:INTO\s+(?P<target>[A-Za-z_]\w*))?\s*\.",
    re.IGNORECASE | re.DOTALL,
)
_RECODE_PAIR_RE = re.compile(r"\(\s*(-?\d+)\s*=\s*(-?\d+)\s*\)")


def _load_erhs_module():
    """Load EthiopiaRHS/_/ethiopiarhs.py without polluting sys.modules."""
    path = countries_root() / "EthiopiaRHS" / "_" / "ethiopiarhs.py"
    spec = importlib.util.spec_from_file_location("_erhs_1061_runtime_ref", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _norm_label(label: Any) -> str:
    """Normalize a unit label for loose spelling comparison."""
    if label is None or (isinstance(label, float) and np.isnan(label)):
        return ""
    return re.sub(r"[^a-z0-9]+", "", str(label).strip().lower())


def parse_sps_recode(text: str) -> dict[str, Any]:
    """Parse an SPSS ``RECODE`` script (e.g. ``Codeunit1unit1234.SPS``).

    Returns a dict with ``source_var``, ``target_var`` (same as ``source_var``
    when ``INTO`` is omitted), ``mapping`` (``{old_code: new_code}``), and
    ``n_pairs``.  Raises :class:`ValueError` if no ``RECODE`` block or no
    numeric ``(old=new)`` pairs are found, or if a source code is mapped twice
    to different targets.

    It reads one form only: a single ``RECODE`` of one variable whose clauses are all
    integer pairs, as in every held ``Code*.SPS``.  A second ``RECODE``, a range, ``ELSE``,
    ``SYSMIS`` or several variables is refused, so nothing is skipped in silence.
    """
    n_recode = len(re.findall(r"\bRECODE\b", text, flags=re.IGNORECASE))
    if n_recode > 1:
        raise ValueError(f"{n_recode} RECODE statements; this parser reads a single one.")
    match = _RECODE_BLOCK_RE.search(text)
    if match is None:
        raise ValueError("No SPSS RECODE statement found in input text.")
    source_var = match.group("var")
    target_var = match.group("target") or source_var
    body = match.group("body")
    pairs = _RECODE_PAIR_RE.findall(body)
    unread = _RECODE_PAIR_RE.sub("", body).strip()
    if unread:
        raise ValueError(f"RECODE clause not understood for {source_var!r}: {unread[:80]!r}")
    if not pairs:
        raise ValueError(f"SPSS RECODE for {source_var!r} contained no (old=new) pairs.")
    mapping: dict[int, int] = {}
    for old_s, new_s in pairs:
        old_c, new_c = int(old_s), int(new_s)
        if old_c in mapping and mapping[old_c] != new_c:
            raise ValueError(
                f"Conflicting RECODE entries for {old_c}: {mapping[old_c]} vs {new_c}"
            )
        mapping[old_c] = new_c
    return {
        "source_var": source_var,
        "target_var": target_var,
        "mapping": mapping,
        "n_pairs": len(mapping),
    }


def _resolve_doc_blob(rel_path: str | Path) -> Path | None:
    """Resolve a held DVC-tracked doc path under EthiopiaRHS to its L1 blob."""
    target = countries_root() / "EthiopiaRHS" / Path(rel_path)
    local_tools._ensure_dvc_pulled(target)
    cached = local_tools._dvc_cache_path(target)
    if cached is not None and cached.exists():
        return cached
    return None


def load_sps_crosswalk(filename: str = "Codeunit1unit1234.SPS", wave: str = "1994a") -> dict[str, Any]:
    """Read and parse a held SPSS unit-recode file from ``EthiopiaRHS/<wave>/Documentation/``."""
    blob = _resolve_doc_blob(Path(wave) / "Documentation" / filename)
    if blob is None:
        raise FileNotFoundError(
            f"Held SPS file not found in workspace or L1 cache: EthiopiaRHS/{wave}/Documentation/{filename}"
        )
    text = blob.read_text(encoding="utf-8", errors="replace")
    parsed = parse_sps_recode(text)
    parsed["filename"] = filename
    return parsed


def melt_raw_erhs_food(
    raw_df: pd.DataFrame,
    *,
    item_col: str,
    hh_col: str,
    food_map: Mapping[int, str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Melt a wide ERHS ``food{1..4}.dta`` frame into measured food-unit rows.

    Returns ``(raw_measured, deduped, collapsed)``:
    - ``raw_measured``: all rows with positive ``Quantity`` or ``Expenditure``
      and non-null ``(q1c, hh, item_code)``.
    - ``deduped``: after ``_drop_double_punched``-equivalent deduplication on
      ``(q1c, hh, item, unit_code, s, qty, exp)``.
    - ``collapsed``: after additive collapse on ``(q1c, hh, item, unit_code, s)``
      mirroring ``Country.food_acquired()``.
    """
    required = {"q1c", hh_col, item_col, "q36_2a", "q36_2b", "q36_2c",
                "q36_3a", "q36_3b", "q36_4a", "q36_4b"}
    missing = required - set(raw_df.columns)
    if missing:
        raise ValueError(f"raw_df missing required columns: {sorted(missing)}")

    specs = (
        ("purchased", "q36_2a", "q36_2b", "q36_2c"),
        ("produced", "q36_3a", "q36_3b", None),
        ("inkind", "q36_4a", "q36_4b", None),
    )
    parts = []
    for source, q_col, u_col, e_col in specs:
        qty = pd.to_numeric(raw_df[q_col], errors="coerce")
        exp = (
            pd.to_numeric(raw_df[e_col], errors="coerce")
            if e_col is not None
            else pd.Series(np.nan, index=raw_df.index, dtype="float64")
        )
        sub = pd.DataFrame({
            "q1c": pd.to_numeric(raw_df["q1c"], errors="coerce"),
            "hh": pd.to_numeric(raw_df[hh_col], errors="coerce"),
            "item_code": pd.to_numeric(raw_df[item_col], errors="coerce"),
            "unit_code": pd.to_numeric(raw_df[u_col], errors="coerce"),
            "s": source,
            "qty": qty,
            "exp": exp,
        })
        keep = (sub["qty"].fillna(0) > 0) | (sub["exp"].fillna(0) > 0)
        sub = sub[keep & sub["q1c"].notna() & sub["hh"].notna() & sub["item_code"].notna()].copy()
        if food_map is not None:
            sub["item"] = sub["item_code"].map(
                lambda x: food_map.get(int(x), str(int(x)))
            )
        else:
            sub["item"] = sub["item_code"].astype(int).astype(str)
        sub["unit_price"] = np.where(
            (sub["qty"] > 0) & (sub["exp"] > 0), sub["exp"] / sub["qty"], np.nan
        )
        parts.append(sub)

    raw_measured = pd.concat(parts, ignore_index=True)
    deduped = raw_measured.drop_duplicates(
        subset=["q1c", "hh", "item", "unit_code", "s", "qty", "exp"]
    ).copy()
    collapsed = (
        deduped.groupby(["q1c", "hh", "item", "unit_code", "s"], dropna=False)[["qty", "exp"]]
        .sum(min_count=1)
        .reset_index()
    )
    return raw_measured, deduped, collapsed


def _classify_1994a_code(
    code: int,
    food1_label: str | None,
    food4_label: str | None,
    sps_target: int | None,
    harm_label: str | None,
) -> str:
    """Classify one 1994a unit code against the active ``harmonize_unit`` and the SPS script.

    ``labelled_collision`` needs three things now true: food1 labels the code, food4
    labels it differently, and ``harmonize_unit`` still serves food4's name.  Once the
    mapping serves another name the code reads ``labelled_remapped``.
    """
    if code <= 30:
        return "core_1_30_shared"
    if code == 31:
        return "r1_other_unlisted"
    if food1_label is not None and harm_label is not None:
        # Spelling variants of one unit (48/49/50/58/59) differ too, but the SPS script
        # leaves them alone; so a differing label counts only on a listed or moved code.
        suspect = code in LABELLED_COLLISION_CODES_1994A or sps_target is not None
        if suspect and food4_label is None:
            return "labelled_no_1997_label"
        if suspect and _norm_label(food1_label) != _norm_label(food4_label):
            if _norm_label(harm_label) == _norm_label(food4_label):
                return "labelled_collision"
            return "labelled_remapped"
        if sps_target is not None:
            return "r1_only_harmonized"
        return "shared_high_code"
    if food1_label is None and sps_target is not None:
        if harm_label is not None:
            return "unlabelled_sps_collision"
        return "unlabelled_sps_unlisted"
    if harm_label is not None:
        return "unlabelled_shared_high_code"
    return "unlabelled_unlisted"


def audit_1994a_unit_codes(
    raw_measured: pd.DataFrame,
    deduped: pd.DataFrame,
    collapsed: pd.DataFrame,
    *,
    food1_labels: Mapping[int, str],
    food4_labels: Mapping[int, str],
    sps_map: Mapping[int, int],
    harmonize_unit_map: Mapping[int, str],
) -> dict[str, Any]:
    """Reconcile every unit code present in 1994a against food1/food4/SPS/harmonize_unit.

    Returns aggregate per-code records and summary counters (no household IDs).
    """
    codes = sorted(int(c) for c in deduped["unit_code"].dropna().unique())
    records: list[dict[str, Any]] = []
    for code in codes:
        m_raw = raw_measured["unit_code"] == code
        m_ded = deduped["unit_code"] == code
        m_col = collapsed["unit_code"] == code
        sub = deduped.loc[m_ded]
        l1 = food1_labels.get(code)
        l4_same = food4_labels.get(code)
        sps_tgt = sps_map.get(code)
        l4_sps = food4_labels.get(sps_tgt) if sps_tgt is not None else None
        hu = harmonize_unit_map.get(code)
        status = _classify_1994a_code(code, l1, l4_same, sps_tgt, hu)
        priced = sub["unit_price"].dropna()
        src_counts = {str(k): int(v) for k, v in sub["s"].value_counts().items()}
        top_items = [(str(k), int(v)) for k, v in sub["item"].value_counts().head(4).items()]
        top_pas = [(int(k), int(v)) for k, v in sub["q1c"].value_counts().head(4).items()]
        records.append({
            "code": code,
            "raw_rows": int(m_raw.sum()),
            "deduped_rows": int(m_ded.sum()),
            "collapsed_rows": int(m_col.sum()),
            "priced_rows": int(len(priced)),
            "expenditure_sum": float(sub["exp"].sum()),
            "median_unit_price": float(priced.median()) if len(priced) else float("nan"),
            "sources": src_counts,
            "food1_label": l1,
            "food4_label_at_same_code": l4_same,
            "harmonize_unit_current": hu,
            "sps_target": sps_tgt,
            "food4_label_at_sps_target": l4_sps,
            "status": status,
            "top_items": top_items,
            "top_pas": top_pas,
        })

    by_status: dict[str, dict[str, Any]] = {}
    for rec in records:
        st = rec["status"]
        slot = by_status.setdefault(
            st,
            {"n_codes": 0, "codes": [], "raw_rows": 0, "deduped_rows": 0, "collapsed_rows": 0, "expenditure_sum": 0.0},
        )
        slot["n_codes"] += 1
        slot["codes"].append(rec["code"])
        slot["raw_rows"] += rec["raw_rows"]
        slot["deduped_rows"] += rec["deduped_rows"]
        slot["collapsed_rows"] += rec["collapsed_rows"]
        slot["expenditure_sum"] += rec["expenditure_sum"]

    labelled_collisions = [r for r in records if r["status"] == "labelled_collision"]
    unlabelled_sps_collisions = [r for r in records if r["status"] == "unlabelled_sps_collision"]

    # Check the 40/41 MENELIK/Minilik discrepancy between food1.dta and Codeunit1unit1234.SPS
    sps_40_discrepancy = {
        "food1_label_40": food1_labels.get(40),
        "food1_label_41": food1_labels.get(41),
        "sps_40_target": sps_map.get(40),
        "food4_label_at_sps_40_target": food4_labels.get(sps_map[40]) if 40 in sps_map else None,
        "sps_41_target": sps_map.get(41),
        "food4_label_at_sps_41_target": food4_labels.get(sps_map[41]) if 41 in sps_map else None,
        "has_menelik_shift": (
            _norm_label(food1_labels.get(40)) == "menelik"
            and sps_map.get(40) != 100
            and sps_map.get(41) == 100
            and _norm_label(food4_labels.get(100)) == "minilik"
        ),
    }

    return {
        "n_codes_total": len(records),
        "n_codes_ge_31": sum(1 for r in records if r["code"] >= 31),
        "n_missing_unit_rows_deduped": int(deduped["unit_code"].isna().sum()),
        "records": records,
        "by_status": by_status,
        "labelled_collisions": {
            "codes": [r["code"] for r in labelled_collisions],
            "raw_rows": sum(r["raw_rows"] for r in labelled_collisions),
            "deduped_rows": sum(r["deduped_rows"] for r in labelled_collisions),
            "collapsed_rows": sum(r["collapsed_rows"] for r in labelled_collisions),
            "expenditure_sum": sum(r["expenditure_sum"] for r in labelled_collisions),
            "by_code_deduped": {r["code"]: r["deduped_rows"] for r in labelled_collisions},
            "by_code_collapsed": {r["code"]: r["collapsed_rows"] for r in labelled_collisions},
        },
        "unlabelled_sps_collisions": {
            "codes": [r["code"] for r in unlabelled_sps_collisions],
            "raw_rows": sum(r["raw_rows"] for r in unlabelled_sps_collisions),
            "deduped_rows": sum(r["deduped_rows"] for r in unlabelled_sps_collisions),
            "collapsed_rows": sum(r["collapsed_rows"] for r in unlabelled_sps_collisions),
            "expenditure_sum": sum(r["expenditure_sum"] for r in unlabelled_sps_collisions),
            "by_code_deduped": {r["code"]: r["deduped_rows"] for r in unlabelled_sps_collisions},
        },
        "sps_40_41_discrepancy": sps_40_discrepancy,
    }


def compare_raw_vs_processed_units(
    raw_df: pd.DataFrame,
    processed_df: pd.DataFrame,
    *,
    key_cols: Sequence[str],
    unit_cols: Sequence[str] = ("q36_2b", "q36_3b", "q36_4b"),
    sps_map: Mapping[int, int] | None = None,
) -> dict[str, Any]:
    """Compare raw Part-3 food module unit codes row-by-row against processed ``food*.dta``.

    Matches rows on ``key_cols`` plus occurrence index within each key (to stay
    order-stable on repeated item lines without emitting household IDs) and
    counts, across all paired non-null unit entries:
    - ``n_identical``: ``processed_code == raw_code``
    - ``n_sps_recoded``: ``raw_code in sps_map`` and ``processed_code == sps_map[raw_code]``
      (with ``processed_code != raw_code``)
    - ``n_sps_eligible_raw``: pairs where ``raw_code in sps_map`` and ``sps_map[raw_code] != raw_code``
    - ``n_sps_eligible_unchanged``: SPS-eligible rows left at ``raw_code``
    - ``n_other_diff``: pairs that differ in a way not explained by ``sps_map``
    - ``verdict``: ``'sps_recoded'``, ``'untouched'``, ``'partially_recoded'``,
      ``'divergent'``, or ``'indeterminate'`` when no pair carries a code ``sps_map``
      moves and nothing else differs: such a comparison cannot tell the two apart.

    The verdict covers the paired entries only.  ``complete`` is False when a row is
    unmatched or has no usable key, or a unit is recorded on one side only; the counts
    say which.  Repeated keys are paired in file order, which is an assumption.
    """
    sps = dict(sps_map or {})
    missing_raw = (set(key_cols) | set(unit_cols)) - set(raw_df.columns)
    missing_proc = (set(key_cols) | set(unit_cols)) - set(processed_df.columns)
    if missing_raw:
        raise ValueError(f"raw_df missing columns: {sorted(missing_raw)}")
    if missing_proc:
        raise ValueError(f"processed_df missing columns: {sorted(missing_proc)}")

    def _with_occ(df: pd.DataFrame) -> pd.DataFrame:
        out = df[list(key_cols) + list(unit_cols)].copy()
        for c in key_cols:
            out[c] = pd.to_numeric(out[c], errors="coerce")
        for c in unit_cols:
            out[c] = pd.to_numeric(out[c], errors="coerce")
            if (out[c].dropna() % 1 != 0).any():
                raise ValueError(f"non-integer unit code in {c}")
        out = out.dropna(subset=list(key_cols)).copy()
        out["_occ"] = out.groupby(list(key_cols), sort=False).cumcount()
        return out

    left = _with_occ(raw_df)
    right = _with_occ(processed_df)
    merged = left.merge(
        right,
        on=[*key_cols, "_occ"],
        how="outer",
        suffixes=("_raw", "_proc"),
        validate="one_to_one",
        indicator=True,
    )
    n_raw_only = int((merged["_merge"] == "left_only").sum())
    n_proc_only = int((merged["_merge"] == "right_only").sum())
    n_no_key = len(raw_df) - len(left) + len(processed_df) - len(right)
    merged = merged[merged["_merge"] == "both"]

    n_unit_raw_only = 0
    n_unit_proc_only = 0
    n_pairs = 0
    n_identical = 0
    n_sps_eligible = 0
    n_sps_recoded = 0
    n_sps_unchanged = 0
    n_other_diff = 0
    transitions: dict[tuple[int, int], int] = {}

    for col in unit_cols:
        r_vals = pd.to_numeric(merged[f"{col}_raw"], errors="coerce")
        p_vals = pd.to_numeric(merged[f"{col}_proc"], errors="coerce")
        both = r_vals.notna() & p_vals.notna()
        n_unit_raw_only += int((r_vals.notna() & p_vals.isna()).sum())
        n_unit_proc_only += int((r_vals.isna() & p_vals.notna()).sum())
        for rv, pv in zip(r_vals[both].astype(int), p_vals[both].astype(int)):
            n_pairs += 1
            expected = sps.get(rv)
            is_eligible = expected is not None and expected != rv
            if is_eligible:
                n_sps_eligible += 1
            if rv == pv:
                n_identical += 1
                if is_eligible:
                    n_sps_unchanged += 1
            elif is_eligible and pv == expected:
                n_sps_recoded += 1
                transitions[(rv, pv)] = transitions.get((rv, pv), 0) + 1
            else:
                n_other_diff += 1
                transitions[(rv, pv)] = transitions.get((rv, pv), 0) + 1

    if n_sps_eligible == 0:
        verdict = "indeterminate" if n_other_diff == 0 else "divergent"
    elif n_sps_recoded == n_sps_eligible and n_other_diff == 0:
        verdict = "sps_recoded"
    elif n_sps_unchanged == n_sps_eligible and n_other_diff == 0:
        verdict = "untouched"
    elif n_sps_recoded > 0 and n_sps_unchanged > 0:
        verdict = "partially_recoded"
    else:
        verdict = "divergent"

    return {
        "n_raw_rows": int(len(left)),
        "n_processed_rows": int(len(right)),
        "n_matched_rows": int(len(merged)),
        "n_raw_only_rows": n_raw_only,
        "n_processed_only_rows": n_proc_only,
        "n_rows_without_key": n_no_key,
        "n_unit_raw_only": n_unit_raw_only,
        "n_unit_processed_only": n_unit_proc_only,
        "complete": not any((n_raw_only, n_proc_only, n_no_key, n_unit_raw_only, n_unit_proc_only)),
        "n_unit_pairs": n_pairs,
        "n_identical": n_identical,
        "n_sps_eligible_raw": n_sps_eligible,
        "n_sps_recoded": n_sps_recoded,
        "n_sps_eligible_unchanged": n_sps_unchanged,
        "n_other_diff": n_other_diff,
        "sps_recode_rate": (n_sps_recoded / n_sps_eligible) if n_sps_eligible else float("nan"),
        "transitions": {f"{a}->{b}": c for (a, b), c in sorted(transitions.items())},
        "verdict": verdict,
    }


def _cosine_similarity(counts_a: Mapping[Any, int], counts_b: Mapping[Any, int]) -> float:
    """Cosine similarity between two discrete count dictionaries."""
    if not counts_a or not counts_b:
        return float("nan")
    keys = set(counts_a) | set(counts_b)
    a = np.array([counts_a.get(k, 0) for k in keys], dtype="float64")
    b = np.array([counts_b.get(k, 0) for k in keys], dtype="float64")
    denom = float(np.linalg.norm(a) * np.linalg.norm(b))
    if denom == 0.0:
        return float("nan")
    return float(np.dot(a, b) / denom)


def _median_price_table(df: pd.DataFrame, *, min_code: int = 40, code_col: str = "unit_code") -> pd.DataFrame:
    sub = df[df[code_col].ge(min_code) & df["unit_price"].notna()].copy()
    if sub.empty:
        return pd.DataFrame(columns=["item", "unit_code", "n", "median_price"])
    g = (
        sub.groupby(["item", code_col])["unit_price"]
        .agg(n="count", median_price="median")
        .reset_index()
        .rename(columns={code_col: "unit_code"})
    )
    g["unit_code"] = g["unit_code"].astype(int)
    return g


def compare_wave_unit_prices(
    wave_df: pd.DataFrame,
    ref_df: pd.DataFrame,
    *,
    min_code: int = 40,
    wave_code_col: str = "unit_code",
) -> dict[str, Any]:
    """Compare same-(item, unit_code >= min_code) median ETB/unit prices vs reference wave."""
    pw = _median_price_table(wave_df, min_code=min_code, code_col=wave_code_col).rename(
        columns={"n": "n_wave", "median_price": "med_wave"}
    )
    pr = _median_price_table(ref_df, min_code=min_code, code_col="unit_code").rename(
        columns={"n": "n_ref", "median_price": "med_ref"}
    )
    merged = pw.merge(pr, on=["item", "unit_code"], how="inner")
    if merged.empty:
        return {
            "n_cells": 0,
            "n_rows_wave": 0,
            "n_rows_ref": 0,
            "median_ratio": float("nan"),
            "p25_ratio": float("nan"),
            "p75_ratio": float("nan"),
            "share_within_2x": float("nan"),
            "by_code": {},
        }
    merged["ratio"] = merged["med_wave"] / merged["med_ref"]
    by_code: dict[int, dict[str, Any]] = {}
    for code, grp in merged.groupby("unit_code"):
        by_code[int(code)] = {
            "n_cells": int(len(grp)),
            "n_rows_wave": int(grp["n_wave"].sum()),
            "n_rows_ref": int(grp["n_ref"].sum()),
            "median_ratio": float(grp["ratio"].median()),
            "share_within_2x": float(grp["ratio"].between(0.5, 2.0).mean()),
        }
    return {
        "n_cells": int(len(merged)),
        "n_rows_wave": int(merged["n_wave"].sum()),
        "n_rows_ref": int(merged["n_ref"].sum()),
        "median_ratio": float(merged["ratio"].median()),
        "p25_ratio": float(merged["ratio"].quantile(0.25)),
        "p75_ratio": float(merged["ratio"].quantile(0.75)),
        "share_within_2x": float(merged["ratio"].between(0.5, 2.0).mean()),
        "by_code": by_code,
    }


def audit_1994b_1995_unified_scheme(
    deduped_by_wave: Mapping[str, pd.DataFrame],
    *,
    sps_map: Mapping[int, int],
) -> dict[str, Any]:
    """Compare 1994b's and 1995's unit codes of 40 up with 1997's.

    The comparisons share rows and use a chosen list of codes, so they are not
    independent, and none covers every code:
    1. Code-set & frequency fingerprint (R1-exclusive codes 32-36/38/39 vs
       unified-exclusive codes 43/51/52/53/54/55/65/66/70/77/79/95).
    2. Per-code PA (``q1c``) & item (``item``) cosine similarities and median
       prices on diagnostic colliding/recoded codes.
    3. Same-``(item, unit_code >= 40)`` median ``ETB/unit`` price-ratio tests
       against ``1997`` (alongside metric ``kg`` baseline price ratios and
       ``1994a`` raw vs SPS-recoded+``40->100``).
    """
    required_waves = {"1994a", "1994b", "1995", "1997"}
    missing = required_waves - set(deduped_by_wave)
    if missing:
        raise ValueError(f"deduped_by_wave missing waves: {sorted(missing)}")

    # 1. Code-set & frequency signature
    code_distribution: dict[str, dict[str, Any]] = {}
    for w in CODED_FOOD_WAVES:
        df = deduped_by_wave[w]
        vc = df["unit_code"].dropna().astype(int).value_counts()
        r1_excl = int(vc.reindex(R1_EXCLUSIVE_CODES, fill_value=0).sum())
        uni_excl = int(vc.reindex(UNIFIED_EXCLUSIVE_HIGH_CODES, fill_value=0).sum())
        hi_40 = int(vc[vc.index >= 40].sum())
        code_distribution[w] = {
            "n_rows_ge_40": hi_40,
            "n_r1_exclusive_32_39": r1_excl,
            "n_unified_exclusive_high": uni_excl,
            "r1_exclusive_by_code": {int(c): int(vc.get(c, 0)) for c in R1_EXCLUSIVE_CODES},
            "unified_exclusive_by_code": {int(c): int(vc.get(c, 0)) for c in UNIFIED_EXCLUSIVE_HIGH_CODES},
        }

    # 2. Item-specific unit-price compatibility vs 1997
    ref97 = deduped_by_wave["1997"]
    price_vs_1997 = {
        w: compare_wave_unit_prices(deduped_by_wave[w], ref97, min_code=40)
        for w in ("1994b", "1995", "1994a")
    }

    # And 1994a after Codeunit1unit1234.SPS, with 40 -> 100 set by hand (the script says 72)
    sps_menelik = dict(sps_map)
    sps_menelik[40] = 100
    d94a_sps = deduped_by_wave["1994a"].copy()
    d94a_sps["unit_code_sps"] = d94a_sps["unit_code"].map(
        lambda x: float(sps_menelik.get(int(x), int(x))) if pd.notna(x) else np.nan
    )
    price_vs_1997["1994a_sps_recoded_with_40_to_100"] = compare_wave_unit_prices(
        d94a_sps, ref97, min_code=40, wave_code_col="unit_code_sps"
    )

    # Metric kg (code 1) price ratio benchmark vs 1997
    kg_benchmark: dict[str, dict[str, Any]] = {}
    ref_kg = (
        ref97[(ref97["unit_code"] == 1) & ref97["unit_price"].notna()]
        .groupby("item")["unit_price"]
        .median()
    )
    for w in ("1994a", "1994b", "1995"):
        dw = deduped_by_wave[w]
        w_kg = (
            dw[(dw["unit_code"] == 1) & dw["unit_price"].notna()]
            .groupby("item")["unit_price"]
            .median()
        )
        ratios = (w_kg / ref_kg).dropna()
        kg_benchmark[w] = {
            "n_items": int(len(ratios)),
            "median_ratio": float(ratios.median()) if len(ratios) else float("nan"),
            "p25_ratio": float(ratios.quantile(0.25)) if len(ratios) else float("nan"),
            "p75_ratio": float(ratios.quantile(0.75)) if len(ratios) else float("nan"),
        }

    # 3. Diagnostic colliding / recoded code PA + item profile checks
    diagnostic_pairs: list[tuple[int, int, str]] = [
        # (r1_code, unified_code, physical_unit_label)
        (40, 100, "Menelik/Minilik (PA1/PA2 vs code 40 Big mada)"),
        (82, 79, "Weket/Woket (PA3 vs code 82 Efigne)"),
        (73, 80, "Gebete/Buchu (PA14 Tea vs code 80 Folle)"),
        (34, 52, "Guchiye (PA6 Shumsheha)"),
        (32, 51, "Melekia (PA9/PA10 Coffee)"),
        (39, 43, "Sahen/Sahin (PA5)"),
        (78, 69, "Bilkat (PA8 Cooking Oil)"),
        (81, 68, "Kettle/Jebena/Pot (PA15 Tea vs code 81 Jemb PA14 Kocho)"),
        (75, 67, "Bere'lei (Tella vs code 75 Kelemeshash PA8)"),
    ]
    diagnostic_fingerprints: list[dict[str, Any]] = []
    for r1_c, uni_c, desc in diagnostic_pairs:
        d94a_r1 = deduped_by_wave["1994a"]
        r1_sub = d94a_r1[d94a_r1["unit_code"] == r1_c]
        r1_pa = r1_sub["q1c"].dropna().astype(int).value_counts().to_dict()
        r1_item = r1_sub["item"].value_counts().to_dict()

        per_wave: dict[str, Any] = {}
        for w in ("1994b", "1995", "1997"):
            dw = deduped_by_wave[w]
            sub_u = dw[dw["unit_code"] == uni_c]
            sub_r1 = dw[dw["unit_code"] == r1_c]
            u_pa = sub_u["q1c"].dropna().astype(int).value_counts().to_dict()
            u_item = sub_u["item"].value_counts().to_dict()
            r1_at_w_pa = sub_r1["q1c"].dropna().astype(int).value_counts().to_dict()
            per_wave[w] = {
                "n_at_unified_code": int(len(sub_u)),
                "n_at_r1_code": int(len(sub_r1)),
                "med_price_at_unified_code": (
                    float(sub_u["unit_price"].median()) if sub_u["unit_price"].notna().any() else float("nan")
                ),
                "med_price_at_r1_code": (
                    float(sub_r1["unit_price"].median()) if sub_r1["unit_price"].notna().any() else float("nan")
                ),
                "pa_cos_unified_vs_1994a_r1": _cosine_similarity(u_pa, r1_pa),
                "item_cos_unified_vs_1994a_r1": _cosine_similarity(u_item, r1_item),
                "pa_cos_r1code_vs_1994a_r1": _cosine_similarity(r1_at_w_pa, r1_pa),
            }
        diagnostic_fingerprints.append({
            "r1_code": r1_c,
            "unified_code": uni_c,
            "description": desc,
            "n_1994a_at_r1_code": int(len(r1_sub)),
            "med_price_1994a_at_r1_code": (
                float(r1_sub["unit_price"].median()) if r1_sub["unit_price"].notna().any() else float("nan")
            ),
            "waves": per_wave,
        })

    # Specific check on code 40 (Big mada ~46-48 ETB in 1994b/1995 vs Menelik ~1.23 ETB in 1994a)
    code40_prices = {}
    for w in CODED_FOOD_WAVES:
        sub40 = deduped_by_wave[w][deduped_by_wave[w]["unit_code"] == 40]
        code40_prices[w] = {
            "n_rows": int(len(sub40)),
            "n_priced": int(sub40["unit_price"].notna().sum()),
            "median_price": float(sub40["unit_price"].median()) if sub40["unit_price"].notna().any() else float("nan"),
            "top_pas": [(int(k), int(v)) for k, v in sub40["q1c"].dropna().value_counts().head(4).items()],
        }

    return {
        "code_distribution": code_distribution,
        "price_compatibility_vs_1997": price_vs_1997,
        "metric_kg_price_benchmark_vs_1997": kg_benchmark,
        "diagnostic_fingerprints": diagnostic_fingerprints,
        "code_40_comparison": code40_prices,
    }


def build_1994a_wave_from_raw(
    raw_1994a: pd.DataFrame,
    *,
    unit_map: Mapping[int, str],
    food_map: Mapping[int, str],
) -> pd.DataFrame:
    """Rebuild the ``1994a`` wave ``food_acquired`` frame from raw ``food1.dta`` using ``unit_map``.

    Uses ``EthiopiaRHS/_/ethiopiarhs.py``'s ``i`` formatter and ``food_acquired``
    hook directly so code ``28`` (``Gembo``) stays completely separate from code
    ``86`` (``TCHIBIT``).
    """
    erhs_mod = _load_erhs_module()

    def _map_u(series: pd.Series) -> pd.Series:
        return series.map(lambda x: unit_map.get(int(x), x) if pd.notna(x) else np.nan)

    def _map_j(series: pd.Series) -> pd.Series:
        return series.map(
            lambda x: food_map.get(int(x), local_tools.format_id(x)) if pd.notna(x) else pd.NA
        )

    i_ser = raw_1994a[["q1c", "q5"]].apply(erhs_mod.i, axis=1)
    j_ser = _map_j(raw_1994a["q36_1b"])
    wide = pd.DataFrame({
        "i": i_ser,
        "j": j_ser,
        "q_purch": raw_1994a["q36_2a"],
        "u_purch": _map_u(raw_1994a["q36_2b"]),
        "e_purch": raw_1994a["q36_2c"],
        "q_prod": raw_1994a["q36_3a"],
        "u_prod": _map_u(raw_1994a["q36_3b"]),
        "q_inkind": raw_1994a["q36_4a"],
        "u_inkind": _map_u(raw_1994a["q36_4b"]),
    }).set_index(["i", "j"])
    out = erhs_mod.food_acquired(wide)
    return pd.concat({"1994a": out}, names=["t"])


def assemble_country_food_acquired(
    wave_frames: Mapping[str, pd.DataFrame],
    sample_v: pd.DataFrame,
    *,
    country: str = "EthiopiaRHS",
) -> pd.DataFrame:
    """Collapse per-wave ``food_acquired`` frames and join ``v``.

    Assembled by hand for the comparison; not checked against ``Country.food_acquired()``.
    """
    fa_raw = pd.concat(wave_frames.values())
    fa_coll = fa_raw.groupby(level=fa_raw.index.names, dropna=False)[
        ["Quantity", "Expenditure"]
    ].sum(min_count=1)
    v_tbl = sample_v.reset_index()[["i", "t", "v"]].drop_duplicates(["i", "t"])
    fa_coll = fa_coll.reset_index().merge(v_tbl, on=["i", "t"], how="left")
    fa_coll = fa_coll.set_index(["i", "t", "v", "j", "u", "s"])
    fa_coll.attrs["country"] = country
    return fa_coll


def evaluate_food_downstream(
    fa_df: pd.DataFrame,
    *,
    focus_units: Sequence[str] = (
        "Big mada", "Minilik", "Menelik", "Efigne", "Woket", "Weket",
        "Small tomato can", "Sifet", "Gembo", "Tchibit", "Temene", "Sale",
        "Gebete/Buchu", "Folle", "Jemb", "Jebena", "Kettle/Jebena/Pot",
        "Baldi", "Kelemeshash", "Bere'lei", "Jerry can",
    ),
) -> dict[str, Any]:
    """Compute downstream ``food_kg_factors``, ``food_quantities(units='kgs')``,
    and ``food_prices(units='kgvalue')`` summaries for a ``food_acquired`` frame.
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        kgf = T.food_kg_factors(fa_df)
        fq = T.food_quantities_from_acquired(fa_df, units="kgs")
        fp = T.food_prices_from_acquired(fa_df, units="kgvalue")

    waves_present = sorted(str(w) for w in fa_df.index.get_level_values("t").unique())
    kg_mask = fq.index.get_level_values("u") == "kg"

    by_wave_fq: dict[str, dict[str, Any]] = {}
    by_wave_kgf_sources: dict[str, dict[str, int]] = {}
    by_wave_fp: dict[str, int] = {}
    for w in waves_present:
        sub_fq = fq.xs(w, level="t")
        m_kg = sub_fq.index.get_level_values("u") == "kg"
        by_wave_fq[w] = {
            "total_rows": int(len(sub_fq)),
            "kg_rows": int(m_kg.sum()),
            "non_kg_rows": int((~m_kg).sum()),
            "kg_sum": float(sub_fq.loc[m_kg, "Quantity"].sum()),
        }
        sub_kgf = kgf.xs(w, level="t")
        by_wave_kgf_sources[w] = {
            str(k): int(v) for k, v in sub_kgf["KgFactorSource"].value_counts().items()
        }
        fp_t = fp.index.get_level_values("t") == w
        by_wave_fp[w] = int(fp_t.sum())

    unit_factors: dict[str, dict[str, Any]] = {}
    u_level = kgf.index.get_level_values("u")
    for u in focus_units:
        sub = kgf.loc[u_level == u]
        if sub.empty:
            continue
        by_t = {}
        for wt, grp in sub.groupby(level="t"):
            med = grp["kg_per_unit"].median()
            by_t[str(wt)] = {
                "rows": int(len(grp)),
                "converted_rows": int(grp["kg_per_unit"].notna().sum()),
                "median_kg_per_unit": float(med) if pd.notna(med) else float("nan"),
            }
        med_all = sub["kg_per_unit"].median()
        unit_factors[u] = {
            "rows": int(len(sub)),
            "median_kg_per_unit": float(med_all) if pd.notna(med_all) else float("nan"),
            "sources": {str(k): int(v) for k, v in sub["KgFactorSource"].value_counts().items()},
            "by_wave": by_t,
        }

    return {
        "fa_rows": int(len(fa_df)),
        "fa_rows_1994a": int((fa_df.index.get_level_values("t") == "1994a").sum()),
        "fa_expenditure_sum": float(fa_df["Expenditure"].sum()),
        "kgf_sources_all": {str(k): int(v) for k, v in kgf["KgFactorSource"].value_counts().items()},
        "kgf_sources_by_wave": by_wave_kgf_sources,
        "fq_rows_all": int(len(fq)),
        "fq_kg_rows_all": int(kg_mask.sum()),
        "fq_kg_sum_all": float(fq.loc[kg_mask, "Quantity"].sum()),
        "fq_by_wave": by_wave_fq,
        "fp_kgvalue_rows_all": int(len(fp)),
        "fp_kgvalue_rows_by_wave": by_wave_fp,
        "unit_factors": unit_factors,
    }


def _read_dta_variable_labels(path: Path) -> dict[str, str]:
    """Read Stata 105-115 variable labels from binary header bytes without pyreadstat."""
    import struct

    with path.open("rb") as fh:
        head = fh.read(262144)
    rel = head[0] if head else 0
    if rel not in (105, 108, 110, 111, 113, 114, 115):
        raise ValueError(f"Unsupported Stata release {rel} in {path.name}")
    endian = ">" if head[1] == 1 else "<"
    nvar = struct.unpack_from(endian + "H", head, 4)[0]
    name_w = 9 if rel < 110 else 33
    fmt_w = 12 if rel < 114 else 49
    lbl_w = 32 if rel == 105 else 81
    need = (60 if rel == 105 else 109) + nvar + nvar * name_w + 2 * (nvar + 1) + nvar * fmt_w + nvar * name_w + nvar * lbl_w
    if len(head) < need:
        with path.open("rb") as fh:
            head = fh.read(need)
    pos = (60 if rel == 105 else 109) + nvar
    names = [
        head[pos + i * name_w : pos + (i + 1) * name_w]
        .split(b"\x00", 1)[0]
        .decode("latin-1")
        for i in range(nvar)
    ]
    pos += nvar * name_w + 2 * (nvar + 1) + nvar * fmt_w + nvar * name_w
    labels = [
        head[pos + i * lbl_w : pos + (i + 1) * lbl_w]
        .split(b"\x00", 1)[0]
        .decode("latin-1")
        for i in range(nvar)
    ]
    return dict(zip(names, labels))


def audit_erhs_1994_unit_scheme() -> dict[str, Any]:
    """Run the GH #1061 audit against the held EthiopiaRHS files.

    Edits no config and reads no 1999/2004/2009 table.  The wave calls build and cache
    ``food_acquired`` and ``sample`` as any read does.
    """
    from lsms_library import Country

    erhs_dir = countries_root() / "EthiopiaRHS"
    cat_path = str(erhs_dir / "_" / "categorical_mapping.org")

    harm_unit = local_tools.df_from_orgfile(cat_path, name="harmonize_unit")
    base_unit_map = {
        int(row["Code"]): str(row["Preferred Label"]).strip()
        for _, row in harm_unit.iterrows()
        if pd.notna(row["Code"])
    }
    harm_food = local_tools.df_from_orgfile(cat_path, name="harmonize_food")
    food_maps: dict[str, dict[int, str]] = {}
    for w in CODED_FOOD_WAVES:
        fmap: dict[int, str] = {}
        for _, row in harm_food.iterrows():
            c = row[w]
            if pd.notna(c) and str(c).strip() not in ("", "---"):
                fmap[int(float(c))] = str(row["Preferred Label"]).strip()
        food_maps[w] = fmap

    sps_1234 = load_sps_crosswalk("Codeunit1unit1234.SPS", wave="1994a")
    sps_1 = load_sps_crosswalk("Codeunit1.SPS", wave="1994a")

    raw_frames: dict[str, pd.DataFrame] = {}
    melted_by_wave: dict[str, pd.DataFrame] = {}
    deduped_by_wave: dict[str, pd.DataFrame] = {}
    collapsed_by_wave: dict[str, pd.DataFrame] = {}
    unit_value_labels: dict[str, dict[int, str]] = {}
    q36_2b_var_labels: dict[str, str] = {}
    secondary_unit_counts: dict[str, dict[str, dict[int, int]]] = {}

    for w in CODED_FOOD_WAVES:
        fname, item_col, hh_col = WAVE_FOOD_FILES[w]
        target = erhs_dir / w / "Data" / fname
        df = local_tools.get_dataframe(target, convert_categoricals=False)
        raw_frames[w] = df

        # Embedded Stata value labels (metadata-only via missing_codes.read_value_labels)
        blob = local_tools._dvc_cache_path(target) or target
        vls = read_value_labels(blob, fmt=".dta")
        merged_vl: dict[int, str] = {}
        for ucol in ("q36_2b", "q36_3b", "q36_4b"):
            for k, v in vls.get(ucol, {}).items():
                if isinstance(k, (int, float, np.integer, np.floating)):
                    merged_vl.setdefault(int(k), str(v))
        unit_value_labels[w] = merged_vl
        q36_2b_var_labels[w] = _read_dta_variable_labels(blob).get("q36_2b", "")

        raw_m, ded, coll = melt_raw_erhs_food(
            df, item_col=item_col, hh_col=hh_col, food_map=food_maps[w]
        )
        melted_by_wave[w] = raw_m
        deduped_by_wave[w] = ded
        collapsed_by_wave[w] = coll

        sec: dict[str, dict[int, int]] = {}
        for scol in WAVE_SECONDARY_UNIT_COLS[w]:
            if scol in df.columns:
                vc = pd.to_numeric(df[scol], errors="coerce").dropna().astype(int).value_counts()
                sec[scol] = {int(k): int(v) for k, v in vc.items() if k >= 31}
        secondary_unit_counts[w] = sec

    # 1. 1994a full unit-code reconciliation
    audit_1994a = audit_1994a_unit_codes(
        melted_by_wave["1994a"],
        deduped_by_wave["1994a"],
        collapsed_by_wave["1994a"],
        food1_labels=unit_value_labels["1994a"],
        food4_labels=unit_value_labels["1997"],
        sps_map=sps_1234["mapping"],
        harmonize_unit_map=base_unit_map,
    )

    # 2. 1994b and 1995 codes against 1997
    audit_1994b_1995 = audit_1994b_1995_unified_scheme(
        deduped_by_wave, sps_map=sps_1234["mapping"]
    )
    audit_1994b_1995["q36_2b_variable_labels"] = q36_2b_var_labels
    audit_1994b_1995["secondary_unit_counts_ge_31"] = secondary_unit_counts
    # A directory only: this does not say that the Part-3 modules are in it.
    audit_1994b_1995["raw_dataverse_archive_dir_exists"] = (erhs_dir / "_dataverse_archive").exists()

    # 3. Sensitivity of the derived tables across the 5 food waves
    erhs_c = Country("EthiopiaRHS", preload_panel_ids=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        wave_fa = {w: erhs_c[w].food_acquired() for w in FOOD_WAVES}
        wave_sm = {w: erhs_c[w].sample() for w in FOOD_WAVES}
    sample_v = pd.concat(wave_sm.values())

    # The rebuild from raw against the wave's own build, both put through the same assembly
    rebuilt_base_94a = build_1994a_wave_from_raw(
        raw_frames["1994a"], unit_map=base_unit_map, food_map=food_maps["1994a"]
    )
    fa_base = assemble_country_food_acquired(wave_fa, sample_v)
    fa_rebuilt = assemble_country_food_acquired(
        {**wave_fa, "1994a": rebuilt_base_94a}, sample_v
    )
    baseline_parity_exact = bool(fa_base.sort_index().equals(fa_rebuilt.sort_index()))

    scenarios: dict[str, dict[str, Any]] = {
        "baseline": evaluate_food_downstream(fa_base),
    }
    for name, overrides in (
        ("seven_code_literal", COUNTERFACTUAL_1994A_SEVEN_LITERAL),
        ("seven_code_canonical", COUNTERFACTUAL_1994A_SEVEN_CANONICAL),
        ("full_r1_collisions", COUNTERFACTUAL_1994A_FULL_R1_COLLISIONS),
    ):
        cf_map = {**base_unit_map, **overrides}
        cf_94a = build_1994a_wave_from_raw(
            raw_frames["1994a"], unit_map=cf_map, food_map=food_maps["1994a"]
        )
        fa_cf = assemble_country_food_acquired({**wave_fa, "1994a": cf_94a}, sample_v)
        scenarios[name] = evaluate_food_downstream(fa_cf)

    return {
        "sps_codeunit1unit1234": sps_1234,
        "sps_codeunit1": sps_1,
        "unit_value_label_counts": {w: len(v) for w, v in unit_value_labels.items()},
        "audit_1994a": audit_1994a,
        "audit_1994b_1995": audit_1994b_1995,
        "counterfactual": {
            "baseline_raw_rebuild_parity_exact": baseline_parity_exact,
            "scenarios": scenarios,
        },
    }
