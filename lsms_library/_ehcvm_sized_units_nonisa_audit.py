"""Read-only pre-ruling audit for GH #1454 and GH #1451 on non-ISA EHCVM countries.

Covers the remaining non-ISA EHCVM residuals and generic unit-parser questions
without mutating any served table, config file, or cache hash:

1. **GH #1451 — Metric units carrying a recorded non-size-free size**:
   - ``Benin`` ``2018-19`` ``Litre / Quart`` (``8`` rows, all ``Jus de fruits``)
     and ``Senegal`` ``2018-19`` ``Kg / Moyen`` (``1`` row, ``Poisson frais
     thiof``): last-purchase unit values beside those of the same product in the
     bare unit, and what the kg ladder would do with a sized label.  These are
     unit values of different purchases, so they do not measure what the sized
     unit weighs, and the oil weights in ``ehcvm_nsu_nat_ben2021.dta`` are another
     product.  The annual file ``ehcvm_conso_ben2018.dta`` is NOT used: product
     133 is one of the codes whose labels do not match across the two files, and
     ``Benin/_/CONTENTS.org`` says of the 102 that do, "Only compare those
     products."
   - Full consumption and last-purchase metric+size scan across ``Benin``,
     ``Senegal``, and ``Togo`` (all six held waves).

2. **GH #1454 — Four post-#1224 sized-unit residuals**:
   - **(a) Senegal size synonym**: ``2018-19`` ``Très petit`` vs ``2021-22``
     ``Très petite`` (code ``7``) across ``s07b``, ``ehcvm_nsu_sen2021*``,
     served ``food_acquired``, and pooled ``food_kg_factors``.
   - **(b) Togo code ``98``**: ``2018`` ``s07bq03c == 98`` (``208`` source rows /
     ``210`` served rows across ``8`` units and ``26`` items), ``2021-22``
     ``s07b``, and ``ehcvm_nsu_tgo2021.dta`` (whose ``tailleID`` value labels name ``98``
     ``'Autre taille 1'``, as ``Togo/_/CONTENTS.org`` already records; the later
     table does not say what the 2018 instrument meant), plus a relabel and a
     fold-to-bare simulation.
   - **(c) Bare-to-sized ``u_kg`` lookup**: audits merged
     ``Country(c)._unit_kg_factors()`` across all five non-ISA EHCVM countries
     (``Benin``, ``CotedIvoire``, ``Guinea-Bissau``, ``Senegal``, ``Togo``)
     and, for the countries whose ``food_acquired`` the caller supplies, served
     ``u`` labels.  A country not supplied is unchecked, not zero.
   - **(d) Code-prefixed metric labels** (``'100. Kg' -> 100.0``): where stripping
     a leading ``<int>. `` changes what the parser returns, over the countries'
     ``u`` tables, six raw Section 7B files, three served countries and whatever
     ``var/food_acquired.parquet`` is on disk.  A change is a sensitivity, not
     proof that a label was misread or that the rule is safe elsewhere.

Zero build/cache coupling: this module MUST NOT be imported by ``country.py``,
``ehcvm.py``, ``transformations.py``, ``build_transforms.py``, or any country /
wave module, and registers zero ``@build_transform`` hooks.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
import re
from typing import Any

import numpy as np
import pandas as pd

from . import Country, ehcvm, transformations as T
from .country import _categorical_key_column
from .local_tools import get_categorical_mapping, get_dataframe
from .paths import countries_root, data_root

#: Stata value-label code prefix: leading integer + ``.`` or ``)`` + whitespace.
#: Distinguishes ``'100. Kg'`` / ``'2) Litre'`` from decimal quantities like
#: ``'1.5 Kg'`` (no whitespace after ``.``) and bare sack sizes like ``'50 Kg'``.
CODE_PREFIX_RE = re.compile(r"^\s*\d+\s*[.)]\s+")

#: Trailing ``(<Size>)`` suffix appended by :func:`lsms_library.ehcvm.carry_unit_size`.
TRAILING_SIZE_RE = re.compile(r"^(.*?)\s*\(([^()]+)\)\s*$")

#: Fractional size words that denote an exact physical fraction of a metric unit.
FRACTIONAL_METRIC_SIZES: dict[str, float] = {
    "quart": 0.25,
    "demi": 0.5,
    "entier": 1.0,
    "huitième": 0.125,
    "huitieme": 0.125,
}

#: Qualitative size words that carry no universal metric multiplier.
QUALITATIVE_METRIC_SIZES: frozenset[str] = frozenset({
    "petit", "petite", "moyen", "moyenne", "grand", "grande",
    "très petit", "très petite", "tres petit", "tres petite",
    "très grand", "très grande", "tres grand", "tres grande",
})

#: The five non-ISA EHCVM countries.
NONISA_EHCVM_COUNTRIES: tuple[str, ...] = (
    "Benin", "CotedIvoire", "Guinea-Bissau", "Senegal", "Togo",
)

#: Held raw Section 7B file paths for the three audited non-ISA EHCVM countries.
HELD_NONISA_S07B: tuple[tuple[str, str, str], ...] = (
    ("Benin", "2018-19", "Data/s07b_me_ben2018.dta"),
    ("Benin", "2021-22", "Data/s07b_me_ben2021.dta"),
    ("Senegal", "2018-19", "Data/s07b_me_sen2018.dta"),
    ("Senegal", "2021-22", "Data/s07b_me_sen2021.dta"),
    ("Togo", "2018", "Data1/s07b_me_tgo2018.dta"),
    ("Togo", "2021-22", "Data/s07b_me_tgo2021.dta"),
)


# ---------------------------------------------------------------------------
# Result containers
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CounterfactualResult:
    """In-memory ``food_kg_factors`` comparison without mutating input frames."""

    summary: dict[str, Any]
    baseline_factors: pd.DataFrame
    candidate_factors: pd.DataFrame


@dataclass(frozen=True)
class MetricWithSizeResult:
    """Rows where an exact metric unit carries a non-size-free size code."""

    country: str
    wave: str
    consumption_rows: pd.DataFrame
    last_purchase_counts: pd.DataFrame
    summary: dict[str, Any]


@dataclass(frozen=True)
class SenegalSizeSynonymResult:
    """Audit of Senegal ``Très petit`` (2018-19) vs ``Très petite`` (2021-22)."""

    served_breakdown: pd.DataFrame
    nsu_size_labels: pd.DataFrame
    counterfactual: CounterfactualResult
    summary: dict[str, Any]


@dataclass(frozen=True)
class TogoCode98Result:
    """Audit of Togo Section 7B size code ``98`` across 2018, 2021-22, and NSU."""

    served_by_unit: pd.DataFrame
    served_by_item_unit: pd.DataFrame
    fold_counterfactual: CounterfactualResult
    summary: dict[str, Any]


@dataclass(frozen=True)
class CodePrefixedMetricResult:
    """Audit of ``<int>. <metric>`` code-prefixed unit labels across the corpus."""

    org_table_hits: pd.DataFrame
    raw_stata_hits: pd.DataFrame
    l2_parquet_hits: pd.DataFrame
    served_hits: pd.DataFrame
    summary: dict[str, Any]


# ---------------------------------------------------------------------------
# Pure (offline-testable) diagnostic helpers
# ---------------------------------------------------------------------------


def strip_code_prefix(label: object) -> str | None:
    """Remove a leading Stata value-label code prefix (``'100. Kg' -> 'Kg'``)."""
    if not isinstance(label, str):
        return None
    return CODE_PREFIX_RE.sub("", label)


def parse_explicit_metric_disambiguated(
    label: object, *, volume_as_mass: bool = True,
) -> float | None:
    """Proposed GH #1454(d) disambiguation of :func:`transformations._parse_explicit_metric`.

    Strips a leading Stata value-label code prefix (``^\\s*\\d+\\s*[.)]\\s+``)
    before parsing explicit metric content, so:

    * ``'100. Kg'`` -> ``None`` (exact metric handled by ``KNOWN_METRIC`` = ``1.0``,
      not ``100.0 kg``);
    * ``'101. Litre'`` -> ``None`` (not ``101.0 L``);
    * ``'50 Kg'`` -> ``50.0`` (no dot/paren code prefix);
    * ``'1.5 Kg'`` -> ``1.5`` (decimal point has no following whitespace);
    * ``'138. Sac (50 Kg)'`` -> ``50.0`` and ``'1001. 12,5 cl (démi walatt)'`` -> ``0.125``.
    """
    if not isinstance(label, str):
        return None
    cleaned = CODE_PREFIX_RE.sub("", label)
    return T._parse_explicit_metric(cleaned, volume_as_mass=volume_as_mass)


def prefix_stripping_changes_parse(
    label: object, *, volume_as_mass: bool = True,
) -> bool:
    """True iff removing a leading code prefix changes ``_parse_explicit_metric``."""
    if not isinstance(label, str) or not CODE_PREFIX_RE.match(label):
        return False
    return (
        T._parse_explicit_metric(label, volume_as_mass=volume_as_mass)
        != parse_explicit_metric_disambiguated(label, volume_as_mass=volume_as_mass)
    )


def resolve_sized_metric_factor(
    label: object,
    *,
    volume_as_mass: bool = True,
    route_fractional_sizes: bool = True,
    bare_fallback_for_qualitative: bool = True,
) -> tuple[float | None, str]:
    """One POSSIBLE GH #1451 routing for a metric base carrying a size suffix.

    The fractions are the words' ordinary meaning, not a measured weight.

    Returns ``(kg_per_unit, route_tag)`` where ``route_tag`` is one of:
    ``'exact_metric'``, ``'fractional_metric'``, ``'qualitative_bare_fallback'``,
    ``'fluid_declined'``, ``'unseeded'``.
    """
    if not isinstance(label, str) or not label.strip():
        return None, "unseeded"
    s = label.strip()
    low = s.lower()
    if low in T.KNOWN_METRIC:
        if low in T._FLUID_UNITS and not volume_as_mass:
            return None, "fluid_declined"
        return float(T.KNOWN_METRIC[low]), "exact_metric"

    m = TRAILING_SIZE_RE.match(s)
    if not m:
        return None, "unseeded"
    base_low = m.group(1).strip().lower()
    size_low = m.group(2).strip().lower()
    if base_low not in T.KNOWN_METRIC:
        return None, "unseeded"
    is_fluid = base_low in T._FLUID_UNITS
    if is_fluid and not volume_as_mass:
        return None, "fluid_declined"
    base_kg = float(T.KNOWN_METRIC[base_low])

    if size_low in FRACTIONAL_METRIC_SIZES:
        if route_fractional_sizes:
            return base_kg * FRACTIONAL_METRIC_SIZES[size_low], "fractional_metric"
        return base_kg, "qualitative_bare_fallback"
    if size_low in QUALITATIVE_METRIC_SIZES and bare_fallback_for_qualitative:
        return base_kg, "qualitative_bare_fallback"
    return None, "unseeded"


def normalize_senegal_size_synonym(label: object) -> object:
    """Normalize Senegal's 2021-22 feminine code-7 spelling to 2018-19's masculine form.

    Maps ``'Très petite'`` -> ``'Très petit'`` and trailing ``' (Très petite)'``
    -> ``' (Très petit)'`` (case-insensitive on the size word). Leaves every
    other string or non-string value untouched.
    """
    if not isinstance(label, str):
        return label
    s = label.strip()
    if re.fullmatch(r"tr[eè]s\s+petite", s, re.IGNORECASE):
        return "Très petit"
    return re.sub(r"\(\s*tr[eè]s\s+petite\s*\)$", "(Très petit)", label, flags=re.IGNORECASE)


def audit_bare_to_sized_ukg(
    u_values: Iterable[object],
    unit_kg: Mapping[str, float],
) -> pd.DataFrame:
    """Audit served ``u`` labels against declared bare ``unit_kg`` entries.

    Classifies each distinct ``u`` that matches or whose bare base matches a
    lower-cased key in ``unit_kg``:

    * ``match_kind == 'exact_bare_hit'``: ``u.lower() in unit_kg``;
    * ``match_kind == 'exact_sized_hit'``: the same, where ``u`` is itself sized;
    * ``match_kind == 'sized_miss'``: ``u`` is ``<base> (<Size>)`` by
      ``transformations._unit_size_base`` (so a count, a stated weight or a gloss
      in parentheses is not a size), ``base.lower() in unit_kg`` and
      ``u.lower() not in unit_kg``.
    """
    ukg_low = {str(k).strip().lower(): float(v) for k, v in (unit_kg or {}).items()}
    ser = pd.Series(list(u_values), dtype=object)
    counts = ser.dropna().astype(str).value_counts()
    rows: list[dict[str, Any]] = []
    for u_str, cnt in counts.items():
        u_low = u_str.strip().lower()
        base = T._unit_size_base(u_str.strip())
        if u_low in ukg_low:
            rows.append({
                "u": u_str,
                "base_key": u_low,
                "size_suffix": "",
                "declared_kg": ukg_low[u_low],
                "match_kind": "exact_bare_hit" if base is None else "exact_sized_hit",
                "rows": int(cnt),
            })
            continue
        if base is not None:
            base_low = base.strip().lower()
            if base_low in ukg_low:
                rows.append({
                    "u": u_str,
                    "base_key": base_low,
                    "size_suffix": u_str.strip()[len(base):].strip(" ()"),
                    "declared_kg": ukg_low[base_low],
                    "match_kind": "sized_miss",
                    "rows": int(cnt),
                })
    cols = ["u", "base_key", "size_suffix", "declared_kg", "match_kind", "rows"]
    if not rows:
        return pd.DataFrame(columns=cols)
    return pd.DataFrame(rows, columns=cols).sort_values(
        ["match_kind", "rows", "u"], ascending=[True, False, True],
    ).reset_index(drop=True)


def _replace_u_level(df: pd.DataFrame, new_u: np.ndarray) -> pd.DataFrame:
    """Return a shallow copy of ``df`` with index level ``u`` replaced positionally."""
    out = df.copy(deep=False)
    names = list(df.index.names)
    arrays = [
        new_u if name == "u" else df.index.get_level_values(name)
        for name in names
    ]
    out.index = pd.MultiIndex.from_arrays(arrays, names=names)
    return out


def simulate_food_kg_counterfactual(
    food_acquired: pd.DataFrame,
    *,
    target_mask: np.ndarray | None = None,
    new_u_values: np.ndarray | None = None,
    extra_unit_kg: Mapping[str, float] | None = None,
    volume_as_mass: bool = True,
    unit_kg: Mapping[str, float] | None = None,
    baseline_factors: pd.DataFrame | None = None,
) -> CounterfactualResult:
    """Compare baseline vs candidate ``food_kg_factors`` in memory without mutation.

    Uses positional ``.to_numpy()`` alignment so relabelling index level ``u``
    never misaligns rows during kg-total or factor-change accounting.  Raises if
    a factor frame is not on the input's own index in the input's own order.

    A kilogram total covers the rows that have a factor and is NaN when none
    does; read it with ``target_factored_*``, because a relabelling can change
    WHICH rows are covered.  Rows that a relabelling makes duplicates are not
    collapsed here, as ``Country`` would.
    """
    base_ukg = dict(unit_kg or {})
    if baseline_factors is None:
        base_kf = T.food_kg_factors(
            food_acquired, volume_as_mass=volume_as_mass, unit_kg=base_ukg,
        )
    else:
        base_kf = baseline_factors

    cand_fa = food_acquired
    if new_u_values is not None:
        cand_fa = _replace_u_level(food_acquired, np.asarray(new_u_values, dtype=object))
    cand_ukg = dict(base_ukg)
    if extra_unit_kg:
        for k, v in extra_unit_kg.items():
            cand_ukg[str(k).strip().lower()] = float(v)

    cand_kf = T.food_kg_factors(
        cand_fa, volume_as_mass=volume_as_mass, unit_kg=cand_ukg,
    )

    for kf, on in ((base_kf, food_acquired), (cand_kf, cand_fa)):
        if not kf.index.equals(on.index):
            raise ValueError("food_kg_factors is not aligned with its input")

    n = len(food_acquired)
    if target_mask is None:
        if new_u_values is not None:
            orig_u = food_acquired.index.get_level_values("u").astype(str).to_numpy()
            cand_u = np.asarray(new_u_values, dtype=object)
            tmask = orig_u != pd.Series(cand_u).astype(str).to_numpy()
        else:
            tmask = np.ones(n, dtype=bool)
    else:
        tmask = np.asarray(target_mask, dtype=bool)

    qty = pd.to_numeric(food_acquired["Quantity"], errors="coerce").to_numpy(dtype=float)
    old_kpu = pd.to_numeric(base_kf["kg_per_unit"], errors="coerce").to_numpy(dtype=float)
    new_kpu = pd.to_numeric(cand_kf["kg_per_unit"], errors="coerce").to_numpy(dtype=float)
    moved = ~np.isclose(
        np.nan_to_num(old_kpu, nan=-1.0),
        np.nan_to_num(new_kpu, nan=-1.0),
        rtol=1e-9,
        atol=0.0,
    )

    def _total(mask: np.ndarray, kpu: np.ndarray) -> float:
        return float(pd.Series((qty * kpu)[mask]).sum(min_count=1))

    every = np.ones(n, dtype=bool)
    old_kg_all, new_kg_all = _total(every, old_kpu), _total(every, new_kpu)
    old_kg_target, new_kg_target = _total(tmask, old_kpu), _total(tmask, new_kpu)

    summary = {
        "total_rows": int(n),
        "target_rows": int(tmask.sum()),
        "rows_moved_total": int(moved.sum()),
        "rows_moved_target": int((moved & tmask).sum()),
        "rows_moved_other": int((moved & ~tmask).sum()),
        "target_factored_before": int(np.isfinite(old_kpu[tmask]).sum()),
        "target_factored_after": int(np.isfinite(new_kpu[tmask]).sum()),
        "target_kg_before": old_kg_target,
        "target_kg_after": new_kg_target,
        "target_kg_delta": new_kg_target - old_kg_target,
        "total_kg_before": old_kg_all,
        "total_kg_after": new_kg_all,
        "total_kg_delta": new_kg_all - old_kg_all,
        "target_sources_before": sorted(
            set(base_kf["KgFactorSource"].astype(str).to_numpy()[tmask].tolist())
        ),
        "target_sources_after": sorted(
            set(cand_kf["KgFactorSource"].astype(str).to_numpy()[tmask].tolist())
        ),
        "distinct_u_before": int(
            len(pd.unique(food_acquired.index.get_level_values("u").astype(str)))
        ),
        "distinct_u_after": int(
            len(pd.unique(cand_fa.index.get_level_values("u").astype(str)))
        ),
    }
    return CounterfactualResult(
        summary=summary,
        baseline_factors=base_kf,
        candidate_factors=cand_kf,
    )


def _served_base_series(
    country: str, raw_units: pd.Series, *, pre_map: Mapping[Any, Any] | None = None,
) -> pd.Series:
    """Resolve raw Section 7B unit values to their served bare Country API labels."""
    if pre_map:
        def _lookup(x: Any) -> Any:
            if pd.isna(x):
                return x
            if x in pre_map:
                return pre_map[x]
            try:
                ix = int(float(x))
                if ix in pre_map:
                    return pre_map[ix]
                if str(ix) in pre_map:
                    return pre_map[str(ix)]
            except (TypeError, ValueError):
                pass
            return pre_map.get(str(x).strip(), x)

        pre = raw_units.map(_lookup)
    else:
        pre = raw_units
    uniq = pd.unique(pre.dropna().astype(object))
    if not len(uniq):
        return pd.Series(pd.NA, index=raw_units.index, dtype=object)
    served = dict(zip(uniq, ehcvm.served_unit_labels(country, uniq)))
    return pre.map(served)


def scan_metric_with_size_frame(
    df_cat: pd.DataFrame,
    df_num: pd.DataFrame,
    *,
    country: str,
    wave: str,
    pre_map: Mapping[Any, Any] | None = None,
) -> MetricWithSizeResult:
    """Scan one Section 7B frame pair (categorical + numeric) for metric+size rows.

    Returns aggregate-safe row summaries (zero household identifiers) covering
    both consumption (``s07bq03b``/``s07bq03c``) and last purchase
    (``s07bq07b``/``s07bq07c``).
    """
    u3_srv = _served_base_series(country, df_cat["s07bq03b"], pre_map=pre_map)
    is_m3 = u3_srv.map(
        lambda s: isinstance(s, str) and s.strip().lower() in ehcvm._EXACT_METRIC_LABELS
    )
    sz3_lbl = df_cat["s07bq03c"].map(ehcvm.size_label)
    has_cons = pd.to_numeric(df_num["s07bq03a"], errors="coerce").gt(0)
    mask3 = is_m3 & sz3_lbl.notna()

    cols = [
        "product_code", "product_label", "u_code", "u_served",
        "size_code", "size_label", "q3a", "q4", "q5",
        "q7a", "q7b_code", "q7c_code", "q8", "unit_value",
    ]
    if mask3.any():
        q7a = pd.to_numeric(df_num.loc[mask3, "s07bq07a"], errors="coerce")
        q8 = pd.to_numeric(df_num.loc[mask3, "s07bq08"], errors="coerce")
        cons_rows = pd.DataFrame({
            "product_code": pd.to_numeric(df_num.loc[mask3, "s07bq01"], errors="coerce").astype("Int64"),
            "product_label": df_cat.loc[mask3, "s07bq01"].astype(str),
            "u_code": pd.to_numeric(df_num.loc[mask3, "s07bq03b"], errors="coerce").astype("Int64"),
            "u_served": u3_srv.loc[mask3].astype(str),
            "size_code": pd.to_numeric(df_num.loc[mask3, "s07bq03c"], errors="coerce").astype("Int64"),
            "size_label": sz3_lbl.loc[mask3].astype(str),
            "q3a": pd.to_numeric(df_num.loc[mask3, "s07bq03a"], errors="coerce"),
            "q4": pd.to_numeric(df_num.loc[mask3, "s07bq04"], errors="coerce"),
            "q5": pd.to_numeric(df_num.loc[mask3, "s07bq05"], errors="coerce"),
            "q7a": q7a,
            "q7b_code": pd.to_numeric(df_num.loc[mask3, "s07bq07b"], errors="coerce").astype("Int64"),
            "q7c_code": pd.to_numeric(df_num.loc[mask3, "s07bq07c"], errors="coerce").astype("Int64"),
            "q8": q8,
            "unit_value": np.where(q7a > 0, q8 / q7a, np.nan),
        }, columns=cols).reset_index(drop=True)
    else:
        cons_rows = pd.DataFrame(columns=cols)

    u7_srv = _served_base_series(country, df_cat["s07bq07b"], pre_map=pre_map)
    is_m7 = u7_srv.map(
        lambda s: isinstance(s, str) and s.strip().lower() in ehcvm._EXACT_METRIC_LABELS
    )
    sz7_lbl = df_cat["s07bq07c"].map(ehcvm.size_label)
    mask7 = is_m7 & sz7_lbl.notna()
    if mask7.any():
        lp_counts = (
            pd.DataFrame({
                "u7_served": u7_srv.loc[mask7].astype(str),
                "size7_label": sz7_lbl.loc[mask7].astype(str),
                "product_code": pd.to_numeric(df_num.loc[mask7, "s07bq01"], errors="coerce").astype("Int64"),
            })
            .value_counts()
            .rename("rows")
            .reset_index()
        )
    else:
        lp_counts = pd.DataFrame(columns=["u7_served", "size7_label", "product_code", "rows"])

    summary = {
        "country": country,
        "wave": wave,
        "raw_rows": int(len(df_num)),
        "positive_cons_rows": int(has_cons.sum()),
        "consumption_metric_with_size_all": int(mask3.sum()),
        "consumption_metric_with_size_pos": int((mask3 & has_cons).sum()),
        "last_purchase_metric_with_size": int(mask7.sum()),
    }
    return MetricWithSizeResult(
        country=country,
        wave=wave,
        consumption_rows=cons_rows,
        last_purchase_counts=lp_counts,
        summary=summary,
    )


# ---------------------------------------------------------------------------
# Held-data audit wrappers (sanctioned IO only; zero household IDs returned)
# ---------------------------------------------------------------------------


def _togo_2018_ehcvm_unit_map() -> dict[Any, str]:
    eu = Country("Togo").categorical_mapping.get("ehcvm_units")
    if eu is None or "Preferred Label" not in getattr(eu, "columns", ()):
        return {}
    kc = _categorical_key_column(eu)
    out: dict[Any, str] = {}
    for k, v in zip(eu[kc], eu["Preferred Label"]):
        ks, vs = str(k).strip(), str(v).strip()
        out[ks] = vs
        try:
            out[int(float(ks))] = vs
            out[float(ks)] = vs
        except (TypeError, ValueError):
            pass
    return out


def audit_nonisa_metric_with_size(
    *,
    food_acquired_by_country: Mapping[str, pd.DataFrame] | None = None,
) -> dict[str, Any]:
    """Full GH #1451 empirical audit across Benin, Senegal, and Togo (all 6 waves).

    Includes:
    * per-wave consumption & last-purchase metric+size scan;
    * Benin ``2018-19`` ``Litre / Quart`` and Senegal ``2018-19`` ``Kg / Moyen``:
      descriptive unit values and in-memory ``food_kg_factors`` scenarios.

    The consumption rows, the last purchases and the valued purchases are three
    populations with their own counts below.  A served row is found by household,
    unit and item label, so the served counts are only as good as that match.
    """
    root = countries_root()
    fa_map = dict(food_acquired_by_country or {})
    tgo_eu = _togo_2018_ehcvm_unit_map()

    wave_scans: dict[tuple[str, str], MetricWithSizeResult] = {}
    raw_frames: dict[tuple[str, str], tuple[pd.DataFrame, pd.DataFrame]] = {}
    for country, wave, rel in HELD_NONISA_S07B:
        p = root / country / wave / rel
        df_cat = get_dataframe(p, convert_categoricals=True)
        df_num = get_dataframe(p, convert_categoricals=False)
        raw_frames[(country, wave)] = (df_cat, df_num)
        pre_map = tgo_eu if (country == "Togo" and wave == "2018") else None
        wave_scans[(country, wave)] = scan_metric_with_size_frame(
            df_cat, df_num, country=country, wave=wave, pre_map=pre_map,
        )

    # --- Benin 2018-19 Litre / Quart ---
    ben18_cat, ben18_num = raw_frames[("Benin", "2018-19")]
    p133 = ben18_num["s07bq01"] == 133
    bare_lp = p133 & (ben18_num["s07bq07b"] == 101) & (ben18_num["s07bq07c"] == 0) & (ben18_num["s07bq07a"] > 0) & (ben18_num["s07bq08"] > 0)
    bare_same = bare_lp & (ben18_num["s07bq03b"] == 101) & (ben18_num["s07bq03c"] == 0)
    quart_lp = p133 & (ben18_num["s07bq07b"] == 101) & (ben18_num["s07bq07c"] == 4) & (ben18_num["s07bq07a"] > 0) & (ben18_num["s07bq08"] > 0)
    bare_uv_all = ben18_num.loc[bare_lp, "s07bq08"] / ben18_num.loc[bare_lp, "s07bq07a"]
    bare_uv_same = ben18_num.loc[bare_same, "s07bq08"] / ben18_num.loc[bare_same, "s07bq07a"]
    quart_uv = ben18_num.loc[quart_lp, "s07bq08"] / ben18_num.loc[quart_lp, "s07bq07a"]

    # Benin 2021-22 Jus de fruits bare Litre benchmark + Benin NSU nat (uniteID=101)
    _, ben21_num = raw_frames[("Benin", "2021-22")]
    jus21_l = (ben21_num["s07bq01"] == 160) & (ben21_num["s07bq07b"] == 101) & (ben21_num["s07bq07a"] > 0) & (ben21_num["s07bq08"] > 0)
    uv21_l = ben21_num.loc[jus21_l, "s07bq08"] / ben21_num.loc[jus21_l, "s07bq07a"]

    nsu_ben = get_dataframe(root / "Benin/2021-22/Data/ehcvm_nsu_nat_ben2021.dta", convert_categoricals=False)
    nsu_ben_l_quart = nsu_ben[(nsu_ben["uniteID"] == 101) & (nsu_ben["tailleID"] == 4)]
    nsu_ben_jus = nsu_ben[(nsu_ben["produitID"] == 160) & (nsu_ben["uniteID"] == 101)]

    lq_raw = ben18_num[(ben18_num["s07bq03b"] == 101) & (ben18_num["s07bq03c"] == 4)]

    # Benin served food_acquired counterfactual
    ben_fa = fa_map["Benin"] if "Benin" in fa_map else Country("Benin").food_acquired()
    ben_ukg = Country("Benin")._unit_kg_factors()
    ben_i_fn = Country("Benin")["2018-19"].formatting_functions["i"]
    lq_ids = set(lq_raw[["grappe", "menage"]].apply(ben_i_fn, axis=1).astype(str))
    jus_mask = (
        (ben_fa.index.get_level_values("t") == "2018-19")
        & ben_fa.index.get_level_values("j").astype(str).str.contains("Jus de fruits", case=False, na=False)
    )
    lq_srv_mask = (
        jus_mask
        & ben_fa.index.get_level_values("i").astype(str).isin(lq_ids)
        & (ben_fa.index.get_level_values("u").astype(str) == "Litre")
    )
    new_ben_u = ben_fa.index.get_level_values("u").astype(object).to_numpy().copy()
    new_ben_u[lq_srv_mask] = "Litre (Quart)"
    ben_base_kf = T.food_kg_factors(ben_fa, volume_as_mass=True, unit_kg=ben_ukg)
    ben_cf_q25 = simulate_food_kg_counterfactual(
        ben_fa,
        target_mask=lq_srv_mask,
        new_u_values=new_ben_u,
        extra_unit_kg={"litre (quart)": 0.25},
        volume_as_mass=True,
        unit_kg=ben_ukg,
        baseline_factors=ben_base_kf,
    )
    ben_cf_undeclared = simulate_food_kg_counterfactual(
        ben_fa,
        target_mask=lq_srv_mask,
        new_u_values=new_ben_u,
        volume_as_mass=True,
        unit_kg=ben_ukg,
        baseline_factors=ben_base_kf,
    )

    lq_products = sorted(lq_raw["s07bq01"].dropna().astype(int).unique().tolist())
    lq_purchased = lq_srv_mask & (ben_fa.index.get_level_values("s") == "purchased")
    benin_summary = {
        "source_rows": int(len(lq_raw)),
        "served_rows": int(lq_srv_mask.sum()),
        "served_purchased_rows": int(lq_purchased.sum()),
        "served_inkind_rows": int((ben_fa.loc[lq_srv_mask].index.get_level_values("s") == "inkind").sum()),
        "served_valued_purchased_rows": int(ben_fa.loc[lq_purchased, "Expenditure"].notna().sum()),
        "served_quantity_sum": float(ben_fa.loc[lq_srv_mask, "Quantity"].sum()),
        "served_expenditure_sum": float(ben_fa.loc[lq_srv_mask, "Expenditure"].sum()),
        "product_codes_2018": lq_products,
        "quart_lp_n": int(len(quart_uv)),
        "quart_lp_uv_median": float(quart_uv.median()),
        "quart_lp_uv_mean": float(quart_uv.mean()),
        "bare_lp_all_n": int(len(bare_uv_all)),
        "bare_lp_same_unit_n": int(len(bare_uv_same)),
        "bare_lp_uv_median": float(bare_uv_all.median()),
        "bare_lp_uv_mean": float(bare_uv_all.mean()),
        "bare_lp_same_unit_uv_mean": float(bare_uv_same.mean()),
        "ratio_quart_over_bare_median": float(quart_uv.median() / bare_uv_all.median()),
        "ratio_quart_over_bare_mean": float(quart_uv.mean() / bare_uv_all.mean()),
        "benin_2021_jus_bare_litre_n": int(len(uv21_l)),
        "benin_2021_jus_bare_litre_uv_median": float(uv21_l.median()),
        "benin_2021_jus_bare_litre_uv_mean": float(uv21_l.mean()),
        "nsu_nat_litre_quart_rows": int(len(nsu_ben_l_quart)),
        "nsu_nat_litre_quart_products": sorted(nsu_ben_l_quart["produitID"].astype(int).unique().tolist()),
        "nsu_nat_jus_litre_taille_codes": sorted(nsu_ben_jus["tailleID"].astype(int).tolist()),
        "counterfactual_q25": ben_cf_q25.summary,
        "counterfactual_no_declared_factor": ben_cf_undeclared.summary,
    }

    # --- Senegal 2018-19 Kg / Moyen ---
    _, sen18_num = raw_frames[("Senegal", "2018-19")]
    p36 = sen18_num["s07bq01"] == 36
    km_raw = sen18_num[(sen18_num["s07bq03b"] == 100) & (sen18_num["s07bq03c"] == 2)]
    sen_bare_kg = p36 & (sen18_num["s07bq07b"] == 100) & (sen18_num["s07bq07c"] == 0) & (sen18_num["s07bq07a"] > 0) & (sen18_num["s07bq08"] > 0)
    sen_bare_same = sen_bare_kg & (sen18_num["s07bq03b"] == 100) & (sen18_num["s07bq03c"] == 0)
    sen_morc_moy = p36 & (sen18_num["s07bq03b"] == 126) & (sen18_num["s07bq03c"] == 2) & (sen18_num["s07bq07b"] == 126) & (sen18_num["s07bq07c"] == 2) & (sen18_num["s07bq07a"] > 0) & (sen18_num["s07bq08"] > 0)
    sen_bare_uv = sen18_num.loc[sen_bare_kg, "s07bq08"] / sen18_num.loc[sen_bare_kg, "s07bq07a"]
    sen_bare_same_uv = sen18_num.loc[sen_bare_same, "s07bq08"] / sen18_num.loc[sen_bare_same, "s07bq07a"]
    sen_morc_uv = sen18_num.loc[sen_morc_moy, "s07bq08"] / sen18_num.loc[sen_morc_moy, "s07bq07a"]
    if len(km_raw) != 1 or int(km_raw["s07bq01"].iloc[0]) != 36:
        raise ValueError("Expected one Kg / Moyen line, for product 36")
    km_uv = float((km_raw["s07bq08"] / km_raw["s07bq07a"]).iloc[0])

    nsu_sen = get_dataframe(root / "Senegal/2021-22/Data/ehcvm_nsu_sen2021_nat.dta", convert_categoricals=False)
    nsu_sen_kg_sized = nsu_sen[(nsu_sen["uniteID"] == 100) & (nsu_sen["tailleID"] != 0)]

    sen_fa = fa_map["Senegal"] if "Senegal" in fa_map else Country("Senegal").food_acquired()
    sen_i_fn = Country("Senegal")["2018-19"].formatting_functions["i"]
    km_ids = set(km_raw[["grappe", "menage"]].apply(sen_i_fn, axis=1).astype(str))
    km_srv_mask = (
        (sen_fa.index.get_level_values("t") == "2018-19")
        & sen_fa.index.get_level_values("i").astype(str).isin(km_ids)
        & (sen_fa.index.get_level_values("u").astype(str) == "Kg")
        & sen_fa.index.get_level_values("j").astype(str).str.contains("thiof", case=False, na=False)
    )

    senegal_summary = {
        "source_rows": int(len(km_raw)),
        "served_rows": int(km_srv_mask.sum()),
        "quantity": float(sen_fa.loc[km_srv_mask, "Quantity"].sum()),
        "expenditure": float(sen_fa.loc[km_srv_mask, "Expenditure"].sum()),
        "kg_moyen_uv": km_uv,
        "bare_kg_all_n": int(len(sen_bare_uv)),
        "bare_kg_same_unit_n": int(len(sen_bare_same_uv)),
        "bare_kg_uv_median": float(sen_bare_uv.median()),
        "bare_kg_uv_q25": float(sen_bare_uv.quantile(0.25)),
        "bare_kg_uv_q75": float(sen_bare_uv.quantile(0.75)),
        "ratio_kg_moyen_over_bare_median": float(km_uv / sen_bare_uv.median()),
        "morceau_moyen_n": int(len(sen_morc_uv)),
        "morceau_moyen_uv_median": float(sen_morc_uv.median()),
        "ratio_kg_moyen_over_morceau_moyen_median": float(km_uv / sen_morc_uv.median()),
        "nsu_nat_kg_sized_rows": int(len(nsu_sen_kg_sized)),
    }

    return {
        "wave_scans": wave_scans,
        "benin_litre_quart": benin_summary,
        "senegal_kg_moyen": senegal_summary,
    }


def audit_senegal_size_synonyms(
    *, food_acquired: pd.DataFrame | None = None,
) -> SenegalSizeSynonymResult:
    """Audit GH #1454(a): Senegal code-7 size spelling split across waves and NSU.

    The NSU weights are joined by numeric size code (``ehcvm.nsu_unit_weights``),
    so the spelling of the size is not part of that key.  That is a reading of
    the code; no before-and-after count of join misses is made here.
    """
    root = countries_root()
    within_wave_disagreements: dict[str, int] = {}
    raw_code7_counts: dict[str, dict[str, Any]] = {}
    for wave, yr in (("2018-19", "2018"), ("2021-22", "2021")):
        p = root / f"Senegal/{wave}/Data/s07b_me_sen{yr}.dta"
        vmap = get_categorical_mapping(str(p))
        df_num = get_dataframe(p, convert_categoricals=False)
        df_cat = get_dataframe(p, convert_categoricals=True)
        pos = pd.to_numeric(df_num["s07bq03a"], errors="coerce").gt(0)
        both = df_num["s07bq03c"].notna() & df_num["s07bq07c"].notna() & pos
        same_code = (df_num.loc[both, "s07bq03c"] == df_num.loc[both, "s07bq07c"]).to_numpy()
        k3 = ehcvm._keys(df_cat.loc[both, "s07bq03c"]).to_numpy()
        k7 = ehcvm._keys(df_cat.loc[both, "s07bq07c"]).to_numpy()
        same_key = (k3 == k7) & pd.notna(k3) & pd.notna(k7)
        within_wave_disagreements[wave] = int((same_code != same_key).sum())
        raw_lbl = vmap.get("s07bq03c", {}).get(7)
        raw_code7_counts[wave] = {
            "raw_label": raw_lbl,
            "served_size_label": ehcvm.size_label(raw_lbl),
            "s07bq03c_pos_rows": int(((df_num["s07bq03c"] == 7) & pos).sum()),
            "s07bq07c_rows": int((df_num["s07bq07c"] == 7).sum()),
        }

    nsu_nat = get_dataframe(
        root / "Senegal/2021-22/Data/ehcvm_nsu_sen2021_nat.dta",
        convert_categoricals=False,
    )
    nsu_sizes = (
        nsu_nat.groupby(["tailleID", "tailleNom"], dropna=False)
        .size()
        .rename("rows")
        .reset_index()
    )

    sen_fa = food_acquired if food_acquired is not None else Country("Senegal").food_acquired()
    sen_ukg = Country("Senegal")._unit_kg_factors()
    sen_kf = T.food_kg_factors(sen_fa, volume_as_mass=True, unit_kg=sen_ukg)
    sen_u = sen_fa.index.get_level_values("u").astype(str)
    sen_t = sen_fa.index.get_level_values("t").astype(str)

    tp_mask = pd.Series(sen_u).str.contains(r"\(Très petite?\)$", regex=True).to_numpy()
    tp_df = pd.DataFrame({
        "t": sen_t[tp_mask],
        "u": sen_u[tp_mask],
        "src": sen_kf["KgFactorSource"].astype(str).to_numpy()[tp_mask],
    })
    breakdown = (
        tp_df.groupby(["t", "u"])
        .agg(
            rows=("src", "size"),
            survey_kg=("src", lambda s: int((s == "survey_kg").sum())),
            unit=("src", lambda s: int((s == "unit").sum())),
            other=("src", lambda s: int((~s.isin(["survey_kg", "unit"])).sum())),
        )
        .reset_index()
    )

    new_u = np.asarray(
        [normalize_senegal_size_synonym(u) for u in sen_u], dtype=object,
    )
    tmask_21 = (sen_t == "2021-22") & pd.Series(sen_u).str.endswith("(Très petite)").to_numpy()
    cf = simulate_food_kg_counterfactual(
        sen_fa,
        target_mask=tmask_21,
        new_u_values=new_u,
        volume_as_mass=True,
        unit_kg=sen_ukg,
        baseline_factors=sen_kf,
    )

    u18_bases = sorted({
        u[: -len(" (Très petit)")]
        for u, t in zip(sen_u, sen_t)
        if t == "2018-19" and u.endswith(" (Très petit)")
    })
    u21_bases = sorted({
        u[: -len(" (Très petite)")]
        for u, t in zip(sen_u, sen_t)
        if t == "2021-22" and u.endswith(" (Très petite)")
    })
    shared_bases = sorted(set(u18_bases) & set(u21_bases))

    b18 = breakdown[breakdown["t"] == "2018-19"]
    b21 = breakdown[breakdown["t"] == "2021-22"]
    summary = {
        "raw_code7": raw_code7_counts,
        "within_wave_size_disagreements": within_wave_disagreements,
        "served_2018_tres_petit_rows": int(b18["rows"].sum()),
        "served_2018_tres_petit_survey_kg": int(b18["survey_kg"].sum()),
        "served_2021_tres_petite_rows": int(b21["rows"].sum()),
        "served_2021_tres_petite_survey_kg": int(b21["survey_kg"].sum()),
        "served_2018_bases": u18_bases,
        "served_2021_bases": u21_bases,
        "shared_split_bases": shared_bases,
        "nsu_code7_spellings": sorted(
            nsu_nat.loc[nsu_nat["tailleID"] == 7, "tailleNom"].dropna().astype(str).unique().tolist()
        ),
        "distinct_u_before": cf.summary["distinct_u_before"],
        "distinct_u_after": cf.summary["distinct_u_after"],
        "counterfactual_rows_moved": cf.summary["rows_moved_total"],
        "counterfactual_rows_moved_other": cf.summary["rows_moved_other"],
    }
    return SenegalSizeSynonymResult(
        served_breakdown=breakdown,
        nsu_size_labels=nsu_sizes,
        counterfactual=cf,
        summary=summary,
    )


def audit_togo_code_98(
    *, food_acquired: pd.DataFrame | None = None,
) -> TogoCode98Result:
    """Audit GH #1454(b): Togo Section 7B size code ``98`` and NSU codebook evidence."""
    root = countries_root()
    p18 = root / "Togo/2018/Data1/s07b_me_tgo2018.dta"
    p21 = root / "Togo/2021-22/Data/s07b_me_tgo2021.dta"
    p_nsu = root / "Togo/2021-22/Data/ehcvm_nsu_tgo2021.dta"

    vmap18 = get_categorical_mapping(str(p18))
    vmap21 = get_categorical_mapping(str(p21))
    vmap_nsu = get_categorical_mapping(str(p_nsu))
    num18 = get_dataframe(p18, convert_categoricals=False)
    num21 = get_dataframe(p21, convert_categoricals=False)
    nsu_tgo = get_dataframe(p_nsu, convert_categoricals=False)

    tgo_fa = food_acquired if food_acquired is not None else Country("Togo").food_acquired()
    tgo_ukg = Country("Togo")._unit_kg_factors()
    tgo_kf = T.food_kg_factors(tgo_fa, volume_as_mass=True, unit_kg=tgo_ukg)
    tgo_u = tgo_fa.index.get_level_values("u").astype(str)
    tgo_t = tgo_fa.index.get_level_values("t").astype(str)
    t98_mask = pd.Series(tgo_u).str.endswith("(98)").to_numpy()

    t98_frame = pd.DataFrame({
        "t": tgo_t[t98_mask],
        "j": tgo_fa.index.get_level_values("j").astype(str)[t98_mask],
        "u": tgo_u[t98_mask],
        "s": tgo_fa.index.get_level_values("s").astype(str)[t98_mask],
        "Quantity": pd.to_numeric(tgo_fa["Quantity"], errors="coerce").to_numpy(dtype=float)[t98_mask],
        "Expenditure": pd.to_numeric(tgo_fa["Expenditure"], errors="coerce").to_numpy(dtype=float)[t98_mask],
        "kg_per_unit": pd.to_numeric(tgo_kf["kg_per_unit"], errors="coerce").to_numpy(dtype=float)[t98_mask],
        "KgFactorSource": tgo_kf["KgFactorSource"].astype(str).to_numpy()[t98_mask],
    })
    by_unit = (
        t98_frame.groupby(["u", "KgFactorSource"], dropna=False)
        .agg(
            rows=("Quantity", "size"),
            purchased=("s", lambda s: int((s == "purchased").sum())),
            produced=("s", lambda s: int((s == "produced").sum())),
            inkind=("s", lambda s: int((s == "inkind").sum())),
            valued=("Expenditure", lambda s: int(s.notna().sum())),
            qty_sum=("Quantity", "sum"),
            exp_sum=("Expenditure", "sum"),
            kg_per_unit_median=("kg_per_unit", "median"),
        )
        .reset_index()
        .sort_values("rows", ascending=False)
        .reset_index(drop=True)
    )
    by_item_unit = (
        t98_frame.groupby(["j", "u", "KgFactorSource"], dropna=False)
        .agg(
            rows=("Quantity", "size"),
            valued=("Expenditure", lambda s: int(s.notna().sum())),
            kg_per_unit_median=("kg_per_unit", "median"),
        )
        .reset_index()
        .sort_values("rows", ascending=False)
        .reset_index(drop=True)
    )

    folded_u = pd.Series(tgo_u).str.replace(r" \(98\)$", "", regex=True).to_numpy(dtype=object)
    fold_cf = simulate_food_kg_counterfactual(
        tgo_fa,
        target_mask=t98_mask,
        new_u_values=folded_u,
        volume_as_mass=True,
        unit_kg=tgo_ukg,
        baseline_factors=tgo_kf,
    )

    nsu_taille_vmap = {int(k): str(v) for k, v in (vmap_nsu.get("tailleID") or {}).items()}
    nsu_unite_vmap = {int(k): str(v) for k, v in (vmap_nsu.get("uniteID") or {}).items()}
    renamed_u = pd.Series(tgo_u).str.replace(r" \(98\)$", " (Autre taille 1)", regex=True).to_numpy(dtype=object)
    rename_cf = simulate_food_kg_counterfactual(
        tgo_fa,
        target_mask=t98_mask,
        new_u_values=renamed_u,
        volume_as_mass=True,
        unit_kg=tgo_ukg,
        baseline_factors=tgo_kf,
    )

    summary = {
        "source_2018_s07bq03c_98_rows": int((num18["s07bq03c"] == 98).sum()),
        "source_2018_s07bq07c_98_rows": int((num18["s07bq07c"] == 98).sum()),
        "source_2018_both_98_rows": int(((num18["s07bq03c"] == 98) & (num18["s07bq07c"] == 98)).sum()),
        "source_2018_unit_98_rows": int(((num18["s07bq03b"] == 98) | (num18["s07bq07b"] == 98)).sum()),
        "source_2018_size_label_98": vmap18.get("s07bq03c", {}).get(98),
        "source_2021_s07bq03c_98_rows": int((num21["s07bq03c"] == 98).sum()),
        "source_2021_s07bq07c_98_rows": int((num21["s07bq07c"] == 98).sum()),
        "source_2021_size_label_98": vmap21.get("s07bq03c", {}).get(98),
        "nsu_2021_taille_label_98": nsu_taille_vmap.get(98),
        "nsu_2021_taille_label_99": nsu_taille_vmap.get(99),
        "nsu_2021_taille_98_data_rows": int((nsu_tgo["tailleID"] == 98).sum()),
        "nsu_2021_unite_label_114": nsu_unite_vmap.get(114),
        "served_98_rows": int(t98_mask.sum()),
        "served_98_waves": sorted(set(tgo_t[t98_mask].tolist())),
        "served_98_distinct_units": int(t98_frame["u"].nunique()),
        "served_98_distinct_items": int(t98_frame["j"].nunique()),
        "served_98_factored_rows": fold_cf.summary["target_factored_before"],
        "served_98_unfactored_rows": int(t98_mask.sum()) - fold_cf.summary["target_factored_before"],
        "served_98_kg_current": fold_cf.summary["target_kg_before"],
        "served_98_kg_folded_bare": fold_cf.summary["target_kg_after"],
        "served_98_kg_fold_delta": fold_cf.summary["target_kg_delta"],
        "rename_distinct_u_before": rename_cf.summary["distinct_u_before"],
        "rename_distinct_u_after": rename_cf.summary["distinct_u_after"],
        "rename_rows_moved_target": rename_cf.summary["rows_moved_target"],
        "rename_rows_moved_other": rename_cf.summary["rows_moved_other"],
        "rename_kg_delta": rename_cf.summary["target_kg_delta"],
    }
    return TogoCode98Result(
        served_by_unit=by_unit,
        served_by_item_unit=by_item_unit,
        fold_counterfactual=fold_cf,
        summary=summary,
    )


def audit_nonisa_bare_to_sized_ukg(
    *, food_acquired_by_country: Mapping[str, pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Audit GH #1454(c): merged ``u_kg`` across all 5 non-ISA EHCVM countries."""
    fa_map = dict(food_acquired_by_country or {})
    rows: list[dict[str, Any]] = []
    for country in NONISA_EHCVM_COUNTRIES:
        c_obj = Country(country)
        ukg = c_obj._unit_kg_factors()
        cm_u = c_obj.categorical_mapping.get("u")
        pref_set: set[str] = set()
        if cm_u is not None and "Preferred Label" in getattr(cm_u, "columns", ()):
            pref_set = set(cm_u["Preferred Label"].astype(str).str.strip().str.lower())
        config_overlap = sorted(k for k in ukg if k in pref_set)

        if country in fa_map:
            fa = fa_map[country]
            hits = audit_bare_to_sized_ukg(
                fa.index.get_level_values("u"), ukg,
            )
            served_checked = True
            bare_hits, sized_hits, sized_misses = (
                int(hits.loc[hits["match_kind"] == k, "rows"].sum())
                for k in ("exact_bare_hit", "exact_sized_hit", "sized_miss")
            )
            served_rows = int(len(fa))
        else:
            served_checked = False
            bare_hits = sized_hits = sized_misses = served_rows = pd.NA

        rows.append({
            "country": country,
            "u_kg_keys": tuple(sorted(ukg.keys())),
            "u_kg_count": len(ukg),
            "config_u_pref_overlap": tuple(config_overlap),
            "served_checked": served_checked,
            "served_rows": served_rows,
            "served_bare_hits": bare_hits,
            "served_sized_hits": sized_hits,
            "served_sized_misses": sized_misses,
        })
    return pd.DataFrame(rows)


def audit_code_prefixed_metric_labels(
    *,
    food_acquired_by_country: Mapping[str, pd.DataFrame] | None = None,
    include_all_org_tables: bool = True,
) -> CodePrefixedMetricResult:
    """Audit GH #1454(d): ``<int>. <metric>`` code-prefixed unit labels across the corpus."""
    root = countries_root()
    fa_map = dict(food_acquired_by_country or {})

    # 1) u tables of every country with a data_scheme.yml
    no_u_table: list[str] = []
    org_rows: list[dict[str, Any]] = []
    scan_countries = (
        sorted(p.name for p in root.iterdir() if (p / "_" / "data_scheme.yml").exists())
        if include_all_org_tables
        else sorted(fa_map.keys() or ("Benin", "Senegal", "Togo"))
    )
    for c in scan_countries:
        u_tbl = Country(c).categorical_mapping.get("u")
        if u_tbl is None or "Preferred Label" not in getattr(u_tbl, "columns", ()):
            no_u_table.append(c)
            continue
        kc = _categorical_key_column(u_tbl)
        for raw, pref in zip(u_tbl[kc], u_tbl["Preferred Label"]):
            raw_s, pref_s = str(raw), str(pref)
            if prefix_stripping_changes_parse(raw_s):
                org_rows.append({
                    "country": c,
                    "raw_label": raw_s,
                    "preferred_label": pref_s,
                    "parse_current": T._parse_explicit_metric(raw_s),
                    "parse_disambiguated": parse_explicit_metric_disambiguated(raw_s),
                    "preferred_has_no_prefix": not bool(CODE_PREFIX_RE.match(pref_s)),
                })
    org_df = pd.DataFrame(
        org_rows,
        columns=["country", "raw_label", "preferred_label", "parse_current", "parse_disambiguated", "preferred_has_no_prefix"],
    ).drop_duplicates().reset_index(drop=True)

    # 2) Raw Stata s07bq03b / s07bq07b across the 6 held non-ISA waves
    raw_rows: list[dict[str, Any]] = []
    for country, wave, rel in HELD_NONISA_S07B:
        vmap = get_categorical_mapping(str(root / country / wave / rel))
        for col in ("s07bq03b", "s07bq07b"):
            for code, lbl in sorted((vmap.get(col) or {}).items()):
                if prefix_stripping_changes_parse(lbl):
                    raw_rows.append({
                        "country": country,
                        "wave": wave,
                        "variable": col,
                        "code": int(code),
                        "label": str(lbl),
                        "parse_current": T._parse_explicit_metric(lbl),
                        "parse_disambiguated": parse_explicit_metric_disambiguated(lbl),
                    })
    raw_df = pd.DataFrame(
        raw_rows,
        columns=["country", "wave", "variable", "code", "label", "parse_current", "parse_disambiguated"],
    )

    # 3) var/food_acquired.parquet, read directly because the raw label is only
    # there: whatever file is on disk, no freshness check; 4) served food_acquired
    l2_rows: list[dict[str, Any]] = []
    l2_read: list[str] = []
    srv_rows: list[dict[str, Any]] = []
    for country in ("Benin", "Senegal", "Togo"):
        fa = fa_map[country] if country in fa_map else Country(country).food_acquired()
        srv_u = fa.index.get_level_values("u").astype(str)
        for u in sorted(set(srv_u)):
            if prefix_stripping_changes_parse(u):
                srv_rows.append({
                    "country": country,
                    "u": u,
                    "rows": int((srv_u == u).sum()),
                    "parse_current": T._parse_explicit_metric(u),
                    "parse_disambiguated": parse_explicit_metric_disambiguated(u),
                })

        pq_path = data_root() / country / "var" / "food_acquired.parquet"
        if pq_path.exists():
            l2_read.append(country)
            pq = pd.read_parquet(pq_path)
            pq_u = pq.index.get_level_values("u").astype(str)
            qty = pd.to_numeric(pq["Quantity"], errors="coerce")
            for u in sorted(set(pq_u)):
                if prefix_stripping_changes_parse(u):
                    m = pq_u == u
                    l2_rows.append({
                        "country": country,
                        "u": u,
                        "rows": int(m.sum()),
                        "quantity_sum": float(qty[m].sum()),
                        "parse_current": T._parse_explicit_metric(u),
                        "parse_disambiguated": parse_explicit_metric_disambiguated(u),
                    })

    l2_df = pd.DataFrame(
        l2_rows,
        columns=["country", "u", "rows", "quantity_sum", "parse_current", "parse_disambiguated"],
    )
    srv_df = pd.DataFrame(
        srv_rows,
        columns=["country", "u", "rows", "parse_current", "parse_disambiguated"],
    )
    summary = {
        "org_table_prefix_sensitive_count": int(len(org_df)),
        "org_tables_scanned": len(scan_countries) - len(no_u_table),
        "org_countries_without_u_table": no_u_table,
        "org_table_all_preferred_unprefixed": bool(org_df["preferred_has_no_prefix"].all()) if len(org_df) else None,
        "org_table_countries": sorted(org_df["country"].unique().tolist()) if len(org_df) else [],
        "raw_stata_prefix_sensitive_count": int(len(raw_df)),
        "l2_parquets_read": l2_read,
        "l2_parquet_prefix_sensitive_labels": int(len(l2_df)),
        "l2_parquet_prefix_sensitive_rows": int(l2_df["rows"].sum()) if len(l2_df) else 0,
        "served_prefix_sensitive_labels": int(len(srv_df)),
        "served_prefix_sensitive_rows": int(srv_df["rows"].sum()) if len(srv_df) else 0,
    }
    return CodePrefixedMetricResult(
        org_table_hits=org_df,
        raw_stata_hits=raw_df,
        l2_parquet_hits=l2_df,
        served_hits=srv_df,
        summary=summary,
    )
