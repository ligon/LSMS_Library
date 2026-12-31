"""Read-only instrument-backed audit of ``plot_labor.source`` taxonomy & containment (GH #1121).

Read-only, and imported by no country or core table builder.  The containment
buckets are a proposal to compare against; the ruling is open, and the current
``total_*_labor_days`` selectors do what their contract says.

Scope (GH #1121 Tier C, post-PR #1186 Mali casing repair):
  1. Static corpus inventory across all countries under ``countries_root()``:
     enumerates all ``plot_labor``-declaring countries, their native index
     shapes, declared columns, ``harmonize_labor_source`` org tables, and the
     ``source`` labels found in config and scripts.  It recognises a fixed list
     of literals, so a new or computed label is not found; what is served was
     checked for the two Ghana surveys only.  Also the semantic overload of ``'other'`` (free/exchange mutual aid in six ISA
     countries vs. a residual category in GhanaSPS).
  2. Non-destructive hierarchical containment projection and counterfactual
     comparison against ``transformations.total_labor_days``,
     ``total_family_labor_days``, and ``total_hired_labor_days``:
       - Preserves native fine-grained ``Preferred`` ``source`` values at
         ``Country`` level.
       - Maps fine-grained labels into five buckets:
         ``own_household``, ``hired_paid``, ``communal_exchange``,
         ``residual_other``, and ``conflated_nonfamily``.  GhanaSPS 2009-10
         ``family`` also holds exchange labour (A362), so ``own_household`` is a
         mixed scope in that wave and is flagged as such.
       - Refuses to misfile any conflated non-family label (e.g.
         ``'exchange/hired'``) into pure ``hired_paid`` or pure
         ``communal_exchange``, refuses to conflate GhanaSPS residual
         ``'other'`` with ISA free/exchange ``'other'``, and refuses to sum
         non-additive wage-rate columns across colliding hired rows.
  3. Held-data forensic auditors for ``GhanaSPS`` (7-value vocabulary across
     2009-10 / 2013-14 / 2017-18) and ``GhanaLSS`` (1987-88 & 1988-89 Section 9
     Part D: ``hired`` carries only a cost, ``exchange`` only person-days).

One country per frame: a frame that carries a key dimension as a column, or an
unnamed or repeated index level, is refused.
"""
from __future__ import annotations

import ast
import warnings
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from lsms_library import transformations as tr
from lsms_library.country import Country
from lsms_library.derivations import union_keys
from lsms_library.local_tools import all_dfs_from_orgfile, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml


#: Countries where ``plot_labor.source == 'other'`` explicitly denotes
#: free / exchange / mutual-aid labor (verified from country configs & scripts).
CORPUS_ISA_EXCHANGE_OTHER_COUNTRIES: frozenset[str] = frozenset({
    "Ethiopia",
    "Malawi",
    "Mali",
    "Niger",
    "Nigeria",
    "Uganda",
})

#: Countries where ``plot_labor.source == 'other'`` is a residual category
#: rather than free/exchange labor.  Its days come from recorded workers and
#: durations; the "Other (specify)" text is a separate field with its own count.
CORPUS_RESIDUAL_OTHER_COUNTRIES: frozenset[str] = frozenset({
    "GhanaSPS",
})

GHANASPS_W1_SOURCES: tuple[str, ...] = ("casual", "permanent", "family")
GHANASPS_LATER_SOURCES: tuple[str, ...] = ("self", "family", "communal", "hired", "other")
GHANASPS_ALL_SOURCES: tuple[str, ...] = (
    "casual",
    "communal",
    "family",
    "hired",
    "other",
    "permanent",
    "self",
)
GHANALSS_SOURCES: tuple[str, ...] = ("exchange", "hired")

#: Proposed containment buckets.
CONTAINMENT_BUCKETS: tuple[str, ...] = (
    "own_household",
    "hired_paid",
    "communal_exchange",
    "residual_other",
    "conflated_nonfamily",
)

#: Bucket assignments that do not depend on the country.  ``communal`` and
#: ``exchange`` share a bucket as a proposal: GhanaLSS's notes keep them apart.
UNAMBIGUOUS_SOURCE_TO_BUCKET: dict[str, str] = {
    "self": "own_household",
    "family": "own_household",
    "hired": "hired_paid",
    "casual": "hired_paid",
    "permanent": "hired_paid",
    "exchange": "communal_exchange",
    "communal": "communal_exchange",
    "free_or_exchange": "communal_exchange",
    "exchange/hired": "conflated_nonfamily",
    "hired/exchange": "conflated_nonfamily",
    "exchange_or_hired": "conflated_nonfamily",
    "hired_or_exchange": "conflated_nonfamily",
}

#: Additive measure columns that may be summed when collapsing fine-grained
#: sources into coarser containment buckets.
ADDITIVE_LABOR_COLUMNS: tuple[str, ...] = ("PersonDays", "Wage", "Cost")

#: Non-additive wage-rate columns (GhanaSPS) that MUST NEVER be summed across
#: colliding rows.
NON_ADDITIVE_RATE_COLUMNS: tuple[str, ...] = (
    "WageRateMen",
    "WageRateWomen",
    "WageRateChildren",
)

#: Concrete Tier-C design options compared in GH #1121.
TIER_C_DESIGN_OPTIONS: dict[str, dict[str, Any]] = {
    "option_a_build_collapse": {
        "name": "Destructive Country-Level Build Collapse",
        "recommended": False,
        "cache_hashes_moved": "all GhanaSPS & GhanaLSS plot_labor waves",
        "preserves_native_grain": False,
        "preserves_2009_contract_split": False,
        "preserves_self_vs_family": False,
        "avoids_naive_rename_collisions": True,
        "avoids_conflation": False,
        "summary": (
            "Not recommended here: destroys 2009-10 casual/permanent contract split and "
            "2013-14/2017-18 self/family split, breaks tests/test_ghanasps_plot_labor.py, "
            "masks 2009-10 family superset scope (includes communal/exchange per A362), "
            "and conflates GhanaSPS residual 'other' with ISA free/exchange 'other'."
        ),
    },
    "option_b_flat_rename": {
        "name": "Flat API-Time Index Rename Without Reaggregation",
        "recommended": False,
        "cache_hashes_moved": "0 (or country-wide if categorical_mapping.org edited)",
        "preserves_native_grain": False,
        "preserves_2009_contract_split": False,
        "preserves_self_vs_family": False,
        "avoids_naive_rename_collisions": False,
        "avoids_conflation": False,
        "summary": (
            "Not recommended here: renaming source without summing produces 1,253 colliding "
            "casual+permanent (plot, season, stage) keys (2,506 rows) in GhanaSPS "
            "2009-10, 6,828 colliding self+family (plot, stage) keys (13,656 rows) "
            "in 2013-14, and 9,000 colliding keys (18,000 rows) in 2017-18, "
            "breaking index uniqueness and rate semantics."
        ),
    },
    "option_c_read_time_containment": {
        "name": "Native Country Preservation + Read-Time Hierarchical Containment & Selectors",
        "recommended": True,
        "cache_hashes_moved": "0",
        "preserves_native_grain": True,
        "preserves_2009_contract_split": True,
        "preserves_self_vs_family": True,
        "avoids_naive_rename_collisions": True,
        "avoids_conflation": True,
        "summary": (
            "Recommended here, not ruled: keep native Preferred source labels "
            "untouched at Country level. Provide an explicit "
            "country-and-wave-aware read-time containment map (own_household, "
            "hired_paid, communal_exchange, residual_other, conflated_nonfamily) "
            "with additive-only reaggregation, rate-collision refusal, wave-scope "
            "disclosure for GhanaSPS 2009-10 family, and opt-in containment selectors "
            "for transformations.total_*_labor_days."
        ),
    },
    "option_d_aggregate_column_contract_b": {
        "name": "harmonize_labor_source Aggregate Column Under Contract B",
        "recommended": False,
        "cache_hashes_moved": "all tables in every country whose categorical_mapping.org is edited",
        "preserves_native_grain": True,
        "preserves_2009_contract_split": True,
        "preserves_self_vs_family": True,
        "avoids_naive_rename_collisions": True,
        "avoids_conflation": True,
        "summary": (
            "Viable secondary path only if paired with additive-only reaggregation, "
            "rate-collision guards, per-country disambiguation of 'other', and "
            "wave-scope caveats. Higher operational cost than Option C because "
            "editing _/categorical_mapping.org invalidates every cached table hash "
            "for each modified country and requires extending Country._relabel_j "
            "to non-j levels."
        ),
    },
}

_KNOWN_SOURCE_LITERALS: frozenset[str] = frozenset({
    "family",
    "hired",
    "other",
    "exchange",
    "communal",
    "free_or_exchange",
    "self",
    "casual",
    "permanent",
    "exchange/hired",
    "Family",
    "Hired",
    "Other",
})

_SOURCE_CONST_NAMES: frozenset[str] = frozenset({
    "LABOR_SOURCE_FAMILY",
    "LABOR_SOURCE_HIRED",
    "LABOR_SOURCE_OTHER",
    "LABOR_FAMILY",
    "LABOR_HIRED",
    "LABOR_OTHER",
    "LABOR_HIRED_SOURCE",
})


def _extract_static_sources_from_python(path: Path) -> set[str]:
    """Extract literal plot_labor ``source`` values from a Python script via AST."""
    text = path.read_text(encoding="utf-8", errors="replace")
    tree = ast.parse(text, filename=str(path))
    found: set[str] = set()

    def _collect_strings(node: ast.AST) -> set[str]:
        vals: set[str] = set()
        for sub in ast.walk(node):
            if isinstance(sub, ast.Constant) and isinstance(sub.value, str):
                if sub.value in _KNOWN_SOURCE_LITERALS:
                    vals.add(sub.value)
        return vals

    for node in ast.walk(tree):
        # 1. Explicit module/function constants such as LABOR_SOURCE_FAMILY = 'family'
        if isinstance(node, ast.Assign):
            targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if any(t in _SOURCE_CONST_NAMES for t in targets):
                found |= _collect_strings(node.value)
            elif any(
                t in ("LABOR_SOURCES", "_W1_SOURCE_OFFSETS", "_LATER_SOURCE_COLUMNS")
                for t in targets
            ):
                found |= _collect_strings(node.value)
        # 2. Dict literals with key 'source': '<literal>'
        elif isinstance(node, ast.Dict):
            for k, v in zip(node.keys, node.values):
                if (
                    isinstance(k, ast.Constant)
                    and k.value == "source"
                    and isinstance(v, ast.Constant)
                    and isinstance(v.value, str)
                    and v.value in _KNOWN_SOURCE_LITERALS
                ):
                    found.add(v.value)
        # 3. Call keywords source='<literal>'
        elif isinstance(node, ast.Call):
            for kw in node.keywords:
                if (
                    kw.arg == "source"
                    and isinstance(kw.value, ast.Constant)
                    and isinstance(kw.value.value, str)
                    and kw.value.value in _KNOWN_SOURCE_LITERALS
                ):
                    found.add(kw.value.value)
        # 4. Loop over source tuple: for source in ('family', 'hired'):
        elif isinstance(node, ast.For):
            if isinstance(node.target, ast.Name) and node.target.id in ("source", "src"):
                found |= _collect_strings(node.iter)
            elif isinstance(node.target, ast.Tuple):
                names = [e.id for e in node.target.elts if isinstance(e, ast.Name)]
                if any(n in ("source", "src") for n in names):
                    found |= _collect_strings(node.iter)
    return found


def inventory_corpus_plot_labor_sources(root: Path | None = None) -> dict[str, Any]:
    """Statically inventory ``plot_labor.source`` across every country in the corpus.

    Reads only ``_/data_scheme.yml``, ``_/categorical_mapping.org``, and
    country/wave ``plot_labor`` Python scripts under *root* (defaults to
    ``countries_root()``).  Never invokes ``Country(c).plot_labor()`` or reads
    any microdata file.
    """
    croot = Path(root) if root is not None else Path(countries_root())
    all_dirs = sorted(p.name for p in croot.iterdir() if p.is_dir() and not p.name.startswith("."))
    with_scheme = sorted(
        name for name in all_dirs if (croot / name / "_" / "data_scheme.yml").is_file()
    )

    per_country: dict[str, dict[str, Any]] = {}
    non_declaring: list[str] = []

    for country in with_scheme:
        ds_path = croot / country / "_" / "data_scheme.yml"
        ds = load_yaml(ds_path) or {}
        scheme = (ds.get("Data Scheme") or {}).get("plot_labor")
        if scheme is None:
            non_declaring.append(country)
            continue

        index_spec = scheme.get("index", "") if isinstance(scheme, dict) else str(scheme)
        columns = (
            [k for k in scheme.keys() if k not in ("index", "materialize")]
            if isinstance(scheme, dict)
            else []
        )

        # Inspect harmonize_labor_source org table if present.
        cm_path = croot / country / "_" / "categorical_mapping.org"
        org_labels: list[str] = []
        has_org_table = False
        if cm_path.is_file():
            tables = all_dfs_from_orgfile(cm_path, encoding="utf-8")
            if "harmonize_labor_source" in tables:
                has_org_table = True
                tbl = tables["harmonize_labor_source"]
                if "Preferred Label" in tbl.columns:
                    org_labels = sorted(
                        {
                            str(v).strip()
                            for v in tbl["Preferred Label"].dropna().tolist()
                            if str(v).strip()
                        }
                    )

        # Inspect wave and country plot_labor scripts + shared country helpers.
        cdir = croot / country
        wave_scripts = sorted(
            str(p.relative_to(cdir)) for p in cdir.rglob("*plot_labor*.py")
        )
        py_candidates = sorted(
            set(cdir.rglob("*plot_labor*.py")) | set((cdir / "_").glob("*.py"))
        )
        script_sources: set[str] = set()
        for pf in py_candidates:
            txt = pf.read_text(encoding="utf-8", errors="replace")
            if "plot_labor" not in pf.name and "plot_labor" not in txt and "labor_source" not in txt:
                continue
            script_sources |= _extract_static_sources_from_python(pf)

        # For EHCVM-only countries that delegate via shared helper or wave scripts:
        # Mali/Niger/Nigeria/Malawi have explicit org tables or constants; union carefully.
        # "served" in name only: these are the labels found in config and scripts.
        served_sources = sorted(set(org_labels) | script_sources)
        if country == "Mali":
            # Mali's _/categorical_mapping.org is the authoritative Preferred Label set
            # (post-PR #1186); script comments or code constants also emit lowercase.
            served_sources = sorted(org_labels)
        elif country == "Malawi":
            # Malawi's _/categorical_mapping.org is authoritative; malawi.py also
            # uses 'family'/'hired'/'other' in _plot_labor_block.
            served_sources = sorted(org_labels)
        elif country == "Nigeria":
            served_sources = sorted(org_labels)
        elif country == "GhanaSPS":
            served_sources = sorted(org_labels)
        elif country == "GhanaLSS":
            # Filter out 'other' from STAGE = {4: 'other'} which is a stage, not source.
            served_sources = list(GHANALSS_SOURCES)

        if not served_sources:
            raise ValueError(f"no plot_labor source label found for {country}")
        if "other" not in served_sources:
            other_sem = "absent"
        elif country in CORPUS_ISA_EXCHANGE_OTHER_COUNTRIES:
            other_sem = "free_or_exchange"
        elif country in CORPUS_RESIDUAL_OTHER_COUNTRIES:
            other_sem = "residual_specify"
        else:
            other_sem = "unspecified"

        per_country[country] = {
            "index": index_spec,
            "columns": columns,
            "scripts": wave_scripts,
            "has_harmonize_labor_source_org": has_org_table,
            "org_preferred_labels": org_labels,
            "served_sources": served_sources,
            "other_semantics": other_sem,
            "all_lowercase": all(s == s.lower() for s in served_sources),
            "within_core_three": set(served_sources) <= {"family", "hired", "other"},
        }

    corpus_union = sorted({s for info in per_country.values() for s in info["served_sources"]})
    matrix_rows = []
    for country, info in sorted(per_country.items()):
        row: dict[str, Any] = {"country": country}
        sset = set(info["served_sources"])
        for tok in corpus_union:
            row[tok] = tok in sset
        row["other_semantics"] = info["other_semantics"]
        row["all_lowercase"] = info["all_lowercase"]
        matrix_rows.append(row)
    vocab_matrix = pd.DataFrame(matrix_rows).set_index("country") if matrix_rows else pd.DataFrame()

    return {
        "total_country_dirs": len(all_dirs),
        "countries_with_scheme": len(with_scheme),
        "plot_labor_countries": sorted(per_country.keys()),
        "n_plot_labor_countries": len(per_country),
        "non_declaring_countries": non_declaring,
        "corpus_source_union": tuple(corpus_union),
        "all_lowercase": all(info["all_lowercase"] for info in per_country.values()),
        "core_three_countries": sorted(
            c for c, info in per_country.items() if info["within_core_three"]
        ),
        "extended_vocabulary_countries": sorted(
            c for c, info in per_country.items() if not info["within_core_three"]
        ),
        "per_country": per_country,
        "vocabulary_matrix": vocab_matrix,
        "semantic_overloads": {
            "other": {
                "free_or_exchange_countries": sorted(
                    c for c, info in per_country.items() if info["other_semantics"] == "free_or_exchange"
                ),
                "residual_specify_countries": sorted(
                    c for c, info in per_country.items() if info["other_semantics"] == "residual_specify"
                ),
            },
            "family_scope_shift": {
                "GhanaSPS_2009-10": (
                    "2009-10 'family' structurally absorbs self + family + communal/exchange "
                    "(no 'yourself' block; A362 explicitly says '(including exchanged labor)')."
                ),
            },
        },
    }


def classify_labor_source(
    source: str,
    *,
    country: str | None = None,
    wave: str | None = None,
) -> dict[str, Any]:
    """Classify a single fine-grained ``plot_labor.source`` label into a Tier-C bucket.

    Design invariants:
      - Conflated non-family labels (e.g. ``'exchange/hired'``) ALWAYS map to
        ``'conflated_nonfamily'`` and NEVER silently enter ``'hired_paid'`` or
        ``'communal_exchange'``.
      - ``'other'`` is disambiguated by *country*: free/exchange mutual aid in
        :data:`CORPUS_ISA_EXCHANGE_OTHER_COUNTRIES` -> ``'communal_exchange'``;
        GhanaSPS (or an unspecified country) ->
        ``'residual_other'``.
      - GhanaSPS ``2009-10`` ``'family'`` maps to ``'own_household'`` with an
        explicit ``wave_scope_caveat`` noting it structurally includes
        ``self + family + communal/exchange``.
      - Unknown labels raise ``ValueError`` loudly.
    """
    if source is None or (isinstance(source, float) and np.isnan(source)):
        raise ValueError("plot_labor source cannot be missing/NaN")
    raw = str(source).strip()
    if not raw:
        raise ValueError("plot_labor source cannot be empty")
    key = raw.lower()

    caveat: str | None = None
    if key == "other":
        if country in CORPUS_ISA_EXCHANGE_OTHER_COUNTRIES:
            bucket = "communal_exchange"
        else:
            bucket = "residual_other"
            if country is None:
                caveat = (
                    "Country not supplied for 'other'; placed in 'residual_other' "
                    "to avoid conflating GhanaSPS residual other-specify with ISA "
                    "free/exchange labor."
                )
    elif key in UNAMBIGUOUS_SOURCE_TO_BUCKET:
        bucket = UNAMBIGUOUS_SOURCE_TO_BUCKET[key]
    else:
        raise ValueError(
            f"Unrecognized plot_labor.source label {source!r}; add an explicit "
            f"instrument-backed containment rule rather than guessing."
        )

    if country == "GhanaSPS" and str(wave) == "2009-10" and key == "family":
        caveat = (
            "GhanaSPS 2009-10 'family' structurally includes operator ('self') "
            "and communal/exchanged labor (A362: '(including exchanged labor)')."
        )

    return {
        "source": raw,
        "bucket": bucket,
        "country": country,
        "wave": None if wave is None else str(wave),
        "is_conflated": bucket == "conflated_nonfamily",
        "wave_scope_caveat": caveat,
    }


#: ``plot_labor`` key dimensions.  As a column, one of these would be left out of
#: the grouping and rows of different countries, waves or households summed.
KEY_DIMENSIONS: tuple[str, ...] = (
    "country", "t", "v", "i", "plot_id", "stage", "source", "worker", "season", "labor_obs",
)


def _total(values: pd.Series) -> float:
    """Sum as a float; NaN, not 0, where nothing was recorded."""
    return float(pd.to_numeric(values, errors="coerce").astype("float64").sum(min_count=1))


def _require_keyed_layout(df: pd.DataFrame) -> None:
    """Refuse a frame whose index does not hold every key dimension it carries."""
    names = list(df.index.names or [])
    if None in names or len(set(names)) != len(names):
        raise ValueError(f"plot_labor index levels must be named and distinct, got {names}")
    missing = [n for n in ("t", "i", "source") if n not in names]
    if missing:
        raise ValueError(f"plot_labor DataFrame must have {missing} as index level(s)")
    as_columns = [n for n in KEY_DIMENSIONS if n in df.columns]
    if as_columns:
        raise ValueError(
            f"plot_labor key dimension(s) {as_columns} are columns; move them into the index"
        )


def _resolve_row_countries(df: pd.DataFrame, country: str | None) -> list[str | None]:
    names = list(df.index.names or [])
    if "country" in names:
        return [None if pd.isna(v) else str(v) for v in df.index.get_level_values("country")]
    resolved = country if country is not None else df.attrs.get("country")
    return [resolved] * len(df)


def project_labor_source_containment(
    df: pd.DataFrame,
    *,
    country: str | None = None,
    reaggregate: bool = True,
    on_rate_collision: str = "refuse",
) -> pd.DataFrame:
    """Project ``plot_labor`` onto Tier-C containment buckets without mutating *df*.

    Parameters
    ----------
    df : pd.DataFrame
        A ``plot_labor`` DataFrame with ``t``, ``i`` and ``source`` in the
        index, and every other key dimension it carries there too.
    country : str, optional
        Country name used to disambiguate ``'other'`` and attach wave-scope
        disclosures when *df* is not pooled with a ``'country'`` level.
    reaggregate : bool, default True
        When True, sum additive columns (``PersonDays``, ``Wage``, ``Cost``)
        with ``min_count=1`` across rows that collide after bucket projection.
        When False, raise ``ValueError`` if any index keys collide.
    on_rate_collision : {'refuse', 'null_and_count'}, default 'refuse'
        How to handle non-additive wage-rate columns (``WageRateMen``,
        ``WageRateWomen``, ``WageRateChildren``) when two or more rows carrying
        non-null rates, or rows with different ``WageUnit``, collide into one
        containment key.  Rates are never summed.

    ``Hours`` on a collided key is an approximation: it is weighted by
    ``PersonDays``, which counts workers who gave no hours.
    """
    if on_rate_collision not in ("refuse", "null_and_count"):
        raise ValueError(f"Unsupported on_rate_collision={on_rate_collision!r}")
    _require_keyed_layout(df)
    idx_names = list(df.index.names)

    work = df.reset_index().copy()
    row_countries = _resolve_row_countries(df, country)
    row_waves = (
        [None if pd.isna(v) else str(v) for v in work["t"].tolist()]
        if "t" in work.columns
        else [None] * len(work)
    )
    raw_sources = work["source"].tolist()

    buckets: list[str] = []
    caveats: set[str] = set()
    conflated_rows = 0
    for src, ctry, wav in zip(raw_sources, row_countries, row_waves):
        info = classify_labor_source(src, country=ctry, wave=wav)
        buckets.append(info["bucket"])
        if info["is_conflated"]:
            conflated_rows += 1
        if info["wave_scope_caveat"]:
            caveats.add(info["wave_scope_caveat"])

    work["source"] = buckets
    key_cols = list(idx_names)
    dup_mask = work.duplicated(subset=key_cols, keep=False)
    n_colliding_rows = int(dup_mask.sum())
    n_colliding_groups = (
        int(work.loc[dup_mask, key_cols].drop_duplicates().shape[0])
        if n_colliding_rows
        else 0
    )

    if not reaggregate and n_colliding_groups > 0:
        raise ValueError(
            f"Flat source projection without reaggregation produced "
            f"{n_colliding_groups} colliding key(s) ({n_colliding_rows} rows) "
            f"on index {key_cols}; set reaggregate=True to sum additive columns."
        )

    pre_days = (
        _total(work["PersonDays"])
        if "PersonDays" in work.columns and work["PersonDays"].notna().any()
        else None
    )
    pre_cost = (
        _total(work["Cost"])
        if "Cost" in work.columns and work["Cost"].notna().any()
        else None
    )

    rate_cols_present = [c for c in NON_ADDITIVE_RATE_COLUMNS if c in work.columns]
    additive_present = [c for c in ADDITIVE_LABOR_COLUMNS if c in work.columns]
    rate_collisions = 0

    if n_colliding_groups == 0:
        out = work.set_index(key_cols)[list(df.columns)].sort_index()
    else:
        grouped = work.groupby(key_cols, dropna=False, sort=True)
        group_sizes = grouped.size()
        multi_idx = group_sizes[group_sizes > 1].index
        dup_rows = work.loc[dup_mask]
        dup_grouped = dup_rows.groupby(key_cols, dropna=False, sort=True)
        out_cols: dict[str, pd.Series] = {}
        mixed_units = (
            work["WageUnit"].groupby(
                [work[k] for k in key_cols], dropna=False, sort=True
            ).nunique(dropna=True) > 1
            if "WageUnit" in work.columns
            else None
        )

        for col in df.columns:
            if col in additive_present:
                vals = pd.to_numeric(work[col], errors="coerce")
                out_cols[col] = vals.groupby(
                    [work[k] for k in key_cols], dropna=False, sort=True
                ).sum(min_count=1)
            elif col in rate_cols_present:
                vals = pd.to_numeric(work[col], errors="coerce")
                nonnull_counts = vals.notna().groupby(
                    [work[k] for k in key_cols], dropna=False, sort=True
                ).sum()
                if mixed_units is not None:
                    nonnull_counts = nonnull_counts.mask(mixed_units & nonnull_counts.gt(0), 2)
                n_multi = int((nonnull_counts > 1).sum())
                if n_multi > 0:
                    rate_collisions += n_multi
                    if on_rate_collision == "refuse":
                        raise ValueError(
                            f"Refusing to aggregate non-additive rate column {col!r} "
                            f"across {n_multi} colliding key(s)."
                        )
                first_nonnull = vals.groupby(
                    [work[k] for k in key_cols], dropna=False, sort=True
                ).first()
                out_cols[col] = first_nonnull.where(nonnull_counts <= 1, np.nan)
            elif col == "Hours":
                hrs = pd.to_numeric(work["Hours"], errors="coerce")
                if "PersonDays" in work.columns:
                    wt = pd.to_numeric(work["PersonDays"], errors="coerce").where(hrs.notna())
                    num = (wt * hrs).groupby(
                        [work[k] for k in key_cols], dropna=False, sort=True
                    ).sum(min_count=1)
                    den = wt.groupby(
                        [work[k] for k in key_cols], dropna=False, sort=True
                    ).sum(min_count=1)
                    out_cols[col] = num / den.where(den > 0)
                else:
                    out_cols[col] = hrs.groupby(
                        [work[k] for k in key_cols], dropna=False, sort=True
                    ).mean()
            elif col == "Derivation":
                base = grouped[col].first().astype(object)
                if len(multi_idx):
                    base.loc[multi_idx] = dup_grouped[col].agg(union_keys)
                out_cols[col] = base
            else:
                base = grouped[col].first().astype(object)
                if len(multi_idx):
                    nuniq = dup_grouped[col].nunique(dropna=True)
                    base.loc[nuniq[nuniq != 1].index] = pd.NA
                out_cols[col] = base

        out = pd.DataFrame(out_cols)
        out.index.names = key_cols

    post_days = (
        _total(out["PersonDays"])
        if "PersonDays" in out.columns and out["PersonDays"].notna().any()
        else None
    )
    post_cost = (
        _total(out["Cost"])
        if "Cost" in out.columns and out["Cost"].notna().any()
        else None
    )

    days_conserved = (
        True
        if pre_days is None and post_days is None
        else (
            pre_days is not None
            and post_days is not None
            and bool(np.isclose(pre_days, post_days, rtol=1e-12, atol=1e-9))
        )
    )
    cost_conserved = (
        True
        if pre_cost is None and post_cost is None
        else (
            pre_cost is not None
            and post_cost is not None
            and bool(np.isclose(pre_cost, post_cost, rtol=1e-12, atol=1e-9))
        )
    )

    out.attrs = dict(df.attrs)
    out.attrs["source_containment_disclosure"] = {
        "rows_in": int(len(df)),
        "rows_out": int(len(out)),
        "colliding_groups": n_colliding_groups,
        "colliding_rows": n_colliding_rows,
        "rate_collisions_nulled": rate_collisions,
        "conflated_rows": conflated_rows,
        "buckets_present": sorted(set(out.index.get_level_values("source").astype(str))),
        "wave_scope_caveats": sorted(caveats),
        "person_days_conserved": days_conserved,
        "cost_conserved": cost_conserved,
    }
    return out


def simulate_total_labor_days_audit(
    df: pd.DataFrame,
    *,
    country: str | None = None,
) -> dict[str, Any]:
    """Compare current ``transformations.total_*_labor_days`` against containment buckets.

    Per wave, the days in the proposed ``own_household`` and ``hired_paid``
    buckets that the literal ``'family'`` / ``'hired'`` selectors do not return.
    That is a difference between two definitions, not an error in the selectors.
    Days are NaN where none were recorded, 0.0 only for a recorded zero; a
    selector that found no such label is named in ``exact_*_error``.  One
    country at a time, because a missing label would silence the selector for
    every country in a pooled frame.
    """
    _require_keyed_layout(df)
    if "country" in df.index.names:
        raise ValueError("audit one country at a time: drop the 'country' level")
    work = df.copy()
    if country is not None:
        work.attrs = {**work.attrs, "country": country}

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        total_df = tr.total_labor_days(work)
    coverage_warnings = [
        {
            "message": str(w.message),
            "rounds": dict(getattr(w.message, "rounds", {})),
        }
        for w in caught
        if issubclass(w.category, tr.LaborSourceCoverageWarning)
    ]

    exact_family_error: str | None = None
    try:
        exact_family_df = tr.total_family_labor_days(work)
    except KeyError as exc:
        exact_family_df = pd.DataFrame(columns=["Total_family_labor_days"])
        exact_family_error = f"KeyError: {exc}"

    exact_hired_error: str | None = None
    try:
        exact_hired_df = tr.total_hired_labor_days(work)
    except KeyError as exc:
        exact_hired_df = pd.DataFrame(columns=["Total_hired_labor_days"])
        exact_hired_error = f"KeyError: {exc}"

    projected = project_labor_source_containment(
        work,
        country=country,
        reaggregate=True,
        on_rate_collision="null_and_count",
    )

    flat_proj = projected.reset_index()
    waves = sorted(set(flat_proj["t"].astype(str))) if "t" in flat_proj.columns else ["_all"]
    per_wave: dict[str, dict[str, Any]] = {}

    for wave in waves:
        sub = flat_proj[flat_proj["t"].astype(str) == wave] if "t" in flat_proj.columns else flat_proj
        bucket_days: dict[str, float] = {}
        bucket_hhs: dict[str, int] = {}
        for bkt in CONTAINMENT_BUCKETS:
            bsub = sub[sub["source"] == bkt]
            days_s = pd.to_numeric(bsub["PersonDays"], errors="coerce") if "PersonDays" in bsub.columns else pd.Series(dtype=float)
            pos = bsub[days_s.notna()]
            bucket_days[bkt] = _total(days_s)
            bucket_hhs[bkt] = int(pos["i"].nunique()) if "i" in pos.columns else 0

        if not total_df.empty and "t" in (total_df.index.names or []):
            tot_w = total_df[total_df.index.get_level_values("t").astype(str) == wave]
        else:
            tot_w = total_df
        if not exact_family_df.empty and "t" in (exact_family_df.index.names or []):
            fam_w = exact_family_df[exact_family_df.index.get_level_values("t").astype(str) == wave]
        else:
            fam_w = exact_family_df
        if not exact_hired_df.empty and "t" in (exact_hired_df.index.names or []):
            hir_w = exact_hired_df[exact_hired_df.index.get_level_values("t").astype(str) == wave]
        else:
            hir_w = exact_hired_df

        exact_tot_days = _total(tot_w["Total_labor_days"])
        exact_fam_days = _total(fam_w["Total_family_labor_days"])
        exact_hir_days = _total(hir_w["Total_hired_labor_days"])

        own_days = bucket_days["own_household"]
        hir_days = bucket_days["hired_paid"]
        fam_gap = own_days - (0.0 if np.isnan(exact_fam_days) else exact_fam_days)
        hir_gap = hir_days - (0.0 if np.isnan(exact_hir_days) else exact_hir_days)

        per_wave[wave] = {
            "total_labor_days": exact_tot_days,
            "total_labor_hhs": int(len(tot_w)),
            "exact_family_days": exact_fam_days,
            "exact_family_hhs": int(len(fam_w)),
            "own_household_days": own_days,
            "own_household_includes_exchange": country == "GhanaSPS" and wave == "2009-10",
            "own_household_hhs": bucket_hhs["own_household"],
            "family_selector_omitted_days": fam_gap,
            "family_selector_omitted_share": (fam_gap / own_days) if own_days > 0 else np.nan,
            "family_selector_omitted_hhs": bucket_hhs["own_household"] - int(len(fam_w)),
            "exact_hired_days": exact_hir_days,
            "exact_hired_hhs": int(len(hir_w)),
            "hired_paid_days": hir_days,
            "hired_paid_hhs": bucket_hhs["hired_paid"],
            "hired_selector_omitted_days": hir_gap,
            "hired_selector_omitted_share": (hir_gap / hir_days) if hir_days > 0 else np.nan,
            "hired_selector_omitted_hhs": bucket_hhs["hired_paid"] - int(len(hir_w)),
            "bucket_days": bucket_days,
            "bucket_hhs": bucket_hhs,
        }

    return {
        "country": country,
        "coverage_warnings": coverage_warnings,
        "exact_family_error": exact_family_error,
        "exact_hired_error": exact_hired_error,
        "disclosure": projected.attrs["source_containment_disclosure"],
        "per_wave": per_wave,
    }


def audit_ghanasps_plot_labor(
    df: pd.DataFrame,
    *,
    raw_stage_by_wave: dict[str, pd.DataFrame] | None = None,
    raw_pay_2013: pd.DataFrame | None = None,
) -> dict[str, Any]:
    """Forensic audit of ``GhanaSPS`` ``plot_labor`` across supplied waves.

    Computes exact per-(wave, source) row/household/plot counts, ``PersonDays``
    totals/medians, ``Hours`` and ``WageRate*``/``WageUnit`` coverage,
    ``self`` vs ``family`` co-occurrence and naive-relabel collision counts,
    ``Derivation`` breakdown, optional raw ``whoworkedother``/``hiredhowpay``
    summaries, and ``transformations.total_*_labor_days`` counterfactuals.
    """
    flat = df.reset_index().copy()
    flat["t"] = flat["t"].astype(str)
    waves = sorted(flat["t"].unique())
    per_wave: dict[str, Any] = {}

    for wave in waves:
        dfw = flat[flat["t"] == wave]
        tot_days = float(pd.to_numeric(dfw["PersonDays"], errors="coerce").sum())
        sources: dict[str, dict[str, Any]] = {}
        for src, grp in dfw.groupby("source", sort=True):
            pd_s = pd.to_numeric(grp["PersonDays"], errors="coerce")
            rec: dict[str, Any] = {
                "rows": int(len(grp)),
                "households": int(grp["i"].nunique()),
                "plots": int(grp[["i", "plot_id"]].drop_duplicates().shape[0]),
                "person_days_sum": float(pd_s.sum()),
                "person_days_share": float(pd_s.sum() / tot_days) if tot_days > 0 else 0.0,
                "person_days_median": float(pd_s.median()) if pd_s.notna().any() else None,
                "person_days_mean": float(pd_s.mean()) if pd_s.notna().any() else None,
            }
            for col in ("Hours", "WageRateMen", "WageRateWomen", "WageRateChildren", "WageUnit"):
                if col in grp.columns:
                    rec[f"{col}_nonnull"] = int(grp[col].notna().sum())
            if "Derivation" in grp.columns:
                rec["derivation_counts"] = {
                    str(k): int(v)
                    for k, v in grp["Derivation"].fillna("<NA>").value_counts().items()
                }
            sources[str(src)] = rec

        # Stage x source row counts
        stage_x_source = (
            dfw.groupby(["stage", "source"]).size().unstack("source", fill_value=0).to_dict(orient="index")
        )

        # Co-occurrence & naive-relabel collision checks at (i, plot_id, season, stage) grain
        key_cols = [c for c in ("i", "plot_id", "season", "stage") if c in dfw.columns]
        self_keys = set(map(tuple, dfw.loc[dfw["source"] == "self", key_cols].to_numpy()))
        fam_keys = set(map(tuple, dfw.loc[dfw["source"] == "family", key_cols].to_numpy()))
        comm_keys = set(map(tuple, dfw.loc[dfw["source"] == "communal", key_cols].to_numpy()))
        hir_keys = set(map(tuple, dfw.loc[dfw["source"] == "hired", key_cols].to_numpy()))
        cas_keys = set(map(tuple, dfw.loc[dfw["source"] == "casual", key_cols].to_numpy()))
        perm_keys = set(map(tuple, dfw.loc[dfw["source"] == "permanent", key_cols].to_numpy()))

        own_sub = dfw[dfw["source"].isin(["self", "family"])]
        own_dup_groups = int(
            own_sub.loc[own_sub.duplicated(subset=key_cols, keep=False), key_cols]
            .drop_duplicates()
            .shape[0]
        )
        w1_fold_sub = dfw[dfw["source"].isin(["self", "family", "communal"])]
        w1_fold_dup_groups = int(
            w1_fold_sub.loc[w1_fold_sub.duplicated(subset=key_cols, keep=False), key_cols]
            .drop_duplicates()
            .shape[0]
        )
        hired_split_dup_groups = int(len(cas_keys & perm_keys))

        # Hired wage rate medians by WageUnit
        wage_by_unit: dict[str, dict[str, Any]] = {}
        if "WageUnit" in dfw.columns and "hired" in sources:
            h_df = dfw[dfw["source"] == "hired"]
            for wu, wg in h_df.groupby(h_df["WageUnit"].fillna("<NA>"), sort=True):
                wage_by_unit[str(wu)] = {
                    "rows": int(len(wg)),
                    "men_nonnull": int(wg["WageRateMen"].notna().sum()) if "WageRateMen" in wg else 0,
                    "men_median": (
                        float(wg["WageRateMen"].median())
                        if "WageRateMen" in wg and wg["WageRateMen"].notna().any()
                        else None
                    ),
                    "women_nonnull": int(wg["WageRateWomen"].notna().sum()) if "WageRateWomen" in wg else 0,
                    "women_median": (
                        float(wg["WageRateWomen"].median())
                        if "WageRateWomen" in wg and wg["WageRateWomen"].notna().any()
                        else None
                    ),
                    "children_nonnull": int(wg["WageRateChildren"].notna().sum()) if "WageRateChildren" in wg else 0,
                }

        raw_notes: dict[str, Any] = {}
        if raw_stage_by_wave and wave in raw_stage_by_wave:
            raw_w = raw_stage_by_wave[wave]
            if "whoworkedother" in raw_w.columns:
                oth = raw_w["whoworkedother"].dropna().astype(str).str.strip()
                oth = oth[oth.ne("") & oth.ne("nan")]
                raw_notes["whoworkedother_nonempty"] = int(len(oth))
                raw_notes["whoworkedother_top10"] = {
                    str(k): int(v) for k, v in oth.value_counts().head(10).items()
                }
            for col in ("hiredhowpay", "commlabfood", "hiredfood"):
                if col in raw_w.columns:
                    raw_notes[col] = {
                        ("<NA>" if pd.isna(k) else str(k)): int(v)
                        for k, v in raw_w[col].value_counts(dropna=False).items()
                    }
        if wave == "2013-14" and raw_pay_2013 is not None:
            for col in ("hiredhowpay", "commlabfood", "hiredfood", "hiredpayunit"):
                if col in raw_pay_2013.columns:
                    raw_notes[f"pay_{col}"] = {
                        ("<NA>" if pd.isna(k) else str(k)): int(v)
                        for k, v in raw_pay_2013[col].value_counts(dropna=False).items()
                    }

        per_wave[wave] = {
            "total_rows": int(len(dfw)),
            "total_households": int(dfw["i"].nunique()),
            "total_plots": int(dfw[["i", "plot_id"]].drop_duplicates().shape[0]),
            "total_person_days": tot_days,
            "sources_present": sorted(sources.keys()),
            "by_source": sources,
            "stage_x_source": stage_x_source,
            "cooccurrence": {
                "self_and_family_plot_stages": int(len(self_keys & fam_keys)),
                "self_only_plot_stages": int(len(self_keys - fam_keys)),
                "family_only_plot_stages": int(len(fam_keys - self_keys)),
                "communal_and_hired_plot_stages": int(len(comm_keys & hir_keys)),
                "naive_self_to_family_colliding_keys": own_dup_groups,
                "naive_w1_family_fold_colliding_keys": w1_fold_dup_groups,
                "casual_and_permanent_colliding_keys": hired_split_dup_groups,
            },
            "hired_wage_by_unit": wage_by_unit,
            "raw_instrument_notes": raw_notes,
        }

    selector_audit = simulate_total_labor_days_audit(df, country="GhanaSPS")
    return {
        "country": "GhanaSPS",
        "waves_audited": waves,
        "per_wave": per_wave,
        "selector_audit": selector_audit,
    }


def audit_ghanalss_plot_labor(
    df: pd.DataFrame,
    *,
    raw_y09d3b_by_wave: dict[str, pd.DataFrame] | None = None,
) -> dict[str, Any]:
    """Forensic audit of ``GhanaLSS`` ``plot_labor`` across 1987-88 & 1988-89.

    Summarises the two ``source`` values ``GhanaLSS`` serves
    (``'hired'`` from Q41-42 paid labor ``Cost`` at ``stage x worker`` grain,
    with ``PersonDays=NaN``; ``'exchange'`` from Q45-46 unpaid labor exchange
    ``PersonDays`` at ``Farm-level`` stage/worker grain, with ``Cost=NaN``),
    whether any row carries ``'exchange/hired'``, and what
    ``transformations.total_*_labor_days`` returns.  A row carries a cost or
    days, never both; the households overlap.
    """
    flat = df.reset_index().copy()
    flat["t"] = flat["t"].astype(str)
    waves = sorted(flat["t"].unique())
    per_wave: dict[str, Any] = {}

    for wave in waves:
        dfw = flat[flat["t"] == wave]
        sources: dict[str, dict[str, Any]] = {}
        for src, grp in dfw.groupby("source", sort=True):
            cost_s = pd.to_numeric(grp["Cost"], errors="coerce") if "Cost" in grp else pd.Series(dtype=float)
            pd_s = pd.to_numeric(grp["PersonDays"], errors="coerce") if "PersonDays" in grp else pd.Series(dtype=float)
            sources[str(src)] = {
                "rows": int(len(grp)),
                "households": int(grp["i"].nunique()),
                "cost_nonnull": int(cost_s.notna().sum()),
                "cost_sum": _total(cost_s),
                "cost_median": float(cost_s.median()) if cost_s.notna().any() else None,
                "person_days_nonnull": int(pd_s.notna().sum()),
                "person_days_sum": _total(pd_s),
                "person_days_median": float(pd_s.median()) if pd_s.notna().any() else None,
                "stages": sorted(grp["stage"].astype(str).unique().tolist()) if "stage" in grp else [],
                "workers": sorted(grp["worker"].astype(str).unique().tolist()) if "worker" in grp else [],
            }

        hh_hired = set(dfw.loc[dfw["source"] == "hired", "i"].astype(str))
        hh_exchange = set(dfw.loc[dfw["source"] == "exchange", "i"].astype(str))
        key_cols = [c for c in ("t", "i", "plot_id", "stage", "worker") if c in dfw.columns]
        cross_source_collisions = int(dfw.duplicated(subset=key_cols, keep=False).sum())

        hired_df = dfw[dfw["source"] == "hired"]
        exch_df = dfw[dfw["source"] == "exchange"]
        hired_is_cost_only = bool(
            (hired_df["PersonDays"].isna().all() if len(hired_df) else True)
            and (hired_df["Cost"].notna().all() if len(hired_df) else True)
        )
        exchange_is_days_only = bool(
            (exch_df["Cost"].isna().all() if len(exch_df) else True)
            and (exch_df["PersonDays"].notna().all() if len(exch_df) else True)
        )

        stage_worker_breakdown: dict[str, dict[str, Any]] = {}
        if {"stage", "worker"}.issubset(dfw.columns):
            for (src, stg, wrk), grp in dfw.groupby(["source", "stage", "worker"], sort=True):
                stage_worker_breakdown[f"{src}|{stg}|{wrk}"] = {
                    "rows": int(len(grp)),
                    "cost_sum": _total(grp["Cost"]),
                    "person_days_sum": _total(grp["PersonDays"]),
                }

        raw_counts: dict[str, Any] = {}
        if raw_y09d3b_by_wave and wave in raw_y09d3b_by_wave:
            raw_w = raw_y09d3b_by_wave[wave]
            raw_counts["n_raw_households"] = int(len(raw_w))
            if "CRLAB" in raw_w.columns:
                raw_counts["CRLAB_Q41_counts"] = {
                    ("<NA>" if pd.isna(k) else str(int(k))): int(v)
                    for k, v in raw_w["CRLAB"].value_counts(dropna=False).items()
                }
            if "CREXLAB" in raw_w.columns:
                raw_counts["CREXLAB_Q45_counts"] = {
                    ("<NA>" if pd.isna(k) else str(int(k))): int(v)
                    for k, v in raw_w["CREXLAB"].value_counts(dropna=False).items()
                }
            if "CREXLABD" in raw_w.columns:
                exd = pd.to_numeric(raw_w["CREXLABD"], errors="coerce")
                raw_counts["CREXLABD_Q46_pos_rows"] = int((exd > 0).sum())
                raw_counts["CREXLABD_Q46_sum"] = float(exd.sum())

        per_wave[wave] = {
            "total_rows": int(len(dfw)),
            "total_households_union": int(len(hh_hired | hh_exchange)),
            "hired_households": int(len(hh_hired)),
            "exchange_households": int(len(hh_exchange)),
            "both_hired_and_exchange_households": int(len(hh_hired & hh_exchange)),
            "sources_present": sorted(sources.keys()),
            "has_conflated_exchange_hired_label": "exchange/hired" in sources,
            "hired_is_cost_only": hired_is_cost_only,
            "exchange_is_days_only": exchange_is_days_only,
            "cross_source_key_collisions": cross_source_collisions,
            "by_source": sources,
            "stage_worker_breakdown": stage_worker_breakdown,
            "raw_y09d3b": raw_counts,
        }

    selector_audit = simulate_total_labor_days_audit(df, country="GhanaLSS")
    return {
        "country": "GhanaLSS",
        "waves_audited": waves,
        "per_wave": per_wave,
        "selector_audit": selector_audit,
    }


def load_ghanasps_plot_labor(
    waves: tuple[str, ...] = ("2009-10", "2013-14", "2017-18"),
) -> pd.DataFrame:
    """Load ``Country('GhanaSPS').plot_labor(waves=...)``."""
    gsps = Country("GhanaSPS", preload_panel_ids=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return gsps.plot_labor(waves=list(waves))


def load_ghanalss_plot_labor(waves: tuple[str, ...] = ("1987-88", "1988-89")) -> pd.DataFrame:
    """Load ``Country('GhanaLSS').plot_labor(waves=...)``."""
    glss = Country("GhanaLSS", preload_panel_ids=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return glss.plot_labor(waves=list(waves))


def run_gh1121_held_audit(
    *,
    ghanasps_waves: tuple[str, ...] = ("2009-10", "2013-14", "2017-18"),
    ghanalss_waves: tuple[str, ...] = ("1987-88", "1988-89"),
    include_raw: bool = True,
) -> dict[str, Any]:
    """Run the complete GH #1121 read-only diagnostic over held L1 + static corpus."""
    croot = Path(countries_root())
    corpus = inventory_corpus_plot_labor_sources(croot)

    pl_gsps = load_ghanasps_plot_labor(ghanasps_waves)
    raw_gsps_stage: dict[str, pd.DataFrame] = {}
    raw_gsps_pay13: pd.DataFrame | None = None
    if include_raw:
        for w in ghanasps_waves:
            if w in ("2013-14", "2017-18"):
                raw_gsps_stage[w] = get_dataframe(
                    str(croot / "GhanaSPS" / w / "Data" / "04m_aglabourquestions.dta")
                )
        if "2013-14" in ghanasps_waves:
            raw_gsps_pay13 = get_dataframe(
                str(croot / "GhanaSPS" / "2013-14" / "Data" / "04m_aglabour.dta")
            )
    gsps_audit = audit_ghanasps_plot_labor(
        pl_gsps,
        raw_stage_by_wave=raw_gsps_stage or None,
        raw_pay_2013=raw_gsps_pay13,
    )

    pl_glss = load_ghanalss_plot_labor(ghanalss_waves)
    raw_glss: dict[str, pd.DataFrame] = {}
    if include_raw:
        for w in ghanalss_waves:
            raw_glss[w] = get_dataframe(
                str(croot / "GhanaLSS" / w / "Data" / "Y09D3B.DAT")
            )
    glss_audit = audit_ghanalss_plot_labor(
        pl_glss,
        raw_y09d3b_by_wave=raw_glss or None,
    )

    return {
        "corpus_inventory": corpus,
        "ghanasps": gsps_audit,
        "ghanalss": glss_audit,
        "tier_c_options": TIER_C_DESIGN_OPTIONS,
    }
