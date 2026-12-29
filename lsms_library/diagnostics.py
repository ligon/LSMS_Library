"""
Sanity checks for LSMS feature DataFrames.

Usage::

    from lsms_library.diagnostics import is_this_feature_sane, check_panel_consistency

    import lsms_library as ll
    uga = ll.Country('Uganda')
    report = is_this_feature_sane(uga.food_acquired(), country='Uganda', feature='food_acquired')
    report.summarize()       # prints human-readable summary
    assert report.ok         # True if no errors (warnings allowed)

    # Panel consistency (for countries with panel data):
    panel_report = check_panel_consistency(uga)
    panel_report.summarize()
"""

from __future__ import annotations

import collections.abc
import re
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import yaml as _yaml
from pyarrow.lib import ArrowInvalid

from .paths import data_root, countries_root
from .yaml_utils import load_yaml


# ---------------------------------------------------------------------------
# API-derived column registry
# ---------------------------------------------------------------------------

def _load_api_derived() -> dict[str, set[str]]:
    """Return {table: {col, ...}} for columns marked api_derived in data_info.yml.

    These columns are produced by ``_finalize_result()`` at API read time and
    are intentionally absent from raw cached parquets.  Sanity checks that
    operate on raw parquets must skip them.
    """
    from importlib.resources import files
    try:
        info_path = files("lsms_library") / "data_info.yml"
        with open(info_path, "r", encoding="utf-8") as f:
            info = _yaml.safe_load(f)
    except (OSError, _yaml.YAMLError):
        # Missing or malformed data_info.yml -> empty derived-columns map.
        # Programmer bugs (TypeError, AttributeError) propagate.
        return {}
    result: dict[str, set[str]] = {}
    for table, cols in info.get("Columns", {}).items():
        if not isinstance(cols, dict):
            continue
        derived = {c for c, m in cols.items() if isinstance(m, dict) and m.get("api_derived")}
        if derived:
            result[table] = derived
    return result


_API_DERIVED_COLUMNS: dict[str, set[str]] = _load_api_derived()


# ---------------------------------------------------------------------------
# Declared value vocabularies (data_info.yml `spellings`)
# ---------------------------------------------------------------------------

def _load_declared_vocabularies() -> dict[str, dict[str, tuple[frozenset, dict]]]:
    """Return ``{table: {column: (vocabulary, variant_map)}}`` from data_info.yml.

    For every column carrying a ``spellings`` block, the *vocabulary* is the set
    of canonical keys and the *variant_map* is the ``{variant: canonical}``
    inverse used by ``country._enforce_canonical_spellings``.

    This deliberately does **not** reuse ``country._load_canonical_spellings()``:
    that function drops any column whose variant lists are all empty (its final
    ``if variant_map:`` guard), which would silently exclude ``Affinity``,
    ``Tenure`` and ``TenureSystem`` — columns that declare a canonical
    vocabulary but no spelling variants.  The vocabulary is ``spellings.keys()``,
    and it is a constraint whether or not any variants happen to be listed.

    Keyed by **(table, column)**, never by column name alone: ``housing.Tenure``
    is a legitimately different vocabulary (dwelling tenure) from
    ``plot_features.Tenure`` (land tenure), and ``housing`` declares none.
    """
    from importlib.resources import files
    try:
        info_path = files("lsms_library") / "data_info.yml"
        with open(info_path, "r", encoding="utf-8") as f:
            info = _yaml.safe_load(f)
    except (OSError, _yaml.YAMLError):
        # Missing or malformed data_info.yml -> no declared vocabularies.
        # Programmer bugs (TypeError, AttributeError) propagate.
        return {}
    result: dict[str, dict[str, tuple[frozenset, dict]]] = {}
    for table, cols in (info or {}).get("Columns", {}).items():
        if not isinstance(cols, dict):
            continue
        for col, meta in cols.items():
            if not isinstance(meta, dict):
                continue
            spellings = meta.get("spellings")
            if not isinstance(spellings, dict) or not spellings:
                continue
            variant_map = {
                v: canonical
                for canonical, variants in spellings.items()
                for v in (variants or [])
            }
            result.setdefault(table, {})[col] = (
                frozenset(spellings.keys()), variant_map,
            )
    return result


_DECLARED_VOCABULARIES: dict[str, dict[str, tuple[frozenset, dict]]] = \
    _load_declared_vocabularies()


# ---------------------------------------------------------------------------
# Report dataclass
# ---------------------------------------------------------------------------

@dataclass
class Check:
    """A single named sanity-check result.

    Produced by the individual check functions in this module and
    collected into a :class:`SanityReport`. ``status`` is one of
    ``"pass"``, ``"warn"``, or ``"fail"``; :attr:`ok` is true for
    anything except ``"fail"``.
    """
    name: str
    status: str          # "pass", "warn", "fail"
    message: str = ""

    @property
    def ok(self) -> bool:
        return self.status != "fail"


@dataclass
class SanityReport:
    """Aggregated result of running a feature's sanity checks.

    Returned by :func:`is_this_feature_sane`. Holds the country and
    feature name, the ordered list of :class:`Check` results, and
    helpers for filtering / printing. :attr:`ok` is true when every
    check passed or merely warned.
    """
    country: str
    feature: str
    checks: list[Check] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks)

    @property
    def errors(self) -> list[Check]:
        return [c for c in self.checks if c.status == "fail"]

    @property
    def warnings(self) -> list[Check]:
        return [c for c in self.checks if c.status == "warn"]

    def summarize(self) -> str:
        lines = [f"Sanity report: {self.country}/{self.feature}"]
        lines.append(f"  {len(self.checks)} checks: "
                     f"{sum(1 for c in self.checks if c.status == 'pass')} pass, "
                     f"{len(self.warnings)} warn, "
                     f"{len(self.errors)} fail")
        for c in self.checks:
            icon = {"pass": "+", "warn": "~", "fail": "!"}[c.status]
            msg = f"  [{icon}] {c.name}"
            if c.message:
                msg += f": {c.message}"
            lines.append(msg)
        result = "\n".join(lines)
        print(result)
        return result


# ---------------------------------------------------------------------------
# Schema helpers
# ---------------------------------------------------------------------------

def _load_scheme(country: str) -> dict:
    """Load data_scheme.yml for a country, return {table: {index, columns, optional}}.

    Column declarations support an extended dict syntax::

        panel_weight:
          type: float
          optional: true

    Columns declared with ``optional: true`` are collected in the ``optional``
    set so that ``_check_declared_columns`` can skip them when absent — they
    represent data that is genuinely unavailable for some countries (e.g.,
    ``panel_weight`` in cross-sectional surveys).
    """
    yml = countries_root() / country / "_" / "data_scheme.yml"
    if not yml.exists():
        return {}
    data = load_yaml(yml)
    if not isinstance(data, dict):
        return {}
    ds = data.get("Data Scheme", {})
    if not isinstance(ds, dict):
        return {}
    result = {}
    for name, spec in ds.items():
        if not isinstance(name, str):
            continue
        if not isinstance(spec, dict):
            result[name] = {"index": [], "columns": {}, "optional": set()}
            continue
        idx_raw = spec.get("index", "")
        idx = [s.strip() for s in str(idx_raw).strip("()").split(",") if s.strip()] if idx_raw else []
        # Scheme meta-keys (not columns).  `aggregation` is the
        # grain-aggregation-policy block (SkunkWorks/
        # grain_aggregation_policy.org): a {level: reducer} map declaring how
        # an extra index level collapses; documentary/forward-looking, not a
        # data column.
        skip = {"index", "materialize", "backend", "aggregation"}
        cols = {}
        optional_cols: set[str] = set()
        for k, v in spec.items():
            if k in skip or not isinstance(k, str):
                continue
            if isinstance(v, dict):
                # Extended syntax: {type: float, optional: true}
                cols[k] = v.get("type", "str")
                if v.get("optional"):
                    optional_cols.add(k)
            else:
                cols[k] = v
        result[name] = {"index": idx, "columns": cols, "optional": optional_cols}
    return result


_DTYPE_MAP = {
    "int": "numeric",
    "float": "numeric",
    "str": "string",
    "string": "string",
    "bool": "boolean",
}


# ---------------------------------------------------------------------------
# Individual checks
# ---------------------------------------------------------------------------

def _check_not_empty(df: pd.DataFrame) -> Check:
    if len(df) == 0:
        return Check("not_empty", "fail", "DataFrame is empty")
    return Check("not_empty", "pass", f"{len(df)} rows")


def _check_has_index(df: pd.DataFrame) -> Check:
    names = [n for n in df.index.names if n is not None]
    if not names:
        return Check("has_named_index", "warn", "Index has no named levels (uses default RangeIndex)")
    return Check("has_named_index", "pass", f"Index levels: {names}")


def _check_index_levels(df: pd.DataFrame, scheme: dict, feature: str) -> Check:
    spec = scheme.get(feature, {})
    expected = spec.get("index", [])
    if not expected:
        return Check("index_levels_match_scheme", "pass", "No index declared in scheme (skipped)")
    actual = list(df.index.names)
    missing = [e for e in expected if e not in actual]
    extra = [a for a in actual if a not in expected]
    if missing:
        return Check("index_levels_match_scheme", "fail",
                     f"Missing declared levels {missing}; actual: {actual}")
    if extra:
        return Check("index_levels_match_scheme", "warn",
                     f"Extra index levels not in scheme: {extra}; "
                     f"expected: {expected}, actual: {actual}")
    return Check("index_levels_match_scheme", "pass",
                 f"All declared levels present: {expected}")


def _check_no_null_index(df: pd.DataFrame) -> Check:
    """Check that no index level is entirely null."""
    if isinstance(df.index, pd.MultiIndex):
        for i, name in enumerate(df.index.names):
            level_vals = df.index.get_level_values(i)
            if level_vals.isna().all():
                return Check("no_null_index_levels", "fail",
                             f"Index level '{name}' is entirely null")
            if level_vals.isna().any():
                pct = level_vals.isna().mean()
                if pct > 0.1:
                    return Check("no_null_index_levels", "warn",
                                 f"Index level '{name}' has {pct:.1%} nulls")
    return Check("no_null_index_levels", "pass")


def _check_has_time_index(df: pd.DataFrame) -> Check:
    """Most LSMS features should have a time dimension 't'."""
    names = list(df.index.names)
    if "t" in names:
        n_periods = df.index.get_level_values("t").nunique()
        return Check("has_time_index", "pass", f"{n_periods} distinct periods")
    return Check("has_time_index", "warn", "No 't' level in index")


def _check_has_household_index(df: pd.DataFrame) -> Check:
    """Most features should have a household identifier 'i'."""
    names = list(df.index.names)
    if "i" in names:
        n_hh = df.index.get_level_values("i").nunique()
        return Check("has_household_index", "pass", f"{n_hh} distinct households")
    return Check("has_household_index", "warn", "No 'i' level in index")


def _check_reasonable_size(df: pd.DataFrame) -> Check:
    """Flag suspiciously small or large DataFrames."""
    n = len(df)
    if n < 10:
        return Check("reasonable_size", "warn", f"Only {n} rows — suspiciously small")
    if n > 10_000_000:
        return Check("reasonable_size", "warn", f"{n:,} rows — unusually large for LSMS data")
    return Check("reasonable_size", "pass", f"{n:,} rows")


def _check_no_all_null_columns(
    df: pd.DataFrame, optional: set[str] | None = None
) -> Check:
    """No non-optional column should be entirely null."""
    skip = optional or set()
    bad = [col for col in df.columns if col not in skip and df[col].isna().all()]
    if bad:
        return Check("no_all_null_columns", "fail",
                     f"{len(bad)} all-null column(s): {bad[:5]}")
    return Check("no_all_null_columns", "pass", f"{len(df.columns)} columns, none all-null")


def _check_no_constant_columns(df: pd.DataFrame) -> Check:
    """Warn about columns with a single unique value (excluding NaN).

    The ``Derivation`` provenance column is exempt: it is NA on every row the
    survey reported and carries one registry key on the rows a derivation
    built, so a single distinct value is its normal shape, not a defect
    (Tanzania ``interview_date``: one ``date-day-imputed`` key on 1 of 22,428
    rows; GH #1045 r1).  Exempt by name, not by an "almost all NA" rule,
    which would also hide a genuinely constant survey column.

    ``shocks.Experienced`` is exempt for the same reason (GH #1834): the
    table's rows are the shocks the source records as experienced, so the
    flag is True on every row of most waves by construction, and False only
    on the few rows answered No yet followed up.
    """
    from .derivations import COLUMN as derivation_column
    exempt = {derivation_column, 'Experienced'}
    constant = []
    for col in df.columns:
        if col in exempt:
            continue
        nunique = df[col].dropna().nunique()
        if nunique <= 1 and len(df) > 1:
            constant.append(col)
    if constant:
        return Check("no_constant_columns", "warn",
                     f"{len(constant)} constant column(s): {constant[:5]}")
    return Check("no_constant_columns", "pass")


def _check_declared_columns(df: pd.DataFrame, scheme: dict, feature: str) -> Check:
    """Declared columns in data_scheme should exist.

    Columns marked ``api_derived`` in data_info.yml are skipped when not
    present: they are added by ``_finalize_result()`` at API read time and are
    intentionally absent from raw cached parquets.

    Columns declared with ``optional: true`` in data_scheme.yml are also
    skipped when absent — they represent data that is genuinely unavailable
    for some countries (e.g., ``panel_weight`` in cross-sectional surveys).
    """
    spec = scheme.get(feature, {})
    expected_cols = spec.get("columns", {})
    if not expected_cols:
        return Check("declared_columns_present", "pass", "No columns declared (skipped)")
    api_derived = _API_DERIVED_COLUMNS.get(feature, set())
    optional_cols = spec.get("optional", set())
    all_names = set(df.columns.tolist() + list(df.index.names))
    missing = [
        c for c in expected_cols
        if c not in all_names and c not in api_derived and c not in optional_cols
    ]
    if missing:
        return Check("declared_columns_present", "fail",
                     f"Missing: {missing}")
    return Check("declared_columns_present", "pass",
                 f"All {len(expected_cols)} declared columns present")


def _check_dtype_consistency(
    df: pd.DataFrame, scheme: dict, feature: str, *, stage: str = "native",
) -> Check:
    """Roughly grade native local types or finalized canonical-over-local types.

    Global datetime declarations use pandas' dtype predicate without parsing
    or casting values. Other supported global types override local types;
    unknown future global types retain local grading (ledger #1606 §3).
    """
    if stage not in ("native", "finalized"):
        raise ValueError("stage must be 'native' or 'finalized'")
    spec = scheme.get(feature, {})
    expected_cols = spec.get("columns", {})
    canonical_datetime_cols = set()
    if stage == "finalized":
        from .country import _load_canonical_dtypes

        expected_cols = dict(expected_cols)
        for col, declared in _load_canonical_dtypes().get(feature, {}).items():
            if str(declared) == "datetime":
                canonical_datetime_cols.add(col)
                expected_cols[col] = declared
            elif str(declared) in _DTYPE_MAP:
                expected_cols[col] = declared
    if not expected_cols:
        return Check("dtype_consistency", "pass", "No dtype declarations (skipped)")
    issues = []
    for col_name, declared_type in expected_cols.items():
        if col_name not in df.columns:
            continue
        actual = df[col_name].dtype
        if col_name in canonical_datetime_cols:
            if not pd.api.types.is_datetime64_any_dtype(actual):
                issues.append(f"{col_name}: expected datetime, got {actual}")
            continue
        if isinstance(declared_type, list):
            # List declaration = constrained string column
            if not (pd.api.types.is_string_dtype(actual) or pd.api.types.is_object_dtype(actual)):
                issues.append(f"{col_name}: expected string (constrained), got {actual}")
            continue
        expected_kind = _DTYPE_MAP.get(str(declared_type), None)
        if expected_kind is None:
            continue
        if expected_kind == "numeric" and not pd.api.types.is_numeric_dtype(actual):
            issues.append(f"{col_name}: expected numeric, got {actual}")
        elif expected_kind == "string" and not (
            pd.api.types.is_string_dtype(actual) or pd.api.types.is_object_dtype(actual)
        ):
            issues.append(f"{col_name}: expected string, got {actual}")
        elif expected_kind == "boolean" and not (
            pd.api.types.is_bool_dtype(actual) or str(actual) == "boolean"
        ):
            issues.append(f"{col_name}: expected boolean, got {actual}")
    if issues:
        return Check("dtype_consistency", "warn", "; ".join(issues[:5]))
    return Check("dtype_consistency", "pass")


def _check_value_constraints(df: pd.DataFrame, scheme: dict, feature: str) -> Check:
    """Warn if column values fall outside a declared set (list declarations)."""
    spec = scheme.get(feature, {})
    expected_cols = spec.get("columns", {})
    if not expected_cols:
        return Check("value_constraints", "pass", "No value constraints declared (skipped)")
    issues = []
    for col_name, declared_type in expected_cols.items():
        if not isinstance(declared_type, list) or col_name not in df.columns:
            continue
        unexpected = set(df[col_name].dropna().unique()) - set(declared_type)
        if unexpected:
            sample = sorted(str(v) for v in list(unexpected)[:5])
            issues.append(f"{col_name}: {len(unexpected)} unexpected value(s): {sample}")
    if issues:
        return Check("value_constraints", "warn", "; ".join(issues))
    constrained = [c for c, t in expected_cols.items() if isinstance(t, list) and c in df.columns]
    if not constrained:
        return Check("value_constraints", "pass", "No constrained columns (skipped)")
    return Check("value_constraints", "pass",
                 f"{len(constrained)} constrained column(s) — all values valid")


def _check_declared_spellings(df: pd.DataFrame, feature: str) -> Check:
    """Fail if a column's values fall outside the vocabulary declared in data_info.yml.

    ``_enforce_canonical_spellings`` *maps* known variants to their canonical
    form but never *rejects* unknown ones, so a value the schema never declared
    (Uganda's literal ``'0'`` for ``sample.Rural``; Malawi's ``'0.0'``/``'1.0'``
    for ``cluster_features.Rural``) flows straight through to the user.  The
    idiomatic filter ``df[df['Rural'] == 'Rural']`` then silently returns zero
    rows.  This check closes that gap: a declared vocabulary is a constraint,
    and violating it is a ``fail``.

    Membership is tested **after** applying the variant map, exactly as
    ``_enforce_canonical_spellings`` would, so the check is correct on both
    pre-``_finalize_result`` cached parquets (which ``tests/test_table_structure``
    reads directly, and which legitimately hold known variants such as Malawi's
    ``rural``/``RURAL``) and post-finalize API frames.
    """
    vocabularies = _DECLARED_VOCABULARIES.get(feature, {})
    if not vocabularies:
        return Check("declared_spellings", "pass",
                     "No declared vocabulary for this table (skipped)")

    issues = []
    checked = []
    for col, (vocabulary, variant_map) in vocabularies.items():
        if col in df.columns:
            values = df[col]
        elif col in (df.index.names or []):
            values = pd.Series(df.index.get_level_values(col))
        else:
            continue  # column absent for this country — not a violation
        checked.append(col)

        # Mirror _enforce_canonical_spellings' normalization, then test membership.
        if isinstance(values.dtype, pd.CategoricalDtype):
            values = values.astype("string")
        normalized = values.replace(variant_map).dropna()
        offending = normalized[~normalized.isin(vocabulary)]
        if offending.empty:
            continue
        counts = offending.value_counts()
        shown = ", ".join(f"{v!r} ({n})" for v, n in counts.head(5).items())
        more = f", +{len(counts) - 5} more" if len(counts) > 5 else ""
        issues.append(
            f"{col}: {len(offending)}/{len(normalized)} value(s) outside declared "
            f"vocabulary {sorted(vocabulary)}: {shown}{more}"
        )

    if issues:
        return Check("declared_spellings", "fail", "; ".join(issues))
    if not checked:
        return Check("declared_spellings", "pass",
                     "No constrained columns present (skipped)")
    return Check("declared_spellings", "pass",
                 f"{len(checked)} column(s) match declared vocabulary: {sorted(checked)}")


def _check_duplicate_index(df: pd.DataFrame) -> Check:
    """Flag high rates of duplicate index entries."""
    if not df.index.has_duplicates:
        return Check("low_duplicate_rate", "pass", "No duplicate indices")
    dup_count = df.index.duplicated().sum()
    total = len(df)
    pct = dup_count / total
    if pct > 0.50:
        return Check("low_duplicate_rate", "fail",
                     f"{dup_count}/{total} duplicates ({pct:.1%})")
    if pct > 0.05:
        return Check("low_duplicate_rate", "warn",
                     f"{dup_count}/{total} duplicates ({pct:.1%})")
    return Check("low_duplicate_rate", "pass",
                 f"{dup_count}/{total} duplicates ({pct:.1%}) — within tolerance")


def _check_float_stringified_index(df: pd.DataFrame) -> Check:
    """Flag index levels with values that look like float-stringified integers (.0 suffix).

    This catches a common bug where numeric IDs pass through a float
    stage (e.g., due to NaN promotion) and end up as '12345.0' instead
    of '12345', breaking joins with tables that store the clean form.
    """
    import re
    if not isinstance(df.index, pd.MultiIndex):
        return Check("no_float_stringified_index", "pass", "Single index (skipped)")

    bad_levels = []
    for level_name in df.index.names:
        if level_name is None:
            continue
        vals = df.index.get_level_values(level_name)
        # Only check string-like levels
        if not (pd.api.types.is_string_dtype(vals)
                or pd.api.types.is_object_dtype(vals)):
            continue
        sample = vals.dropna().unique()[:500]
        float_count = sum(1 for v in sample
                          if isinstance(v, str) and re.fullmatch(r'-?\d+\.0', v))
        if float_count > len(sample) * 0.5 and float_count > 5:
            bad_levels.append(f"{level_name} ({float_count}/{len(sample)} "
                              f"values have .0 suffix)")
    if bad_levels:
        return Check("no_float_stringified_index", "warn",
                     f"Float-stringified index values: {'; '.join(bad_levels)}")
    return Check("no_float_stringified_index", "pass",
                 "No float-stringified index values")


# Index levels that are always produced by ``format_id`` (household,
# cluster, person id).  Restricted to these so the check never false-flags
# label-valued levels (``j`` food labels, ``u`` unit labels, ``m`` region
# names), which are not format_id output.
_FORMAT_ID_LEVELS = ("i", "v", "pid")


def _check_ids_format_id_canonical(df: pd.DataFrame) -> Check:
    """Flag id index levels whose values are not canonical ``format_id`` output.

    Every household / cluster / person id (``i`` / ``v`` / ``pid``) is meant
    to be the string returned by
    :func:`~lsms_library.local_tools.format_id`.  ``format_id`` always
    returns ``str`` (or ``None``) and is idempotent on canonical values, so
    a value ``x`` is canonical iff
    ``x is None or (isinstance(x, str) and format_id(x) == x)``.

    This catches ids that reach the index with the wrong *type* -- a raw
    ``int32`` Stata HHID (e.g. ``1100401``) or a float -- and the
    ``'12345.0'`` float-stringified form.  It deliberately does NOT validate
    an id's *content*: a well-typed but wrongly-encoded string (``'1100401'``
    where ``'H00110-04-01'`` was expected) still passes, because
    ``format_id`` is a no-op on it.  That cross-table mismatch is caught
    instead by the ``_join_v_from_sample`` 100%-NaN-``v`` guard in
    ``country.py`` (the Uganda 2013-14 AGSEC regression that motivated this
    check).
    """
    from .local_tools import format_id

    def _is_canonical(x) -> bool:
        try:
            return isinstance(x, str) and format_id(x) == x
        except (TypeError, ValueError):
            return False

    names = [n for n in (df.index.names or []) if n in _FORMAT_ID_LEVELS]
    if not names:
        return Check("ids_format_id_canonical", "pass",
                     "No id index levels (skipped)")

    bad = []
    for level_name in names:
        vals = df.index.get_level_values(level_name)
        sample = pd.unique(vals.dropna())[:1000]
        offenders = [v for v in sample if not _is_canonical(v)]
        if offenders:
            ex = ", ".join(repr(o) for o in offenders[:3])
            bad.append(f"{level_name} ({len(offenders)}/{len(sample)} "
                       f"non-canonical, e.g. {ex})")
    if bad:
        return Check("ids_format_id_canonical", "warn",
                     f"Non-format_id id values: {'; '.join(bad)}")
    return Check("ids_format_id_canonical", "pass",
                 "All id index levels are canonical format_id output")


def suspect_community_prices(country: str, wave: str, *, screen: str) -> pd.DataFrame:
    """Read reported market quotes selected for review (#2632, #2652).

    Choose one country, one wave and one screen. Both compare with the
    median of at least ten *other* markets, with one vote per market.

    - ``screen="source"`` compares individual Ethiopian kg readings in
      2018-19 or 2021-22 by survey item code. It selects amounts of at least
      100 with a payment other than 1 and a rate at most 1% of the median.
    - ``screen="linked"`` compares the reviewed foods in Ethiopia 2021-22,
      Malawi 2019-20 or Tanzania 2020-21 by linked cluster. It selects cell
      rates at most 1% or at least 100 times the median.

    The result has one row per contributing source reading. Keep the
    original market ``v``, ``item_code``, ``unit_code`` and ``source_file`` with
    ``country`` and ``t`` for local verification. ``rate_per_kg`` uses the
    reported basis. ``ratio`` compares ``comparison_rate`` with ``peer_median``.
    A linked cell can have several readings with the same comparison.
    No answer is changed or used to impute another price.
    """
    from ._community_prices import review

    return review(country, wave, screen)


def suspect_asset_ages(df: pd.DataFrame, *, country: str | None = None) -> pd.DataFrame:
    """Select unusually large durations on owned items in four audited rounds.

    Pass a Country's item-level ``assets()`` with its ``country=`` name, or a
    pooled ``Feature('assets')`` frame with a ``country`` index level. The result
    keeps the original rows, order and index and adds ``AgeFlag``. For positive
    quantities, ``possible_calendar_year`` means 1900 through 2024 inclusive
    and ``above_2024`` means a larger number. Neither implies a correction.

    Only Malawi 2019-20 and 2024-25, Niger 2018-19 and Togo 2021-22 were
    reviewed (#2064, #2065). Other rounds never appear in the result.
    """
    if "t" not in df.index.names or not {"Quantity", "Age"} <= set(df.columns):
        raise ValueError("Expected item-level assets with index level t and columns Quantity and Age")
    if "AgeFlag" in df.columns:
        raise ValueError("AgeFlag already exists")
    pooled = "country" in df.index.names
    if pooled and country is not None:
        raise ValueError("Omit country for assets with a country index level")
    if not pooled and not country:
        raise ValueError("Supply country for assets without a country index level")

    reviewed = {
        ("Malawi", "2019-20"), ("Malawi", "2024-25"),
        ("Niger", "2018-19"), ("Togo", "2021-22"),
    }
    age = pd.to_numeric(df["Age"], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
    qty = pd.to_numeric(df["Quantity"], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
    # Mapped item keys can repeat. Select by position so a flagged item
    # never brings along an unflagged item with the same key.
    pos = np.flatnonzero(np.isfinite(qty) & (qty > 0) & np.isfinite(age) & (age >= 1900))
    index = df.index.take(pos)
    names = index.get_level_values("country") if pooled else [country] * len(pos)
    pairs = pd.MultiIndex.from_arrays([names, index.get_level_values("t")])
    pos = pos[pairs.isin(reviewed)]
    result = df.iloc[pos].copy()
    result["AgeFlag"] = np.where(age[pos] <= 2024, "possible_calendar_year", "above_2024")
    return result


def food_acquired_u_code_leaks(country: str, *,
                               df: pd.DataFrame | None = None) -> list[str]:
    """Return ``food_acquired`` ``u`` values that look like leaked unit codes.

    Audit guard for the unit-label harmonization (GH #223 Layer 2).  A clean
    ``u`` index level holds native unit *labels* (``'Kg'``, ``'Tas'``).  Values
    that begin with a digit — raw numeric codes (``'116'``, ``'6.0'``),
    code-prefixed labels (``'1. Kilogram'``), or item-names (``'0 [Butter]'``)
    — indicate an incomplete / identity ``#+name:u`` table, a missing decode,
    or an extraction bug, and should be driven to zero as Layer 2 progresses.

    Parameters
    ----------
    country : str
        Country name (passed to :class:`~lsms_library.Country`).  Ignored when
        *df* is supplied.
    df : pd.DataFrame, optional
        A pre-built ``food_acquired`` frame to inspect instead of building one.

    Returns
    -------
    list[str]
        Sorted distinct offending ``u`` values; empty when the level is clean.
    """
    import re

    if df is None:
        from . import Country
        df = Country(country, preload_panel_ids=False).food_acquired()
    if not isinstance(df, pd.DataFrame) or "u" not in (df.index.names or []):
        return []
    u = df.index.get_level_values("u")
    code = re.compile(r"^\s*\d")  # leading digit => code / code-prefix / item-name
    # Coerce per value and skip NaN.  A *categorical* ``u`` level keeps NaN as a
    # float through ``.astype(str)`` (unlike object dtype, where NaN -> 'nan'),
    # which fed ``re.match`` a float and raised TypeError (master CI, post-v0.7.3).
    # A NaN ``u`` means no unit was recorded -- not a leaked code -- so skip it.
    return sorted({
        s for v in u.unique()
        if pd.notna(v) and code.match(s := str(v))
    })


def _check_index_overlap_with_spine(df: pd.DataFrame, country: str) -> Check:
    """Check that household IDs overlap with other_features (the 'spine')."""
    if "i" not in df.index.names:
        return Check("index_overlap_with_spine", "pass", "No 'i' index (skipped)")
    spine_path = data_root(country) / "var" / "other_features.parquet"
    if not spine_path.exists():
        return Check("index_overlap_with_spine", "pass",
                     "other_features not cached (skipped)")
    try:
        spine = pd.read_parquet(spine_path, engine="pyarrow")
    except (OSError, ArrowInvalid):
        # Stale / corrupt spine parquet -> skip overlap check.
        return Check("index_overlap_with_spine", "pass", "Could not read spine (skipped)")
    if "i" not in spine.index.names:
        return Check("index_overlap_with_spine", "pass", "Spine has no 'i' index (skipped)")
    feature_ids = set(df.index.get_level_values("i").unique())
    spine_ids = set(spine.index.get_level_values("i").unique())
    if not spine_ids:
        return Check("index_overlap_with_spine", "pass", "Spine empty (skipped)")
    overlap = len(feature_ids & spine_ids) / len(spine_ids)
    if overlap < 0.5:
        return Check("index_overlap_with_spine", "warn",
                     f"Only {overlap:.1%} of spine household IDs appear in this feature")
    return Check("index_overlap_with_spine", "pass",
                 f"{overlap:.1%} overlap with other_features household IDs")


# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Helper: load any feature from a Country (handles properties + methods)
# ---------------------------------------------------------------------------

# Features stored as properties (return dicts/non-DataFrame) rather than
# dynamic methods generated by __getattr__.
_PROPERTY_FEATURES = frozenset({"panel_ids", "updated_ids"})


def load_feature(country, feature: str):
    """Load a feature from a Country object, handling both methods and properties.

    Returns the result (DataFrame, dict, or None).  Raises on failure.
    """
    if feature in _PROPERTY_FEATURES:
        return getattr(country, feature)
    method = getattr(country, feature)
    return method()


# Main entry point
# ---------------------------------------------------------------------------

def is_this_feature_sane(
    df: pd.DataFrame,
    country: str,
    feature: str,
    *,
    extra_optional: set[str] | None = None,
    stage: str = "native",
) -> SanityReport:
    """Run all sanity checks on a feature DataFrame.

    Parameters
    ----------
    df : pd.DataFrame
        The feature data (e.g., from ``Country('Uganda').food_acquired()``).
    country : str
        Country name (e.g., ``'Uganda'``).
    feature : str
        Feature/table name (e.g., ``'food_acquired'``).
    stage : {'native', 'finalized'}, optional
        Inspection stage for dtype grading only. The default checks local
        declarations for native/cache frames. Use ``'finalized'`` for public
        API frames: supported global rough types override local types, and
        present canonical-only columns are checked without becoming required.
        Canonical datetimes accept naive or timezone-aware datetime dtypes
        without parsing or casting values. Unknown future global types retain
        local grading. Other checks keep the local schema. This does not cast
        the frame or verify exact dtype units or calendar values.
    extra_optional : set[str], optional
        Column names to exempt from ``no_all_null_columns``, *in addition* to
        those declared ``optional`` in the country's scheme.

        This exists for **grading a slice of a larger frame** — notably the
        coverage matrix, which grades one wave at a time by slicing the
        country-level table on ``t``.  ``no_all_null_columns`` is a
        *country-level* check: a column that is legitimately not fielded in
        one wave is all-null *within that wave's slice* and would be reported
        as a failure, even though the country as a whole populates it.

        Callers grading a slice should pass the set of columns that are
        populated **somewhere in the parent frame**; a column that is all-null
        across the whole country is then still (correctly) reported as a
        failure.  Default ``None`` preserves the historical behaviour exactly.

    Returns
    -------
    SanityReport
        Contains individual Check results.  ``report.ok`` is True if
        no checks failed (warnings are allowed).
    """
    if stage not in ("native", "finalized"):
        raise ValueError("stage must be 'native' or 'finalized'")
    scheme = _load_scheme(country)
    report = SanityReport(country=country, feature=feature)
    optional = set(scheme.get(feature, {}).get("optional", set()))
    if extra_optional:
        optional |= set(extra_optional)

    report.checks.append(_check_not_empty(df))
    report.checks.append(_check_has_index(df))
    report.checks.append(_check_index_levels(df, scheme, feature))
    report.checks.append(_check_no_null_index(df))
    report.checks.append(_check_has_time_index(df))
    report.checks.append(_check_has_household_index(df))
    report.checks.append(_check_reasonable_size(df))
    report.checks.append(_check_no_all_null_columns(df, optional))
    report.checks.append(_check_no_constant_columns(df))
    report.checks.append(_check_declared_columns(df, scheme, feature))
    report.checks.append(_check_dtype_consistency(df, scheme, feature, stage=stage))
    report.checks.append(_check_value_constraints(df, scheme, feature))
    report.checks.append(_check_declared_spellings(df, feature))
    report.checks.append(_check_duplicate_index(df))
    report.checks.append(_check_float_stringified_index(df))
    report.checks.append(_check_ids_format_id_canonical(df))
    report.checks.append(_check_index_overlap_with_spine(df, country))

    return report


# ---------------------------------------------------------------------------
# Cross-country comparison checks
# ---------------------------------------------------------------------------

def _check_columns_match_reference(df: pd.DataFrame, ref_df: pd.DataFrame,
                                   country: str, ref_country: str,
                                   feature: str) -> Check:
    """Verify that columns match a reference country's output."""
    my_cols = set(df.columns)
    ref_cols = set(ref_df.columns)
    missing = ref_cols - my_cols
    extra = my_cols - ref_cols
    if missing:
        return Check("columns_match_reference", "fail",
                     f"Missing vs {ref_country}: {sorted(missing)}")
    if extra:
        return Check("columns_match_reference", "warn",
                     f"Extra vs {ref_country}: {sorted(extra)}")
    return Check("columns_match_reference", "pass",
                 f"Columns match {ref_country}")


def _check_string_consistency(df: pd.DataFrame) -> Check:
    """Flag string columns with inconsistent casing that suggests missing normalization."""
    issues = []
    for col in df.columns:
        if not (pd.api.types.is_string_dtype(df[col])
                or pd.api.types.is_object_dtype(df[col])):
            continue
        vals = df[col].dropna().unique()
        if len(vals) < 2:
            continue
        # Group by case-folded version; if the same concept appears in
        # multiple casings, that's a normalization problem
        from collections import Counter
        folded = Counter()
        examples = {}
        for v in vals:
            key = str(v).strip().casefold()
            folded[key] += 1
            if key not in examples:
                examples[key] = []
            examples[key].append(str(v))
        dupes = {k: examples[k] for k, c in folded.items()
                 if c > 1 and len(set(examples[k])) > 1}
        if dupes:
            sample = list(dupes.values())[:3]
            issues.append(f"{col}: {len(dupes)} label(s) with inconsistent "
                          f"casing (e.g., {sample[0][:3]})")
    if issues:
        return Check("string_consistency", "warn", "; ".join(issues[:3]))
    return Check("string_consistency", "pass",
                 "No inconsistent string casing detected")


def _check_index_structure_matches(df: pd.DataFrame, ref_df: pd.DataFrame,
                                   ref_country: str) -> Check:
    """Index level names should match the reference."""
    my_names = list(df.index.names)
    ref_names = list(ref_df.index.names)
    # Ignore 'country' level if present (from Feature class)
    my_names = [n for n in my_names if n != "country"]
    ref_names = [n for n in ref_names if n != "country"]
    if my_names != ref_names:
        return Check("index_structure_matches", "warn",
                     f"Index {my_names} vs {ref_country} {ref_names}")
    return Check("index_structure_matches", "pass",
                 f"Index structure matches {ref_country}")


def _check_value_ranges_plausible(df: pd.DataFrame, ref_df: pd.DataFrame,
                                  feature: str) -> Check:
    """Spot-check that numeric columns have plausible ranges vs reference."""
    issues = []
    for col in df.columns:
        if col not in ref_df.columns:
            continue
        if not pd.api.types.is_numeric_dtype(df[col]):
            continue
        my_mean = df[col].dropna().mean()
        ref_mean = ref_df[col].dropna().mean()
        if ref_mean == 0 or pd.isna(ref_mean) or pd.isna(my_mean):
            continue
        ratio = my_mean / ref_mean
        if ratio > 100 or ratio < 0.01:
            issues.append(f"{col}: mean {my_mean:.1f} vs ref {ref_mean:.1f} "
                          f"(ratio {ratio:.1f})")
    if issues:
        return Check("value_ranges_plausible", "warn",
                     "; ".join(issues[:3]))
    return Check("value_ranges_plausible", "pass",
                 "Numeric column ranges look plausible vs reference")


def _check_new_wave_present(df: pd.DataFrame, wave: str) -> Check:
    """Verify that the specified wave appears in the data."""
    if "t" not in df.index.names:
        return Check("new_wave_present", "warn", "No 't' in index")
    waves = sorted(df.index.get_level_values("t").unique())
    if wave not in waves:
        return Check("new_wave_present", "fail",
                     f"Wave '{wave}' not in data. Found: {waves}")
    wave_rows = (df.index.get_level_values("t") == wave).sum()
    return Check("new_wave_present", "pass",
                 f"Wave '{wave}' present with {wave_rows:,} rows")


def _check_no_regression(df: pd.DataFrame, country: str,
                         feature: str) -> Check:
    """Existing waves should still have data (adding a wave shouldn't break old ones)."""
    if "t" not in df.index.names:
        return Check("no_regression", "pass", "No 't' index (skipped)")
    waves = sorted(df.index.get_level_values("t").unique())
    empty_waves = []
    for w in waves:
        n = (df.index.get_level_values("t") == w).sum()
        if n == 0:
            empty_waves.append(w)
    if empty_waves:
        return Check("no_regression", "fail",
                     f"Empty waves (regression?): {empty_waves}")
    return Check("no_regression", "pass",
                 f"All {len(waves)} waves have data")


def _check_unmapped_labels(df: pd.DataFrame, feature: str) -> Check:
    """Check for signs of unmapped categorical labels (raw codes surviving)."""
    issues = []
    # String columns with numeric-looking values suggest unmapped codes
    for col in df.columns:
        if not (pd.api.types.is_string_dtype(df[col])
                or pd.api.types.is_object_dtype(df[col])):
            continue
        vals = df[col].dropna()
        if len(vals) == 0:
            continue
        sample = vals.head(200)
        # Check if values look like raw survey codes ("1. LABEL" or just numbers)
        coded = sample.astype(str).str.match(r'^\d+\.\s')
        if coded.mean() > 0.5:
            examples = sample[coded].unique()[:3].tolist()
            issues.append(f"{col}: {coded.mean():.0%} values look like "
                          f"raw codes (e.g., {examples})")
    if issues:
        return Check("unmapped_labels", "warn", "; ".join(issues[:3]))
    return Check("unmapped_labels", "pass", "No raw survey codes detected")


# ---------------------------------------------------------------------------
# Validation gate
# ---------------------------------------------------------------------------

def validate_feature(
    country: str,
    feature: str,
    new_wave: str | None = None,
    reference_country: str = "Uganda",
) -> SanityReport:
    """Comprehensive validation gate for a feature.

    Runs all per-country sanity checks, cross-country comparison against
    a reference, regression checks, and label mapping checks.  Intended
    as the mandatory gate before committing new feature work.

    Parameters
    ----------
    country : str
        Country name (e.g., ``'Ethiopia'``).
    feature : str
        Table name (e.g., ``'household_roster'``).
    new_wave : str, optional
        If provided, verify this wave appears in the output.
    reference_country : str
        Country to compare against (default ``'Uganda'``).

    Returns
    -------
    SanityReport
        ``report.ok`` is True only if no checks failed.

    Example
    -------
    >>> from lsms_library.diagnostics import validate_feature
    >>> report = validate_feature('Ethiopia', 'household_roster',
    ...                           new_wave='2021-22')
    >>> report.summarize()
    >>> assert report.ok
    """
    from . import Country, Feature

    report = SanityReport(country=country, feature=feature)

    # --- Load the data ------------------------------------------------------
    try:
        c = Country(country)
        method = getattr(c, feature)
        df = method()
    except Exception as e:  # broad catch intentional: surfaced via Check report
        report.checks.append(Check("load_data", "fail", str(e)))
        return report
    report.checks.append(Check("load_data", "pass",
                                f"Loaded {len(df):,} rows"))

    # --- Standard sanity checks ---------------------------------------------
    scheme = _load_scheme(country)
    optional = scheme.get(feature, {}).get("optional", set())
    report.checks.append(_check_not_empty(df))
    report.checks.append(_check_has_index(df))
    report.checks.append(_check_index_levels(df, scheme, feature))
    report.checks.append(_check_no_null_index(df))
    report.checks.append(_check_has_time_index(df))
    report.checks.append(_check_has_household_index(df))
    report.checks.append(_check_reasonable_size(df))
    report.checks.append(_check_no_all_null_columns(df, optional))
    report.checks.append(_check_no_constant_columns(df))
    report.checks.append(_check_declared_columns(df, scheme, feature))
    report.checks.append(_check_dtype_consistency(df, scheme, feature,
                                                 stage="finalized"))
    report.checks.append(_check_value_constraints(df, scheme, feature))
    report.checks.append(_check_declared_spellings(df, feature))
    report.checks.append(_check_duplicate_index(df))

    # --- New wave present? --------------------------------------------------
    if new_wave:
        report.checks.append(_check_new_wave_present(df, new_wave))

    # --- No regression on existing waves ------------------------------------
    report.checks.append(_check_no_regression(df, country, feature))

    # --- Unmapped labels ----------------------------------------------------
    report.checks.append(_check_unmapped_labels(df, feature))

    # --- String consistency -------------------------------------------------
    report.checks.append(_check_string_consistency(df))

    # --- Cross-country comparison -------------------------------------------
    if reference_country != country:
        try:
            feat = Feature(feature)
            if reference_country in feat.countries:
                ref_c = Country(reference_country)
                ref_method = getattr(ref_c, feature)
                ref_df = ref_method()
                report.checks.append(
                    _check_columns_match_reference(df, ref_df, country,
                                                   reference_country, feature))
                report.checks.append(
                    _check_index_structure_matches(df, ref_df,
                                                   reference_country))
                report.checks.append(
                    _check_value_ranges_plausible(df, ref_df, feature))
            else:
                report.checks.append(
                    Check("cross_country", "pass",
                          f"{reference_country} doesn't have {feature} (skipped)"))
        except Exception as e:  # broad catch intentional: surfaced via Check report
            report.checks.append(
                Check("cross_country", "warn",
                      f"Could not load reference {reference_country}: {e}"))

    return report


# ---------------------------------------------------------------------------
# Panel consistency checks
# ---------------------------------------------------------------------------

def _normalize_panel_ids(country) -> list[tuple[tuple[str, str], tuple[str, str]]]:
    """Return panel_ids as a list of ``((cur_wave, cur_id), (prev_wave, prev_id))``.

    Handles both on-disk serialisation forms:

    - **JSON form** (written by country-level ``panel_ids.py`` scripts):
      dict of ``"cur_wave,cur_id" -> "prev_wave,prev_id"`` strings. The
      2021-04-10 JSON writer joins the tuples with ``,`` and loses
      tuple structure.
    - **In-memory form** (emitted by ``local_tools.panel_ids()`` from
      YAML wave aggregation): a ``RecursiveDict`` whose ``.data`` is
      ``{(cur_wave, cur_id): (prev_wave, prev_id)}``.

    The two forms are treated uniformly by this helper so downstream
    checks can walk the chain without caring which serialisation path
    the country uses.
    """
    pi = country.panel_ids
    # ``panel_ids`` is typically a ``RecursiveDict`` (a ``UserDict`` subclass),
    # which is NOT an instance of ``dict`` but IS a ``collections.abc.Mapping``.
    # Guarding on ``Mapping`` (rather than ``dict``) admits both plain dicts and
    # UserDict subclasses, consistent with the truthiness check in
    # ``_check_has_panel_ids``. A genuinely empty/None ``panel_ids`` still
    # short-circuits to ``[]`` via the ``not pi`` test.
    if not pi or not isinstance(pi, collections.abc.Mapping):
        return []
    data = getattr(pi, "data", pi)

    entries: list[tuple[tuple[str, str], tuple[str, str]]] = []
    for k, v in data.items():
        if isinstance(k, tuple) and isinstance(v, tuple):
            if len(k) >= 2 and len(v) >= 2:
                entries.append(((str(k[0]), str(k[1])), (str(v[0]), str(v[1]))))
            continue
        if isinstance(k, str) and isinstance(v, str):
            k_parts = k.split(",", 1)
            v_parts = v.split(",", 1)
            if len(k_parts) == 2 and len(v_parts) == 2:
                entries.append(
                    ((k_parts[0], k_parts[1]), (v_parts[0], v_parts[1]))
                )
    return entries


def _panel_ids_chain_origins(country) -> dict[str, set[str]]:
    """Return ``{baseline_wave: {follow_up_wave, ...}}`` per chain.

    A "chain origin" is a wave whose ``(wave, id) -> (prev_wave, prev_id)``
    entries terminate — i.e. ``prev_wave`` has no further entry in
    ``panel_ids``. This lets disjoint-panel countries report multiple
    baselines: Niger's ECVMA panel chains back to 2011-12 and its
    EHCVM panel chains back to 2018-19, so this returns
    ``{'2011-12': {'2014-15'}, '2018-19': {'2021-22'}}``.

    Used by :func:`_check_updated_ids_cover_waves` and
    :func:`_check_panel_attrition_monotonic` to avoid false-positive
    warnings when a "missing" wave is the baseline of a second program.
    """
    entries = _normalize_panel_ids(country)
    if not entries:
        return {}
    source_waves = {cw for (cw, _), _ in entries}

    origins: dict[str, set[str]] = {}
    for (cw, _), (pw, _) in entries:
        # prev_wave is a baseline if no row has prev_wave as its
        # current wave — i.e. the chain terminates there.
        if pw not in source_waves:
            origins.setdefault(pw, set()).add(cw)
    return origins


def _check_has_panel_ids(country) -> Check:
    """Country must have a non-empty ``panel_ids`` chain to run panel checks.

    ``panel_ids`` is typically a :class:`.local_tools.RecursiveDict`
    (a ``UserDict`` subclass). Use a truthiness check — the
    ``isinstance(pi, dict)`` idiom misses ``UserDict`` instances.
    """
    try:
        pi = country.panel_ids
        if not pi:
            return Check("has_panel_ids", "fail", "panel_ids is empty or None")
        return Check("has_panel_ids", "pass", f"{len(pi)} panel ID mappings")
    except Exception as e:  # broad catch intentional: surfaced via Check report
        return Check("has_panel_ids", "fail", f"Could not load panel_ids: {e}")


def _check_has_updated_ids(country) -> Check:
    """Country must have a non-empty ``updated_ids`` mapping."""
    try:
        ui = country.updated_ids
        if not ui:
            return Check("has_updated_ids", "fail", "updated_ids is empty or None")
        waves_with_mappings = {w for w, m in ui.items() if m}
        return Check("has_updated_ids", "pass",
                     f"{len(waves_with_mappings)} waves with ID mappings")
    except Exception as e:  # broad catch intentional: surfaced via Check report
        return Check("has_updated_ids", "fail", f"Could not load updated_ids: {e}")


def _check_updated_ids_cover_waves(country) -> Check:
    """Every follow-up wave should have a non-empty ``updated_ids`` entry.

    In a single-chain panel the first wave is the baseline; every later
    wave should rewrite back to it. In a disjoint-panel country (Niger:
    ECVMA 2011-12↔2014-15, EHCVM 2018-19↔2021-22) there are **multiple**
    baselines. This check honors both: it infers baselines from the
    ``panel_ids`` chain structure and only warns about waves that are
    genuinely unreachable.
    """
    try:
        ui = country.updated_ids
        waves = sorted(country.waves)
        if len(waves) < 2:
            return Check("updated_ids_cover_waves", "pass",
                         "Single-wave country (skipped)")

        # Gather baselines from the panel_ids chain structure. These are
        # waves that terminate a chain rather than continue one.
        chain_origins = _panel_ids_chain_origins(country)
        baselines = set(chain_origins.keys())
        # Fall back to the first wave alphabetically if no chain data.
        if not baselines:
            baselines = {waves[0]}

        expected = set(waves) - baselines
        covered = {w for w in expected if w in ui and ui[w]}
        missing = expected - covered
        if missing:
            return Check("updated_ids_cover_waves", "warn",
                         f"No ID mappings for follow-up waves: {sorted(missing)} "
                         f"(baselines inferred: {sorted(baselines)})")
        return Check("updated_ids_cover_waves", "pass",
                     f"All {len(covered)} follow-up waves have mappings "
                     f"(baselines: {sorted(baselines)})")
    except Exception as e:  # broad catch intentional: surfaced via Check report
        return Check("updated_ids_cover_waves", "fail", str(e))


def _check_ids_are_self_consistent(country) -> Check:
    """Flag self-referential or null entries in ``updated_ids`` that are
    NOT backed by a corresponding ``panel_ids`` chain entry.

    A self-referential entry ``updated_ids[wave][k] == k`` is only a bug
    if ``panel_ids`` has no matching ``(wave, k) -> (prev_wave, prev_id)``
    chain that would justify it. EHCVM countries legitimately have
    identity mappings for panel households (because ``cur_i == prev_i``
    when ID construction is ``(grappe, menage)``-based), so this check
    cross-references the two outputs and only warns on orphaned
    self-refs or truly null mappings.
    """
    try:
        ui = country.updated_ids
        waves = sorted(country.waves)
        if len(waves) < 2:
            return Check("ids_self_consistent", "pass", "Single-wave (skipped)")

        # Build the set of (wave, id) tuples that have a panel_ids chain
        # entry anchoring them — these are the ones whose updated_ids
        # entry can legitimately be identity.
        entries = _normalize_panel_ids(country)
        if not entries:
            # No chain to cross-reference against. Any self-refs or null
            # entries in updated_ids are uncontextualised — report the
            # situation without spamming orphan counts.
            return Check("ids_self_consistent", "pass",
                         "No panel_ids chain to cross-reference (skipped)")
        chained: set[tuple[str, str]] = {k for k, _ in entries}

        issues = []
        for wave in waves:
            if wave not in ui or not ui[wave]:
                continue
            mappings = ui[wave]
            # Self-refs that are NOT backed by a panel_ids chain.
            orphaned_self_refs = [
                k for k, v in mappings.items()
                if k == v and (wave, k) not in chained
            ]
            if orphaned_self_refs:
                issues.append(
                    f"{wave}: {len(orphaned_self_refs)} orphaned self-referential ID(s)"
                )
            # Null mappings are always a bug.
            null_maps = [
                k for k, v in mappings.items()
                if v is None or (isinstance(v, str) and v.strip() == "")
            ]
            if null_maps:
                issues.append(f"{wave}: {len(null_maps)} null mapping(s)")

        if issues:
            return Check("ids_self_consistent", "warn", "; ".join(issues[:5]))
        return Check("ids_self_consistent", "pass")
    except Exception as e:  # broad catch intentional: surfaced via Check report
        return Check("ids_self_consistent", "fail", str(e))


def _parquet_covers_waves(path, waves) -> tuple[bool, int, int]:
    """``(covered, k, n)``: does the L2-country parquet at *path* carry a
    ``lsms_cache_waves`` manifest (GH #891) covering all *n* declared
    *waves*?  *k* is how many of them the manifest names.

    ``covered`` is False when the file is absent, when it carries no
    manifest (a pre-#891 build -- coverage must never be guessed), or when
    any declared wave is missing from the manifest.  Footer-only read, ~1 ms.
    """
    waves = [str(w) for w in (waves or ())]
    n = len(waves)
    path = Path(path)
    if not path.exists():
        return False, 0, n
    from .local_tools import read_parquet_cache_waves
    manifest = read_parquet_cache_waves(path)
    if manifest is None:
        return False, 0, n
    have = set(map(str, manifest))
    k = sum(1 for w in waves if w in have)
    return (n > 0 and k == n), k, n


def _parquet_is_current(country, table: str, path) -> bool:
    """Is this L2-country parquet's stored content hash the current one (GH #2468)?

    Graded as the country read gate grades it: ``fresh``, or ``unverifiable``
    where no hash can be computed.  A parquet without a hash is not current at
    this tier (GH #809).  Only the hash is asked: ``LSMS_NO_CACHE`` is not.
    """
    from .local_tools import cache_freshness
    expected = country._table_cache_hash(table, list(country.waves))
    return cache_freshness(path, expected) in ("fresh", "unverifiable")


def _compute_panel_spine(country) -> tuple[pd.DataFrame | None, str]:
    """Compute a household-level panel spine from scratch, with provenance.

    The spine is the reference for which ``(i, t)`` pairs are present,
    used by attrition and id-consistency checks. Preference order:

    1. The cached ``household_roster.parquet`` under ``data_root()``
       (cheaper; skips the full finalize pipeline but still has
       canonical IDs after id_walk).
    2. ``household_roster`` via the ``Country`` API (applies id_walk,
       kinship expansion, and all finalize-result hooks). Collapsed to
       unique ``(i, t)`` rows.
    3. ``cluster_features.parquet`` (legacy fallback, may lack ``i``).

    Returns ``(df, provenance)`` or ``(None, reason)`` if no spine is
    available; the reason names the error that stopped the roster's build,
    and the checks then warn, because nothing was tested. **Callers should prefer :func:`_panel_spine` which
    memoises the result on the country object to avoid rebuilding
    across multiple checks in one report.**

    The parquet is consulted FIRST (it is far cheaper than the API path),
    but only when its ``lsms_cache_waves`` manifest (GH #891) says it was
    built from every wave the country declares.  A one-wave parquet left by
    ``household_roster(waves=['2016-17'])`` used to be trusted blind, so the
    ``panel_ids_targets_exist`` check reported a 100% miss against a spine
    that simply did not contain the other waves (GH #909).  A parquet with
    no manifest (pre-#891) cannot prove its coverage and is skipped too.
    Its content hash must be the current one as well (GH #2468): after an edit
    of ``updated_ids.json`` an outdated parquet still holds the old ids, and
    the id checks reported a fault that was not there.  Both cached files are
    held to this; the API path rebuilds the roster.
    """
    parquet_path = data_root(country.name) / "var" / "household_roster.parquet"
    covered, k, n = _parquet_covers_waves(parquet_path, getattr(country, "waves", ()))
    if covered:
        try:
            current = _parquet_is_current(country, "household_roster", parquet_path)
            df = pd.read_parquet(parquet_path, engine="pyarrow") if current else None
            if current and "i" in df.index.names and "t" in df.index.names:
                spine = (
                    df.reset_index()[["i", "t"]]
                    .drop_duplicates()
                    .set_index(["i", "t"])
                )
                return spine, f"cached household_roster.parquet [{k} of {n} waves]"
        except (OSError, ArrowInvalid, KeyError):
            # Cache miss / corrupt parquet / missing 'i'|'t' columns ->
            # fall through to the API path.
            pass

    # Next try the API (applies the full finalize pipeline including
    # id_walk, which is what we want for a post-walk spine).
    failure = ""
    try:
        roster = country.household_roster()
        if (isinstance(roster, pd.DataFrame)
                and "i" in roster.index.names
                and "t" in roster.index.names):
            spine = (
                roster.reset_index()[["i", "t"]]
                .drop_duplicates()
                .set_index(["i", "t"])
            )
            return spine, "household_roster (API)"
    except (OSError, ArrowInvalid, KeyError, ValueError, AttributeError,
            RuntimeError) as exc:
        # API build failure (missing wave / bad config / DVC fetch) ->
        # fall through to the cluster_features fallback.  Programmer bugs
        # (NameError, TypeError on bad caller args) propagate.
        failure = f"; household_roster failed: {type(exc).__name__}: {str(exc)[:200]}"

    # Last-resort: legacy cluster_features parquet.
    cf_path = data_root(country.name) / "var" / "cluster_features.parquet"
    if cf_path.exists():
        try:
            current = _parquet_is_current(country, "cluster_features", cf_path)
            df = pd.read_parquet(cf_path, engine="pyarrow") if current else None
            if current and "i" in df.index.names and "t" in df.index.names:
                spine = (
                    df.reset_index()[["i", "t"]]
                    .drop_duplicates()
                    .set_index(["i", "t"])
                )
                return spine, "cached cluster_features.parquet" + failure
        except (OSError, ArrowInvalid, KeyError):
            # Stale / corrupt cluster_features parquet -> caller gets None.
            pass

    return None, "not checked: no household_roster / cluster_features available" + failure


def _panel_spine(country) -> tuple[pd.DataFrame | None, str]:
    """Memoised wrapper around :func:`_compute_panel_spine`.

    Within a single ``check_panel_consistency`` run, five checks
    consult the spine. Memoising on the country instance avoids
    rebuilding ``household_roster`` five times — critical for
    countries like Uganda whose stage-layer configuration retries
    on every fresh call.
    """
    cached = getattr(country, "_diagnostics_spine_cache", None)
    if cached is not None:
        return cached
    result = _compute_panel_spine(country)
    try:
        country._diagnostics_spine_cache = result
    except (AttributeError, TypeError):
        # Some Country-like objects may not allow attribute assignment.
        pass
    return result


def _check_panel_attrition_monotonic(country) -> Check:
    """Cross-wave overlap should be non-zero for chained waves.

    Uses ``household_roster`` as the spine (the universal cross-country
    feature). Iterates over ``panel_ids`` chains — if a country has two
    disjoint panels (e.g. Niger), both chains are checked independently
    so that "zero adjacent overlap" across a program boundary is not
    flagged.
    """
    try:
        spine, provenance = _panel_spine(country)
        if spine is None:
            return Check("attrition_monotonic", "warn", provenance)

        spine_waves = sorted(spine.index.get_level_values("t").unique())
        if len(spine_waves) < 2:
            return Check("attrition_monotonic", "pass",
                         f"Single wave (skipped; spine={provenance})")

        # Build per-wave ID sets once.
        ids_by_wave = {
            w: set(spine.xs(w, level="t").index.get_level_values("i").unique())
            for w in spine_waves
        }

        chain_origins = _panel_ids_chain_origins(country)
        baselines = set(chain_origins.keys()) or {spine_waves[0]}

        # Build chains: each baseline anchors a set of follow-up waves
        # that are transitively reachable via panel_ids. For each chain
        # we check consecutive overlap.
        entries = _normalize_panel_ids(country)
        # follows[wave] = prev_wave (from any entry)
        follows: dict[str, str] = {}
        for (cw, _), (pw, _) in entries:
            follows[cw] = pw
        # Build chains by walking backward from each non-baseline wave.
        chains: list[list[str]] = []
        seen_waves: set[str] = set()
        for baseline in sorted(baselines):
            chain = [baseline]
            seen_waves.add(baseline)
            # Extend forward by finding any wave whose "follows" points
            # into the current chain tip.
            extended = True
            while extended:
                extended = False
                for cw, pw in follows.items():
                    if pw == chain[-1] and cw not in seen_waves:
                        chain.append(cw)
                        seen_waves.add(cw)
                        extended = True
                        break
            chains.append(chain)

        issues: list[str] = []
        summaries: list[str] = []
        for chain in chains:
            if len(chain) < 2:
                continue
            # Consecutive-wave overlap within the chain.
            for a, b in zip(chain, chain[1:]):
                ids_a = ids_by_wave.get(a, set())
                ids_b = ids_by_wave.get(b, set())
                n = len(ids_a & ids_b)
                if n == 0:
                    issues.append(f"({a},{b}): zero overlap in {provenance}")
                else:
                    ratio = n / min(len(ids_a), len(ids_b)) if ids_a and ids_b else 0
                    summaries.append(f"{a}->{b}: {n} HH ({ratio:.0%})")

        # Also flag off-diagonal counts that exceed the source wave
        # (which would mean more matches than source households, a bug).
        for chain in chains:
            for i, s in enumerate(chain):
                for t in chain[i + 1:]:
                    n = len(ids_by_wave.get(s, set()) & ids_by_wave.get(t, set()))
                    if n > len(ids_by_wave.get(s, set())):
                        issues.append(
                            f"({s},{t}): {n} > {len(ids_by_wave.get(s, set()))} "
                            f"(more matches than source wave)"
                        )

        if issues:
            return Check("attrition_monotonic", "warn",
                         "; ".join(issues[:5]))
        if not summaries:
            return Check("attrition_monotonic", "pass",
                         f"No multi-wave chains found ({provenance})")
        return Check("attrition_monotonic", "pass",
                     f"Attrition chains OK ({provenance}): "
                     + "; ".join(summaries[:6]))
    except Exception as e:  # broad catch intentional: surfaced via Check report
        return Check("attrition_monotonic", "fail", str(e))


def _check_ids_applied_consistently(country) -> Check:
    """For the household_roster spine, check that IDs are in the canonical
    (post-``id_walk``) form rather than the raw wave-specific form.

    This catches the case where a feature was built without calling
    ``id_walk``: its IDs would match the *values* of ``updated_ids[wave]``
    (the old, wave-specific forms) rather than the *keys* (the canonical
    baseline IDs).
    """
    try:
        ui = country.updated_ids
        if not ui:
            return Check("ids_applied_consistently", "pass",
                         "No updated_ids (skipped)")

        spine, provenance = _panel_spine(country)
        if spine is None:
            return Check("ids_applied_consistently", "warn", provenance)

        issues: list[str] = []
        # For each wave with a non-empty mapping, check whether the
        # spine's IDs look pre-update. updated_ids[wave] maps
        # current_id -> canonical_id; the canonical form is the VALUES,
        # and feature IDs should be values, not keys.
        for wave, mapping in ui.items():
            if not mapping:
                continue
            wave_ids = set(
                spine.xs(wave, level="t", drop_level=False)
                .index.get_level_values("i")
                .unique()
            ) if wave in spine.index.get_level_values("t") else set()
            if not wave_ids:
                continue
            pre_update = set(mapping.keys())     # wave-specific form
            canonical = set(mapping.values())    # canonical baseline form

            # A wave with an identity mapping ({k: k}) has keys == values
            # and is ambiguous; skip.
            if pre_update == canonical:
                continue

            # Rewrites that haven't been applied: IDs in the spine match
            # the pre-update keys but NOT the canonical values.
            looks_pre = (wave_ids & pre_update) - canonical
            if looks_pre and len(looks_pre) > len(wave_ids) * 0.1:
                issues.append(
                    f"{wave}: {len(looks_pre)} IDs look pre-update "
                    f"(id_walk may not have been applied)"
                )

        if issues:
            return Check("ids_applied_consistently", "warn", "; ".join(issues[:5]))
        return Check("ids_applied_consistently", "pass",
                     f"Spine IDs look canonical ({provenance})")
    except Exception as e:  # broad catch intentional: surfaced via Check report
        return Check("ids_applied_consistently", "fail", str(e))


_SPLIT_SUFFIX_RE = re.compile(r"_\d+$")


def _is_split_of(canon_ci: str, canon_pi: str) -> bool:
    """Is ``canon_ci`` a split-off of household ``canon_pi``?

    When several current-wave households claim the same previous-wave
    household (a household that *split* between waves),
    :func:`.local_tools.update_id` keeps the base id for the first and
    mints ``base_1``, ``base_2``, … for the rest.  So ``'101332_1'`` is
    the second household descended from ``'101332'`` — a chain entry
    relating the two is correct, not inconsistent.
    """
    if not isinstance(canon_ci, str) or not isinstance(canon_pi, str):
        return False
    m = _SPLIT_SUFFIX_RE.search(canon_ci)
    return bool(m) and canon_ci[: m.start()] == canon_pi


def _check_panel_ids_targets_exist(country) -> Check:
    """Every ``panel_ids`` chain entry should reference households that
    actually exist in ``household_roster`` — after accounting for
    ``id_walk``.

    Implementation subtlety: ``panel_ids`` stores **pre-walk** IDs
    (e.g. Niger's ``'1001'``), while ``household_roster`` returns
    **post-walk** IDs (e.g. Niger's canonical ``'101'``). This check
    walks each chain endpoint through ``updated_ids`` to get its
    canonical form, then verifies the canonical ID appears in the
    respective wave's roster. It also cross-checks that both
    endpoints of a chain entry resolve to the **same** canonical ID —
    or, for a household that *split* between the two waves, that the
    current one is a ``base_N`` split-off of the previous one (see
    :func:`_is_split_of`); anything else is internally inconsistent.

    Would have caught the Niger '10010' → '101' bug from 2026-04:
    the panel_ids.py script constructed current IDs that did not
    match the roster's actual ID form (extension vs no-extension),
    so 3211 of 3537 mappings pointed at non-existent households even
    after canonicalisation.
    """
    try:
        entries = _normalize_panel_ids(country)
        if not entries:
            return Check("panel_ids_targets_exist", "pass", "No panel_ids (skipped)")

        ui = country.updated_ids or {}

        spine, provenance = _panel_spine(country)
        if spine is None:
            return Check("panel_ids_targets_exist", "warn", provenance)

        ids_by_wave = {
            w: set(spine.xs(w, level="t").index.get_level_values("i").unique())
            for w in spine.index.get_level_values("t").unique()
        }

        missing_current = 0
        missing_prev = 0
        inconsistent = 0
        total = 0
        sample_missing: list[str] = []
        for (cw, ci), (pw, pi_) in entries:
            total += 1
            # Walk to canonical form (post-id_walk).
            canon_ci = ui.get(cw, {}).get(ci, ci)
            canon_pi = ui.get(pw, {}).get(pi_, pi_)

            # Cross-check: a chain entry's two endpoints should resolve
            # to the same canonical ID -- *or* the current one is a split
            # of the previous one.  When a household splits, ``update_id``
            # mints ``prev``, ``prev_1``, ``prev_2`` ... for the several
            # current households claiming one previous id
            # (``local_tools.update_id``), so ``canon_ci == f'{canon_pi}_N'``
            # is the library's own convention, not an inconsistency.  Both
            # endpoints are still required to exist (checked below).
            # Without this, every split household false-fails: Malawi's
            # IHPS reported 1410/5686 (25%) "inconsistent" entries that
            # were nothing of the sort (GH #548).
            if canon_ci != canon_pi and not _is_split_of(canon_ci, canon_pi):
                inconsistent += 1
                if len(sample_missing) < 3:
                    sample_missing.append(
                        f"inconsist ({cw},{ci}->{canon_ci}) != "
                        f"({pw},{pi_}->{canon_pi})"
                    )
                continue

            if canon_ci not in ids_by_wave.get(cw, set()):
                missing_current += 1
                if len(sample_missing) < 3:
                    sample_missing.append(f"cur ({cw},{canon_ci})")
            if canon_pi not in ids_by_wave.get(pw, set()):
                missing_prev += 1
                if len(sample_missing) < 3:
                    sample_missing.append(f"prev ({pw},{canon_pi})")

        if total == 0:
            return Check("panel_ids_targets_exist", "pass",
                         f"No entries to check ({provenance})")

        miss_rate_cur = missing_current / total
        miss_rate_prev = missing_prev / total
        inconsist_rate = inconsistent / total
        # Separate thresholds: the "cur" side should be exact because the
        # post-walk roster is the ground truth for the current wave, and
        # any inconsistency is a bug in the script. The "prev" side has
        # some tolerance for legitimate data drift (households whose
        # rosters drop a wave).
        cur_threshold = 0.02
        prev_threshold = 0.10
        inconsist_threshold = 0.02

        if (miss_rate_cur > cur_threshold
                or miss_rate_prev > prev_threshold
                or inconsist_rate > inconsist_threshold):
            return Check(
                "panel_ids_targets_exist", "fail",
                f"{missing_current}/{total} current-wave targets MISSING "
                f"({miss_rate_cur:.0%}), "
                f"{missing_prev}/{total} previous-wave targets MISSING "
                f"({miss_rate_prev:.0%}), "
                f"{inconsistent}/{total} inconsistent ({inconsist_rate:.0%}) "
                f"vs spine from {provenance}; sample: {sample_missing}"
            )
        if missing_current or missing_prev or inconsistent:
            return Check(
                "panel_ids_targets_exist", "warn",
                f"{missing_current}+{missing_prev}+{inconsistent}/{total} "
                f"entries have a missing or inconsistent endpoint "
                f"(cur≤{cur_threshold:.0%}, prev≤{prev_threshold:.0%}; {provenance})"
            )
        return Check("panel_ids_targets_exist", "pass",
                     f"All {total} chain endpoints present in {provenance}")
    except Exception as e:  # broad catch intentional: surfaced via Check report
        return Check("panel_ids_targets_exist", "fail", str(e))


def _check_id_walk_idempotent(country) -> Check:
    """Applying ``id_walk`` to an already-canonical spine must be a no-op.

    ``id_walk`` is a single-pass rename (GH #1245), which is NOT idempotent
    on its own when a wave's map has a chain (Burkina Faso 2021-22: 80
    households move onto an id another household moves off; a second pass
    would move them again).  Exactly-once rests on ``id_walk`` recognising
    an already-walked wave from its own ids and leaving it alone -- the
    ``df.attrs['id_converted']`` flag is only a fast path, and a table
    derived from a served one arrives without it.

    This check clears the flag, reruns ``id_walk`` on the served spine and
    confirms the row count and index set are unchanged.  A served spine
    that ``id_walk`` refuses (``IdWalkError``: raw and walked ids mixed in
    one wave, or only ids it cannot classify) fails the check.

    The spine is an index-only frame (zero columns).  Until the GH #1245
    review, ``id_walk`` returned any ``df.empty`` frame untouched -- and pandas
    calls a zero-column frame empty -- so this check never reached the walk
    and passed vacuously.  ``id_walk`` now tests for zero ROWS.  With its
    detection removed (a bare single-pass rename), the check fails on
    Burkina Faso's served spine, so it does exercise the walk.  The
    pre-closure form of this check would have caught the Burkina Faso
    2021-22 attrs bug from commit 4db41a27 (392 duplicate tuples out of
    ~78,000).
    """
    try:
        from .local_tools import id_walk
        spine, provenance = _panel_spine(country)
        if spine is None:
            return Check("id_walk_idempotent", "warn", provenance)

        ui = country.updated_ids
        if not ui or not any(m for m in ui.values()):
            return Check("id_walk_idempotent", "pass",
                         f"No non-empty updated_ids (skipped; spine={provenance})")

        before_rows = len(spine)
        before_ids = set(zip(
            spine.index.get_level_values("i"),
            spine.index.get_level_values("t"),
        ))

        # Re-apply id_walk. Even though the spine already went through
        # _finalize_result once, running id_walk again on a clean copy
        # should produce the same set of (i, t) tuples: id_walk must
        # recognise every walked wave and leave it alone (GH #1245).
        #
        # Clear .attrs so the flag cannot be what saves it.
        replayed = spine.copy()
        replayed.attrs = {}
        replayed = id_walk(replayed, ui, hh_index="i")

        after_rows = len(replayed)
        after_ids = set(zip(
            replayed.index.get_level_values("i"),
            replayed.index.get_level_values("t"),
        ))

        delta_rows = after_rows - before_rows
        only_before = len(before_ids - after_ids)
        only_after = len(after_ids - before_ids)

        if delta_rows != 0 or only_before or only_after:
            return Check(
                "id_walk_idempotent", "fail",
                f"id_walk not idempotent: rows {before_rows}->{after_rows} "
                f"(delta {delta_rows:+d}), {only_before} disappeared, "
                f"{only_after} appeared ({provenance})"
            )
        return Check("id_walk_idempotent", "pass",
                     f"id_walk is idempotent on {provenance} "
                     f"({before_rows} rows)")
    except Exception as e:  # broad catch intentional: surfaced via Check report
        return Check("id_walk_idempotent", "fail", str(e))


def check_panel_consistency(country) -> SanityReport:
    """Run panel-specific sanity checks on a Country object.

    Runs eight checks grouped into three tiers:

    **Existence** — ``has_panel_ids``, ``has_updated_ids``.

    **Structural consistency** — ``updated_ids_cover_waves``,
    ``ids_self_consistent`` (both now understand disjoint panels by
    inferring baselines from ``panel_ids`` chain origins);
    ``panel_ids_targets_exist`` (every chain endpoint actually appears
    in ``household_roster``).

    **Runtime correctness** — ``attrition_monotonic`` (cross-wave
    overlap on ``household_roster`` per chain), ``ids_applied_consistently``
    (spine IDs are in the canonical post-``id_walk`` form),
    ``id_walk_idempotent`` (re-applying ``id_walk`` is a no-op).

    Parameters
    ----------
    country : Country
        A ``Country`` instance (e.g., ``ll.Country('Uganda')``).

    Returns
    -------
    SanityReport
    """
    report = SanityReport(country=country.name, feature="[panel]")

    # Existence checks first. Run both unconditionally.
    has_pi = _check_has_panel_ids(country)
    has_ui = _check_has_updated_ids(country)
    report.checks.append(has_pi)
    report.checks.append(has_ui)

    # If neither exists there's nothing useful left to check — return
    # early and skip the downstream checks so the report stays concise.
    if has_pi.status == "fail" and has_ui.status == "fail":
        return report

    # Structural + runtime checks. These rely on panel_ids and/or
    # updated_ids and the household_roster spine; they gracefully
    # skip when their prerequisites are missing.
    report.checks.append(_check_updated_ids_cover_waves(country))
    report.checks.append(_check_ids_are_self_consistent(country))
    report.checks.append(_check_panel_ids_targets_exist(country))
    report.checks.append(_check_panel_attrition_monotonic(country))
    report.checks.append(_check_ids_applied_consistently(country))
    report.checks.append(_check_id_walk_idempotent(country))

    return report
