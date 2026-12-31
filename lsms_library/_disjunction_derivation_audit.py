"""Read-only diagnostic census for GH #2280 (disjunction & age-threshold derivations).

Not imported by any library module.  All held-file reads go
through the sanctioned ``lsms_library`` interfaces (``Country``,
``get_dataframe``, ``get_formatting_functions``, ``countries_root``).

Covers three diagnostic surfaces:
- **Part A (manual inventory)**: how each country builds ``farm_work``,
  ``SOB_work``, ``wage_work`` and ``working_age``, and the status disjunctions of
  ``labor``, as read from the scripts at 76e7d1a32.  It is typed in here, so it
  does not follow later edits to the scripts.  Which countries declare the tables
  and which keys are registered are read live.  Six constructions also have a live
  AST spot check; the others have none.
- **Part B (Held-Data Empirical Sizing)**: decomposes ``SOB_work`` (9-cell
  truth table comparing 3-valued Kleene OR against lossy 2-valued
  ``fillna(False)`` OR) and ``working_age`` (eligibility cutoff vs actual
  module responses and roster omissions) on held ``Uganda`` (all 8 waves) and
  ``Togo`` (``2018``, ``2021-22``).
- **Part C (policy projections)**: rows each option would stamp, and the re-warm
  it would cost IF every registration function went into the country module.

Reading a missing answer as "no" is not by itself a defect here.  Malawi registers
its hour sums and documents them ("each summing the answered activities only"), so
whether its flags should be NA instead is a question for a ruling, as are the other
proposals below.  Niger's ``working_age`` threshold was ruled in GH #1927; its
``CONTENTS.org`` says it "must never be called Section 4A eligibility".
"""
from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence

import numpy as np
import pandas as pd

from lsms_library.catalog import countries as catalog_countries
from lsms_library.derivations import derivation_records, framework_records
from lsms_library.local_tools import get_dataframe, get_formatting_functions
from lsms_library.paths import countries_root


# ---------------------------------------------------------------------------
# Pure 3-valued Kleene OR vs lossy 2-valued fillna(False) OR helpers
# ---------------------------------------------------------------------------

def _as_nullable_bool(series: pd.Series) -> pd.Series:
    """Coerce a boolean-like Series to pandas nullable ``boolean`` dtype."""
    return pd.Series(series, copy=False).astype("boolean")


def kleene_or(*inputs: pd.Series) -> pd.Series:
    """Strict 3-valued Kleene disjunction over one or more nullable bool Series.

    Truth table for two inputs ``(a, b)``:
    - ``True | anything  -> True``  (including ``True | NA -> True``)
    - ``False | False    -> False``
    - ``False | NA       -> NA``    (partial nonresponse never collapses to False)
    - ``NA | NA          -> NA``
    """
    if not inputs:
        raise ValueError("kleene_or requires at least one input Series")
    out = _as_nullable_bool(inputs[0])
    for nxt in inputs[1:]:
        out = out | _as_nullable_bool(nxt)
    return out.astype("boolean")


def lossy_fillna_or(*inputs: pd.Series) -> pd.Series:
    """Lossy 2-valued OR that treats missing components as False unless all are NA.

    Same truth table as ``_dummy_from_hours(_sum_cols(...))`` (Malawi modern
    ``farm_work`` and ``SOB_work``): ``(False, NA)`` collapses to ``False``
    instead of remaining ``<NA>``.
    """
    if not inputs:
        raise ValueError("lossy_fillna_or requires at least one input Series")
    cols = [_as_nullable_bool(s) for s in inputs]
    any_present = pd.Series(False, index=cols[0].index, dtype=bool)
    any_true = pd.Series(False, index=cols[0].index, dtype=bool)
    for c in cols:
        any_present = any_present | c.notna().to_numpy(dtype=bool)
        any_true = any_true | c.eq(True).fillna(False).to_numpy(dtype=bool)
    out = pd.Series(pd.NA, index=cols[0].index, dtype="boolean")
    out.loc[any_present] = False
    out.loc[any_true] = True
    return out


@dataclass(frozen=True)
class DisjunctionBreakdown:
    """Exact 9-cell truth-table decomposition of a 2-question disjunction."""

    n_rows: int
    tf: int          # (True, False)
    ft: int          # (False, True)  -- second question alone flips False -> True
    tt: int          # (True, True)
    ff: int          # (False, False)
    t_na: int        # (True, NA)     -- Kleene-absorbed True
    na_t: int        # (NA, True)     -- Kleene-absorbed True
    f_na: int        # (False, NA)    -- partial nonresponse: Kleene=NA, lossy=False
    na_f: int        # (NA, False)    -- partial nonresponse: Kleene=NA, lossy=False
    na_na: int       # (NA, NA)

    @property
    def total_true(self) -> int:
        return self.tf + self.ft + self.tt + self.t_na + self.na_t

    @property
    def kleene_false(self) -> int:
        return self.ff

    @property
    def kleene_na(self) -> int:
        return self.f_na + self.na_f + self.na_na

    @property
    def kleene_absorbed(self) -> int:
        """Rows where True absorbs an NA sibling: ``(True, NA)`` + ``(NA, True)``."""
        return self.t_na + self.na_t

    @property
    def partial_nonresponse(self) -> int:
        """Rows where Kleene OR (``<NA>``) diverges from lossy ``fillna(False)`` (``False``)."""
        return self.f_na + self.na_f

    @property
    def second_input_only(self) -> int:
        """Rows where the second input alone makes the disjunction True."""
        return self.ft + self.na_t


def decompose_binary_disjunction(qa: pd.Series, qb: pd.Series) -> DisjunctionBreakdown:
    """Compute the exact 9-cell truth table for two nullable boolean answers."""
    a = _as_nullable_bool(qa)
    b = _as_nullable_bool(qb)
    if len(a) != len(b):
        raise ValueError(f"Mismatched lengths: {len(a)} vs {len(b)}")
    a_t = a.eq(True).fillna(False).to_numpy(dtype=bool)
    a_f = a.eq(False).fillna(False).to_numpy(dtype=bool)
    a_n = a.isna().to_numpy(dtype=bool)
    b_t = b.eq(True).fillna(False).to_numpy(dtype=bool)
    b_f = b.eq(False).fillna(False).to_numpy(dtype=bool)
    b_n = b.isna().to_numpy(dtype=bool)
    bd = DisjunctionBreakdown(
        n_rows=int(len(a)),
        tf=int((a_t & b_f).sum()),
        ft=int((a_f & b_t).sum()),
        tt=int((a_t & b_t).sum()),
        ff=int((a_f & b_f).sum()),
        t_na=int((a_t & b_n).sum()),
        na_t=int((a_n & b_t).sum()),
        f_na=int((a_f & b_n).sum()),
        na_f=int((a_n & b_f).sum()),
        na_na=int((a_n & b_n).sum()),
    )
    cell_sum = (
        bd.tf + bd.ft + bd.tt + bd.ff
        + bd.t_na + bd.na_t + bd.f_na + bd.na_f + bd.na_na
    )
    if cell_sum != bd.n_rows:
        raise AssertionError(f"9-cell sum {cell_sum} != n_rows {bd.n_rows}")
    return bd


@dataclass(frozen=True)
class WorkingAgeBreakdown:
    """Agreement matrix between ``working_age`` and observed module responses."""

    cutoff: int | None
    n_built: int
    wa_true_answered: int
    wa_true_all_blank: int
    wa_false_answered: int
    wa_false_all_blank: int
    wa_na_answered: int
    wa_na_all_blank: int
    roster_ge_cutoff_missing: int | None = None
    roster_lt_cutoff_missing: int | None = None
    roster_na_missing: int | None = None

    @property
    def n_served_after_dropna_all(self) -> int:
        """Rows surviving ``_finalize_result``'s ``dropna(how='all')``."""
        return self.n_built - self.wa_na_all_blank

    @property
    def wa_true_total(self) -> int:
        return self.wa_true_answered + self.wa_true_all_blank

    @property
    def wa_false_total(self) -> int:
        return self.wa_false_answered + self.wa_false_all_blank

    @property
    def wa_na_total(self) -> int:
        return self.wa_na_answered + self.wa_na_all_blank


def decompose_working_age(
    working_age: pd.Series,
    any_answer: pd.Series,
    *,
    cutoff: int | None = None,
    roster_ages: pd.Series | None = None,
    in_activity: pd.Series | None = None,
) -> WorkingAgeBreakdown:
    """Cross-tabulate ``working_age`` against non-null activity responses and roster."""
    wa = _as_nullable_bool(working_age)
    ans = pd.Series(any_answer, copy=False).fillna(False).to_numpy(dtype=bool)
    wa_t = wa.eq(True).fillna(False).to_numpy(dtype=bool)
    wa_f = wa.eq(False).fillna(False).to_numpy(dtype=bool)
    wa_n = wa.isna().to_numpy(dtype=bool)

    miss_ge = miss_lt = miss_na = None
    if roster_ages is not None and in_activity is not None and cutoff is not None:
        r_age = pd.to_numeric(roster_ages, errors="coerce")
        absent = ~pd.Series(in_activity, index=r_age.index).fillna(False).to_numpy(dtype=bool)
        miss_ge = int((absent & (r_age >= cutoff).fillna(False).to_numpy(dtype=bool)).sum())
        miss_lt = int((absent & (r_age < cutoff).fillna(False).to_numpy(dtype=bool)).sum())
        miss_na = int((absent & r_age.isna().to_numpy(dtype=bool)).sum())

    return WorkingAgeBreakdown(
        cutoff=cutoff,
        n_built=int(len(wa)),
        wa_true_answered=int((wa_t & ans).sum()),
        wa_true_all_blank=int((wa_t & ~ans).sum()),
        wa_false_answered=int((wa_f & ans).sum()),
        wa_false_all_blank=int((wa_f & ~ans).sum()),
        wa_na_answered=int((wa_n & ans).sum()),
        wa_na_all_blank=int((wa_n & ~ans).sum()),
        roster_ge_cutoff_missing=miss_ge,
        roster_lt_cutoff_missing=miss_lt,
        roster_na_missing=miss_na,
    )


# ---------------------------------------------------------------------------
# Part A: Manual inventory and six AST spot checks
# ---------------------------------------------------------------------------

#: Canonical taxonomy values for ``ColumnConstruction.mechanism``.
MECHANISMS = frozenset({
    "direct_1to1",
    "hours_threshold_1to1",
    "disjunction_kleene",
    "disjunction_lossy_fillna",
    "age_threshold",
    "observed_skip_marker",
    "derived_boolean_rule",
})

#: Canonical taxonomy values for ``ColumnConstruction.kleene_semantics``.
KLEENE_SEMANTICS = frozenset({
    "exact_1to1",
    "kleene_3val",
    "lossy_2val_fillna",
    "na_preserving_comparison",
    "na_to_false_comparison",
    "na_to_false_non_wa_overwrite",
    "derived_status_or_conflict",
})


@dataclass(frozen=True)
class ColumnConstruction:
    """Static classification of one served column's construction across waves."""

    country: str
    table: str
    waves: tuple[str, ...]
    column: str
    mechanism: str
    raw_inputs: tuple[str, ...]
    kleene_semantics: str
    min_age: int | None
    registered_key: str | None
    source_file: str
    notes: str = ""

    def __post_init__(self) -> None:
        if self.mechanism not in MECHANISMS:
            raise ValueError(f"Unknown mechanism: {self.mechanism!r}")
        if self.kleene_semantics not in KLEENE_SEMANTICS:
            raise ValueError(f"Unknown kleene_semantics: {self.kleene_semantics!r}")


@dataclass(frozen=True)
class AstPatternCheck:
    """AST verification result for a specific code pattern in a country builder."""

    country: str
    table: str
    source_file: str
    check_name: str
    detected: bool
    summary: str


@dataclass(frozen=True)
class CorpusCensus:
    """The manual inventory, the live declarations and the six AST spot checks."""

    catalog_countries: tuple[str, ...]
    non_catalog_dirs: tuple[str, ...]
    people_last7days_countries: tuple[str, ...]
    labor_countries: tuple[str, ...]
    constructions: tuple[ColumnConstruction, ...]
    ast_checks: tuple[AstPatternCheck, ...]

    @property
    def lossy_disjunctions(self) -> tuple[ColumnConstruction, ...]:
        return tuple(
            c for c in self.constructions
            if c.mechanism == "disjunction_lossy_fillna"
        )

    @property
    def kleene_disjunctions(self) -> tuple[ColumnConstruction, ...]:
        return tuple(
            c for c in self.constructions
            if c.mechanism == "disjunction_kleene"
        )

    @property
    def age_threshold_constructions(self) -> tuple[ColumnConstruction, ...]:
        return tuple(
            c for c in self.constructions
            if c.table == "people_last7days" and c.mechanism == "age_threshold"
        )

    @property
    def observed_skip_constructions(self) -> tuple[ColumnConstruction, ...]:
        return tuple(
            c for c in self.constructions
            if c.table == "people_last7days" and c.mechanism == "observed_skip_marker"
        )

    @property
    def na_to_false_constructions(self) -> tuple[ColumnConstruction, ...]:
        return tuple(
            c for c in self.constructions
            if c.kleene_semantics in (
                "lossy_2val_fillna",
                "na_to_false_comparison",
                "na_to_false_non_wa_overwrite",
            )
        )


def _registered_key_for(country: str, table: str, column: str) -> str | None:
    """Look up any derivation key in ``derivations.yml`` covering ``(country, table, column)``."""
    recs = dict(derivation_records(country))
    for k, r in framework_records().items():
        if r.applies_to(country):
            recs[k] = r
    hits = [
        k for k, r in sorted(recs.items())
        if r.table in (None, table) and column in (r.columns or [])
    ]
    return "+".join(hits) if hits else None


def _parse_python_ast(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def _function_node(tree: ast.Module, name: str) -> ast.FunctionDef | None:
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return node
    return None


def _ast_contains_call(node: ast.AST, func_name: str) -> bool:
    for sub in ast.walk(node):
        if isinstance(sub, ast.Call):
            fn = sub.func
            if isinstance(fn, ast.Name) and fn.id == func_name:
                return True
            if isinstance(fn, ast.Attribute) and fn.attr == func_name:
                return True
    return False


def _ast_has_subscript_assign_from_call(
    node: ast.AST, target_key: str, outer_call: str
) -> bool:
    """Check ``out[target_key] = outer_call(...)`` inside an AST block."""
    for sub in ast.walk(node):
        if isinstance(sub, ast.Assign):
            for tgt in sub.targets:
                if (
                    isinstance(tgt, ast.Subscript)
                    and isinstance(tgt.slice, ast.Constant)
                    and tgt.slice.value == target_key
                    and _ast_contains_call(sub.value, outer_call)
                ):
                    return True
    return False


def _verify_ast_patterns(croot: Path) -> tuple[AstPatternCheck, ...]:
    """Look for six code patterns.  Absent is an answer too: ``detected`` False."""
    checks: list[AstPatternCheck] = []

    # 1. Malawi: _sum_cols fills NA with 0.0 and _people_last7days_block derives
    #    farm_work / SOB_work from _dummy_from_hours(hours[...]) while wage_work
    #    uses explicit 3-valued Kleene OR.
    malawi_path = croot / "Malawi" / "_" / "malawi.py"
    m_tree = _parse_python_ast(malawi_path)
    sum_cols_fn = _function_node(m_tree, "_sum_cols")
    block_fn = _function_node(m_tree, "_people_last7days_block")
    sum_uses_fillna = bool(sum_cols_fn is not None and _ast_contains_call(sum_cols_fn, "fillna"))
    block_farm_via_hours = bool(
        block_fn is not None
        and _ast_has_subscript_assign_from_call(block_fn, "farm_work", "_dummy_from_hours")
    )
    block_sob_via_hours = bool(
        block_fn is not None
        and _ast_has_subscript_assign_from_call(block_fn, "SOB_work", "_dummy_from_hours")
    )
    checks.append(
        AstPatternCheck(
            country="Malawi",
            table="people_last7days",
            source_file="Malawi/_/malawi.py",
            check_name="malawi_modern_farm_sob_lossy_sum_cols_or",
            detected=sum_uses_fillna and block_farm_via_hours and block_sob_via_hours,
            summary=(
                "_sum_cols adds v.fillna(0.0) whenever any_present is True, and "
                "_people_last7days_block passes hours['farm_hrs'] / hours['SB_hrs'] "
                "into _dummy_from_hours, collapsing (0, NA) -> False instead of <NA> "
                "in modern waves (2016-17, 2019-20, 2024-25)."
            ),
        )
    )

    # 2. Uganda: _any_yes uses nullable boolean `|` (Kleene 3-valued OR)
    uganda_path = croot / "Uganda" / "_" / "uganda.py"
    u_tree = _parse_python_ast(uganda_path)
    any_yes_fn = _function_node(u_tree, "_any_yes")
    ug_has_bitor = bool(
        any_yes_fn is not None
        and any(isinstance(n, ast.BitOr) for n in ast.walk(any_yes_fn))
        and _ast_contains_call(any_yes_fn, "_yes_no")
    )
    checks.append(
        AstPatternCheck(
            country="Uganda",
            table="people_last7days",
            source_file="Uganda/_/uganda.py",
            check_name="uganda_sob_kleene_bitor",
            detected=ug_has_bitor,
            summary=(
                "_any_yes combines _yes_no nullable boolean Series with `|`, "
                "preserving 3-valued Kleene OR (True|NA->True, False|NA->NA)."
            ),
        )
    )

    # 3. Nigeria W5: _either01 uses Kleene 3-valued logic, BUT people_last7days_from_s4aq
    #    and people_last7days_from_s3q overwrite activity flags to 0.0 for notwa rows.
    nigeria_path = croot / "Nigeria" / "_" / "nigeria.py"
    n_tree = _parse_python_ast(nigeria_path)
    either_fn = _function_node(n_tree, "_either01")
    s4aq_fn = _function_node(n_tree, "people_last7days_from_s4aq")
    ng_either_kleene = bool(
        either_fn is not None
        and any(isinstance(n, ast.BitAnd) for n in ast.walk(either_fn))
        and any(isinstance(n, ast.BitOr) for n in ast.walk(either_fn))
    )
    ng_notwa_overwrite = bool(
        s4aq_fn is not None
        and any(isinstance(n, ast.Name) and n.id == "notwa" for n in ast.walk(s4aq_fn))
    )
    checks.append(
        AstPatternCheck(
            country="Nigeria",
            table="people_last7days",
            source_file="Nigeria/_/nigeria.py",
            check_name="nigeria_w5_either01_kleene_with_notwa_zeroing",
            detected=ng_either_kleene and ng_notwa_overwrite,
            summary=(
                "_either01 implements 3-valued Kleene OR for W5 farm_work/SOB_work, "
                "but both s3q and s4aq builders overwrite flags to 0.0 (False) where "
                "working_age == 0 (and s3q1/s4aq1 == 1 turns NaN into False)."
            ),
        )
    )

    # 4. Tanzania: people_last7days_for_wave overwrites flags to False for ~working_age
    tanzania_path = croot / "Tanzania" / "_" / "tanzania.py"
    t_tree = _parse_python_ast(tanzania_path)
    tz_fn = _function_node(t_tree, "people_last7days_for_wave")
    tz_notwa = bool(
        tz_fn is not None
        and any(isinstance(n, ast.Name) and n.id == "not_wa" for n in ast.walk(tz_fn))
    )
    checks.append(
        AstPatternCheck(
            country="Tanzania",
            table="people_last7days",
            source_file="Tanzania/_/tanzania.py",
            check_name="tanzania_not_wa_overwrite_false",
            detected=tz_notwa,
            summary=(
                "people_last7days_for_wave sets farm_work/SOB_work/wage_work to False "
                "for ~working_age rows, and hh_e01_1 == 1 coerces NaN to False."
            ),
        )
    )

    # 5. Niger 2011-12: `working_age = (age >= 6)` on float64 without NA mask
    niger11_path = croot / "Niger" / "2011-12" / "_" / "people_last7days.py"
    n11_tree = _parse_python_ast(niger11_path)
    n11_wa_assign = None
    for node in n11_tree.body:
        if isinstance(node, ast.Assign):
            for tgt in node.targets:
                if isinstance(tgt, ast.Name) and tgt.id == "working_age":
                    n11_wa_assign = node.value
    n11_bare_ge = bool(
        isinstance(n11_wa_assign, ast.Compare)
        and len(n11_wa_assign.ops) == 1
        and isinstance(n11_wa_assign.ops[0], ast.GtE)
    )
    checks.append(
        AstPatternCheck(
            country="Niger",
            table="people_last7days",
            source_file="Niger/2011-12/_/people_last7days.py",
            check_name="niger_2011_working_age_nan_to_false",
            detected=n11_bare_ge,
            summary=(
                "working_age = (age >= 6) on float64 Series evaluates NaN >= 6 as "
                "False instead of <NA> (no .where(age.notna(), pd.NA))."
            ),
        )
    )

    # 6. Ethiopia labor vs Malawi::labor::wage-job registration parity
    eth_pay_path = croot / "Ethiopia" / "_" / "ethiopia_employee_pay.py"
    e_tree = _parse_python_ast(eth_pay_path)
    eth_job_fn = _function_node(e_tree, "_job")
    eth_has_employee_or = False
    if eth_job_fn is not None:
        for sub in ast.walk(eth_job_fn):
            if isinstance(sub, ast.Assign):
                for tgt in sub.targets:
                    if (
                        isinstance(tgt, ast.Name)
                        and tgt.id == "employee"
                        and any(isinstance(n, ast.BitOr) for n in ast.walk(sub.value))
                    ):
                        eth_has_employee_or = True
    eth_labor_reg = _registered_key_for("Ethiopia", "labor", "EmploymentStatus")
    mwi_labor_reg = _registered_key_for("Malawi", "labor", "EmploymentStatus")
    checks.append(
        AstPatternCheck(
            country="Ethiopia",
            table="labor",
            source_file="Ethiopia/_/ethiopia_employee_pay.py",
            check_name="ethiopia_labor_employee_disjunction_unregistered_vs_malawi",
            detected=(
                eth_has_employee_or
                and eth_labor_reg is None
                and mwi_labor_reg == "Malawi::labor::wage-job"
            ),
            summary=(
                "Ethiopia/_/ethiopia_employee_pay.py constructs EmploymentStatus via "
                "the same 4-way disjunction as Malawi::labor::wage-job, but is "
                "unregistered in Ethiopia/_/derivations.yml."
            ),
        )
    )

    return tuple(checks)


def _ehcvm_p7_constructions(
    country: str, waves: tuple[str, ...], source_file: str
) -> list[ColumnConstruction]:
    out: list[ColumnConstruction] = []
    for col, raw in (
        ("farm_work", ("s04q06",)),
        ("SOB_work", ("s04q07",)),
        ("wage_work", ("s04q08",)),
    ):
        out.append(
            ColumnConstruction(
                country=country,
                table="people_last7days",
                waves=waves,
                column=col,
                mechanism="direct_1to1",
                raw_inputs=raw,
                kleene_semantics="exact_1to1",
                min_age=None,
                registered_key=_registered_key_for(country, "people_last7days", col),
                source_file=source_file,
                notes="EHCVM 1=Oui / 2=Non direct question.",
            )
        )
    out.append(
        ColumnConstruction(
            country=country,
            table="people_last7days",
            waves=waves,
            column="working_age",
            mechanism="age_threshold",
            raw_inputs=("s01q04a", "s01q03a", "s01q03b", "s01q03c", "s00q23a"),
            kleene_semantics="na_preserving_comparison",
            min_age=6,
            registered_key=_registered_key_for(country, "people_last7days", "working_age"),
            source_file=source_file,
            notes=(
                "roster_age >= 6 (WB/ECVMA cutoff; EHCVM Section 4A questionnaire "
                "asks age >= 5, so 5-year-olds carry working_age=False despite answering)."
            ),
        )
    )
    return out


def build_corpus_census() -> CorpusCensus:
    """Assemble the typed-in inventory beside what the config tree declares today."""
    croot = Path(countries_root())
    cat = tuple(catalog_countries())
    all_dirs = tuple(
        sorted(
            p.name
            for p in croot.iterdir()
            if p.is_dir() and not p.name.startswith(".")
        )
    )
    non_cat = tuple(sorted(set(all_dirs) - set(cat)))

    # Discover which catalog countries declare people_last7days and labor from data_scheme.yml
    import lsms_library as ll

    p7_countries: list[str] = []
    labor_countries: list[str] = []
    for c in cat:
        ds = ll.Country(c, preload_panel_ids=False).data_scheme
        if "people_last7days" in ds:
            p7_countries.append(c)
        if "labor" in ds:
            labor_countries.append(c)

    records: list[ColumnConstruction] = []

    # ---- people_last7days across all 14 declaring countries ----
    # 1. EHCVM 2018+ waves (7 countries; Mali's people_last7days is EAC-I only)
    ehcvm_specs = [
        ("Benin", ("2018-19", "2021-22"), "Benin/{2018-19,2021-22}/_/people_last7days.py"),
        ("Burkina_Faso", ("2018-19",), "Burkina_Faso/2018-19/_/people_last7days.py"),
        ("CotedIvoire", ("2018-19", "2021-22"), "CotedIvoire/{2018-19,2021-22}/_/people_last7days.py"),
        ("Guinea-Bissau", ("2018-19",), "Guinea-Bissau/2018-19/_/people_last7days.py"),
        ("Niger", ("2018-19", "2021-22"), "Niger/{2018-19,2021-22}/_/people_last7days.py"),
        ("Senegal", ("2018-19",), "Senegal/2018-19/_/people_last7days.py"),
        ("Togo", ("2018", "2021-22"), "Togo/{2018,2021-22}/_/people_last7days.py"),
    ]
    for country, waves, src_file in ehcvm_specs:
        records.extend(_ehcvm_p7_constructions(country, waves, src_file))

    # 2. Mali EAC-I (2014-15, 2017-18)
    for col, raw in (
        ("farm_work", ("s04q01", "s4q01")),
        ("SOB_work", ("s04q02", "s4q02")),
        ("wage_work", ("s04q03", "s4q03")),
    ):
        records.append(
            ColumnConstruction(
                country="Mali",
                table="people_last7days",
                waves=("2014-15", "2017-18"),
                column=col,
                mechanism="direct_1to1",
                raw_inputs=raw,
                kleene_semantics="exact_1to1",
                min_age=None,
                registered_key=_registered_key_for("Mali", "people_last7days", col),
                source_file="Mali/{2014-15,2017-18}/_/people_last7days.py",
                notes="EAC-I 1=Oui / 2=Non direct question.",
            )
        )
    records.append(
        ColumnConstruction(
            country="Mali",
            table="people_last7days",
            waves=("2014-15", "2017-18"),
            column="working_age",
            mechanism="age_threshold",
            raw_inputs=("s01q04a", "s1q04a"),
            kleene_semantics="na_preserving_comparison",
            min_age=6,
            registered_key=_registered_key_for("Mali", "people_last7days", "working_age"),
            source_file="Mali/{2014-15,2017-18}/_/people_last7days.py",
            notes="Age >= 6; 2014-15 maps 98/99 to NA before comparison (GH #2076).",
        )
    )

    # 3. Niger ECVMA (2011-12, 2014-15)
    for col, raw in (
        ("farm_work", ("ms04q03", "MS04Q01")),
        ("SOB_work", ("ms04q05", "MS04Q02")),
        ("wage_work", ("ms04q01", "MS04Q03")),
    ):
        records.append(
            ColumnConstruction(
                country="Niger",
                table="people_last7days",
                waves=("2011-12", "2014-15"),
                column=col,
                mechanism="direct_1to1",
                raw_inputs=raw,
                kleene_semantics="exact_1to1",
                min_age=None,
                registered_key=_registered_key_for("Niger", "people_last7days", col),
                source_file="Niger/{2011-12,2014-15}/_/people_last7days.py",
                notes="2011-12 uses 30-day recall (GH #882); 2014-15 uses 7-day recall.",
            )
        )
    records.append(
        ColumnConstruction(
            country="Niger",
            table="people_last7days",
            waves=("2011-12", "2014-15"),
            column="working_age",
            mechanism="age_threshold",
            raw_inputs=("ms01q06a", "MS01Q06A"),
            kleene_semantics="na_to_false_comparison",
            min_age=6,
            registered_key=_registered_key_for("Niger", "people_last7days", "working_age"),
            source_file="Niger/{2011-12,2014-15}/_/people_last7days.py",
            notes=(
                "2011-12 uses float64 (age >= 6) so NaN -> False; "
                "2014-15 masks blank_age to False (98/99 -> NA per GH #2076)."
            ),
        )
    )

    # 4. GhanaAHIES (2022Q1..2024Q4)
    gh_waves = tuple(f"{y}Q{q}" for y in (2022, 2023, 2024) for q in (1, 2, 3, 4))
    for col, raw in (
        ("farm_work", ("s4aq7",)),
        ("SOB_work", ("s4aq11",)),
        ("wage_work", ("s4aq1",)),
    ):
        records.append(
            ColumnConstruction(
                country="GhanaAHIES",
                table="people_last7days",
                waves=gh_waves,
                column=col,
                mechanism="direct_1to1",
                raw_inputs=raw,
                kleene_semantics="exact_1to1",
                min_age=None,
                registered_key=_registered_key_for("GhanaAHIES", "people_last7days", col),
                source_file="GhanaAHIES/_/ghanaahies.py",
                notes="Direct Yes/No; first-yes cascade skips served as NA.",
            )
        )
    records.append(
        ColumnConstruction(
            country="GhanaAHIES",
            table="people_last7days",
            waves=gh_waves,
            column="working_age",
            mechanism="age_threshold",
            raw_inputs=("s1aq4y",),
            kleene_semantics="na_preserving_comparison",
            min_age=5,
            registered_key=_registered_key_for("GhanaAHIES", "people_last7days", "working_age"),
            source_file="GhanaAHIES/_/ghanaahies.py",
            notes="Age >= 5 (matches Section 4A header '5 years or older').",
        )
    )

    # 5. Ethiopia ESS (2011-12..2015-16 hours-derived; 2018-19..2021-22 direct)
    for col, raw in (
        ("farm_work", ("hh_s4q04",)),
        ("SOB_work", ("hh_s4q05",)),
        ("wage_work", ("hh_s4q07",)),
    ):
        records.append(
            ColumnConstruction(
                country="Ethiopia",
                table="people_last7days",
                waves=("2011-12", "2013-14", "2015-16"),
                column=col,
                mechanism="hours_threshold_1to1",
                raw_inputs=raw,
                kleene_semantics="exact_1to1",
                min_age=None,
                registered_key=_registered_key_for("Ethiopia", "people_last7days", col),
                source_file="Ethiopia/_/ethiopia.py",
                notes="Recoded from single hours column: >0 -> True, ==0 -> False, NA -> NA (GH #2161).",
            )
        )
    for col, raw in (
        ("farm_work", ("s4q05",)),
        ("SOB_work", ("s4q08",)),
        ("wage_work", ("s4q12",)),
    ):
        records.append(
            ColumnConstruction(
                country="Ethiopia",
                table="people_last7days",
                waves=("2018-19", "2021-22"),
                column=col,
                mechanism="direct_1to1",
                raw_inputs=raw,
                kleene_semantics="exact_1to1",
                min_age=None,
                registered_key=_registered_key_for("Ethiopia", "people_last7days", col),
                source_file="Ethiopia/_/ethiopia.py",
                notes="Direct 1=Yes / 2=No activity screen.",
            )
        )
    records.append(
        ColumnConstruction(
            country="Ethiopia",
            table="people_last7days",
            waves=("2011-12", "2013-14", "2015-16"),
            column="working_age",
            mechanism="observed_skip_marker",
            raw_inputs=("hh_s4q01",),
            kleene_semantics="na_preserving_comparison",
            min_age=None,
            registered_key=_registered_key_for("Ethiopia", "people_last7days", "working_age"),
            source_file="Ethiopia/_/ethiopia.py",
            notes="Observed module marker hh_s4q01 == 'X' (nullable string dtype preserves NA).",
        )
    )
    records.append(
        ColumnConstruction(
            country="Ethiopia",
            table="people_last7days",
            waves=("2018-19", "2021-22"),
            column="working_age",
            mechanism="observed_skip_marker",
            raw_inputs=("s4q00",),
            kleene_semantics="na_to_false_comparison",
            min_age=None,
            registered_key=_registered_key_for("Ethiopia", "people_last7days", "working_age"),
            source_file="Ethiopia/_/ethiopia.py",
            notes="Observed module marker pd.to_numeric(s4q00) == 1 (NaN -> False).",
        )
    )

    # 6. Tanzania NPS (2019-20, 2020-21)
    for col, raw in (
        ("farm_work", ("hh_e07",)),
        ("SOB_work", ("hh_e05",)),
        ("wage_work", ("hh_e03",)),
    ):
        records.append(
            ColumnConstruction(
                country="Tanzania",
                table="people_last7days",
                waves=("2019-20", "2020-21"),
                column=col,
                mechanism="direct_1to1",
                raw_inputs=raw,
                kleene_semantics="na_to_false_non_wa_overwrite",
                min_age=None,
                registered_key=_registered_key_for("Tanzania", "people_last7days", col),
                source_file="Tanzania/_/tanzania.py",
                notes="1:1 question overwritten to False where ~working_age.",
            )
        )
    records.append(
        ColumnConstruction(
            country="Tanzania",
            table="people_last7days",
            waves=("2019-20", "2020-21"),
            column="working_age",
            mechanism="observed_skip_marker",
            raw_inputs=("hh_e01_1",),
            kleene_semantics="na_to_false_comparison",
            min_age=None,
            registered_key=_registered_key_for("Tanzania", "people_last7days", "working_age"),
            source_file="Tanzania/_/tanzania.py",
            notes="Observed questionnaire age check hh_e01_1 == 1 (5+ years; NaN -> False).",
        )
    )

    # 7. Nigeria GHS-Panel (W1-W4 1:1; W5 2024Q1 Kleene disjunction for farm & SOB)
    ng_early = ("2010Q3", "2012Q3", "2015Q3", "2018Q3")
    for col, raw in (
        ("farm_work", ("s3q5", "s3aq5")),
        ("SOB_work", ("s3q6", "s3aq6")),
        ("wage_work", ("s3q4", "s3aq4")),
    ):
        records.append(
            ColumnConstruction(
                country="Nigeria",
                table="people_last7days",
                waves=ng_early,
                column=col,
                mechanism="direct_1to1",
                raw_inputs=raw,
                kleene_semantics="na_to_false_non_wa_overwrite",
                min_age=None,
                registered_key=_registered_key_for("Nigeria", "people_last7days", col),
                source_file="Nigeria/_/nigeria.py",
                notes="1:1 question overwritten to False where working_age == 0.",
            )
        )
    records.extend([
        ColumnConstruction(
            country="Nigeria",
            table="people_last7days",
            waves=("2024Q1",),
            column="farm_work",
            mechanism="disjunction_kleene",
            raw_inputs=("s4aq10", "s4aq11"),
            kleene_semantics="na_to_false_non_wa_overwrite",
            min_age=None,
            registered_key=_registered_key_for("Nigeria", "people_last7days", "farm_work"),
            source_file="Nigeria/_/nigeria.py",
            notes="Kleene OR via _either01 (GH #2188), then overwritten to False where working_age == 0.",
        ),
        ColumnConstruction(
            country="Nigeria",
            table="people_last7days",
            waves=("2024Q1",),
            column="SOB_work",
            mechanism="disjunction_kleene",
            raw_inputs=("s4aq6", "s4aq8"),
            kleene_semantics="na_to_false_non_wa_overwrite",
            min_age=None,
            registered_key=_registered_key_for("Nigeria", "people_last7days", "SOB_work"),
            source_file="Nigeria/_/nigeria.py",
            notes="Kleene OR via _either01 (GH #2188), then overwritten to False where working_age == 0.",
        ),
        ColumnConstruction(
            country="Nigeria",
            table="people_last7days",
            waves=("2024Q1",),
            column="wage_work",
            mechanism="direct_1to1",
            raw_inputs=("s4aq4",),
            kleene_semantics="na_to_false_non_wa_overwrite",
            min_age=None,
            registered_key=_registered_key_for("Nigeria", "people_last7days", "wage_work"),
            source_file="Nigeria/_/nigeria.py",
            notes="1:1 question overwritten to False where working_age == 0.",
        ),
        ColumnConstruction(
            country="Nigeria",
            table="people_last7days",
            waves=(*ng_early, "2024Q1"),
            column="working_age",
            mechanism="observed_skip_marker",
            raw_inputs=("s3q1", "s3aq1", "s4aq1"),
            kleene_semantics="na_to_false_comparison",
            min_age=None,
            registered_key=_registered_key_for("Nigeria", "people_last7days", "working_age"),
            source_file="Nigeria/_/nigeria.py",
            notes="Observed questionnaire age-check item == 1 (NaN -> False).",
        ),
    ])

    # 8. Malawi IHS/IHPS (legacy 2010-11, 2013-14; modern 2016-17, 2019-20, 2024-25)
    mwi_legacy = ("2010-11", "2013-14")
    mwi_modern = ("2016-17", "2019-20", "2024-25")
    records.extend([
        ColumnConstruction(
            country="Malawi",
            table="people_last7days",
            waves=mwi_legacy,
            column="farm_work",
            mechanism="hours_threshold_1to1",
            raw_inputs=("hh_e07",),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("Malawi", "people_last7days", "farm_work"),
            source_file="Malawi/_/malawi.py",
            notes="Single hours col hh_e07 > 0 -> True, == 0 -> False, NA -> NA.",
        ),
        ColumnConstruction(
            country="Malawi",
            table="people_last7days",
            waves=mwi_legacy,
            column="SOB_work",
            mechanism="hours_threshold_1to1",
            raw_inputs=("hh_e08",),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("Malawi", "people_last7days", "SOB_work"),
            source_file="Malawi/_/malawi.py",
            notes="Single hours col hh_e08 > 0 -> True, == 0 -> False, NA -> NA.",
        ),
        ColumnConstruction(
            country="Malawi",
            table="people_last7days",
            waves=mwi_modern,
            column="farm_work",
            mechanism="disjunction_lossy_fillna",
            raw_inputs=("hh_e07a", "hh_e07b", "hh_e07c"),
            kleene_semantics="lossy_2val_fillna",
            min_age=None,
            registered_key=_registered_key_for("Malawi", "people_last7days", "farm_work"),
            source_file="Malawi/_/malawi.py",
            notes=(
                "Derived via _dummy_from_hours(_sum_cols(hh_e07a, hh_e07b, hh_e07c)); "
                "0 + NA -> 0 -> False instead of <NA>. partial-sum-hours covers hours only."
            ),
        ),
        ColumnConstruction(
            country="Malawi",
            table="people_last7days",
            waves=mwi_modern,
            column="SOB_work",
            mechanism="disjunction_lossy_fillna",
            raw_inputs=("hh_e08", "hh_e09"),
            kleene_semantics="lossy_2val_fillna",
            min_age=None,
            registered_key=_registered_key_for("Malawi", "people_last7days", "SOB_work"),
            source_file="Malawi/_/malawi.py",
            notes=(
                "Derived via _dummy_from_hours(_sum_cols(hh_e08, hh_e09)); "
                "0 + NA -> 0 -> False instead of <NA>. partial-sum-hours covers hours only."
            ),
        ),
        ColumnConstruction(
            country="Malawi",
            table="people_last7days",
            waves=(*mwi_legacy, *mwi_modern),
            column="wage_work",
            mechanism="disjunction_kleene",
            raw_inputs=("hh_e11", "hh_e10"),
            kleene_semantics="kleene_3val",
            min_age=None,
            registered_key=_registered_key_for("Malawi", "people_last7days", "wage_work"),
            source_file="Malawi/_/malawi.py",
            notes="Explicit 3-valued Kleene OR of wage (hh_e11 > 0) and ganyu (hh_e10 > 0).",
        ),
        ColumnConstruction(
            country="Malawi",
            table="people_last7days",
            waves=mwi_legacy,
            column="working_age",
            mechanism="observed_skip_marker",
            raw_inputs=("hh_e02",),
            kleene_semantics="na_preserving_comparison",
            min_age=None,
            registered_key=_registered_key_for("Malawi", "people_last7days", "working_age"),
            source_file="Malawi/_/malawi.py",
            notes="Observed questionnaire skip marker hh_e02 != 'X'.",
        ),
        ColumnConstruction(
            country="Malawi",
            table="people_last7days",
            waves=mwi_modern,
            column="working_age",
            mechanism="age_threshold",
            raw_inputs=("hh_b05a", "hh_b06_3a"),
            kleene_semantics="na_preserving_comparison",
            min_age=5,
            registered_key=_registered_key_for("Malawi", "people_last7days", "working_age"),
            source_file="Malawi/_/malawi.py",
            notes="Roster age >= 5 (Float64.ge(5) preserves NA; Visit 2 hh_b06_3a fallback on 2016-17 Panel).",
        ),
    ])

    # 9. Uganda UNPS (2005-06 1:1; 2009-10..2019-20 Kleene SOB_work; floor 5 then 10)
    ug_early_age = ("2005-06", "2009-10", "2010-11", "2011-12")
    ug_late_age = ("2013-14", "2015-16", "2018-19", "2019-20")
    ug_disj = ("2009-10", "2010-11", "2011-12", "2013-14", "2015-16", "2018-19", "2019-20")
    records.extend([
        ColumnConstruction(
            country="Uganda",
            table="people_last7days",
            waves=("2005-06",),
            column="SOB_work",
            mechanism="direct_1to1",
            raw_inputs=("hh7q4",),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("Uganda", "people_last7days", "SOB_work"),
            source_file="Uganda/_/uganda.py",
            notes="Section 7A single question hh7q4 (no separate unpaid-help question).",
        ),
        ColumnConstruction(
            country="Uganda",
            table="people_last7days",
            waves=ug_disj,
            column="SOB_work",
            mechanism="disjunction_kleene",
            raw_inputs=("h8q06/h8q6/s8q06", "h8q08/h8q8/s8q08"),
            kleene_semantics="kleene_3val",
            min_age=None,
            registered_key=_registered_key_for("Uganda", "people_last7days", "SOB_work"),
            source_file="Uganda/_/uganda.py",
            notes="Kleene 3-valued OR of own business (Q6) and unpaid family business help (Q8).",
        ),
        ColumnConstruction(
            country="Uganda",
            table="people_last7days",
            waves=(*ug_early_age, *ug_late_age),
            column="farm_work",
            mechanism="direct_1to1",
            raw_inputs=("hh7q3", "h8q12", "s8q12"),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("Uganda", "people_last7days", "farm_work"),
            source_file="Uganda/_/uganda.py",
            notes="Direct 1=Yes / 2=No.",
        ),
        ColumnConstruction(
            country="Uganda",
            table="people_last7days",
            waves=(*ug_early_age, *ug_late_age),
            column="wage_work",
            mechanism="direct_1to1",
            raw_inputs=("hh7q2", "h8q04", "h8q4", "s8q04"),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("Uganda", "people_last7days", "wage_work"),
            source_file="Uganda/_/uganda.py",
            notes="Direct 1=Yes / 2=No.",
        ),
        ColumnConstruction(
            country="Uganda",
            table="people_last7days",
            waves=ug_early_age,
            column="working_age",
            mechanism="age_threshold",
            raw_inputs=("h2q9", "h2q8", "h2q9c"),
            kleene_semantics="na_preserving_comparison",
            min_age=5,
            registered_key=_registered_key_for("Uganda", "people_last7days", "working_age"),
            source_file="Uganda/_/uganda.py",
            notes="GSEC2 stated age >= 5 (2011-12 U14 age-99 without birth year -> NA).",
        ),
        ColumnConstruction(
            country="Uganda",
            table="people_last7days",
            waves=ug_late_age,
            column="working_age",
            mechanism="age_threshold",
            raw_inputs=("h2q8",),
            kleene_semantics="na_preserving_comparison",
            min_age=10,
            registered_key=_registered_key_for("Uganda", "people_last7days", "working_age"),
            source_file="Uganda/_/uganda.py",
            notes="GSEC2 stated age >= 10 (matches Section 8 form header; 2018-19 omits <16, GH #2278).",
        ),
    ])

    # ---- labor boolean/status disjunctions across all 9 declaring countries ----
    records.extend([
        ColumnConstruction(
            country="Malawi",
            table="labor",
            waves=("2004-05", "2010-11", "2013-14", "2016-17", "2019-20", "2024-25"),
            column="EmploymentStatus",
            mechanism="derived_boolean_rule",
            raw_inputs=("screen", "employer", "pay", "other"),
            kleene_semantics="derived_status_or_conflict",
            min_age=None,
            registered_key=_registered_key_for("Malawi", "labor", "EmploymentStatus"),
            source_file="Malawi/_/malawi_employee_pay.py",
            notes="4-way OR (screen==1 | employer.notna() | pay>0 | other>0); REGISTERED as Malawi::labor::wage-job.",
        ),
        ColumnConstruction(
            country="Malawi",
            table="labor",
            waves=("2004-05", "2010-11", "2013-14", "2016-17", "2019-20", "2024-25"),
            column="JobScreenConflict",
            mechanism="derived_boolean_rule",
            raw_inputs=("screen", "employee", "check"),
            kleene_semantics="derived_status_or_conflict",
            min_age=None,
            registered_key=_registered_key_for("Malawi", "labor", "JobScreenConflict"),
            source_file="Malawi/_/malawi_employee_pay.py",
            notes="Diagnostic conflict flag (screen==2 & employee) | (screen==1 & check!=1).",
        ),
        ColumnConstruction(
            country="Ethiopia",
            table="labor",
            waves=("2011-12", "2013-14", "2015-16", "2018-19", "2021-22"),
            column="EmploymentStatus",
            mechanism="derived_boolean_rule",
            raw_inputs=("gate", "employer", "pay", "other"),
            kleene_semantics="derived_status_or_conflict",
            min_age=None,
            registered_key=_registered_key_for("Ethiopia", "labor", "EmploymentStatus"),
            source_file="Ethiopia/_/ethiopia_employee_pay.py",
            notes=(
                "PARITY GAP: identical 4-way OR to Malawi::labor::wage-job "
                "(gate==1 | employer.notna() | pay>0 | other>0), UNREGISTERED."
            ),
        ),
        ColumnConstruction(
            country="Tanzania",
            table="labor",
            waves=("2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21"),
            column="JobScreen",
            mechanism="derived_boolean_rule",
            raw_inputs=("recent", "annual"),
            kleene_semantics="derived_status_or_conflict",
            min_age=None,
            registered_key=_registered_key_for("Tanzania", "labor", "JobScreen"),
            source_file="Tanzania/_/tanzania_pay.py",
            notes="Combines 7-day (recent) and 12-month (annual) wage screens.",
        ),
        ColumnConstruction(
            country="Tanzania",
            table="labor",
            waves=("2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21"),
            column="PayConflict",
            mechanism="derived_boolean_rule",
            raw_inputs=("paid", "reason", "pay"),
            kleene_semantics="derived_status_or_conflict",
            min_age=None,
            registered_key=_registered_key_for("Tanzania", "labor", "PayConflict"),
            source_file="Tanzania/_/tanzania_pay.py",
            notes="Diagnostic boolean disjunction (denied & pay.notna()) | (reason.notna() & paid==1).",
        ),
        ColumnConstruction(
            country="Nigeria",
            table="labor",
            waves=("2010Q3", "2011Q1", "2012Q3", "2013Q1", "2015Q3", "2016Q1", "2018Q3", "2019Q1", "2023Q3", "2024Q1"),
            column="EmploymentStatus",
            mechanism="derived_boolean_rule",
            raw_inputs=("s3q14/s3q48/s4aq42", "receipt", "waiting"),
            kleene_semantics="derived_status_or_conflict",
            min_age=None,
            registered_key=_registered_key_for("Nigeria", "labor", "EmploymentStatus"),
            source_file="Nigeria/_/nigeria_employee_pay.py",
            notes="W3 annual code-9 inference registered (Nigeria::labor::w3-annual-employer); other waves unregistered.",
        ),
        ColumnConstruction(
            country="Burkina_Faso",
            table="labor",
            waves=("2018-19", "2021-22"),
            column="EmploymentStatus",
            mechanism="direct_1to1",
            raw_inputs=("s04q39", "s04q57"),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("Burkina_Faso", "labor", "EmploymentStatus"),
            source_file="lsms_library/ehcvm_employee_pay.py",
            notes="Direct worker-status code map (1..6 employee categories).",
        ),
        ColumnConstruction(
            country="Mali",
            table="labor",
            waves=("2018-19", "2021-22"),
            column="EmploymentStatus",
            mechanism="direct_1to1",
            raw_inputs=("s04q39", "s04q57"),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("Mali", "labor", "EmploymentStatus"),
            source_file="lsms_library/ehcvm_employee_pay.py",
            notes="Direct worker-status code map (1..6 employee categories).",
        ),
        ColumnConstruction(
            country="Niger",
            table="labor",
            waves=("2018-19", "2021-22"),
            column="EmploymentStatus",
            mechanism="direct_1to1",
            raw_inputs=("s04q39", "s04q57"),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("Niger", "labor", "EmploymentStatus"),
            source_file="lsms_library/ehcvm_employee_pay.py",
            notes="Direct worker-status code map (1..6 employee categories).",
        ),
        ColumnConstruction(
            country="GhanaLSS",
            table="labor",
            waves=("1987-88", "1988-89"),
            column="OwnFarmOrBusiness",
            mechanism="direct_1to1",
            raw_inputs=("s5bq11", "s5eq11"),
            kleene_semantics="exact_1to1",
            min_age=None,
            registered_key=_registered_key_for("GhanaLSS", "labor", "OwnFarmOrBusiness"),
            source_file="GhanaLSS/{1987-88,1988-89}/_/labor.py",
            notes="Direct 1/2 boolean; HoursPerWeek derivation registered separately.",
        ),
        ColumnConstruction(
            country="Uganda",
            table="labor",
            waves=("2018-19", "2019-20"),
            column="HoursLastWeek",
            mechanism="derived_boolean_rule",
            raw_inputs=("s8q36a..g",),
            kleene_semantics="derived_status_or_conflict",
            min_age=None,
            registered_key=_registered_key_for("Uganda", "labor", "HoursLastWeek"),
            source_file="Uganda/_/uganda.py",
            notes="Daily-cell sum; REGISTERED as Uganda::labor::last-week-hours (no boolean disjunctions).",
        ),
    ])

    # Sibling table: EHCVM employment_screens.SectionPresent (boolean OR over s04a/b/c presence)
    for c in ("Burkina_Faso", "Mali", "Niger"):
        records.append(
            ColumnConstruction(
                country=c,
                table="employment_screens",
                waves=("2021-22",),
                column="SectionPresent",
                mechanism="derived_boolean_rule",
                raw_inputs=("s04a_row", "s04b_row", "s04c_row"),
                kleene_semantics="derived_status_or_conflict",
                min_age=None,
                registered_key=_registered_key_for(c, "employment_screens", "SectionPresent"),
                source_file="lsms_library/_ehcvm_employment_screens.py",
                notes="File-presence disjunction across split EHCVM-2 sections 4A/4B/4C.",
            )
        )

    ast_checks = _verify_ast_patterns(croot)
    return CorpusCensus(
        catalog_countries=cat,
        non_catalog_dirs=non_cat,
        people_last7days_countries=tuple(sorted(p7_countries)),
        labor_countries=tuple(sorted(labor_countries)),
        constructions=tuple(records),
        ast_checks=ast_checks,
    )


# ---------------------------------------------------------------------------
# Part B: Held-Data Empirical Sizing (Uganda 8 waves & Togo 2 waves)
# ---------------------------------------------------------------------------

_UGANDA_ACTIVITY_FILES = {
    "2005-06": "Data/GSEC7.dta",
    "2009-10": "Data/GSEC8.dta",
    "2010-11": "Data/GSEC8.dta",
    "2011-12": "Data/GSEC8.dta",
    "2013-14": "Data/GSEC8_1.dta",
    "2015-16": "Data/gsec8.dta",
    "2018-19": "Data/GSEC8.dta",
    "2019-20": "Data/HH/gsec8.dta",
}

_UGANDA_ROSTER_FILES = {
    "2005-06": "Data/GSEC2.dta",
    "2009-10": "Data/GSEC2.dta",
    "2010-11": "Data/GSEC2.dta",
    "2011-12": "Data/GSEC2.dta",
    "2013-14": "Data/GSEC2.dta",
    "2015-16": "Data/gsec2.dta",
    "2018-19": "Data/GSEC2.dta",
    "2019-20": "Data/HH/gsec2.dta",
}

_TOGO_WAVE_FILES = {
    "2018": ("Data1", "s04_me_tgo2018.dta", "s01_me_tgo2018.dta", "s00_me_tgo2018.dta", "s01q00a"),
    "2021-22": ("Data", "s04a_me_tgo2021.dta", "s01_me_tgo2021.dta", "s00_me_tgo2021.dta", "membres__id"),
}


@dataclass(frozen=True)
class WaveHeldAudit:
    """Held-data empirical decomposition for one (country, wave) of ``people_last7days``."""

    country: str
    wave: str
    n_served: int
    sob_is_disjunction: bool
    sob_breakdown: DisjunctionBreakdown | None
    sob_single_counts: tuple[int, int, int] | None  # (True, False, NA) when 1:1
    working_age_breakdown: WorkingAgeBreakdown
    # Optional alternative cutoff check (e.g. Togo EHCVM questionnaire floor >= 5 vs served >= 6)
    alt_cutoff_age_band_total: int | None = None
    alt_cutoff_age_band_answered: int | None = None
    alt_cutoff_age_band_any_yes: int | None = None
    alt_cutoff_wa_false_answered: int | None = None
    s04_not_in_roster: int = 0


def audit_uganda_people_last7days_held(
    waves: Sequence[str] | None = None,
) -> list[WaveHeldAudit]:
    """Run the held-data SOB_work + working_age decomposition on Uganda (8 waves)."""
    import lsms_library as ll
    from lsms_library.countries.Uganda._ import uganda as ug

    croot = Path(countries_root())
    target_waves = list(ug.PEOPLE_LAST7DAYS_SOURCES) if waves is None else list(waves)
    served_df = ll.Country("Uganda").people_last7days(waves=target_waves)

    results: list[WaveHeldAudit] = []
    for w in target_waves:
        src = ug.PEOPLE_LAST7DAYS_SOURCES[w]
        act = get_dataframe(str(croot / "Uganda" / w / _UGANDA_ACTIVITY_FILES[w]),
                            convert_categoricals=False)
        ros = get_dataframe(str(croot / "Uganda" / w / _UGANDA_ROSTER_FILES[w]),
                            convert_categoricals=False)

        sob_cols = src["sob"]
        if len(sob_cols) == 1:
            q = ug._yes_no(act[sob_cols[0]], f"{w} {sob_cols[0]}")
            sob_bd = None
            sob_single = (
                int(q.eq(True).fillna(False).sum()),
                int(q.eq(False).fillna(False).sum()),
                int(q.isna().sum()),
            )
            is_disj = False
        else:
            qa = ug._yes_no(act[sob_cols[0]], f"{w} {sob_cols[0]}")
            qb = ug._yes_no(act[sob_cols[1]], f"{w} {sob_cols[1]}")
            sob_bd = decompose_binary_disjunction(qa, qb)
            sob_single = None
            is_disj = True

        built = ug.people_last7days_for_wave(w, act, ros)
        any_ans = built[["wage_work", "SOB_work", "farm_work"]].notna().any(axis=1)
        ages = ug._stated_ages(w, ros)
        in_act = pd.Series(ages.index.isin(built.index.droplevel("t")), index=ages.index)
        wa_bd = decompose_working_age(
            built["working_age"],
            any_ans,
            cutoff=int(src["floor"]),
            roster_ages=ages,
            in_activity=in_act,
        )
        n_served = int((served_df.index.get_level_values("t") == w).sum())
        results.append(
            WaveHeldAudit(
                country="Uganda",
                wave=w,
                n_served=n_served,
                sob_is_disjunction=is_disj,
                sob_breakdown=sob_bd,
                sob_single_counts=sob_single,
                working_age_breakdown=wa_bd,
            )
        )
    return results


def audit_togo_people_last7days_held(
    waves: Sequence[str] | None = None,
) -> list[WaveHeldAudit]:
    """Run the held-data flags + working_age decomposition on Togo (2018, 2021-22)."""
    import lsms_library as ll

    croot = Path(countries_root())
    target_waves = list(_TOGO_WAVE_FILES) if waves is None else list(waves)
    served_df = ll.Country("Togo").people_last7days(waves=target_waves)

    def _yn(series: pd.Series) -> pd.Series:
        code = pd.to_numeric(series, errors="coerce")
        return code.map({1: True, 2: False}).astype("boolean")

    results: list[WaveHeldAudit] = []
    for w in target_waves:
        ddir, s04f, s01f, s00f, pid_col = _TOGO_WAVE_FILES[w]
        s04 = get_dataframe(str(croot / "Togo" / w / ddir / s04f),
                            convert_categoricals=False)
        s01 = get_dataframe(str(croot / "Togo" / w / ddir / s01f))
        s00 = get_dataframe(str(croot / "Togo" / w / ddir / s00f),
                            convert_categoricals=False)

        mp = get_formatting_functions(
            croot / "Togo" / w / "_" / "mapping.py", f"_audit_togo_{w.replace('-', '_')}"
        )
        age_fn, roster_age = mp["Age"], mp["roster_age"]
        hh_cols = ["grappe", "menage"]
        s01 = s01.merge(
            s00[hh_cols + ["s00q23a"]], on=hh_cols, how="left", validate="many_to_one"
        )
        s01["age"] = [
            roster_age(*age_fn(pd.Series(person)), visited)
            for *person, visited in zip(
                s01["s01q04a"], s01["s01q03a"], s01["s01q03b"],
                s01["s01q03c"], s01["s00q23a"],
            )
        ]

        key = ["grappe", "menage", pid_col]
        merged = s04[key + ["s04q06", "s04q07", "s04q08"]].merge(
            s01[key + ["age"]], on=key, how="left"
        )
        age = pd.to_numeric(merged["age"], errors="coerce")
        wa6 = (age >= 6).astype("boolean").where(age.notna(), pd.NA)
        wa5 = (age >= 5).astype("boolean").where(age.notna(), pd.NA)

        fw, sw, ww = _yn(merged["s04q06"]), _yn(merged["s04q07"]), _yn(merged["s04q08"])
        any_ans = fw.notna() | sw.notna() | ww.notna()
        any_yes = (
            fw.eq(True).fillna(False)
            | sw.eq(True).fillna(False)
            | ww.eq(True).fillna(False)
        )

        s04_keys = pd.MultiIndex.from_frame(s04[key])
        s01_keys = pd.MultiIndex.from_frame(s01[key])
        r_ages = pd.Series(pd.to_numeric(s01["age"], errors="coerce").to_numpy(), index=s01_keys)
        in_s04 = pd.Series(s01_keys.isin(s04_keys), index=s01_keys)
        wa_bd = decompose_working_age(
            wa6, any_ans, cutoff=6, roster_ages=r_ages, in_activity=in_s04
        )

        age_5_only = ((age >= 5) & (age < 6)).fillna(False)
        n_served = int((served_df.index.get_level_values("t") == w).sum())
        results.append(
            WaveHeldAudit(
                country="Togo",
                wave=w,
                n_served=n_served,
                sob_is_disjunction=False,
                sob_breakdown=None,
                sob_single_counts=(
                    int(sw.eq(True).fillna(False).sum()),
                    int(sw.eq(False).fillna(False).sum()),
                    int(sw.isna().sum()),
                ),
                working_age_breakdown=wa_bd,
                alt_cutoff_age_band_total=int(age_5_only.sum()),
                alt_cutoff_age_band_answered=int((age_5_only & any_ans).sum()),
                alt_cutoff_age_band_any_yes=int((age_5_only & any_yes).sum()),
                alt_cutoff_wa_false_answered=int(
                    (wa5.eq(False).fillna(False) & any_ans).sum()
                ),
                s04_not_in_roster=int((~s04_keys.isin(s01_keys)).sum()),
            )
        )
    return results


# ---------------------------------------------------------------------------
# Part C: Policy Option Cost & Blast-Radius Comparison
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class PolicyOptionMetrics:
    """Rows stamped (measured) and re-warm cost (projected) for one policy option.

    ``projected_tables_rewarmed`` counts the tables those countries declare today and
    assumes the registration function goes into the country module, which is in every
    table's hash.  ``None`` means not measured.
    """

    option_id: str
    label: str
    projected_countries_rewarmed: int
    projected_tables_rewarmed: int
    uganda_stamped_rows_all_eval: int
    uganda_stamped_share_all_eval: float
    uganda_stamped_rows_true_only: int | None
    uganda_stamped_share_true_only: float | None
    togo_stamped_rows_all_eval: int
    togo_stamped_share_all_eval: float

    projected_inputs_readers: int
    summary: str


def compare_policy_options(
    census: CorpusCensus,
    uganda_audits: Iterable[WaveHeldAudit],
    togo_audits: Iterable[WaveHeldAudit],
) -> tuple[PolicyOptionMetrics, PolicyOptionMetrics, PolicyOptionMetrics]:
    """Compare Option 1A (full registration), Option 1B (disjunctions only), and Option 2."""
    import lsms_library as ll

    ug_list = list(uganda_audits)
    tg_list = list(togo_audits)

    ug_served = sum(a.n_served for a in ug_list)
    tg_served = sum(a.n_served for a in tg_list)

    # Uganda non-NA working_age rows (served rows have wa_na_all_blank removed)
    ug_wa_non_na = sum(
        a.working_age_breakdown.wa_true_total + a.working_age_breakdown.wa_false_total
        for a in ug_list
    )
    ug_disj_eval = sum(
        a.sob_breakdown.n_rows - a.sob_breakdown.kleene_na
        for a in ug_list if a.sob_breakdown is not None
    )
    ug_disj_true = sum(
        a.sob_breakdown.total_true for a in ug_list if a.sob_breakdown is not None
    )
    tg_wa_non_na = sum(
        a.working_age_breakdown.wa_true_total + a.working_age_breakdown.wa_false_total
        for a in tg_list
    )

    age_countries = {c.country for c in census.age_threshold_constructions}
    disj_countries = {
        c.country for c in census.constructions
        if c.table == "people_last7days"
        and c.mechanism in ("disjunction_kleene", "disjunction_lossy_fillna")
    }
    union_countries = age_countries | disj_countries

    def _table_count(countries: set[str]) -> int:
        return sum(len(ll.Country(c, preload_panel_ids=False).data_scheme) for c in countries)

    opt_1a = PolicyOptionMetrics(
        option_id="option_1a_full_registration",
        label="Option 1A: Register both boolean disjunctions AND age-threshold working_age",
        projected_countries_rewarmed=len(union_countries),
        projected_tables_rewarmed=_table_count(union_countries),
        # working_age alone; a row with no age but a SOB_work answer would add to it.
        uganda_stamped_rows_all_eval=ug_wa_non_na,
        uganda_stamped_share_all_eval=(ug_wa_non_na / ug_served) if ug_served else 0.0,
        # Needs the union of the two True masks, which the wave audits do not keep.
        uganda_stamped_rows_true_only=None,
        uganda_stamped_share_true_only=None,
        togo_stamped_rows_all_eval=tg_wa_non_na,
        togo_stamped_share_all_eval=(tg_wa_non_na / tg_served) if tg_served else 0.0,
        projected_inputs_readers=len(union_countries),
        summary=(
            "Stamps nearly every people_last7days row in Uganda and Togo, the two "
            "countries measured; one re-warm and one inputs reader per country assumed."
        ),
    )

    opt_1b = PolicyOptionMetrics(
        option_id="option_1b_disjunctions_only",
        label="Option 1B: Register multi-question boolean disjunctions only (exempt working_age)",
        projected_countries_rewarmed=len(disj_countries),
        projected_tables_rewarmed=_table_count(disj_countries),
        uganda_stamped_rows_all_eval=ug_disj_eval,
        uganda_stamped_share_all_eval=(ug_disj_eval / ug_served) if ug_served else 0.0,
        uganda_stamped_rows_true_only=ug_disj_true,
        uganda_stamped_share_true_only=(ug_disj_true / ug_served) if ug_served else 0.0,
        togo_stamped_rows_all_eval=0,
        togo_stamped_share_all_eval=0.0,
        projected_inputs_readers=len(disj_countries),
        summary=(
            "Limits scope to the countries with multi-question disjunctions, and still "
            "stamps most Uganda rows, or about a tenth if only True is stamped."
        ),
    )

    opt_2 = PolicyOptionMetrics(
        option_id="option_2_doctrinal_exemption_plus_kleene",
        label="Option 2: Doctrinal exemption for Kleene sub-question OR & age cutoffs + strict Kleene invariant",
        projected_countries_rewarmed=0,
        projected_tables_rewarmed=0,
        uganda_stamped_rows_all_eval=0,
        uganda_stamped_share_all_eval=0.0,
        uganda_stamped_rows_true_only=0,
        uganda_stamped_share_true_only=0.0,
        togo_stamped_rows_all_eval=0,
        togo_stamped_share_all_eval=0.0,

        projected_inputs_readers=0,
        summary=(
            "Exempts strict 3-valued Kleene OR of symmetric sub-questions and documented "
            "age-threshold flags. Stamps nothing. Its second half (NA instead of False "
            "where one part is missing) would change served values in Malawi, Niger, "
            "Ethiopia, Tanzania and Nigeria, so it needs a ruling and is not free."
        ),
    )

    return (opt_1a, opt_1b, opt_2)
