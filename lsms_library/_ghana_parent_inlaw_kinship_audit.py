"""Opt-in read-only pre-ruling diagnostic for GH #1100 (Ghana parent-or-parent-in-law kinship).

Audits the ``2,962`` household-roster rows across six Ghana waves (``GhanaLSS``
GLSS5--7: ``2005-06`` = ``466``, ``2012-13`` = ``897``, ``2016-17`` =
``1,094``, subtotal ``2,457``; ``GhanaSPS`` Waves 1--3: ``2009-10`` = ``208``,
``2013-14`` = ``132``, ``2017-18`` = ``165``, subtotal ``505``) whose survey
instruments conflate blood parent and parent-in-law into a single response
code (code ``5``: ``Parent/Parent-in-law``).

In the current country-level ``_/categorical_mapping.org`` ``#+name:
relationship`` tables (established under GH #797), those five wave spellings
are relabelled to ``Preferred Label = 'Parent'`` BEFORE ``_expand_kinship``
runs, so ``categorical_mapping/kinship.yml`` serves Kroeber tuple
``[1, 0, 'consanguineal']`` rather than the GH #698 affinity-only conflation
tuple ``[1, 0, null]``.

This module provides strictly read-only, non-mutating diagnostics:

* 10-wave native raw-code vs pre-finalize vs simulated kinship inventory across
  all seven ``GhanaLSS`` waves (comparing GLSS1--4 separate blood-parent /
  parent-in-law treatment against GLSS5--7 conflated code ``5``) and all three
  ``GhanaSPS`` waves.
* An exploratory count of whether a code-``5`` person's roster number appears in
  the head's or the spouse's father/mother person-number fields (``s1q15``/
  ``s1q19`` in GLSS5--7, ``s1q17``/``s1q21`` in GLSS3, ``s1q14``/``s1q18`` in
  GLSS4, ``s1d_17ii``/``s1d_20ii`` in GSPS Wave 1, ``fatherid``/``motherid`` in
  GSPS Waves 2--3).  These are matches between numbers, not established
  relationships: the fields' wording, skip rules and special codes, duplicate
  person numbers and households with no head or several spouses were not
  checked.  A missing match says nothing about blood relationship, and no label
  should be assigned from one.  The finding that code ``5`` pools the two
  relationships rests on the instruments' own wording, not on these counts.
* Full GH #797 ``Preferred`` vs ``Comparable`` relabel-then-expand simulations
  for Baseline vs Option A (``Preferred='Parent/parent-in-law'``,
  ``Comparable='Parent'``) vs Option B1 (``Comparable='Parent/parent-in-law'``
  on conflated and in-law rows only) vs Option B2 (unified
  ``Comparable='Parent/parent-in-law'`` across all parent/in-law rows).  Only
  parent-family labels are tabulated.  Which option to adopt is undecided.

Never imported by ``lsms_library/__init__.py``, ``country.py``,
``_build_registry.py``, or any country config/script, so it enters no build
fingerprint.
"""
from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace
from typing import Mapping, Sequence
import warnings

import pandas as pd

import lsms_library as ll
from lsms_library import country as country_mod
from lsms_library import local_tools
from lsms_library.paths import countries_root

PROPOSED_PREFERRED_LABEL: str = "Parent/parent-in-law"
PROPOSED_KINSHIP_KEY: str = "Parent/Parent-In-Law"
PROPOSED_KINSHIP_TUPLE: tuple[int, int, None] = (1, 0, None)

GHANALSS_WAVES: tuple[str, ...] = (
    "1987-88",
    "1988-89",
    "1991-92",
    "1998-99",
    "2005-06",
    "2012-13",
    "2016-17",
)
GHANASPS_WAVES: tuple[str, ...] = ("2009-10", "2013-14", "2017-18")

CONFLATED_ORIGINAL_LABELS: dict[str, frozenset[str]] = {
    "GhanaLSS": frozenset({"Parent/Parentlaw", "Parent/Parent-In-Law"}),
    "GhanaSPS": frozenset(
        {"Parent/Parent-in-Law", "Parent or parent-in-law", "Parent/Parent-in-law"}
    ),
}

# All Original Labels in each country's relationship table that belong to the
# parent / parent-in-law family (excluding GLSS1/2's identity "Parent" row,
# which is added explicitly under Option B2).
PARENT_FAMILY_ORIGINAL_LABELS: dict[str, frozenset[str]] = {
    "GhanaLSS": frozenset(
        {
            "Father/mother",
            "Parent/Parentlaw",
            "Parent/Parent-In-Law",
            "Father/mother in-law",
        }
    ),
    "GhanaSPS": CONFLATED_ORIGINAL_LABELS["GhanaSPS"],
}

PARENT_FAMILY_SERVED_LABELS: frozenset[str] = frozenset(
    {"Parent", "Parent-in-law", PROPOSED_PREFERRED_LABEL}
)

_NA_SENTINELS: frozenset[str] = frozenset(
    {"", "<NA>", "nan", "Nan", "NaN", "NAN", "None", "NaT"}
)


@dataclass(frozen=True)
class RawWaveSpec:
    """Columns to read, and what each code means, for one wave.

    ``conflated_parent_code``, ``blood_parent_code`` and ``inlaw_parent_code``
    are transcribed here, not derived from the data.  For GLSS5--7 and GhanaSPS
    the source file's own value label is reported beside the code; GLSS1--4 carry
    none, and their labels come from the repository's Org tables.
    """

    country: str
    wave: str
    rel_file: str
    hh_cols: tuple[str, ...]
    pid_col: str
    rel_col: str
    has_stata_labels: bool
    scheme_code_count: int
    conflated_parent_code: int | None
    blood_parent_code: int | None
    inlaw_parent_code: int | None
    head_code: int = 1
    spouse_code: int = 2
    fid_col: str | None = None
    mid_col: str | None = None
    marital_col: str | None = None
    bg_file: str | None = None
    questionnaire_parent_wording: str = ""


TEN_WAVE_RAW_SPECS: tuple[RawWaveSpec, ...] = (
    RawWaveSpec(
        country="GhanaLSS",
        wave="1987-88",
        rel_file="Y01A.DAT",
        hh_cols=("HID",),
        pid_col="PID",
        rel_col="REL",
        has_stata_labels=False,
        scheme_code_count=14,
        conflated_parent_code=None,
        blood_parent_code=5,
        inlaw_parent_code=10,
        questionnaire_parent_wording="5=Parent; 10=Father/mother in-law (GLSS1 14-code list)",
    ),
    RawWaveSpec(
        country="GhanaLSS",
        wave="1988-89",
        rel_file="Y01A.DAT",
        hh_cols=("HID",),
        pid_col="PID",
        rel_col="REL",
        has_stata_labels=False,
        scheme_code_count=14,
        conflated_parent_code=None,
        blood_parent_code=5,
        inlaw_parent_code=10,
        questionnaire_parent_wording="5=Parent; 10=Father/mother in-law (GLSS1 14-code list)",
    ),
    RawWaveSpec(
        country="GhanaLSS",
        wave="1991-92",
        rel_file="S1.DTA",
        hh_cols=("clust", "nh"),
        pid_col="pid",
        rel_col="rel",
        has_stata_labels=False,
        scheme_code_count=9,
        conflated_parent_code=None,
        blood_parent_code=5,
        inlaw_parent_code=None,
        fid_col="s1q17",
        mid_col="s1q21",
        marital_col="mar",
        questionnaire_parent_wording=(
            "5=Father/mother; parents-in-law sit in 6=Relative of head or head's spouse"
        ),
    ),
    RawWaveSpec(
        country="GhanaLSS",
        wave="1998-99",
        rel_file="SEC1.DTA",
        hh_cols=("clust", "nh"),
        pid_col="pid",
        rel_col="rel",
        has_stata_labels=False,
        scheme_code_count=9,
        conflated_parent_code=None,
        blood_parent_code=5,
        inlaw_parent_code=None,
        fid_col="s1q14",
        mid_col="s1q18",
        marital_col="mar",
        questionnaire_parent_wording=(
            "5=Father/mother; parents-in-law sit in 6=Relative of head or head's spouse"
        ),
    ),
    RawWaveSpec(
        country="GhanaLSS",
        wave="2005-06",
        rel_file="parta/sec1.dta",
        hh_cols=("hhid",),
        pid_col="pid",
        rel_col="s1q3",
        has_stata_labels=True,
        scheme_code_count=10,
        conflated_parent_code=5,
        blood_parent_code=None,
        inlaw_parent_code=None,
        fid_col="s1q15",
        mid_col="s1q19",
        marital_col="s1q6",
        questionnaire_parent_wording="05=Parent/Parent-in-law (G5QPartA.pdf p.8 / printed p.1.2)",
    ),
    RawWaveSpec(
        country="GhanaLSS",
        wave="2012-13",
        rel_file="PARTA/SEC1.dta",
        hh_cols=("HID",),
        pid_col="PID",
        rel_col="s1q3",
        has_stata_labels=True,
        scheme_code_count=11,
        conflated_parent_code=5,
        blood_parent_code=None,
        inlaw_parent_code=None,
        fid_col="s1q15",
        mid_col="s1q19",
        marital_col="s1q6",
        questionnaire_parent_wording=(
            "05=Parent/Parent-in-law (GLSS6 Part A Questionnaire.pdf p.7 / printed p.1.1)"
        ),
    ),
    RawWaveSpec(
        country="GhanaLSS",
        wave="2016-17",
        rel_file="g7sec1.dta",
        hh_cols=("clust", "nh"),
        pid_col="pid",
        rel_col="s1q3",
        has_stata_labels=True,
        scheme_code_count=11,
        conflated_parent_code=5,
        blood_parent_code=None,
        inlaw_parent_code=None,
        fid_col="s1q15",
        mid_col="s1q19",
        marital_col="s1q6",
        questionnaire_parent_wording=(
            "05=Parent/Parent-in-law (GLSS7_MODULE A_30_9_16_for print.docx Sec 1 Q3)"
        ),
    ),
    RawWaveSpec(
        country="GhanaSPS",
        wave="2009-10",
        rel_file="S1D.dta",
        hh_cols=("hhno",),
        pid_col="hhmid",
        rel_col="s1d_2",
        has_stata_labels=True,
        scheme_code_count=10,
        conflated_parent_code=5,
        blood_parent_code=None,
        inlaw_parent_code=None,
        fid_col="s1d_17ii",
        mid_col="s1d_20ii",
        marital_col="s1d_6",
        questionnaire_parent_wording="5=Parent/Parent-in-Law (S1D.dta value label)",
    ),
    RawWaveSpec(
        country="GhanaSPS",
        wave="2013-14",
        rel_file="01b2_roster.dta",
        hh_cols=("FPrimary",),
        pid_col="hhmid",
        rel_col="relationship",
        has_stata_labels=True,
        scheme_code_count=10,
        conflated_parent_code=5,
        blood_parent_code=None,
        inlaw_parent_code=None,
        fid_col="fatherid",
        mid_col="motherid",
        marital_col="maritalstatus",
        bg_file="01d_background.dta",
        questionnaire_parent_wording="5=Parent or parent-in-law (01b2_roster.dta value label)",
    ),
    RawWaveSpec(
        country="GhanaSPS",
        wave="2017-18",
        rel_file="01b2_roster.dta",
        hh_cols=("FPrimary",),
        pid_col="hhmid",
        rel_col="relationship",
        has_stata_labels=True,
        scheme_code_count=10,
        conflated_parent_code=5,
        blood_parent_code=None,
        inlaw_parent_code=None,
        fid_col="fatherid",
        mid_col="motherid",
        marital_col="maritalstatus",
        bg_file="01d_background.dta",
        questionnaire_parent_wording="5=Parent/Parent-in-law (01b2_roster.dta value label)",
    ),
)


def expand_kinship_with_overrides(
    df: pd.DataFrame,
    *,
    kinship_overrides: Mapping[str, tuple[int | None, int | None, str | None]] | None = None,
    roster_country: str | None = None,
) -> pd.DataFrame:
    """Run Kroeber kinship expansion with optional read-only ``kinship.yml`` overrides.

    When ``kinship_overrides`` is ``None`` or empty, delegates verbatim to
    :func:`lsms_library.country._expand_kinship`.  When overrides are supplied,
    merges them on top of a shallow copy of :func:`_load_kinship_map` (never
    mutating the cached global dictionary) and applies the exact same
    ``.strip().title()``-first lookup, NA-sentinel handling, nullable dtypes
    (``Int64``, ``Int64``, ``string``), and unknown-label warning semantics as
    ``_expand_kinship``.
    """
    if not kinship_overrides:
        return country_mod._expand_kinship(df, roster_country=roster_country)
    if "Relationship" not in df.columns:
        return df.copy()

    kinship = dict(country_mod._load_kinship_map())
    for k, v in kinship_overrides.items():
        kinship[str(k)] = tuple(v)

    rel_str = df["Relationship"].astype("string")
    stripped = rel_str.str.strip()
    titled = stripped.str.title()

    mapped = titled.map(kinship).fillna(stripped.map(kinship))

    scope = {
        "Malawi": ("2004-05", "Other"),
        "Uganda": ("2005-06", "other"),
    }.get(roster_country)
    if scope is not None and "t" in df.index.names:
        wave, label = scope
        match = (df.index.get_level_values("t") == wave) & rel_str.eq(label).fillna(False)
        mapped.loc[match] = rel_str.loc[match].map({label: (None, None, None)}).to_numpy()

    def _component(series: pd.Series, idx: int) -> pd.Series:
        return series.map(lambda x: x[idx] if isinstance(x, (list, tuple)) else pd.NA)

    out = df.copy()
    out["Generation"] = pd.array(_component(mapped, 0), dtype=pd.Int64Dtype())
    out["Distance"] = pd.array(_component(mapped, 1), dtype=pd.Int64Dtype())
    out["Affinity"] = pd.array(_component(mapped, 2), dtype=pd.StringDtype())

    is_sentinel = stripped.isin(_NA_SENTINELS) & mapped.isna()
    rel_out = rel_str.where(~is_sentinel, pd.NA)
    out["Relationship"] = pd.array(rel_out, dtype=pd.StringDtype())

    unknown_mask = mapped.isna() & ~is_sentinel & rel_str.notna()
    unknown = set(stripped[unknown_mask].dropna().unique().tolist())
    if unknown:
        warnings.warn(
            f"Unknown relationship labels (add to kinship.yml): {sorted(unknown)}",
            stacklevel=2,
        )
    return out


def build_ruling_relationship_table(
    base_table: pd.DataFrame,
    *,
    option: str = "baseline",
    country: str = "GhanaLSS",
) -> pd.DataFrame:
    """Return a non-mutated copy of a country ``relationship`` mapping table under a ruling option.

    Supported ``option`` values:

    * ``'baseline'``: unchanged current table.
    * ``'option_a'``: conflated ``Original Label`` rows map to
      ``Preferred Label = 'Parent/parent-in-law'``, while ``Comparable Label``
      stays ``'Parent'`` everywhere (one Comparable parent label in every wave,
      at the cost of ``Comparable`` still serving ``Affinity = 'consanguineal'`` on pooled
      parent/parent-in-law rows).
    * ``'option_b1'``: conflated rows map to
      ``Preferred Label = 'Parent/parent-in-law'`` and conflated +
      ``Father/mother in-law`` rows map to
      ``Comparable Label = 'Parent/parent-in-law'``, leaving GLSS1--4 blood
      ``Parent`` / ``Father/mother`` as ``Comparable = 'Parent'`` (exposes the
      Comparable vocabulary split between GLSS1--4 and GLSS5--7/GSPS).
    * ``'option_b2'``: conflated rows map to
      ``Preferred Label = 'Parent/parent-in-law'``, and ALL parent /
      parent-in-law rows across all 10 waves (including GLSS1/2 ``Parent`` via
      an explicit ``Parent | Parent | Parent/parent-in-law`` row and GLSS3/4
      ``Father/mother``) map to ``Comparable Label = 'Parent/parent-in-law'``
      (one Comparable parent label, with ``Affinity = <NA>`` on every pooled
      row, GLSS1--4's known blood parents included).

    The difference in membership stays under every option: GLSS3/4 put
    parents-in-law in ``Relative of head or head's spouse``.
    """
    valid_options = ("baseline", "option_a", "option_b1", "option_b2")
    if option not in valid_options:
        raise ValueError(f"option must be one of {valid_options}, got {option!r}")
    if country not in CONFLATED_ORIGINAL_LABELS:
        raise ValueError(f"country must be 'GhanaLSS' or 'GhanaSPS', got {country!r}")

    key_col = country_mod._categorical_key_column(base_table)
    if key_col is None:
        raise ValueError("relationship table has no resolvable key column")
    required_cols = {key_col, "Preferred Label", "Comparable Label"}
    missing = required_cols - set(base_table.columns)
    if missing:
        raise ValueError(f"relationship table missing columns: {sorted(missing)}")

    tbl = base_table.copy(deep=True)
    if option == "baseline":
        return tbl

    conflated_keys = CONFLATED_ORIGINAL_LABELS[country]
    is_conflated = tbl[key_col].astype("string").str.strip().isin(conflated_keys)
    tbl.loc[is_conflated, "Preferred Label"] = PROPOSED_PREFERRED_LABEL

    if option == "option_a":
        return tbl

    if option == "option_b1":
        b1_keys = set(conflated_keys)
        if country == "GhanaLSS":
            b1_keys.add("Father/mother in-law")
        is_b1 = tbl[key_col].astype("string").str.strip().isin(b1_keys)
        tbl.loc[is_b1, "Comparable Label"] = PROPOSED_PREFERRED_LABEL
        return tbl

    # option_b2: unify every parent / parent-in-law label onto Comparable = 'Parent/parent-in-law'
    family_keys = PARENT_FAMILY_ORIGINAL_LABELS[country]
    is_family = tbl[key_col].astype("string").str.strip().isin(family_keys)
    tbl.loc[is_family, "Comparable Label"] = PROPOSED_PREFERRED_LABEL
    if country == "GhanaLSS":
        existing_keys = set(tbl[key_col].astype("string").str.strip().dropna().tolist())
        if "Parent" not in existing_keys:
            extra = pd.DataFrame(
                [
                    {
                        key_col: "Parent",
                        "Preferred Label": "Parent",
                        "Comparable Label": PROPOSED_PREFERRED_LABEL,
                    }
                ]
            )
            tbl = pd.concat([tbl, extra], ignore_index=True)
        else:
            is_parent = tbl[key_col].astype("string").str.strip().eq("Parent")
            tbl.loc[is_parent, "Comparable Label"] = PROPOSED_PREFERRED_LABEL
    return tbl


def simulate_relabel_and_expand(
    pre_finalize_df: pd.DataFrame,
    relationship_table: pd.DataFrame,
    *,
    variant: str = "Preferred",
    kinship_overrides: Mapping[str, tuple[int | None, int | None, str | None]] | None = None,
    roster_country: str | None = None,
) -> pd.DataFrame:
    """Simulate GH #797 relabel-before-kinship expansion without mutating inputs.

    Reuses :meth:`lsms_library.country.Country._apply_categorical_mappings` on
    a minimal stand-in bound to ``relationship_table``, followed by
    :func:`expand_kinship_with_overrides`.
    """
    if variant not in ("Preferred", "Comparable"):
        raise ValueError(f"variant must be 'Preferred' or 'Comparable', got {variant!r}")
    if "Relationship" not in pre_finalize_df.columns:
        raise ValueError("pre_finalize_df must contain a 'Relationship' column")

    fake = SimpleNamespace(
        name=roster_country or "FixtureGhana",
        categorical_mapping={"relationship": relationship_table.copy(deep=True)},
    )
    fake._apply_categorical_mappings = (
        country_mod.Country._apply_categorical_mappings.__get__(fake)
    )
    labels_arg = None if variant == "Preferred" else {"Relationship": variant}
    relabelled = fake._apply_categorical_mappings(
        pre_finalize_df.copy(deep=True), labels=labels_arg
    )
    return expand_kinship_with_overrides(
        relabelled,
        kinship_overrides=kinship_overrides,
        roster_country=roster_country,
    )


def summarize_kinship_simulation(
    pre_finalize_df: pd.DataFrame,
    relationship_table: pd.DataFrame,
    *,
    country: str = "GhanaLSS",
    options: Sequence[str] = ("baseline", "option_a", "option_b1", "option_b2"),
    variants: Sequence[str] = ("Preferred", "Comparable"),
    parent_family_only: bool = True,
) -> pd.DataFrame:
    """Tabulate ``(option, variant, t, Relationship, Generation, Distance, Affinity, n)``."""
    records: list[pd.DataFrame] = []
    has_t = "t" in pre_finalize_df.index.names or "t" in pre_finalize_df.columns
    if not has_t:
        raise ValueError("pre_finalize_df must carry 't' in its index or columns")

    for opt in options:
        tbl = build_ruling_relationship_table(relationship_table, option=opt, country=country)
        overrides = (
            None
            if opt == "baseline"
            else {PROPOSED_KINSHIP_KEY: PROPOSED_KINSHIP_TUPLE}
        )
        for var in variants:
            sim = simulate_relabel_and_expand(
                pre_finalize_df,
                tbl,
                variant=var,
                kinship_overrides=overrides,
                roster_country=country,
            )
            t_vals = (
                sim.index.get_level_values("t").astype("string")
                if "t" in sim.index.names
                else sim["t"].astype("string")
            )
            work = pd.DataFrame(
                {
                    "country": country,
                    "option": opt,
                    "variant": var,
                    "t": t_vals.to_numpy(),
                    "Relationship": sim["Relationship"].astype("string").to_numpy(),
                    "Generation": sim["Generation"].to_numpy(),
                    "Distance": sim["Distance"].to_numpy(),
                    "Affinity": sim["Affinity"].astype("string").to_numpy(),
                }
            )
            if parent_family_only:
                mask = work["Relationship"].isin(PARENT_FAMILY_SERVED_LABELS)
                work = work.loc[mask]
            grouped = (
                work.groupby(
                    [
                        "country",
                        "option",
                        "variant",
                        "t",
                        "Relationship",
                        "Generation",
                        "Distance",
                        "Affinity",
                    ],
                    dropna=False,
                )
                .size()
                .reset_index(name="n")
            )
            records.append(grouped)

    if not records:
        return pd.DataFrame(
            columns=[
                "country",
                "option",
                "variant",
                "t",
                "Relationship",
                "Generation",
                "Distance",
                "Affinity",
                "n",
            ]
        )
    out = pd.concat(records, ignore_index=True)
    return out.sort_values(
        ["country", "option", "variant", "t", "Relationship"],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)


def summarize_option_comparison(simulation_table: pd.DataFrame) -> pd.DataFrame:
    """Aggregate parent-family kinship counts per ``(option, variant)`` across all waves."""
    required = {"option", "variant", "Relationship", "Affinity", "n"}
    missing = required - set(simulation_table.columns)
    if missing:
        raise ValueError(f"simulation_table missing required columns: {sorted(missing)}")

    rows: list[dict[str, object]] = []
    for (opt, var), grp in simulation_table.groupby(["option", "variant"], sort=False):
        rel = grp["Relationship"].astype("string")
        aff = grp["Affinity"].astype("string")
        n = grp["n"].astype(int)
        rows.append(
            {
                "option": str(opt),
                "variant": str(var),
                "total_parent_family_rows": int(n.sum()),
                "n_parent_consanguineal": int(n[rel.eq("Parent") & aff.eq("consanguineal")].sum()),
                "n_parent_inlaw_affinal": int(
                    n[rel.eq("Parent-in-law") & aff.eq("affinal")].sum()
                ),
                "n_parent_or_inlaw_null_affinity": int(
                    n[rel.eq(PROPOSED_PREFERRED_LABEL) & aff.isna()].sum()
                ),
                "distinct_parent_labels": sorted(rel.dropna().unique().tolist()),
                "n_distinct_parent_labels": int(rel.dropna().nunique()),
            }
        )
    return pd.DataFrame(rows)


def tabulate_parent_pid_references(
    raw_df: pd.DataFrame,
    *,
    hh_cols: Sequence[str],
    pid_col: str,
    rel_col: str,
    parent_code: int,
    spouse_code: int = 2,
    head_code: int = 1,
    fid_col: str,
    mid_col: str,
    marital_col: str | None = None,
    raw_cat_df: pd.DataFrame | None = None,
) -> dict[str, object]:
    """Count ``parent_code`` rows whose person number the head or spouse names as a parent.

    Exploratory.  "Head" is every row coded ``head_code`` in the household and
    "spouse" every row coded ``spouse_code``, pooled; duplicate person numbers,
    absent or repeated heads and the parent fields' special codes are not
    screened.  A person number that is not a whole number matches nothing.  Does
    not mutate ``raw_df`` or ``raw_cat_df``.
    """
    required = set(hh_cols) | {pid_col, rel_col, fid_col, mid_col}
    missing = required - set(raw_df.columns)
    if missing:
        raise ValueError(f"raw_df missing required columns: {sorted(missing)}")

    work = pd.DataFrame(index=raw_df.index)
    if len(hh_cols) == 1:
        work["_hh"] = raw_df[hh_cols[0]].astype("string")
    else:
        hh_series = raw_df[hh_cols[0]].astype("string")
        for col in hh_cols[1:]:
            hh_series = hh_series + "_" + raw_df[col].astype("string")
        work["_hh"] = hh_series
    work["_pid"] = pd.to_numeric(raw_df[pid_col], errors="coerce")
    work["_rel"] = pd.to_numeric(raw_df[rel_col], errors="coerce")
    work["_fid"] = pd.to_numeric(raw_df[fid_col], errors="coerce")
    work["_mid"] = pd.to_numeric(raw_df[mid_col], errors="coerce")

    for col in ("_pid", "_fid", "_mid"):
        work[col] = work[col].where(work[col] % 1 == 0)

    parents = work.loc[work["_rel"] == parent_code]
    parent_hhs = set(parents["_hh"].dropna().astype(str).unique().tolist())
    rel_work = work.loc[work["_hh"].isin(parent_hhs)]

    heads = rel_work.loc[rel_work["_rel"] == head_code]
    spouses = rel_work.loc[rel_work["_rel"] == spouse_code]

    head_parent_pids: dict[str, set[int]] = {}
    for h, fid, mid in zip(heads["_hh"], heads["_fid"], heads["_mid"]):
        key = str(h)
        s = head_parent_pids.setdefault(key, set())
        if pd.notna(fid):
            s.add(int(fid))
        if pd.notna(mid):
            s.add(int(mid))

    spouse_parent_pids: dict[str, set[int]] = {}
    for h, fid, mid in zip(spouses["_hh"], spouses["_fid"], spouses["_mid"]):
        key = str(h)
        s = spouse_parent_pids.setdefault(key, set())
        if pd.notna(fid):
            s.add(int(fid))
        if pd.notna(mid):
            s.add(int(mid))

    hh_has_spouse = set(spouses["_hh"].dropna().astype(str).unique().tolist())

    head_marital: dict[str, str] = {}
    if marital_col is not None:
        src_mar = raw_cat_df if (raw_cat_df is not None and marital_col in raw_cat_df.columns) else raw_df
        if marital_col in src_mar.columns:
            head_idx = heads.index
            for h, mval in zip(heads["_hh"], src_mar.loc[head_idx, marital_col].astype("string")):
                key = str(h)
                if key not in head_marital or head_marital[key] == "<NA>":
                    head_marital[key] = str(mval) if pd.notna(mval) else "<NA>"

    counts = {
        "named_by_head_only": 0,
        "named_by_spouse_only": 0,
        "named_by_head_and_spouse": 0,
        "not_named_spouse_present": 0,
        "not_named_no_spouse": 0,
    }
    not_named_no_spouse_marital: dict[str, int] = {}
    n_with_spouse_in_hh = 0

    for _, row in parents.iterrows():
        h = str(row["_hh"])
        pid = int(row["_pid"]) if pd.notna(row["_pid"]) else None
        has_sp = h in hh_has_spouse
        if has_sp:
            n_with_spouse_in_hh += 1
        is_h = pid is not None and pid in head_parent_pids.get(h, set())
        is_s = pid is not None and pid in spouse_parent_pids.get(h, set())
        if is_h and is_s:
            counts["named_by_head_and_spouse"] += 1
        elif is_h:
            counts["named_by_head_only"] += 1
        elif is_s:
            counts["named_by_spouse_only"] += 1
        elif has_sp:
            counts["not_named_spouse_present"] += 1
        else:
            counts["not_named_no_spouse"] += 1
            mval = head_marital.get(h, "<NA>")
            not_named_no_spouse_marital[mval] = not_named_no_spouse_marital.get(mval, 0) + 1

    total = int(len(parents))
    not_one_side = (
        counts["named_by_head_and_spouse"]
        + counts["not_named_spouse_present"]
        + counts["not_named_no_spouse"]
    )
    return {
        "n_parent_code_rows": total,
        "n_with_spouse_in_hh": int(n_with_spouse_in_hh),
        "n_without_spouse_in_hh": int(total - n_with_spouse_in_hh),
        **counts,
        "n_not_named_by_exactly_one": int(not_one_side),
        "pct_named_by_head_only": (100.0 * counts["named_by_head_only"] / total) if total else 0.0,
        "pct_named_by_spouse_only": (100.0 * counts["named_by_spouse_only"] / total) if total else 0.0,
        "pct_not_named_by_exactly_one": (100.0 * not_one_side / total) if total else 0.0,
        "not_named_no_spouse_head_marital": dict(
            sorted(not_named_no_spouse_marital.items(), key=lambda kv: (-kv[1], kv[0]))
        ),
    }


def _load_org_code_labels(country: str, wave: str) -> dict[int, str]:
    """Load wave/country numeric code -> label dict for GLSS1--4 raw code audits."""
    root = countries_root() / country
    if wave in ("1987-88", "1988-89"):
        tbl = local_tools.df_from_orgfile(
            str(root / "_" / "categorical_mapping.org"), name="relationship_glss1"
        )
    else:
        tbl = local_tools.df_from_orgfile(
            str(root / wave / "_" / "categorical_mapping.org"), name="relationship"
        )
    codes = pd.to_numeric(tbl["Code"], errors="coerce")
    return {
        int(c): str(lbl).strip()
        for c, lbl in zip(codes, tbl["Label"])
        if pd.notna(c)
    }


def audit_raw_wave_relationships() -> pd.DataFrame:
    """Audit raw relationship codes and native labels across all 10 Ghana waves.

    Reads every wave's raw roster source via :func:`local_tools.get_dataframe`
    (sanctioned L1 IO only) and returns aggregate counts per
    ``(country, wave, rel_file, raw_code, raw_label, scheme_code_count,
    parent_role, n)``.  ``parent_role`` comes from ``TEN_WAVE_RAW_SPECS``;
    ``raw_label`` is the file's own value label for GLSS5--7 and GhanaSPS, and
    the repository's Org table for GLSS1--4.
    """
    rows: list[dict[str, object]] = []
    for spec in TEN_WAVE_RAW_SPECS:
        src_path = countries_root() / spec.country / spec.wave / "Data" / spec.rel_file
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            df_num = local_tools.get_dataframe(str(src_path), convert_categoricals=False)
            df_cat = (
                local_tools.get_dataframe(str(src_path), convert_categoricals=True)
                if spec.has_stata_labels
                else None
            )

        org_labels = {} if spec.has_stata_labels else _load_org_code_labels(spec.country, spec.wave)
        num_codes = pd.to_numeric(df_num[spec.rel_col], errors="coerce")

        if df_cat is not None:
            pair = pd.DataFrame(
                {
                    "code": num_codes,
                    "label": df_cat[spec.rel_col].astype("string"),
                }
            )
            vc = pair.value_counts(dropna=False).reset_index(name="n")
            vc = vc.sort_values("code", na_position="last")
            entries = [
                (
                    int(r["code"]) if pd.notna(r["code"]) else pd.NA,
                    str(r["label"]) if pd.notna(r["label"]) else pd.NA,
                    int(r["n"]),
                )
                for _, r in vc.iterrows()
            ]
        else:
            vc = num_codes.value_counts(dropna=False).sort_index(na_position="last")
            entries = [
                (
                    int(k) if pd.notna(k) else pd.NA,
                    org_labels.get(int(k), "<UNMAPPED>") if pd.notna(k) else pd.NA,
                    int(v),
                )
                for k, v in vc.items()
            ]

        for code, lbl, count in entries:
            if pd.isna(code):
                role = "missing"
            elif spec.conflated_parent_code is not None and code == spec.conflated_parent_code:
                role = "conflated_parent_or_inlaw"
            elif spec.blood_parent_code is not None and code == spec.blood_parent_code:
                role = "separate_blood_parent"
            elif spec.inlaw_parent_code is not None and code == spec.inlaw_parent_code:
                role = "separate_parent_inlaw"
            else:
                role = "other_relationship"
            rows.append(
                {
                    "country": spec.country,
                    "wave": spec.wave,
                    "rel_file": spec.rel_file,
                    "raw_code": code,
                    "raw_label": lbl,
                    "scheme_code_count": spec.scheme_code_count,
                    "parent_role": role,
                    "n": count,
                }
            )
    return pd.DataFrame(rows)


def audit_parent_pid_references_all_waves() -> pd.DataFrame:
    """Run :func:`tabulate_parent_pid_references` on GLSS3--7 and GSPS W1--3.

    GSPS W2--3 keep the parent fields in the background file, joined one-to-one
    on household and person; a duplicate key in either file raises
    ``pandas.errors.MergeError``.  The marital breakdown is not returned.
    """
    rows: list[dict[str, object]] = []
    for spec in TEN_WAVE_RAW_SPECS:
        if spec.fid_col is None or spec.mid_col is None:
            continue
        target_code = (
            spec.conflated_parent_code
            if spec.conflated_parent_code is not None
            else spec.blood_parent_code
        )
        if target_code is None:
            continue
        src_path = countries_root() / spec.country / spec.wave / "Data" / spec.rel_file
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            df_num = local_tools.get_dataframe(str(src_path), convert_categoricals=False)
            df_cat = (
                local_tools.get_dataframe(str(src_path), convert_categoricals=True)
                if spec.has_stata_labels
                else None
            )
            if spec.bg_file is not None:
                bg_path = countries_root() / spec.country / spec.wave / "Data" / spec.bg_file
                bg_num = local_tools.get_dataframe(str(bg_path), convert_categoricals=False)
                merge_keys = list(spec.hh_cols) + [spec.pid_col]
                df_num = df_num.merge(
                    bg_num[merge_keys + [spec.fid_col, spec.mid_col]],
                    on=merge_keys,
                    how="left",
                    validate="one_to_one",
                )

        res = tabulate_parent_pid_references(
            df_num,
            hh_cols=spec.hh_cols,
            pid_col=spec.pid_col,
            rel_col=spec.rel_col,
            parent_code=target_code,
            spouse_code=spec.spouse_code,
            head_code=spec.head_code,
            fid_col=spec.fid_col,
            mid_col=spec.mid_col,
            marital_col=spec.marital_col,
            raw_cat_df=df_cat,
        )
        rows.append(
            {
                "country": spec.country,
                "wave": spec.wave,
                "is_conflated_wave": spec.conflated_parent_code is not None,
                "target_code": target_code,
                **{k: v for k, v in res.items() if k != "not_named_no_spouse_head_marital"},
            }
        )
    return pd.DataFrame(rows)


def audit_ten_wave_simulated() -> dict[str, object]:
    """Run the 10-wave GH #797 relabel-then-expand simulation on pre-finalize rosters.

    Simulates; it does not read the served roster.

    Loads pre-finalize wave rosters via ``Country(name)[wave].grab_data('household_roster')``
    and country ``categorical_mapping['relationship']`` tables for both
    ``GhanaLSS`` (7 waves) and ``GhanaSPS`` (3 waves), then simulates Baseline,
    Option A, Option B1, and Option B2 across both ``Preferred`` and
    ``Comparable`` variants.
    """
    sim_frames: list[pd.DataFrame] = []
    pre_rows: list[dict[str, object]] = []
    wave_totals: dict[tuple[str, str], int] = {}

    for cname in ("GhanaLSS", "GhanaSPS"):
        country = ll.Country(cname)
        rel_table = country.categorical_mapping["relationship"].copy(deep=True)
        wave_dfs: list[pd.DataFrame] = []
        for wave in country.waves:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                dfw = country[wave].grab_data("household_roster")
            wave_totals[(cname, wave)] = int(len(dfw))
            wave_dfs.append(dfw)

            vc = dfw["Relationship"].astype("string").str.strip().value_counts(dropna=False)
            for lbl, cnt in vc.items():
                is_conflated = pd.notna(lbl) and str(lbl) in CONFLATED_ORIGINAL_LABELS[cname]
                is_family = (
                    is_conflated
                    or (pd.notna(lbl) and str(lbl) in PARENT_FAMILY_ORIGINAL_LABELS[cname])
                    or (pd.notna(lbl) and str(lbl) == "Parent")
                )
                if is_family or pd.isna(lbl):
                    pre_rows.append(
                        {
                            "country": cname,
                            "wave": wave,
                            "pre_finalize_label": str(lbl) if pd.notna(lbl) else pd.NA,
                            "is_conflated_label": is_conflated,
                            "n": int(cnt),
                        }
                    )

        pre_country = pd.concat(wave_dfs)
        sim_country = summarize_kinship_simulation(
            pre_country,
            rel_table,
            country=cname,
            options=("baseline", "option_a", "option_b1", "option_b2"),
            variants=("Preferred", "Comparable"),
            parent_family_only=True,
        )
        sim_frames.append(sim_country)

    pre_summary = pd.DataFrame(pre_rows)
    sim_all = pd.concat(sim_frames, ignore_index=True)
    option_summary = summarize_option_comparison(sim_all)

    conflated_by_wave = (
        pre_summary.loc[pre_summary["is_conflated_label"]]
        .groupby(["country", "wave"], sort=False)["n"]
        .sum()
        .to_dict()
    )
    ghanalss_conflated = int(
        sum(v for (c, _w), v in conflated_by_wave.items() if c == "GhanaLSS")
    )
    ghanasps_conflated = int(
        sum(v for (c, _w), v in conflated_by_wave.items() if c == "GhanaSPS")
    )

    return {
        "wave_totals": wave_totals,
        "total_roster_rows": int(sum(wave_totals.values())),
        "pre_finalize_parent_summary": pre_summary,
        "conflated_by_wave": {k: int(v) for k, v in conflated_by_wave.items()},
        "ghanalss_conflated_total": ghanalss_conflated,
        "ghanasps_conflated_total": ghanasps_conflated,
        "combined_conflated_total": int(ghanalss_conflated + ghanasps_conflated),
        "simulation_by_wave": sim_all,
        "option_summary": option_summary,
    }
