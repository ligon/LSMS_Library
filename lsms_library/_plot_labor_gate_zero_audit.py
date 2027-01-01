"""Read-only audit of ``plot_labor`` gate-zero conventions and mean/median impact (GH #2256).

This top-level diagnostic module is deliberately NOT imported by any country
builder, wave script, or framework build path, so adding or running it moves
zero cache hashes.

It provides two auditable surfaces for the GH #2256 maintainer decision:

1. :func:`static_convention_table` -- classifies every ``(country, wave, source)``
   across all 15 countries in ``Feature('plot_labor').countries`` into:

   * ``emits_gate_zero_keyed``: serves ``PersonDays = 0`` stamped
     ``::plot_labor::gate-zero`` when a labour gate is explicitly answered "No"
     (or a worker-count gate is ``0``) over blank day cells.
   * ``emits_unkeyed_zeros``: serves explicit ``0`` rows without
     ``::plot_labor::gate-zero`` (recorded zeros on ungated questions, or
     unkeyed structural zeros from builder arithmetic).
   * ``omits_all_no_parcels``: omits parcels whose phase/source gates are all
     "No" (or drops non-positive rows), serving only positive / recorded-day
     (or wage-only) rows.

2. Held-data census & policy-impact evaluators (:func:`classify_ehcvm_s16a_gates`,
   :func:`policy_impact_summary`, :func:`audit_ehcvm_s16a_file`,
   :func:`audit_niger_ecvma_wave`, :func:`held_ecvma_ehcvm_census`):

   * Strictly separates **explicit all-"No" gated parcels** (all three phase
     gates explicitly ``2 = Non`` over blank cells) from **partially missing /
     wholly unanswered gate parcels** (all ``NA`` or some ``Non`` + some ``NA``
     with zero positive phases, which must remain ``NA`` / omitted and NEVER be
     converted to ``0``), **gate-"Yes" blank parcels**, and **recorded 0-day
     rows**.
   * Computes exact row counts, total ``PersonDays``, means, and medians under:
     - **Policy 1 (Universal ``gate-zero``)**: explicit all-"No" parcels served
       as ``PersonDays = 0`` keyed ``::plot_labor::gate-zero`` across both
       ECVMA and EHCVM (rule (c), matching Tanzania and Uganda).
     - **Policy 2 (Omit ``gate-zero`` everywhere)**: recorded-day rows only;
       callers join onto ``plot_features`` and ``fillna(0)`` if desired.
     - **Status Quo**: ECVMA emits ``gate-zero`` rows while EHCVM omits them
       (mixed within Niger across the 2014-15 -> 2018-19 boundary).
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd

from .local_tools import format_id, get_dataframe
from .paths import countries_root

EMITS_GATE_ZERO_KEYED = "emits_gate_zero_keyed"
EMITS_UNKEYED_ZEROS = "emits_unkeyed_zeros"
OMITS_ALL_NO_PARCELS = "omits_all_no_parcels"

VALID_CONVENTIONS = frozenset({
    EMITS_GATE_ZERO_KEYED,
    EMITS_UNKEYED_ZEROS,
    OMITS_ALL_NO_PARCELS,
})

#: Six EHCVM Section 16A phase gates (1 = Oui, 2 = Non).
EHCVM_PHASE_GATES: dict[str, tuple[str, str, str]] = {
    "family": ("s16aq32", "s16aq34", "s16aq36"),
    "hired": ("s16aq38", "s16aq40", "s16aq42"),
}

#: Phase gate -> day/worker column prefixes in EHCVM s16a.
EHCVM_FAMILY_PHASE_PREFIXES: tuple[tuple[str, str], ...] = (
    ("s16aq32", "s16aq33b_"),
    ("s16aq34", "s16aq35b_"),
    ("s16aq36", "s16aq37b_"),
)
EHCVM_HIRED_PHASE_BASES: tuple[tuple[str, str], ...] = (
    ("s16aq38", "s16aq39"),
    ("s16aq40", "s16aq41"),
    ("s16aq42", "s16aq43"),
)


@dataclass(frozen=True)
class ConventionRow:
    """Static builder convention for one ``(country, wave_group, source)``."""

    country: str
    wave_group: str
    instrument: str
    source: str
    convention: str
    gate_mechanism: str
    builder_ref: str
    notes: str


#: Complete static classification of all 15 countries in
#: ``Feature('plot_labor').countries`` verified directly from builder code and
#: ``lsms_library/derivations.yml``.
PLOT_LABOR_CONVENTIONS: tuple[ConventionRow, ...] = (
    # --- EHCVM countries (8 countries) -------------------------------------
    ConventionRow(
        "Benin", "2018-19, 2021-22", "EHCVM", "family",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq32/34/36 (unused for zeros)",
        "Benin/{2018-19,2021-22}/_/plot_labor.py",
        "Drops rows where all member-day cells are NA; stamps member-day-sum.",
    ),
    ConventionRow(
        "Benin", "2018-19, 2021-22", "EHCVM", "hired",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq38/40/42 (unused for zeros)",
        "Benin/{2018-19,2021-22}/_/plot_labor.py",
        "Drops rows where both PersonDays and Wage are NA; stamps workers-times-days.",
    ),
    ConventionRow(
        "Burkina_Faso", "2018-19", "EHCVM", "family",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq32/34/36 (unused for zeros)",
        "Burkina_Faso/2018-19/_/plot_labor.py",
        "2021-22 plot_labor not yet wired; 2018-19 drops all-NA rows, stamps member-day-sum.",
    ),
    ConventionRow(
        "Burkina_Faso", "2018-19", "EHCVM", "hired",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq38/40/42 (unused for zeros)",
        "Burkina_Faso/2018-19/_/plot_labor.py",
        "2021-22 plot_labor not yet wired; 2018-19 drops all-NA rows, stamps workers-times-days.",
    ),
    ConventionRow(
        "CotedIvoire", "2018-19", "EHCVM", "family",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq32/34/36 (unused for zeros)",
        "CotedIvoire/2018-19/_/plot_labor.py",
        "2021-22 s16a ships only the 6 use flags (no day/worker/wage cols; asked-not-distributed).",
    ),
    ConventionRow(
        "CotedIvoire", "2018-19", "EHCVM", "hired",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq38/40/42 (unused for zeros)",
        "CotedIvoire/2018-19/_/plot_labor.py",
        "2021-22 s16a ships only the 6 use flags (asked-not-distributed).",
    ),
    ConventionRow(
        "Guinea-Bissau", "2018-19", "EHCVM", "family",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq32/34/36 (unused for zeros)",
        "Guinea-Bissau/2018-19/_/plot_labor.py",
        "2021-22 plot_labor not wired; 2018-19 drops all-NA rows, stamps member-day-sum.",
    ),
    ConventionRow(
        "Guinea-Bissau", "2018-19", "EHCVM", "hired",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq38/40/42 (unused for zeros)",
        "Guinea-Bissau/2018-19/_/plot_labor.py",
        "2021-22 plot_labor not wired; 2018-19 drops all-NA rows, stamps workers-times-days.",
    ),
    ConventionRow(
        "Mali", "2014-15, 2017-18", "EAC-I", "family, hired, other",
        OMITS_ALL_NO_PARCELS, "block gates (2017-18 checks gate-overruled only)",
        "Mali/{2014-15,2017-18}/_/plot_labor.py; Mali/_/mali.py:plot_labor_finalize",
        "plot_labor_finalize drops splits without positive PersonDays or positive Wage.",
    ),
    ConventionRow(
        "Mali", "2018-19, 2021-22", "EHCVM", "family",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq32/34/36 (gate-overruled checked; no gate-zero)",
        "Mali/{2018-19,2021-22}/_/plot_labor.py; Mali/_/mali.py:ehcvm_plot_labor",
        "Drops all-NA rows; stamps member-day-sum (0 gate-overruled held).",
    ),
    ConventionRow(
        "Mali", "2018-19, 2021-22", "EHCVM", "hired",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq38/40/42 (gate-overruled checked; no gate-zero)",
        "Mali/{2018-19,2021-22}/_/plot_labor.py; Mali/_/mali.py:ehcvm_plot_labor",
        "Drops all-NA rows; stamps workers-times-days (0 gate-overruled held).",
    ),
    ConventionRow(
        "Niger", "2011-12, 2014-15", "ECVMA", "family",
        EMITS_UNKEYED_ZEROS, "none (no family gate question)",
        "Niger/{2011-12,2014-15}/_/plot_labor.py",
        "Serves recorded 0-day rows (141 in 2011-12, 119 in 2014-15) keyed member-day-sum, not gate-zero.",
    ),
    ConventionRow(
        "Niger", "2011-12, 2014-15", "ECVMA", "hired",
        EMITS_GATE_ZERO_KEYED, "per-passage gate == 2 (Non) over blank day cells",
        "Niger/{2011-12,2014-15}/_/plot_labor.py; Niger/_/niger.py",
        "Rule (c): emits PersonDays=0 keyed ::plot_labor::gate-zero; Wage stays NA.",
    ),
    ConventionRow(
        "Niger", "2011-12, 2014-15", "ECVMA", "other",
        EMITS_GATE_ZERO_KEYED, "per-passage gate == 2 (Non) over blank day cells",
        "Niger/{2011-12,2014-15}/_/plot_labor.py; Niger/_/niger.py",
        "Rule (c): emits PersonDays=0 keyed ::plot_labor::gate-zero (1 overruled line in 2011-12).",
    ),
    ConventionRow(
        "Niger", "2018-19, 2021-22", "EHCVM", "family",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq32/34/36 (gate-overruled checked; no gate-zero)",
        "Niger/{2018-19,2021-22}/_/plot_labor.py; Niger/_/niger.py:plot_labor_ehcvm",
        "Drops all-NA rows; stamps member-day-sum. Mixed convention vs Niger ECVMA.",
    ),
    ConventionRow(
        "Niger", "2018-19, 2021-22", "EHCVM", "hired",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq38/40/42 (gate-overruled checked; no gate-zero)",
        "Niger/{2018-19,2021-22}/_/plot_labor.py; Niger/_/niger.py:plot_labor_ehcvm",
        "Drops all-NA rows; stamps workers-times-days. Mixed convention vs Niger ECVMA.",
    ),
    ConventionRow(
        "Senegal", "2018-19, 2021-22", "EHCVM", "family",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq32/34/36 (unused for zeros)",
        "Senegal/{2018-19,2021-22}/_/plot_labor.py; Senegal/_/senegal.py:plot_labor_for_wave",
        "Drops all-NA rows; stamps member-day-sum.",
    ),
    ConventionRow(
        "Senegal", "2018-19, 2021-22", "EHCVM", "hired",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq38/40/42 (unused for zeros)",
        "Senegal/{2018-19,2021-22}/_/plot_labor.py; Senegal/_/senegal.py:plot_labor_for_wave",
        "Drops all-NA rows (keeps 2 wage-only rows in 2018-19 and 1 in 2021-22).",
    ),
    ConventionRow(
        "Togo", "2018, 2021-22", "EHCVM", "family",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq32/34/36 (unused for zeros)",
        "Togo/{2018,2021-22}/_/plot_labor.py",
        "Drops all-NA rows; stamps member-day-sum.",
    ),
    ConventionRow(
        "Togo", "2018, 2021-22", "EHCVM", "hired",
        OMITS_ALL_NO_PARCELS, "3 phase gates s16aq38/40/42 (unused for zeros)",
        "Togo/{2018,2021-22}/_/plot_labor.py",
        "Drops all-NA rows; stamps workers-times-days.",
    ),
    # --- East / Southern / Anglophone West Africa (7 countries) ------------
    ConventionRow(
        "Ethiopia", "2011-12..2021-22", "ESS", "family",
        EMITS_UNKEYED_ZEROS, "none (member_id == 0 masked to 0 in 2011-12..2015-16)",
        "Ethiopia/_/ethiopia.py:plot_labor_for_wave",
        "Emits 1,864 unkeyed 0 rows in 2011-12..2015-16 where member_id=0 or incomplete pair.",
    ),
    ConventionRow(
        "Ethiopia", "2011-12..2021-22", "ESS", "hired, other",
        EMITS_GATE_ZERO_KEYED, "worker count == 0 over blank day cells (nobody_worked)",
        "Ethiopia/_/ethiopia.py:plot_labor_for_wave",
        "Keys ::plot_labor::gate-zero where all recorded counts are 0 & days blank (137,045 rows); 108 unkeyed 0s where count/days partial.",
    ),
    ConventionRow(
        "GhanaLSS", "1987-88, 1988-89", "GLSS", "hired, exchange",
        OMITS_ALL_NO_PARCELS, "none (explicitly drops Cost==0 & PersonDays==0)",
        "GhanaLSS/{1987-88,1988-89}/_/plot_labor.py",
        "Farm-level grain; drops zero cells so 12-cell grid zeros do not dominate Feature().",
    ),
    ConventionRow(
        "GhanaSPS", "2009-10, 2013-14, 2017-18", "GSPS", "self, family, hired, communal, other",
        OMITS_ALL_NO_PARCELS, "2013-14 any-screener dropped by PersonDays > 0 keep rule",
        "GhanaSPS/_/ghanasps.py:finish_labor_frame",
        "Keeps strictly PersonDays > 0 because 2013-14 ships a full 7-stage grid and 2017-18 does not.",
    ),
    ConventionRow(
        "Malawi", "2010-11..2019-20", "IHS/IHPS", "family, hired, other",
        OMITS_ALL_NO_PARCELS, "none (drops PersonDays <= 0 unless hired Wage is non-NA)",
        "Malawi/_/malawi.py:_plot_labor_block",
        "Keeps PersonDays > 0 (or hired Wage.notna()); emits no gate-zero rows.",
    ),
    ConventionRow(
        "Nigeria", "2010-11..2018-19", "GHS-Panel", "family",
        EMITS_UNKEYED_ZEROS, "none (W1-W2 member_id=0 / blank-days rows yield 0)",
        "Nigeria/_/nigeria.py:plot_labor_wide,plot_labor_split",
        "Emits 602 unkeyed 0 rows in W1-W2; W4 long roster serves recorded days (member-day-sum); W5 family omitted.",
    ),
    ConventionRow(
        "Nigeria", "2010-11..2018-19", "GHS-Panel", "hired",
        EMITS_GATE_ZERO_KEYED, "worker count == 0 over blank day cells (nobody_worked)",
        "Nigeria/_/nigeria.py:_mwc_keys",
        "Keys ::plot_labor::gate-zero (7,894 rows in W1-W3); 30 unkeyed 0 rows where count>0/days blank or vice versa.",
    ),
    ConventionRow(
        "Nigeria", "2010-11..2018-19", "GHS-Panel", "other",
        EMITS_UNKEYED_ZEROS, "W1-W3 direct day sum; W4 worker count == 0 (nobody_worked -> gate-zero)",
        "Nigeria/_/nigeria.py:plot_labor_wide,plot_labor_split",
        "W1-W3 direct day sum keeps recorded 0s (member-day-sum); W4 uses _mwc_keys (gate-zero if counts==0 & days blank).",
    ),
    ConventionRow(
        "Nigeria", "2023-24", "GHS-Panel W5", "hired",
        EMITS_UNKEYED_ZEROS, "none (no gate-zero check in derive_w5_hired_labor)",
        "Nigeria/_/nigeria.py:derive_w5_hired_labor",
        "Stamps workers-times-days (+ short-window key); hired file only lists plots that hired, no gate-zero key.",
    ),
    ConventionRow(
        "Tanzania", "2008-09..2014-15", "NPS", "family",
        EMITS_UNKEYED_ZEROS, "none (no family task gates in R1-R4)",
        "Tanzania/_/tanzania_nps_labor.py:_labor",
        "Serves recorded 0-day rows under member-day-sum; no gate-zero.",
    ),
    ConventionRow(
        "Tanzania", "2019-20, 2020-21", "NPS SDD/Y5", "family",
        EMITS_GATE_ZERO_KEYED, "all 3 family task gates ag3*_72{a,e,i} == 2 over blank slots",
        "Tanzania/_/tanzania_nps_labor.py:_labor",
        "Ruling Q5: emits PersonDays=0 keyed ::plot_labor::gate-zero when all 3 task gates are No.",
    ),
    ConventionRow(
        "Tanzania", "2008-09..2020-21", "NPS", "hired",
        EMITS_GATE_ZERO_KEYED, "hire gate == 2 (No) over blank day cells",
        "Tanzania/_/tanzania_nps_labor.py:_labor",
        "Rule (c): emits PersonDays=0 and Wage=0 (when blank) keyed ::plot_labor::gate-zero.",
    ),
    ConventionRow(
        "Uganda", "2009-10, 2010-11", "UNPS", "family",
        EMITS_GATE_ZERO_KEYED, "family worker count a3*q38 == 0 over blank day cell",
        "Uganda/_/uganda.py:_gated_persondays",
        "Ruling Q1 (b): emits PersonDays=0 keyed ::plot_labor::gate-zero.",
    ),
    ConventionRow(
        "Uganda", "2011-12..2015-16", "UNPS", "family",
        EMITS_UNKEYED_ZEROS, "none (no family gate question)",
        "Uganda/_/uganda.py:plot_labor_for_wave",
        "Keeps recorded 0-day rows (reported / member-day-sum); 2018-19 has no family cells.",
    ),
    ConventionRow(
        "Uganda", "2019-20", "UNPS", "family",
        EMITS_GATE_ZERO_KEYED, "member-roster gate s3*q33 == 2 over blank day cell",
        "Uganda/_/uganda.py:_family_roster_days",
        "Rulings Q2 (b) & Q6: plot summed from gate zeros alone carries gate-zero+member-day-sum.",
    ),
    ConventionRow(
        "Uganda", "2009-10..2019-20", "UNPS", "hired",
        EMITS_GATE_ZERO_KEYED, "hire gate == 2 (No) over blank day cells",
        "Uganda/_/uganda.py:_gated_persondays",
        "Rule (c): emits PersonDays=0 keyed ::plot_labor::gate-zero; Wage stays NA.",
    ),
    ConventionRow(
        "Uganda", "2011-12", "UNPS", "other",
        EMITS_UNKEYED_ZEROS, "none (exchange labour, 3 cells, no gate)",
        "Uganda/_/uganda.py:plot_labor_for_wave",
        "Keeps recorded 0-day rows under member-day-sum; no gate-zero.",
    ),
)


#: Held EHCVM s16a files across all 7 countries in the GH #2256 census.
#: Tuples: ``(country, wave, wired_plot_labor, sample_label, relative_path)``.
HELD_EHCVM_S16A_SPECS: tuple[tuple[str, str, bool, str, str], ...] = (
    ("Niger", "2018-19", True, "", "Niger/2018-19/Data/s16a_me_ner2018.dta"),
    ("Niger", "2021-22", True, "", "Niger/2021-22/Data/s16a_me_ner2021.dta"),
    ("Mali", "2018-19", True, "", "Mali/2018-19/Data/s16a_me_mli2018.dta"),
    ("Mali", "2021-22", True, "", "Mali/2021-22/Data/s16a_me_mli2021.dta"),
    ("Burkina_Faso", "2018-19", True, "", "Burkina_Faso/2018-19/Data/s16a_me_bfa2018.dta"),
    ("Burkina_Faso", "2021-22", False, "Panel", "Burkina_Faso/2021-22/Data/Panel/s16a_me_bfa2021.dta"),
    ("Burkina_Faso", "2021-22", False, "Cross_Section", "Burkina_Faso/2021-22/Data/Cross_Section/s16a_me_bfa2021.dta"),
    ("Senegal", "2018-19", True, "", "Senegal/2018-19/Data/s16a_me_sen2018.dta"),
    ("Senegal", "2021-22", True, "", "Senegal/2021-22/Data/s16a_me_sen2021.dta"),
    ("Benin", "2018-19", True, "", "Benin/2018-19/Data/s16a_me_ben2018.dta"),
    ("Benin", "2021-22", True, "", "Benin/2021-22/Data/s16a_me_ben2021.dta"),
    ("CotedIvoire", "2018-19", True, "", "CotedIvoire/2018-19/Data/Menage/s16a_me_CIV2018.dta"),
    ("CotedIvoire", "2021-22", False, "", "CotedIvoire/2021-22/Data/s16a_me_civ2021.dta"),
    ("Togo", "2018", True, "", "Togo/2018/Data1/s16a_me_tgo2018.dta"),
    ("Togo", "2021-22", True, "", "Togo/2021-22/Data/s16a_me_tgo2021.dta"),
)


def static_convention_table() -> pd.DataFrame:
    """Return the static convention classification table for all 15 countries."""
    rows = [
        {
            "country": r.country,
            "wave_group": r.wave_group,
            "instrument": r.instrument,
            "source": r.source,
            "convention": r.convention,
            "gate_mechanism": r.gate_mechanism,
            "builder_ref": r.builder_ref,
            "notes": r.notes,
        }
        for r in PLOT_LABOR_CONVENTIONS
    ]
    df = pd.DataFrame(rows)
    bad = set(df["convention"]) - VALID_CONVENTIONS
    if bad:
        raise ValueError(f"Unknown convention labels: {sorted(bad)}")
    return df


def _to_numeric(df: pd.DataFrame, col: str) -> pd.Series:
    return pd.to_numeric(df[col], errors="coerce").astype("float64")


def classify_ehcvm_s16a_gates(df: pd.DataFrame, *, source: str) -> pd.DataFrame:
    """Classify every valid parcel row in an EHCVM ``s16a`` frame for *source*.

    Valid parcel rows have non-null ``grappe``, ``menage``, ``s16aq02``, and
    ``s16aq03`` (the same parcel filter every EHCVM ``plot_labor`` builder uses).

    Returns a DataFrame indexed like the valid subset of *df* with columns:

    * ``PersonDays`` (float, NaN if no recorded days)
    * ``has_wage`` (bool, True for hired rows with any non-NA ``s16aq{39,41,43}c_*``)
    * ``category`` (mutually exclusive string bucket):
      - ``recorded_positive``: ``PersonDays > 0``
      - ``recorded_zero_gate_yes``: ``PersonDays == 0`` with >=1 phase gate ``1 = Oui``
      - ``recorded_zero_other``: ``PersonDays == 0`` with no phase gate ``1 = Oui``
      - ``wage_only``: ``PersonDays`` is NA and ``has_wage`` is True
      - ``explicit_all_no_blank``: all 3 phase gates explicitly ``2 = Non``, no days/wage
      - ``partial_no_na_blank``: >=1 gate ``2 = Non``, >=1 gate NA/other, 0 ``1 = Oui``, no days/wage
      - ``all_na_blank``: all 3 phase gates NA (or non-1/2), no days/wage
      - ``yes_blank``: >=1 phase gate ``1 = Oui``, no days/wage
    * ``gate_overruled`` (bool): any single phase gate ``2 = Non`` beside positive
      days in THAT phase's own grid.
    * ``days_columns_present`` (bool): whether the file ships day/worker columns
      for *source* (False for Côte d'Ivoire 2021-22).
    """
    if source not in EHCVM_PHASE_GATES:
        raise ValueError(f"source must be one of {sorted(EHCVM_PHASE_GATES)}, got {source!r}")

    cols = list(df.columns)
    valid = (
        df["grappe"].notna()
        & df["menage"].notna()
        & df["s16aq02"].notna()
        & df["s16aq03"].notna()
    )
    sub = df.loc[valid]
    idx = sub.index

    gate_cols = list(EHCVM_PHASE_GATES[source])
    present_gates = [g for g in gate_cols if g in cols]
    if len(present_gates) == 3:
        gdf = pd.DataFrame({g: _to_numeric(sub, g) for g in gate_cols}, index=idx)
    else:
        gdf = pd.DataFrame(
            {g: (_to_numeric(sub, g) if g in cols else pd.Series(np.nan, index=idx))
             for g in gate_cols},
            index=idx,
        )

    overruled = pd.Series(False, index=idx, dtype=bool)
    has_wage = pd.Series(False, index=idx, dtype=bool)

    if source == "family":
        fam_cols = [
            c for c in cols
            if c.startswith(("s16aq33b_", "s16aq35b_", "s16aq37b_"))
        ]
        days_present = len(fam_cols) > 0
        if days_present:
            day_frame = pd.DataFrame({c: _to_numeric(sub, c) for c in fam_cols}, index=idx)
            days = day_frame.sum(axis=1, min_count=1)
            for gcol, pref in EHCVM_FAMILY_PHASE_PREFIXES:
                pcols = [c for c in fam_cols if c.startswith(pref)]
                if gcol in cols and pcols:
                    ppos = day_frame[pcols].gt(0).any(axis=1)
                    overruled |= gdf[gcol].eq(2).fillna(False) & ppos
        else:
            days = pd.Series(np.nan, index=idx, dtype="float64")
    else:
        a_cols = [
            c for c in cols
            if c.startswith(("s16aq39a_", "s16aq41a_", "s16aq43a_"))
        ]
        days_present = len(a_cols) > 0
        days = pd.Series(0.0, index=idx, dtype="float64")
        any_days = pd.Series(False, index=idx, dtype=bool)
        for gcol, base in EHCVM_HIRED_PHASE_BASES:
            phase_pos = pd.Series(False, index=idx, dtype=bool)
            for ac in [c for c in cols if c.startswith(base + "a_")]:
                suf = ac[len(base + "a"):]
                bc, cc = base + "b" + suf, base + "c" + suf
                workers = _to_numeric(sub, ac)
                d_col = _to_numeric(sub, bc) if bc in cols else pd.Series(np.nan, index=idx)
                w_col = _to_numeric(sub, cc) if cc in cols else pd.Series(np.nan, index=idx)
                prod = workers * d_col
                days = days.add(prod.fillna(0.0))
                any_days |= prod.notna()
                has_wage |= w_col.notna()
                phase_pos |= prod.gt(0).fillna(False)
            if gcol in cols:
                overruled |= gdf[gcol].eq(2).fillna(False) & phase_pos
        days = days.where(any_days, np.nan)

    any_yes = gdf.eq(1).any(axis=1)
    all_no = gdf.eq(2).all(axis=1)
    any_no = gdf.eq(2).any(axis=1)
    all_na_or_other = (~gdf.isin([1, 2])).all(axis=1)

    has_days = days.notna()
    pos_days = has_days & days.gt(0)
    zero_days = has_days & days.eq(0)
    blank_all = (~has_days) & (~has_wage)

    category = pd.Series(pd.NA, index=idx, dtype="string")
    category.loc[pos_days] = "recorded_positive"
    category.loc[zero_days & any_yes] = "recorded_zero_gate_yes"
    category.loc[zero_days & (~any_yes)] = "recorded_zero_other"
    category.loc[(~has_days) & has_wage] = "wage_only"
    category.loc[blank_all & all_no] = "explicit_all_no_blank"
    category.loc[blank_all & any_yes] = "yes_blank"
    category.loc[blank_all & (~all_no) & (~any_yes) & any_no] = "partial_no_na_blank"
    category.loc[blank_all & all_na_or_other] = "all_na_blank"

    if category.isna().any():
        raise AssertionError(
            f"Unclassified EHCVM s16a rows for {source}: {int(category.isna().sum())}"
        )

    return pd.DataFrame(
        {
            "PersonDays": days,
            "has_wage": has_wage,
            "category": category,
            "gate_overruled": overruled,
            "days_columns_present": days_present,
        },
        index=idx,
    )


def policy_impact_summary(
    recorded_days: pd.Series | Iterable[float],
    *,
    n_gate_zero: int,
    status_quo_includes_gate_zero: bool,
) -> dict[str, float | int]:
    """Compute exact counts, sums, means, and medians under Policy 1, Policy 2, and Status Quo.

    *recorded_days* contains the non-NA ``PersonDays`` of rows with recorded
    days (i.e. excluding ``::plot_labor::gate-zero`` rows).  *n_gate_zero* is
    the number of explicit gate-zero parcels (each contributing ``0.0`` days
    under Policy 1).
    """
    rec = pd.to_numeric(pd.Series(list(recorded_days), dtype="float64"), errors="coerce").dropna()
    n_rec = int(len(rec))
    n_gz = int(n_gate_zero)
    if n_gz < 0:
        raise ValueError(f"n_gate_zero must be non-negative, got {n_gz}")

    total_days = float(rec.sum()) if n_rec else 0.0
    p2_rows = n_rec
    p1_rows = n_rec + n_gz

    if p2_rows > 0:
        p2_mean = float(rec.mean())
        p2_median = float(rec.median())
    else:
        p2_mean = float("nan")
        p2_median = float("nan")

    if p1_rows > 0:
        if n_gz > 0:
            p1_series = pd.concat(
                [rec, pd.Series(np.zeros(n_gz, dtype="float64"))],
                ignore_index=True,
            )
        else:
            p1_series = rec
        p1_mean = float(p1_series.mean())
        p1_median = float(p1_series.median())
    else:
        p1_mean = float("nan")
        p1_median = float("nan")

    if status_quo_includes_gate_zero:
        sq_rows, sq_mean, sq_median = p1_rows, p1_mean, p1_median
    else:
        sq_rows, sq_mean, sq_median = p2_rows, p2_mean, p2_median

    return {
        "total_person_days": total_days,
        "policy1_rows": p1_rows,
        "policy1_mean": p1_mean,
        "policy1_median": p1_median,
        "policy2_rows": p2_rows,
        "policy2_mean": p2_mean,
        "policy2_median": p2_median,
        "status_quo_rows": sq_rows,
        "status_quo_mean": sq_mean,
        "status_quo_median": sq_median,
    }


def audit_ehcvm_s16a_file(
    path: str | Path,
    *,
    country: str,
    wave: str,
    wired: bool,
    sample_label: str = "",
) -> list[dict]:
    """Audit one EHCVM ``s16a`` file for both ``family`` and ``hired`` sources."""
    df = get_dataframe(str(path), convert_categoricals=False)
    out: list[dict] = []
    for source in ("family", "hired"):
        cls = classify_ehcvm_s16a_gates(df, source=source)
        counts = cls["category"].value_counts().to_dict()
        n_pos = int(counts.get("recorded_positive", 0))
        n_zero_yes = int(counts.get("recorded_zero_gate_yes", 0))
        n_zero_oth = int(counts.get("recorded_zero_other", 0))
        n_rec = n_pos + n_zero_yes + n_zero_oth
        n_wage_only = int(counts.get("wage_only", 0))
        n_all_no = int(counts.get("explicit_all_no_blank", 0))
        n_partial = int(counts.get("partial_no_na_blank", 0))
        n_all_na = int(counts.get("all_na_blank", 0))
        n_yes_blank = int(counts.get("yes_blank", 0))
        n_ov = int(cls["gate_overruled"].sum())
        days_present = bool(cls["days_columns_present"].iloc[0]) if len(cls) else False

        if days_present:
            rec_days = cls.loc[
                cls["category"].isin(
                    ("recorded_positive", "recorded_zero_gate_yes", "recorded_zero_other")
                ),
                "PersonDays",
            ]
            impact = policy_impact_summary(
                rec_days,
                n_gate_zero=n_all_no,
                status_quo_includes_gate_zero=False,
            )
        else:
            impact = {
                "total_person_days": float("nan"),
                "policy1_rows": 0,
                "policy1_mean": float("nan"),
                "policy1_median": float("nan"),
                "policy2_rows": 0,
                "policy2_mean": float("nan"),
                "policy2_median": float("nan"),
                "status_quo_rows": 0,
                "status_quo_mean": float("nan"),
                "status_quo_median": float("nan"),
            }

        out.append({
            "country": country,
            "wave": f"{wave} ({sample_label})" if sample_label else wave,
            "instrument": "EHCVM",
            "wired_plot_labor": wired,
            "days_columns_present": days_present,
            "source": source,
            "valid_parcels": int(len(cls)),
            "recorded_days_rows": n_rec,
            "recorded_positive_rows": n_pos,
            "recorded_zero_gate_yes_rows": n_zero_yes,
            "recorded_zero_other_rows": n_zero_oth,
            "wage_only_rows": n_wage_only,
            "served_gate_zero_rows": 0,
            "explicit_all_no_blank_parcels": n_all_no,
            "partial_no_na_blank_parcels": n_partial,
            "all_na_blank_parcels": n_all_na,
            "yes_blank_parcels": n_yes_blank,
            "gate_overruled_rows": n_ov,
            **impact,
        })
    return out


def _coerce_ecvma_days(series: pd.Series, sentinels: tuple[int, ...] = (99, 999)) -> pd.Series:
    vals = pd.to_numeric(series, errors="coerce")
    return vals.mask(vals.isin(sentinels))


def audit_niger_ecvma_wave(wave: str) -> list[dict]:
    """Audit Niger ECVMA ``2011-12`` or ``2014-15`` from raw PP/PH files and served wave output."""
    if wave not in ("2011-12", "2014-15"):
        raise ValueError(f"Expected Niger ECVMA wave '2011-12' or '2014-15', got {wave!r}")

    from .countries.Niger._.niger import i as niger_i
    from .country import Country
    from .derivations import MULTI_SEP
    from .labor_days import GATE_ZERO

    root = Path(countries_root())
    if wave == "2011-12":
        pp = get_dataframe(
            str(root / "Niger/2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p1.dta"),
            convert_categoricals=False,
        )
        ph = get_dataframe(
            str(root / "Niger/2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p2.dta"),
            convert_categoricals=False,
        )
        id_fn = lambda df: df["hid"].apply(format_id)
        blocks = [
            ("PP", pp, "as01q03", "as01q05", "family",
             ["as02aq20b", "as02aq21b", "as02aq22b", "as02aq23b", "as02aq24b", "as02aq25b"], None),
            ("PP", pp, "as01q03", "as01q05", "hired",
             ["as02aq27b", "as02aq27c", "as02aq27d"], "as02aq27a"),
            ("PP", pp, "as01q03", "as01q05", "other",
             ["as02aq26b", "as02aq26c", "as02aq26d"], "as02aq26a"),
            ("PH", ph, "as01q03", "as01q05", "family",
             ["as02aq28b", "as02aq29b", "as02aq30b", "as02aq31b", "as02aq32b", "as02aq33b",
              "as02aq36b", "as02aq37b", "as02aq38b", "as02aq39b", "as02aq40b", "as02aq41b"], None),
            ("PH1", ph, "as01q03", "as01q05", "hired",
             ["as02aq35b", "as02aq35c", "as02aq35d"], "as02aq35a"),
            ("PH1", ph, "as01q03", "as01q05", "other",
             ["as02aq34b", "as02aq34c", "as02aq34d"], "as02aq34a"),
            ("PH2", ph, "as01q03", "as01q05", "hired",
             ["as02aq43b", "as02aq43c", "as02aq43d"], "as02aq43a"),
            ("PH2", ph, "as01q03", "as01q05", "other",
             ["as02aq42b", "as02aq42c", "as02aq42d"], "as02aq42a"),
        ]
    else:
        pp = get_dataframe(
            str(root / "Niger/2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2AP1.dta"),
            convert_categoricals=False,
        )
        ph = get_dataframe(
            str(root / "Niger/2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2AP2.dta"),
            convert_categoricals=False,
        )
        id_fn = lambda df: df.apply(
            lambda r: niger_i(pd.Series([r["GRAPPE"], r["MENAGE"], r["EXTENSION"]])),
            axis=1,
        )
        blocks = [
            ("PP", pp, "AS01Q01", "AS01Q03", "family",
             ["AS02AQ17B", "AS02AQ18B", "AS02AQ19B", "AS02AQ20B", "AS02AQ21B", "AS02AQ22B"], None),
            ("PP", pp, "AS01Q01", "AS01Q03", "hired",
             ["AS02AQ24B", "AS02AQ24C", "AS02AQ24D"], "AS02AQ24A"),
            ("PP", pp, "AS01Q01", "AS01Q03", "other",
             ["AS02AQ23B", "AS02AQ23C", "AS02AQ23D"], "AS02AQ23A"),
            ("PH", ph, "AS02AQ01", "AS02AQ03", "family",
             ["AS02AQ28B", "AS02AQ29B", "AS02AQ30B", "AS02AQ31B", "AS02AQ32B", "AS02AQ33B",
              "AS02AQ36B", "AS02AQ37B", "AS02AQ38B", "AS02AQ39B", "AS02AQ40B", "AS02AQ41B"], None),
            ("PH1", ph, "AS02AQ01", "AS02AQ03", "hired",
             ["AS02AQ35B", "AS02AQ35C", "AS02AQ35D"], "AS02AQ35A"),
            ("PH1", ph, "AS02AQ01", "AS02AQ03", "other",
             ["AS02AQ34B", "AS02AQ34C", "AS02AQ34D"], "AS02AQ34A"),
            ("PH2", ph, "AS02AQ01", "AS02AQ03", "hired",
             ["AS02AQ43B", "AS02AQ43C", "AS02AQ43D"], "AS02AQ43A"),
            ("PH2", ph, "AS02AQ01", "AS02AQ03", "other",
             ["AS02AQ42B", "AS02AQ42C", "AS02AQ42D"], "AS02AQ42A"),
        ]

    lines = []
    for tag, frame, fcol, pcol, source, dcols, gcol in blocks:
        hh = id_fn(frame)
        plot = (
            frame[fcol].apply(format_id).astype("string")
            + "_"
            + frame[pcol].apply(format_id).astype("string")
        )
        valid = hh.notna() & plot.notna()
        sub = frame.loc[valid]
        hh, plot = hh.loc[valid], plot.loc[valid]
        dsum = pd.concat([_coerce_ecvma_days(sub[c]) for c in dcols], axis=1).sum(
            axis=1, min_count=1
        )
        gate = (
            pd.to_numeric(sub[gcol], errors="coerce")
            if gcol is not None
            else pd.Series(np.nan, index=sub.index)
        )
        lines.append(
            pd.DataFrame({
                "i": hh.values,
                "plot_id": plot.values,
                "source": source,
                "block": tag,
                "has_days": dsum.notna().values,
                "days": dsum.values,
                "gate_yes": gate.eq(1).fillna(False).values,
                "gate_no": gate.eq(2).fillna(False).values,
                "gate_na": (~gate.isin([1, 2])).values,
                "no_blank": (gate.eq(2).fillna(False) & dsum.isna()).values,
                "no_pos": (gate.eq(2).fillna(False) & dsum.gt(0).fillna(False)).values,
            })
        )
    all_lines = pd.concat(lines, ignore_index=True)

    served = Country("Niger")[wave].grab_data("plot_labor")
    out: list[dict] = []
    for source in ("family", "hired", "other"):
        sub_served = served.xs(source, level="source")
        pd_s = pd.to_numeric(sub_served["PersonDays"], errors="coerce")
        deriv = sub_served["Derivation"].astype("string")
        # A repeated Niger gate zero also carries the #2249 parcel mean.
        is_gz = deriv.fillna("").map(lambda keys: GATE_ZERO in keys.split(MULTI_SEP))
        is_rec = pd_s.notna() & (~is_gz)
        n_gz = int(is_gz.sum())
        n_rec = int(is_rec.sum())
        n_pos = int((is_rec & pd_s.gt(0)).sum())
        n_zero_rec = int((is_rec & pd_s.eq(0)).sum())
        n_ov = int(deriv.str.contains("gate-overruled", na=False).sum())

        sub_raw = all_lines[all_lines["source"] == source]
        g = sub_raw.groupby(["i", "plot_id"], dropna=False)
        any_days = g["has_days"].any()
        any_no_blank = g["no_blank"].any()
        any_yes = g["gate_yes"].any()
        no_days = ~any_days
        gz_mask = no_days & any_no_blank

        # Strict all-3-blocks-No vs partial-No+NA among served gate-zero parcels
        if source in ("hired", "other") and gz_mask.any():
            gz_idx = gz_mask[gz_mask].index
            gz_lines = sub_raw.set_index(["i", "plot_id"]).loc[gz_idx].reset_index()
            n_blocks_no = (
                gz_lines[gz_lines["gate_no"]]
                .groupby(["i", "plot_id"])["block"]
                .nunique()
                .reindex(gz_idx, fill_value=0)
            )
            n_strict_all_no = int((n_blocks_no == 3).sum())
            n_partial_no_served = int((n_blocks_no < 3).sum())
        else:
            n_strict_all_no = 0
            n_partial_no_served = 0

        n_unserved_na = int((no_days & (~any_no_blank) & (~any_yes)).sum())
        n_unserved_yes_blank = int((no_days & (~any_no_blank) & any_yes).sum())

        rec_days = pd_s[is_rec]
        impact = policy_impact_summary(
            rec_days,
            n_gate_zero=n_gz,
            status_quo_includes_gate_zero=(source in ("hired", "other")),
        )

        out.append({
            "country": "Niger",
            "wave": wave,
            "instrument": "ECVMA",
            "wired_plot_labor": True,
            "days_columns_present": True,
            "source": source,
            "valid_parcels": int(len(any_days)),
            "recorded_days_rows": n_rec,
            "recorded_positive_rows": n_pos,
            "recorded_zero_gate_yes_rows": n_zero_rec if source in ("hired", "other") else 0,
            "recorded_zero_other_rows": 0 if source in ("hired", "other") else n_zero_rec,
            "wage_only_rows": 0,
            "served_gate_zero_rows": n_gz,
            "explicit_all_no_blank_parcels": n_strict_all_no,
            "partial_no_na_blank_parcels": n_partial_no_served,
            "all_na_blank_parcels": n_unserved_na,
            "yes_blank_parcels": n_unserved_yes_blank,
            "gate_overruled_rows": n_ov,
            **impact,
        })
    return out


def held_ecvma_ehcvm_census() -> pd.DataFrame:
    """Run the complete held-data ECVMA + EHCVM gate-zero & impact census."""
    root = Path(countries_root())
    rows: list[dict] = []
    for wave in ("2011-12", "2014-15"):
        rows.extend(audit_niger_ecvma_wave(wave))
    for country, wave, wired, sample_label, rel in HELD_EHCVM_S16A_SPECS:
        rows.extend(
            audit_ehcvm_s16a_file(
                root / rel,
                country=country,
                wave=wave,
                wired=wired,
                sample_label=sample_label,
            )
        )
    return pd.DataFrame(rows)
