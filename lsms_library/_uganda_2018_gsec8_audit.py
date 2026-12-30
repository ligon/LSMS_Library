"""Pure diagnostic audit helpers for Uganda 2018-19 GSEC8 under-16 omission (GH #2278).

Not imported by any runtime table builder, so adding or updating this module
moves zero table cache hashes.  All held-file reads go through the sanctioned
``lsms_library.local_tools.get_dataframe`` reader.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re

import pandas as pd

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.local_tools import get_dataframe
from lsms_library.transformations import format_id

#: Household Section 8 labour variable prefix (``s8q04``/``h8q4`` etc.).
#: Distinct from livestock-product variables ``s8aq*`` / ``s8bq*`` / ``s8cq*``
#: in ``AGSEC8A/B/C.dta``, which carry a letter before ``q``.
SECTION8_LABOR_COL_RE = re.compile(r"^(?:s8q|h8q)\d+", re.IGNORECASE)

_HHID_NAMES = frozenset({"hhid", "hh", "hh_id", "t0_hhid"})
_PID_NAMES = frozenset({"pid", "pid_unps", "member_id", "indid", "person_id", "r_pid"})


@dataclass(frozen=True)
class Gsec8AgeFloorSummary:
    """Roster-vs-GSEC8 age coverage and ``earnings`` gate-zero exposure summary."""

    wave: str
    floor: int
    cutoff: int
    roster_rows: int
    gsec8_rows: int
    gsec8_min_age: float | None
    gsec8_max_age: float | None
    gsec8_lt_cutoff: int
    gsec8_10_14: int
    gsec8_10_15: int
    gsec8_ge_cutoff: int
    roster_ge_floor: int
    roster_10_14: int
    roster_10_15: int
    roster_15: int
    roster_ge_cutoff: int
    missing_ge_floor: int
    missing_10_14: int
    missing_10_15: int
    missing_15: int
    missing_ge_cutoff: int
    gate_zero_households: int | None = None
    gate_zero_hh_with_missing_ge_floor: int | None = None
    gate_zero_members_missing_ge_floor: int | None = None
    gate_zero_hh_with_missing_10_15: int | None = None
    gate_zero_members_missing_10_15: int | None = None
    gate_zero_hh_with_missing_10_14: int | None = None
    gate_zero_members_missing_10_14: int | None = None
    gate_zero_hh_with_missing_ge_cutoff: int | None = None
    gate_zero_members_missing_ge_cutoff: int | None = None
    gate_zero_hh_with_missing_10_15_res14: int | None = None
    gate_zero_members_missing_10_15_res14: int | None = None


@dataclass(frozen=True)
class ReleaseFileLaborScan:
    """Inspection result for one ``.dta`` file in a held wave release."""

    filename: str
    rows: int
    ncols: int
    id_columns: tuple[str, str] | None
    matched_10_15: int
    section8_labor_columns: tuple[str, ...]

    @property
    def carries_under16_section8_labor(self) -> bool:
        """True iff the file has Section 8 labour columns and matches ages 10..15."""
        return bool(self.section8_labor_columns) and self.matched_10_15 > 0


def audit_gsec8_age_floor(
    roster_df: pd.DataFrame,
    gsec8_df: pd.DataFrame,
    *,
    wave: str,
    earnings_rule_df: pd.DataFrame | None = None,
    floor: int | None = None,
    cutoff: int = 16,
) -> Gsec8AgeFloorSummary:
    """Compare GSEC2 stated ages against GSEC8 membership and earnings gate-zero.

    Reuses ``uganda.PEOPLE_LAST7DAYS_SOURCES[wave]``, ``uganda._stated_ages``,
    and ``transformations.format_id`` so key formatting and stated-age rules
    match ``people_last7days`` and ``earnings`` exactly.
    """
    src = ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    eff_floor = int(src["floor"] if floor is None else floor)

    r_i = roster_df[src["r_hhid"]].map(format_id)
    r_pid = roster_df[src["r_pid"]].map(format_id)
    r_key = pd.MultiIndex.from_arrays([r_i.to_numpy(), r_pid.to_numpy()], names=["i", "pid"])

    stated_by_key = ug._stated_ages(wave, roster_df)
    r_age = pd.to_numeric(roster_df[src["age"]], errors="coerce")
    if src.get("age_99_year") and src["age_99_year"] in roster_df.columns:
        year = pd.to_numeric(roster_df[src["age_99_year"]], errors="coerce")
        no_year = year.isna() | (year == 9999) | ~year.between(1900, 2100)
        r_age = r_age.mask((r_age == 99) & no_year)

    a_i = gsec8_df[src["hhid"]].map(format_id)
    a_pid = gsec8_df[src["pid"]].map(format_id)
    a_key = pd.MultiIndex.from_arrays([a_i.to_numpy(), a_pid.to_numpy()], names=["i", "pid"])
    a_set = set(a_key)

    g8_ages = stated_by_key.reindex(a_key)
    in_g8 = pd.Series(r_key.isin(a_set), index=roster_df.index, dtype=bool)

    m_ge_floor = r_age >= eff_floor
    m_10_14 = r_age.between(eff_floor, cutoff - 2)
    m_10_15 = r_age.between(eff_floor, cutoff - 1)
    m_15 = r_age == (cutoff - 1)
    m_ge_cutoff = r_age >= cutoff

    gz_fields: dict[str, int | None] = {
        "gate_zero_households": None,
        "gate_zero_hh_with_missing_ge_floor": None,
        "gate_zero_members_missing_ge_floor": None,
        "gate_zero_hh_with_missing_10_15": None,
        "gate_zero_members_missing_10_15": None,
        "gate_zero_hh_with_missing_10_14": None,
        "gate_zero_members_missing_10_14": None,
        "gate_zero_hh_with_missing_ge_cutoff": None,
        "gate_zero_members_missing_ge_cutoff": None,
        "gate_zero_hh_with_missing_10_15_res14": None,
        "gate_zero_members_missing_10_15_res14": None,
    }
    if earnings_rule_df is not None:
        gz_raw = earnings_rule_df.index[earnings_rule_df["rule"] == "gate-zero"]
        gz_fmt = set(pd.Series(gz_raw).map(format_id))
        in_gz = r_i.isin(gz_fmt)
        missing = ~in_g8
        gz_fields["gate_zero_households"] = int(len(gz_raw))
        gz_fields["gate_zero_hh_with_missing_ge_floor"] = int(
            r_i[in_gz & missing & m_ge_floor].nunique()
        )
        gz_fields["gate_zero_members_missing_ge_floor"] = int(
            (in_gz & missing & m_ge_floor).sum()
        )
        gz_fields["gate_zero_hh_with_missing_10_15"] = int(
            r_i[in_gz & missing & m_10_15].nunique()
        )
        gz_fields["gate_zero_members_missing_10_15"] = int(
            (in_gz & missing & m_10_15).sum()
        )
        gz_fields["gate_zero_hh_with_missing_10_14"] = int(
            r_i[in_gz & missing & m_10_14].nunique()
        )
        gz_fields["gate_zero_members_missing_10_14"] = int(
            (in_gz & missing & m_10_14).sum()
        )
        gz_fields["gate_zero_hh_with_missing_ge_cutoff"] = int(
            r_i[in_gz & missing & m_ge_cutoff].nunique()
        )
        gz_fields["gate_zero_members_missing_ge_cutoff"] = int(
            (in_gz & missing & m_ge_cutoff).sum()
        )
        if "h2q7" in roster_df.columns:
            res14 = pd.to_numeric(roster_df["h2q7"], errors="coerce").isin([1, 2, 3, 4])
            gz_fields["gate_zero_hh_with_missing_10_15_res14"] = int(
                r_i[in_gz & missing & m_10_15 & res14].nunique()
            )
            gz_fields["gate_zero_members_missing_10_15_res14"] = int(
                (in_gz & missing & m_10_15 & res14).sum()
            )

    return Gsec8AgeFloorSummary(
        wave=wave,
        floor=eff_floor,
        cutoff=int(cutoff),
        roster_rows=int(len(roster_df)),
        gsec8_rows=int(len(gsec8_df)),
        gsec8_min_age=float(g8_ages.min()) if g8_ages.notna().any() else None,
        gsec8_max_age=float(g8_ages.max()) if g8_ages.notna().any() else None,
        gsec8_lt_cutoff=int((g8_ages < cutoff).sum()),
        gsec8_10_14=int(g8_ages.between(eff_floor, cutoff - 2).sum()),
        gsec8_10_15=int(g8_ages.between(eff_floor, cutoff - 1).sum()),
        gsec8_ge_cutoff=int((g8_ages >= cutoff).sum()),
        roster_ge_floor=int(m_ge_floor.sum()),
        roster_10_14=int(m_10_14.sum()),
        roster_10_15=int(m_10_15.sum()),
        roster_15=int(m_15.sum()),
        roster_ge_cutoff=int(m_ge_cutoff.sum()),
        missing_ge_floor=int((m_ge_floor & ~in_g8).sum()),
        missing_10_14=int((m_10_14 & ~in_g8).sum()),
        missing_10_15=int((m_10_15 & ~in_g8).sum()),
        missing_15=int((m_15 & ~in_g8).sum()),
        missing_ge_cutoff=int((m_ge_cutoff & ~in_g8).sum()),
        **gz_fields,
    )


def roster_keys_in_age_band(
    roster_df: pd.DataFrame,
    *,
    wave: str = "2018-19",
    low: int = 10,
    high: int = 15,
) -> set[tuple[str, str]]:
    """Formatted ``(i, pid)`` keys of GSEC2 members with stated age in ``[low, high]``."""
    src = ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    ages = pd.to_numeric(roster_df[src["age"]], errors="coerce")
    sub = roster_df.loc[ages.between(low, high)]
    return set(
        zip(
            sub[src["r_hhid"]].map(format_id).to_numpy(),
            sub[src["r_pid"]].map(format_id).to_numpy(),
        )
    )


def classify_dta_for_section8_labor(
    filename: str,
    df: pd.DataFrame,
    roster_keys_10_15: set[tuple[str, str]],
) -> ReleaseFileLaborScan:
    """Check whether ``df`` carries Section 8 household labour columns for ages 10..15."""
    cols = [str(c) for c in df.columns]
    s8_cols = tuple(c for c in cols if SECTION8_LABOR_COL_RE.match(c))
    hh_cols = [c for c in cols if c.lower() in _HHID_NAMES]
    pid_cols = [c for c in cols if c.lower() in _PID_NAMES]

    best_pair: tuple[str, str] | None = None
    best_matches = 0
    for hc in hh_cols:
        fmt_h = df[hc].map(format_id).to_numpy()
        for pc in pid_cols:
            pairs = set(zip(fmt_h, df[pc].map(format_id).to_numpy()))
            matches = len(pairs & roster_keys_10_15)
            if best_pair is None or matches > best_matches:
                best_pair = (hc, pc)
                best_matches = matches

    return ReleaseFileLaborScan(
        filename=filename,
        rows=int(len(df)),
        ncols=int(len(cols)),
        id_columns=best_pair,
        matched_10_15=int(best_matches),
        section8_labor_columns=s8_cols,
    )


def scan_release_for_section8_labor(
    data_dir: str | Path,
    roster_df: pd.DataFrame,
    *,
    wave: str = "2018-19",
    exclude: tuple[str, ...] = ("GSEC8.dta",),
) -> list[ReleaseFileLaborScan]:
    """Scan every ``.dta`` file in ``data_dir`` via ``get_dataframe`` for Section 8 10..15 rows."""
    root = Path(data_dir)
    dvc_sidecars = sorted(root.glob("*.dta.dvc"))
    targets = [p.with_suffix("") for p in dvc_sidecars] if dvc_sidecars else sorted(root.glob("*.dta"))
    excluded = set(exclude)
    keys_10_15 = roster_keys_in_age_band(roster_df, wave=wave, low=10, high=15)

    results: list[ReleaseFileLaborScan] = []
    for target in targets:
        if target.name in excluded:
            continue
        df = get_dataframe(str(target), convert_categoricals=False)
        results.append(classify_dta_for_section8_labor(target.name, df, keys_10_15))
    return results
