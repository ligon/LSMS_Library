"""Read-only audit diagnostics for Tanzania NPS perennial dates and plot fallow.

Implements non-mutating, opt-in audit helpers for two Tanzania NPS issues:

* **GH #2119** (Sections ``6A`` Fruit Crops & ``6B`` Permanent Crops in R3
  ``2012-13`` WB 2252, R4 Refresh ``2014-15`` WB 2862, and R4 Extended
  ``2014-15-EXT`` WB 3455):
  independently classifies planting-year (Q3: ``ag6{a,b}_03``) and
  production-period begin/end year and month fields (Q7: ``ag6{a,b}_07_1..4``),
  separating ``9999`` year codes from ``99`` month codes so mixed rows (valid
  month beside ``9999`` year, or valid year beside ``99`` month) are never
  conflated, and distinguishing the two documentary/empirical Q7 regimes
  (both years ``9999`` for immature/non-bearing trees per the R4 Enumerator
  Manual printed p. 142 vs. valid start year with end year ``9999`` for
  ongoing/uncompleted harvests).
* **GH #2120** (Sections ``3A`` & ``3B`` Plot Details across WB 2252, 2862,
  and 3455):
  audits last fallow year (Q22: ``ag3{a,b}_22``), consecutive fallow years
  (Q23: ``ag3{a,b}_23``), and hypothetical sale value (Q24: ``ag3{a,b}_24``)
  jointly with current plot use (Q3: ``ag3{a,b}_03``). Distinguishes the
  printed questionnaire's intended ``Q3 == 4 (FALLOW) -> Q23`` skip route
  (and ``Q3 == 5 (FOREST) -> Q24``) from true off-route skip anomalies
  (non-fallow Q23 without Q22, ``Q22 == 0`` or ``98`` with Q23, or currently
  fallow plots missing Q23), while preserving every reported value unchanged.

This module is strictly read-only, uses sanctioned ``get_dataframe`` /
``countries_root`` IO exclusively, is never imported by any wave or country
table builder, and moves zero Tanzania cache hashes.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

import numpy as np
import pandas as pd

from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


@dataclass(frozen=True)
class PerennialRelease:
    """Original NPS release metadata for Sections 6A and 6B."""

    catalog: int
    wave: str
    sample: str
    max_year: int
    household_col: str
    sec6a_rel: str
    sec6b_rel: str


@dataclass(frozen=True)
class FallowRelease:
    """Original NPS release metadata for Sections 3A and 3B."""

    catalog: int
    wave: str
    sample: str
    household_col: str
    plot_col: str
    sec3a_rel: str
    sec3b_rel: str


_EXT_DIR = "2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11"

PERENNIAL_RELEASES: dict[int, PerennialRelease] = {
    2252: PerennialRelease(
        catalog=2252,
        wave="2012-13",
        sample="Original",
        max_year=2013,
        household_col="y3_hhid",
        sec6a_rel="2008-15/Data/NPS-R3/AG_SEC_6A.dta",
        sec6b_rel="2008-15/Data/NPS-R3/AG_SEC_6B.dta",
    ),
    2862: PerennialRelease(
        catalog=2862,
        wave="2014-15",
        sample="Refresh",
        max_year=2015,
        household_col="y4_hhid",
        sec6a_rel="2008-15/Data/NPS-R4/ag_sec_6a.dta",
        sec6b_rel="2008-15/Data/NPS-R4/ag_sec_6b.dta",
    ),
    3455: PerennialRelease(
        catalog=3455,
        wave="2014-15",
        sample="Extended",
        max_year=2015,
        household_col="y4_hhid",
        sec6a_rel=f"{_EXT_DIR}/ag_sec_6a.DTA",
        sec6b_rel=f"{_EXT_DIR}/ag_sec_6b.DTA",
    ),
}

FALLOW_RELEASES: dict[int, FallowRelease] = {
    2252: FallowRelease(
        catalog=2252,
        wave="2012-13",
        sample="Original",
        household_col="y3_hhid",
        plot_col="plotnum",
        sec3a_rel="2008-15/Data/NPS-R3/AG_SEC_3A.dta",
        sec3b_rel="2008-15/Data/NPS-R3/AG_SEC_3B.dta",
    ),
    2862: FallowRelease(
        catalog=2862,
        wave="2014-15",
        sample="Refresh",
        household_col="y4_hhid",
        plot_col="plotnum",
        sec3a_rel="2008-15/Data/NPS-R4/ag_sec_3a.dta",
        sec3b_rel="2008-15/Data/NPS-R4/ag_sec_3b.dta",
    ),
    3455: FallowRelease(
        catalog=3455,
        wave="2014-15",
        sample="Extended",
        household_col="y4_hhid",
        plot_col="plotnum",
        sec3a_rel=f"{_EXT_DIR}/ag_sec_3a.DTA",
        sec3b_rel=f"{_EXT_DIR}/ag_sec_3b.DTA",
    ),
}

# ---------------------------------------------------------------------------
# Part A — GH #2119: Perennial-crop (6A / 6B) independent year & month audit
# ---------------------------------------------------------------------------


def _year_status(
    series: pd.Series,
    *,
    min_year: int,
    max_year: int,
    sentinel: int,
) -> pd.Series:
    vals = pd.to_numeric(series, errors="coerce")
    out = pd.Series("missing", index=series.index, dtype="string")
    is_sentinel = vals.eq(sentinel).fillna(False)
    is_valid = vals.between(min_year, max_year).fillna(False) & ~is_sentinel
    is_other = vals.notna() & ~is_sentinel & ~is_valid
    out.loc[is_valid] = "valid_year"
    out.loc[is_sentinel] = "sentinel_9999"
    out.loc[is_other] = "other_out_of_range"
    return out


def _month_status(series: pd.Series, *, sentinel: int) -> pd.Series:
    vals = pd.to_numeric(series, errors="coerce")
    out = pd.Series("missing", index=series.index, dtype="string")
    is_sentinel = vals.eq(sentinel).fillna(False)
    is_valid = vals.between(1, 12).fillna(False) & ~is_sentinel
    is_other = vals.notna() & ~is_sentinel & ~is_valid
    out.loc[is_valid] = "valid_month"
    out.loc[is_sentinel] = "sentinel_99"
    out.loc[is_other] = "other_out_of_range"
    return out


def _pair_class(y_status: pd.Series, m_status: pd.Series) -> pd.Series:
    out = pd.Series("other", index=y_status.index, dtype="string")
    y_val = y_status.eq("valid_year")
    y_9999 = y_status.eq("sentinel_9999")
    y_na = y_status.eq("missing")
    m_val = m_status.eq("valid_month")
    m_99 = m_status.eq("sentinel_99")
    m_na = m_status.eq("missing")

    out.loc[y_val & m_val] = "valid_pair"
    out.loc[y_na & m_na] = "both_missing"
    out.loc[y_9999 & m_99] = "year_9999_month_99"
    out.loc[y_9999 & m_val] = "year_9999_valid_month"
    out.loc[y_9999 & m_na] = "year_9999_missing_month"
    out.loc[y_9999 & ~m_99 & ~m_val & ~m_na] = "year_9999_other_month"
    out.loc[y_val & m_99] = "valid_year_month_99"
    out.loc[y_na & m_99] = "missing_year_month_99"
    out.loc[~y_val & ~y_9999 & ~y_na & m_99] = "other_year_month_99"
    return out


def classify_perennial_dates(
    df: pd.DataFrame,
    *,
    prefix: str = "ag6a",
    max_year: int = 2015,
    min_year: int = 1900,
    year_sentinel: int = 9999,
    month_sentinel: int = 99,
) -> pd.DataFrame:
    """Independently classify Section 6A/6B Q3 and Q7 year/month fields.

    Preserves every native column verbatim on a copy of ``df`` and adds:
    - ``q3_status``, ``start_year_status``, ``start_month_status``,
      ``end_year_status``, ``end_month_status``;
    - ``start_pair_class`` and ``end_pair_class`` (year x month pairing);
    - ``q7_period_regime`` (``'both_years_9999'``, ``'end_year_only_9999'``,
      ``'start_year_only_9999'``, ``'no_year_9999'``).
    """
    q3_col = f"{prefix}_03"
    ys_col = f"{prefix}_07_1"
    ms_col = f"{prefix}_07_2"
    ye_col = f"{prefix}_07_3"
    me_col = f"{prefix}_07_4"
    required = {q3_col, ys_col, ms_col, ye_col, me_col}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"classify_perennial_dates: missing required columns {sorted(missing)}")

    out = df.copy()
    q3_st = _year_status(out[q3_col], min_year=min_year, max_year=max_year, sentinel=year_sentinel)
    ys_st = _year_status(out[ys_col], min_year=min_year, max_year=max_year, sentinel=year_sentinel)
    ms_st = _month_status(out[ms_col], sentinel=month_sentinel)
    ye_st = _year_status(out[ye_col], min_year=min_year, max_year=max_year, sentinel=year_sentinel)
    me_st = _month_status(out[me_col], sentinel=month_sentinel)

    s9999 = ys_st.eq("sentinel_9999")
    e9999 = ye_st.eq("sentinel_9999")
    regime = pd.Series("no_year_9999", index=out.index, dtype="string")
    regime.loc[s9999 & e9999] = "both_years_9999"
    regime.loc[~s9999 & e9999] = "end_year_only_9999"
    regime.loc[s9999 & ~e9999] = "start_year_only_9999"

    out["q3_status"] = q3_st
    out["start_year_status"] = ys_st
    out["start_month_status"] = ms_st
    out["end_year_status"] = ye_st
    out["end_month_status"] = me_st
    out["start_pair_class"] = _pair_class(ys_st, ms_st)
    out["end_pair_class"] = _pair_class(ye_st, me_st)
    out["q7_period_regime"] = regime
    return out


def summarize_perennial_dates(
    classified: pd.DataFrame,
    *,
    prefix: str = "ag6a",
) -> dict:
    """Compute aggregate cell counts from :func:`classify_perennial_dates` output."""
    q3_col = f"{prefix}_03"
    ys_col = f"{prefix}_07_1"
    ms_col = f"{prefix}_07_2"
    ye_col = f"{prefix}_07_3"
    me_col = f"{prefix}_07_4"
    qty_col = f"{prefix}_09"

    q3_9999 = int(classified["q3_status"].eq("sentinel_9999").sum())
    q7_s_9999 = int(classified["start_year_status"].eq("sentinel_9999").sum())
    q7_e_9999 = int(classified["end_year_status"].eq("sentinel_9999").sum())
    q7_tot_9999 = q7_s_9999 + q7_e_9999

    sp = classified["start_pair_class"]
    ep = classified["end_pair_class"]

    def _pair_sum(cls: str) -> int:
        return int(sp.eq(cls).sum() + ep.eq(cls).sum())

    other_year_vals: dict[str, dict[float, int]] = {}
    for label, col, st_col in (
        ("q3", q3_col, "q3_status"),
        ("start_year", ys_col, "start_year_status"),
        ("end_year", ye_col, "end_year_status"),
    ):
        mask = classified[st_col].eq("other_out_of_range")
        if mask.any():
            vc = pd.to_numeric(classified.loc[mask, col], errors="coerce").value_counts().sort_index()
            other_year_vals[label] = {float(k): int(v) for k, v in vc.items()}

    other_month_vals: dict[str, dict[float, int]] = {}
    for label, col, st_col in (
        ("start_month", ms_col, "start_month_status"),
        ("end_month", me_col, "end_month_status"),
    ):
        mask = classified[st_col].eq("other_out_of_range")
        if mask.any():
            vc = pd.to_numeric(classified.loc[mask, col], errors="coerce").value_counts().sort_index()
            other_month_vals[label] = {float(k): int(v) for k, v in vc.items()}

    both = classified["q7_period_regime"].eq("both_years_9999")
    end_only = classified["q7_period_regime"].eq("end_year_only_9999")
    start_only = classified["q7_period_regime"].eq("start_year_only_9999")

    if qty_col in classified.columns:
        qty = pd.to_numeric(classified[qty_col], errors="coerce")
        both_zero = int((both & qty.eq(0)).sum())
        both_pos = int((both & qty.gt(0)).sum())
        end_only_pos = int((end_only & qty.gt(0)).sum())
        end_only_zero = int((end_only & qty.eq(0)).sum())
    else:
        both_zero = both_pos = end_only_pos = end_only_zero = 0

    coded_rows = (
        int(pd.to_numeric(classified["zaocode"], errors="coerce").notna().sum())
        if "zaocode" in classified.columns
        else int(len(classified))
    )
    q3_1900 = int(pd.to_numeric(classified[q3_col], errors="coerce").eq(1900).sum())

    return {
        "rows": int(len(classified)),
        "coded_rows": coded_rows,
        "q3_9999": q3_9999,
        "q3_1900": q3_1900,
        "q7_start_9999": q7_s_9999,
        "q7_end_9999": q7_e_9999,
        "q7_total_9999": q7_tot_9999,
        "total_9999": q3_9999 + q7_tot_9999,
        "year_9999_month_99": _pair_sum("year_9999_month_99"),
        "year_9999_valid_month": _pair_sum("year_9999_valid_month"),
        "year_9999_valid_month_start": int(sp.eq("year_9999_valid_month").sum()),
        "year_9999_valid_month_end": int(ep.eq("year_9999_valid_month").sum()),
        "year_9999_missing_month": _pair_sum("year_9999_missing_month"),
        "year_9999_other_month": _pair_sum("year_9999_other_month"),
        "valid_year_month_99": _pair_sum("valid_year_month_99"),
        "valid_year_month_99_start": int(sp.eq("valid_year_month_99").sum()),
        "valid_year_month_99_end": int(ep.eq("valid_year_month_99").sum()),
        "missing_year_month_99": _pair_sum("missing_year_month_99"),
        "other_year_month_99": _pair_sum("other_year_month_99"),
        "both_years_9999": int(both.sum()),
        "both_years_9999_qty_zero": both_zero,
        "both_years_9999_qty_pos": both_pos,
        "end_year_only_9999": int(end_only.sum()),
        "end_year_only_9999_qty_pos": end_only_pos,
        "end_year_only_9999_qty_zero": end_only_zero,
        "start_year_only_9999": int(start_only.sum()),
        "other_year_sentinels": other_year_vals,
        "other_month_sentinels": other_month_vals,
    }


def _sum_perennial_dicts(dicts: Iterable[dict]) -> dict:
    keys = (
        "rows", "coded_rows", "q3_9999", "q3_1900", "q7_start_9999", "q7_end_9999",
        "q7_total_9999", "total_9999", "year_9999_month_99", "year_9999_valid_month",
        "year_9999_valid_month_start", "year_9999_valid_month_end",
        "year_9999_missing_month", "year_9999_other_month", "valid_year_month_99",
        "valid_year_month_99_start", "valid_year_month_99_end",
        "missing_year_month_99", "other_year_month_99",
        "both_years_9999", "both_years_9999_qty_zero", "both_years_9999_qty_pos",
        "end_year_only_9999", "end_year_only_9999_qty_pos", "end_year_only_9999_qty_zero",
        "start_year_only_9999",
    )
    items = list(dicts)
    out = {k: sum(d[k] for d in items) for k in keys}
    out["has_other_year_sentinels"] = any(bool(d["other_year_sentinels"]) for d in items)
    out["has_other_month_sentinels"] = any(bool(d["other_month_sentinels"]) for d in items)
    return out


def audit_perennial_dates(
    *,
    catalogs: tuple[int, ...] = (2252, 2862, 3455),
) -> dict:
    """Read held Tanzania 6A/6B releases and return aggregate #2119 counts."""
    tz = countries_root() / "Tanzania"
    by_section: dict[tuple[int, str], dict] = {}
    by_catalog: dict[int, dict] = {}

    for cat in catalogs:
        if cat not in PERENNIAL_RELEASES:
            raise ValueError(f"Unsupported perennial catalog {cat!r}")
        rel = PERENNIAL_RELEASES[cat]
        sec_summaries = []
        for sec, path, pfx in (("6A", rel.sec6a_rel, "ag6a"), ("6B", rel.sec6b_rel, "ag6b")):
            cols = ["zaocode", f"{pfx}_03", f"{pfx}_07_1", f"{pfx}_07_2",
                    f"{pfx}_07_3", f"{pfx}_07_4", f"{pfx}_09"]
            raw = get_dataframe(
                tz / path, columns=cols, convert_categoricals=False, missing_codes=False
            )
            classified = classify_perennial_dates(raw, prefix=pfx, max_year=rel.max_year)
            summary = summarize_perennial_dates(classified, prefix=pfx)
            by_section[(cat, sec)] = summary
            sec_summaries.append(summary)
        by_catalog[cat] = _sum_perennial_dicts(sec_summaries)

    r3_r4_refresh = (
        _sum_perennial_dicts(
            by_section[(cat, sec)]
            for cat in (2252, 2862)
            if (cat, "6A") in by_section
            for sec in ("6A", "6B")
        )
        if 2252 in by_catalog and 2862 in by_catalog
        else None
    )
    return {
        "by_section": by_section,
        "by_catalog": by_catalog,
        "r3_r4_refresh_combined": r3_r4_refresh,
    }


# ---------------------------------------------------------------------------
# Part B — GH #2120: Section 3A / 3B plot fallow Q22 vs Q23 routing audit
# ---------------------------------------------------------------------------


def _nonblank_text(series: pd.Series) -> pd.Series:
    txt = series.astype("string").str.strip()
    return txt.notna() & txt.ne("")


def classify_fallow_routing(
    df: pd.DataFrame,
    *,
    household_col: str = "y3_hhid",
    plot_col: str = "plotnum",
    prefix: str = "ag3a",
) -> pd.DataFrame:
    """Classify Section 3A/3B plot fallow Q22/Q23/Q24 consistency with Q3 routing.

    Preserves every native field verbatim on a copy of ``df`` and adds:
    - ``complete_key``: True where both household and plot keys are non-blank;
    - ``q22_status``: ``'missing'``, ``'never_0'``, ``'unknown_98'``, ``'year'``,
      or ``'other'``;
    - ``q23_status``: ``'missing'``, ``'zero'``, ``'positive'``, or ``'negative'``;
    - ``q24_present``: boolean;
    - ``routing_class``: distinguishes the printed ``Q3 == 4 (FALLOW) -> Q23``
      and ``Q3 == 5 (FOREST) -> Q24`` routes from true off-route skip anomalies.
    """
    use_col = f"{prefix}_03"
    q22_col = f"{prefix}_22"
    q23_col = f"{prefix}_23"
    q24_col = f"{prefix}_24"
    required = {household_col, plot_col, use_col, q22_col, q23_col, q24_col}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"classify_fallow_routing: missing required columns {sorted(missing)}")

    out = df.copy()
    complete = _nonblank_text(out[household_col]) & _nonblank_text(out[plot_col])
    use = pd.to_numeric(out[use_col], errors="coerce")
    q22 = pd.to_numeric(out[q22_col], errors="coerce")
    q23 = pd.to_numeric(out[q23_col], errors="coerce")
    q24 = pd.to_numeric(out[q24_col], errors="coerce")

    q22_st = pd.Series("missing", index=out.index, dtype="string")
    q22_st.loc[q22.eq(0).fillna(False)] = "never_0"
    q22_st.loc[q22.eq(98).fillna(False)] = "unknown_98"
    q22_st.loc[(q22.gt(0) & q22.ne(98)).fillna(False)] = "year"
    q22_st.loc[q22.lt(0).fillna(False)] = "other"

    q23_st = pd.Series("missing", index=out.index, dtype="string")
    q23_st.loc[q23.eq(0).fillna(False)] = "zero"
    q23_st.loc[q23.gt(0).fillna(False)] = "positive"
    q23_st.loc[q23.lt(0).fillna(False)] = "negative"

    q24_pres = q24.notna()

    is_fallow = use.eq(4).fillna(False)
    is_forest = use.eq(5).fillna(False)
    use_na = use.isna()
    q22_na = q22_st.eq("missing")
    q22_0 = q22_st.eq("never_0")
    q22_98 = q22_st.eq("unknown_98")
    q22_yr = q22_st.eq("year")
    q23_na = q23_st.eq("missing")
    q23_pos = q23_st.eq("positive")
    q23_zero = q23_st.eq("zero")
    q23_pres = ~q23_na

    routing = pd.Series("incomplete_key", index=out.index, dtype="string")
    routing.loc[complete] = "off_route_other"

    # Intended Q3 == 4 (FALLOW) -> Q23 route (skips Q4-Q22)
    routing.loc[complete & is_fallow & q22_na & q23_pos] = "current_fallow_q3_skip_q23_positive"
    routing.loc[complete & is_fallow & q22_na & q23_zero] = "current_fallow_q3_skip_q23_zero"
    routing.loc[complete & is_fallow & q22_na & q23_na] = "current_fallow_missing_q23"

    # Intended Q3 == 5 (FOREST) -> Q24 route (skips Q4-Q23)
    routing.loc[complete & is_forest & q22_na & q23_na] = "forest_q3_skip"

    # Section 3B continuing plots (already listed in 3A): Q3 and Q22-Q24 unasked
    routing.loc[complete & use_na & q22_na & q23_na & ~q24_pres] = "not_asked_continuing_plot"

    # Non-fallow consistent Q22 -> Q23 / Q24 routes
    non_fallow_asked = complete & ~is_fallow & ~is_forest & ~use_na
    routing.loc[non_fallow_asked & q22_0 & q23_na] = "non_fallow_consistent_never"
    routing.loc[non_fallow_asked & q22_98 & q23_na] = "non_fallow_consistent_unknown"
    routing.loc[non_fallow_asked & q22_yr & q23_pres] = "non_fallow_consistent_year_with_q23"

    # True off-route anomalies (evaluated after consistent routes so they win)
    routing.loc[complete & ~is_fallow & q22_na & q23_pres] = "off_route_non_fallow_q23_without_q22"
    routing.loc[complete & q22_0 & q23_pres] = "off_route_q22_never_with_q23"
    routing.loc[complete & q22_98 & q23_pres] = "off_route_q22_unknown_with_q23"
    routing.loc[complete & q22_yr & q23_na] = "off_route_q22_year_missing_q23"

    out["complete_key"] = complete.to_numpy(dtype=bool)
    out["q22_status"] = q22_st
    out["q23_status"] = q23_st
    out["q24_present"] = q24_pres.to_numpy(dtype=bool)
    out["routing_class"] = routing
    return out


def summarize_fallow_routing(
    classified: pd.DataFrame,
    *,
    prefix: str = "ag3a",
) -> dict:
    """Compute aggregate #2120 fallow counts from :func:`classify_fallow_routing`."""
    use_col = f"{prefix}_03"
    sub = classified.loc[classified["complete_key"]]
    use = pd.to_numeric(sub[use_col], errors="coerce")
    q22_st = sub["q22_status"]
    q23_st = sub["q23_status"]
    q24_pres = sub["q24_present"]

    q22_na = q22_st.eq("missing")
    q23_pres = q23_st.ne("missing")
    q23_pos = q23_st.eq("positive")
    q23_zero = q23_st.eq("zero")
    is_fallow = use.eq(4).fillna(False)

    inc_q23 = int(classified.loc[~classified["complete_key"], "q23_status"].ne("missing").sum())
    routing_counts = {
        str(k): int(v) for k, v in sub["routing_class"].value_counts().sort_index().items()
    }

    return {
        "raw_rows": int(len(classified)),
        "complete_plots": int(len(sub)),
        "incomplete_rows_with_q23": inc_q23,
        "q22_reported": int((~q22_na).sum()),
        "q22_missing": int(q22_na.sum()),
        "q22_never_0": int(q22_st.eq("never_0").sum()),
        "q22_unknown_98": int(q22_st.eq("unknown_98").sum()),
        "q22_year": int(q22_st.eq("year").sum()),
        "q23_reported": int(q23_pres.sum()),
        "q23_without_q22": int((q23_pres & q22_na).sum()),
        "q23_positive_without_q22": int((q23_pos & q22_na).sum()),
        "q23_zero_without_q22": int((q23_zero & q22_na).sum()),
        "q23_without_q22_current_fallow_use4": int((q23_pres & q22_na & is_fallow).sum()),
        "q23_without_q22_non_fallow": int((q23_pres & q22_na & ~is_fallow).sum()),
        "q22_zero_with_q23": int((q22_st.eq("never_0") & q23_pres).sum()),
        "q22_zero_with_positive_q23": int((q22_st.eq("never_0") & q23_pos).sum()),
        "q22_98_with_q23": int((q22_st.eq("unknown_98") & q23_pres).sum()),
        "q22_year_with_q23": int((q22_st.eq("year") & q23_pres).sum()),
        "q22_year_without_q23": int((q22_st.eq("year") & ~q23_pres).sum()),
        "current_fallow_plots": int(is_fallow.sum()),
        "current_fallow_missing_q23": int((is_fallow & ~q23_pres).sum()),
        "forest_plots_skipped": int(sub["routing_class"].eq("forest_q3_skip").sum()),
        "q24_reported": int(q24_pres.sum()),
        "q24_without_q23": int((q24_pres & ~q23_pres).sum()),
        "routing_counts": routing_counts,
    }


def audit_fallow_routing(
    *,
    catalogs: tuple[int, ...] = (2252, 2862, 3455),
) -> dict:
    """Read held Tanzania 3A/3B releases and return aggregate #2120 counts."""
    tz = countries_root() / "Tanzania"
    by_section: dict[tuple[int, str], dict] = {}
    for cat in catalogs:
        if cat not in FALLOW_RELEASES:
            raise ValueError(f"Unsupported fallow catalog {cat!r}")
        rel = FALLOW_RELEASES[cat]
        for sec, path, pfx in (("3A", rel.sec3a_rel, "ag3a"), ("3B", rel.sec3b_rel, "ag3b")):
            cols = [rel.household_col, rel.plot_col, f"{pfx}_03",
                    f"{pfx}_22", f"{pfx}_23", f"{pfx}_24"]
            raw = get_dataframe(
                tz / path, columns=cols, convert_categoricals=False, missing_codes=False
            )
            classified = classify_fallow_routing(
                raw, household_col=rel.household_col, plot_col=rel.plot_col, prefix=pfx
            )
            by_section[(cat, sec)] = summarize_fallow_routing(classified, prefix=pfx)
    return {"by_section": by_section}


def audit_cross_round_fallow_links() -> dict:
    """Audit R2 -> R3 and R3 -> R4 Extended panel plot links for Q23-without-Q22.

    Uses ``upd4_hh_a.dta`` (``UPHI``) for unambiguous household linkage and
    ``AG_SEC_2A`` / ``ag_sec_2a`` ``ag2a_05`` for prior-round plot linkage.
    Returns aggregate counts only (never individual household identifiers).
    """
    tz = countries_root() / "Tanzania"
    upd_a = get_dataframe(
        tz / "2008-15/Data/upd4_hh_a.dta",
        columns=["UPHI", "round", "r_hhid"],
        convert_categoricals=False,
        missing_codes=False,
    )
    r2_3a = get_dataframe(
        tz / "2008-15/Data/NPS-R2/AG_SEC3A.dta",
        columns=["y2_hhid", "plotnum", "ag3a_03", "ag3a_21", "ag3a_22"],
        convert_categoricals=False,
        missing_codes=False,
    )
    r3_3a = get_dataframe(
        tz / "2008-15/Data/NPS-R3/AG_SEC_3A.dta",
        columns=["y3_hhid", "plotnum", "ag3a_03", "ag3a_22", "ag3a_23"],
        convert_categoricals=False,
        missing_codes=False,
    )
    r3_2a = get_dataframe(
        tz / "2008-15/Data/NPS-R3/AG_SEC_2A.dta",
        columns=["y3_hhid", "plotnum", "ag2a_05"],
        convert_categoricals=False,
        missing_codes=False,
    )
    r4e_3a = get_dataframe(
        tz / f"{_EXT_DIR}/ag_sec_3a.DTA",
        columns=["y4_hhid", "plotnum", "ag3a_03", "ag3a_22", "ag3a_23"],
        convert_categoricals=False,
        missing_codes=False,
    )
    r4e_2a = get_dataframe(
        tz / f"{_EXT_DIR}/ag_sec_2a.DTA",
        columns=["y4_hhid", "plotnum", "ag2a_05"],
        convert_categoricals=False,
        missing_codes=False,
    )

    def _unique_hh_link(rnd_curr: int, col_curr: str, rnd_prev: int, col_prev: str) -> pd.DataFrame:
        cur = upd_a.loc[upd_a["round"].eq(rnd_curr), ["UPHI", "r_hhid"]].drop_duplicates()
        cur = cur.rename(columns={"r_hhid": col_curr})
        prv = upd_a.loc[upd_a["round"].eq(rnd_prev), ["UPHI", "r_hhid"]].drop_duplicates()
        prv = prv.rename(columns={"r_hhid": col_prev})
        lnk = cur.merge(prv, on="UPHI", how="inner")[[col_curr, col_prev]].drop_duplicates()
        counts = lnk.groupby(col_curr)[col_prev].nunique()
        return lnk.loc[lnk[col_curr].isin(counts[counts.eq(1)].index)].copy()

    def _clean_keys(frame: pd.DataFrame, hcol: str, pcol: str) -> pd.DataFrame:
        keep = _nonblank_text(frame[hcol]) & _nonblank_text(frame[pcol])
        out = frame.loc[keep].copy()
        out[hcol] = out[hcol].astype("string").str.strip()
        out[pcol] = out[pcol].astype("string").str.strip()
        return out

    def _link_transition(
        curr_3a: pd.DataFrame,
        curr_2a: pd.DataFrame,
        prev_3a: pd.DataFrame,
        hh_link: pd.DataFrame,
        *,
        curr_h: str,
        prev_h: str,
        prev_dur_col: str,
    ) -> dict:
        c3 = _clean_keys(curr_3a, curr_h, "plotnum")
        c2 = _clean_keys(curr_2a, curr_h, "plotnum")
        c2["prev_plotnum"] = c2["ag2a_05"].astype("string").str.strip()
        p3 = _clean_keys(prev_3a, prev_h, "plotnum").rename(
            columns={
                "plotnum": "prev_plotnum",
                "ag3a_03": "prev_use",
                prev_dur_col: "prev_dur",
            }
        )
        merged = (
            c3.merge(c2[[curr_h, "plotnum", "prev_plotnum"]], on=[curr_h, "plotnum"], how="left")
            .merge(hh_link, on=curr_h, how="left")
            .merge(p3[[prev_h, "prev_plotnum", "prev_use", "prev_dur"]],
                   on=[prev_h, "prev_plotnum"], how="left")
        )
        q23_no22 = merged.loc[
            pd.to_numeric(merged["ag3a_22"], errors="coerce").isna()
            & pd.to_numeric(merged["ag3a_23"], errors="coerce").notna()
        ]
        linked = q23_no22.loc[q23_no22["prev_use"].notna()]
        cur_d = pd.to_numeric(linked["ag3a_23"], errors="coerce")
        prv_d = pd.to_numeric(linked["prev_dur"], errors="coerce")
        prev_use = pd.to_numeric(linked["prev_use"], errors="coerce")
        return {
            "q23_without_q22_total": int(len(q23_no22)),
            "linked_to_prior_3a": int(len(linked)),
            "prior_use_cultivated_1": int(prev_use.eq(1).sum()),
            "prior_use_fallow_4": int(prev_use.eq(4).sum()),
            "prior_duration_reported": int(prv_d.notna().sum()),
            "duration_equal_prior": int((cur_d == prv_d).sum()),
            "duration_prior_plus_2": int((cur_d == prv_d + 2).sum()),
            "duration_gt_prior": int((cur_d > prv_d).sum()),
        }

    return {
        "r2_to_r3": _link_transition(
            r3_3a,
            r3_2a,
            r2_3a,
            _unique_hh_link(3, "y3_hhid", 2, "y2_hhid"),
            curr_h="y3_hhid",
            prev_h="y2_hhid",
            prev_dur_col="ag3a_22",
        ),
        "r3_to_r4_ext": _link_transition(
            r4e_3a,
            r4e_2a,
            r3_3a,
            _unique_hh_link(4, "y4_hhid", 3, "y3_hhid"),
            curr_h="y4_hhid",
            prev_h="y3_hhid",
            prev_dur_col="ag3a_23",
        ),
    }
