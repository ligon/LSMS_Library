"""GhanaLSS cover evidence, separate from food measurement (GH #1951).

Run ``audit_ghanalss_visit_status_all_waves()`` only with the held files.
Each wave entry point returns aggregate count bands. Keys, exact cross-tabs
and individual dates stay inside the computation. The inputs and exclusions
are described in ``.coder/ledger/1951-ghanalss-visit-status.md``.

``complete_cover_pending_ruling`` describes source evidence only. No
interview is inferred from a measurement. This module neither calculates
household exposure nor participates in a build or conversion.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd

from lsms_library.countries.GhanaLSS._ import visit_dates
from lsms_library.data_access import get_data_file
from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.recall import recall_records

GHANALSS_WAVES: tuple[str, ...] = (
    "1987-88",
    "1988-89",
    "1991-92",
    "1998-99",
    "2005-06",
    "2012-13",
    "2016-17",
)

# Canonical cover-evidence taxonomy across the 7 held GhanaLSS releases.
WAVE_COVER_SCHEMA_INVENTORY: tuple[dict[str, Any], ...] = (
    {
        "wave": "1987-88",
        "round_label": "GLSS1",
        "evidence_tier": "round_dates_only_no_visit_result",
        "cover_files": ("Data/Y00A.DAT",),
        "dct_files": ("Data/Y00A.DCT",),
        "has_per_visit_result": False,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 2,
        "scheduled_consumption_asks": 1,
        "own_prod_separate_recall": True,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "Y00A dates only. Dwelling and supervisor fields cannot certify a "
            "visit. 12A spending since Round 1 has a fortnight fallback. 12B has no "
            "visit window."
        ),
    },
    {
        "wave": "1988-89",
        "round_label": "GLSS2",
        "evidence_tier": "section_result_only",
        "cover_files": ("Data/Y00A.DAT", "Data/Y00B.DAT", "Data/Y00C.DAT"),
        "dct_files": ("Data/Y00A.DCT", "Data/Y00B.DCT", "Data/Y00C.DCT"),
        "has_per_visit_result": False,
        "has_per_visit_date": True,
        "has_section_result": True,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 2,
        "scheduled_consumption_asks": 1,
        "own_prod_separate_recall": True,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "Y00B carries first and check-up results by section. Y00A dates and "
            "Y00C presence are separate. 12B has no visit window."
        ),
    },
    {
        "wave": "1991-92",
        "round_label": "GLSS3",
        "evidence_tier": "per_visit_wide_partial_result_stratified",
        "cover_files": ("Data/S0A.DTA", "Data/S0B.DTA", "Data/POV_GH.DTA"),
        "dct_files": (),
        "has_per_visit_result": True,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": True,
        "scheduled_contacts": None,
        "scheduled_consumption_asks": None,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "S0B holds primary and check-up results. Keep the ten possible asks "
            "separate by POV_GH locality and contact band. No protocol inferred "
            "from empty boxes."
        ),
    },
    {
        "wave": "1998-99",
        "round_label": "GLSS4",
        "evidence_tier": "per_visit_long_shifted_dual_grid",
        "cover_files": ("Data/SEC0A.DTA", "Data/SEC0B.DTA", "Data/SEC0C.DTA"),
        "dct_files": (),
        "has_per_visit_result": True,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 7,
        "scheduled_consumption_asks": 6,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "config-comment",
        "notes": (
            "SEC0A anchors intake. SEC0C covers contacts 1 to 3. SEC0B has mixed "
            "numbering. Compare only unambiguous common events."
        ),
    },
    {
        "wave": "2005-06",
        "round_label": "GLSS5",
        "evidence_tier": "per_visit_long_partb_grid",
        "cover_files": (
            "Data/parta/sec0.dta",
            "Data/partb/secb0.dta",
            "Data/partb/secb1.dta",
            "Data/partb/secb2.dta",
        ),
        "dct_files": (),
        "has_per_visit_result": True,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 11,
        "scheduled_consumption_asks": 10,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "Eleven contacts and ten asks. B1 describes interviewer visits. B2 "
            "carries primary and check-up results."
        ),
    },
    {
        "wave": "2012-13",
        "round_label": "GLSS6",
        "evidence_tier": "per_visit_long_partb_and_parta_grid",
        "cover_files": (
            "Data/PARTA/SEC0.dta",
            "Data/PARTA/SECA01.dta",
            "Data/PARTA/SECA04.dta",
            "Data/PARTA/g6loc_edt.dta",
            "Data/PARTB/secb0.dta",
            "Data/PARTB/secb1.dta",
            "Data/PARTB/secb2.dta",
        ),
        "dct_files": (),
        "has_per_visit_result": True,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 7,
        "scheduled_consumption_asks": 6,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "config-comment",
        "notes": (
            "B2 covers contacts 1 to 7. Other sheets include repeated numbers and "
            "extra contacts outside their protocol ranges."
        ),
    },
    {
        "wave": "2016-17",
        "round_label": "GLSS7",
        "evidence_tier": "hh_binary_summary_only",
        "cover_files": ("Data/g7sec0.dta",),
        "dct_files": (),
        "has_per_visit_result": False,
        "has_per_visit_date": False,
        "has_section_result": False,
        "has_hh_final_status": True,
        "stratified_schedule": False,
        "scheduled_contacts": 7,
        "scheduled_consumption_asks": 6,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "Intake and a household summary only. Separate expenditure, physical "
            "purchase quantity and own production."
        ),
    },
)

def wave_cover_schema_inventory() -> pd.DataFrame:
    """Return the static 7-wave cover-evidence schema inventory as a DataFrame."""
    return pd.DataFrame(WAVE_COVER_SCHEMA_INVENTORY)


def _read_dct_variable_names(wave: str, rel_path: str) -> list[str]:
    """Read variable names from an ASCII ``.DCT`` file using sanctioned ``get_data_file``."""
    path = get_data_file(str(countries_root() / "GhanaLSS" / wave / rel_path))
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    names: list[str] = []
    in_vars = False
    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.lower() == "variables":
            in_vars = True
            continue
        if in_vars:
            tokens = stripped.split()
            if len(tokens) >= 4:
                names.append(tokens[3])
    return names


def _band(n: int) -> str:
    """One significant digit, pooling all positive counts below 100."""
    if n == 0:
        return "none"
    if n < 100:
        return "under 100"
    width = 10 ** (len(str(n)) - 1)
    low = n // width * width
    return f"{low}–{low + width - 1}"


def _release(report):
    """Reject unintended scalars, including counts promoted to floats."""
    if isinstance(report, dict):
        out = {}
        for key, value in report.items():
            if key == "positive_median_days":
                if value is not None and not (isinstance(value, float) and np.isfinite(value)):
                    raise TypeError("Invalid aggregate gap median")
                out[key] = value
            else:
                out[key] = _release(value)
        return out
    if isinstance(report, (int, np.integer)) and report >= 0:
        return _band(int(report))
    raise TypeError("Unexpected value in aggregate cover report")


def _counts(s):
    return {str(key): int(n) for key, n in s.value_counts().items() if n}


def _fmt_id_col(series, width=0):
    # Use the canonical formatter once per distinct source value.
    codes, unique = pd.factorize(series)
    lookup = [format_id(v, zeropadding=width) for v in unique] + [None]
    values = np.asarray(lookup, dtype=object)[codes]
    return pd.Series(values, index=series.index, dtype="string")


def _ids(df, wave):
    if wave in ("1991-92", "1998-99", "2016-17"):
        cluster = _fmt_id_col(df["clust"])
        number = _fmt_id_col(df["nh"], 2)
        sep = "/" if wave == "2016-17" else ""
        if not sep and number.str.len().gt(2).any():
            raise ValueError("Ambiguous household number width")
        i = cluster + sep + number
    else:
        key = "hhid" if wave == "2005-06" else "HID" if "HID" in df else "hid"
        # GLSS6 has an already-composed string identifier.
        if wave == "2012-13":
            i = df[key].astype("string").str.strip().replace({"": pd.NA, ".": pd.NA})
        else:
            i = _fmt_id_col(df[key])
    if i.isna().any():
        raise ValueError("Unkeyed records prevent household reconciliation")
    return i


def _read(wave, path):
    location = str(countries_root() / "GhanaLSS" / wave / path)
    kwargs = {"convert_categoricals": False} if path.lower().endswith(".dta") else {}
    frame = get_dataframe(location, **kwargs)
    fields = {"i": _ids(frame, wave)}
    if wave == "2012-13" and path == _FOOD_FILES[wave][1]:
        # GLSS6 selects on the Stata screener label and numeric foodcd.
        # Decoding all categoricals loses the item key (GH #2793).
        screen = get_dataframe(location, categories_only=True).get("s8hq1", {})
        if "yes" not in screen.values():
            raise ValueError("GLSS6 s8hq1 dictionary lacks the affirmative label")
        fields["s8hq1"] = frame["s8hq1"].map(screen)
    return frame.assign(**fields)


def _parse_dmy(df, day, month, year, *, short=False):
    """Accept integral, complete Gregorian dates only. Never impute a component."""
    d, m, y = [pd.to_numeric(df[col], errors="coerce") for col in (day, month, year)]
    if short:
        y = y.mask(y.between(1, 99), y + 1900)
    ok = d.between(1, 31) & m.between(1, 12) & y.between(1900, 2099)
    parts = {"year": y, "month": m, "day": d}
    for v in parts.values():
        ok &= v.eq(v.round())
    return pd.to_datetime({k: v.where(ok) for k, v in parts.items()}, errors="coerce")


def _universe(*keys):
    i = pd.concat(keys, ignore_index=True).astype("string")
    if i.isna().any() or i.str.strip().eq("").any():
        raise ValueError("Unkeyed records prevent household reconciliation")
    return pd.Index(i.unique(), name="i").sort_values()


def _grid(households, visits):
    return pd.MultiIndex.from_product([households, visits], names=["i", "visit"])


def _blank(s):
    missing = s.isna()
    if not pd.api.types.is_numeric_dtype(s):
        missing |= s.astype("string").str.strip().isin(["", "."])
    return missing


def _result(s, third=None):
    labels = {1: "complete", 2: "partial"}
    if third is not None:
        labels[3] = third
    raw = pd.to_numeric(s, errors="coerce")
    return raw.map(labels).fillna("unknown").mask(_blank(s), "blank")


def _household_status(i, status, households):
    """Distinguish absent rows, present unknowns and repeated/conflicting pages."""
    raw = pd.DataFrame({"i": i, "status": status.astype("string").fillna("unknown")})
    g = raw.groupby("i")["status"]
    # Singleton only. Never index a deduplicated frame by the full original key.
    single = raw.loc[~raw["i"].duplicated(keep=False)].set_index("i")["status"]
    out = single.reindex(households).fillna("no_page")
    out.loc[g.size().loc[lambda x: x > 1].index] = "duplicate_agree"
    out.loc[g.nunique().loc[lambda x: x > 1].index] = "duplicate_conflict"
    return out


def _gaps(gap):
    """All unambiguous adjacent pairs, with direction and exclusions explicit."""
    positive = gap.loc[gap > 0]
    return {
        "pairs": int(gap.notna().sum()),
        "excluded_pairs": int(gap.isna().sum()),
        "same_day": int(gap.eq(0).sum()),
        "reversed": int(gap.lt(0).sum()),
        "positive": int(len(positive)),
        "positive_median_days": float(positive.median()) if len(positive) >= 100 else None,
        "exactly_five_days": int(gap.eq(5).sum()),
    }


@dataclass
class _Page:
    slots: pd.DataFrame
    problems: pd.DataFrame
    report: dict


def _duplicates(rows, keys):
    """Compare all source responses, including unparseable and missing codes."""
    grouped = rows.groupby(keys, dropna=False, observed=True)
    duplicate = grouped.size().gt(1)
    different = grouped[["result", "date", "check"]].nunique(dropna=False).gt(1).any(axis=1)
    return {"agree": int((duplicate & ~different).sum()), "conflict": int(different.sum())}


def _page(records, households, visits, *, third=None, raw_visits=None):
    """Project one sheet onto the scheduled grid, retaining every exception.

    ``reported`` is the printed/code field. ``visit`` can be a separate
    chronology assignment. Invalid codes, failed assignments and duplicates
    prevent a clean comparison even if a full set of other slots survives.
    """
    grid = _grid(households, visits)
    if records["i"].isna().any() or not records["i"].isin(households).all():
        raise ValueError("Cover key outside household universe")
    has_result = "result" in records
    rows = records.copy()
    if "reported" not in rows:
        rows["reported"] = rows["visit"]
    for col in ("result", "check"):
        if col not in rows:
            rows[col] = np.nan
    allowed = visits if raw_visits is None else raw_visits
    outside = ~rows["reported"].isin(allowed)
    unresolved = ~rows["visit"].isin(visits)
    raw_dup = rows.duplicated(["i", "reported"], keep=False)
    dup = rows.duplicated(["i", "visit"], keep=False) & ~unresolved
    not_unique = raw_dup | dup
    bad_day = rows["date"].notna() & rows.duplicated(["i", "date"], keep=False)
    rows["state"] = _result(rows["result"], third) if has_result else "date_only"
    rows["followup"] = _result(rows["check"])
    rows["linked"] = ~(outside | unresolved | not_unique | bad_day)
    usable = rows.loc[~unresolved]
    one = rows.loc[~(unresolved | dup)].set_index(["i", "visit"])
    slots = one[["date", "state", "followup", "linked"]].reindex(grid)
    present = grid.get_level_values("i").isin(rows["i"])
    slots["state"] = slots["state"].fillna("missing_slot").mask(~present, "no_page")
    duplicated = pd.MultiIndex.from_frame(rows.loc[dup, ["i", "visit"]])
    slots.loc[slots.index.isin(duplicated), "state"] = "duplicate"
    slots["linked"] = slots["linked"].eq(True) & slots["date"].notna()
    # A tied day is ambiguous for event matching. Keep its zero step in
    # the descriptive gap audit where both numbered records are unique.
    reliable_number = ~(outside | unresolved | not_unique)
    unique_day = rows.loc[reliable_number].set_index(["i", "visit"])["date"].reindex(grid)
    gap = unique_day.groupby(level="i").diff().dt.days
    gap = gap.loc[gap.index.get_level_values("visit") != visits[0]]
    complete = slots["state"].eq("complete" if has_result else "date_only")
    problems = pd.DataFrame(index=households)
    for key, flag in {
        "no_page": ~households.isin(rows["i"]),
        "unexpected_or_null_number": households.isin(rows.loc[outside, "i"]),
        "unplaced": households.isin(rows.loc[unresolved, "i"]),
        "duplicate": households.isin(rows.loc[not_unique, "i"]),
        "repeated_date": households.isin(rows.loc[bad_day, "i"]),
        "missing_or_unlinked_date": ~slots["linked"].groupby(level="i").all(),
        "nonincreasing": gap.le(0).groupby(level="i").any(),
    }.items():
        problems[key] = flag
    if has_result:
        problems["incomplete_primary"] = ~complete.groupby(level="i").all()
        problems["unclear_checkup"] = households.isin(
            rows.loc[rows["followup"].isin(["unknown", "partial"]), "i"]
        )

    report = {
        "rows": len(rows),
        "households": rows["i"].nunique(),
        "unexpected_or_null_rows": int(outside.sum()),
        "unplaced_rows": int(unresolved.sum()),
        "duplicate_reported": _duplicates(rows, ["i", "reported"]),
        "duplicate_assigned": _duplicates(usable, ["i", "visit"]),
        "slot_states": _counts(slots["state"]),
        "household_flags": problems.sum().to_dict(),
        "adjacent_gaps": _gaps(gap),
    }
    if has_result:
        report["primary_all_rows"] = _counts(rows["state"])
        report["checkup_all_rows"] = _counts(rows["followup"])
        report["primary_by_checkup"] = _counts(rows["state"] + "/" + rows["followup"])
    return _Page(slots, problems, report)


def _overlap(a, b, *, results=False):
    """Compare only unique dates on the same identified calendar event."""
    overlap = a.slots.join(b.slots, how="inner", lsuffix="_a", rsuffix="_b")
    both = overlap["linked_a"] & overlap["linked_b"]
    same = both & overlap["date_a"].eq(overlap["date_b"])
    state = pd.Series("unresolved", index=overlap.index)
    state.loc[both & ~same] = "different_dates"
    state.loc[same] = "same_date"
    good = same
    if results:
        known = ("complete", "partial", "discontinued", "not_applicable")
        compare = same & overlap["state_a"].isin(known) & overlap["state_b"].isin(known)
        agree = overlap["state_a"].eq(overlap["state_b"])
        state.loc[same & ~compare] = "unknown_result"
        state.loc[compare & agree] = "result_agree"
        state.loc[compare & ~agree] = "result_conflict"
        good = compare & agree
    return _counts(state), ~good.groupby(level="i").all()


@dataclass
class _Measurement:
    # Per-slot source cell counts, never the amount or the household total.
    cells: pd.DataFrame
    late_rows: pd.Series


def _measurement(df, columns):
    """Compact wide source answers before crossing with the cover.

    Preserve blank and zero as different observations. Grouping here counts
    answer states, never sums monetary or physical quantities. See ledger §5.
    """
    codes, ids = pd.factorize(df["i"])
    if (codes < 0).any():
        raise ValueError("Unkeyed measurements prevent household reconciliation")
    n = len(ids)
    parts = []
    late = np.zeros(len(df), dtype=bool)
    if len(set(columns.values())) != len(columns):
        raise ValueError("Expected one response column per visit")
    for col, visit in columns.items():
        raw = df[col]
        numeric = pd.to_numeric(raw, errors="coerce").to_numpy(dtype=float, na_value=np.nan)
        blank = _blank(raw).to_numpy(bool)
        # GLSS3 large numeric missing markers. Same cutoff as #1083's
        # independent diagnostic. Keep a separate marker count on all waves.
        finite = np.isfinite(numeric)
        marker = finite & (numeric >= 1e90)
        valid = finite & ~marker & ~blank
        positive = valid & (numeric > 0)
        if visit > 8:
            late |= positive
        states = {
            "blank": blank,
            "positive": positive,
            "zero": valid & (numeric == 0),
            "negative": valid & (numeric < 0),
            "marker": marker,
            "invalid": ~finite & ~blank,
        }
        counts = {k: np.bincount(codes[v], minlength=n) for k, v in states.items()}
        counts["rows"] = np.bincount(codes, minlength=n)
        parts.append(pd.DataFrame(counts, index=_grid(ids, [visit])))
    positive_rows = pd.Series(np.bincount(codes[late], minlength=n), index=ids)
    return _Measurement(pd.concat(parts), positive_rows)


def _food_selection(wave, frame, *, purchases):
    """Use the wave table's actual lookup axis, before unit and price rules."""
    early = wave in GHANALSS_WAVES[:2]
    glss6_own = wave == "2012-13" and not purchases
    if early:
        source, key = "FOODCD", "Code_12A" if purchases else "Code_12B"
    elif wave in ("1991-92", "1998-99"):
        source, key = ("fdexpcd", "Code_9b") if purchases else ("homagrcd", "Code_8h")
    elif purchases:
        source, key = "freqcd", "Code_9b"
    else:
        source, key = "foodcd", "Code_8h"
    fn = countries_root() / "GhanaLSS" / wave / "_" / "categorical_mapping.org"
    labels = df_from_orgfile(fn, name="harmonize_food",
                             encoding=None if glss6_own else "ISO-8859-1")
    if glss6_own:
        # The shared table also contains 9B-only entries. Validate the 8H
        # keys before mapping. format_id would truncate fractional codes.
        labels = labels.dropna(subset=[key])
        item = pd.to_numeric(labels[key], errors="coerce")
        raw = pd.to_numeric(frame[source], errors="coerce")
    else:
        item = _fmt_id_col(labels[key])
        raw = _fmt_id_col(frame[source])
    food = labels["Preferred Label"].astype("string").str.strip().fillna("").ne("")
    if glss6_own and (item.empty or item.isna().any() or not item.mod(1).eq(0).all()
                      or not food.all()):
        raise ValueError("GLSS6 requires integer Code_8h keys with preferred labels")
    valid = item.notna() & item.ne("")
    selection = pd.Series(food.loc[valid].to_numpy(bool), index=item.loc[valid])
    if not selection.index.is_unique:
        raise ValueError("Ambiguous food lookup in wave configuration")
    mapped = raw.map(selection)
    selected = mapped.eq(True)
    screen = pd.Series(True, index=frame.index)
    if not purchases and not early and wave != "1991-92":
        q = frame["s8hq1"]
        if wave == "2016-17":
            screen = q.ne(2) | q.isna()  # explicit No only, keep blank
        else:
            screen = q.eq("yes" if glss6_own else 1).fillna(False)
    if glss6_own and (screen & ~selected).any():
        raise ValueError("GLSS6 affirmative foodcd missing from Code_8h")
    return {
        "food_selected": selected & screen,
        "known_blank_label": mapped.eq(False),
        "unknown_item": mapped.isna() & screen,
        "unknown_item_screen_excluded": mapped.isna() & ~screen,
        "screen_excluded": selected & ~screen,
    }


_FOOD_FILES = {
    "1987-88": ("Data/Y12A.DAT", "Data/Y12B.DAT"),
    "1988-89": ("Data/Y12A.DAT", "Data/Y12B.DAT"),
    "1991-92": ("Data/S9B.DTA", "Data/S8H.DTA"),
    "1998-99": ("Data/SEC9B.DTA", "Data/SEC8H.DTA"),
    "2005-06": ("Data/partb/sec9b.dta", "Data/partb/sec8h.dta"),
    "2012-13": ("Data/PARTB/sec9b.dta", "Data/PARTB/sec8h.dta"),
    "2016-17": ("Data/g7sec9b_small.dta", "Data/g7sec8h.dta"),
}


def _source_measurements(wave, visits):
    """Inventory the entire module before food item and screener selection."""
    readings = {}
    selection = {}
    for source, path in zip(("purchase", "own"), _FOOD_FILES[wave]):
        purchase = source == "purchase"
        df = _read(wave, path)
        choose = _food_selection(wave, df, purchases=purchase)
        selection[source] = {k: int(mask.sum()) for k, mask in choose.items()}
        selection[source]["module_rows"] = len(df)
        if wave in GHANALSS_WAVES[:2]:
            fields = ({"purchase_expenditure": {"CFOODBLV": 1}} if purchase
                      else {"own_value_per_occasion": {"VFOODCPD": 1}})
        elif purchase:
            suffix = "a" if wave == "2016-17" else ""
            fields = {"purchase_expenditure": {f"s9bq{v-1}{suffix}": v for v in visits}}
            if suffix:
                fields["purchase_quantity"] = {f"s9bq{v-1}b": v for v in visits}
        else:
            suffix = "q" if wave == "2016-17" else ""
            fields = {"own_quantity": {f"s8hq{v+1}{suffix}": v for v in visits}}

        # The set of source fields is fixed by the questionnaires. New,
        # unexplained numbered columns must be reviewed before comparing.
        if wave not in GHANALSS_WAVES[:2]:
            observed = _measurement_columns(df, wave, purchase)
            if observed != set().union(*fields.values()):
                raise ValueError("Unexpected questionnaire grid in a source module")
        for name, columns in fields.items():
            readings["module_" + name] = _measurement(df, columns)
            readings["food_" + name] = _measurement(df.loc[choose["food_selected"]], columns)
            if choose["unknown_item"].any():
                readings["unmapped_" + name] = _measurement(
                    df.loc[choose["unknown_item"]], columns
                )
            if purchase and wave in GHANALSS_WAVES[4:]:
                readings["nonfood_" + name] = _measurement(
                    df.loc[choose["known_blank_label"]], columns
                )
            elif not purchase and wave in GHANALSS_WAVES[3:]:
                readings["screen_excluded_" + name] = _measurement(
                    df.loc[choose["screen_excluded"]], columns
                )
    return readings, selection


def _measurement_columns(df, wave, purchases):
    """Check the numbered answer stems separately from units, prices and gates."""
    if wave == "2016-17":
        pattern = r"s9bq\d+[ab]" if purchases else r"s8hq\d+q"
    elif purchases:
        pattern = r"s9bq\d+"
    else:
        # The first two stems are the screener and months. The last two
        # are the common unit and price for this item.
        unit = 13 if wave in ("1991-92", "2005-06") else 9
        pattern = r"s8hq\d+"
        excluded = {f"s8hq{k}" for k in (1, 2, unit, unit + 1)}
        return set(df.filter(regex=f"^{pattern}$").columns) - excluded
    return set(df.filter(regex=f"^{pattern}$").columns)


def _observed(cells):
    """Nonexclusive flags. One item may be zero while another was positive."""
    present = cells["rows"].gt(0)
    out = pd.DataFrame({
        "no_source_row": ~present,
        "all_blank": present & cells["blank"].eq(cells["rows"]),
    })
    for name in ("zero", "positive", "negative", "invalid", "marker"):
        out[name] = cells[name].gt(0)
    out["only_zero_among_reported"] = out["zero"] & (
        cells["zero"] + cells["blank"]
    ).eq(cells["rows"])
    return out


def _cross(states, flags):
    frame = flags.assign(total=True)
    groups = frame.groupby(states, observed=True).sum()
    return groups.to_dict(orient="index")


def _compare(readings, households, visits, *, pages=None, summaries=None, strata=None):
    """Cross coverage and response states. Never expose a keyed frame."""
    report = {}
    outside = pd.Series(False, index=households)
    grid = _grid(households, visits)
    for name, measurement in readings.items():
        raw = measurement.cells
        unlinked = raw.loc[~raw.index.isin(grid)]
        off_ids = unlinked.index.get_level_values("i")
        if not off_ids.isin(households).all():
            raise ValueError("Measurement outside household universe")
        outside |= households.isin(off_ids)
        cells = raw.reindex(grid, fill_value=0)
        flags = _observed(cells)
        result = {
            "source_cells": raw.sum().to_dict(),
            "outside_calendar_cells": unlinked.sum().to_dict(),
            "slots": flags.assign(total=True).sum().to_dict(),
        }
        if pages:
            for label, page in pages.items():
                x = page.slots.loc[grid]
                states = x["state"] + np.where(x["linked"], "_dated", "_unlinked")
                if strata is not None:
                    local = strata.reindex(grid.get_level_values("i"))
                    interval = np.where(grid.get_level_values("visit") > 8, "late", "early")
                    states = local.to_numpy() + "/" + interval + "/" + states
                result[label] = _cross(states, flags)
        if summaries:
            per_hh = _observed(cells.groupby(level="i").sum())
            per_hh["positive_all_asks"] = flags["positive"].groupby(level="i").all()
            for label, status in summaries.items():
                result[label] = _cross(status, per_hh)
        report[name] = result
    return report, outside


def _gather(wave, visits, *pages):
    readings, selection = _source_measurements(wave, visits)
    i = _universe(*(page["i"] for page in pages),
                  *(pd.Series(m.cells.index.get_level_values("i").unique())
                    for m in readings.values()))
    return i, readings, {"source_rows": selection, "households": len(i)}


def _wave(wave, report):
    schema = WAVE_COVER_SCHEMA_INVENTORY[GHANALSS_WAVES.index(wave)]
    return {
        "wave": wave,
        "evidence_tier": schema["evidence_tier"],
        **_release(report),
    }


def _withhold(readings, households, reason):
    return {
        name: {("withhold_nonrecall" if "per_occasion" in name else reason): len(households)}
        for name in readings if name.startswith("food_")
    }


def _round_status(first, second):
    gap = (second - first).dt.days
    status = pd.Series("both_missing_or_invalid", index=first.index)
    status.loc[first.notna() & second.isna()] = "no_second"
    status.loc[first.isna() & second.notna()] = "no_first"
    status.loc[gap.eq(0)] = "same_day"
    status.loc[gap.lt(0)] = "reversed"
    status.loc[gap.gt(0)] = "outside_fortnight_band"
    status.loc[gap.between(7, 21)] = "ordered_in_band"
    return status


def _early(wave):
    """Y00A intervals and Y00B results are different household-level axes."""
    spec = WAVE_COVER_SCHEMA_INVENTORY[GHANALSS_WAVES.index(wave)]
    pages = {}
    for data, dictionary in zip(spec["cover_files"], spec["dct_files"], strict=True):
        names = _read_dct_variable_names(wave, dictionary)
        source = _read(wave, data)
        if not names or "HID" not in names:
            raise ValueError("Incomplete household cover dictionary")
        pages[data] = source
    a = pages["Data/Y00A.DAT"]
    hh, readings, report = _gather(wave, [1], *pages.values())
    report["page_households"] = {name: page["i"].nunique() for name, page in pages.items()}
    first = _parse_dmy(a, "DAY1", "MO1", "YR1", short=True)
    second = _parse_dmy(a, "DAY2", "MO2", "YR2", short=True)
    unique = ~a["i"].duplicated(keep=False)
    report["round_gap"] = _gaps((second - first).dt.days.loc[unique])
    axes = {"round_interval": _household_status(a["i"], _round_status(first, second), hh)}
    if wave == "1988-89":
        b = pages["Data/Y00B.DAT"]
        section = b.loc[pd.to_numeric(b["SECTION"], errors="coerce").eq(12)]
        primary = _result(section["RESULT1"], "not_applicable")
        check = _result(section["RESULT2"])
        axes["section12"] = _household_status(section["i"], primary, hh)
        axes["section12_checkup"] = _household_status(section["i"], check, hh)
        report["section_by_round"] = _counts(axes["section12"] + "/" + axes["round_interval"])
        for n, state in ((1, primary), (2, check)):
            d = _parse_dmy(section, f"DAY{n}", f"MO{n}", f"YR{n}", short=True)
            report[f"section_result{n}_date"] = _counts(
                state + np.where(d.notna(), "_dated", "_undated")
            )
        report["section_by_checkup"] = _counts(axes["section12"] + "/" + axes["section12_checkup"])
        report["section12_page_households"] = section["i"].nunique()
        c = pages["Data/Y00C.DAT"]
        report["y00c_without_y00a"] = int(c.loc[~c["i"].isin(a["i"]), "i"].nunique())
        report["y00a_without_y00c"] = int(a.loc[~a["i"].isin(c["i"]), "i"].nunique())
    report["household_evidence"] = {k: _counts(v) for k, v in axes.items()}
    report["measurements"], _ = _compare(readings, hh, [1], summaries=axes)
    report["dispositions"] = _withhold(readings, hh, "withhold_no_visit_result")
    return _wave(wave, report)


def audit_wave_1987_88():
    return _early("1987-88")


def audit_wave_1988_89():
    return _early("1988-89")


def audit_wave_2016_17():
    wave = "2016-17"
    visits = range(2, 8)
    s0 = _read(wave, "Data/g7sec0.dta")
    hh, readings, report = _gather(wave, visits, s0)
    day = _parse_dmy(s0, "ddate", "mdate", "ydate")
    raw = s0["hhstatus"]
    status = raw.map({1: "all_visits", 0: "not_all_visits"}).fillna("unknown")
    state = _household_status(s0["i"], status.mask(raw.isna(), "blank"), hh)
    report["undated_intake_rows"] = int(day.isna().sum())
    report["household_status"] = _counts(state)
    report["measurements"], _ = _compare(readings, hh, visits, summaries={"hhstatus": state})
    report["dispositions"] = _withhold(readings, hh, "withhold_no_visit_result")
    return _wave(wave, report)


def _late_evidence(readings, locality):
    """Contrast #1083's source-row grain with the #1951 household-visit grain."""
    result = {}
    for name, measurement in readings.items():
        cells = measurement.cells
        late = cells.loc[cells.index.get_level_values("visit") > 8]
        result[name] = {}
        for group, members in locality.groupby(locality):
            slots = late.loc[late.index.get_level_values("i").isin(members.index)]
            pos = slots["positive"].gt(0)
            result[name][group] = {
                "positive_rows": int(measurement.late_rows.reindex(members.index).sum()),
                "positive_cells": int(slots["positive"].sum()),
                "positive_slots": int(pos.sum()),
                "positive_households": int(slots.loc[pos].index.get_level_values("i").nunique()),
                "marker_cells": int(slots["marker"].sum()),
            }
    return result


def _date_patterns(pov, s0b, page, locality):
    """Profile observed dates by actual cluster. No imputed protocol assignment."""
    in_urban = pov.loc[pov["i"].isin(locality.index[locality.eq("urban")])]
    mapping = in_urban.set_index("i")["clust"]
    dates = page.slots["date"].where(page.slots["linked"]).unstack("visit")
    late = dates.loc[:, 9:11].notna().any(axis=1)
    pattern = pd.Series("no_grid", index=mapping.index)
    pattern.loc[pattern.index.isin(s0b["i"])] = "no_valid_late_date"
    pattern.loc[pattern.index.isin(late.index[late])] = "late_date_seen"
    # A cluster with no S0B rows carries no date evidence at all.
    cluster = pattern.map({"no_grid": 0, "no_valid_late_date": 1, "late_date_seen": 2})
    cluster = cluster.groupby(mapping).max().map(
        {0: "no_grid", 1: "no_valid_late_date", 2: "late_date_seen"}
    )
    hh_pattern = locality.copy()
    hh_pattern.loc[mapping.index] = "urban_" + mapping.map(cluster)
    step = dates.loc[:, 1:8].diff(axis=1)
    gaps = {}
    for group, members in hh_pattern.groupby(hh_pattern):
        adjacent = step.loc[members.index, 2:8]
        gaps[group] = _gaps(pd.Series(adjacent.to_numpy().ravel()).dt.days)
    return {"urban_cluster_pattern": _counts(cluster), "early_adjacent_gaps": gaps}


def audit_wave_1991_92():
    """Nominal GLSS3 locality splits, never a date-derived stratum (#1083)."""
    wave = "1991-92"
    a = _read(wave, "Data/S0A.DTA")
    b = _read(wave, "Data/S0B.DTA")
    pov = _read(wave, "Data/POV_GH.DTA")
    visits = range(2, 12)
    hh, readings, report = _gather(wave, visits, a, b, pov)
    loc = pov["loc2"].map({1: "urban", 2: "rural"})
    locality = _household_status(pov["i"], loc, hh)
    report["locality"] = _counts(locality)
    report["s0a_without_pov"] = int(a.loc[~a["i"].isin(pov["i"]), "i"].nunique())
    report["s0a_without_s0b"] = int(a.loc[~a["i"].isin(b["i"]), "i"].nunique())
    report["page_households"] = {"S0A": a["i"].nunique(), "POV_GH": pov["i"].nunique()}
    a_date = _parse_dmy(a, "dd", "mm", "yy", short=True)
    intake = _page(pd.DataFrame({"i": a["i"], "visit": 1, "date": a_date}), hh, [1])
    records = pd.concat([
        pd.DataFrame({
            "i": b["i"], "visit": v, "result": b[f"vr{v}"], "check": b[f"cr{v}"],
            "date": _parse_dmy(b, f"vd{v}", f"vm{v}", f"vy{v}", short=True),
        })
        for v in range(1, 12)
    ], ignore_index=True)
    full = _page(records, hh, range(1, 12), third="not_applicable")
    report["s0b_possible_boxes"] = full.report
    report["s0a_s0b_intake"], _ = _overlap(intake, full)
    report["date_patterns"] = _date_patterns(pov, b, full, locality)
    report["late_slots_by_locality"] = _late_evidence(readings, locality)
    report["measurements"], _ = _compare(
        readings, hh, visits, pages={"s0b_by_locality": full}, strata=locality
    )
    report["dispositions"] = _withhold(readings, hh, "withhold_stratified_protocol")
    return _wave(wave, report)


def _numbering(reported, households):
    """Exact raw GLSS4 sets. Endpoints alone are insufficient."""
    labels = pd.Series("no_page", index=households)
    groups = reported.groupby("i")["reported"]
    size = groups.size()
    unique = groups.nunique()
    labels.loc[size.index] = "other_or_incomplete"
    for start, name in ((1, "exact_1_to_6"), (2, "exact_2_to_7")):
        in_range = reported["reported"].isin(range(start, start + 6))
        exact = size.eq(6) & unique.eq(6) & in_range.groupby(reported["i"]).all()
        labels.loc[exact.index[exact]] = name
    return labels


def _number_agreement(rows, households, shift=None):
    expected = rows["reported"]
    if shift is not None:
        expected = expected + rows["i"].map(shift)
    agree = rows["visit"].eq(expected).fillna(False)
    return ~agree.groupby(rows["i"]).all().reindex(households, fill_value=False)


def _anchored(raw, filename, *, number=None, result=None, check=None):
    """Use the existing all-input chronology, including unresolved rows."""
    df = raw.loc[raw["source"].eq(filename)]
    rows = pd.DataFrame({
        "i": df["i"],
        "visit": df["assigned_visit"],
        "reported": df[number] if number else 1,
        "date": df["parsed_date"],
    })
    if result:
        rows["result"] = df[result]
        rows["check"] = df[check]
    return rows


def _assess(pages, comparisons, flags, readings, hh, visits, primary, report, *, extra=None):
    """No clean evidence unless the full independent record agrees.

    Each source can veto a clean cover. Counts of reasons can overlap. A
    positive measurement never supplies an interview or resolves a status.
    """
    report["pages"] = {k: p.report for k, p in pages.items()}
    problems = {name: p.problems.any(axis=1) for name, p in pages.items()}
    problems.update(flags)
    overlap = {}
    for left, right, results in comparisons:
        label = left + "_" + right
        overlap[label], problems[label] = _overlap(
            pages[left], pages[right], results=results
        )
    report["overlap"] = overlap
    axes = {primary: pages[primary]}
    if extra is not None:
        axes.update(extra)
    report["measurements"], problems["unexpected_measurement"] = _compare(
        readings, hh, visits, pages=axes
    )
    flags_by_hh = pd.DataFrame(problems, index=hh)
    if flags_by_hh.isna().any().any():
        raise ValueError("Incomplete coverage diagnostics")
    # GLSS6 mixes nullable and plain bools. Their combined sum can be a
    # float Series. Keep counts integral before applying the release bands.
    report["household_blockers"] = flags_by_hh.astype(bool).sum().to_dict()
    blocked = flags_by_hh.any(axis=1)
    counts = {
        "withhold_unresolved_cover": int(blocked.sum()),
        "complete_cover_pending_ruling": int((~blocked).sum()),
    }
    report["dispositions"] = {
        name: counts.copy() for name in readings if name.startswith("food_")
    }
    return report


def _glss4(raw, hh, readings, report):
    visits = range(2, 8)
    a = _anchored(raw, "SEC0A.DTA")
    b = _anchored(raw, "SEC0B.DTA", number="visitcd", result="s0result", check="s0rsltck")
    c = _anchored(raw, "SEC0C.DTA", number="visitcd", result="s0result", check="s0chkrst")
    pattern = _numbering(b, hh)
    shift = pattern.map({"exact_1_to_6": 1, "exact_2_to_7": 0})
    report["b_reported_numbering"] = _counts(pattern)
    report["only_c"] = int((hh.isin(c["i"]) & ~hh.isin(a["i"]) & ~hh.isin(b["i"])).sum())
    report["a_without_b"] = int((hh.isin(a["i"]) & ~hh.isin(b["i"])).sum())
    report["b_without_a"] = int((hh.isin(b["i"]) & ~hh.isin(a["i"])).sum())
    pages = {
        "A": _page(a, hh, [1]),
        "B": _page(b, hh, visits, third="not_applicable", raw_visits=range(1, 8)),
        "C": _page(c, hh, range(1, 4), third="not_applicable"),
    }
    flags = {
        "b_incomplete_or_mixed_numbering": shift.isna(),
        "b_not_confirmed_by_chronology": _number_agreement(b, hh, shift),
        "c_not_confirmed_by_chronology": _number_agreement(c, hh),
    }
    # B visit numbers are never used as a substitute for unresolved dates.
    # B/C comparisons below therefore concern only identified common events.
    return _assess(pages, [("A", "C", False), ("B", "C", True)],
                   flags, readings, hh, visits, "B", report)


def audit_wave_1998_99():
    raw = visit_dates.inputs_glss4().reset_index()
    hh, readings, report = _gather("1998-99", range(2, 8), raw)
    return _wave("1998-99", _glss4(raw, hh, readings, report))


def _part_b_coverage(hh, a, b0, b1, b2, *part_a_pages):
    in_zero = hh.isin(b0["i"])
    in_one = hh.isin(b1["i"])
    in_two = hh.isin(b2["i"])
    in_a = hh.isin(a["i"])
    for page in part_a_pages:
        in_a |= hh.isin(page["i"])
    return {
        "a_without_b2": int((in_a & ~in_two).sum()),
        "a_without_any_part_b_cover": int((in_a & ~(in_zero | in_one | in_two)).sum()),
        "b1_without_b2": int((in_one & ~in_two).sum()),
        "only_b1_cover": int((in_one & ~(in_a | in_zero | in_two)).sum()),
    }


def _glss5(raw, hh, readings, report):
    visits = range(2, 12)
    a = _anchored(raw, "parta/sec0.dta")
    b0 = _anchored(raw, "partb/secb0.dta")
    b1 = _anchored(raw, "partb/secb1.dta", number="visitno")
    b2 = _anchored(raw, "partb/secb2.dta", number="visitcd", result="vres", check="cres")
    report["part_b_coverage"] = _part_b_coverage(hh, a, b0, b1, b2)
    pages = {
        "A": _page(a, hh, [1]),
        "B0": _page(b0, hh, [1]),
        "B1": _page(b1, hh, visits),
        "B2": _page(b2, hh, visits, third="discontinued"),
    }
    # Retain B2's unshifted numbers as a descriptive sensitivity only.
    # This axis cannot clear a conflict or fill a chronology gap.
    nominal = _page(b2.assign(visit=b2["reported"]), hh, visits, third="discontinued")
    flags = {
        "b1_not_confirmed_by_chronology": _number_agreement(b1, hh),
        "b2_not_confirmed_by_chronology": _number_agreement(b2, hh),
    }
    return _assess(pages, [("A", "B0", False), ("B1", "B2", False)],
                   flags, readings, hh, visits, "B2", report,
                   extra={"B2_reported_number_only": nominal})


def audit_wave_2005_06():
    raw = visit_dates.inputs_glss5().reset_index()
    hh, readings, report = _gather("2005-06", range(2, 12), raw)
    return _wave("2005-06", _glss5(raw, hh, readings, report))


def audit_wave_2012_13():
    """GLSS6 B2 includes intake. A01/B1 contain unexplained extra contacts."""
    wave = "2012-13"
    a = _read(wave, "Data/PARTA/SEC0.dta")
    a1 = _read(wave, "Data/PARTA/SECA01.dta")
    a4 = _read(wave, "Data/PARTA/SECA04.dta")
    loc = _read(wave, "Data/PARTA/g6loc_edt.dta")
    b0 = _read(wave, "Data/PARTB/secb0.dta")
    b1 = _read(wave, "Data/PARTB/secb1.dta")
    b2 = _read(wave, "Data/PARTB/secb2.dta")
    visits = range(2, 8)
    hh, readings, report = _gather(wave, visits, a, a1, a4, loc, b0, b1, b2)
    report["part_b_coverage"] = _part_b_coverage(hh, a, b0, b1, b2, a1, a4)
    report["reference_households"] = {"g6loc": loc["i"].nunique(), "B0": b0["i"].nunique()}

    def records(df, slot, columns, result=None, check=None):
        out = pd.DataFrame({"i": df["i"], "visit": slot, "date": _parse_dmy(df, *columns)})
        if result:
            out["result"] = df[result]
            out["check"] = df[check]
        return out

    pages = {
        "A": _page(records(a, 1, ("ddate", "mdate", "ydate")), hh, [1]),
        "A01": _page(records(a1, a1["visitno"], ("dintdate", "mintdate", "yintdate")),
                     hh, range(1, 4)),
        "A04": _page(records(a4, a4["visit"], ("vdd", "vmm", "vyear"), "vresult", "cresults"),
                     hh, range(1, 4), third="discontinued"),
        "B1": _page(records(b1, b1["visitno"], ("intday", "intmon", "intyr")), hh, visits),
        "B2": _page(records(b2, b2["visitcd"], ("vday", "vmon", "vyr"), "vres", "cres"),
                    hh, range(1, 8), third="discontinued"),
    }
    comparisons = [
        ("A", "B2", False), ("A01", "B2", False), ("A04", "B2", True), ("B1", "B2", False)
    ]
    flags = {
        "absent_or_duplicate_b0": b0["i"].value_counts().reindex(hh, fill_value=0).ne(1),
        "absent_or_duplicate_loc": loc["i"].value_counts().reindex(hh, fill_value=0).ne(1),
    }
    return _wave(wave, _assess(pages, comparisons, flags, readings, hh, visits, "B2", report))


def audit_ghanalss_visit_status_all_waves() -> dict[str, Any]:
    """Seven independent waves. Gap summaries cannot upgrade an evidence grade."""
    waves = {}
    for run in (audit_wave_1987_88, audit_wave_1988_89, audit_wave_1991_92,
                audit_wave_1998_99, audit_wave_2005_06, audit_wave_2012_13,
                audit_wave_2016_17):
        wave = run()
        waves[wave["wave"]] = wave
    records = recall_records("GhanaLSS")
    checks = {}
    for wave, page in (("1998-99", "B"), ("2012-13", "B2")):
        record = records[wave]
        checks[wave] = {
            "basis": record.basis,
            "declared_days": record.recall_days,
            "declared_asks": record.n_asks,
            "observed_adjacent_gaps": waves[wave]["pages"][page]["adjacent_gaps"],
        }
    return {"schema_inventory": wave_cover_schema_inventory(), "waves": waves,
            "empirical_spacing_comparison": checks}
