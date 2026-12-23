"""Household members left out of ``household_characteristics`` because their age
is unknown (GH #2023).

``transformations.roster_to_characteristics`` keeps the members its residence
filter counts as present, then drops every one whose ``Sex`` or ``Age`` is NA.
A dropped member is in no age group AND not in ``log HSize``, so the groups
still add up to the household size and nothing in the frame says that somebody
is missing.

This module counts those members and says so.  It changes no served count: the
frame comes back as it was built.

What is counted: a roster row that passes the residence filter and whose
``Age`` is NA.  ``sex_unknown_too`` is the part of them whose ``Sex`` is NA as
well.

**A member with an age and no sex is left out by the same line and is NOT
counted here**: 1,302 people in 8 countries, 1,264 of them in EthiopiaRHS
(2026-12-23).  No record therefore means "nobody was left out for want of an
age" (unless a warning said that the count could not run), not "nobody was left
out".

**A counted member is not necessarily somebody who lives there.**  Several
instruments skip the age question for a person who has left.  Where the roster
has no residence column, or a leaver still has an answer in it, that person
passes the residence filter: all 5,268 counted in Nigeria's 2015Q3 round are
recorded as no longer members.  The guard cannot tell the two apart, so it reports
and leaves the count alone.

Three ways to see it:

* ``UnknownAgeWarning``, one per ``Country`` call (so one per country through
  ``Feature``); counts only, no household is named in the text;
* ``df.attrs['unknown_age_members']``, ``{country: {wave: counts}}`` for the
  waves that leave somebody out, and no key where none does (or where a warning
  said that the count could not run); ``Feature`` carries it;
* :func:`unknown_age_reports`, whose reports list each household with its
  number of omitted members, so that a user can set the household aside.

``LSMS_AGE_STRICT=1`` makes it fatal (:class:`UnknownAgeError`), and so is a
count that could not run: the lever must not serve a table nobody checked.  Its own
lever, not ``LSMS_READ_STRICT``: a blank age is usually what the survey
recorded, and it is present in most countries, so sharing that lever would keep
it from ever being switched on for an empty column or index key.
"""
from __future__ import annotations

import os
import warnings
from typing import Any, Iterable, Mapping

import pandas as pd

__all__ = ["ATTRS_KEY", "UnknownAgeError", "UnknownAgeWarning",
           "unknown_age_reports"]

ATTRS_KEY = "unknown_age_members"
TABLE = "household_characteristics"
_STRICT_ENV = "LSMS_AGE_STRICT"


class UnknownAgeWarning(UserWarning):
    """``household_characteristics`` left out members whose age is unknown."""


class UnknownAgeError(Exception):
    """Raised instead of :class:`UnknownAgeWarning` under ``LSMS_AGE_STRICT=1``.

    Not a ``RuntimeError`` / ``ValueError`` / ``KeyError``, so no handler can
    read it as a failed build (GH #1546).
    """


#: Reports filed in this process, by country.
_UNKNOWN_AGE_LEDGER: dict[str, list[dict[str, Any]]] = {}


def _strict() -> bool:
    return os.environ.get(_STRICT_ENV, "").lower() in {"1", "true", "yes"}


def _wave_labels(waves: pd.Index) -> list[str]:
    """Text labels; a null wave gets one too, so its people are not lost."""
    label = {w: str(w) for w in waves.dropna().unique()}
    return [label.get(w, "(no wave)") for w in waves]


def count_unknown_ages(members: pd.DataFrame) -> dict[str, Any]:
    """Counts by wave, and by household, of the *members* with no age.

    *members* is the roster as ``roster_to_characteristics`` holds it after its
    residence filter: lower-case ``sex`` and ``age``, one row per person.
    """
    no_age = members["age"].isna().to_numpy()
    no_sex = members["sex"].isna().to_numpy()
    index = members.index
    rows = pd.DataFrame({
        "t": (_wave_labels(index.get_level_values("t")) if "t" in index.names else ""),
        "i": index.get_level_values("i"),
        "no_age": no_age, "both": no_age & no_sex, "counted": ~no_age & ~no_sex,
    })
    homes = rows.groupby(["t", "i"], dropna=False, observed=True, sort=False)[
        ["no_age", "both", "counted"]].sum().reset_index()
    homes["members"] = rows.groupby(
        ["t", "i"], dropna=False, observed=True, sort=False).size().to_numpy()
    hit = homes[homes["no_age"] > 0]
    waves = {
        wave: {
            "members": int(home["members"].sum()),
            "left_out": int(home["no_age"].sum()),
            "sex_unknown_too": int(home["both"].sum()),
            "households": int((home["no_age"] > 0).sum()),
            "households_not_served": int(
                ((home["no_age"] > 0) & (home["counted"] == 0)).sum()),
        }
        for wave, home in homes.groupby("t", sort=True) if home["no_age"].any()
    }
    return {"waves": waves,
            "households": [{"t": t, "i": i, "left_out": int(n)}
                           for t, i, n in zip(hit["t"], hit["i"], hit["no_age"])]}


def collect_unknown_ages(into: dict[str, Any]):
    """The ``on_members`` callback: fills *into* with the counts.

    A count that cannot be made must not break the read, nor pass for "nobody
    was left out": *into* then holds only the error's class name, under ``failed``,
    and :func:`report_unknown_ages` says so.  Not the error: its text can quote a
    household id, and a traceback would print it.
    """
    def _collect(members: pd.DataFrame) -> None:
        try:
            into.update(count_unknown_ages(members))
        except Exception as exc:                               # noqa: BLE001
            into["failed"] = type(exc).__name__
    return _collect


def _message(country: str, waves: Mapping[str, Mapping[str, int]]) -> str:
    listed = "; ".join(
        f"{w}: {c['left_out']:,} in {c['households']:,} household(s)"
        for w, c in waves.items())
    gone = sum(c["households_not_served"] for c in waves.values())
    return (
        f"{country}/{TABLE}: members left out because their age is unknown -- "
        f"{listed}. They are in no age group and not in `log HSize`, so the "
        f"groups still add up to the household size."
        + (f" {gone:,} of these households have no other countable member and "
           f"are not served at all." if gone else "")
        + f" Some of these people may have left the household, because many "
        f"surveys do not ask the age of a leaver; this report cannot tell "
        f"which. No count was changed. Households: "
        f"lsms_library.unknown_age_audit.unknown_age_reports(country="
        f"{country!r}). Set {_STRICT_ENV}=1 to make this fatal. GH #2023.")


def report_unknown_ages(df: pd.DataFrame, counted: Mapping[str, Any] | None, *,
                        country: str, stacklevel: int = 3) -> pd.DataFrame:
    """Attach the summary to *df*, file the report, then warn or raise.

    Returns *df*; its values are never touched.  *counted* is
    what :func:`collect_unknown_ages` filled, or empty where nothing was counted.
    """
    if counted and counted.get("failed") is not None:
        msg = (f"{country}/{TABLE}: the count of members with no age could not run "
               f"({counted['failed']}). The table is unaffected, but members may "
               f"be missing from it. GH #2023.")
        if _strict():
            raise UnknownAgeError(msg)
        warnings.warn(msg, UnknownAgeWarning, stacklevel=stacklevel)
        return df
    if not counted or not counted["waves"]:
        return df
    waves = counted["waves"]
    df.attrs[ATTRS_KEY] = {country: {w: dict(c) for w, c in waves.items()}}
    report = {"country": country, "table": TABLE, **counted}
    filed = _UNKNOWN_AGE_LEDGER.setdefault(country, [])
    if report not in filed:
        filed.append(report)
    msg = _message(country, waves)
    if _strict():
        raise UnknownAgeError(msg)
    warnings.warn(msg, UnknownAgeWarning, stacklevel=stacklevel)
    return df


def unknown_age_reports(country: str | None = None) -> list[dict[str, Any]]:
    """Reports filed in this process: the twin of ``null_read_reports()``.

    Each has ``country``, ``table``, ``waves`` (the counts in ``attrs``) and
    ``households``, a list of ``{'t', 'i', 'left_out'}``, one per household
    with at least one omitted member.  Two calls that read different waves file
    two reports.
    """
    return [r for c, filed in _UNKNOWN_AGE_LEDGER.items()
            if country is None or c == country for r in filed]


def merge_attrs(sources: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """The union of the countries' summaries, for ``feature._ATTRS_CARRIERS``."""
    return {country: counts for source in sources
            for country, counts in source.get(ATTRS_KEY, {}).items()}


def _clear_unknown_age_reports() -> None:
    """For tests: the ledger is process-wide."""
    _UNKNOWN_AGE_LEDGER.clear()
