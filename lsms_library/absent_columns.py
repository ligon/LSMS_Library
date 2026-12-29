"""Required columns that a requested round does not provide (issue 2471).

``Country._finalize_result`` serves such a column EMPTY, with its declared
type, so that a round read alone has the shape it has in the table for all
rounds, and ``null_read_audit`` says that it is empty.

For a table built from ``data_info.yml`` nothing has to be declared: a column
the round's config names and its source lacks already raises in the build, so a
column that is merely missing is one the config never names.  A table built by
a script gives no such evidence.  There a missing column can also be the sign
of a broken or outdated build, so it is served empty only where
``countries/{C}/_/absent_columns.yml`` says so, and raises otherwise::

    absent_columns:
      - table: sample
        waves: ['2003']
        columns: [Rural]
        reason: which files were searched, and what they hold instead

The file is read when a table is served and is not a build input, so editing it
moves no cache hash.
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path
import warnings

import pandas as pd
import yaml

from .paths import countries_root

__all__ = ["AbsentColumnConfigError", "AbsentColumnArrivedWarning",
           "SITE_B_STATUSES", "absent_columns", "site_b_absent_columns",
           "listed_for", "report_arrivals"]

FILENAME = "absent_columns.yml"
SITE_B_STATUSES = ("not-asked", "asked-not-distributed")


class AbsentColumnConfigError(Exception):
    """``absent_columns.yml`` cannot be read as written.

    Not a ``ValueError``, so no caller takes it for a failed build."""


class AbsentColumnArrivedWarning(UserWarning):
    """A column listed as absent for a round holds values there: the list is out of date."""


@lru_cache(maxsize=None)
def _load_records(path: str, mtime_ns: int) -> dict[str, dict[str, dict[str, dict[str, str]]]]:
    try:
        with open(path, encoding="utf-8") as fh:
            doc = yaml.safe_load(fh)
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise AbsentColumnConfigError(f"{path}: cannot read absent_columns: {exc}") from exc
    entries = doc.get("absent_columns") if isinstance(doc, dict) else None
    if not isinstance(entries, list) or not entries:
        raise AbsentColumnConfigError(f"{path}: needs a list under `absent_columns:`")
    out: dict[str, dict[str, dict[str, dict[str, str]]]] = {}

    def text(value):
        return isinstance(value, str) and bool(value.strip())

    def texts(value):
        return (isinstance(value, list) and value
                and all(text(x) for x in value))

    required_keys = {"table", "waves", "columns", "reason"}
    evidenced_keys = required_keys | {"status", "evidence"}
    for e in entries:
        if not isinstance(e, dict):
            raise AbsentColumnConfigError(
                f"{path}: every entry needs `table`, `waves` and `columns` (lists of "
                f"text; quote a year) and a `reason`; got {e!r}")
        keys = set(e)
        if (keys not in (required_keys, evidenced_keys)
                or not text(e["table"]) or not texts(e["waves"])
                or not texts(e["columns"]) or not text(e["reason"])):
            if ("status" in keys) != ("evidence" in keys):
                raise AbsentColumnConfigError(
                    f"{path}: `status` and `evidence` must be supplied together; got {e!r}")
            raise AbsentColumnConfigError(
                f"{path}: every entry needs `table`, `waves` and `columns` (lists of "
                f"text; quote a year) and a `reason` (plus optional `status` and `evidence`); "
                f"got {e!r}")
        rec: dict[str, str] = {"reason": e["reason"].strip()}
        if keys == evidenced_keys:
            if not text(e["status"]) or e["status"].strip() not in SITE_B_STATUSES:
                raise AbsentColumnConfigError(
                    f"{path}: `status` must be one of {SITE_B_STATUSES}; got {e.get('status')!r}")
            if not text(e["evidence"]):
                raise AbsentColumnConfigError(
                    f"{path}: `evidence` must be non-empty text naming the questionnaire or release")
            rec["status"] = e["status"].strip()
            rec["evidence"] = e["evidence"].strip()
        for w in e["waves"]:
            for c in e["columns"]:
                cell = out.setdefault(e["table"], {}).setdefault(w, {})
                if c in cell:
                    raise AbsentColumnConfigError(f"{path}: {e['table']} {w} {c} is listed twice")
                cell[c] = dict(rec)
    return out


def _load(path: str, mtime_ns: int) -> dict[str, dict[str, dict[str, str]]]:
    """``{table: {round: {column: reason}}}`` view used by schema & arrival checks."""
    return {
        table: {
            wave: {col: rec["reason"] for col, rec in cols.items()}
            for wave, cols in waves.items()
        }
        for table, waves in _load_records(path, mtime_ns).items()
    }


def absent_columns(country: str, table: str) -> dict[str, dict[str, str]]:
    """``{round: {column: reason}}`` listed for one table; empty without a list."""
    path = Path(countries_root()) / country / "_" / FILENAME
    if not path.is_file():
        return {}
    return _load(str(path), path.stat().st_mtime_ns).get(table, {})


def site_b_absent_columns(country: str, table: str) -> dict[str, dict[str, dict[str, str]]]:
    """Evidenced ``not-asked`` / ``asked-not-distributed`` entries that disarm Site B per wave (issue 2281)."""
    path = Path(countries_root()) / country / "_" / FILENAME
    if not path.is_file():
        return {}
    records = _load_records(str(path), path.stat().st_mtime_ns).get(table, {})
    out: dict[str, dict[str, dict[str, str]]] = {}
    for wave, cols in records.items():
        evidenced = {col: dict(rec) for col, rec in cols.items() if "status" in rec}
        if evidenced:
            out[wave] = evidenced
    return out


def check_against_scheme(listed, *, country: str, table: str, waves, required) -> None:
    """Refuse an entry naming a round or a required column that does not exist."""
    unknown = sorted(set(listed) - set(map(str, waves)))
    columns = sorted({c for cell in listed.values() for c in cell} - set(required))
    if unknown or columns:
        raise AbsentColumnConfigError(
            f"{country}/_/{FILENAME}, {table}: "
            + "; ".join(([f"no such round: {unknown}"] if unknown else [])
                        + ([f"not a required column: {columns}"] if columns else [])))


def listed_for(listed, rounds) -> set[str]:
    """The columns listed for EVERY one of *rounds*."""
    cells = [set(listed.get(r, ())) for r in rounds]
    return set.intersection(*cells) if cells else set()


def report_arrivals(df: pd.DataFrame, listed, *, country: str, table: str) -> None:
    """Warn where a listed column holds values, so that the list cannot go stale."""
    t = df.index.get_level_values("t").astype(str)
    for wave, cell in listed.items():
        here = t == wave
        if not here.any():
            continue
        arrived = [c for c in cell if c in df.columns and df.loc[here, c].notna().any()]
        if arrived:
            warnings.warn(
                f"{country}/{table} {wave}: {arrived} listed as absent in "
                f"{country}/_/{FILENAME}, but the table has values. Remove the entry.",
                AbsentColumnArrivedWarning, stacklevel=2)
