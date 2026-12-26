"""Reviewed corrections of EHCVM s16b input lines (GH #2214, questions 35 and 41).

The approved lists (24 December 2026) name one-based record positions
in each released file. The instructions and chosen answers have to match
a single checksum per wave. The library reconstructs the corrections only
after reading the release. It also checks that the native key is unique and
the household reports applying the input. Original answers remain available
through Country.derivation_inputs.

The operations, one registry key each (``::plot_inputs::<operation>``, lsms_library/derivations.yml):

| operation | side | what changes |
|---|---|---|
| ``purchase-in-50kg-sacks`` | bought | s16bq09a x 50; s16bq09b to the kilogram code |
| ``purchase-unit-read-as-kilogram`` | bought | s16bq09b to the kilogram code; the number kept |
| ``purchase-tonne-read-as-litre`` | bought | s16bq09b Tonne to Litre; the number kept |
| ``use-in-50kg-sacks`` | used | s16bq03a x 50; s16bq03b to the kilogram code |
| ``use-from-plot-sacks`` | used | s16bq03a = 50 x the sacks the household's s16a plots report; s16bq03b to kg |
| ``use-unit-read-as-kilogram`` | used | s16bq03b to the kilogram code; the number kept |
| ``use-tonne-read-as-litre`` | used | s16bq03b Tonne to Litre; the number kept |
| ``payment-hundredfold`` | bought | s16bq09c / 100 |
| ``purchase-prices-no-other-household`` | bought | nothing; the line is marked |

Only one operation changes a payment, ``payment-hundredfold``.  ``purchase-prices-no-other-household``
marks a purchase that is served as recorded, but whose payment must not price another household's
purchase. These are one DAP and one urea purchase in Mali.

How a wave script uses it:
1. :func:`correct_s16b` corrects the s16b frame(s) it has just read, BEFORE any of its own logic, so
   each corrected unit code is decoded by the script's own unit mapper.
2. :func:`stamp_s16b` stamps the key on the built row of each listed line, located by the served
   ``(t, i, input, crop)`` the list records.  The farm-level row is used where the frame also serves
   parcel rows.  It refuses unless exactly one row matches and that row serves the corrected values.
   A raw-transport column the frame carries under an s16b name (Senegal and Burkina Faso 2021-22)
   is set back to the filed answer, so it stays raw.
The filed answers stay reachable through ``Country.derivation_inputs`` (:func:`inputs_for`).
"""
from __future__ import annotations

import hashlib
import re

import numpy as np
import pandas as pd

from .derivations import COLUMN as DERIVATION_COLUMN, union_keys

from ._s16b_decisions import REVIEWED

TABLE = "plot_inputs"

#: operation -> (side, the s16b number it may change, whether the unit changes)
OPERATIONS = {
    "purchase-in-50kg-sacks": ("bought", "s16bq09a", True),
    "purchase-unit-read-as-kilogram": ("bought", "s16bq09a", True),
    "purchase-tonne-read-as-litre": ("bought", "s16bq09a", True),
    "use-in-50kg-sacks": ("used", "s16bq03a", True),
    "use-from-plot-sacks": ("used", "s16bq03a", True),
    "use-unit-read-as-kilogram": ("used", "s16bq03a", True),
    "use-tonne-read-as-litre": ("used", "s16bq03a", True),
    "payment-hundredfold": ("bought", "s16bq09c", False),
    "purchase-prices-no-other-household": ("bought", None, False),
}
UNIT_OF = {"s16bq03a": "s16bq03b", "s16bq09a": "s16bq09b"}
#: The served column of each corrected s16b number.
SERVED = {"s16bq03a": "Quantity", "s16bq09a": "Quantity_purchased", "s16bq09c": "Value_purchased"}
FILED = ("s16bq03a", "s16bq03b", "s16bq08", "s16bq09a", "s16bq09b", "s16bq09c")
COLUMNS = ("wave", "grappe", "menage", "s16bq01", "i", "input", "crop", "operation") + FILED + (
    "corrected_number", "corrected_unit", "corrected_unit_label", "plot_sacks")

#: The s16b and s16a files of each wave with listed lines, relative to the wave directory.
SOURCES = {
    ("Benin", "2018-19"): ("Data/s16b_me_ben2018.dta", "Data/s16a_me_ben2018.dta"),
    ("Benin", "2021-22"): ("Data/s16b_me_ben2021.dta", "Data/s16a_me_ben2021.dta"),
    ("Burkina_Faso", "2018-19"): ("Data/s16b_me_bfa2018.dta", "Data/s16a_me_bfa2018.dta"),
    ("Burkina_Faso", "2021-22"): ("Data/Panel/s16b_me_bfa2021.dta", "Data/Panel/s16a_me_bfa2021.dta"),
    ("CotedIvoire", "2018-19"): ("Data/Menage/s16b_me_CIV2018.dta", "Data/Menage/s16a_me_CIV2018.dta"),
    ("CotedIvoire", "2021-22"): ("Data/s16b_me_civ2021.dta", "Data/s16a_me_civ2021.dta"),
    ("Guinea-Bissau", "2018-19"): ("Data/s16b_me_gnb2018.dta", "Data/s16a_me_gnb2018.dta"),
    ("Mali", "2018-19"): ("Data/s16b_me_mli2018.dta", "Data/s16a_me_mli2018.dta"),
    ("Mali", "2021-22"): ("Data/s16b_me_mli2021.dta", "Data/s16a_me_mli2021.dta"),
    ("Senegal", "2018-19"): ("Data/s16b_me_sen2018.dta", "Data/s16a_me_sen2018.dta"),
    ("Senegal", "2021-22"): ("Data/s16b_me_sen2021.dta", "Data/s16a_me_sen2021.dta"),
    ("Togo", "2018"): ("Data1/s16b_me_tgo2018.dta", "Data1/s16a_me_tgo2018.dta"),
    ("Togo", "2021-22"): ("Data/s16b_me_tgo2021.dta", "Data/s16a_me_tgo2021.dta"),
}
#: The s16a letter of each inorganic fertilizer code (s16aq29{a,b,c,d}1 amount, ...2 unit).
S16A_LETTER = {3: "a", 4: "b", 5: "c", 6: "d"}
PLOT_FIELDS = tuple(f"s16aq29{x}{j}" for x in S16A_LETTER.values() for j in (1, 2))
# The two released labels for code 3 on the reviewed plots.
_SACK = re.compile(r"(?:3\.\s*)?sac", re.I)
_KILOGRAM = re.compile(r"^(\d+\.\s*)?(kg|kilogramme|quilograma)$", re.I)
_LITRE = re.compile(r"^(\d+\.\s*)?(litre|litro)$", re.I)


class S16bCorrectionError(Exception):
    """A listed line does not hold its recorded answers, or the list is malformed.  An
    ``Exception``, so no build handler reads it as a missing table (GH #1546)."""


def correction_key(operation: str) -> str:
    """The registry key of an operation (a framework key, empty country slot)."""
    if operation not in OPERATIONS:
        raise S16bCorrectionError(f"unknown s16b correction operation {operation!r}")
    return f"::{TABLE}::{operation}"


# --------------------------------------------------------------------------- the operations
def derive_50kg_sacks(number):
    """A number of 50 kg sacks recorded under a mass unit, in kilograms: the number x 50."""
    return np.asarray(number, dtype=float) * 50.0


def derive_unit_read_as(number):
    """A number recorded under the wrong unit code: the number, kept (only the unit changes)."""
    return np.asarray(number, dtype=float)


def derive_use_from_plot_sacks(plot_sacks):
    """The use the household's own plot reports give, in 50 kg sacks: the sacks x 50, in kg."""
    return np.asarray(plot_sacks, dtype=float) * 50.0


def derive_payment_hundredfold(paid):
    """A payment recorded a hundred times too large: the payment / 100."""
    return np.asarray(paid, dtype=float) / 100.0


def mark_prices_no_other_household(paid):
    """Served as recorded; the payment prices no other household's purchase."""
    return np.asarray(paid, dtype=float)


_RULE = {
    "purchase-in-50kg-sacks": ("s16bq09a", derive_50kg_sacks),
    "purchase-unit-read-as-kilogram": ("s16bq09a", derive_unit_read_as),
    "purchase-tonne-read-as-litre": ("s16bq09a", derive_unit_read_as),
    "use-in-50kg-sacks": ("s16bq03a", derive_50kg_sacks),
    "use-from-plot-sacks": ("plot_sacks", derive_use_from_plot_sacks),
    "use-unit-read-as-kilogram": ("s16bq03a", derive_unit_read_as),
    "use-tonne-read-as-litre": ("s16bq03a", derive_unit_read_as),
    "payment-hundredfold": ("s16bq09c", derive_payment_hundredfold),
    "purchase-prices-no-other-household": ("s16bq09c", mark_prices_no_other_household),
}


# The manifest contains positions in the released files and operations. Keep
# the underlying answers in the data directory, including during a replay.
_ID = ("grappe", "menage", "s16bq01")
_CHECK = (*_ID, "s16bq02", *FILED)


def _fingerprint(codes, groups):
    """Bind the reviewed operations and source answers to each other.

    Canonicalize whole numbers and their floating representations identically.
    The same Stata missing answer may be read as pd.NA or NaN.
    """
    digest = hashlib.sha256()
    for key, records in sorted(groups.items()):
        digest.update(repr(key).encode("utf-8"))
        for number in sorted(records):
            if not 1 <= number <= len(codes):
                raise S16bCorrectionError("A reviewed record is outside the s16b file")
            row = codes.iloc[number - 1]
            cells = ["" if pd.isna(row[c]) else float(row[c]).hex() for c in _CHECK]
            digest.update(("|".join([str(number), *cells]) + "\n").encode())
    return digest.hexdigest()


def _native_id(country, wave, grappe, menage):
    """Wave key before the normal country panel walk."""
    from .local_tools import format_id
    if (country, wave) == ("Burkina_Faso", "2018-19"):
        from .countries.Burkina_Faso._.burkina_faso import ehcvm_i
        return ehcvm_i(grappe, menage)
    prefix = ""
    if wave == "2021-22":
        if country in ("Benin", "CotedIvoire", "Togo"):
            prefix = "E2_"
        elif country == "Mali":
            prefix = "EHCVM21_"
    return prefix + format_id(grappe) + format_id(menage, zeropadding=3)


def _source(country, wave, section):
    from .local_tools import get_dataframe
    from .paths import countries_root
    path = countries_root() / country / wave / SOURCES[country, wave][section]
    return get_dataframe(str(path), convert_categoricals=False)


def corrections(country: str, wave: str, codes=None) -> pd.DataFrame:
    """Reconstruct the reviewed instructions with the original answers.

    Positions count from one and refer to the whole unfiltered file. Refuse
    changed answers, moved records, missing or repeated keys and changes to
    the rules before applying any correction.
    """
    if (country, wave) not in REVIEWED:
        if (country, wave) in SOURCES:
            raise S16bCorrectionError(f"{country} {wave}: missing s16b review")
        return pd.DataFrame(columns=COLUMNS)
    if codes is None:
        codes = _source(country, wave, 0)
    expected, groups = REVIEWED[country, wave]
    where = f"{country} {wave}"
    if _fingerprint(codes, groups) != expected:
        raise S16bCorrectionError(f"{where}: s16b answers or instructions changed. Review again.")
    rows = []
    seen = set()
    for (op, name, crop, unit, label), records in groups.items():
        correction_key(op)  # refuse unknown operations
        side, target, changes_unit = OPERATIONS[op]
        want = _LITRE if op.endswith("as-litre") else _KILOGRAM
        if (changes_unit and (unit <= 0 or not want.fullmatch(label))) or (
                not changes_unit and (unit or label)):
            raise S16bCorrectionError(f"{where}: invalid target unit for {op}")
        for number in records:
            if (number, side) in seen:
                raise S16bCorrectionError(f"{where}: two operations on the same side of a line")
            seen.add((number, side))
            raw = codes.iloc[number - 1]
            if not _same(raw["s16bq02"], 1) or any(pd.isna(raw[c]) for c in _ID):
                raise S16bCorrectionError(f"{where}: expected an applied line with a complete key")
            if op.endswith("as-litre") and not _same(raw[UNIT_OF[target]], 3):
                raise S16bCorrectionError(f"{where}: expected the Tonne code")
            item = {c: raw[c] for c in (*_ID, *FILED)}
            if op == "use-from-plot-sacks" and not _same(raw["s16bq05"], 2):
                raise S16bCorrectionError(f"{where}: recheck gift evidence for plot sacks")
            # All ten accepted replacements have the same number of sacks
            # reported in the purchase. Verify it against the plots below.
            item["plot_sacks"] = raw["s16bq09a"] if op == "use-from-plot-sacks" else np.nan
            source, rule = _RULE[op]
            value = float(rule(item[source]))
            if not np.isfinite(value) or value <= 0:
                raise S16bCorrectionError(f"{where}: no positive amount for {op}")
            rows.append({**item, "wave": wave, "operation": op, "input": name, "crop": crop,
                         "i": _native_id(country, wave, raw["grappe"], raw["menage"]),
                         "corrected_unit": unit or np.nan, "corrected_unit_label": label,
                         "corrected_number": value})
    lines = pd.DataFrame(rows, columns=COLUMNS)
    _locate(codes, lines, where)
    if lines["plot_sacks"].notna().any():
        _check_plot_sacks(country, wave, lines)
    return lines


def _plot_pair(path, letters, **read_options):
    """Require aligned numeric and labelled reads before interpreting units."""
    from .local_tools import get_dataframe
    numbers = get_dataframe(str(path), convert_categoricals=False, **read_options)
    labels = get_dataframe(str(path), convert_categoricals=True, **read_options)
    amounts = [f"s16aq29{x}1" for x in sorted(set(letters))]
    for field in ("grappe", "menage", *amounts):
        if not np.array_equal(_numbers(numbers, field), _numbers(labels, field), equal_nan=True):
            raise S16bCorrectionError(f"s16a plot sacks: labelled read differs on {field}")
    return numbers, labels


def _check_plot_sacks(country, wave, lines):
    from .paths import countries_root
    path = countries_root() / country / wave / SOURCES[country, wave][1]
    uses = lines[lines["plot_sacks"].notna()]
    numbers, labels = _plot_pair(path, uses["s16bq01"].map(S16A_LETTER))
    for row in uses.itertuples():
        total, sacks = _plot_sacks(numbers, labels, row.grappe, row.menage, row.s16bq01)
        if not sacks or total != row.plot_sacks:
            raise S16bCorrectionError(f"{country} {wave}: s16a plot sacks disagree with s16b")


def _same(a, b) -> bool:
    return (pd.isna(a) and pd.isna(b)) or (pd.notna(a) and pd.notna(b) and float(a) == float(b))


def _numbers(frame: pd.DataFrame, name: str) -> np.ndarray:
    return pd.to_numeric(frame[name], errors="coerce").to_numpy(dtype=float)


def _locate(codes: pd.DataFrame, lines: pd.DataFrame, where: str) -> list:
    """Positions in ``codes`` of each listed line; each must be there once and applied."""
    grappe, menage, code = (_numbers(codes, n) for n in ("grappe", "menage", "s16bq01"))
    applied = _numbers(codes, "s16bq02") == 1
    found = []
    for row in lines.itertuples(index=False):
        hit = np.flatnonzero((grappe == row.grappe) & (menage == row.menage) & (code == row.s16bq01))
        if len(hit) != 1:
            raise S16bCorrectionError(
                f"{where} reviewed input is on {len(hit)} lines "
                "of the file, not 1")
        if not applied[hit[0]]:
            raise S16bCorrectionError(
                f"{where} reviewed input is not applied (s16bq02 != 1)")
        found.append(int(hit[0]))
    return found


def _plot_sacks(s16a: pd.DataFrame, s16a_labels: pd.DataFrame, grappe, menage, code) -> tuple:
    """The household's positive s16a amounts of the fertilizer, and whether every one is in sacks
    (code 3, labelled "Sac" or "3. Sac")."""
    x = S16A_LETTER[int(code)]
    amount = _numbers(s16a, f"s16aq29{x}1")
    codes = _numbers(s16a, f"s16aq29{x}2")
    unit = s16a_labels[f"s16aq29{x}2"].astype("string").str.strip().to_numpy(dtype=object)
    hit = ((_numbers(s16a, "grappe") == grappe) & (_numbers(s16a, "menage") == menage) & (amount > 0))
    sacks = [c == 3 and isinstance(u, str) and bool(_SACK.fullmatch(u))
             for c, u in zip(codes[hit], unit[hit])]
    return float(amount[hit].sum()), bool(hit.any() and all(sacks))


def _assign(frame: pd.DataFrame, pos: int, name: str, value) -> None:
    column = frame[name]
    if isinstance(column.dtype, pd.CategoricalDtype) and value not in column.cat.categories:
        frame[name] = column.astype(object)
    elif pd.api.types.is_integer_dtype(column.dtype) and not float(value).is_integer():
        frame[name] = column.astype("float64")
    frame.iloc[pos, frame.columns.get_loc(name)] = value


def correct_s16b(codes: pd.DataFrame, labels: pd.DataFrame | None = None, *, country: str,
                 wave: str):
    """The s16b frame(s) as read, with the listed lines corrected.

    ``codes`` is the file as read with ``convert_categoricals=False``.  ``labels`` is the same
    file as read with ``convert_categoricals=True``, row for row, or None.  Each listed line's
    filed answers are checked in ``codes``.  The corrected unit is written as a code into
    ``codes``.  In ``labels`` it is written as the label that column carries for that code on
    the file's other lines.  Return the corrected frame(s) and the instructions for ``stamp_s16b``.
    """
    lines = corrections(country, wave, codes)
    if labels is not None and len(labels) != len(codes):
        raise S16bCorrectionError(f"{country} {wave}: codes and labels must be the same rows")
    if lines.empty:
        return (codes, lines) if labels is None else (codes, labels, lines)
    where = f"{country} {wave}:"
    positions = _locate(codes, lines, where)
    if labels is not None:
        # A second read with Stata labels must still describe the same lines.
        # The item and unit codes are translated, so check the untranslated
        # household identifiers and amounts before writing either frame.
        for name in ("grappe", "menage", "s16bq03a", "s16bq09a", "s16bq09c"):
            if not np.array_equal(_numbers(codes, name)[positions],
                                  _numbers(labels, name)[positions], equal_nan=True):
                raise S16bCorrectionError(f"{where} labels do not match codes on {name}")
    out = codes.copy()
    out_labels = None if labels is None else labels.copy()
    for row, pos in zip(lines.itertuples(index=False), positions):
        target = OPERATIONS[row.operation][1]
        if target is None:
            continue
        _assign(out, pos, target, float(row.corrected_number))
        if out_labels is not None:
            _assign(out_labels, pos, target, float(row.corrected_number))
        if OPERATIONS[row.operation][2]:
            unit = UNIT_OF[target]
            _assign(out, pos, unit, float(row.corrected_unit))
            if out_labels is not None:
                _assign(out_labels, pos, unit, _label_of(codes, labels, unit, row.corrected_unit, where))
    return (out, lines) if labels is None else (out, out_labels, lines)


def _label_of(codes, labels, unit, code, where):
    """The label ``labels[unit]`` carries for ``code`` on the file's lines (one label only)."""
    hit = _numbers(codes, unit) == float(code)
    found = pd.Series(labels[unit].to_numpy()[hit]).dropna().astype(str).unique()
    if len(found) != 1:
        raise S16bCorrectionError(f"{where} {unit} code {code:g} carries the labels {list(found)}, not one")
    return labels[unit][hit].dropna().iloc[0]


def stamp_s16b(frame: pd.DataFrame, lines: pd.DataFrame, *, country: str, wave: str) -> pd.DataFrame:
    """The built frame with each listed line's key in ``Derivation``.

    The row is located by the list's ``(t, i, input, crop)``, on ``plot_id = 'Farm-level'`` where
    the index has a plot level.  It must be one row, and it must serve the corrected number, or
    for a payment or a mark the listed payment.  Raw-transport columns named after s16b
    variables are set back to the filed answers on those rows.
    """
    if lines.empty:
        return frame
    where = f"{country} {wave}:"
    names = list(frame.index.names)
    flat = frame.index.to_frame(index=False)
    farm = flat["plot_id"].eq("Farm-level").to_numpy() if "plot_id" in names else np.ones(len(frame), bool)
    t = flat["t"].astype(str).to_numpy()
    i = flat["i"].astype(str).to_numpy()
    inp = flat["input"].astype(str).to_numpy()
    crop = flat["crop"].astype(str).to_numpy()
    out = frame.copy()
    if DERIVATION_COLUMN in out.columns:
        derivation = out[DERIVATION_COLUMN].astype("string").to_numpy(dtype=object)
    else:
        derivation = np.array([pd.NA] * len(out), dtype=object)
    for row in lines.itertuples(index=False):
        hit = np.flatnonzero((t == str(wave)) & (i == row.i) & (inp == row.input) & (crop == row.crop) & farm)
        label = f"{where} reviewed input ({row.input})"
        if len(hit) != 1:
            raise S16bCorrectionError(f"{label} is on {len(hit)} served rows, not 1")
        pos = int(hit[0])
        target = OPERATIONS[row.operation][1]
        check = {"s16bq09c": row.s16bq09c} if target in (None, "s16bq09c") else {}
        if target is not None:
            check[target] = row.corrected_number
        for name, value in check.items():
            served = out[SERVED[name]].iloc[pos]
            if not _same(served, value):
                raise S16bCorrectionError(f"{label}: {SERVED[name]} does not match the correction")
        if OPERATIONS[row.operation][2]:
            column = "u" if target == "s16bq03a" else "Unit_purchased"
            unit = flat[column].iloc[pos] if column in names else out[column].iloc[pos]
            pattern = _LITRE if row.operation.endswith("as-litre") else _KILOGRAM
            if not pattern.fullmatch(str(unit).strip()):
                raise S16bCorrectionError(f"{label}: {column} does not match the correction")
        for name in FILED:
            if name in out.columns:
                _assign(out, pos, name, getattr(row, name))
        derivation[pos] = union_keys((derivation[pos], correction_key(row.operation)))
    out[DERIVATION_COLUMN] = pd.array(derivation, dtype="string")
    return out


# --------------------------------------------------------------------------- registry inputs
def _plot_inputs(out, lines, path):
    """Attach the household's aligned, unfiltered 16A answers in source order."""
    plots, labels = _plot_pair(path, S16A_LETTER.values(), missing_codes=False)
    grappe, menage = (_numbers(plots, name) for name in ("grappe", "menage"))
    extra = {name: [] for name in ("s16a_record", *PLOT_FIELDS, "s16a_amounts")}
    for row in lines.itertuples(index=False):
        if row.operation != "use-from-plot-sacks":
            for column in extra.values():
                column.append(())
            continue
        pos = np.flatnonzero((grappe == row.grappe) & (menage == row.menage))
        extra["s16a_record"].append(tuple((pos + 1).tolist()))
        for name in PLOT_FIELDS:
            extra[name].append(tuple(plots[name].iloc[pos].tolist()))
        x = S16A_LETTER[int(row.s16bq01)]
        amounts = extra[f"s16aq29{x}1"][-1]
        units = labels[f"s16aq29{x}2"].iloc[pos]
        extra["s16a_amounts"].append(tuple((float(v), str(u)) for v, u in zip(amounts, units)
                                           if pd.notna(v) and v > 0))
    for name, values in extra.items():
        out[name] = values


def inputs_for(country: str, wave: str, operation: str | None = None) -> pd.DataFrame:
    """The listed lines of ``operation`` (all, if None), as filed, at the served
    ``(t, i, input, crop)``. For use-from-plot-sacks, ``s16a_record`` gives
    one-based source positions. Each ``s16aq29*`` tuple follows that order and
    retains every answer including blanks. ``s16a_amounts`` summarizes positive
    reports of the selected fertilizer with their unit labels."""
    from .local_tools import get_dataframe
    from .paths import countries_root
    if (country, wave) not in SOURCES:
        raise KeyError(f"No s16b corrections for {country} {wave}")
    # derivation_inputs reads native answers, including numeric missing
    # codes. Verify the same decoded view as the wave build, but expose
    # the original cells to the caller (notably Côte d’Ivoire 2018-19).
    from .missing_codes import decode
    b, a = SOURCES[country, wave]
    here = countries_root() / country / wave
    codes = get_dataframe(str(here / b), convert_categoricals=False, missing_codes=False)
    decoded, _, _ = decode(codes, country, f"{wave}/{b}")
    lines = corrections(country, wave, decoded)
    if operation is not None:
        lines = lines[lines["operation"] == operation].reset_index(drop=True)
    positions = _locate(codes, lines, f"{country} {wave}:")
    keep = ["grappe", "menage", "s16bq01", "s16bq02"] + list(FILED)
    out = codes.iloc[positions][keep].reset_index(drop=True)
    out["operation"] = lines["operation"].to_numpy()
    if (lines["operation"] == "use-from-plot-sacks").any():
        out["s16bq05"] = codes["s16bq05"].iloc[positions].to_numpy()
        _plot_inputs(out, lines, here / a)
    out.index = pd.MultiIndex.from_arrays(
        [pd.array([str(wave)] * len(out), dtype="string"), pd.array(lines["i"], dtype="string"),
         pd.array(lines["input"], dtype="string"), pd.array(lines["crop"], dtype="string")],
        names=["t", "i", "input", "crop"])
    return out


def _waves(country: str) -> list:
    return sorted(w for c, w in REVIEWED if c == country)


def _inputs(operation, country, wave=None):
    waves = [wave] if wave is not None else _waves(country)
    frames = [inputs_for(country, w, operation) for w in waves
              if (country, w) in REVIEWED and any(key[0] == operation for key in REVIEWED[country, w][1])]
    frames = [f for f in frames if len(f)]
    if not frames:
        # An explicitly requested earlier round may have no s16b file.
        columns = [*_ID, "s16bq02", *FILED, "operation"]
        if operation == "use-from-plot-sacks":
            columns.extend(["s16bq05", "s16a_record", *PLOT_FIELDS, "s16a_amounts"])
        return pd.DataFrame(columns=columns,
                            index=pd.MultiIndex.from_arrays([[]] * 4, names=["t", "i", "input", "crop"]))
    return pd.concat(frames)


def inputs_purchase_in_50kg_sacks(country, wave=None):
    '''Registry `inputs`: purchases read as 50 kg sacks, as filed.'''
    return _inputs("purchase-in-50kg-sacks", country, wave)


def inputs_purchase_unit_read_as_kilogram(country, wave=None):
    '''Registry `inputs`: purchases whose unit code is read as Kilogramme, as filed.'''
    return _inputs("purchase-unit-read-as-kilogram", country, wave)


def inputs_purchase_tonne_read_as_litre(country, wave=None):
    '''Registry `inputs`: pesticide purchases whose Tonne is read as Litre, as filed.'''
    return _inputs("purchase-tonne-read-as-litre", country, wave)


def inputs_use_in_50kg_sacks(country, wave=None):
    '''Registry `inputs`: uses read as 50 kg sacks, as filed.'''
    return _inputs("use-in-50kg-sacks", country, wave)


def inputs_use_from_plot_sacks(country, wave=None):
    '''Registry `inputs`: uses taken from the plot reports in sacks, as filed, with the plots.'''
    return _inputs("use-from-plot-sacks", country, wave)


def inputs_use_unit_read_as_kilogram(country, wave=None):
    '''Registry `inputs`: uses whose unit code is read as Kilogramme, as filed.'''
    return _inputs("use-unit-read-as-kilogram", country, wave)


def inputs_use_tonne_read_as_litre(country, wave=None):
    '''Registry `inputs`: pesticide uses whose Tonne is read as Litre, as filed.'''
    return _inputs("use-tonne-read-as-litre", country, wave)


def inputs_payment_hundredfold(country, wave=None):
    '''Registry `inputs`: payments divided by 100, as filed.'''
    return _inputs("payment-hundredfold", country, wave)


def inputs_prices_no_other_household(country, wave=None):
    '''Registry `inputs`: purchases that price no other household, as filed.'''
    return _inputs("purchase-prices-no-other-household", country, wave)
