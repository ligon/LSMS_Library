"""Private transport for the positively sourced Mali 2018-19 s16a operands."""

from collections.abc import Mapping
import re

import pandas as pd

_COUNTRY = "Mali"
_WAVE = "2018-19"
_ROLES = {"plot_inputs", "plot_features"}
_KEYSPACE = "mali-2018-19-s16a-field-parcel-v1"
_WAVE_ATTR = "_mali2018_s16a_operand"
ATTRS_KEY = "_parcel_operand_sources"
_HEX = re.compile(r"[0-9a-f]{64}\Z")


def _digest(record, role):
    if (
        not isinstance(record, Mapping)
        or type(record.get("version")) is not int
        or record["version"] != 1
        or not isinstance(record.get("role"), str)
        or record.get("role") not in _ROLES
        or (role is not None and record["role"] != role)
    ):
        return None
    digest = record.get("sha256")
    return digest if isinstance(digest, str) and _HEX.fullmatch(digest) else None


def _parcel_rows(frame, *, pooled=False, wave_only=False):
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return False
    names = frame.index.names
    required = ("t", "i", "plot_id", "country") if pooled else ("t", "i", "plot_id")
    if any(names.count(name) != 1 for name in required):
        return False
    same_wave = frame.index.get_level_values("t").isin([_WAVE])
    if wave_only and not same_wave.all():
        return False
    plots = frame.index.get_level_values("plot_id")
    accepted = same_wave & ~plots.isna() & ~plots.isin(["", "Farm-level"])
    accepted &= ~frame.index.get_level_values("i").isna()
    if pooled:
        accepted &= frame.index.get_level_values("country").isin([_COUNTRY])
    return accepted.any()


def _write(frame, record):
    frame.attrs.pop(_WAVE_ATTR, None)
    frame.attrs.pop(ATTRS_KEY, None)
    if record is not None:
        frame.attrs[ATTRS_KEY] = {_COUNTRY: {_WAVE: record}}


def is_pilot(country, table, wave=None):
    return country == _COUNTRY and table in _ROLES and (wave is None or wave == _WAVE)


def is_pilot_table(table):
    return table in _ROLES


def attach_country_build(frame, parts, *, country, table, proved=None):
    """Promote proof only from the actual parcel-bearing Wave in this build."""
    if not is_pilot(country, table):
        return
    items = list(parts.items() if isinstance(parts, Mapping) else parts)
    candidates = [piece for w, piece in items if w == _WAVE]
    wave = candidates[0] if len(candidates) == 1 else None
    receipt = None
    # An unqualified sibling can nevertheless carry target-year rows in
    # a legacy producer. It cannot inherit the selected leaf's proof.
    if ((proved is None or proved.get(_WAVE) is wave)
            and _parcel_rows(wave, wave_only=True)
            and _parcel_rows(frame)
            and not any(_parcel_rows(piece) for w, piece in items if w != _WAVE)):
        record = wave.attrs.get(_WAVE_ATTR)
        digest = _digest(record, table)
        if digest is not None:
            receipt = {"version": 1, "role": table, "sha256": digest, "keyspace": _KEYSPACE}
    _write(frame, receipt)


def _record(attrs, role=None):
    countries = attrs.get(ATTRS_KEY)
    waves = countries.get(_COUNTRY) if isinstance(countries, Mapping) else None
    record = waves.get(_WAVE) if isinstance(waves, Mapping) else None
    if _digest(record, role) is None or record.get("keyspace") != _KEYSPACE:
        return None
    return {k: record[k] for k in ("version", "role", "sha256", "keyspace")}


def project_country(frame, *, country, table):
    """Do not serve receipt scopes whose parcel rows are not in this result."""
    if is_pilot(country, table):
        _write(frame, _record(frame.attrs, table) if _parcel_rows(frame) else None)
    elif ATTRS_KEY in frame.attrs or _WAVE_ATTR in frame.attrs:
        _write(frame, None)


def capture_feature_piece(frame, *, country, table):
    if is_pilot(country, table) and _parcel_rows(frame):
        return _record(frame.attrs, table)
    return None


def attach_feature(frame, pieces, receipts, *, table):
    """Carry just the proof from the Mali rows actually kept in the pool."""
    if not is_pilot_table(table):
        if ATTRS_KEY in frame.attrs or _WAVE_ATTR in frame.attrs:
            _write(frame, None)
        return
    # Feature can retain two requests for the same country, so its general
    # country-keyed attrs capture cannot establish this per-fragment proof.
    # An unknown contributing fragment is just as disqualifying as a conflict.
    records = [receipts[id(piece)] for piece in pieces
               if id(piece) in receipts and _parcel_rows(piece, pooled=True)]
    chosen = (records[0] if records and _digest(records[0], table) is not None
              and all(r == records[0] for r in records) and _parcel_rows(frame, pooled=True)
              else None)
    _write(frame, chosen)
