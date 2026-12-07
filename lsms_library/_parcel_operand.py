"""Private raw-source proof transport for the admitted S16A plot operands."""

from collections.abc import Mapping
from contextlib import contextmanager
from pathlib import Path
import re

import pandas as pd

from .local_tools import _capture_dvc_l1_stata
from .paths import countries_root

_COUNTRY = "Mali"
_WAVE = "2018-19"
_ROLES = {"plot_inputs", "plot_features"}
_KEYSPACE = "mali-2018-19-s16a-field-parcel-v1"
_WAVE_ATTR = "_mali2018_s16a_operand"
_BOUND_WAVE_ATTR = "_pinned_s16a_operand"
ATTRS_KEY = "_parcel_operand_sources"
_HEX = re.compile(r"[0-9a-f]{64}\Z")

# Relative member, exact held release, raw DVC address, raw keyspace.
# Release pins belong to these reviewed producers, not to the decoder.
# The Mali 2018-19 V1 pilot is separate and does not assert a V2 release.
_BINDINGS = {
    "Mali": {
        "2021-22": ("Data/s16a_me_mli2021.dta", "MLI_2021_EHCVM-2_v01_M",
                    "c0c31ab14e9ab192e5d41e934665fc07", "mali-2021-22-ehcvm21-field-parcel-v1"),
    },
    "Niger": {
        "2018-19": ("Data/s16a_me_ner2018.dta", "NER_2018_EHCVM_v02_M",
                    "df840ee50eb402ff2dd8a22239260ed6", "niger-2018-19-e-field-parcel-v1"),
        "2021-22": ("Data/s16a_me_ner2021.dta", "NER_2021_EHCVM-2_v01_M",
                    "8be60644b1bad81ece6df5c7f1ebc269", "niger-2021-22-e-field-parcel-v1"),
    },
    "Burkina_Faso": {
        "2018-19": ("Data/s16a_me_bfa2018.dta", "BFA_2018_EHCVM_v03_M",
                    "6ad905fe91916f829d5332ffe7156db1", "burkina-2018-19-ehcvm-field-parcel-v1"),
        "2021-22": ("Data/Panel/s16a_me_bfa2021.dta", "6224:Panel:held-v01",
                    "a5cc1138d0d05c32f8acdaa386b0ce5a", "burkina-2021-22-panel-field-parcel-v1"),
    },
}


def _scope_waves(country):
    bound = tuple(_BINDINGS.get(country, ()))
    return (_WAVE, *bound) if country == _COUNTRY else bound


@contextmanager
def capture_wave(source, *, country, wave, table):
    """Opt in to exact positive evidence without changing how a leaf reads."""
    binding = _BINDINGS.get(country, {}).get(wave)
    if binding is not None and table in _ROLES:
        member, _, address, _ = binding
        try:
            expected = countries_root().resolve() / country / wave / member
            declared = (Path(source).resolve() == expected
                        and expected.with_name(expected.name + ".dvc").is_file())
        except (OSError, RuntimeError):  # Receipt scope resolution does not govern reads.
            declared = False
        if declared:
            with _capture_dvc_l1_stata(source, expected_address=address) as evidence:
                yield evidence
            return
    yield {}


def _digest(record, role, *, version=1):
    if (
        not isinstance(record, Mapping)
        or type(record.get("version")) is not int
        or record["version"] != version
        or not isinstance(record.get("role"), str)
        or record.get("role") not in _ROLES
        or (role is not None and record["role"] != role)
    ):
        return None
    digest = record.get("sha256")
    return digest if isinstance(digest, str) and _HEX.fullmatch(digest) else None


def _parcel_rows(frame, *, country, wave, pooled=False, wave_only=False):
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return False
    names = frame.index.names
    required = ("t", "i", "plot_id", "country") if pooled else ("t", "i", "plot_id")
    if any(names.count(name) != 1 for name in required):
        return False
    same_wave = frame.index.get_level_values("t").isin([wave])
    if not same_wave.any() or (wave_only and not same_wave.all()):
        return False
    plots = frame.index.get_level_values("plot_id")
    accepted = same_wave & ~plots.isna() & ~plots.isin(["", "Farm-level"])
    accepted &= ~frame.index.get_level_values("i").isna()
    if pooled:
        accepted &= frame.index.get_level_values("country").isin([country])
    return accepted.any()


def _bound_fields(country, wave):
    binding = _BINDINGS.get(country, {}).get(wave)
    if binding is None:
        return None
    member, release, address, keyspace = binding
    return {"member": f"{country}/{wave}/{member}", "release": release,
            "dvc_address": address, "keyspace": keyspace}


def attach_wave(frame, evidence, *, country, wave, table):
    """Store a private V2 receipt on actual parcel rows, not Farm-level rows."""
    # The builder's own capture is the only authority. Preserve unrelated
    # attrs, but never re-emit a proof inherited from either operand.
    _write(frame, {})
    if not evidence or not _parcel_rows(frame, country=country, wave=wave, wave_only=True):
        return
    fields = _bound_fields(country, wave)
    record = {"version": 2, "role": table, "sha256": evidence.get("sha256")}
    if fields is not None and _digest(record, table, version=2) is not None:
        frame.attrs[_BOUND_WAVE_ATTR] = {**record, **fields}


def _write(frame, records):
    frame.attrs.pop(_WAVE_ATTR, None)
    frame.attrs.pop(_BOUND_WAVE_ATTR, None)
    frame.attrs.pop(ATTRS_KEY, None)
    if records:
        frame.attrs[ATTRS_KEY] = records


def _owns_attr(frame):
    return any(attr in frame.attrs for attr in (ATTRS_KEY, _WAVE_ATTR, _BOUND_WAVE_ATTR))


def is_pilot(country, table, wave=None):
    return table in _ROLES and (bool(_scope_waves(country)) if wave is None
                               else wave in _scope_waves(country))


def is_pilot_table(table):
    return table in _ROLES


def _normal_record(record, *, country, wave, table, leaf=False):
    if (country, wave) == (_COUNTRY, _WAVE):
        digest = _digest(record, table)
        if (digest is None or (not leaf and (not isinstance(record.get("keyspace"), str)
                                             or record["keyspace"] != _KEYSPACE))):
            return None
        return {"version": 1, "role": table, "sha256": digest, "keyspace": _KEYSPACE}
    fields = _bound_fields(country, wave)
    digest = _digest(record, table, version=2)
    if (fields is None or digest is None
            or any(not isinstance(record.get(k), str) or record[k] != v
                   for k, v in fields.items())):
        return None
    return {"version": 2, "role": table, "sha256": digest, **fields}


def attach_country_build(frame, parts, *, country, table, proved=None):
    """Promote proof only from each actual parcel-bearing Wave in this build."""
    if not is_pilot(country, table):
        return
    items = list(parts.items() if isinstance(parts, Mapping) else parts)
    records = {}
    for w in _scope_waves(country):
        target = {"country": country, "wave": w}
        candidates = [piece for t, piece in items if t == w]
        wave = candidates[0] if len(candidates) == 1 else None
        # An unqualified sibling can nevertheless carry target-year rows in
        # a legacy producer. It cannot inherit the selected leaf's proof.
        if ((proved is None or proved.get(w) is wave)
                and _parcel_rows(wave, wave_only=True, **target)
                and _parcel_rows(frame, **target)
                and not any(_parcel_rows(piece, **target) for t, piece in items if t != w)):
            leaf_key = _WAVE_ATTR if (country, w) == (_COUNTRY, _WAVE) else _BOUND_WAVE_ATTR
            record = _normal_record(wave.attrs.get(leaf_key), table=table, leaf=True, **target)
            if record is not None:
                records[w] = record
    _write(frame, {country: records} if records else {})


def _record(attrs, *, country, wave, table):
    countries = attrs.get(ATTRS_KEY)
    waves = countries.get(country) if isinstance(countries, Mapping) else None
    record = waves.get(wave) if isinstance(waves, Mapping) else None
    return _normal_record(record, country=country, wave=wave, table=table)


def project_country(frame, *, country, table):
    """Do not serve receipt scopes whose parcel rows are not in this result."""
    if is_pilot(country, table):
        records = capture_feature_piece(frame, country=country, table=table)
        _write(frame, {country: records} if records else {})
    elif _owns_attr(frame):
        _write(frame, {})


def capture_feature_piece(frame, *, country, table):
    if not is_pilot(country, table):
        return {}
    records = {}
    for w in _scope_waves(country):
        if _parcel_rows(frame, country=country, wave=w):
            record = _record(frame.attrs, country=country, wave=w, table=table)
            if record is not None:
                records[w] = record
    return records


def attach_feature(frame, pieces, receipts, *, table):
    """Carry just the proof from the matching parcel rows kept in the pool."""
    if not is_pilot_table(table):
        if _owns_attr(frame):
            _write(frame, {})
        return
    # A country may occur more than once. Unknown contributing fragments
    # disqualify only their own scopes; agreeing or Farm-only ones do not.
    candidates = {}
    for piece in pieces:
        if id(piece) in receipts and piece.index.names.count("country") == 1:
            for country in piece.index.get_level_values("country").unique():
                if country in _BINDINGS:
                    candidates.setdefault(country, []).append(piece)
    chosen = {}
    for country, retained in candidates.items():
        for w in _scope_waves(country):
            target = {"country": country, "wave": w, "pooled": True}
            records = [receipts[id(piece)].get(w) for piece in retained
                       if _parcel_rows(piece, **target)]
            if (records and records[0] is not None
                    and all(r == records[0] for r in records) and _parcel_rows(frame, **target)):
                chosen.setdefault(country, {})[w] = records[0]
    _write(frame, chosen)
