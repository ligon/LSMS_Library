"""Private raw-source proof transport for the admitted S16A plot operands."""

from collections.abc import Mapping
from contextlib import contextmanager
from hashlib import sha256
import json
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
_RAW_WAVE_ATTR = "_raw_s16a_parcel_keys_v1"
ATTRS_KEY = "_parcel_operand_sources"
_HOUSEHOLD_MAP = "household_map_sha256"
_MAP_INJECTIVE = "household_map_injective_on_admitted_ids"
_PREWALK = "raw_households_pending"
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
    """Stamp the direct producer's source and raw key state, parcel rows only."""
    # The builder's own capture is the only authority. Preserve unrelated
    # attrs, but never re-emit a proof inherited from either operand.
    _write(frame, {})
    if not evidence or not _parcel_rows(frame, country=country, wave=wave, wave_only=True):
        return
    if (country, wave) == (_COUNTRY, _WAVE):
        record = {"version": 1, "role": table, "sha256": evidence.get("sha256")}
        if _digest(record, table) is None:
            return
        frame.attrs[_WAVE_ATTR] = record
    else:
        fields = _bound_fields(country, wave)
        record = {"version": 2, "role": table, "sha256": evidence.get("sha256")}
        if fields is None or _digest(record, table, version=2) is None:
            return
        frame.attrs[_BOUND_WAVE_ATTR] = {**record, **fields}
    source = _normal_record(frame.attrs[_WAVE_ATTR if (country, wave) == (_COUNTRY, _WAVE)
                                        else _BOUND_WAVE_ATTR], country=country, wave=wave,
                            table=table, leaf=True)
    key_digest = _raw_key_digest(frame, country, wave, source)
    if key_digest is not None and not frame.attrs.get("id_converted"):
        frame.attrs[_RAW_WAVE_ATTR] = key_digest


def _write(frame, records):
    frame.attrs.pop(_WAVE_ATTR, None)
    frame.attrs.pop(_BOUND_WAVE_ATTR, None)
    frame.attrs.pop(_RAW_WAVE_ATTR, None)
    frame.attrs.pop(ATTRS_KEY, None)
    if records:
        frame.attrs[ATTRS_KEY] = records


def _owns_attr(frame):
    return any(attr in frame.attrs for attr in (ATTRS_KEY, _WAVE_ATTR, _BOUND_WAVE_ATTR,
                                                _RAW_WAVE_ATTR))


def is_pilot(country, table, wave=None):
    return table in _ROLES and (bool(_scope_waves(country)) if wave is None
                               else wave in _scope_waves(country))


def is_pilot_table(table):
    return table in _ROLES


def _walk_digest(value):
    return value if isinstance(value, str) and _HEX.fullmatch(value) else None


def _write_applied_walk(record, observed):
    if (type(observed) is tuple and len(observed) == 2
            and _walk_digest(observed[0]) is not None and type(observed[1]) is bool):
        record[_HOUSEHOLD_MAP], record[_MAP_INJECTIVE] = observed
        return True
    return False


def _normal_record(record, *, country, wave, table, leaf=False):
    if (country, wave) == (_COUNTRY, _WAVE):
        digest = _digest(record, table)
        if (digest is None or (not leaf and (not isinstance(record.get("keyspace"), str)
                                             or record["keyspace"] != _KEYSPACE))):
            return None
        normal = {"version": 1, "role": table, "sha256": digest, "keyspace": _KEYSPACE}
    else:
        fields = _bound_fields(country, wave)
        digest = _digest(record, table, version=2)
        if (fields is None or digest is None
                or any(not isinstance(record.get(k), str) or record[k] != v
                       for k, v in fields.items())):
            return None
        normal = {"version": 2, "role": table, "sha256": digest, **fields}
    if not leaf:
        walk = _walk_digest(record.get(_HOUSEHOLD_MAP))
        if walk is not None and _PREWALK not in record:
            normal[_HOUSEHOLD_MAP] = walk
            if type(record.get(_MAP_INJECTIVE)) is bool:
                normal[_MAP_INJECTIVE] = record[_MAP_INJECTIVE]
        elif _HOUSEHOLD_MAP not in record and (raw := _walk_digest(record.get(_PREWALK))):
            normal[_PREWALK] = raw
    return normal


def _leaf_receipt(frame, *, country, wave, table):
    leaf_key = _WAVE_ATTR if (country, wave) == (_COUNTRY, _WAVE) else _BOUND_WAVE_ATTR
    return _normal_record(frame.attrs.get(leaf_key), country=country,
                          wave=wave, table=table, leaf=True)


def _raw_key_digest(frame, country, wave, source):
    # All callers have already checked the parcel axes. Bind ordered raw
    # keys (including duplicates) rather than trusting a lost id_converted flag.
    i = frame.index.get_level_values("i")
    p = frame.index.get_level_values("plot_id")
    take = frame.index.get_level_values("t").isin([wave]) & ~p.isin(["Farm-level"])
    pairs = list(zip(i[take], p[take]))
    if not pairs or any(not isinstance(h, str) or not h or not isinstance(plot, str) or not plot
                        for h, plot in pairs):
        return None
    return sha256(json.dumps(["raw-s16a-parcel-keys-v1", country, wave, source, pairs],
                             sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _verified_raw_leaf(frame, country, wave, source):
    digest = _walk_digest(frame.attrs.get(_RAW_WAVE_ATTR))
    if (digest and not frame.attrs.get("id_converted")
            and digest == _raw_key_digest(frame, country, wave, source)):
        return digest
    return None


def requests_leaf_walk(frame, *, country, wave, table):
    return (_parcel_rows(frame, country=country, wave=wave, wave_only=True)
            and (record := _leaf_receipt(frame, country=country, wave=wave, table=table)) is not None
            and _verified_raw_leaf(frame, country, wave, record) is not None)


def attach_country_build(frame, parts, *, country, table, proved=None,
                         applied_walks=None, raw_households=False):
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
            record = _leaf_receipt(wave, table=table, **target)
            if record is not None:
                observed = applied_walks.get(w) if applied_walks is not None else None
                if (not _write_applied_walk(record, observed) and raw_households
                        and (raw := _verified_raw_leaf(wave, country, w, record))
                        and raw == _raw_key_digest(frame, country, w, record)):
                    record[_PREWALK] = raw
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


def _scoped_ids(frame, wave):
    return frame.index.get_level_values("i")[
        frame.index.get_level_values("t").isin([wave])]


def walk_country(frame, updated_ids, stock, *, country, table):
    """Check one observed finalizer walk, never infer historic application."""
    records = {}
    before = {}
    requested = {}
    if ATTRS_KEY in frame.attrs and is_pilot(country, table):
        for w in _scope_waves(country):
            if not _parcel_rows(frame, country=country, wave=w):
                continue
            record = _record(frame.attrs, country=country, wave=w, table=table)
            if record is not None:
                records[w] = record
                if ((raw := record.pop(_PREWALK, None))
                        and raw == _raw_key_digest(frame, country, w, record)):
                    requested[w] = None
                elif _HOUSEHOLD_MAP in record:
                    before[w] = _scoped_ids(frame, w)
    if not records:
        return stock(frame, updated_ids)
    result = (stock(frame, updated_ids, _parcel_walks=requested)
              if requested else stock(frame, updated_ids))
    for w, old in before.items():
        if not _parcel_rows(result, country=country, wave=w) or not _scoped_ids(result, w).equals(old):
            records[w].pop(_HOUSEHOLD_MAP)
            records[w].pop(_MAP_INJECTIVE, None)
    for w, walk in requested.items():
        _write_applied_walk(records[w], walk)
    _write(result, {country: records})
    return result


def capture_feature_piece(frame, *, country, table):
    if not is_pilot(country, table):
        return {}
    records = {}
    for w in _scope_waves(country):
        if _parcel_rows(frame, country=country, wave=w):
            record = _record(frame.attrs, country=country, wave=w, table=table)
            if record is not None:
                record.pop(_PREWALK, None)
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
