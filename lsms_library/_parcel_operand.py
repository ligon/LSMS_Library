"""Private raw-source proof transport for the admitted S16A plot operands."""

from collections import Counter
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import json
from math import isfinite
from numbers import Real
from pathlib import Path
import re

import numpy as np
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
_RETURNED = "returned_parcel_grain_sha256"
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
                returned = _walk_digest(record.get(_RETURNED))
                if returned is not None:
                    normal[_RETURNED] = returned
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


def _axis(frame, name, alias=None, *, index_only=False):
    choices = []
    for label in (name, alias) if alias else (name,):
        nlevels = frame.index.names.count(label)
        ncolumns = (frame.columns == label).sum()
        if nlevels + ncolumns > 1:
            raise ValueError("ambiguous parcel coordinate")
        if nlevels == 1:
            choices.append((frame.index.get_level_values(label), True))
        elif ncolumns == 1:
            choices.append((pd.Index(frame[label]), False))
    if len(choices) > 1:
        raise ValueError("ambiguous parcel aliases")
    if choices and (choices[0][1] or not index_only):
        return choices[0][0]
    return None


def _returned_cut(frame, country, wave, table):
    """Use the actual cut and native grain, not Feature's fabricated levels."""
    if not isinstance(frame, pd.DataFrame):
        return None
    fields = [("i", None), ("plot_id", "plot")]
    inputs = table == "plot_inputs"
    if inputs:
        fields += [("input", None), ("crop", "j")]
        if country in ("Burkina_Faso", "Niger"):
            fields.append(("u", None))
        if country == "Niger":
            fields.append(("input_obs", None))
    try:
        # nitrogen_kg groups t/i/plot only from the numerator index. The area
        # reducer does allow columns. Conflicting alias representations would
        # otherwise let the check and the reducer see different coordinates.
        t, c = _axis(frame, "t", index_only=inputs), _axis(frame, "country")
        levels = [_axis(frame, level, alias, index_only=inputs and pos < 2)
                  for pos, (level, alias) in enumerate(fields)]
    except ValueError:
        return None
    if t is None or any(level is None for level in levels):
        return None
    take = t.isin([wave]) & ~levels[1].isin(["Farm-level"])
    if c is not None:
        take &= c.isin([country])
    positions = pd.RangeIndex(len(frame))[take]
    axes = tuple(level[take] for level in levels)
    if not len(positions) or any(
            any(not isinstance(value, str) or not value for value in axis.unique()) for axis in axes):
        return None
    return axes, positions


def _returned_digest(axes, country, wave, record):
    authority = {k: v for k, v in record.items() if k != _RETURNED}
    # Encode the exact coordinate multiset without serializing each row's
    # repeated text. Sorted dictionaries and fixed-width, little-endian
    # codes are lossless. Sorting the code tuples retains multiplicity
    # and tolerates permutations without relying on a per-row hash.
    encoded = [pd.factorize(axis.astype(object), sort=True) for axis in axes]
    codes, labels = zip(*encoded)
    header = ["returned-s16a-dictionary-grain-v1", country, wave, authority,
              len(axes[0]), [label.tolist() for label in labels]]
    out = sha256(json.dumps(header, sort_keys=True, separators=(",", ":")).encode())
    order = np.lexsort(codes[::-1])
    out.update(np.column_stack([col[order] for col in codes]).astype('<i8', copy=False).tobytes())
    return out.hexdigest()


def _verified_returned_cut(frame, country, wave, table, record):
    stored = record.get(_RETURNED)
    if stored is None:
        return None
    got = _returned_cut(frame, country, wave, table)
    return got if got is not None and stored == _returned_digest(got[0], country, wave, record) else None


def project_country(frame, *, country, table):
    """Do not serve receipt scopes whose parcel rows are not in this result."""
    if is_pilot(country, table):
        records = _published_records(frame, country, table)
        for w, record in records.items():
            if _RETURNED in record:
                if _verified_returned_cut(frame, country, w, table, record) is None:
                    record.pop(_RETURNED)
            elif _MAP_INJECTIVE in record:
                got = _returned_cut(frame, country, w, table)
                if got is not None:
                    record[_RETURNED] = _returned_digest(got[0], country, w, record)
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
            records[w].pop(_RETURNED, None)
    for w, walk in requested.items():
        _write_applied_walk(records[w], walk)
    _write(result, {country: records})
    return result


def _published_records(frame, country, table):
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


def capture_feature_piece(frame, *, country, table):
    records = _published_records(frame, country, table)
    for w, record in records.items():
        if _RETURNED in record and _verified_returned_cut(frame, country, w, table, record) is None:
            record.pop(_RETURNED)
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
            cuts = [(piece, receipts[id(piece)].get(w)) for piece in retained
                    if _parcel_rows(piece, **target)]
            if not cuts or any(r is None for _, r in cuts) or not _parcel_rows(frame, **target):
                continue
            records = [{k: v for k, v in r.items() if k != _RETURNED} for _, r in cuts]
            record = records[0]
            if any(r != record for r in records):
                continue
            # Check each retained *post*-alignment fragment against its own
            # pre-alignment Country cut, then the actual pooled multiset.
            checked = [_verified_returned_cut(piece, country, w, table, r) for piece, r in cuts]
            if all(cut is not None for cut in checked):
                actual = _returned_cut(frame, country, w, table)
                if actual is not None:
                    if len(checked) == 1 and all(a.equals(b) for a, b in zip(actual[0], checked[0][0])):
                        record[_RETURNED] = cuts[0][1][_RETURNED]
                    else:
                        parts = zip(*(cut[0] for cut in checked))
                        combined = tuple(group[0].append(group[1:]) for group in parts)
                        expected = _returned_digest(combined, country, w, record)
                        if _returned_digest(actual[0], country, w, record) == expected:
                            record[_RETURNED] = expected
            chosen.setdefault(country, {})[w] = record
    _write(frame, chosen)


@dataclass(frozen=True)
class _JoinAdmission:
    status: str
    admitted: frozenset[tuple[str, str]] = frozenset()
    repeated_inputs: frozenset[tuple[str, str]] = frozenset()
    repeated_areas: frozenset[tuple[str, str]] = frozenset()
    invalid_area: frozenset[tuple[str, str]] = frozenset()


def check_returned_pair(plot_inputs, plot_features, *, country, wave):
    """Describe compatible returned parcel keys before either stock reduction.

    No routing, filtering, or numerator conversion is implied. The caller
    must still decide what to do with parcels without this evidence.
    """
    frames = (plot_inputs, plot_features)
    if (not isinstance(country, str) or not isinstance(wave, str)
            or not is_pilot(country, "plot_inputs", wave)
            or not all(isinstance(f, pd.DataFrame) for f in frames)):
        return _JoinAdmission("unproved_scope")
    try:
        country_axes = [_axis(f, "country") for f in frames]
    except ValueError:
        return _JoinAdmission("unproved_scope")
    if any(axis is not None and axis.isna().any() for axis in country_axes):
        return _JoinAdmission("unproved_scope")
    if (any(axis is None for axis in country_axes)
            and (any(axis is not None for axis in country_axes)
                 or any(not isinstance(f.attrs.get("country"), str)
                        or f.attrs["country"] != country for f in frames))):
        return _JoinAdmission("unproved_scope")
    roles = ("plot_inputs", "plot_features")
    records = [_record(f.attrs, country=country, wave=wave, table=r) for f, r in zip(frames, roles)]
    if any(record is None for record in records):
        return _JoinAdmission("unproved_source")
    left, right = records
    compared = ("version", "sha256", "keyspace", "member", "release", "dvc_address", _HOUSEHOLD_MAP)
    if any(left.get(key) != right.get(key) for key in compared):
        return _JoinAdmission("different_source_or_walk")
    if left.get(_MAP_INJECTIVE) is False or right.get(_MAP_INJECTIVE) is False:
        return _JoinAdmission("noninjective_walk")
    if left.get(_MAP_INJECTIVE) is not True or right.get(_MAP_INJECTIVE) is not True:
        return _JoinAdmission("unproved_walk")
    cuts = [_verified_returned_cut(f, country, wave, r, rec)
            for f, r, rec in zip(frames, roles, records)]
    if any(cut is None for cut in cuts):
        return _JoinAdmission("unproved_returned_cut")
    (num_axes, _), (area_axes, positions) = cuts
    num, area = list(zip(*num_axes)), list(zip(*area_axes))
    columns = (plot_features.columns == "Area").sum()
    if columns != 1:
        return _JoinAdmission("unproved_area")
    joined = {r[:2] for r in num}.intersection(area)
    repeated_inputs = {r[:2] for r, n in Counter(num).items() if n > 1 and r[:2] in joined}
    repeated_areas = {r for r, n in Counter(area).items() if n > 1 and r in joined}
    areas = pd.to_numeric(plot_features["Area"].iloc[positions], errors="coerce")
    invalid_area = {r for r, value in zip(area, areas)
                    if r in joined and (not isinstance(value, Real) or isinstance(value, bool)
                                        or not isfinite(value) or value <= 0)}
    admitted = joined - repeated_inputs - repeated_areas - invalid_area
    return _JoinAdmission("checked", *(frozenset(r) for r in
                           (admitted, repeated_inputs, repeated_areas, invalid_area)))
