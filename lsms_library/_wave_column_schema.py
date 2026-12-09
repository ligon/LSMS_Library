"""Private producer-backed column membership for the ordinary Country cache."""
import json
from contextvars import ContextVar
from dataclasses import dataclass

import numpy as np
import pandas as pd


KEY = b"lsms_cache_wave_columns_v1"
WAVE_KEY = b"lsms_wave_yaml_columns_v1"
EMPTY_KEY = b"lsms_cache_empty_yaml_waves_v1"
ABSENT_KEY = b"lsms_cache_no_wave_producer_v1"
ESS3_ROSTER_DTYPE_KEY = b"lsms_cache_ethiopia_ess3_roster_dtype_v1"
ESS3_ROSTER_WAVE_DTYPE_KEY = b"lsms_wave_ethiopia_ess3_roster_dtype_v1"
ESS3_ROSTER = ("Ethiopia", "household_roster", "2015-16", "MonthsAway")


class DirectYAMLSchemaOrigin(str):
    """A direct YAML result, either freshly emitted or proved on reuse."""

    def __new__(cls, kind, opening_hash=None):
        result = super().__new__(cls, kind)
        result.opening_hash = opening_hash
        return result


class OpaqueCurrentYAMLOrigin(str):
    """A same-open current artifact without a receipt, not proof of its rows."""


class DirectYAMLEmptySchemaOrigin(str):
    """A stock YAML producer returned zero rows under its opening input hash."""


@dataclass
class WaveReadEvidence:
    country: str
    table: str
    wave: str
    frame: pd.DataFrame | None = None
    opaque: pd.DataFrame | None = None
    ess3_dtype_generation: str | None = None


@dataclass
class CountryWaveReadEvidence:
    """Facts from a same-open ordinary Country hit, not new producer proof."""

    frame: pd.DataFrame | None = None
    generation: str | None = None
    coverage: tuple[str, ...] = ()
    proved: frozenset[str] = frozenset()
    receipts_valid: bool = False


WAVE_READ_EVIDENCE: ContextVar[WaveReadEvidence | None] = ContextVar(
    "lsms_wave_column_read_evidence", default=None)
# The exact stock getter invoked by the ordinary no-cache Country writer.
NO_CACHE_WAVE: ContextVar[tuple[object, str] | None] = ContextVar(
    "lsms_no_cache_wave_column_observation", default=None)
# Exact Wave and table for initial observation (no generation supplied),
# or for a subsequently admitted stock replay with its own opening key.
LOCAL_SHOCK_WAVE: ContextVar[tuple[object, str, str | None] | None] = ContextVar(
    "lsms_local_shock_wave_observation", default=None)


def ess3_roster_dtype_record(country_hash, wave_hash):
    """One positive dtype witness for a reviewed ESS3 Wave or Country cache."""
    record = dict(scope=list(ESS3_ROSTER), wave_hash=wave_hash, dtype="int32")
    if country_hash is not None:
        record["country_hash"] = country_hash
    return record


def observes_ess3_roster_int32(frame):
    column = ESS3_ROSTER[3]
    return (not frame.empty and frame.columns.is_unique and column in frame
            and frame[column].dtype == np.dtype("int32"))


def matches_ess3_roster_dtype(raw, country_hash, wave_hash):
    if raw is None or wave_hash is None:
        return False
    try:
        found = json.loads(raw, object_pairs_hook=_unique_object)
    except (ValueError, TypeError, RecursionError):
        return False  # An unreadable optional type receipt supplies no proof.
    return found == ess3_roster_dtype_record(country_hash, wave_hash)


def restore_ess3_roster_dtype(frame):
    """Inverse of the admitted int32 -> float64 promotion, not type inference."""
    column = ESS3_ROSTER[3]
    if (frame.empty or not frame.columns.is_unique or column not in frame
            or frame[column].dtype != np.dtype("float64")):
        return frame
    values = frame[column].to_numpy(copy=False)
    info = np.iinfo("int32")
    if (not np.isfinite(values).all() or (values < info.min).any()
            or (values > info.max).any() or not np.equal(values, np.trunc(values)).all()):
        return frame
    restored = values.astype("int32")
    # Extra consistency check only. It cannot establish the source dtype.
    if not np.array_equal(restored.astype("float64").view("uint64"), values.view("uint64")):
        return frame
    result = frame.copy(deep=False)
    result[column] = restored
    return result


def _unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate key in column membership")
    return result


def decode(raw):
    """An invalid or legacy witness always leaves the row-only serve intact."""
    if raw is None:
        return None
    try:
        data = json.loads(raw, object_pairs_hook=_unique_object)
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict) or not data:
        return None
    if not all(
        wave and isinstance(names, list) and names
        and all(isinstance(name, str) for name in names)
        and len(set(names)) == len(names) for wave, names in data.items()
    ):
        return None
    return data


def capture(frame, wave):
    """Only one actual nonempty wave contributes an ordered column list."""
    if (not isinstance(frame, pd.DataFrame) or frame.empty
            or 't' not in frame.index.names or not frame.columns.is_unique
            or not len(frame.columns)
            or not all(isinstance(c, str) for c in frame.columns)):
        return None
    if set(map(str, frame.index.get_level_values('t').unique())) != {str(wave)}:
        return None
    return frame.columns.tolist()


def wave_record(frame, country, table, wave):
    names = capture(frame, wave)
    if names is None:
        return None
    return dict(country=country, table=table, wave=wave, columns=names)


def matches_wave_record(raw, frame, country, table, wave):
    if raw is None:
        return False
    try:
        found = json.loads(raw, object_pairs_hook=_unique_object)
    except (ValueError, TypeError):
        return False
    if not isinstance(found, dict):
        return False
    return found == wave_record(frame, country, table, wave)


# This is a schema-only format. In particular, no categorical levels, index
# members, arbitrary extension types, or frame attrs may be materialized here.
_EMPTY_DTYPES = frozenset(
    ['object', 'bool', 'boolean', 'float16', 'float32', 'float64', 'Float32', 'Float64']
    + [f'{prefix}{size}' for prefix in ('int', 'uint', 'Int', 'UInt')
       for size in (8, 16, 32, 64)]
    + [f'{kind}64[{unit}]' for kind in ('datetime', 'timedelta') for unit in ('s', 'ms', 'us', 'ns')]
)


def _dtype_token(dtype):
    if isinstance(dtype, pd.StringDtype):
        if dtype.storage in ('python', 'pyarrow'):
            return ['string', dtype.storage, 'NA' if dtype.na_value is pd.NA else 'nan']
        return None
    name = str(dtype)
    if name in _EMPTY_DTYPES and pd.api.types.pandas_dtype(name) == dtype:
        return name
    return None


def _dtype_from_token(token):
    if isinstance(token, str) and token in _EMPTY_DTYPES:
        return pd.api.types.pandas_dtype(token)
    if (isinstance(token, list) and len(token) == 3 and token[0] == 'string'
            and token[1] in ('python', 'pyarrow') and token[2] in ('NA', 'nan')):
        return pd.StringDtype(storage=token[1], na_value=pd.NA if token[2] == 'NA' else np.nan)
    raise ValueError('unsupported empty schema dtype')


def _empty_description(frame):
    if (not isinstance(frame, pd.DataFrame) or len(frame) or frame.attrs
            or frame.columns.name is not None or not len(frame.columns)
            or not isinstance(frame.index, pd.MultiIndex) or 't' not in frame.index.names):
        return None
    description = {}
    for axis, names, dtypes in (
            ('columns', frame.columns, frame.dtypes),
            ('index', frame.index.names, (level.dtype for level in frame.index.levels))):
        if (not all(isinstance(name, str) and name for name in names)
                or len(names) != len(set(names))):
            return None
        items = [[name, _dtype_token(dtype)] for name, dtype in zip(names, dtypes)]
        if any(token is None for _, token in items):
            return None
        description[axis] = items
    return description


def _empty_frame(description):
    if not isinstance(description, dict) or set(description) != {'columns', 'index'}:
        return None
    try:
        arrays = {}
        for axis, entries in description.items():
            if not isinstance(entries, list) or not entries:
                return None
            fields = {}
            for entry in entries:
                if not isinstance(entry, list) or len(entry) != 2:
                    return None
                name, token = entry
                if not isinstance(name, str) or not name or name in fields:
                    return None
                fields[name] = pd.array([], dtype=_dtype_from_token(token))
            arrays[axis] = fields
        index = pd.MultiIndex.from_arrays(list(arrays['index'].values()), names=list(arrays['index']))
        frame = pd.DataFrame(arrays['columns'], index=index)
    except (ValueError, TypeError, ImportError):
        return None
    return frame if _empty_description(frame) == description else None


def capture_empty(frame):
    """Allow an actual zero-row schema only if its dtype layout round-trips."""
    description = _empty_description(frame)
    return description if _empty_frame(description) is not None else None


def decode_empty(raw):
    """Restore ordered, typed, value-free empty emissions from a current footer."""
    try:
        proof = json.loads(raw, object_pairs_hook=_unique_object)
    except (ValueError, TypeError):
        return {}, False
    return restore_empty(proof)


def restore_empty(proof):
    if (not isinstance(proof, dict) or set(proof) != {'waves', 'no_country_builder'}
            or type(proof['no_country_builder']) is not bool
            or not isinstance(proof['waves'], dict) or not proof['waves']):
        return {}, False
    restored = {wave: _empty_frame(shape) for wave, shape in proof['waves'].items() if wave}
    if len(restored) != len(proof['waves']) or any(frame is None for frame in restored.values()):
        return {}, False
    return restored, proof['no_country_builder']


def decode_absence(raw):
    """A structural receipt is neither a schema nor a coverage manifest."""
    try:
        waves = json.loads(raw)
    except (ValueError, TypeError):
        return frozenset()
    if (not isinstance(waves, list) or not all(isinstance(w, str) and w for w in waves)
            or len(set(waves)) != len(waves)):
        return frozenset()
    return frozenset(waves)


def _covered_receipt_waves(covered, evidence, empty, absent):
    claimed = evidence.keys() | empty.keys() | absent
    if (not claimed <= covered or evidence.keys() & empty.keys()
            or (evidence.keys() | empty.keys()) & absent):
        return None
    return claimed


def country_receipts_match_open_frame(frame, coverage, evidence, empty, absent):
    """Decline recovery on contradictory claims anywhere in this opened file."""
    evidence = evidence or {}
    claimed = _covered_receipt_waves(set(coverage), evidence, empty, absent)
    if (claimed is None or len(coverage) != len(set(coverage))
            or 't' not in frame.index.names or not frame.columns.is_unique):
        return False
    if not claimed:
        return True  # an opaque file is different from a contradictory one
    frame_columns = set(frame.columns)
    if any(not set(columns) <= frame_columns for columns in evidence.values()):
        return False
    with_rows = set(map(str, frame.index.unique('t')))
    return evidence.keys() <= with_rows and not ((empty.keys() | absent) & with_rows)


def ess3_roster_pool_matches(frame, coverage, evidence):
    """All and only the positive resident contributors must agree with the opened pool."""
    return (bool(evidence) and set(coverage) == evidence.keys()
            and country_receipts_match_open_frame(frame, coverage, evidence, {}, frozenset())
            and set(map(str, frame.index.unique('t'))) == set(coverage)
            and set(frame.columns) == {col for names in evidence.values() for col in names})


def select(frame, requested, coverage, evidence, *, empty=None, absent=frozenset(),
           combine_empty=None):
    """Project a row-restricted current frame using proven producer emissions."""
    if (not coverage or not isinstance(frame, pd.DataFrame)
            or 't' not in frame.index.names or not frame.columns.is_unique):
        return frame
    evidence = evidence or {}
    empty = empty or {}
    wanted = tuple(str(wave) for wave in requested)
    covered = set(map(str, coverage))
    if (not wanted or not set(wanted) < covered
            or _covered_receipt_waves(covered, evidence, empty, absent) is None):
        return frame
    if not len(frame):
        if (combine_empty is not None and empty.keys() & set(wanted)
                and set(wanted) <= (empty.keys() | absent)):
            # A structural absence contributes no frame. The successful
            # empties still supply their own shape in requested order.
            return combine_empty([empty[wave] for wave in wanted if wave in empty])
        return frame
    with_rows = [wave for wave in wanted if wave not in empty and wave not in absent]
    if (not set(with_rows) <= evidence.keys()
            or set(map(str, frame.index.get_level_values('t').unique())) != set(with_rows)):
        return frame
    names = list(dict.fromkeys(c for wave in with_rows for c in evidence[wave]))
    if not names or not set(names) <= set(frame.columns) or names == list(frame.columns):
        return frame
    other = frame.columns.difference(names, sort=False)
    if len(other) and frame.loc[:, other].notna().any(axis=None):
        return frame  # contradictory metadata cannot cost a recorded value
    projected = frame.loc[:, names]
    projected.attrs = dict(frame.attrs)
    return projected
