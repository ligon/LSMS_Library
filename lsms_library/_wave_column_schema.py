"""Private producer-backed column membership for the ordinary Country cache."""
import json
from contextvars import ContextVar
from dataclasses import dataclass

import pandas as pd


KEY = b"lsms_cache_wave_columns_v1"
WAVE_KEY = b"lsms_wave_yaml_columns_v1"


class DirectYAMLSchemaOrigin(str):
    """A direct YAML result, either freshly emitted or proved on reuse."""


@dataclass
class WaveReadEvidence:
    country: str
    table: str
    wave: str
    frame: pd.DataFrame | None = None


WAVE_READ_EVIDENCE: ContextVar[WaveReadEvidence | None] = ContextVar(
    "lsms_wave_column_read_evidence", default=None)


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


def select(frame, requested, coverage, evidence):
    """Project an already row-restricted current frame, not other artifacts."""
    if (not evidence or not coverage or not isinstance(frame, pd.DataFrame)
            or frame.empty or 't' not in frame.index.names or not frame.columns.is_unique):
        return frame
    wanted = tuple(str(wave) for wave in requested)
    covered = set(map(str, coverage))
    if (not wanted or not set(wanted) < covered or not set(wanted) <= evidence.keys()
            or not evidence.keys() <= covered
            or set(map(str, frame.index.get_level_values('t').unique())) != set(wanted)):
        return frame
    names = list(dict.fromkeys(c for wave in wanted for c in evidence[wave]))
    if not names or not set(names) <= set(frame.columns) or names == list(frame.columns):
        return frame
    other = frame.columns.difference(names, sort=False)
    if len(other) and frame.loc[:, other].notna().any(axis=None):
        return frame  # contradictory metadata cannot cost a recorded value
    projected = frame.loc[:, names]
    projected.attrs = dict(frame.attrs)
    return projected
