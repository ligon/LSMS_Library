"""Private producer-backed column membership for the ordinary Country cache."""
import json

import pandas as pd


KEY = b"lsms_cache_wave_columns_v1"


class DirectYAMLSchemaOrigin(str):
    """A nonempty direct YAML result fenced at the ordinary Wave publisher."""


def decode(raw):
    """An invalid or legacy witness always leaves the row-only serve intact."""
    def distinct(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("repeated wave in column membership")
        return result

    if raw is None:
        return None
    try:
        data = json.loads(raw, object_pairs_hook=distinct)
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
