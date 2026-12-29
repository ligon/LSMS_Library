from pathlib import Path

import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe


def v(value):
    """Format cluster id."""
    return format_id(value)


def strata(value):
    """Format strata as string."""
    return format_id(value)


def _integer_pairs(frame, source):
    """Validate identifiers before format_id can truncate a fractional key."""
    numbers = frame.apply(pd.to_numeric, errors="coerce")
    if numbers.empty or not numbers.mod(1).eq(0).fillna(False).all(axis=None):
        raise ValueError(f"PIHS {source} requires complete integer pairs")
    return numbers


def _cluster_weights(path):
    """Read the two-column PIHS cluster/factor export, retaining even 88."""
    pairs = get_dataframe(path, missing_codes=False)
    if [str(c).strip().casefold() for c in pairs.columns] != ["clust", "weight"]:
        raise ValueError("PIHS WEIGHTS.DAT requires CLUST followed by WEIGHT")
    # The native DAT reader returns the standalone DOS terminator as a row
    # (GH #2053). Never discard an incomplete numeric record or an interior row.
    if (len(pairs) and str(pairs.iloc[-1, 0]) == "\x1a"
            and pd.isna(pairs.iloc[-1, 1])):
        pairs = pairs.iloc[:-1]
    pairs = _integer_pairs(pairs, "WEIGHTS.DAT")
    clusters = pairs.iloc[:, 0].map(format_id)
    if clusters.duplicated().any():
        raise ValueError("PIHS WEIGHTS.DAT has duplicate clusters")
    factors = pairs.iloc[:, 1].astype("float64")
    if factors.le(0).any():
        raise ValueError("PIHS WEIGHTS.DAT requires positive raising factors")
    return factors.set_axis(clusters)


def sample(df):
    """Attach PIHS raising factors via F01A, keeping the cover/region union."""
    data = Path(__file__).parent.parent / "Data"
    roster = get_dataframe(data / "F01A.DTA", columns=["hid", "pid", "clust"],
                           convert_categoricals=False, missing_codes=False)
    if roster.pid.isna().any() or roster.duplicated(["hid", "pid"]).any():
        raise ValueError("PIHS F01A requires complete keys and unique people")
    links = _integer_pairs(roster[["hid", "clust"]], "F01A.DTA").drop_duplicates()
    households = links.hid.map(format_id)
    if households.duplicated().any():
        raise ValueError("PIHS F01A has multiple clusters for one household")
    sample_ids = df.index.get_level_values("i")
    if df.index.has_duplicates or sample_ids.hasnans:
        raise ValueError("PIHS sample requires unique, nonmissing household keys")

    # A cover cluster alone confers no eligibility. Conversely, a household
    # present only in REGIONS can have a verified link despite a blank v.
    clusters = links.clust.map(format_id).set_axis(households)
    linked = clusters.reindex(sample_ids).set_axis(df.index)
    if (linked.notna() & df.v.notna() & linked.ne(df.v)).any():
        raise ValueError("PIHS F01A and the cover disagree on household cluster")
    factors = linked.map(_cluster_weights(data / "WEIGHTS.DAT"))
    # A single cross-section has one producer factor for both columns.
    return df.assign(weight=factors, panel_weight=factors)
