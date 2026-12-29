import pandas as pd

from lsms_library.local_tools import format_id


def i(value):
    """Format composite household id from mesto + rbd."""
    parts = [str(int(value.iloc[k])) for k in range(len(value))]
    return format_id('-'.join(parts))


def baseline_members(df):
    """Collect 2002 serials once per household before the sample join."""
    serial = pd.to_numeric(df["_baseline"])
    return serial.dropna().groupby(level=["t", "i"]).agg(frozenset).to_frame()


def previous_members(df):
    """In lane_cla, 0 means new and 998 means no connection to last year."""
    serial = pd.to_numeric(df["_previous"])
    linked = serial[serial.gt(0) & serial.ne(998)]
    return linked.groupby(level=["t", "i"]).agg(frozenset).to_frame()


def sample(df):
    """Use the follow-up household factor as a proxy only on a member match."""
    if not df.index.is_unique:
        raise ValueError("Serbia and Montenegro 2003 sample has repeated household keys")
    columns = ["_baseline", "_previous"]
    if not set(columns).issubset(df):
        # A dropped roster cannot establish any link. Withhold the proxy
        # and let the loader report the interrupted input (output_inputs).
        return df.drop(columns=["panel_weight", *columns], errors="ignore")
    pairs = df[columns].dropna()
    matches = [not old.isdisjoint(previous)
               for old, previous in pairs.itertuples(index=False, name=None)]
    linked = pairs.index[matches]
    df["panel_weight"] = df["panel_weight"].where(df.index.isin(linked))
    return df.drop(columns=columns)
