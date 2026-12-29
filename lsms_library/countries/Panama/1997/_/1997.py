"""Check the household supplement before publishing the ENV-97 sample."""


def sample(df):
    """A form identifies one cover and at most one factor, in the same PSU."""
    if not df.index.is_unique or df.index.get_level_values("i").isna().any():
        raise ValueError("Panama 1997 sample requires unique, nonmissing forms")
    if "_factor_v" not in df:
        # A dropped supplement leaves the cover intact. Let the loader
        # report the missing required columns and grade the cache.
        return df
    factor_v = df.pop("_factor_v")
    if (df["weight"].notna() & ~factor_v.eq(df["v"]).fillna(False)).any():
        raise ValueError("Panama 1997 sample has a factor from a different PSU")
    return df
