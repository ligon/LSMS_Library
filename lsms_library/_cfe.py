"""A picklable CFE helper shared by transformations and country formatters."""


def use_indices(df, idxnames):
    """Select index levels with CFE, loading it only on first use."""
    # A local "from ... import ..." would also load CFE during country
    # fingerprinting, when _build_registry._import_map resolves those imports.
    import cfe.df_utils as df_utils

    return df_utils.use_indices(df, idxnames)
