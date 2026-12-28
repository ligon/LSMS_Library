"""India 1997–98 sample formatting."""


def sample(frame):
    """Apply the country's label table on direct wave reads too (GH #1577).

    The wave API returns before Country finalization. The strata table
    removes a leading blank from the two Bihar labels on both paths.
    """
    from lsms_library.country import _apply_build_categorical_mappings

    return _apply_build_categorical_mappings("India", frame)
