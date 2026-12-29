"""Formatting shared by the Tajikistan living standards surveys."""

from lsms_library.local_tools import format_id as _format_id


def v(value):
    """Give sample.v the same key as the cluster index before combining waves.

    Sample declares v as a column. Index fields already pass through
    format_id. Combining integer and floating-point survey columns first
    can append a decimal suffix to every code on a wider read (GH #2653).
    """
    return _format_id(value)
