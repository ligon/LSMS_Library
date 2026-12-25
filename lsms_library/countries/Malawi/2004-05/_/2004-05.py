"""Wave-specific mappings for the IHS2 cover."""

import os
import sys

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '_'))


def interview_date(df):
    from _malawi_interview_dates import parsed_interview_dates

    return parsed_interview_dates(df, '2004-05', components=True)


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'rexpagg': ('total', 'household', 'year', 'spatially and temporally adjusted', 'national February/March 2004'),
        'rexpfood': ('food', 'household', 'year', 'spatially and temporally adjusted', 'national February/March 2004'),
        'rexpnfd': ('nonfood', 'household', 'year', 'spatially and temporally adjusted', 'national February/March 2004'),
    },
    'household_size': 'hhsize',
}

_CONSUMPTION_EVIDENCE = {
    'rexpagg': {
        'Period': ('variable-label', 'Total Annual HH exp'),
        'Basis': ('derived-from-data',
             'poor = (rexpagg / hhsize < povline) for every household, so '
             'rexpagg is the household total'),
        'Prices': ('derived-from-data',
             'rexpagg = rexp_cat01 + ... + rexp_cat12 exactly, each labelled '
             '"(real) Annual HH exp"; the index of the file is price_index, a '
             '"Spatial and temporal deflator"'),
        'PriceBase': ('variable-label',
             'price_index: Spatial and temporal deflator with base national '
             'February/March 2004'),
    },
    'rexpfood': {
        'Basis, Period, Prices': ('derived-from-data',
             'rexpfood = rexp_cat01 + rexp_cat11 exactly (food and drink at '
             'home, and hotels and restaurants), "(real) Annual HH exp"'),
        'PriceBase': ('variable-label',
             'price_index: Spatial and temporal deflator with base national '
             'February/March 2004'),
    },
    'rexpnfd': {
        'Basis, Period, Prices, PriceBase': ('derived-from-data', 'rexpagg = rexpfood + rexpnfd exactly'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)
