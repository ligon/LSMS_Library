"""Formatting functions for Tanzania 2020-21."""
import importlib.util
from pathlib import Path
import pandas as pd
import lsms_library.local_tools as _tools
from lsms_library.local_tools import format_id

# Keep the configured Wave path: the mapping itself may be a symlink.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'tanzania.py'

_RESIDENT_STATUS = 'HOUSEHOLD FOUND - ORIGINAL LOCATION'
_BOOSTER = 'BOOSTER SAMPLE (NEW HOUSEHOLD)'


def v(x):
    """Ensure cluster ID is a clean string (strip .0 from float)."""
    return format_id(x)


def cluster_features(df):
    """Restrict the cluster grain to households resident in the cluster (GH #323).

    NPS Y5 states residency outright.  `hh_tracking_status` distinguishes a
    household FOUND AT ITS ORIGINAL LOCATION from one found at a NEW one, and
    `tracking_class` marks the BOOSTER households, which were drawn fresh in
    2020-21 and are therefore in their cluster by construction.  Everything else
    -- households tracked to a new location, and the 1,269 split-off rows -- is
    carrying its parent's `y5_cluster` while living somewhere else.

    Contested cluster-attribute cells: 557 of 1,254 before, 51 of 1,455 after,
    and the cluster count RISES 418 -> 485 because the booster clusters, whose
    `clusterid` was blank, stop being deleted on a NaN key.  The 51 that remain
    are within-region: 7 clusters disagree on Region, 31 on District and 13 on
    Rural, which is what a 2012-2020 district split and an EA straddling a town
    boundary look like.  Reported, not resolved.
    """
    status = df['_status'].astype(str).str.upper().str.strip()
    cls = df['_class'].astype(str).str.upper().str.strip()
    resident = (status == _RESIDENT_STATUS) | (cls == _BOOSTER)
    out = df.drop(columns=['_status', '_class'])
    # This wave alone writes its place names in mixed case ('arusha', 'meru',
    # 'ARUSHA URBAN' all occur); 2008-15 and 2019-20 are uppercase.  Normalise
    # so a cluster's Region is the same string across waves and two spellings of
    # one district stop counting as a disagreement.
    for col in ('Region', 'District'):
        out[col] = out[col].map(
            lambda x: pd.NA if pd.isna(x) else str(x).strip().upper())
    if not bool(resident.any()):           # pragma: no cover - defensive
        return out
    # Bind the formatter to the same country source named by this Wave's key.
    spec = importlib.util.spec_from_file_location('_tanzania_cluster_country', _COUNTRY_SOURCE)
    tanzania = importlib.util.module_from_spec(spec)
    _tools._exec_declared_source_module(spec, tanzania)
    return tanzania.keep_cluster_residents(out, region='Region', scheme='y5',
                                           extra_mask=resident.to_numpy(),
                                           label='2020-21')


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'expm': ('total', 'household', 'year', 'nominal', None),
        'foodIN': ('food', 'household', 'year', 'nominal', None),
        'foodOUT': ('food away from home', 'household', 'year', 'nominal', None),
        'rent_exp': ('rent', 'household', 'year', 'nominal', None),
        'dur_exp': ('durables', 'household', 'year', 'nominal', None),
    },
    'household_size': 'hhsize',
}

_CONSUMPTION_EVIDENCE = {
    'expm': {
        'Basis, Period, Prices': ('variable-label', 'Total consumption, annual, nominal, hh'),
    },
    'foodIN': {
        'Component, Basis, Period, Prices': ('variable-label',
             'Food, beverages, alcohol: at home, annual, nominal, hh'),
    },
    'foodOUT': {
        'Component, Basis, Period, Prices': ('variable-label',
             'Food, beverages, alcohol and tobacco: outside of home, annual, '
             'nominal, hh'),
    },
    'rent_exp': {
        'Component, Basis, Period, Prices': ('variable-label', 'Housing/rent (imputed), annual, nominal, hh'),
    },
    'dur_exp': {
        'Component, Basis, Period, Prices': ('variable-label',
             'Durables expenditures (user cost), annual, nominal, hh'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)
