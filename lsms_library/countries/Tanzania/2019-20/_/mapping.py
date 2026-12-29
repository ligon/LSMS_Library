"""Formatting functions for Tanzania 2019-20."""
import importlib.util
from pathlib import Path
import pandas as pd
import lsms_library.local_tools as _tools
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

# Keep the configured Wave path: the mapping itself may be a symlink.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'tanzania.py'

_RESIDENT_STATUS = 'HOUSEHOLD FOUND - ORIGINAL LOCATION'
SPLIT_OFF_PARENT_DERIVATION = 'Tanzania::sample::split-off-parent-cluster'


class SplitOffClusterError(Exception):
    """A split-off's `y4_hhid` has frame households in more than one cluster.

    Subclasses `Exception`, as `IdWalkError` does.  `_join_v_from_sample` catches
    `ValueError`, `KeyError`, `FileNotFoundError` and `AttributeError`, and the
    derived-table paths catch `RuntimeError` too, so any of those would serve
    every Tanzania household table with no `v` in any wave and only a warning.
    """


def v(x):
    """Ensure cluster ID is a clean string (strip .0 from float)."""
    return format_id(x)


def _has_sdd_cluster(series):
    """True for a FRAME household.  Stata writes an unpopulated STRING variable
    as '', not as missing, so `.notna()` alone would call every split-off frame."""
    return series.map(lambda x: not (pd.isna(x) or str(x).strip() in ('', 'nan', '<NA>')))


def derive_split_off_parent_cluster(df):
    """Give a split-off with a stray `clusterid` its parent's cluster (GH #1441).

    A split-off (`sdd_cluster` blank) carries a `clusterid` that is not a sampling
    cluster.  Where that id is in no frame cluster and a frame household has the
    same `y4_hhid`, `v` becomes that household's `clusterid`, which is what a
    tracked household carries, and the row gets the registry key.  Everything else
    keeps its `v`: a frame household, a split-off whose id is a frame cluster, and
    a split-off with no frame household on its `y4_hhid`.  `strata`, `Rural` and the
    weights stay this household's own.

    Args:
        df: the `sample` frame, with `v`, `_frame` (`sdd_cluster`) and `_y4_hhid`.

    Returns:
        A copy without the two helper columns, with `v` rekeyed and `Derivation`
        added.

    Raises:
        SplitOffClusterError: if the frame households on a split-off's `y4_hhid`
            span more than one cluster, so that there is no one parent cluster
            to take.
    """
    in_frame = _has_sdd_cluster(df['_frame']).to_numpy(dtype=bool)
    frame = df[in_frame]
    stray = ~in_frame & ~df['v'].isin(set(frame['v'])).to_numpy()
    clusters = {y4: set(g) for y4, g in frame.groupby('_y4_hhid')['v']}
    parents = df['_y4_hhid'].map(clusters)
    rekey = stray & parents.notna().to_numpy()
    if (parents[rekey].map(len) > 1).any():
        raise SplitOffClusterError('sample 2019-20: a split-off\'s y4_hhid has frame '
                                   'households in more than one cluster (GH #1441)')
    out = df.drop(columns=['_frame', '_y4_hhid'])
    out.loc[rekey, 'v'] = parents[rekey].map(lambda s: next(iter(s)))
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out.loc[rekey, 'Derivation'] = SPLIT_OFF_PARENT_DERIVATION
    return out


def inputs_split_off_parent_cluster():
    """The raw cover answers at `(t, i)`, every household: a parent's cluster is
    on a frame household's row, not on the split-off's."""
    raw = get_dataframe(countries_root() / 'Tanzania' / '2019-20' / 'Data' / 'HH_SEC_A.dta')
    out = raw[['sdd_hhid', 'y4_hhid', 'clusterid', 'sdd_cluster']].assign(
        t='2019-20', i=raw['sdd_hhid'])
    return out.set_index(['t', 'i'])


def sample(df):
    """`df_edit` hook for `sample`."""
    return derive_split_off_parent_cluster(df)


def cluster_features(df):
    """Select frame households to describe the SDD cluster (GH #323, #1497).

    Exclude the 326 split-offs whose sdd_cluster is blank. Prefer households
    found at their original location whose t0_region agrees with the cluster
    code. Where none qualify, keep the cluster's frame households. This
    selects 664 of 679 original-location households plus 15 new-location
    households in four fallback clusters. Both groups supply frame addresses.

    Of 147 clusters, 1 has conflicting regions, 35 have conflicting districts
    and 36 have conflicting settlement classifications. The grain audit
    reports those disagreements before the cluster reduction.
    """
    # This exact trap cost a measurement round: 63 rows dropped instead of 389.
    frame = _has_sdd_cluster(df['_frame'])
    out = df[frame.to_numpy()].drop(columns='_frame')
    if len(out) == 0:                      # pragma: no cover - defensive
        return df.drop(columns=['_frame', '_status'])
    # Of the frame households, only those found AT THEIR ORIGINAL LOCATION are
    # still in the cluster; `HOUSEHOLD FOUND - NEW LOCATION` means the survey
    # followed them somewhere else.  This is the wave's own statement of
    # residency, so it takes precedence over the geocode test -- which then
    # still runs, and catches the frame households whose recorded t0 region is
    # not the region in their own cluster's code.
    resident = (out['_status'].astype(str).str.upper().str.strip()
                == _RESIDENT_STATUS)
    out = out.drop(columns='_status')
    # Bind the formatter to the same country source named by this Wave's key.
    spec = importlib.util.spec_from_file_location('_tanzania_cluster_country', _COUNTRY_SOURCE)
    tanzania = importlib.util.module_from_spec(spec)
    _tools._exec_declared_source_module(spec, tanzania)
    return tanzania.keep_cluster_residents(out, region='Region', scheme='sdd',
                                           extra_mask=resident.to_numpy(),
                                           label='2019-20')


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
        'expmR': ('total', 'household', 'year', 'spatially and temporally adjusted', 'NPS-SDD 2019-20'),
        'foodIN': ('food', 'household', 'year', 'nominal', None),
        'foodINR': ('food', 'household', 'year', 'spatially and temporally adjusted', 'NPS-SDD 2019-20'),
        'foodOUT': ('food away from home', 'household', 'year', 'nominal', None),
        'foodOUTR': ('food away from home', 'household', 'year', 'spatially and temporally adjusted', 'NPS-SDD 2019-20'),
    },
    'household_size': 'hhsize',
}

_CONSUMPTION_EVIDENCE = {
    'expm': {
        'Period, Prices': ('variable-label', 'Total consumption, annual, nominal'),
        'Basis': ('derived-from-data',
             'expm = foodIN + foodOUT + utilities + hhexpenses + health + '
             'transport + communic + recreat + educa + other exactly in the '
             'household file. As a separate check, the most common ratio of '
             'foodIN to reported 7-day household food purchases is 52 '
             '(about one household in seven).'),
    },
    'expmR': {
        'Period': ('variable-label', 'Total consumption, annual, real'),
        'Basis, Prices': ('derived-from-data',
             'expmR = expm / fisherb4c4 exactly; the index varies by area and '
             'quarter'),
        'PriceBase': ('variable-label',
             'fisherb4c4: Fisher, base SDD, comparison SDD by area and quarter'),
    },
    'foodIN': {
        'Component, Period, Prices': ('variable-label',
             'Food, beverages, alcohol and tobacco: inside, annual, nominal'),
        'Basis': ('derived-from-data',
             'expm = foodIN + foodOUT + utilities + hhexpenses + health + '
             'transport + communic + recreat + educa + other exactly'),
    },
    'foodINR': {
        'Component, Period': ('variable-label',
             'Food, beverages, alcohol and tobacco: inside, annual, real'),
        'Basis, Prices': ('derived-from-data',
             'foodINR = foodIN / fisherb4c4 exactly; the index varies by area '
             'and quarter'),
        'PriceBase': ('variable-label',
             'fisherb4c4: Fisher, base SDD, comparison SDD by area and quarter'),
    },
    'foodOUT': {
        'Component, Period, Prices': ('variable-label',
             'Food, beverages, alcohol and tobacco: outside, annual, nominal'),
        'Basis': ('derived-from-data',
             'expm = foodIN + foodOUT + utilities + hhexpenses + health + '
             'transport + communic + recreat + educa + other exactly'),
    },
    'foodOUTR': {
        'Component, Period': ('variable-label',
             'Food, beverages, alcohol and tobacco: outside, annual, real'),
        'Basis, Prices': ('derived-from-data',
             'foodOUTR = foodOUT / fisherb4c4 exactly; the index varies by area'
             ' and quarter'),
        'PriceBase': ('variable-label',
             'fisherb4c4: Fisher, base SDD, comparison SDD by area and quarter'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)
