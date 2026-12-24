"""Malawi 2024-25 sample/ID hooks (PR #1604).

The weights these hooks carry are served as wired (maintainer ruling
2026-11-12, "Lift hold, rebase, merge"); that ruling covers this wave's
content only and does not settle decision 48's joint-inclusion question.
"""
from pathlib import Path
import pandas as pd
import lsms_library._formatting_leaf as _leaf
from lsms_library.local_tools import format_id


# The configured wrapper's location owns the sources in the Wave key, even
# when mapping.py is a symlink (ledger 1288-malawi-modern-formatter-source, §4).
_COUNTRY_FORMATTERS = Path(__file__).absolute().parents[2] / '_'
CS_24, ihps24_refreshed, _melt_interview_dates = _leaf.load_bindings(
    _COUNTRY_FORMATTERS / 'malawi.py',
    strings=('CS_24',), callables=('ihps24_refreshed', 'interview_date'))
ihs_component, ihps_component = _leaf.load_bindings(
    _COUNTRY_FORMATTERS / 'malawi_sample_component.py',
    callables=('ihs_component', 'ihps_component'))
with_food_date = _leaf.load_callable(
    _COUNTRY_FORMATTERS / '_malawi_interview_dates.py', 'with_food_date')
experienced_shocks = _leaf.load_callable(
    _COUNTRY_FORMATTERS / 'malawi_shocks.py', 'experienced_shocks')


def shocks(df):
    """Serve IHS6 and retained IHPS Module U, with IHS6 taking precedence."""
    cover = ['_shocks_cover_key', '_shocks_previous_key', '_shocks_ihs6_key']
    if not set(cover).issubset(df):
        raise ValueError('Malawi 2024-25 shocks require the IHPS panel cover')
    if df.index.to_frame(index=False).isna().any(axis=None) or df.index.has_duplicates:
        raise ValueError('Malawi 2024-25 shocks have missing or duplicate household-shock keys')

    i = df.index.get_level_values('i')
    panel = ~i.str.startswith(CS_24)
    matched_cover = df[cover[0]].map(format_id).notna().to_numpy()
    if (matched_cover != panel).any():
        raise ValueError('Malawi 2024-25 shocks and the IHPS cover disagree on household identity')
    # Two files: a column one export lacks is read as all-missing, which the
    # U01 rule would turn into an empty or all-unranked component (GH #1834).
    for name, rows in (('IHS6', ~panel), ('IHPS', panel)):
        for col in ('Experienced', 'Rank'):
            if col in df and rows.any() and df.loc[rows, col].isna().all():
                raise ValueError(f'Malawi 2024-25 shocks: the {name} export has no {col} answers')

    # A blank previous-round ID identifies a refresh copy. On the retained
    # rows, the cover case_id is an older baseline key, not an IHS6 key.
    copy = panel & df[cover[1]].map(format_id).isna().to_numpy()
    target = CS_24 + df.loc[copy, cover[2]].map(format_id)
    matches = pd.DataFrame({'panel': i[copy], 'ihs6': target.to_numpy()}).drop_duplicates()
    if target.isna().any() or matches['ihs6'].duplicated().any():
        raise ValueError('Malawi 2024-25 shocks have missing or duplicate IHS6 refresh counterparts')

    keys = pd.MultiIndex.from_arrays(
        [df.index.get_level_values('t')[copy], target,
         df.index.get_level_values('Shock')[copy]],
        names=df.index.names,
    )
    ihs6 = df.loc[~panel & i.isin(target)].index
    if len(keys) != len(ihs6) or not keys.isin(ihs6).all():
        raise ValueError('Malawi 2024-25 refresh and IHS6 disagree on shared shock keys')

    # The released coping answers can differ. Keep the whole IHS6 row
    # without reconciling or replacing any of its ranked responses.  Then
    # keep every shock reported Yes at U01, ranked or not (GH #1834), with the
    # country rule; the grid checks above run on the full U01 grid.
    return experienced_shocks(df.loc[~copy].drop(columns=cover))

def cs_i(value):
    # Bare IHS6 case_ids coincide with 3 IHS3, 202 IHS4 and 83 IHS5 case_ids,
    # so a shared or absent prefix would make false panel links (GH #1278).
    return CS_24 + format_id(value.iloc[0])
# Education uses the interview-local Module C person key.

def individual_education(df):
    """Compare the native qualification before dropping its refresh copy."""
    cover = ['_education_cover_key', '_education_previous_key', '_education_ihs6_key']
    native = '_education_native_c09'
    if not {*cover, native}.issubset(df):
        raise ValueError('Malawi 2024-25 education requires Module C and the IHPS panel cover')
    if df.index.to_frame(index=False).isna().any(axis=None) or df.index.has_duplicates:
        raise ValueError('Malawi 2024-25 education has missing or duplicate person keys')

    i = df.index.get_level_values('i')
    panel = ~i.str.startswith(CS_24)
    matched_cover = df[cover[0]].map(format_id).notna().to_numpy()
    if (matched_cover != panel).any():
        raise ValueError('Malawi 2024-25 education and IHPS cover disagree on household identity')

    copy = panel & df[cover[1]].map(format_id).isna().to_numpy()
    target = CS_24 + df.loc[copy, cover[2]].map(format_id)
    # More than one IHPS household may not split the same IHS6 roster.
    households = pd.DataFrame({'panel': i[copy], 'ihs6': target.to_numpy()}).drop_duplicates()
    if target.isna().any() or households['ihs6'].duplicated().any():
        raise ValueError('Malawi 2024-25 education has missing or duplicate IHS6 refresh counterparts')

    keys = pd.MultiIndex.from_arrays(
        [df.index.get_level_values('t')[copy], target,
         df.index.get_level_values('pid')[copy]],
        names=df.index.names,
    )
    ihs6 = df.loc[~panel & i.isin(target), native]
    if len(ihs6) != len(keys) or not keys.isin(ihs6.index).all():
        raise ValueError('Malawi 2024-25 refresh and IHS6 education disagree on person keys')

    ihps = df.loc[copy, native].set_axis(keys)
    ihs6 = ihs6.reindex(keys)
    equal = ihps.eq(ihs6) | (ihps.isna() & ihs6.isna())
    if not equal.fillna(False).all():
        raise ValueError('Malawi 2024-25 refresh and IHS6 qualifications disagree')
    return df.loc[~copy].drop(columns=[native, *cover])


def housing(df):
    """Serve each Module F interview once, after verifying the refresh copies."""
    helpers = ['_housing_module_key', '_housing_cover_key',
               '_housing_previous_key', '_housing_ihs6_key']
    if not set(helpers).issubset(df):
        raise ValueError('Malawi 2024-25 housing requires Module F and the IHPS panel cover')
    if df.index.to_frame(index=False).isna().any(axis=None) or df.index.has_duplicates:
        raise ValueError('Malawi 2024-25 housing has missing or duplicate household keys')

    i = df.index.get_level_values('i')
    panel = ~i.str.startswith(CS_24)
    in_module = df[helpers[0]].map(format_id).notna().to_numpy()
    in_cover = df[helpers[1]].map(format_id).notna().to_numpy()
    if not in_module.all() or (in_cover != panel).any():
        raise ValueError('Malawi 2024-25 housing and IHPS cover disagree on household membership')

    copy = panel & df[helpers[2]].map(format_id).isna().to_numpy()
    target = CS_24 + df.loc[copy, helpers[3]].map(format_id)
    keys = pd.MultiIndex.from_arrays([df.index.get_level_values('t')[copy], target],
                                    names=df.index.names)
    if target.isna().any() or keys.has_duplicates or not keys.isin(df.index[~panel]).all():
        raise ValueError('Malawi 2024-25 housing has missing or duplicate IHS6 refresh counterparts')

    # The two releases use the same native F08/F09 codebooks. Compare the
    # decoded answers before finalization; preserve ordinary missingness.
    materials = ['Roof', 'Floor']
    ihps = df.loc[copy, materials].set_axis(keys)
    ihs6 = df.loc[~panel, materials].reindex(keys)
    equal = ihps.eq(ihs6) | (ihps.isna() & ihs6.isna())
    if not equal.fillna(False).to_numpy().all():
        raise ValueError('Malawi 2024-25 IHS6 and IHPS refresh housing answers disagree')
    return df.loc[~copy].drop(columns=helpers)


# GH #1577 (ruling @ligon 2026-12-12, "regularize spellings of strata"): one
# stratum, one spelling.  The Panel cover labels the six IHPS design strata
# 'North_Urban' ...; 2013-14's cover, served since GH #1577 ruling A, labels
# them 'North - Urban' ....  Each of the 51 retained EAs carries one label in
# each cover, and the two agree one to one (pool run mwa-measure-1,
# 2026-12-12: 3 / 3 / 6 / 15 / 6 / 18 EAs, every pair on the diagonal).  A
# wave-local fold, not a country `strata` table, so no district label of any
# wave can move.
IHPS_2024_STRATUM_SPELLING = {
    'North_Urban': 'North - Urban',
    'North_Rural': 'North - Rural',
    'Center_Urban': 'Center - Urban',
    'Center_Rural': 'Center - Rural',
    'South_Urban': 'South - Urban',
    'South_Rural': 'South - Rural',
}


class IhpsStratumSpellingError(Exception):
    """A Panel cover `strata` label outside the six (GH #1577).

    An ``Exception`` subclass, not a ``ValueError``: a refusal must never be
    read as an absent or failed build (CLAUDE.md, "A Failure Must Not Read
    as Absence").
    """


def ihps_stratum_spelling(row):
    """The Panel cover's `strata` label in 2013-14's spelling; refuse any other."""
    label = row.iloc[0]
    if pd.isna(label):
        return pd.NA
    try:
        return IHPS_2024_STRATUM_SPELLING[str(label)]
    except KeyError:
        raise IhpsStratumSpellingError(
            f'Malawi 2024-25 sample: Panel cover strata label {label!r} is not '
            'one of the six IHPS design strata (GH #1577)') from None


def sample(df):
    """Move the 815's IHPS id, weight and stratum to their IHS6 rows, drop the copies.

    The IHS6 row keeps its own ``strata`` (the IHS6 district, GH #1577 ruling
    B (c)); the IHPS stratum rides in ``ihps_strata``.

    Fails closed: a refreshment household with no IHS6 row in this wave's
    cover would otherwise lose its weight and its link without a trace.
    """
    refreshed = ihps24_refreshed()
    is_copy = df.index.get_level_values('i').isin(list(refreshed))
    copies, kept = df[is_copy], df[~is_copy].drop(columns='_ihs6_case_id')
    target = CS_24 + copies['_ihs6_case_id'].map(format_id)
    kept_i = kept.index.get_level_values('i')
    missing = set(target) - set(kept_i)
    if missing:
        raise ValueError(f'{len(missing)} IHPS 2024 refreshment households '
                         'have no IHS6 row in the cover file')
    for col in ('ihps_hhid', 'ihps_weight', 'ihps_strata'):
        carried = pd.Series(copies[col].to_numpy(), index=target.to_numpy())
        kept[col] = kept[col].where(kept[col].notna(), kept_i.map(carried))
    # The same string dtype `strata` is served in (GH #1577 ruling B (c)).
    kept['ihps_strata'] = kept['ihps_strata'].astype('string')
    return kept

def interview_date(df):
    """Verify the IHPS refresh copies before melting the unique interview dates."""
    ids = df.index.get_level_values('i')
    if ids.hasnans or not ids.is_unique:
        raise ValueError('Malawi 2024-25 interview_date: missing or duplicate cover IDs')

    refreshed = ihps24_refreshed()
    if any(copy is None or case is None for copy, case in refreshed.items()):
        raise ValueError('Malawi 2024-25 interview_date: missing refresh or IHS6 case ID')
    targets = pd.Index([CS_24 + case for case in refreshed.values()])
    if not targets.is_unique or not targets.isin(ids).all() or not set(refreshed) <= set(ids):
        raise ValueError('Malawi 2024-25 interview_date: missing or non-unique refresh counterparts')
    dates = pd.Series(df['int_t'].array, index=ids)
    if not dates.reindex(list(refreshed)).reset_index(drop=True).equals(
            dates.reindex(targets).reset_index(drop=True)):
        raise ValueError('Malawi 2024-25 interview_date: IHS6 and IHPS refresh dates disagree')
    if 'food_date' in df:
        food = pd.Series(df['food_date'].astype('string').fillna('').array, index=ids)
        if food.reindex(list(refreshed)).tolist() != food.reindex(targets).tolist():
            raise ValueError('Malawi 2024-25 interview_date: IHS6 and IHPS refresh food dates disagree')

    return with_food_date(df[~ids.isin(refreshed)], _melt_interview_dates, '2024-25',
                          format='%Y-%m-%dT%H:%M:%S', sentinels=('##N/A##',))


def panel_ids(df):
    """Drop rows with no previous-round id: the 815 refreshment households.

    `y4_hhid` is blank on them.  `_/panel_ids.py` reads it through `format_id`,
    which makes a blank missing, but `previous_i` is a `myvars` column, and those
    are not formatted, so a route that reads this block directly saw it as ''
    and minted 815 links to an id '' (review of GH #1275: 8,449 entries against
    7,634 committed).  That route is the wave-level `Country['2024-25']
    .panel_ids()`, or `Country._compute_panel_ids` if the committed JSON were
    absent; with the JSON present both backends serve it (PR #1604 review).
    """
    return df[df['previous_i'].map(format_id).notna().to_numpy()]


def household_roster(df):
    """Serve each Module B interview once (ledger 1275-malawi-roster, §§3-5).

    The panel cover's blank previous-round ID distinguishes refresh copies.
    Within those interviews the IHS6 PID corresponds to the IHPS local
    id_code, not to the IHPS longitudinal serial PID.
    """
    cover = ['_roster_y5_hhid', '_roster_y4_hhid', '_roster_ihs6_case_id']
    if not set(cover).issubset(df):
        raise ValueError('Malawi 2024-25 roster requires the IHPS panel cover')
    if df.index.to_frame(index=False).isna().any(axis=None) or df.index.has_duplicates:
        raise ValueError('Malawi 2024-25 roster has missing or duplicate person keys')

    i = df.index.get_level_values('i')
    panel = ~i.str.startswith(CS_24)
    matched_cover = df[cover[0]].map(format_id).notna().to_numpy()
    if (matched_cover != panel).any():
        raise ValueError('Malawi 2024-25 roster and the IHPS panel cover disagree '
                         'on household identity')

    copy = panel & df[cover[1]].map(format_id).isna().to_numpy()
    target = CS_24 + df.loc[copy, cover[2]].map(format_id)
    if target.isna().any():
        raise ValueError('Malawi 2024-25 refresh roster has no IHS6 household key')
    keys = pd.MultiIndex.from_arrays(
        [df.index.get_level_values('t')[copy], target,
         df.index.get_level_values('pid')[copy]],
        names=df.index.names,
    )
    payload = ['Sex', 'Relationship', 'Age', 'MonthsAway']
    ihs6 = df.loc[~panel & i.isin(target), payload]
    if keys.has_duplicates or not keys.sort_values().equals(ihs6.index.sort_values()):
        raise ValueError('Malawi 2024-25 refresh and IHS6 rosters disagree on '
                         'person keys within their shared interviews')
    refresh = df.loc[copy, payload].set_axis(keys)
    ihs6 = ihs6.reindex(keys)
    same = refresh.eq(ihs6) | (refresh.isna() & ihs6.isna())
    if not same.fillna(False).to_numpy().all():
        raise ValueError('Malawi 2024-25 refresh and IHS6 rosters disagree on '
                         'roster answers within their shared interviews')
    return df.loc[~copy].drop(columns=cover)


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'expagg': ('total', 'household', 'year', 'nominal', None),
        'rexpagg': ('total', 'household', 'year', 'spatially and temporally adjusted', 'July 2024'),
        'exp_cat01': ('food', 'household', 'year', 'nominal', None),
        'rexp_cat01': ('food', 'household', 'year', 'spatially and temporally adjusted', 'July 2024'),
    },
    'household_size': 'hhsize',
}

_CONSUMPTION_EVIDENCE = {
    'expagg': {
        'Basis, Period, Prices': ('variable-label', 'Total nominal annual consumption per household'),
    },
    'rexpagg': {
        'Basis, Period': ('variable-label', 'Total real annual consumption per household'),
        'Prices': ('derived-from-data',
             'rexpagg = expagg / (price_indexL / 100) exactly; the index is '
             'labelled spatial and temporal'),
        'PriceBase': ('variable-label',
             'rexp_cat01: Food/Bev, real(July 2024 price) annual consumption; '
             'price_indexL: Combined spatial-temporal price index (IHS6 '
             'weights)'),
    },
    'exp_cat01': {
        'Period, Prices': ('variable-label', 'Food/Bev, nominal annual consumption'),
        'Basis': ('inequality',
             'exp_cat01 <= expagg for every household. The twelve groups miss '
             'the total by up to 11% for 405 households'),
    },
    'rexp_cat01': {
        'Period': ('variable-label', 'Food/Bev, real(July 2024 price) annual consumption'),
        'Prices, PriceBase': ('derived-from-data',
             'rexpagg = rexp_cat01 + ... + rexp_cat12 exactly, so it is in the '
             'prices of rexpagg'),
        'Basis': ('inequality', 'rexp_cat01 <= rexpagg for every household'),
        'Period, PriceBase': ('variable-label', 'Food/Bev, real(July 2024 price) annual consumption'),
        'Prices': ('derived-from-data',
             'rexp_cat01 = exp_cat01 / (price_indexL / 100) exactly'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)
