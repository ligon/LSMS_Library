"""Build the earlier Malawi interview dates without losing visit provenance."""

import numpy as np
import pandas as pd

from lsms_library.datetime_parse import parse_datetime
from lsms_library.derivations import COLUMN, union_keys
from lsms_library.local_tools import melt_visit_intervals

# The served column, and the wave YAMLs' name for its unparsed source.
FOOD_DATE = 'FoodInterviewDate'
FOOD_SOURCE = 'food_date'
FOOD_YEAR_KEY = 'Malawi::interview_date::food-date-year-from-cover'
FOOD_VISIT_KEY = 'Malawi::interview_date::food-date-of-named-visit'
_FOOD_PARTS = ['food_day', 'food_month', 'food_file_year']
# 2010-11's three food files; food_acquired reads the first.  The wave's
# data_info.yml lists them under inference_sources, so that they key its cache.
_FOOD_FILES_2010 = ('hh_mod_g1.dta', 'hh_mod_g2.dta', 'hh_mod_g3.dta')


def panel_date_source(_row):
    """Mark a row read from the panel file, even if its ID is blank."""
    return True


def with_food_date(frame, melt, wave, *, format, sentinels=()):
    """Melt the visits, then repeat the household's food date on each of them.

    ``FoodInterviewDate`` (GH #2234) is one date per household, the date the
    release gives for collecting the food module. It never adds a visit row
    and is not assigned to one, because it can equal neither cover date.
    A frame without ``food_date`` (its source could not be read) is only melted.
    """
    if FOOD_SOURCE not in frame:
        return melt(frame)
    result = parse_datetime(frame[FOOD_SOURCE], calendar='gregorian', format=format,
                            sentinels=sentinels, resolution='day', country='Malawi',
                            table='interview_date', wave=wave, wave_folder=wave,
                            column=FOOD_DATE)
    return _repeat_on_visits(frame.drop(columns=FOOD_SOURCE), melt,
                             {FOOD_DATE: result.values.to_numpy(dtype='datetime64[us]')})


def derive_food_date_year(visit_1_year, visit_2_year, file_year):
    """The year of 2013-14's food date, which records only a day and a month.

    It is the year on the household's own cover, Visit 1's or, where that is
    blank, Visit 2's. The build stops where the two visits' years differ, or
    where the published consumption file's year of interview differs.
    """
    years = [pd.to_numeric(s, errors='coerce') for s in (visit_1_year, visit_2_year, file_year)]
    year = years[0].fillna(years[1])
    for other, name in ((years[1], "Visit 2's cover year"),
                        (years[2], "the consumption file's interview year")):
        differs = year.notna() & other.notna() & year.ne(other)
        if differs.any():
            raise ValueError(f'Malawi/2013-14: {name} differs from the cover year on '
                             f'{int(differs.sum())} household(s); the food date has no year')
    return year


def with_food_day_and_month(frame, melt, wave):
    """As :func:`with_food_date`, for a day and a month under the cover's year."""
    # No date without its parts, nor without the file that checks its year.
    if not set(_FOOD_PARTS) <= set(frame):
        return melt(frame.drop(columns=_FOOD_PARTS, errors='ignore'))
    day, month = frame['food_day'], frame['food_month']
    # A date with a blank part stays missing: never padded to the first.
    whole = day.notna() & month.notna()
    year = derive_food_date_year(frame['int_t_y'], frame['int_t_v2_y'], frame['food_file_year'])
    result = parse_datetime(pd.DataFrame({'y': year.where(whole), 'm': month, 'd': day}),
                            calendar='gregorian', resolution='day', country='Malawi',
                            table='interview_date', wave=wave, wave_folder=wave,
                            column=FOOD_DATE)
    if result.derivation.notna().any():
        raise ValueError(f'Malawi/{wave}: a partial food date was padded')
    dates = result.values.to_numpy(dtype='datetime64[us]')
    return _name_derivation(
        _repeat_on_visits(frame.drop(columns=_FOOD_PARTS), melt, {FOOD_DATE: dates}), FOOD_YEAR_KEY)


def _name_derivation(out, key):
    """Add *key* to ``Derivation`` on each row with a food date, beside any key it has."""
    held = out[COLUMN] if COLUMN in out else pd.Series(pd.NA, index=out.index, dtype=object)
    out[COLUMN] = [union_keys((old, key)) if dated else old
                   for old, dated in zip(held, out[FOOD_DATE].notna())]
    return out


def inputs_food_date_year(wave='2013-14'):
    """The recorded parts of each food date, with the years that date and check it."""
    from lsms_library.local_tools import format_id, get_dataframe

    if wave != '2013-14':
        raise ValueError(f'The derived food-date year is registered for 2013-14, not {wave!r}')
    root = f'Malawi/{wave}/Data/'
    parts = {'HH_META_13.dta': ['hh_g_start_day', 'hh_g_start_month'],
             'HH_MOD_A_FILT_13.dta': ['hh_a23a_3', 'hh_a37a_3'],
             'Round 2 (2013) Consumption Aggregate.dta': ['intyear']}
    raw = pd.concat([get_dataframe(root + name).set_index('y2_hhid')[columns]
                     for name, columns in parts.items()], axis=1, verify_integrity=True)
    raw.index = pd.MultiIndex.from_arrays(
        [[wave] * len(raw), [format_id(i) for i in raw.index]], names=['t', 'i'])
    return raw


def _recorded_food_visit():
    """2010-11: ``{household: visit}``, as the three item-level food files record it.

    A household with no recorded visit is left out.  The build stops where one
    household has two, within a file or between files.
    """
    from lsms_library.local_tools import format_id, get_dataframe
    from lsms_library.paths import countries_root

    root = countries_root() / 'Malawi/2010-11/Data/Full_Sample/Household'
    pairs = []
    for name in _FOOD_FILES_2010:
        raw = get_dataframe(str(root / name), convert_categoricals=False)
        pairs.append(raw[['case_id', 'visit']].dropna().drop_duplicates())
    pairs = pd.concat(pairs).drop_duplicates()
    visit = pairs.set_index(pairs['case_id'].map(format_id))['visit']
    if not visit.index.is_unique:
        raise ValueError('Malawi/2010-11: the food files name two visits for '
                         f'{visit.index[visit.index.duplicated()].nunique()} household(s)')
    return visit


def derive_food_visit_date(visit, visit_1_date, visit_2_date):
    """2010-11's food date: the cover's date of the visit the food file names.

    A visit other than 1 or 2 stops the build. No visit, or a visit whose
    cover date is blank, gives no date.
    """
    other = visit.notna() & ~visit.isin([1, 2])
    if other.any():
        raise ValueError('Malawi/2010-11: the food file names a visit other than 1 or 2: '
                         f'{sorted(visit[other].unique())}')
    return visit_1_date.where(visit.eq(1), visit_2_date.where(visit.eq(2)))


def with_named_visit_date(frame, melt):
    """As :func:`with_food_date`, for 2010-11, whose food file names a visit and not a date.

    The food files must be readable: a date left out here would be cached
    as if the wave had none.
    """
    visit = frame.index.get_level_values('i').to_series(index=frame.index).map(_recorded_food_visit())
    dates = derive_food_visit_date(visit, frame['int_t'], frame['int_t_v2'])
    return _name_derivation(
        _repeat_on_visits(frame, melt, {FOOD_DATE: dates.to_numpy(dtype='datetime64[us]')}),
        FOOD_VISIT_KEY)


def inputs_food_visit_date(wave='2010-11'):
    """The visit each household's food file names, beside the cover's two dates."""
    from lsms_library.local_tools import format_id, get_dataframe
    from lsms_library.paths import countries_root

    if wave != '2010-11':
        raise ValueError(f'The food date of a named visit is registered for 2010-11, not {wave!r}')
    cover = get_dataframe(str(countries_root() / 'Malawi/2010-11/Data/Full_Sample/Household/hh_mod_a_filt.dta'))
    ids = cover['case_id'].map(format_id)
    out = cover[['hh_a23_1', 'hh_a23_2']].set_axis(
        pd.MultiIndex.from_arrays([[wave] * len(cover), ids], names=['t', 'i']))
    out.insert(0, 'visit', ids.map(_recorded_food_visit()).to_numpy())
    return out[out['visit'].notna()]


def _repeat_on_visits(frame, melt, columns):
    """Carry each source row's values through the melt by position, not by household."""
    rows = pd.RangeIndex(len(frame), name='_food_date_row')
    out = melt(frame.set_index(rows, append=True))
    source = out.index.get_level_values('_food_date_row').to_numpy()
    for name, values in columns.items():
        out[name] = values[source]
    return out.droplevel('_food_date_row')


def parsed_interview_dates(frame, wave, *, components=False, panel_visit=False, sentinels=()):
    """Parse the existing visit fields before the usual single-date melt.

    The two split-file covers use distinct runtime source names. The YAML
    maps them to common columns and supplies an explicit panel-only source flag
    for Visit 2. A structural cross-section non-visit is not a missing value.
    """
    wide = frame[[]].copy()
    keys = {}
    for ordinal, target in enumerate(('int_t', 'int_t_v2'), 1):
        if components:
            raw_columns = {part: f'{target}_{part}' for part in ('y', 'm', 'd')}
            if all(c not in frame for c in raw_columns.values()):
                continue
            operands = frame[list(raw_columns.values())].rename(
                columns={c: p for p, c in raw_columns.items()})
            options = {}
        else:
            if target not in frame:
                continue
            operands = frame[target]
            options = {'format': '%Y-%m-%d'}
            if ordinal == 2:
                options['sentinels'] = sentinels

        mask = np.ones(len(frame), dtype=bool)
        if ordinal == 2 and panel_visit:
            mask = frame['date_panel_role'].eq(True).to_numpy(dtype=bool, na_value=False)
            outside = operands.iloc[~mask].astype('string').str.strip()
            if outside.notna().any() and outside.fillna('').ne('').any():
                raise ValueError(f'Malawi/{wave}: visit 2 outside the panel cover')

        result = parse_datetime(operands.iloc[mask], calendar='gregorian',
                                resolution='day', country='Malawi',
                                table='interview_date', wave=wave, wave_folder=wave,
                                column=target, **options)
        dates = np.full(len(frame), np.datetime64('NaT'), dtype='datetime64[us]')
        dates[mask] = result.values.to_numpy(dtype='datetime64[us]')
        wide[target] = dates
        if result.derivation.notna().any():
            keyed = np.full(len(frame), pd.NA, dtype=object)
            keyed[mask] = result.derivation.to_numpy()
            keys[ordinal] = keyed

    if keys:
        # Transport per-source-row, per-visit provenance through the shared
        # melt, also when a raw household identifier is repeated.
        wide = wide.set_index(pd.RangeIndex(len(wide), name='_date_source_row'), append=True)
    out = melt_visit_intervals(wide, start_base='int_t', out_start='Int_t')
    if keys:
        positions = out.index.get_level_values('_date_source_row').to_numpy()
        labels = np.full(len(out), pd.NA, dtype=object)
        for visit, values in keys.items():
            select = out.index.get_level_values('visit') == visit
            labels[select] = values[positions[select]]
        out[COLUMN] = labels
        out = out.droplevel('_date_source_row')
    return out
