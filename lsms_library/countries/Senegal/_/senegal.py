#!/usr/bin/env python

import pandas as pd
import numpy as np
import json
from ligonlibrary.dataframes import from_dta
import lsms_library.local_tools as tools

waves = ['2018-19', '2021-22']


def i(value):
    '''
    Formatting household id from (grappe, menage).
    Uses '0' separator + zero-padded menage to prevent collisions
    (e.g., grappe=1,menage=23 vs grappe=12,menage=3).  Matches the
    wave-level ``mapping.i`` so the composite id is identical to
    ``sample().i``.
    '''
    return tools.format_id(value.iloc[0]) + '0' + tools.format_id(value.iloc[1], zeropadding=2)


def _household_roster_from_df(df, sex, age, HHID, sex_converter=None, age_converter=None,
                               months_spent='months_spent', Age_ints=None):
    """Inline replacement for lsms.tools.get_household_roster(fn_type=None)."""
    cols = [c for c in [HHID, sex, age, months_spent] if c in df.columns]
    df = df.loc[:, cols].rename(columns={HHID: 'HHID', sex: 'sex', age: 'age',
                                          months_spent: 'months_spent'})
    if sex_converter is not None:
        df['sex'] = df['sex'].apply(sex_converter)
    df = df.dropna(how='any')
    df['sex'] = df['sex'].apply(lambda s: str(s[0]).lower())
    if age_converter is not None:
        df['age'] = df['age'].apply(age_converter)
    df['boys']  = (df['sex'] == 'm') & (df['age'] < 18)
    df['girls'] = (df['sex'] == 'f') & (df['age'] < 18)
    df['men']   = (df['sex'] == 'm') & (df['age'] >= 18)
    df['women'] = (df['sex'] == 'f') & (df['age'] >= 18)
    if Age_ints is None:
        Age_ints = ((0,1),(1,5),(5,10),(10,15),(15,20),(20,30),(30,50),(50,60),(60,100))
    valvars = list({'HHID','girls','boys','men','women'}.intersection(df.columns))
    for lo, hi in Age_ints:
        s, e = lo, hi - 1
        df['Males %02d-%02d' % (s, e)]   = (df['sex'] == 'm') & (df['age'] >= lo) & (df['age'] < hi)
        df['Females %02d-%02d' % (s, e)] = (df['sex'] == 'f') & (df['age'] >= lo) & (df['age'] < hi)
        valvars += ['Males %02d-%02d' % (s, e), 'Females %02d-%02d' % (s, e)]
    try:
        if df['HHID'].iloc[0].split('.')[-1] == '0':
            df['HHID'] = df['HHID'].apply(lambda x: '%d' % int(float(x)))
    except (ValueError, AttributeError):
        pass
    if 'months_spent' in df.columns and df['months_spent'].count() > 0:
        g = df.loc[df['months_spent'] > 0, valvars].groupby('HHID')
    else:
        g = df[valvars].groupby('HHID')
    return g.sum()


def age_sex_composition(df, sex, sex_converter, age, age_converter, hhid):
    Age_ints = ((0,4),(4,9),(9,14),(14,19),(19,31),(31,51),(51,100))
    testdf = _household_roster_from_df(df, sex=sex, age=age, HHID=hhid,
                                       sex_converter=sex_converter,
                                       age_converter=age_converter,
                                       Age_ints=Age_ints)
    testdf['log HSize'] = np.log(testdf[['girls', 'boys', 'men', 'women']].sum(axis=1))
    testdf.index.name = 'j'
    return testdf


def panel_ids(df):
    """Construct previous_i for Senegal EHCVM panel linkage.

    The same grappe+menage identifies the same household across rounds.
    For panel households (in_panel == 1), previous_i equals the current i
    (same vague+grappe+menage composite ID from the prior wave).
    New replacement households (Nouveau Menage) are filtered out.
    """
    if 'in_panel' in df.columns:
        df = df[df['in_panel'] == 1]
        df = df.drop(columns=['in_panel'])

    df = df[df['previous_i'].notna()]
    return df[['previous_i']]


# ---------------------------------------------------------------------------
# plot_features (GH #167; EHCVM cluster)
# ---------------------------------------------------------------------------
#
# Senegal copies the validated Mali EHCVM reference implementation
# (PR #284).  A single per-wave agriculture-parcel file
# s16a_me_sen{year}.dta with the uniform EHCVM column scheme feeds the
# shared ``plot_features_for_wave`` harmonizer; each wave's
# ``_/plot_features.py`` is a thin loader that hands the raw DataFrame
# plus a column map to it.  Senegal-specific delta: the 2021-22
# instrument relabels s16aq10 code 3 to "Fermage/colonage" (vs. the
# 2018-19 "Fermage"), but the integer CODE is unchanged -> still
# rented_in.  The harmonizer keys on the integer codes, so no special
# handling is needed.


def _harmonized_codes(tablename, key='Code', value='Preferred Label'):
    """Load a ``{int code -> Preferred Label}`` dict from
    ``categorical_mapping.org`` for one of the plot_features harmonize_*
    tables.  Codes whose Preferred Label is blank / '---' map to NA so
    the corresponding column stays NaN.  Mirrors Uganda's helper."""
    raw = tools.get_categorical_mapping(tablename=tablename, idxvars=key,
                                        **{value: value})
    out = {}
    for k, v in raw.items():
        try:
            int_k = int(k)
        except (TypeError, ValueError):
            int_k = k
        if pd.isna(v) or str(v).strip() in ('---', ''):
            out[int_k] = pd.NA
        else:
            out[int_k] = str(v).strip()
    return out


def _map_codes(series, code_map):
    """Map a numeric (raw Stata integer-code) Series through ``code_map``,
    returning a string Series with NA where the code is unmapped.  Source
    files must be loaded with ``convert_categoricals=False`` so the codes
    arrive as integers."""
    out = series.astype('Int64').map(code_map)
    return out.astype('string').where(out.notna(), pd.NA)


def plot_features_for_wave(t, source, colmap):
    """Build canonical ``plot_features`` for one Senegal EHCVM wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2018-19"``), used as the ``t`` index value.
    source : pd.DataFrame
        Raw s16a agriculture-parcel DataFrame, loaded via
        ``get_dataframe(..., convert_categoricals=False)`` so the
        harmonize_* tables can key on the integer codes.
    colmap : dict
        Column-name map.  Required keys::

            grappe        — cluster id column (with menage builds ``i``)
            menage        — within-cluster household number
            field_no      — within-HH field/champ sequence number
            parcel_no     — within-field parcel sequence number
            area_gps      — GPS-measured parcel area (hectares)
            gps_measured  — 1/2 (Oui/Non) flag for GPS measurement
            area_est      — farmer-estimated area (in area_est_unit)
            area_est_unit — 1=Hectare, 2=m^2
            tenure        — mode-of-tenure question  -> Tenure
            tenure_system — land-document question    -> TenureSystem
            soil_type     — soil-type question        -> SoilType
            water_source  — water-source question     -> Irrigated

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id)`` with columns
        ``Area`` (hectares float), ``AreaUnit`` (always 'hectares'),
        ``Tenure``, ``TenureSystem``, ``SoilType`` (str), and
        ``Irrigated`` (nullable bool).

    Notes
    -----
    * ``i`` is the EHCVM composite household id built with Senegal's
      ``i()`` formatter so it matches ``sample().i`` natively.
    * ``plot_id = "{field_no}_{parcel_no}"`` — unique within
      ``(grappe, menage)``.
    * ``Area`` prefers the GPS measurement (already hectares) where
      ``gps_measured == 1``; otherwise the farmer estimate converted to
      hectares (m^2 / 10000).  No GPS coordinate columns: EHCVM s16a has
      no decimal-degree parcel GPS, so Latitude / Longitude are deferred
      (as in Uganda).
    """
    tenure_map = _harmonized_codes('harmonize_tenure')
    tenure_system_map = _harmonized_codes('harmonize_tenure_system')
    soil_map = _harmonized_codes('harmonize_soil')
    water_map = _harmonized_codes('harmonize_water')

    c = colmap

    # Drop s16a placeholder rows for non-farming households: rows with NO
    # field/parcel number and every plot attribute blank.  Keeping them
    # would emit a content-free "nan_nan" plot_id per household.
    src = source[source[c['field_no']].notna() & source[c['parcel_no']].notna()].copy()

    # Household id: EHCVM composite (grappe, menage) via senegal.i().
    hh = src.apply(lambda r: i(pd.Series([r[c['grappe']], r[c['menage']]])),
                   axis=1)

    field = src[c['field_no']].apply(tools.format_id)
    parcel = src[c['parcel_no']].apply(tools.format_id)
    plot_id = field.astype(str) + '_' + parcel.astype(str)

    # Area in hectares.  GPS where measured, else farmer estimate
    # converted from its declared unit (1=Hectare ->x1, 2=m^2 ->/10000).
    area_gps = pd.to_numeric(src[c['area_gps']], errors='coerce').astype('Float64')
    gps_flag = src[c['gps_measured']].astype('Int64')

    est_raw = pd.to_numeric(src[c['area_est']], errors='coerce').astype('Float64')
    est_unit = src[c['area_est_unit']].astype('Int64')
    est_ha = est_raw.where(est_unit != 2, est_raw / 10000)

    # Prefer GPS where it was actually measured (flag == 1) and present.
    area_ha = est_ha.copy()
    use_gps = (gps_flag == 1) & area_gps.notna()
    area_ha = area_gps.where(use_gps, area_ha)

    # Plausibility clamp (GH #327): raw EHCVM s16a parcel areas carry
    # data-entry outliers many orders of magnitude too large against sane
    # medians of ~1 ha.  NaN out anything outside the plausible agronomic
    # range — above 1000 ha (a single smallholder parcel above this is an
    # error) or non-positive (zero / negative ha is impossible).  Rows are
    # kept; only the Area value is dropped.  The AreaUnit line below already
    # clears the unit wherever Area becomes NA.
    area_ha = area_ha.where(((area_ha > 0) & (area_ha <= 1000)) | area_ha.isna(), pd.NA)

    area_unit = pd.Series(['hectares'] * len(src), index=src.index, dtype='string')
    area_unit = area_unit.where(area_ha.notna(), pd.NA)

    tenure = _map_codes(src[c['tenure']], tenure_map) \
        if c.get('tenure') in src.columns else pd.Series(pd.NA, index=src.index, dtype='string')
    tenure_system = _map_codes(src[c['tenure_system']], tenure_system_map) \
        if c.get('tenure_system') in src.columns else pd.Series(pd.NA, index=src.index, dtype='string')
    soil_type = _map_codes(src[c['soil_type']], soil_map) \
        if c.get('soil_type') in src.columns else pd.Series(pd.NA, index=src.index, dtype='string')

    irrigated = pd.Series(pd.NA, index=src.index, dtype='boolean')
    if c.get('water_source') in src.columns:
        water_label = _map_codes(src[c['water_source']], water_map)
        irrigated = (water_label == 'Irrigated').astype('boolean')
        irrigated = irrigated.where(water_label.notna(), pd.NA)

    df = pd.DataFrame({
        't':            t,
        'i':            hh.values,
        'plot_id':      plot_id.values,
        'Area':         area_ha.values,
        'AreaUnit':     area_unit.values,
        'Tenure':       tenure.values,
        'TenureSystem': tenure_system.values,
        'SoilType':     soil_type.values,
        'Irrigated':    irrigated.values,
    })
    df = df.set_index(['t', 'i', 'plot_id'])
    return df


def interview_date(df):
    """Melt EHCVM per-visit interview start/end timestamps onto a `visit` index.

    Country-level df_edit hook for the interview_date table (dispatched by
    table name via country.py grab_data).  EHCVM cover files record a start
    and end datetime for each of the (up to two) enumerator visits needed to
    complete the household questionnaire -- distinct from the survey round,
    which `t` carries.  The wave data_info.yml maps q23a/q23b = visit-1
    start/end and q24a/q24b = visit-2 start/end to int_start/int_end[_v2].
    Delegates to the shared local_tools.melt_visit_intervals helper, producing
    columns 'Interview start' / 'Interview end' on an ordinal `visit` index.
    Collapsing `visit` with the declared `first` aggregation reproduces the
    legacy visit-1-start single-date table.
    """
    return tools.melt_visit_intervals(df)


# ---------------------------------------------------------------------------
# plot_labor (GH #2142, #2774)
# ---------------------------------------------------------------------------

#: Section 16A by wave: the parcel file both the builder and the readers use.
PLOT_LABOR_SOURCES = {
    '2018-19': 'Senegal/2018-19/Data/s16a_me_sen2018.dta',
    '2021-22': 'Senegal/2021-22/Data/s16a_me_sen2021.dta',
}
#: Questions with day cells: 16A.33 / 35 / 37 per household member, 16A.39 /
#: 41 / 43 per category of non-family worker (men, women, boys, girls).
_FAMILY_LABOR = (33, 35, 37)
_HIRED_LABOR = (39, 41, 43)
#: The ``source`` labels.  Hired is all non-family labour.
LABOR_SOURCE_FAMILY = 'family'
LABOR_SOURCE_HIRED = 'hired'
PAY_9999_KEY = 'Senegal::plot_labor::pay-9999-missing'
DAYS_9999_KEY = 'Senegal::plot_labor::family-days-9999-missing'


def labor_columns(columns):
    """The family day cells and the non-family worker, day and pay cells, in
    form order.

    Every family phase must have a member grid, and every non-family phase
    exactly the four worker categories with Effectif (a), Jours (b) and
    Salaires (c).  A file laid out otherwise is refused, not half summed.
    """
    columns = list(columns)
    family = []
    for q in _FAMILY_LABOR:
        cells = [c for c in columns if c.startswith(f's16aq{q}b_')]
        if not cells:
            raise ValueError(f'Senegal plot_labor: no family day cells s16aq{q}b_*')
        family += cells
    grid = {x: [f's16aq{q}{x}_{k}' for q in _HIRED_LABOR for k in range(1, 5)]
            for x in 'abc'}
    want = {c for cells in grid.values() for c in cells}
    have = {c for c in columns
            if c.startswith(tuple(f's16aq{q}{x}_' for q in _HIRED_LABOR for x in 'abc'))}
    if have != want:
        raise ValueError('Senegal plot_labor: unexpected non-family labour columns '
                         f'{sorted(have ^ want)}')
    return family, grid['a'], grid['b'], grid['c']


def plot_labor_for_wave(t, source, pay_missing=None, days_missing=None):
    """``plot_labor`` for one wave: a row per plot and labour source.

    source
        The 16A file, read with ``convert_categoricals=False``.
    pay_missing
        Boolean, indexed like *source*: some pay answer on the plot was a
        missing-value code the read decoded.  Its hired ``Wage`` is NA,
        whatever other pay is recorded, and the row carries
        :data:`PAY_9999_KEY`.
    days_missing
        The same for the family day answers: the family ``PersonDays`` is NA
        and the row carries :data:`DAYS_9999_KEY`.

    Family ``PersonDays`` is the sum of each member's days over the three
    phases.  Hired ``PersonDays`` is workers times days, summed over the worker
    categories and phases, as in the other EHCVM countries, although the form
    asks for each category's total (maintainer ruling 2026-12-31, GH #2774;
    CONTENTS.org).  ``Wage`` is the sum of the category pay totals ("le salaire
    total verse a chaque categorie"), not multiplied by workers or days.  A
    blank cell adds nothing and a line with neither days nor a pay answer is
    not served.
    """
    from lsms_library.labor_days import (MEMBER_DAY_SUM, WORKERS_TIMES_DAYS, line_keys,
                                         member_day_sum, workers_times_days)
    family, workers, days, pay = labor_columns(source.columns)
    keys = source[['grappe', 'menage', 's16aq02', 's16aq03']]
    if keys.isna().any(axis=None):
        raise ValueError(f'Senegal plot_labor {t}: a 16A row lacks a household or plot number')
    if keys.duplicated().any():
        raise ValueError(f'Senegal plot_labor {t}: two 16A rows for one plot')
    hh = keys[['grappe', 'menage']].apply(i, axis=1)
    plot = (keys['s16aq02'].apply(tools.format_id).astype('string') + '_'
            + keys['s16aq03'].apply(tools.format_id).astype('string'))
    never = pd.Series(False, index=source.index)
    pay_missing = never if pay_missing is None else pay_missing
    days_missing = never if days_missing is None else days_missing

    def lines(label, days, key, pay, coded, coded_key):
        return pd.DataFrame({
            't': t, 'i': hh.array, 'plot_id': plot.array,
            'source': pd.array([label] * len(source), dtype='string'),
            'PersonDays': days.astype('Float64').array,
            'Wage': pay.astype('Float64').array,
            'Derivation': line_keys(
                (days.notna() | pay.notna() | coded).to_numpy(),
                {key: days.notna().to_numpy(),
                 coded_key: coded.to_numpy()}).to_numpy(),
        })

    no_pay = pd.Series(np.nan, index=source.index)
    df = pd.concat([
        lines(LABOR_SOURCE_FAMILY, member_day_sum(source[family]).mask(days_missing),
              MEMBER_DAY_SUM, no_pay, days_missing, DAYS_9999_KEY),
        lines(LABOR_SOURCE_HIRED, workers_times_days(source[workers], source[days]),
              WORKERS_TIMES_DAYS, member_day_sum(source[pay]).mask(pay_missing), pay_missing, PAY_9999_KEY),
    ], ignore_index=True)
    df['Derivation'] = df['Derivation'].astype('string')
    df = df[df[['PersonDays', 'Wage', 'Derivation']].notna().any(axis=1)]
    return df.set_index(['t', 'i', 'plot_id', 'source']).sort_index()


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Senegal (GH #2142,
    #2774): ``lsms_library.labor_days.ehcvm_labor_inputs`` for each wave.
    2018-19 has more member slots; its extra columns are blank in 2021-22."""
    from lsms_library.labor_days import ehcvm_labor_inputs
    if wave is not None and str(wave) not in PLOT_LABOR_SOURCES:
        raise KeyError(f'Senegal plot_labor has no wave {wave!r}; '
                       f'waves: {sorted(PLOT_LABOR_SOURCES)}')
    return pd.concat([ehcvm_labor_inputs(path, t, i)
                      for t, path in PLOT_LABOR_SOURCES.items() if wave in (None, t)])


def derive_total_unless_9999(cells):
    """The row sum of *cells* as filed, NA where one of them is exactly 9,999.

    The function of :data:`PAY_9999_KEY` (hired ``Wage``) and
    :data:`DAYS_9999_KEY` (family ``PersonDays``): 9,999 is missing, so the
    total is not known (maintainer rulings 2026-12-31, GH #2774)."""
    from lsms_library.labor_days import member_day_sum
    cells = cells.apply(pd.to_numeric, errors='coerce')
    return member_day_sum(cells).mask(cells.eq(9999).any(axis=1))


def _inputs_9999(wave, key, source, questions, cell):
    """The cells of *questions*, as filed, of each 2021-22 plot with a 9,999 in
    a *cell* column, at the served row's ``(t, i, plot_id, source)`` before the
    household ID walk."""
    from lsms_library.missing_codes import native
    if wave not in (None, '2021-22'):
        raise KeyError(f'{key} applies to 2021-22 only, not {wave!r}')
    with native():
        out = plot_labor_inputs('2021-22')
    coded = [c for c in out if c.startswith(tuple(f's16aq{q}{cell}_' for q in questions))]
    out = out.loc[out[coded].eq(9999).any(axis=1),
                  [c for c in out if c.startswith(tuple(f's16aq{q}' for q in questions))]]
    return out.assign(source=source).set_index('source', append=True)


def inputs_pay_9999(wave=None):
    """The non-family worker, day and pay cells of each plot with a pay answer
    of 9,999."""
    return _inputs_9999(wave, PAY_9999_KEY, LABOR_SOURCE_HIRED, _HIRED_LABOR, 'c')


def inputs_family_days_9999(wave=None):
    """The family member and day cells of each plot with a family day answer
    of 9,999."""
    return _inputs_9999(wave, DAYS_9999_KEY, LABOR_SOURCE_FAMILY, _FAMILY_LABOR, 'b')


# The served label and input codes of _/s16b_2021.py (SACK_50KG_UNIT,
# MINERAL_FERTILISER_CODES); the adapter loader returns callables only.
_SACK_50KG_UNIT = 'Sac (50 kg)'
_SACK_25KG_UNIT = 'Sac (25 kg)'
_GROUNDNUT_SACK_UNIT = 'Sac (78 kg)'
_MINERAL_FERTILISER_CODES = (3, 4, 5, 6)


def _sac_gros_inputs(wave, decision):
    """#2485 original 16B answers at the served key, before the country ID walk."""
    from lsms_library.missing_codes import decode
    from lsms_library.paths import countries_root

    if wave not in (None, '2021-22'):
        raise KeyError('Senegal #2485 applies to 2021-22 only')
    base = countries_root() / 'Senegal'

    def read(section):
        path = f'2021-22/Data/s16{section}_me_sen2021.dta'
        native = tools.get_dataframe(base / path, convert_categoricals=False,
                                     missing_codes=False)
        decoded, _, _ = decode(native, 'Senegal', path)
        return native, decoded

    # Registry replay runs under missing_codes.native(). Classify the exact
    # decoded view used in production, then return the original answers.
    raw, decoded = read('b')
    parcels, evidence = read('a')
    crops, crop_evidence = read('c')
    adapter = tools.get_formatting_functions(base / '_' / 's16b_2021.py', 's16b_2021')
    decisions = adapter['_sac_gros_decisions'](decoded, evidence, crop_evidence)
    native_keys = list(decisions.index.names)
    # Every sack 16C weighs, whatever the card called it.
    decisions['seed16c_sack_any'] = decisions[
        list(adapter['sack_unit'].__globals__['_SEED_16C_SACK_UNITS'])].any(axis=1)
    chosen = decisions.loc[decisions[decision]]
    selected = decoded['s16bq02'].eq(1) & pd.MultiIndex.from_frame(
        decoded[native_keys]).isin(chosen.index)
    rows = decoded.loc[selected]
    maps = {name: tools.get_categorical_mapping(
        tablename=name, idxvars='Original Label',
        dirs=[str(base / '2021-22' / '_'), str(base / '_')],
        **{'Preferred Label': 'Preferred Label'})
        for name in ('harmonize_input', 'harmonize_seed_crop', 'u')}
    projected = adapter['s16b_plot_inputs'](
        rows, household_id=i, input_map=maps['harmonize_input'],
        seed_crop_map=maps['harmonize_seed_crop'], unit_map=maps['u'])
    levels = projected.index.to_frame(index=False)
    order = pd.MultiIndex.from_frame(projected[native_keys])
    if not order.equals(chosen.index):
        raise ValueError('Senegal #2485 input replay changed source order')
    levels.loc[chosen['kg'].to_numpy(), 'u'] = 'Kg'
    levels.loc[chosen['sack50'].to_numpy(), 'u'] = _SACK_50KG_UNIT
    # The sack ruling: the unit each decision serves.  A planted-area sack
    # keeps the card's unit.
    constants = adapter['sack_unit'].__globals__     # the adapter module's names
    if (_SACK_25KG_UNIT, _GROUNDNUT_SACK_UNIT) != (
            constants['SACK_25KG_UNIT'], constants['GROUNDNUT_SACK_UNIT']):
        raise ValueError('Senegal #2485 sack labels differ between the build and the replay')
    levels['u'] = levels['u'].where(~chosen['medium50'].to_numpy(), _SACK_50KG_UNIT)
    levels['u'] = levels['u'].where(~chosen['small25'].to_numpy(), _SACK_25KG_UNIT)
    levels['u'] = levels['u'].where(~chosen['groundnut78'].to_numpy(), _GROUNDNUT_SACK_UNIT)
    for name in ('seed16c_kg', 'seedarea_kg'):
        levels['u'] = levels['u'].where(~chosen[name].to_numpy(), 'Kg')
    weighed = chosen[list(constants['_SEED_16C_SACK_UNITS'])].any(axis=1).to_numpy()
    levels['u'] = levels['u'].where(~weighed, pd.Series(
        [adapter['sack_unit'](kg) if flag else None
         for kg, flag in zip(chosen['sack_kg'], weighed)], index=levels.index))
    columns = native_keys + ['s16bq02', 's16bq03a', 's16bq03b', 's16bq05', 's16bq07a',
                         's16bq07b', 's16bq08', 's16bq09a', 's16bq09b', 's16bq09c']
    out = raw.loc[selected, columns].copy()
    if decision in ('kg', 'sack_doubt', 'card_sack_doubt'):
        # Tuples retain every plot in source order, blanks included. All
        # parcel inputs for the same household use the same positions.
        fields = ['s16aq09a', 's16aq09b', 's16aq47', 's16aq24a', 's16aq24b']
        fields.extend(f's16aq{q}{letter}{n}' for q in (29, 31)
                      for letter in 'abcd' for n in (1, 2))
        grouped = parcels.groupby(['grappe', 'menage'], sort=False)[fields].agg(tuple)
        aligned = grouped.reindex(pd.MultiIndex.from_frame(out[['grappe', 'menage']]))
        out[fields] = aligned.to_numpy()
    if decision in _SEED_SACK_DECISIONS:
        # Section 16C for the household's parcels of the crop: the answers as
        # filed (tuples in file order) and the two numbers the rule compares.
        wanted = constants['SEED_CROPS_16C']
        fields = ['s16cq02', 's16cq03', 's16cq04', 's16cq07', 's16cq08', 's16cq10a', 's16cq10b']
        by_crop = crops.groupby(['grappe', 'menage', 's16cq04'], sort=False)[fields].agg(tuple)
        found = adapter['seed_evidence_16c'](crop_evidence, evidence)
        keys = list(out[native_keys].itertuples(index=False, name=None))
        filed = []
        for grappe, menage, code in keys:
            rows = [by_crop.loc[(grappe, menage, crop)] for crop in wanted.get(code, ())
                    if (grappe, menage, crop) in by_crop.index]
            filed.append([tuple(value for row in rows for value in row[field])
                          for field in fields])
        for position, field in enumerate(fields):
            out[field] = [values[position] for values in filed]
        matched = found.reindex(pd.MultiIndex.from_tuples(keys))
        out['kg_16c'] = matched['kg16c'].to_numpy()
        out['planted_ha_16c'] = matched['planted_ha'].to_numpy()
        if decision == 'seed16c_sack_any':
            out['sack_kg_served'] = chosen['sack_kg'].to_numpy()
        if decision == 'groundnut78':
            purchased, priced = constants['GROUNDNUT_SACK_SOURCES_KG']
            out['sack_kg_from_purchases'] = purchased
            out['sack_kg_from_prices'] = priced
            out['sack_kg_served'] = (purchased + priced) / 2
    out.index = pd.MultiIndex.from_frame(levels)
    if not out.index.is_unique or len(out) != len(chosen):
        raise ValueError('Senegal #2485 input replay does not reproduce the selected rows')
    return out


_SEED_SACK_DECISIONS = ('seed16c_kg', 'seed16c_sack_any', 'seedarea_kg', 'seedarea_sack',
                        'groundnut78', 'seed16c_oversize', 'seed16c_neither')


def inputs_fertiliser_medium_sack_50kg(wave=None):
    """Original 16B answers behind the medium sacks of mineral fertiliser at 50 kg."""
    return _sac_gros_inputs(wave, 'medium50')


def inputs_fertiliser_small_sack_25kg(wave=None):
    """Original 16B answers behind the small sacks of mineral fertiliser at 25 kg."""
    return _sac_gros_inputs(wave, 'small25')


def inputs_seed_16c_kilograms(wave=None):
    """Original 16B and 16C answers behind seed uses read as kilograms by 16C."""
    return _sac_gros_inputs(wave, 'seed16c_kg')


def inputs_seed_sack_weighed_by_16c(wave=None):
    """Original 16B and 16C answers behind seed sacks weighed by 16C."""
    return _sac_gros_inputs(wave, 'seed16c_sack_any')


def inputs_seed_16c_kilograms_above_ceiling(wave=None):
    """Original 16B and 16C answers behind the 16C kilogram lines above the seed ceiling."""
    return _sac_gros_inputs(wave, 'seed16c_oversize')


def inputs_seed_16c_fits_neither(wave=None):
    """Original 16B and 16C answers behind seed lines whose 16C kilograms fit neither reading."""
    return _sac_gros_inputs(wave, 'seed16c_neither')


def inputs_seed_planted_area_kilograms(wave=None):
    """Original 16B and 16C answers behind seed uses read as kilograms by planted area."""
    return _sac_gros_inputs(wave, 'seedarea_kg')


def inputs_seed_planted_area_sacks(wave=None):
    """Original 16B and 16C answers behind seed uses the planted area reads as sacks."""
    return _sac_gros_inputs(wave, 'seedarea_sack')


def inputs_groundnut_seed_sack_78kg(wave=None):
    """Original answers behind the groundnut seed sacks served at 78 kg.

    The 16B line (sacks used, kilograms bought and what was paid), the
    household's 16C seed kilograms for groundnut, and the two estimates of a
    sack that the served weight is the mean of: 100 kg from kilograms bought
    per sack used, 56 kg from the price estimate.
    """
    return _sac_gros_inputs(wave, 'groundnut78')


def inputs_sac_gros_kilograms(wave=None):
    """Original 16B and matching 16A answers used for the kilogram decision."""
    return _sac_gros_inputs(wave, 'kg')


def inputs_sack_priced_purchase(wave=None):
    """Original 16B answers behind unresolved sack-priced purchases."""
    return _sac_gros_inputs(wave, 'unresolved')


def _sack_50kg_inputs_2018(doubt=False):
    """2018-19 `Sac` uses of mineral fertiliser, as filed, at the served key."""
    from lsms_library.missing_codes import decode
    from lsms_library.paths import countries_root
    from lsms_library.s16b_corrections import correct_s16b

    base = countries_root() / 'Senegal'
    path = '2018-19/Data/s16b_me_sen2018.dta'
    native = tools.get_dataframe(base / path, convert_categoricals=False, missing_codes=False)
    labels = tools.get_dataframe(base / path, convert_categoricals=True, missing_codes=False)
    codes, _, _ = decode(native, 'Senegal', path)
    # The build selects after the reviewed #2214 corrections. Do the same.
    codes, labels, _ = correct_s16b(codes, labels, country='Senegal', wave='2018-19')
    selected = (codes['s16bq02'].eq(1) & codes['s16bq01'].isin(_MINERAL_FERTILISER_CODES)
                & labels['s16bq03b'].astype('string').eq('Sac').fillna(False)
                & pd.to_numeric(codes['s16bq03a'], errors='coerce').gt(0)).to_numpy(dtype=bool)
    # The guard's purchase rule, as the build applies it: on the applied
    # lines after #2214, with the medians of their paid Kg purchases.
    adapter = tools.get_formatting_functions(base / '_' / 's16b_2021.py', 's16b_2021')
    applied = codes['s16bq02'].eq(1).to_numpy(dtype=bool)
    lines = pd.DataFrame({
        'Quantity': pd.to_numeric(codes['s16bq03a'], errors='coerce'),
        'Quantity_purchased': pd.to_numeric(codes['s16bq09a'], errors='coerce'),
        'Value_purchased': pd.to_numeric(codes['s16bq09c'], errors='coerce'),
        'Unit_purchased': codes['s16bq09b'].map({2: 'Kg'}).astype('string'),
    }).loc[applied]
    kilograms = np.zeros(len(codes), dtype=bool)
    kilograms[applied] = adapter['kilogram_priced_equal_purchase'](
        lines, codes.loc[applied, 's16bq01'])
    selected &= kilograms if doubt else ~kilograms
    input_map = tools.get_categorical_mapping(
        tablename='harmonize_input', idxvars='Original Label',
        dirs=[str(base / '2018-19' / '_'), str(base / '_')],
        **{'Preferred Label': 'Preferred Label'})
    columns = ['grappe', 'menage', 's16bq01', 's16bq02', 's16bq03a', 's16bq03b', 's16bq05',
               's16bq07a', 's16bq07b', 's16bq08', 's16bq09a', 's16bq09b', 's16bq09c']
    out = native.loc[selected, columns].copy()
    out.index = pd.MultiIndex.from_arrays([
        ['2018-19'] * len(out),
        [i(pd.Series(pair)) for pair in out[['grappe', 'menage']].itertuples(index=False, name=None)],
        labels.loc[selected, 's16bq01'].astype('string').map(lambda x: input_map.get(x, x)).to_numpy(),
        ['(not crop-specific)'] * len(out),
        ['Sac' if doubt else _SACK_50KG_UNIT] * len(out),
    ], names=['t', 'i', 'input', 'crop', 'u'])
    if not out.index.is_unique:
        raise ValueError('Senegal #2485 2018-19 sack replay repeats a served key')
    return out


def inputs_fertiliser_sack_50kg(wave=None):
    """Original 16B answers behind the sacks of mineral fertiliser stated at 50 kg."""
    if wave not in (None, '2018-19', '2021-22'):
        raise KeyError(f'Senegal #2485 50 kg sacks apply to 2018-19 and 2021-22, not {wave!r}')
    frames = []
    if wave in (None, '2018-19'):
        frames.append(_sack_50kg_inputs_2018())
    if wave in (None, '2021-22'):
        frames.append(_sac_gros_inputs('2021-22', 'sack50'))
    return pd.concat(frames)


def inputs_fertiliser_sack_probable_kilograms(wave=None):
    """Original answers behind the sack uses that are probably kilograms.

    2018-19: the 16B line, whose own purchase is the evidence.  2021-22: the
    16B line and, as tuples in file order, the household's 16A parcel areas
    and fertiliser answers, which give the rate.
    """
    if wave not in (None, '2018-19', '2021-22'):
        raise KeyError(f'Senegal #2485 sack guard applies to 2018-19 and 2021-22, not {wave!r}')
    frames = []
    if wave in (None, '2018-19'):
        frames.append(_sack_50kg_inputs_2018(doubt=True))
    if wave in (None, '2021-22'):
        frames.append(_sac_gros_inputs('2021-22', 'sack_doubt'))
        # Ruling of 2027-01-01: the same guard on medium and small sacks.
        frames.append(_sac_gros_inputs('2021-22', 'card_sack_doubt'))
    return pd.concat(frames)
