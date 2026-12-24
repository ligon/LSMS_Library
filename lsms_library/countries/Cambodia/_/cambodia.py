#!/usr/bin/env python

import pandas as pd
import numpy as np
import json
from ligonlibrary.dataframes import from_dta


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


def WeeksAway(value):
    '''
    Decode the 2019-20 weeks-away question (s02q14) to a numeric value.

    The source column mixes the label 'Absent less than one week' with
    numeric week counts (1.0 .. 52.0).  Left undecoded the label leaks
    into household_roster['WeeksAway'] as a string, breaking the numeric
    dtype and roster_to_characteristics' ``12 - weeks`` conversion
    (GH #502).  'Absent less than one week' means essentially no absence
    in the recall window, so it maps to 0; numeric counts pass through.
    '''
    if pd.isna(value):
        return pd.NA
    s = str(value).strip()
    if s.lower().startswith('absent less than'):
        return 0
    try:
        return int(float(s))
    except (TypeError, ValueError):
        return pd.NA


def age_sex_composition(df):
    Age_ints = ((0,4),(4,9),(9,14),(14,19),(19,31),(31,51),(51,100))
    testdf = _household_roster_from_df(df, sex='s02q03',
                                       sex_converter=lambda x: ['m', 'f'][x == 2],
                                       age='s02q05a', age_converter=None, HHID='HHID',
                                       Age_ints=Age_ints)
    testdf['log HSize'] = np.log(testdf[['girls', 'boys', 'men', 'women']].sum(axis=1))
    testdf.index.name = 'j'
    return testdf


# Hectares per native plot-area unit (GH #879).  The canonical schema
# (lsms_library/data_info.yml) declares plot_features.Area in HECTARES,
# with AreaUnit the provenance label of the original unit.  Cambodia
# 2019-20 (hh_sec_8.dta, s08q10a/s08q10b) records area in mixed units.
# SQUARE METERS / HECTARES / ACRE convert exactly (1 ha = 10,000 m^2;
# 1 acre = 0.404686 ha, the Nigeria/_/nigeria.py constant).  RAI and KONG
# have NO in-repo conversion factor and none is asserted here -- a rai is
# a THAI unit (0.16 ha) whose use in Cambodian data is undocumented, and
# 'kong' could not be identified at all.  Those rows keep Area = NaN with
# the native unit still recorded in AreaUnit (honest, not fabricated).
_PLOT_AREA_HECTARES_PER_UNIT = {
    'SQUARE METERS': 1.0 / 10000.0,
    'HECTARES': 1.0,
    'ACRE': 0.404686,
}


def plot_features(df):
    """df_edit hook: convert ``Area`` to hectares per-row on ``AreaUnit``.

    Rows whose native unit has no factor in
    :data:`_PLOT_AREA_HECTARES_PER_UNIT` (RAI, KONG, missing) get a NaN
    Area -- the schema's required column is in hectares and a guessed
    factor is worse than an honest gap (GH #879).  ``AreaUnit`` is left
    untouched: it is the provenance label of the unit the SURVEY
    recorded, not of the unit served.
    """
    df = df.copy()
    area = pd.to_numeric(df['Area'], errors='coerce')
    factor = df['AreaUnit'].astype(object).map(_PLOT_AREA_HECTARES_PER_UNIT)
    df['Area'] = area * pd.to_numeric(factor, errors='coerce')
    # The acquisition question explicitly identifies these two forms of
    # access. The other responses do not establish the household's tenure.
    df['Tenure'] = df['LandAcquisition'].astype('string').map({
        'RENTED IN': 'rented_in',
        'BORROWED FOR FREE': 'use_right',
    })
    return df


def individual_education(df):
    """df_edit hook: people who never attended school are ``No education``.

    The questionnaire asks the highest level completed (s11q06) only of people
    who said they had attended (s11q04), so a "No" there is the whole answer.
    A recorded level is never replaced.  A member with neither answer was not
    asked (the section starts at age 3) and stays missing.  Any other answer to
    s11q04 raises: it would otherwise lose every "No" without a warning.
    """
    df = df.copy()
    level = df['Educational Attainment'].astype(object)
    attended = df['_attended'].astype('string')
    unknown = sorted(set(attended.dropna()) - {'Yes', 'No'})
    if unknown:
        raise ValueError(f'Cambodia s11q04: expected Yes, No or blank, got {unknown}')
    never = attended.eq('No').fillna(False).astype(bool)
    df['Educational Attainment'] = level.mask(level.isna() & never, 'No education')
    return df.drop(columns='_attended')
