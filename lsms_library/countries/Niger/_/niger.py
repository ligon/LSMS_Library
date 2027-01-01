from pathlib import Path
import hashlib
import warnings

import pandas as pd
from lsms_library.ehcvm import crop_condition_codes, crop_condition_labels
import numpy as np
import json
from ligonlibrary.dataframes import from_dta
import pyreadstat
import lsms_library.local_tools as tools
from lsms_library.derivations import MULTI_SEP, union_keys
from lsms_library.labor_days import (GATE_OVERRULED, GATE_ZERO, MEMBER_DAY_SUM,
                                     WORKERS_TIMES_DAYS, line_keys, said_no_beside,
                                     union_line_keys)


Waves = {'2011-12': (),
         '2014-15': (),
         '2018-19': (),
         '2021-22': ()}


def i(x):
    """Create hhid from grappe + menage with '0' separator + zero-padded menage.

    Detects which wave based on column case:
    - 2014-15 (ECVMA): uppercase columns (GRAPPE, MENAGE, EXTENSION) -> no
      prefix; the third element is APPENDED as one digit, so (2, 1, 2) ->
      '20012'.  Every 2014-15 table passes all three (GH #679): EXTENSION 0 =
      the 2011 household found in place, 1 = moved whole, 2 = a split-off.
    - 2018-19/2021-22 (EHCVM): lowercase columns (grappe, menage) -> 'E_' prefix

    Uses '0' separator and zero-padded menage (2 digits) to prevent ID
    collisions (e.g., grappe=1,menage=23 vs grappe=12,menage=3).

    For scalar inputs (2011-12 hid), returns str(int(x)).
    """
    if isinstance(x, pd.Series):
        grappe = tools.format_id(x.iloc[0])
        menage = tools.format_id(x.iloc[1], zeropadding=2)
        if grappe is None or menage is None:
            return None

        # Check column names to detect which wave
        col_names = x.index.tolist()
        is_ehcvm = any(c.islower() for c in str(col_names[0]))

        if is_ehcvm:
            # 2018-19/2021-22 EHCVM: add prefix to prevent matching with ECVMA panel
            return 'E_' + grappe + '0' + menage
        else:
            # 2014-15 ECVMA: no prefix, may include EXTENSION
            if len(x) > 2:
                extension = str(int(x.iloc[2])) if pd.notna(x.iloc[2]) else '0'
                return grappe + '0' + menage + extension
            return grappe + '0' + menage
    return str(int(x))


def panel_ids(df):
    """Construct previous_i for Niger panel linkage.

    Handles two survey programs:
    - ECVMA (2014-15 -> 2011-12): previous_i = str(grappe*100 + menage)
      to match 2011-12's hid = grappe*100+menage format.
    - EHCVM (2021-22 -> 2018-19): previous_i = 'E_' + str(grappe) + str(menage)
      to match 2018-19's EHCVM composite ID format.

    For EHCVM waves, filter to panel households only (in_panel == 1).

    Note: Because ECVMA and EHCVM use different ID namespaces (no prefix vs 'E_'
    prefix), the two programs' panel linkage is independent even though
    local_tools.panel_ids() processes them sequentially.
    """
    if 'in_panel' in df.columns:
        # EHCVM wave (2021-22): filter to panel HHs with valid previous IDs
        # Must match i() format: 'E_' + format_id(grappe) + '0' + format_id(menage, zp=2)
        df = df[df['in_panel'] == 1]
        df = df[df['previous_grappe'].notna() & df['previous_menage'].notna()]
        grappe = df['previous_grappe'].apply(tools.format_id)
        menage = df['previous_menage'].apply(lambda x: tools.format_id(x, zeropadding=2))
        df['previous_i'] = 'E_' + grappe + '0' + menage
    else:
        # ECVMA wave (2014-15): previous_i matches 2011-12 hid = grappe*100+menage
        # 2011-12 uses scalar hid (not composite), so this format is correct as-is
        df = df[df['previous_grappe'].notna() & df['previous_menage'].notna()]
        df['previous_i'] = (
            (df['previous_grappe'].astype(float).astype(int) * 100
             + df['previous_menage'].astype(float).astype(int)).astype(str)
        )

    return df[['previous_i']]


def Age(value):
    '''
    Formatting age variable to numeric.
    '''
    try:
        return float(value)
    except (ValueError, TypeError):
        return np.nan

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

def age_handler(df, interview_date = None, format_interv = None, age = None, dob = None, format_dob  = None, m = None, d = None, y = None, interview_year = None):
    '''
    a function to fill ages with the best available information for age, prioritizes more precise estimates

    Args:
        interview_date : column name containing interview date
        format_interv: argument to be passed into pd.to_datetime(, format=) for interview_date
        age : column name containing age in years
        dob: column name containing date of birth
        format_dob: to be passed into pd.to_datetime(, format=) for date of birth
        m, d, y: pass column names for month, day, and year respectively
        interview_year: column name containing year of interview; please enter an estimation in case an interview date is not found

    Returns:
    dataframe: mutates the dataframe to add an 'age' column and returns the dataframe
    '''

    if interview_date:
        df[interview_date] = pd.to_datetime(df[interview_date], format = format_interv)
    if dob:
        df[dob] = pd.to_datetime(df[dob], format = format_dob)

    def _safe_int(val):
        """Convert to int, returning None for Stata missing codes ('.')."""
        try:
            return int(val)
        except (ValueError, TypeError):
            return None

    def fill_func(x):
        if age and pd.notna(x[age]):
            v = _safe_int(x[age])
            return v if v is not None else pd.NA

        #conversion to pd.datetime obj of the date of birth if we are given mdy
        date_of_birth = None
        year_born = None
        if (m and d and y) and (x[[m, d, y]].notna().all()):
            mi, di, yi = _safe_int(x[m]), _safe_int(x[d]), _safe_int(x[y])
            if mi is not None and di is not None and yi is not None:
                date_conv = f'{mi}/{di}/{yi}'
                date_of_birth = pd.to_datetime(date_conv, format='%m/%d/%Y',
                                               errors='coerce')

        if dob and pd.notna(x[dob]):
            date_of_birth = x[dob]

        if pd.notna(date_of_birth):
            year_born = date_of_birth.year
            if interview_date and pd.notna(x[interview_date]):
                return (x[interview_date] - date_of_birth).days / 365.25

        elif (y and pd.notna(x[y])) or pd.notna(year_born):
            used_year = year_born or _safe_int(x[y])
            if used_year is None:
                return pd.NA
            if interview_date and pd.notna(x[interview_date]):
                return x[interview_date].year - used_year
            elif interview_year and pd.notna(x[interview_year]):
                iy = _safe_int(x[interview_year])
                return (iy - used_year) if iy is not None else pd.NA

        else:
            return pd.NA

    df['age'] = df.apply(fill_func, axis = 1)

    return df


# ---------------------------------------------------------------------------
# plot_features (GH #167; EHCVM cluster)
# ---------------------------------------------------------------------------
#
# Niger is an EHCVM sibling of the Mali reference implementation
# (PR #284).  The agriculture-parcel module s16a_me_ner{year}.dta uses
# the same uniform EHCVM column scheme.  The shared harmonization lives
# in ``plot_features_for_wave``; each wave's ``_/plot_features.py`` is a
# thin loader that hands the raw DataFrame plus a column map to it.
#
# NIGER-SPECIFIC delta: 2021-22 s16aq10 adds code 7 = Co-propriétaire,
# which Niger's harmonize_tenure maps to ``owned`` (2018-19 has codes
# 1-6 only, identical to Mali).
#
# i() above already produces the EHCVM composite id ('E_' + grappe + '0'
# + zero-padded menage) when handed a lowercase-named (grappe, menage)
# Series, matching sample().i natively.


def _harmonized_codes(tablename, key='Code', value='Preferred Label'):
    """Load a ``{int code -> Preferred Label}`` dict from
    ``categorical_mapping.org`` for one of the plot_features harmonize_*
    tables.  Codes whose Preferred Label is blank / '---' map to NA so
    the corresponding column stays NaN.  Mirrors the Mali reference."""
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
    """Build canonical ``plot_features`` for one Niger EHCVM wave.

    See ``Mali/_/mali.py:plot_features_for_wave`` for the full contract
    (this is a direct sibling).  Returns a DataFrame indexed by
    ``(t, i, plot_id)`` with columns ``Area`` (hectares float),
    ``AreaUnit`` (always 'hectares'), ``AreaSelfReported`` (reported
    farmer-estimate area in hectares, distinct from the GPS-preferred
    ``Area``), ``MeasuredArea`` (the GPS reading alone, hectares, under the
    same clamp; never the estimate) and ``GPSMeasured`` (s16aq45, nullable
    bool), ``Tenure``, ``TenureSystem``, ``PlotCertificate``
    (nullable bool: has a formal land document), ``SoilType`` (str),
    ``SoilFertility`` (reported good/medium/poor str), and ``Irrigated``
    (nullable bool).

    The three reported item attributes added in the 2026-06-14 WB-parity
    audit (GAP 6) — ``AreaSelfReported`` (s16aq09a/b), ``PlotCertificate``
    (s16aq13), ``SoilFertility`` (s16aq20) — are emitted only when the
    matching ``colmap`` keys (``area_est``/``area_est_unit``,
    ``certificate``, ``fertility``) are supplied; otherwise they fall back
    to all-NA so the schema stays stable across waves that lack them.

    Niger note: ``i`` is built with Niger's ``i()`` formatter from a
    lowercase-named (grappe, menage) Series so the EHCVM 'E_' prefix
    fires and the id matches ``sample().i``.  ``plot_id =
    "{field_no}_{parcel_no}"`` is unique within ``(grappe, menage)``.
    """
    tenure_map = _harmonized_codes('harmonize_tenure')
    tenure_system_map = _harmonized_codes('harmonize_tenure_system')
    soil_map = _harmonized_codes('harmonize_soil')
    water_map = _harmonized_codes('harmonize_water')

    c = colmap

    # Drop s16a placeholder rows for non-farming households: one row per
    # household with NO field/parcel number and every plot attribute
    # blank.  Keeping them would emit a content-free "nan_nan" plot_id
    # per household and collide once two such households id_walk to the
    # same baseline id (Mali had ~3286 such rows in 2021-22; Niger has
    # none in either wave, but the guard is kept for parity / safety).
    src = source[source[c['field_no']].notna() & source[c['parcel_no']].notna()].copy()

    # Household id: EHCVM composite (grappe, menage) via niger.i().  Build
    # a Series with the original lowercase column names as its index so
    # i()'s is_ehcvm detection fires and prefixes 'E_'.
    g_col, m_col = c['grappe'], c['menage']
    hh = src.apply(lambda r: i(pd.Series([r[g_col], r[m_col]],
                                         index=[g_col, m_col])),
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

    # GPSMeasured / MeasuredArea (ruling @ligon 2026-12-21, with GH #2187): the
    # "measured by GPS?" flag (s16aq45: 1 Oui -> True, 2 Non -> False) and the
    # GPS reading alone (s16aq47, hectares) on a parcel flagged measured, under
    # the same GH #327 clamp as Area, so a recorded 0 or a reading above
    # 1,000 ha is NA, as Area is there.  Never filled from the estimate.
    gps_measured = gps_flag.map({1: True, 2: False}).astype('boolean')
    measured_ha = area_gps.where((gps_flag == 1).fillna(False).astype(bool))
    measured_ha = measured_ha.where(
        ((measured_ha > 0) & (measured_ha <= 1000)) | measured_ha.isna(), pd.NA)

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

    # AreaSelfReported (WB parity: area_self_reported / self_reported_area).
    # The REPORTED farmer-estimate parcel area (s16aq09a), in hectares,
    # carried distinct from ``Area`` (which prefers GPS where measured).
    # WB keeps the self-reported estimate as its own variable rather than
    # folding it into the GPS-preferred area; we mirror that here so the
    # reported estimate survives even on plots where GPS was used.  Same
    # unit conversion (1=Ha, 2=m^2 -> /10000) and plausibility clamp
    # (GH #327) as ``Area``.  ``est_ha`` was already computed above.
    area_self = est_ha.where(((est_ha > 0) & (est_ha <= 1000)) | est_ha.isna(), pd.NA)

    # PlotCertificate (WB parity: plot_certificate).  Reported bool from
    # s16aq13 "Avez-vous un document légal qui affirme votre possession de
    # cette parcelle?" — codes 1-5 are a formal land document (Titre
    # foncier / Permis d'exploiter / Procès-verbal / Bail / Convention de
    # vente) -> True; code 7 (Aucun) -> False; code 6 (Autre) and missing
    # -> NA.  This is a SECOND, complementary projection of s16aq13: the
    # existing ``TenureSystem`` maps only the three codes (1,2,4) that
    # imply a clear tenure regime, whereas WB's plot_certificate is the
    # binary has-any-document fact over the same question.  Not a transform
    # (no sum/count/PCA) — a direct reported recode of one source column.
    plot_certificate = pd.Series(pd.NA, index=src.index, dtype='boolean')
    if c.get('certificate') in src.columns:
        cert_code = src[c['certificate']].astype('Int64')
        has_doc = cert_code.isin([1, 2, 3, 4, 5])
        plot_certificate = has_doc.astype('boolean')
        # code 7 = Aucun -> False (already via isin); code 6 = Autre and
        # any missing -> NA (not a defensible yes/no).
        plot_certificate = plot_certificate.where(cert_code.isin([1, 2, 3, 4, 5, 7]), pd.NA)

    # SoilFertility (WB parity: a reported soil-quality tag; WB's
    # soil_fertility_index is a banned PCA transform, but s16aq20 records
    # the farmer's REPORTED fertility rating directly).  s16aq20 codes
    # 1=Bonne -> good, 2=Moyenne -> medium, 3=Faible -> poor.  Emitted as
    # a normalized English ordinal string; no parallel categorical table
    # (the three labels are identical across both EHCVM waves).
    fertility_map = {1: 'good', 2: 'medium', 3: 'poor'}
    soil_fertility = pd.Series(pd.NA, index=src.index, dtype='string')
    if c.get('fertility') in src.columns:
        soil_fertility = _map_codes(src[c['fertility']], fertility_map)

    df = pd.DataFrame({
        't':                t,
        'i':                hh.values,
        'plot_id':          plot_id.values,
        'Area':             area_ha.values,
        'AreaUnit':         area_unit.values,
        'AreaSelfReported': area_self.values,
        'MeasuredArea':     measured_ha.astype('float64').values,
        'GPSMeasured':      gps_measured.values,
        'Tenure':           tenure.values,
        'TenureSystem':     tenure_system.values,
        'PlotCertificate':  plot_certificate.values,
        'SoilType':         soil_type.values,
        'SoilFertility':    soil_fertility.values,
        'Irrigated':        irrigated.values,
    })
    df = df.set_index(['t', 'i', 'plot_id'])
    return df


#: ECVMA Section 1 codes for an area nobody recorded (GH #2187): 999999 in all
#: four area fields, and the one 999998 in 2014-15's GPS reading (AS01Q07).
#: Decoded to NA at the read as tier-B decisions (missing_codes.yml); reaching
#: the builder means a decision did not fire.
ECVMA_AREA_CODES = (999999, 999998)
#: A code in one wave's GPS field only: 2014-15 writes 999 m^2 on 39 parcels,
#: 38 of them flagged unmeasured (ruling @ligon 2026-12-22; tier B in
#: missing_codes.yml).  Not a code in the estimate fields, where a 999 m^2
#: estimate would be an area, so it is checked on the GPS field alone.  2011-12
#: writes 1 m^2 on 8 parcels, 5 of them flagged unmeasured, whose estimates are
#: 200 to 37,000 m^2 (GH #2364, ruling @ligon 2026-12-23).
ECVMA_GPS_CODES = {'2011-12': (1,), '2014-15': (999,)}

#: AreaUnit for an ECVMA parcel: both Section 1 areas are asked in m^2.
ECVMA_AREA_UNIT = 'square metres'


#: Section 1 parcel attributes in the ECVMA waves (GH #2187; ruling @ligon
#: 2026-12-21, "map tenure, soil and irrigation from ECVMA Section 1. Use each
#: wave's own codes and a code map, with NA only where the question was not
#: asked").  One map per question per wave, on the wave's own codes, never the
#: EHCVM harmonize_* tables (whose codes differ).  A code a map does not list
#: RAISES; a code mapped to None is served NA ("manquant", or an answer that
#: does not say: the reason is beside each).  Targets follow Niger's EHCVM
#: maps by meaning (categorical_mapping.org harmonize_tenure, harmonize_soil,
#: harmonize_tenure_system).
ECVMA_SECTION_1 = {
    '2011-12': {
        # as01q16.  The French release's value labels (ecvmaas1_p1.dta) read 2
        # "prêt (gratuit)" and 4 "location": they are swapped.  The French and
        # English questionnaires (Q1.16: 2 Location, 4 Prêt gratuit), the
        # English labels of ecvmaas1_p1_en.dta (2 Rent, 4 Loan) and the data's
        # own skip agree: Q1.22, the rent or pledge amount, is answered by all
        # 138 code-2 and 149 code-3 parcels and by none of the 915 code 4.
        'tenure': {1: 'owned', 2: 'rented_in', 3: 'other_tenure',   # 3 hypothèque (mise en gage)
                   4: 'use_right', 5: 'other_tenure', 9: None},
    },
    '2014-15': {
        # AS01Q14: 2 Copropriété -> owned (EHCVM 2021-22's 7 Co-propriétaire).
        'tenure': {1: 'owned', 2: 'owned', 3: 'rented_in', 4: 'other_tenure',
                   5: 'use_right', 6: 'other_tenure', 9: None},
    },
}
#: The land document (2011-12 as01q18, 2014-15 AS01Q15; same codes), asked of
#: owned parcels only (2011-12 Propriété, 2014-15 Propriété and Copropriété):
#: NA on every other parcel, where it was not asked.
ECVMA_DOCUMENT_CERTIFICATE = {1: True,    # titre foncier
                              2: True,    # certificat coutumier
                              3: True,    # attestation de vente
                              4: None,    # autre document: NA, as EHCVM's s16aq13 6 Autre
                              5: False,   # aucun document
                              9: None}    # manquant
#: TenureSystem from the document, as Niger's EHCVM harmonize_tenure_system
#: does: only a document that implies a regime is mapped.  An attestation de
#: vente, another document or none says nothing about the regime: NA although
#: the question was answered.
ECVMA_DOCUMENT_TENURE_SYSTEM = {1: 'freehold', 2: 'customary', 3: None, 4: None,
                                5: None, 9: None}
#: Soil (2011-12 as01q23, 2014-15 AS01Q23; same codes): sableux, limoneux,
#: argileux, glacis, autre -- the EHCVM s16aq18 categories.
ECVMA_SOIL = {1: 'sandy', 2: 'loam', 3: 'clay', 4: 'hardpan', 5: 'other', 9: None}
#: Water source codes that are an irrigation source: cours d'eau, puits,
#: forage, barrage / retenue d'eau.
ECVMA_IRRIGATION_SOURCES = (1, 2, 3, 4)


def _ecvma_codes(t, src, column, allowed):
    """``src[column]`` as nullable integer codes; a code outside ``allowed`` RAISES."""
    codes = pd.to_numeric(src[column], errors='coerce')
    bad = codes.notna() & ~codes.isin(list(allowed))
    if bad.any():
        raise ValueError(f'{t} plot_features: {column} holds code(s) '
                         f'{sorted(set(codes[bad].tolist()))} outside its map')
    return codes.astype('Int64')


def _ecvma_map(t, src, column, code_map, dtype):
    codes = _ecvma_codes(t, src, column, code_map)
    kept = {k: v for k, v in code_map.items() if v is not None}
    return codes.map(kept).astype(dtype)


def _ecvma_irrigated(t, src, c):
    """Irrigated from the wave's water-source questions; the two waves ask
    different questions, so they are not comparable.

    Matched to EHCVM (ruling @ligon 2026-12-22): a "non concerné" answer is
    False, as EHCVM serves False for every non-irrigation answer; an "autre"
    answer is True where the wave's own routing shows it is an irrigation
    source, else NA; "manquant" is NA.

    2011-12 asks the rainy-season main source (as01q39: 1-4 sources, 5 rain,
    6 autre, 7 non concerné, 9) and the contre-saison main and second sources
    (as01q34a: 1-4, 5 autre, 6 non concerné, 9; as01q38a: 1-4, 5 autre, 9).
    A contre-saison "autre" is an irrigation source: all 18 such parcels
    answer the irrigation-method, irrigation-count and sufficiency questions
    (as01q34b, as01q35a/b, as01q36), as the four named sources do, and "non
    concerné" skips them.  A rainy-season "autre" has no follow-up, so it
    says nothing about irrigation: NA unless another answer is a source.
    True if the rainy-season source is 1-4 or a contre-saison source is 1-5;
    False if the rainy-season source is rain or non concerné and the
    contre-saison one non concerné.

    2014-15 asks one main source for the campaign (AS01Q31, the codes of
    as01q39), whether another was used (AS01Q35: 1 yes, 2 no, 9) and which
    (AS01Q36, the codes of as01q38a).  The questionnaire prints the routing
    (ecvma2_quest_agr_p1.pdf, pp. 7-8): on Q1.31 rain skips to Q1.35 (another
    source?), "autre" to Q1.34 ("enough water for irrigation?", which both
    such parcels answer yes) and non concerné to Q1.38; on Q1.36 "autre"
    skips to Q1.38.  So "autre" skips the irrigation-method and count
    questions (AS01Q32, AS01Q33, AS01Q37), as rain does, and is NA here
    unless the other answer is a source (ruling @ligon 2026-12-22, "only
    where the routing shows it, as built").  True if the main or second
    source is 1-4; False if the main source is rain or non concerné and no
    other was used.
    """
    water = list(ECVMA_IRRIGATION_SOURCES)
    if t == '2011-12':
        rain = _ecvma_codes(t, src, c['water_rain'], (1, 2, 3, 4, 5, 6, 7, 9))
        dry = _ecvma_codes(t, src, c['water_dry'], (1, 2, 3, 4, 5, 6, 9))
        dry2 = _ecvma_codes(t, src, c['water_dry2'], (1, 2, 3, 4, 5, 9))
        true = rain.isin(water) | dry.isin(water + [5]) | dry2.isin(water + [5])
        false = rain.isin([5, 7]) & (dry == 6)
    elif t == '2014-15':
        main = _ecvma_codes(t, src, c['water_main'], (1, 2, 3, 4, 5, 6, 7, 9))
        other = _ecvma_codes(t, src, c['water_other_used'], (1, 2, 9))
        second = _ecvma_codes(t, src, c['water_second'], (1, 2, 3, 4, 5, 9))
        true = main.isin(water) | second.isin(water)
        no_other = (other == 2).fillna(False).astype(bool) | other.isna()
        false = main.isin([5, 7]) & no_other
    else:
        raise ValueError(f'{t} plot_features: no ECVMA irrigation rule for this wave')
    true = true.fillna(False).astype(bool)
    false = false.fillna(False).astype(bool) & ~true
    out = pd.Series(pd.NA, index=src.index, dtype='boolean')
    out[false] = False
    out[true] = True
    return out


def plot_features_for_ecvma(t, src, hh, colmap):
    """Build ``plot_features`` for one Niger ECVMA wave from Section 1 (GH #2187).

    ``src`` is the wave's passage-1 parcel roster (2011-12 ``ecvmaas1_p1_en``,
    2014-15 ``ECVMA2_AS1P1``), one row per parcel; ``hh`` is the household id
    already built from it with :func:`i` (2014-15 passes EXTENSION, GH #679).
    ``colmap`` names ``passage``, ``field_no``, ``parcel_no``, ``area_est``
    (the farmer's estimate, m^2), ``area_gps`` (the GPS reading, m^2),
    ``gps_measured`` (was the parcel measured: 1 yes, 2 no, 9 missing),
    ``tenure``, ``document`` (the land document), ``soil`` and the wave's
    water-source questions (:func:`_ecvma_irrigated`).

    Niger's EHCVM area rule (:func:`plot_features_for_wave`), with the three
    changes ruled for #2187 (@ligon 2026-12-21, option (a)):

    - 999999 in either area is missing, as are 2014-15's one GPS 999998 and
      its 39 GPS 999s, and 2011-12's 8 GPS readings of 1 (GH #2364).  The read decodes them (tier B); a code reaching this
      function RAISES.
    - A GPS reading of 0 on a parcel flagged measured is no reading, so
      ``Area`` falls back to the farmer's estimate there.
    - ``MeasuredArea`` (the GPS reading alone, hectares; NA where the parcel is
      not flagged measured, the reading is 0 or missing, or the clamp rejects
      it) and ``GPSMeasured`` (the flag: True 1, False 2, NA otherwise) are
      served beside ``Area``.

    ``Area`` is the GPS reading where the parcel is flagged measured and the
    reading is positive, otherwise the farmer's estimate, both m^2 / 10,000,
    then the GH #327 clamp to (0, 1000] ha.  A positive reading on a parcel
    flagged unmeasured is not used, as in EHCVM.  ``AreaSelfReported`` is the
    clamped estimate.  ``AreaUnit`` is 'square metres' wherever ``Area`` is
    served.

    Tenure, TenureSystem, PlotCertificate, SoilType and Irrigated come from
    Section 1 through the wave's code maps (``ECVMA_SECTION_1`` and the
    ``ECVMA_*`` maps beside it; second ruling 2026-12-21).  SoilFertility
    stays NA: neither ECVMA questionnaire asks about soil quality.

    Passage 1 only (the roster is the passage-1 file; a row of another passage
    RAISES).  One row per parcel: a repeated ``(i, plot_id)`` RAISES.
    """
    c = colmap
    passage = pd.to_numeric(src[c['passage']], errors='coerce')
    if not (passage == 1).all():
        raise ValueError(f'{t} plot_features: {int((passage != 1).sum())} Section 1 row(s) '
                         'outside passage 1')
    hh = pd.Series(hh, index=src.index)
    keep = src[c['field_no']].notna() & src[c['parcel_no']].notna() & hh.notna()
    src, hh = src[keep], hh[keep]

    est = pd.to_numeric(src[c['area_est']], errors='coerce').astype('Float64')
    gps = pd.to_numeric(src[c['area_gps']], errors='coerce').astype('Float64')
    for name, values in (('area_est', est), ('area_gps', gps)):
        codes = ECVMA_AREA_CODES + (ECVMA_GPS_CODES.get(t, ()) if name == 'area_gps' else ())
        for code in codes:
            if (values == code).any():
                raise ValueError(f'{t} plot_features: {c[name]} still holds the code '
                                 f'{code}; the tier-B decision did not fire')
    flag = pd.to_numeric(src[c['gps_measured']], errors='coerce').astype('Int64')
    gps_measured = flag.map({1: True, 2: False}).astype('boolean')

    def clamp(ha):
        return ha.where(((ha > 0) & (ha <= 1000)) | ha.isna(), pd.NA)

    # A reading counts only on a parcel flagged measured, and 0 there is no
    # reading (#2187), so Area falls back to the estimate.
    is_reading = ((flag == 1) & (gps > 0)).fillna(False).astype(bool)
    reading_ha = (gps / 10000).where(is_reading)
    est_ha = est / 10000
    measured = clamp(reading_ha)
    area = clamp(reading_ha.where(reading_ha.notna(), est_ha))
    area_unit = pd.Series(ECVMA_AREA_UNIT, index=src.index, dtype='string').where(
        area.notna(), pd.NA)

    plot_id = (src[c['field_no']].apply(tools.format_id).astype(str) + '_'
               + src[c['parcel_no']].apply(tools.format_id).astype(str))
    if t not in ECVMA_SECTION_1:
        raise ValueError(f'{t} plot_features: no ECVMA Section 1 code maps for this wave')
    tenure = _ecvma_map(t, src, c['tenure'], ECVMA_SECTION_1[t]['tenure'], 'string')
    tenure_system = _ecvma_map(t, src, c['document'], ECVMA_DOCUMENT_TENURE_SYSTEM, 'string')
    certificate = _ecvma_map(t, src, c['document'], ECVMA_DOCUMENT_CERTIFICATE, 'boolean')
    soil = _ecvma_map(t, src, c['soil'], ECVMA_SOIL, 'string')
    irrigated = _ecvma_irrigated(t, src, c)
    na_str = pd.Series(pd.NA, index=src.index, dtype='string')
    df = pd.DataFrame({
        't':                t,
        'i':                hh.values,
        'plot_id':          plot_id.values,
        'Area':             area.astype('float64').values,
        'AreaUnit':         area_unit.values,
        'AreaSelfReported': clamp(est_ha).astype('float64').values,
        'MeasuredArea':     measured.astype('float64').values,
        'GPSMeasured':      gps_measured.values,
        'Tenure':           tenure.values,
        'TenureSystem':     tenure_system.values,
        'PlotCertificate':  certificate.values,
        'SoilType':         soil.values,
        'SoilFertility':    na_str.values,     # not asked in either ECVMA wave
        'Irrigated':        irrigated.values,
    }).set_index(['t', 'i', 'plot_id'])
    if not df.index.is_unique:
        raise ValueError(f'{t} plot_features: {int(df.index.duplicated().sum())} repeated '
                         '(i, plot_id); Section 1 is one row per parcel')
    return df


# ---------------------------------------------------------------------------
# ECVMA parcel use, amounts and the second visit (issues 2361, 2362, 2363)
# ---------------------------------------------------------------------------

#: What a stored number stands for when it is not an answer, per wave and
#: question.  Every code here is decoded to NA at the read (tier A from the
#: file's own label, or tier B in missing_codes.yml); the map keeps WHICH one
#: it was, for the ``*Status`` columns.  A decoded cell the map does not name,
#: or a mapped code the read did not decode, RAISES (:func:`_ecvma_status`).
#:
#: ``dont_know``     "ne sait pas": 9999998 on both questionnaires (Q1.20 /
#:                   1.20, Q1.21 / 1.21), and the same code typed one digit
#:                   short or long.
#: ``missing_code``  "manquant": all nines.
#: ``code_like``     a figure a nine-filled code explains and an amount does
#:                   not: 9999995, 9999990, 99999989 ...
#: ``filler_7``      a second-visit GPS "area" of 7 (or 1) square metres, on
#: ``filler_1``      parcels with no first-visit reading.
ECVMA_ANSWER_CODES = {
    '2011-12': {
        'rainy_area': {9998: 'dont_know', 99998: 'dont_know', 999998: 'dont_know',
                       999999: 'missing_code'},
        'sale_price': {9998: 'dont_know', 99998: 'dont_know', 999998: 'dont_know',
                       9999998: 'dont_know', 9999999: 'missing_code',
                       999995: 'code_like', 9999989: 'code_like'},
        'rental_value': {9999998: 'dont_know', 9999999: 'missing_code',
                         99995: 'code_like', 999995: 'code_like', 9999990: 'code_like',
                         9999995: 'code_like'},
        'rent_or_pledge': {9999998: 'dont_know', 9999999: 'missing_code'},
        'second_gps': {999998: 'missing_code', 999999: 'missing_code', 1: 'filler_1'},
        'distance': {999: 'missing_code'},
        'minutes': {999: 'missing_code'},
    },
    '2014-15': {
        'rainy_area': {999998: 'dont_know', 999: 'missing_code', 9999: 'missing_code',
                       999999: 'missing_code', 999990: 'code_like'},
        'sale_price': {99998: 'dont_know', 999998: 'dont_know', 9999998: 'dont_know',
                       99999998: 'dont_know', 9999: 'missing_code', 999999: 'missing_code',
                       9999999: 'missing_code', 99999999: 'missing_code',
                       99999988: 'code_like', 99999989: 'code_like', 99999992: 'code_like'},
        'rental_value': {9998: 'dont_know', 99998: 'dont_know', 999998: 'dont_know',
                         9999998: 'dont_know', 99999998: 'dont_know',
                         99999: 'missing_code', 999999: 'missing_code',
                         9999999: 'missing_code', 99999999: 'missing_code',
                         79999998: 'code_like', 89999998: 'code_like',
                         98999998: 'code_like', 99999992: 'code_like'},
        'rent_or_pledge': {99999990: 'code_like'},
        'second_gps': {999999: 'missing_code', 999: 'missing_code',
                       7: 'filler_7', 1: 'filler_1'},
        'distance': {999: 'missing_code'},
        'minutes': {999: 'missing_code'},
    },
}
ECVMA_YES_NO = {1: 'yes', 2: 'no', 9: 'missing_code'}
#: Why the household does not use the parcel (2011-12 as01q41, 2014-15 AS01Q39).
ECVMA_NONUSE_REASON = {1: 'fallow', 2: 'lent_out', 3: 'pledged_out', 4: 'rented_out',
                       5: 'other', 9: 'missing_code'}
#: Why the parcel was not measured (2011-12 as01q14, 2014-15 AS01Q12).
ECVMA_NOT_MEASURED_REASON = {1: 'in_locality_too_far', 2: 'outside_locality',
                             3: 'household_unavailable', 4: 'other', 9: 'missing_code'}
ECVMA_TRANSPORT = {1: 'on_foot', 2: 'bicycle', 3: 'motorcycle', 4: 'car', 5: 'cart',
                   6: 'donkey', 7: 'other', 9: 'missing_code'}
#: Tenure codes the questionnaire routes to each amount.  2011-12: owners
#: answer Q1.20 and Q1.21, renters and pledge-holders Q1.22.  2014-15: owners
#: and co-owners answer 1.20 and 1.21, renters and pledge-holders 1.22.
ECVMA_AMOUNT_ASKED = {
    '2011-12': {'owner': (1,), 'holder': (2, 3)},
    '2014-15': {'owner': (1, 2), 'holder': (3, 4)},
}


def _ecvma_status(t, name, decoded, native, asked=None):
    """``(value, status)`` of one question, from its decoded and native reads.

    ``status`` is ``recorded``, ``zero`` (a recorded 0, served as 0), one of
    the :data:`ECVMA_ANSWER_CODES` words (value NA), ``not_asked`` (blank, and
    ``asked`` is False: the questionnaire skips it) or ``blank`` (no answer on
    a parcel that was asked).  RAISES where the decode and the map disagree.
    """
    value = pd.to_numeric(decoded, errors='coerce').astype('Float64')
    raw = pd.to_numeric(native, errors='coerce').astype('Float64')
    codes = ECVMA_ANSWER_CODES[t][name]
    status = raw.astype('float64').map(codes).astype('string')
    coded = status.notna()
    wrong = (coded & value.notna()) | (raw.notna() & ~coded & (value.isna() | (value != raw).fillna(True)))
    if wrong.any():
        raise ValueError(f'{t} plot_features: {int(wrong.sum())} {name} cell(s) where the read '
                         f'and ECVMA_ANSWER_CODES disagree, e.g. {raw[wrong].iloc[0]}; keep '
                         'missing_codes.yml and the map in step')
    status = status.mask(raw.notna() & ~coded, 'recorded').mask((raw == 0).fillna(False), 'zero')
    blank = pd.Series('blank', index=raw.index, dtype='string')
    if asked is not None:
        blank = blank.mask(~asked, 'not_asked')
    return value, status.where(raw.notna(), blank)


def _ecvma_keys(src, hh, field_no, parcel_no):
    """``(i, plot_id)`` of each row, NA where the row names no parcel."""
    keep = src[field_no].notna() & src[parcel_no].notna() & hh.notna()
    plot = (src[field_no].apply(tools.format_id).astype(str) + '_'
            + src[parcel_no].apply(tools.format_id).astype(str))
    return pd.DataFrame({'i': hh.where(keep), 'plot_id': plot.where(keep)}, index=src.index)


def ecvma_parcel_answers(t, df, roster, work, second):
    """Add Section 1 / 2A answers and the second visit to ``df`` (issues 2361-2363).

    ``df`` is the frame :func:`plot_features_for_ecvma` returned.  Every column
    it already has comes back untouched, with its rows and their order; the new
    columns are joined on ``(i, plot_id)``.

    Each of ``roster`` (first visit, Section 1), ``work`` (first visit, Section
    2A) and ``second`` (second visit, Section 1) is ``(decoded, native, hh,
    colmap)``: the default read, the ``missing_codes=False`` read of the same
    file, the household id per row, and the source columns.

    First visit:

    - ``CurrentUse`` and ``NonUseReason``.  The question changes scope: 2011-12
      (1.40) asks about this rainy season or the dry season just past, 2014-15
      (1.38) about this rainy season only.
    - ``RainySeasonUse`` and ``RainySeasonArea`` (hectares, from square
      metres), with ``RainySeasonAreaStatus``.  ``no_record``: the parcel has
      no Section 2A row (2014-15, where 2A is a file of its own).  The area is
      asked only where the use answer is yes.
    - ``NotMeasuredReason``, ``DistanceFromHome`` (km), ``TransportMode``,
      ``TravelMinutes`` (one way, by that mode).
    - ``ParcelSalePrice``, ``ParcelRentalValue`` and ``ParcelRentOrPledge``,
      three different amounts in FCFA, each with its ``Status``.

    Second visit, by the same field and parcel numbers:

    - ``SecondVisitLink``: ``unique``, ``ambiguous`` (the key is on two rows),
      ``no_parcel`` (the household is on the second roster, the parcel is not)
      or ``no_household``.  Every other ``SecondVisit*`` column is NA unless
      the link is ``unique``.
    - ``SecondVisitGPSArea`` (hectares) and its status.  The form tells the
      enumerator to COPY the first visit's figure and to fill it only where it
      was blank, so it is not a second measurement.
      ``SecondVisitGPSComparison`` sets the two stored figures side by side.
      The first visit's ``GPSMeasured`` flag says nothing about this figure.
    - ``SecondVisitSurveyedBefore`` (2014-15 only) and
      ``SecondVisitRainySeasonUse``.
    """
    index = df.index
    decoded, native, hh, c = roster
    if len(decoded) != len(native):
        raise ValueError(f'{t} plot_features: the decoded and native rosters differ in length')
    keys = _ecvma_keys(native, hh, c['field_no'], c['parcel_no'])
    text = lambda frame, column, labels: _ecvma_map(t, frame, column, labels, 'string')  # noqa: E731
    num = lambda s: pd.to_numeric(s, errors='coerce')                                    # noqa: E731

    new = pd.DataFrame(index=native.index)
    new['CurrentUse'] = text(native, c['current_use'], ECVMA_YES_NO)
    new['NonUseReason'] = text(native, c['nonuse_reason'], ECVMA_NONUSE_REASON)
    new['NotMeasuredReason'] = text(native, c['not_measured_reason'], ECVMA_NOT_MEASURED_REASON)
    new['DistanceFromHome'], _ = _ecvma_status(t, 'distance', decoded[c['distance']],
                                               native[c['distance']])
    new['TransportMode'] = text(native, c['transport'], ECVMA_TRANSPORT)
    new['TravelMinutes'], _ = _ecvma_status(t, 'minutes', decoded[c['minutes']],
                                            native[c['minutes']])
    tenure = num(native[c['tenure']])
    asked = ECVMA_AMOUNT_ASKED[t]
    for column, name, who in (('ParcelSalePrice', 'sale_price', 'owner'),
                              ('ParcelRentalValue', 'rental_value', 'owner'),
                              ('ParcelRentOrPledge', 'rent_or_pledge', 'holder')):
        new[column], new[f'{column}Status'] = _ecvma_status(
            t, name, decoded[c[name]], native[c[name]], tenure.isin(asked[who]))
    gps_first = num(native[c['area_gps']])
    gps_codes = ECVMA_AREA_CODES + ECVMA_GPS_CODES.get(t, ())
    new['_first'] = gps_first.where((gps_first > 0) & ~gps_first.isin(gps_codes))
    out = _ecvma_join(t, 'Section 1', keys, new, index)
    if out['_joined'].isna().any():
        raise ValueError(f'{t} plot_features: a served parcel is not on the Section 1 roster')

    decoded, native, hh, c = work
    keys = _ecvma_keys(native, hh, c['field_no'], c['parcel_no'])
    use = num(native[c['rainy_use']])
    w = pd.DataFrame(index=native.index)
    w['RainySeasonUse'] = text(native, c['rainy_use'], ECVMA_YES_NO).fillna('blank')
    area, w['RainySeasonAreaStatus'] = _ecvma_status(
        t, 'rainy_area', decoded[c['rainy_area']], native[c['rainy_area']], use != 2)
    w['RainySeasonArea'] = area / 10000
    w = _ecvma_join(t, 'Section 2A', keys, w, index)
    for column in ('RainySeasonUse', 'RainySeasonAreaStatus'):
        w[column] = w[column].where(w['_joined'].notna(), 'no_record')
    out = out.join(w.drop(columns='_joined'))

    decoded, native, hh, c = second
    keys = _ecvma_keys(native, hh, c['field_no'], c['parcel_no'])
    s = pd.DataFrame(index=native.index)
    area, s['SecondVisitGPSStatus'] = _ecvma_status(
        t, 'second_gps', decoded[c['area_gps']], native[c['area_gps']])
    s['SecondVisitGPSArea'] = area / 10000
    s['_second'] = area.where(area > 0)
    s['SecondVisitSurveyedBefore'] = (
        text(native, c['surveyed_before'], ECVMA_YES_NO) if 'surveyed_before' in c
        else pd.Series(pd.NA, index=native.index, dtype='string'))
    s['SecondVisitRainySeasonUse'] = text(native, c['rainy_use'], ECVMA_YES_NO)
    named = keys['plot_id'].notna()
    repeated = named & keys.duplicated(keep=False)
    twice = pd.MultiIndex.from_frame(keys[repeated])
    s = _ecvma_join(t, 'second visit', keys[~repeated], s[~repeated], index)
    pairs = index.droplevel('t')
    link = pd.Series('no_household', index=index, dtype='string')
    link = link.mask(pairs.get_level_values('i').isin(set(hh.dropna())), 'no_parcel')
    link = link.mask(pairs.isin(twice), 'ambiguous').mask(s['_joined'].notna(), 'unique')
    s.insert(0, 'SecondVisitLink', link)
    one, two = out['_first'].astype('float64'), s['_second'].astype('float64')
    comparison = pd.Series('neither', index=index, dtype='string')
    comparison = comparison.mask(one.notna() & two.isna(), 'first_only')
    comparison = comparison.mask(one.isna() & two.notna(), 'second_only')
    comparison = comparison.mask(one.notna() & two.notna() & (one != two), 'different')
    comparison = comparison.mask(one.notna() & (one == two), 'same')
    s['SecondVisitGPSComparison'] = comparison.where(link == 'unique', pd.NA)
    out = out.join(s.drop(columns=['_joined', '_second'])).drop(columns=['_joined', '_first'])

    out = out[list(ECVMA_PARCEL_COLUMNS)].astype(
        {k: 'float64' if v == 'float' else 'string' for k, v in ECVMA_PARCEL_COLUMNS.items()})
    return pd.concat([df, out], axis=1)


def _ecvma_join(t, what, keys, frame, index):
    """``frame`` on ``(t, i, plot_id)``, aligned to ``index``; ``_joined`` marks
    a parcel that has a row.  A repeated key RAISES."""
    named = keys['plot_id'].notna()
    frame = frame[named].assign(_joined=1.0)
    frame.index = pd.MultiIndex.from_arrays(
        [[t] * int(named.sum()), keys.loc[named, 'i'], keys.loc[named, 'plot_id']],
        names=['t', 'i', 'plot_id'])
    if not frame.index.is_unique:
        raise ValueError(f'{t} plot_features: repeated (i, plot_id) in {what}')
    return frame.reindex(index)


#: The columns :func:`ecvma_parcel_answers` adds, in order.
ECVMA_PARCEL_COLUMNS = {
    'CurrentUse': 'str', 'NonUseReason': 'str',
    'RainySeasonUse': 'str', 'RainySeasonArea': 'float', 'RainySeasonAreaStatus': 'str',
    'NotMeasuredReason': 'str', 'DistanceFromHome': 'float', 'TransportMode': 'str',
    'TravelMinutes': 'float',
    'ParcelSalePrice': 'float', 'ParcelSalePriceStatus': 'str',
    'ParcelRentalValue': 'float', 'ParcelRentalValueStatus': 'str',
    'ParcelRentOrPledge': 'float', 'ParcelRentOrPledgeStatus': 'str',
    'SecondVisitLink': 'str', 'SecondVisitGPSArea': 'float', 'SecondVisitGPSStatus': 'str',
    'SecondVisitGPSComparison': 'str', 'SecondVisitSurveyedBefore': 'str',
    'SecondVisitRainySeasonUse': 'str',
}


#: The ten 2011-12 parcels whose first-visit GPS figure is a slip and whose
#: ``Area`` is the figure on the second visit's parcel list instead (GH #2364,
#: ruling @ligon 2026-12-23): six of grappe 183 cut to their thousands, and the
#: four of household 153-6, 10 to 1,000 times too large.  ``(i, plot_id):
#: (first-visit m^2, second-visit m^2)`` as recorded.  THESE TEN ONLY: across the
#: round, figures that differ by a power of ten side with the farmer's estimate
#: sometimes at the first visit and sometimes at the second, so there is no rule.
ECVMA_SECOND_VISIT_AREA = {
    ('18304', '1_1'): (82, 82754), ('18304', '2_1'): (24, 24286),
    ('18306', '1_1'): (13, 13744), ('18309', '1_1'): (18, 18695),
    ('18310', '1_1'): (22, 22925), ('18318', '1_1'): (80, 80866),
    ('15306', '1_1'): (485411, 48541), ('15306', '1_2'): (497614, 4976),
    ('15306', '2_1'): (863198, 863), ('15306', '3_1'): (683722, 683),
}
ECVMA_SECOND_VISIT_AREA_KEY = 'Niger::plot_features::second-visit-gps-area'

#: ``AreaCheck``: parcels read one by one for GH #2364, whose GPS and reported
#: areas differ more than 1,000 times and which stay as recorded.  Per wave,
#: ``(i, plot_id): (estimate m^2, GPS m^2, word)``.  A parcel not listed is not
#: flagged; it has not been checked.
#: ``i`` is the wave script's id (:func:`i`), before the panel re-key: 2014-15's
#: ``1520010`` is GRAPPE 152, MENAGE 1, EXTENSION 0, served as ``15201``.
ECVMA_AREA_CHECK = {
    '2011-12': {
        ('6913', '2_1'): (3000, 2, 'gps_suspect'),
        ('7306', '2_1'): (29741, 4, 'gps_suspect'),
        ('7605', '2_1'): (17888, 5, 'gps_suspect'),
    },
    '2014-15': {
        ('1520010', '1_1'): (4, 45747, 'report_suspect'),
        ('2090060', '2_1'): (50, 55643, 'unclear'),
        ('2600010', '2_1'): (2, 64387, 'report_suspect'),
        ('2600060', '2_1'): (4, 326244, 'report_suspect'),
        ('2600060', '3_1'): (5, 508503, 'report_suspect'),
        ('2600070', '1_1'): (1, 386969, 'report_suspect'),
        ('2600080', '2_1'): (2, 3270, 'report_suspect'),
        ('2700030', '1_1'): (1, 189438, 'report_suspect'),
        ('2700060', '2_1'): (2, 102691, 'report_suspect'),
        ('2700060', '3_1'): (1, 123584, 'report_suspect'),
        ('2700080', '1_1'): (2, 843169, 'report_suspect'),
    },
}


def derive_ecvma_second_visit_area(second_visit_m2):
    """Hectares from the second visit's GPS figure, in square metres."""
    return pd.to_numeric(second_visit_m2, errors='coerce').astype('float64') / 10000


def inputs_ecvma_second_visit_area(wave):
    """The registry ``inputs`` callable of second-visit-gps-area: the first visit's
    estimate and GPS figure and the second visit's GPS figure of the ten parcels,
    keyed by the served ``(t, i, plot_id)``."""
    from lsms_library.paths import countries_root
    if wave != '2011-12':
        raise ValueError(f"second-visit-gps-area is ['2011-12'], not {wave!r}")
    data = Path(countries_root()) / 'Niger' / wave / 'Data' / 'NER_2011_ECVMA_v01_M_Stata8'
    frames = []
    for name, columns in (('ecvmaas1_p1_en.dta', ['hid', 'as01q03', 'as01q05', 'as01q08',
                                                  'as01q09', 'as01q13']),
                          ('ecvmaas1_p2_en.dta', ['as01q09'])):
        raw = tools.get_dataframe(str(data / name), convert_categoricals=False)
        hh = raw['hid'].apply(lambda x: i(x) if pd.notna(x) else pd.NA)
        keys = _ecvma_keys(raw, hh, 'as01q03', 'as01q05')
        frame = raw[columns].set_axis(pd.MultiIndex.from_arrays(
            [[wave] * len(raw), keys['i'], keys['plot_id']], names=['t', 'i', 'plot_id']))
        frames.append(frame[frame.index.droplevel('t').isin(list(ECVMA_SECOND_VISIT_AREA))])
    first, second = frames
    return first.join(second.rename(columns={'as01q09': 'as01q09_second_visit'}),
                      validate='one_to_one')


def ecvma_area_rulings(t, df):
    """The GH #2364 rulings on the frame :func:`ecvma_parcel_answers` returned.

    ``Area`` of the ten :data:`ECVMA_SECOND_VISIT_AREA` parcels is the second
    visit's figure, and ``Derivation`` marks the row.  ``MeasuredArea`` keeps the
    first visit's figure as recorded, and no other row moves.  ``AreaCheck``
    flags the parcels of :data:`ECVMA_AREA_CHECK`, whose values do not change.
    A parcel that is absent, or whose figures are not the ones ruled on, RAISES.
    """
    df = df.copy()
    df['AreaCheck'] = pd.Series(pd.NA, index=df.index, dtype='string')
    df['Derivation'] = pd.Series(pd.NA, index=df.index, dtype='string')

    def row(key, **recorded):
        label = (t, *key)
        for column, m2 in recorded.items():
            if label not in df.index or not np.isclose(df.at[label, column], m2 / 10000, rtol=1e-9):
                raise ValueError(f'{t} plot_features: parcel {key} no longer has the {column} '
                                 f'({m2} m^2) that GH #2364 ruled on')
        return label

    if t == '2011-12':
        for key, (first, second) in ECVMA_SECOND_VISIT_AREA.items():
            label = row(key, MeasuredArea=first, SecondVisitGPSArea=second)
            df.loc[label, 'Area'] = derive_ecvma_second_visit_area(pd.Series([second])).iloc[0]
            df.loc[label, 'Derivation'] = ECVMA_SECOND_VISIT_AREA_KEY
    for key, (estimate, gps, word) in ECVMA_AREA_CHECK[t].items():
        df.loc[row(key, AreaSelfReported=estimate, MeasuredArea=gps), 'AreaCheck'] = word
    return df


# ---------------------------------------------------------------------------
# crop_production (GAP 1 — item-level crop harvest at (t, i, plot, crop, u))
# ---------------------------------------------------------------------------
#
# One row per REPORTED harvest record: a crop grown on a plot, with the
# reported harvest quantity in its native unit, plus reported sale
# quantity / sale value and the intercropped / perennial flags WHERE the
# instrument records them.  No aggregation — every reported line is kept;
# harvest_kg, yield, value-shares and main_crop are transformations, not
# columns here.
#
# Index = (t, i, plot, crop, u).  ``u`` is carried in the index (as in
# food_acquired) because a single (plot, crop) can be reported in more
# than one unit / harvest line, and collapsing those would be a sum.
# ``plot`` = "{field_no}_{parcel_no}" aligns with plot_features' plot_id.
#
# Crop instrument by wave:
#   2011-12  ecvmaas2e_p2  : plot-crop harvest + sold (qty/value) in one file.
#   2014-15  ECVMA2_AS2E1  : plot-crop harvest + harvest months; sold lives
#                            in ECVMA2_AS2E2 at CROP level (no plot) — joined
#                            to the plot-crop rows by (i, crop) where a
#                            household grows the crop on a single plot,
#                            else left NaN (cannot attribute to one plot).
#   2018-19  s16c          : plot-crop harvest + sold (qty/value) + intercrop.
#   2021-22  s16c (+s16d)  : plot-crop harvest + intercrop in s16c; sold
#                            (qty/value) in s16d at CROP level — joined the
#                            same single-plot way as 2014-15.
# perennial is NOT a separate flag in any Niger harvest module (the
# perennial-crop roster is a distinct instrument not wired here), so the
# ``perennial`` column is emitted all-NaN for parity with the schema.


def _crop_labels(source_codes, source_labels, crop_map):
    """Map a crop column (string labels from convert_categoricals=True)
    through ``harmonize_food`` (keyed on Original Label).  Unmapped labels
    pass through unchanged (kept visible, flagged by the sanity checker)."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: crop_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _unit_labels(unit_series, unit_map):
    """Map a harvest-unit column (string labels) through the ``u`` table.
    Unmapped labels pass through unchanged."""
    u = unit_series.astype('string')
    return u.map(lambda x: unit_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


# ---------------------------------------------------------------------------
# The `u` (unit) sentinel — GH #842 / #847
# ---------------------------------------------------------------------------
#
# `Unknown` is the sentinel every Niger table puts on the `u` index level when
# the enumerator recorded an amount and NO unit.  It is the CORPUS-canonical
# spelling, not a Niger invention: `data_info.yml` already defines `Unknown` as
# "the non-ordinal sentinel for don't-know / refused / unmappable"
# (individual_education), and Uganda's crop_production already writes it onto
# this very index level (uganda.py, `df['u'].where(df['u'].notna(), 'Unknown')`).
#
# WHY A SENTINEL AND NOT NaN — the same argument as CROP_NA below, and it is
# the whole of GH #842.  `u` is a DECLARED index level in four Niger tables
# (food_acquired, crop_production, plot_inputs, community_prices).  A NaN there
# is a DEFERRED silent deletion: the row is served, so no build-time guard
# fires, and it then vanishes in whichever `groupby` runs first — the
# framework's canonical de-dup (`_finalize_result`), `Feature()` assembly, or
# the user's own aggregation — because pandas `groupby(dropna=True)` drops NaN
# keys.  The loss is attributed to the consumer's code and counted nowhere.
# `Unknown` survives all three and says, in the table, that the unit is
# missing.
#
# WHY THE FRENCH `Manquant` WAS RETIRED.  Niger used to write the survey's own
# missing-marker label; the `u` table mapped `Manquant`/`manquant`/`produit
# absent` onto a `Manquant` Preferred Label.  That table is read on BOTH paths
# — at build time by `local_tools.get_categorical_mapping` (country file only)
# and at read time by `Country._apply_categorical_mappings` (global + country)
# — so it cannot yield `Manquant` in the parquet and `Unknown` at the API.  The
# two candidate read-path relabels were measured and both fail:
#   * a `spellings:` block on `u` in the canonical `data_info.yml` is read by
#     `diagnostics._check_declared_spellings` as a CLOSED vocabulary, and the
#     `u` vocabulary is deliberately open (GH #223) — every real unit in every
#     food/crop country would grade `fail`;
#   * a row in the global `categorical_mapping/u.org` cannot win, because
#     `_row_union_categorical` keeps the COUNTRY row on a key collision.
# So the country `u` table now maps every missing-marker spelling straight onto
# `Unknown`, Niger writes `Unknown` at build time (as Uganda does), and a
# pre-#842 parquet still holding `Manquant` is relabelled on read by the same
# table.  ONE spelling, both paths, no second source of truth.
#
# CONSUMER RULE: `u == 'Unknown'` is not a unit.  Exclude it before any
# per-unit comparison, aggregation or unit conversion — and report how many
# rows you excluded.  Silently keeping it makes a price per nothing; silently
# dropping it is the bug this sentinel exists to make visible.
U_NA = 'Unknown'


def fill_missing_u(df):
    """Return *df* with every missing ``u`` replaced by the :data:`U_NA`
    sentinel, whether ``u`` is a column or an index level.

    One helper for all four Niger tables that declare ``u`` in their index, so
    the sentinel cannot drift between them (it already had: `crop_production`
    left the unit NaN while `plot_inputs` filled it).  Rows are never added or
    removed — only the value of an already-present ``u`` changes.
    """
    if 'u' in getattr(df, 'columns', ()):
        df = df.copy()
        df['u'] = df['u'].astype('string').fillna(U_NA)
        return df
    names = list(df.index.names or [])
    if 'u' in names:
        flat = df.reset_index()
        flat['u'] = flat['u'].astype('string').fillna(U_NA)
        out = flat.set_index(names)
        out.attrs = dict(df.attrs)
        return out
    return df


# ECVMA 2011-12 MS13 and 2014-15 MS12 (GH #1997). EHCVM has separate
# wave hooks. The two programmes do not even share a purchase question.
_FOOD_SOURCES = {'03': 'purchased', '04': 'produced', '05': 'inkind'}


class EcvmaFoodError(Exception):
    """A grid cannot be decoded. Do not let a derived table skip its wave."""


def _ecvma_source(raw, wave, block):
    """Decode one Q/U/V triple. Each source has its OWN unit and valuation.

    Exact field-level exclusions only. See CONTENTS.org for the companion
    file checks and the distinction between 999 (ambiguous on its own),
    9999, 99999 (labelled non déclaré) and the three MONEY codes.
    """
    # The exact codes (2011-12: quantity 9,999, P2 99,999 and P2 999 with
    # unit 99; amounts P1 999,999 and P2 9,999,999; 2014-15 P1: quantity
    # 05A 9,999, amounts 03C and 04C 99,999,999) are decoded at the read
    # (GH #1983, Niger/_/missing_codes.yml), so a coded field arrives NA.
    quantity = raw['Q' + block]
    value = raw['V' + block]
    return quantity.astype(float), value.astype(float)


# GH #2025 and #2026. One first-passage answer per survey. Match the
# complete item, source, quantity, unit and amount tuple before decoding.
# (block, product, count, unit, reported CFA, inferred CFA, registry key)
_ECVMA_AMOUNTS = {
    '2011-12': ('03', 704, 2, 13, 999995, np.nan,
                'Niger::food_acquired::flour-payment-missing'),
    '2014-15': ('04', 731, 1, 2, 12000000, 600.,
                'Niger::food_acquired::beans-own-value'),
}


def _ecvma_amount_match(wave, visit, item, quantity, unit, value):
    _, product, count, code, reported, _, _ = _ECVMA_AMOUNTS[wave]
    target = (visit.eq(1) & item.eq(product) & quantity.eq(count)
              & unit.eq(code) & value.eq(reported)).fillna(False)
    if target.sum() > 1:
        raise EcvmaFoodError(f'Niger/{wave}: ambiguous first-passage value correction')
    return target


def derive_ecvma_food_amount(raw, wave, block, quantity, value):
    """Apply the two item-specific inferences. All other amounts pass through."""
    key = pd.Series(pd.NA, index=raw.index, dtype='string')
    source, _, _, _, _, replacement, name = _ECVMA_AMOUNTS[wave]
    if block == source:
        target = _ecvma_amount_match(wave, raw.visit, raw.Product, quantity, raw['U' + block], value)
        value = value.mask(target, replacement)
        key.loc[target] = name
    return value, key


def inputs_ecvma_food_amount(wave):
    """Read the original first-visit item at its full household key."""
    if wave == '2011-12':
        path = 'NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p1.dta'
        ids, fields = ['hid', 'grappe'], ['passage', 'ms13q01', 'ms13q03a', 'ms13q03b', 'ms13q03c']
    elif wave == '2014-15':
        path = 'NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_MS12P1.dta'
        ids = ['GRAPPE', 'MENAGE', 'EXTENSION']
        fields = ['PASSAGE', 'MS12Q01', 'MS12Q04A', 'MS12Q04B', 'MS12Q04C']
    else:
        raise ValueError(f'Niger/{wave}: no ECVMA food amount correction')
    src = Path(__file__).resolve().parents[1] / wave / 'Data' / path
    raw = tools.get_dataframe(src, convert_categoricals=False, missing_codes=False)
    hit = _ecvma_amount_match(wave, *(raw[k] for k in fields))
    rows = raw.loc[hit, ids + fields].copy()
    if rows.empty:
        raise EcvmaFoodError(f'Niger/{wave}: cannot find the original food amount')
    hh = rows.hid.map(i) if wave == '2011-12' else rows[ids].apply(i, axis=1)
    return rows.assign(t=wave, i=hh, visit=1).set_index(['t', 'i', 'visit'])


def _ecvma_food_warnings(out, wave):
    """Report unresolved discrepancies without rewriting either measure."""
    if wave == '2011-12':
        sacks = out['u'].isin(['Sac de 50 kg', 'Sac de 100 kg'])
        if sacks.any():
            warnings.warn(
                f'Niger/{wave} food_acquired: {sacks.sum()} reports in nominal '
                '50 or 100 kg sacks. Unit values often contradict the stated '
                'capacity. Inspect native counts before pooling kilograms '
                '(CONTENTS.org, GH #1997).', stacklevel=3)
        source, amount = 'purchased', 999995
    else:
        source, amount = 'produced', 12000000
    suspect = out['visit'].eq(1) & out['s'].eq(source) & out['Expenditure'].eq(amount)
    if suspect.any():
        warnings.warn(
            f'Niger/{wave} food_acquired: retained {suspect.sum()} passage 1 '
            f'{source} report(s) of XOF {amount}. The annual consumption '
            'file does not corroborate this amount (CONTENTS.org, GH #1997).',
            stacklevel=3)


def food_acquired(df):
    """ECVMA reports consumption by source for each seven-day passage.

    03 is the purchased share consumed, including purchases from stock.
    04 and 05 report own and in-kind quantities AND estimated values.
    Items 808-825 have amount fields only. Blank passage stubs have no
    answers and do not constitute an observed visit.
    """
    from lsms_library.build_transforms import _finalize_canonical_food_acquired

    wave, = df.index.get_level_values('t').unique()
    if wave not in ('2011-12', '2014-15') or not df['visit'].isin([1, 2]).all():
        raise EcvmaFoodError(f'Niger/{wave}: unexpected ECVMA wave or passage')
    # Select measured lines before decoding the grid. Do not silently
    # discard an amount if the consumption screen ever disagrees.
    measures = [field + block for block in _FOOD_SOURCES for field in ('Q', 'V')]
    raw = df.loc[df[measures].gt(0).any(axis=1)].reset_index()
    if not raw['Consumed'].eq(1).fillna(False).all():
        raise EcvmaFoodError(f'Niger/{wave}: positive food report without consumption Yes')
    dirs = [str(Path(__file__).resolve().parent)]
    products = tools.code_label_map('ecvma_food', dirs, value='Preferred Label')
    units = tools.code_label_map(f'ecvma_units_{wave[:4]}', dirs)
    raw['j'] = raw['Product'].map(products)
    raw['visit'] = raw['visit'].astype(int)
    keys = ['t', 'v', 'i', 'j', 'visit']
    if raw[keys].isna().any().any() or raw.duplicated(keys).any():
        raise EcvmaFoodError(f'Niger/{wave}: missing, unmapped or repeated ECVMA food key')

    parts = []
    for block, source in _FOOD_SOURCES.items():
        quantity, amount = _ecvma_source(raw, wave, block)
        code = raw['U' + block]
        unit = code.map(units)
        if (code.notna() & unit.isna()).any():
            raise EcvmaFoodError(f'Niger/{wave}: unmapped ECVMA unit in block {block}')
        amount, rule = derive_ecvma_food_amount(raw, wave, block, quantity, amount)
        parts.append(raw[keys].assign(s=source, u=unit, Quantity=quantity,
                                      Expenditure=amount, Derivation=rule))

    out = fill_missing_u(pd.concat(parts, ignore_index=True))
    _ecvma_food_warnings(out, wave)
    return _finalize_canonical_food_acquired(
        out, index_levels=['t', 'v', 'i', 'j', 'u', 's', 'visit'], dedupe=False)


def _crop_maps():
    crop_map = tools.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    unit_map = tools.get_categorical_mapping(
        tablename='u', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    return crop_map, unit_map


# ---------------------------------------------------------------------------
# production_obs: the native crop-observation coordinate (GH #1360)
# ---------------------------------------------------------------------------
#
# `(t, i, plot_id, crop, u)` is NOT a harvest line in two waves: one (plot,
# crop, unit) can carry several reported lines.  Measured on the held sources
# (development 3a33f2869): 2011-12 27 key groups / 57 rows (19 conflicting),
# 2021-22 846 groups / 1,856 rows (740 conflicting); 2014-15 and 2018-19 are
# unique.  The framework collapsed each group to one observed row (GH #323 /
# #871), destroying 916 rows, and because only a non-unique index is collapsed
# AND key-sorted, the default route (per-wave collapse) and the Make route
# (combined collapse) served the same rows in different orders (GH #1360).
# The missing level is the canonical `production_obs` axis
# (`lsms_library/data_info.yml`, GH #1198 -- Uganda, Malawi, Tanzania):
#   2011-12  `reported:<as02eq0>` -- the module's own line number ("numero
#            d'ordre"), unique within `hid` on every row of ecvmaas2e_p2.
#   2021-22  `row:<source_fingerprint>:<n>` -- s16c records no line number, so
#            the zero-based row of the held release, bound to its sidecar.
#            CONSTRUCTED, not a survey id.
#   2014-15, 2018-19  `unresolved_observation` -- unique without it (the
#            plot_inputs EHCVM precedent); the sentinel does not assert that a
#            row is one native observation.
CROP_OBS_NA = 'unresolved_observation'


def _crop_reported_observations(households, line, module=None):
    """Recorded harvest-line numbers as ``reported:<n>`` tokens (2011-12), or
    ``reported:<module>:<n>`` for a second module of the same wave, whose line 1
    is not the first module's (section 3E, GH #1462).

    Refuses a missing household or line number and a repeated
    (household, line) pair rather than inventing an ordinal.
    """
    numeric = pd.to_numeric(line, errors='coerce')
    if (pd.isna(households).any() or numeric.isna().any()
            or not ((numeric > 0) & (numeric % 1 == 0)).all()):
        raise ValueError('Niger crop observations require household and integer line number')
    keys = pd.DataFrame({'i': np.asarray(households), 'line': numeric.to_numpy()})
    if keys.duplicated().any():
        raise ValueError('Niger crop observations repeat a native household/line number')
    prefix = 'reported:' if module is None else f'reported:{module}:'
    return prefix + numeric.astype('Int64').astype('string')


def _crop_row_observations(n_rows, source_path, *, script_path):
    """Constructed ``row:<fingerprint>:<n>`` tokens for a source with no line id.

    ``n`` is the zero-based row position in the file as read, BEFORE any
    filter, so a token names one physical line of one held release.  The
    fingerprint is ``local_tools.source_fingerprint`` of the same literal path
    the script reads; a source without a DVC sidecar is refused.
    """
    from lsms_library.local_tools import source_fingerprint

    path = Path(source_path)
    if not path.is_absolute():
        path = Path(script_path).resolve().parent / path
    reference = source_fingerprint(path.resolve())
    if not reference.startswith('dvc:'):
        raise ValueError('Niger constructed crop observations require a declared sidecar')
    return 'row:' + reference + ':' + pd.Series(np.arange(n_rows)).astype('string')


# ---------------------------------------------------------------------------
# condition: the physical state of the reported harvest (GH #1436)
# ---------------------------------------------------------------------------
#
# Canonical index level (lsms_library/data_info.yml): a Tiya of millet on the
# ear and a Tiya of millet grain are two facts, not one.  EHCVM asks it ("Etat
# du produit": 2018-19 s16cq12c, 2021-22 s16cq16d); the ECVMA harvest modules do
# not, so 2011-12 and 2014-15 pass nothing and carry the sentinel.  The tables
# and the named decision behind them are in categorical_mapping.org.
CONDITION_NA = 'unknown_condition'


def _crop_conditions(codes, table):
    """Map raw state CODES (``convert_categoricals=False``) through a
    ``harmonize_crop_condition_*`` table.  A blank or off-scheme code becomes
    :data:`CONDITION_NA` -- a real value, never NA, because a null index key is
    deleted by the next ``groupby`` (GH #323 3b)."""
    return crop_condition_codes(pd.to_numeric(codes, errors='coerce'), _harmonized_codes(table)).fillna(CONDITION_NA)


def _crop_condition_labels(labels):
    """The state as the survey recorded it, for the ``condition_native`` column.

    *labels* is the state column read with ``convert_categoricals=True``, in
    whatever language the survey labelled it.  A blank stays NA, never a sentinel:
    a column has no NaN-key hazard, and NA says no state was recorded.  Only
    surrounding whitespace is touched.  Ruling @ligon 2026-11-04 (GH #1436).
    """
    return crop_condition_labels(labels)


def _crop_sold_conditions(codes, table):
    """The ``Condition_sold`` column (GH #1462): raw sold-state CODES through the
    same ``harmonize_crop_condition_*`` table as the harvest level, so the two
    speak one fold.  Unlike :func:`_crop_conditions`, a blank stays NA and never
    takes the sentinel: it is a column, with no NaN-key hazard, and NA says no sale
    or no state recorded (canonical ``data_info.yml``)."""
    return _map_codes(pd.to_numeric(codes, errors='coerce'), _harmonized_codes(table))


def _finish_crop_production(df, t):
    """Common tail: tag t, build the (t, i, plot_id, crop, u, condition,
    production_obs) index, coerce numeric columns, and guarantee the full schema
    column set (including the NA-bearing ``Unit_sold`` column, GH #824).  A wave
    that passes no ``condition`` gets :data:`CONDITION_NA`; one that passes no
    ``production_obs`` gets :data:`CROP_OBS_NA`; one that passes no
    ``condition_native``, ``Condition_sold``, ``condition_sold_native``,
    ``Quantity_kg``, ``Quantity_sold_kg`` or ``cycle_area_native`` carries NA
    there."""
    for col in ['Quantity', 'Quantity_sold', 'Value_sold']:
        df[col] = pd.to_numeric(df.get(col), errors='coerce').astype('Float64')
    # Quantity_kg (GH #1436): the survey's total for the line, where its harvest
    # module asks one.  2018-19 does not.  A 0 beside a positive quantity is no answer,
    # not a harvest of nothing (3E 74 rows, 2014-15 101), so it is NA and the row falls
    # down the ladder.  A 0 beside a 0 would stay; the file has none.
    if 'Quantity_kg' not in df.columns:
        df['Quantity_kg'] = pd.NA
    df['Quantity_kg'] = pd.to_numeric(df['Quantity_kg'], errors='coerce').astype('Float64')
    no_answer = (df['Quantity_kg'].eq(0).fillna(False).astype(bool)
                 & df['Quantity'].gt(0).fillna(False).astype(bool))
    df['Quantity_kg'] = df['Quantity_kg'].mask(no_answer)
    # Quantity_sold_kg (GH #1560 / #1571, ruling @ligon 2026-11-12, "Treat 2021 as
    # totals"): the survey's kilograms for the SALE, a TOTAL in the window of
    # Quantity_sold, read literally.  The wave script clears each column's own code.
    # The harvest rule applies on the sale side: a 0 beside a positive Quantity_sold is
    # no answer, not a sale of nothing.  A 0 beside no positive sold quantity stays.
    # It is never a factor: KgFactor_sold, kg per ONE sold unit, is not Niger's.
    if 'Quantity_sold_kg' not in df.columns:
        df['Quantity_sold_kg'] = pd.NA
    df['Quantity_sold_kg'] = pd.to_numeric(df['Quantity_sold_kg'],
                                           errors='coerce').astype('Float64')
    no_sold_answer = (df['Quantity_sold_kg'].eq(0).fillna(False).astype(bool)
                      & df['Quantity_sold'].gt(0).fillna(False).astype(bool))
    df['Quantity_sold_kg'] = df['Quantity_sold_kg'].mask(no_sold_answer)
    # harvest_start_month: only 2014-15 records it (AS02EQ06A, the month the
    # harvest STARTED); NaN elsewhere.  harvest_month is NaN in every wave: that
    # start month was served there until GH #1045 ruling R6 (@ligon 2026-12-11),
    # and no wave's harvest END month (2014-15 AS02EQ06B) is read.  Both are
    # Float64 here; the canonical text carrier applies at the API (GH #1535).
    # Section 3E's first planting is specific to that cycle. Its month and
    # year stay separate from the common planting and harvest months.
    for col in ('harvest_start_month', 'harvest_month'):
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
    if 'intercropped' not in df.columns:
        df['intercropped'] = pd.NA
    df['intercropped'] = df['intercropped'].astype('boolean')
    # Only section 3E in 2011-12 supplies an area (#1529). The reader handles
    # as03eq08 code 999 (#2161). This common tail only supplies the dtype.
    if 'cycle_area_native' not in df.columns:
        df['cycle_area_native'] = pd.NA
    df['cycle_area_native'] = pd.to_numeric(df['cycle_area_native'],
                                            errors='coerce').astype('Float64')
    # Section 3E.4–7 (#1529). Keep zero, long intervals and the 3E.7
    # blank for crops with only one production cycle.
    cycle_fields = ('first_planting_month_native', 'first_planting_year_native',
                    'weeks_to_harvest_native', 'cycle_count_native',
                    'weeks_to_replant_native')
    for col in cycle_fields:
        if col not in df:
            df[col] = pd.NA
        df[col] = df[col].astype('Int64')
    df['t'] = t
    df['crop'] = df['crop'].astype('string')
    df['u'] = df['u'].astype('string')
    # Unit_sold (GH #824): the unit the SALE was reported in, a per-row
    # COLUMN beside the harvest unit `u` (which is the index level).  Every
    # wave script passes it through the same `u` table as the harvest unit;
    # unlike `u` it is NA-bearing, never sentinel-filled (canonical
    # data_info.yml: a column has no NaN-key hazard, and NA says "no sale, or
    # a sale whose unit the survey did not record", which no unit label can
    # say) -- so the table's `Unknown` is folded back to NA here.
    if 'Unit_sold' not in df.columns:
        df['Unit_sold'] = pd.NA
    df['Unit_sold'] = df['Unit_sold'].astype('string')
    df['Unit_sold'] = df['Unit_sold'].where(df['Unit_sold'] != U_NA, pd.NA)
    # Drop placeholder rows with no crop recorded (a parcel listed but no
    # crop grown / reported on the line).  These carry no harvest data
    # (crop, Quantity, unit all NA) and are not item-level harvest records.
    df = df[df['crop'].notna()]
    # A KEPT plot-crop line whose harvest unit was never recorded gets the
    # `Unknown` sentinel rather than a NaN index key (GH #842 -- see U_NA).
    # 2018-19 is the wave that has them: 441 rows of 13,717, of which 64
    # report a Quantity with no unit and 377 are plot-crop lines carrying only
    # `intercropped` (planted and reported, no harvest measured).  The fill
    # runs AFTER the no-crop drop, so it never resurrects a dropped row; every
    # row it touches was already being served, with a NaN key that the next
    # groupby would have deleted.
    df = fill_missing_u(df)
    if 'condition' not in df.columns:
        df['condition'] = CONDITION_NA
    df['condition'] = df['condition'].astype('string').fillna(CONDITION_NA)
    if 'condition_native' not in df.columns:
        df['condition_native'] = pd.NA
    df['condition_native'] = df['condition_native'].astype('string')
    if 'Condition_sold' not in df.columns:
        df['Condition_sold'] = pd.NA
    df['Condition_sold'] = df['Condition_sold'].astype('string')
    if 'condition_sold_native' not in df.columns:
        df['condition_sold_native'] = pd.NA
    df['condition_sold_native'] = df['condition_sold_native'].astype('string')
    if 'production_obs' not in df.columns:
        df['production_obs'] = CROP_OBS_NA
    df['production_obs'] = df['production_obs'].astype('string')
    keep = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs',
            'Quantity', 'Quantity_kg', 'Quantity_sold', 'Quantity_sold_kg', 'Value_sold',
            'Unit_sold', 'Condition_sold',
            'harvest_start_month', 'harvest_month', 'intercropped', 'condition_native',
            'condition_sold_native', 'cycle_area_native', *cycle_fields]
    df = df[[c for c in keep if c in df.columns]]
    df = df.set_index(['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs'])
    return df


# ---------------------------------------------------------------------------
# A household-crop sale: its one harvest line, or Farm-level (GH #1457)
# ---------------------------------------------------------------------------
#
# 2014-15 AS2E2 and 2021-22 s16d record a sale per household and crop, with no plot.
# The wave scripts attach one to the crop's single harvest LINE (GH #1360).  Any other
# sale goes on ONE row with plot_id = FARM_LEVEL, no harvest Quantity and the sentinels
# of a row with no harvest on the index (ruling on GH #843, option (d); in bulk here,
# 2026-11-04).  No sale is split, summed or dropped.

HH_CROP_SALE = 'Niger::crop_production::hh-crop-sale-single-row'


def is_crop_sale(frame):
    """A sale is a record with a positive sold quantity or a positive value."""
    return (pd.to_numeric(frame['Quantity_sold'], errors='coerce').astype('float64').gt(0)
            | pd.to_numeric(frame['Value_sold'], errors='coerce').astype('float64').gt(0))


def _ecvma2_harvest_start_month(values):
    """AS02EQ06A, the month the harvest began, is a civil month code; 0 means no
    harvest or not yet begun.  Served as ``harvest_start_month`` (GH #1045, R6)."""
    month = pd.to_numeric(values, errors='coerce')
    return month.where(month.isin(range(1, 13)))


def served_harvest_lines(df):
    """True on a harvest line a crop-level sale can sit on: one that will be SERVED.

    A line with no quantity, month (harvest start or end), stand or native state is
    all-NA on its columns, so
    ``_finalize_result``'s ``dropna(how='all')`` removes it at the API unless a sale
    keeps it.  So it does not count as a line of its crop, and does not take the sale,
    where the crop has a line that does serve.  A crop with no such line keeps all of
    its lines: one alone takes its sale, as a lone line always has, and two or more
    mean a Farm-level row.  (GH #1457: 19 sales in 2014-15; none in 2021-22, whose
    lines carry ``intercropped``.)
    """
    columns = [c for c in ('Quantity', 'harvest_start_month', 'harvest_month', 'intercropped',
                           'condition_native')
               if c in df.columns]
    content = df[columns].notna().any(axis=1)
    keys = ['i', 'crop']
    any_content = content.groupby([df[k] for k in keys], dropna=False).transform('any')
    return (content | ~any_content).to_numpy(dtype=bool)


def derive_hh_crop_sale_attachment(harvest, records):
    """``harvest`` with ONE new row for each sale the line rule did not attach.

    ``harvest`` is the wave's rows after the script's merge: a sale is on a crop's one
    line, or nowhere.  ``records`` holds the crop-level records before that merge's
    filters, one row per (i, crop, sold unit[, sold state]).  A pair that sold in two
    units or states would need two rows on one key, which the script's uniqueness
    assert refuses: measured, none does.  A sale's own unit and state ride on the row;
    ``u``, ``condition`` and ``production_obs`` describe a harvest, which it does not
    have.  A record that is not a sale serves nothing here.
    """
    keys = ['i', 'crop']
    on_a_row = (harvest.loc[harvest['Quantity_sold'].notna() | harvest['Value_sold'].notna(), keys]
                .drop_duplicates())
    sales = records[is_crop_sale(records)]
    placed = sales.merge(on_a_row, on=keys, how='left', indicator=True)['_merge'].eq('both')
    farm = sales[~placed.to_numpy()].copy()
    farm['plot_id'] = FARM_LEVEL
    if 'production_obs' in harvest.columns:
        farm['production_obs'] = CROP_OBS_NA
    return pd.concat([harvest, farm], ignore_index=True)


def stamp_hh_crop_sale(df):
    """The ``Derivation`` column of a finished 2014-15 / 2021-22 frame, a ``string``
    Series on its index: :data:`HH_CROP_SALE` on a harvest line holding a sale, beside
    any key already on that row (``MULTI_SEP``, sorted), and every other row's own.  A
    Farm-level row's index discloses it, and a 0 is not a sale."""
    plotted = df.index.get_level_values('plot_id') != FARM_LEVEL
    sold = is_crop_sale(df).astype('boolean').fillna(False).to_numpy(dtype=bool)
    out = (df['Derivation'].astype('string').copy() if 'Derivation' in df.columns
           else pd.Series(pd.NA, index=df.index, dtype='string'))
    hit = plotted & sold
    out[hit] = pd.array([union_keys((key, HH_CROP_SALE)) for key in out[hit]], dtype='string')
    return out


def inputs_hh_crop_sale_single_row(wave):
    """The raw sale answers behind one wave's keyed rows, at (t, i, crop), under their
    own names.  Registry ``inputs``; re-reads the source.  One row per keyed served row:
    an s16d line repeated once per harvest line is one record (see the 2021-22 script),
    and it needs one line to carry the key."""
    from lsms_library import missing_codes
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if wave not in _HH_SALE_SOURCE:
        raise ValueError(f'hh-crop-sale-single-row is {sorted(_HH_SALE_SOURCE)}, not {wave!r}')
    spec = _HH_SALE_SOURCE[wave]
    root = Path(countries_root()) / 'Niger' / wave / 'Data'
    crop_map = tools.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        dirs=[f"{Path(countries_root()) / 'Niger' / wave / '_'}/",
              f"{Path(countries_root()) / 'Niger' / '_'}/"],
        **{'Preferred Label': 'Preferred Label'})

    def read(name, crop, hh):
        lab = get_dataframe(str(root / name), convert_categoricals=True)
        code = get_dataframe(str(root / name), convert_categoricals=False)
        out = code.copy()
        out['t'] = wave
        out['i'] = lab.apply(lambda r: i(pd.Series([r[v] for v in hh], index=hh)), axis=1).values
        out['crop'] = _crop_labels(code[crop], lab[crop], crop_map).values
        return out

    lines = read(spec['harvest'], spec['harvest_crop'], spec['hh']).dropna(subset=['i', 'crop'])
    # derivation_inputs runs inside missing_codes.native(); decode a copy for
    # row selection so the same missing_codes.yml rules apply as at build time.
    lines_dec, _, _ = missing_codes.decode(lines, 'Niger', f'{wave}/Data/{spec["harvest"]}')
    # The same count as the wave script's: the served lines.
    lines = lines.assign(
        Quantity=pd.to_numeric(lines_dec[spec['harvest_qty']], errors='coerce').astype('Float64'),
        harvest_start_month=(_ecvma2_harvest_start_month(lines_dec[spec['harvest_start_month']])
                             if spec.get('harvest_start_month') else pd.NA),
        intercropped=(pd.to_numeric(lines_dec[spec['harvest_stand']], errors='coerce').where(
            lambda v: v.isin([1, 2])) if spec.get('harvest_stand') else pd.NA))
    lines = lines[served_harvest_lines(lines)]
    per_pair = lines.groupby(['i', 'crop']).size().rename('_lines').reset_index()
    sale = read(spec['sale'], spec['sale_crop'], spec['hh'])
    if spec.get('drop_repeats'):
        sale = sale[~get_dataframe(str(root / spec['sale']),
                                   convert_categoricals=False).duplicated(keep='first').to_numpy()]
    sale = sale.dropna(subset=['i', 'crop'])
    sale_dec, _, _ = missing_codes.decode(sale, 'Niger', f'{wave}/Data/{spec["sale"]}')
    qty = pd.to_numeric(sale_dec[spec['qty']], errors='coerce').astype('Float64')
    value = pd.to_numeric(sale_dec[spec['value']], errors='coerce').astype('Float64')
    sold = (qty.astype('float64').gt(0) | value.astype('float64').gt(0)).to_numpy(dtype=bool)
    kept = sale[sold].merge(per_pair, on=['i', 'crop'], validate='many_to_one')
    kept = kept[kept['_lines'] == 1]
    return kept[['t', 'i', 'crop'] + spec['raw']].set_index(['t', 'i', 'crop'])


#: Each wave's two crop files, as the wave scripts name them.
_HH_SALE_SOURCE = {
    '2014-15': dict(harvest='NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E1P2.dta',
                    sale='NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E2P2.dta',
                    harvest_crop='CULTURE', sale_crop='AS02EQ110B',
                    harvest_qty='AS02EQ07A', harvest_start_month='AS02EQ06A',
                    hh=['GRAPPE', 'MENAGE', 'EXTENSION'],
                    qty='AS02EQ12A', value='AS02EQ13',
                    raw=['AS02EQ110B', 'AS02EQ12A', 'AS02EQ12B', 'AS02EQ12C', 'AS02EQ13']),
    '2021-22': dict(harvest='s16c_me_ner2021.dta', sale='s16d_me_ner2021.dta',
                    harvest_crop='s16cq04', sale_crop='s16dq01', hh=['grappe', 'menage'],
                    harvest_qty='s16cq16a', harvest_stand='s16cq07',
                    qty='s16dq05a', value='s16dq06', drop_repeats=True,
                    raw=['s16dq01', 's16dq05a', 's16dq05b', 's16dq05c', 's16dq05d', 's16dq06']),
}


# ---------------------------------------------------------------------------
# The dry season: 2011-12 section 3E, ecvmaas3e_p1 (GH #1462)
# ---------------------------------------------------------------------------
#
# Section 3E asks the contre-saison harvest by crop, "all fields combined", so a
# line has no field or parcel: `plot_id` is the structural sentinel.  The quantity
# is per cycle beside a cycle count, and both of these columns are registered in
# _/derivations.yml.  2014-15 has no such module: see CONTENTS.org.
FARM_LEVEL = 'Farm-level'
DRY_SEASON_TOTAL = 'Niger::crop_production::dry-season-cycle-total'
DRY_SEASON_SALE = 'Niger::crop_production::dry-season-sale-window'
_DRY_SEASON_SOURCE = 'NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta'


def derive_dry_season_cycle_total(per_cycle, cycles):
    """A dry-season crop's harvest over its cycles: per-cycle harvest x cycles.

    Registered as ``Niger::crop_production::dry-season-cycle-total``, the Mali
    tree precedent.  ``per_cycle`` is 3E.9a ``as03eq09a``, or its kilograms 3E.9c
    ``as03eq09c`` for ``Quantity_kg`` (GH #1436), cleared of its code by the caller;
    ``cycles`` is 3E.6 ``as03eq06``.  A zero answer is zero; a missing answer or
    count is NA, and so is a positive answer beside a count of zero.  On the 526
    one-cycle lines this is the identity.  Returns float64.
    """
    x = pd.to_numeric(per_cycle, errors='coerce').astype('float64')
    n = pd.to_numeric(cycles, errors='coerce').astype('float64')
    total = x * n
    total = total.mask(x.eq(0), 0.0)
    return total.mask(x.gt(0) & n.eq(0))


def derive_dry_season_sale_window(quantity_sold, value_sold, kilograms_sold=None):
    """A dry-season sale -> ``Quantity_sold`` / ``Value_sold``: THE IDENTITY.

    Registered as ``Niger::crop_production::dry-season-sale-window``, the Mali
    ``tree-sale-window`` precedent.  What the entry records is the WINDOW: 3E.11a
    ``as03eq11a`` is asked per cycle and 3E.12 ``as03eq12`` states none, so the
    pair is served as recorded beside a ``Quantity`` over all cycles, and on a
    multi-cycle line ``Quantity_sold / Quantity`` is not a sold share.  Both inputs
    are cleared of their codes by the caller.

    ``kilograms_sold`` is 3E.11c ``as03eq11c`` (GH #1560), the sale in kilograms,
    asked beside 3E.11a and so in its window: served as recorded, a TOTAL for that
    window, and like ``Quantity_sold`` NOT multiplied by the cycle count, which the
    harvest's ``Quantity_kg`` is.  Returned as ``Quantity_sold_kg`` when given.
    """
    out = pd.DataFrame({
        'Quantity_sold': pd.to_numeric(quantity_sold, errors='coerce').astype('float64'),
        'Value_sold': pd.to_numeric(value_sold, errors='coerce').astype('float64'),
    })
    if kilograms_sold is not None:
        out['Quantity_sold_kg'] = pd.to_numeric(kilograms_sold, errors='coerce').astype('float64')
    return out


def stamp_dry_season_derivations(df):
    """The ``Derivation`` column of the finished 2011-12 frame, as a ``string``
    Series on its index: every ``Farm-level`` row carries :data:`DRY_SEASON_TOTAL`,
    and one with a positive sale also :data:`DRY_SEASON_SALE`, joined with
    ``MULTI_SEP`` in sorted order.  A zero sale is zero in any window.  Rainy rows
    are NA."""
    dry = (df.index.get_level_values('plot_id') == FARM_LEVEL)
    sold = ((df['Quantity_sold'] > 0) | (df['Value_sold'] > 0)).astype(
        'boolean').fillna(False).to_numpy(dtype=bool)
    out = pd.Series(pd.NA, index=df.index, dtype='string')
    out[dry] = DRY_SEASON_TOTAL
    out[dry & sold] = MULTI_SEP.join(sorted((DRY_SEASON_TOTAL, DRY_SEASON_SALE)))
    return out


def _dry_season_inputs(wave, columns):
    """Section 3E's raw answers, as recorded, under their own names, keyed by the
    served ``(t, i, plot_id, production_obs)``.  The one byte-identical row is
    dropped as the build drops it, or the key would repeat."""
    from lsms_library.paths import countries_root
    src = tools.get_dataframe(
        str(countries_root() / 'Niger' / wave / 'Data' / _DRY_SEASON_SOURCE),
        convert_categoricals=False)
    src = src[~src.duplicated(keep='first')]
    households = src['hid'].map(i)
    out = src[columns].copy()
    out['t'] = wave
    out['i'] = households.values
    out['plot_id'] = FARM_LEVEL
    out['production_obs'] = _crop_reported_observations(
        households, src['as03eq01'], module='3E').values
    return out.set_index(['t', 'i', 'plot_id', 'production_obs'])


def inputs_dry_season_cycle_total(wave):
    """The registry ``inputs`` callable of dry-season-cycle-total."""
    return _dry_season_inputs(wave, ['hid', 'as03eq01', 'as03eq03', 'as03eq06',
                                     'as03eq09a', 'as03eq09b', 'as03eq09c'])


def inputs_dry_season_sale_window(wave):
    """The registry ``inputs`` callable of dry-season-sale-window; the cycle count
    is there so a user can rescale the sale."""
    return _dry_season_inputs(wave, ['hid', 'as03eq01', 'as03eq03', 'as03eq06',
                                     'as03eq10', 'as03eq11a', 'as03eq11b', 'as03eq11c',
                                     'as03eq12'])


# Sold kilograms on a 3E record that states no sale (GH #1560 / #1571, ruling @ligon
# 2026-11-12, "Sold-kg details" (a)).  Seven records give as03eq11c but no positive
# as03eq11a or as03eq12; their own sold flag says Non on six, and six equal the line's
# harvest kilograms.  The kilograms are masked; the row, a harvest, is served.
DRY_SEASON_SOLD_KG_NO_SALE = 'Niger::crop_production::dry-season-sold-kg-no-sale'


def derive_dry_season_sold_kg_no_sale(kilograms_sold, quantity_sold, value_sold):
    """3E.11c ``as03eq11c`` -> ``Quantity_sold_kg``, NA on a record that states no sale.

    Registered as ``Niger::crop_production::dry-season-sold-kg-no-sale``.  A sale is a
    positive sold quantity (3E.11a) or a positive value (3E.12), the test every Niger
    wave uses (:func:`is_crop_sale`); all three inputs are cleared of their codes by the
    caller.  Where there is none, the sold kilograms are NA, whatever the sold flag
    (3E.10) says.  Elsewhere the identity.  Returns float64.
    """
    kg = pd.to_numeric(kilograms_sold, errors='coerce').astype('float64')
    q = pd.to_numeric(quantity_sold, errors='coerce').astype('float64')
    v = pd.to_numeric(value_sold, errors='coerce').astype('float64')
    return kg.where(q.gt(0) | v.gt(0))


def stamp_dry_season_sold_kg_no_sale(df, masked):
    """The ``Derivation`` column of the finished 2011-12 frame with
    :data:`DRY_SEASON_SOLD_KG_NO_SALE` joined (``MULTI_SEP``, sorted) onto the Farm-level
    rows whose ``(i, production_obs)`` is in *masked*: the records whose sold kilograms
    the rule removed.  The row keeps its other keys."""
    out = df['Derivation'].astype('string').copy()
    idx = df.index
    hit = ((idx.get_level_values('plot_id') == FARM_LEVEL)
           & pd.MultiIndex.from_arrays([idx.get_level_values('i'),
                                        idx.get_level_values('production_obs')]).isin(
               list(masked)))
    out[hit] = pd.array([union_keys((key, DRY_SEASON_SOLD_KG_NO_SALE)) for key in out[hit]],
                        dtype='string')
    return out


def inputs_dry_season_sold_kg_no_sale(wave):
    """The registry ``inputs`` callable of dry-season-sold-kg-no-sale: the 3E records
    whose sold kilograms are masked, as recorded, with their sold flag, sale and harvest
    kilograms, keyed by the served ``(t, i, plot_id, production_obs)``."""
    from lsms_library import missing_codes
    cols = ['hid', 'as03eq01', 'as03eq03', 'as03eq06', 'as03eq09a',
            'as03eq09b', 'as03eq09c', 'as03eq10', 'as03eq11a',
            'as03eq11b', 'as03eq11c', 'as03eq12']
    # Include as03eq08 (decided under GH #2161) so missing_codes.decode sees
    # every decision column of ecvmaas3e_p1.dta; return the original 12 columns.
    raw = _dry_season_inputs(wave, cols + ['as03eq08'])
    dec, _, _ = missing_codes.decode(raw, 'Niger', f'{wave}/Data/{_DRY_SEASON_SOURCE}')
    kg = pd.to_numeric(dec['as03eq11c'], errors='coerce').astype('Float64')
    kept = derive_dry_season_sold_kg_no_sale(kg, dec['as03eq11a'], dec['as03eq12'])
    return raw.loc[(kg.notna() & kept.isna()).to_numpy(), cols]


# ---------------------------------------------------------------------------
# Quantity_kg as an estimate: 2021-22 s16cq16c (GH #1436)
# ---------------------------------------------------------------------------
#
# The instrument prints "Estimation Quantite totale UML en kg", and the file is
# exactly 2.5 per Tiya on 2,881 of 4,402 rows.  So this is the survey's conversion,
# served under a column that reads like a measured mass, and the key says so on the
# row.  The ECVMA modules ask "quantite en kgs recoltee", carry no such word, and
# carry no such key.  CONTENTS.org, "the survey's harvest kilograms".
SURVEY_KG_ESTIMATE = 'Niger::crop_production::survey-kg-estimate'


def derive_survey_kg_estimate(kilograms):
    """2021-22 s16cq16c -> ``Quantity_kg``: THE IDENTITY.

    Registered as ``Niger::crop_production::survey-kg-estimate``.  Nothing is computed;
    the registry says what the number is.  Returns float64.
    """
    return pd.to_numeric(kilograms, errors='coerce').astype('float64')


def stamp_survey_kg_estimate(df):
    """The ``Derivation`` column of the finished 2021-22 frame, as a ``string`` Series
    on its index.  The key is APPENDED wherever ``Quantity_kg`` holds a value, joined
    with ``MULTI_SEP`` in sorted order to whatever the row already carries, as Mali's
    ``_with_key`` does, so that a second key on this wave's rows loses neither."""
    out = (df['Derivation'].astype('string').copy() if 'Derivation' in df.columns
           else pd.Series(pd.NA, index=df.index, dtype='string'))
    mask = df['Quantity_kg'].notna().to_numpy(dtype=bool)
    out[mask] = pd.array([union_keys((value, SURVEY_KG_ESTIMATE)) for value in out[mask]],
                         dtype='string')
    return out


# The SALE's kilograms in 2021-22, s16dq05c, carry the sibling key (GH #1560, ruling
# @ligon 2026-11-12, "Sold-kg details" (c)): the same "Estimation Quantite totale UML en
# kg", on the crop-level sale record rather than the harvest line, so its inputs are
# s16d's and not s16c's.
SOLD_KG_ESTIMATE = 'Niger::crop_production::sold-kg-estimate'


def derive_sold_kg_estimate(kilograms):
    """2021-22 s16dq05c -> ``Quantity_sold_kg``: THE IDENTITY, read as a total.

    Registered as ``Niger::crop_production::sold-kg-estimate``.  Nothing is computed; the
    registry says what the number is: the instrument's estimate of the sale in kilograms,
    served as a total by ruling (2026-11-12, "Treat 2021 as totals").  Returns float64.
    """
    return pd.to_numeric(kilograms, errors='coerce').astype('float64')


def stamp_sold_kg_estimate(df):
    """The ``Derivation`` column of the finished 2021-22 frame with
    :data:`SOLD_KG_ESTIMATE` APPENDED (``MULTI_SEP``, sorted) wherever ``Quantity_sold_kg``
    holds a value, a Farm-level sale row included."""
    out = (df['Derivation'].astype('string').copy() if 'Derivation' in df.columns
           else pd.Series(pd.NA, index=df.index, dtype='string'))
    mask = df['Quantity_sold_kg'].notna().to_numpy(dtype=bool)
    out[mask] = pd.array([union_keys((value, SOLD_KG_ESTIMATE)) for value in out[mask]],
                         dtype='string')
    return out


def inputs_sold_kg_estimate(wave):
    """The registry ``inputs`` callable of sold-kg-estimate: the s16d sale records whose
    s16dq05c holds a value, as recorded, once each (the exact repeats dropped as the build
    drops them), keyed by the served ``(t, i, crop)``."""
    from lsms_library.paths import countries_root
    if wave != '2021-22':
        raise ValueError(f"sold-kg-estimate is ['2021-22'], not {wave!r}")
    root = Path(countries_root()) / 'Niger' / wave
    crop_map = tools.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        dirs=[f"{root / '_'}/", f"{Path(countries_root()) / 'Niger' / '_'}/"],
        **{'Preferred Label': 'Preferred Label'})
    path = str(root / 'Data' / 's16d_me_ner2021.dta')
    lab = tools.get_dataframe(path, convert_categoricals=True)
    code = tools.get_dataframe(path, convert_categoricals=False)
    keep = ~code.duplicated(keep='first').to_numpy()
    lab, code = lab[keep], code[keep]
    out = code[['s16dq01', 's16dq04', 's16dq05a', 's16dq05b', 's16dq05c', 's16dq05d',
                's16dq06']].copy()
    out['t'] = wave
    out['i'] = lab.apply(lambda r: i(pd.Series([r['grappe'], r['menage']],
                                               index=['grappe', 'menage'])), axis=1).values
    out['crop'] = _crop_labels(code['s16dq01'], lab['s16dq01'], crop_map).values
    has_kg = pd.to_numeric(out['s16dq05c'], errors='coerce').notna().to_numpy()
    return out[has_kg & out['crop'].notna().to_numpy()].set_index(['t', 'i', 'crop'])


def inputs_survey_kg_estimate(wave):
    """The registry ``inputs`` callable of survey-kg-estimate: the quantity, unit, kg
    and state as recorded, keyed by the served ``(t, i, plot_id, production_obs)``."""
    from lsms_library import missing_codes
    from lsms_library.paths import countries_root
    path = countries_root() / 'Niger' / wave / 'Data' / 's16c_me_ner2021.dta'
    src = tools.get_dataframe(str(path), convert_categoricals=False)
    # GH #2336: select rows on decoded values while returning them as recorded.
    where = missing_codes.locate(str(path))
    decoded = src if where is None else missing_codes.decode(src, *where)[0]
    observations = _crop_row_observations(len(src), path, script_path=__file__)
    keep = pd.to_numeric(decoded['s16cq16c'], errors='coerce').notna().to_numpy()
    out = src[['s16cq04', 's16cq16a', 's16cq16b', 's16cq16c', 's16cq16d']].copy()
    out['t'] = wave
    out['i'] = src.apply(lambda r: i(pd.Series([r['grappe'], r['menage']],
                                               index=['grappe', 'menage'])), axis=1).values
    out['plot_id'] = (src['s16cq02'].apply(tools.format_id).astype(str) + '_'
                      + src['s16cq03'].apply(tools.format_id).astype(str)).values
    out['production_obs'] = observations.values
    return out[keep].set_index(['t', 'i', 'plot_id', 'production_obs'])


# ---------------------------------------------------------------------------
# plot_inputs (GAP 2 — item-level agricultural inputs)
# ---------------------------------------------------------------------------
#
# One row per REPORTED agricultural input applied by a household in a wave:
# its harmonized input identity (Seed / Urea / DAP / NPK (EHCVM) / NPK 15-15-15
# (ECVMA, GH #1445) / Phosphate / Mixed fertilizer / Organic manure / Organic
# compost / Pesticide / Herbicide / Fungicide / Other phytosanitary), reported
# quantity used + native unit, the
# purchased flag + reported purchased quantity, and — for seed rows — the
# seed's crop (on the shared harmonize_food labels).  No aggregation: every
# reported input line is kept.  seed_kg, nitrogen_kg, inorganic_fertilizer
# any-use flags and fertilizer totals are TRANSFORMATIONS over these rows,
# never columns here (GAP-2 / item-level discipline).
#
# GRAIN = (t, i, input, crop, u).  NOTE: Niger's input modules are at the
# HOUSEHOLD x input grain (ECVMA additionally x crop), NOT plot x input —
# no Niger wave records inputs at the parcel level (the WB .do code that
# emits plot-level seed_kg / nitrogen_kg fabricates a plot allocation via
# indicator = plot_area / total_land_area, which the reported-only rule
# forbids).  So `plot` is NOT in the index; the feature name `plot_inputs`
# follows the GAP-2 ranking name, but the data is the reported HH-level
# input roster.  `crop` is in the index because the ECVMA input roster is
# per-(crop) for every input type, and several seed slots / crops can share
# the same (input, u); it is NaN for non-seed EHCVM rows (those modules
# carry no crop), accepted as a partly-null index level.
#
# Input instrument by wave (all four waves have one; all are item-level
# household input rosters, loaded convert_categoricals=True so the input /
# crop / unit labels arrive as the strings the harmonize_* tables key on):
#   2011-12  ecvmaas2c_p1  : (hid, crop, input-type) — as02cq02 input,
#                            as02cq04 crop, as02cq05a/b qty+unit,
#                            as02cq03 used(1/2) gate, as02cq07 purchased(1/2),
#                            as02cq08a purchased qty (in the unit of use),
#                            as02cq08b amount paid, FCFA.  ecvmaas3c_p1 is the
#                            same for the 2010/11 dry season (as03cq*).
#   2014-15  ECVMA2_AS02CP1: UPPERCASE columns (AS02CQ*), i from (GRAPPE,
#                            MENAGE, EXTENSION).  Not the same question 8:
#                            AS02CQ08B is the purchase UNIT, AS02CQ08C the FCFA.
#   2018-19  s16b_me_ner2018: (grappe, menage, input-type) — s16bq01 input
#                            (crop embedded in seed label -> harmonize_seed_crop),
#                            s16bq03a/b qty+unit, s16bq05 purchased(Oui/Non),
#                            s16bq07a purchased qty.  NO crop column.
#   2021-22  s16b_me_ner2021: same as 2018-19.


def _input_maps():
    """Load the harmonize_input (input-type) and u (unit) string->label
    maps, plus the harmonize_seed_crop map (EHCVM seed-label -> crop).
    Keyed on Original Label, like crop_production's _crop_maps."""
    input_map = tools.get_categorical_mapping(
        tablename='harmonize_input', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    unit_map = tools.get_categorical_mapping(
        tablename='u', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    seed_crop_map = tools.get_categorical_mapping(
        tablename='harmonize_seed_crop', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
    return input_map, unit_map, seed_crop_map


def _input_labels(source_labels, input_map):
    """Map an input-type column (string labels from convert_categoricals=True)
    through harmonize_input.  Unmapped labels pass through unchanged (kept
    visible, flagged by the sanity checker)."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: input_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


def _seed_crop_labels(source_labels, seed_crop_map):
    """For EHCVM waves: resolve the crop embedded in a seed-type label
    ('Semences de petit mil' -> 'Mil') via harmonize_seed_crop.  Returns NA
    for any label not in the seed-crop table (i.e. non-seed input rows)."""
    lab = source_labels.astype('string')
    return lab.map(lambda x: seed_crop_map.get(x, pd.NA) if pd.notna(x) else pd.NA).astype('string')


# Sentinel for the `crop` index level on input rows that are NOT
# crop-specific (every fertilizer / pesticide row, and any seed row whose
# crop could not be resolved).  WHY A SENTINEL, NOT NaN: the framework's
# canonical-index de-duplication (_finalize_result, country.py ~L3457) does
# groupby(level=...).first(), and pandas groupby drops rows whose grouping
# KEY is NaN — so a partly-null `crop` index level silently discards every
# non-seed input row.  A non-null token keeps all reported rows and makes
# "no crop dimension" explicit; '(not crop-specific)' is deliberately not a
# food/crop label so it never collides with the harmonize_food `crop`
# values that the seed rows carry.
CROP_NA = '(not crop-specific)'


def _ecvma_input_observations(households, slots, source_path, *, script_path):
    """Recorded roster slots, scoped to a declared source release (GH #1123).

    Together with the unchanged household key, each token identifies exactly
    one applied source line. Equal payloads in different slots are NOT repeats.
    Reuse Malawi's sidecar-only release reference (#1323), but use ECVMA's
    recorded slot rather than a constructed physical row number.
    """
    from pathlib import Path
    from lsms_library.paths import countries_root
    from lsms_library.local_tools import cached_file_hash

    path = Path(source_path)
    if not path.is_absolute():
        path = Path(script_path).resolve().parent / path
    path = path.resolve()
    relative = path.relative_to(countries_root().resolve()).as_posix()
    sidecar_hash = cached_file_hash(path.with_name(path.name + '.dvc'))
    if sidecar_hash is None:
        raise ValueError('Niger input observations require a declared sidecar')
    numeric = pd.to_numeric(slots, errors='coerce')
    if (households.isna().any() or numeric.isna().any()
            or not ((numeric > 0) & (numeric % 1 == 0)).all()):
        raise ValueError('Niger input observations require household and integer slot')
    keys = pd.DataFrame({'i': households.to_numpy(), 'slot': numeric.to_numpy()})
    if keys.duplicated().any():
        raise ValueError('Niger input observations repeat a native household/slot')
    reference = f'{relative}@dvc:{path.name}:{sidecar_hash}'
    return ('slot:' + reference + ':' + str(slots.name) + '='
            + numeric.astype('Int64').astype('string'))


# Answers of the 2011-12 input lines that are served as missing (GH #2395 and #2475, maintainer
# 2026-12-24).  The dry season, December 2010 to May 2011 (3C), is the EARLIER one; the rains of 2011
# (2C) follow it, although they come first on the form.
PURCHASE_IN_BOTH_SEASONS = 'Niger::plot_inputs::purchase-in-both-seasons'
USE_IN_BOTH_SEASONS = 'Niger::plot_inputs::use-in-both-seasons'
UNIT_CODE_AS_QUANTITY_BOUGHT = 'Niger::plot_inputs::unit-code-as-quantity-bought'
QUANTITY_USED_99 = 'Niger::plot_inputs::quantity-used-99-unknown'
#: Key -> the columns that are missing on its lines.
_ECVMA_2011_WITHHELD = {
    PURCHASE_IN_BOTH_SEASONS: ['Quantity_purchased', 'Value_purchased'],
    USE_IN_BOTH_SEASONS: ['Quantity'],
    UNIT_CODE_AS_QUANTITY_BOUGHT: ['Quantity_purchased'],
    QUANTITY_USED_99: ['Quantity'],
}
#: Section -> key -> its lines in the released files.  Other files need a new look, not these rules.
_ECVMA_2011_RULED = {
    '2C': {PURCHASE_IN_BOTH_SEASONS: 84, USE_IN_BOTH_SEASONS: 80, UNIT_CODE_AS_QUANTITY_BOUGHT: 350,
           QUANTITY_USED_99: 1},
    '3C': {UNIT_CODE_AS_QUANTITY_BOUGHT: 215, QUANTITY_USED_99: 13},
}
#: Section -> the prefix of its variables and its file.
_ECVMA_2011_INPUTS = {'2C': ('as02cq', 'ecvmaas2c_p1.dta'), '3C': ('as03cq', 'ecvmaas3c_p1.dta')}
# Every used line reporting 99 in 5a was reviewed together in its section.
# Keep the approved sets exact without listing the households.
_ECVMA_2011_USED_99_SHA256 = {
    '2C': 'cca841641e76b34c4d9886e83f672b8aa9d4b5284a8b43810eb645d93dfd9be6',
    '3C': '067483076dcbf76a408830717097fbd1e3ffb0dde8c3c60a65f537f35b380de2',
}


def _ecvma_2011_answers(raw, section):
    """The used lines of one section's numeric read, under names common to both sections."""
    prefix, _ = _ECVMA_2011_INPUTS[section]
    names = {'line': '02', 'used': '03', 'crop': '04', 'use': '05a', 'unit': '05b',
             'bought': '08a', 'paid': '08b'}
    out = raw[['hid'] + [prefix + q for q in names.values()]].set_axis(['hid', *names], axis=1)
    return out[out['used'].eq(1)].apply(pd.to_numeric, errors='coerce')


def _ecvma_2011_repeated(rainy, dry):
    """The purchases of 2C that 3C has too: one row each, with the rows of the two files, ``row`` and
    ``row_3c``, and the uses, ``use``, ``unit``, ``use_3c`` and ``unit_3c``.

    The same purchase is the same household, input, quantity bought and amount paid, both above zero.
    The input is the input line (question 2), but lines 11 and up are open lines for seed: there it is
    the crop (4), whatever the line.  A purchase filed n times in one section needs n lines in the other.
    """
    same = ['hid', 'input', 'bought', 'paid', 'nth']
    sides = []
    for x in (_ecvma_2011_answers(rainy, '2C'), _ecvma_2011_answers(dry, '3C')):
        seed = x['line'].ge(11)
        x = x.assign(input=x['line'].mask(seed, -x['crop']), row=x.index)
        x = x[x['bought'].gt(0) & x['paid'].gt(0) & x['input'].notna()]
        sides.append(x.assign(nth=x.groupby(same[:-1]).cumcount())[same + ['row', 'use', 'unit']])
    return sides[0].merge(sides[1], on=same, suffixes=('', '_3c'), validate='one_to_one')


def derive_purchase_in_both_seasons(rainy, dry):
    """The 2C lines whose purchase is filed with the same numbers in 3C, as a boolean Series.

    Registered as ``Niger::plot_inputs::purchase-in-both-seasons``.  *rainy* and *dry* are the
    numeric reads of ``ecvmaas2c_p1`` and ``ecvmaas3c_p1``.  A 2C line is True when 3C has a line of
    the same household (``hid``) and input (question 2; for seed, the crop of question 4) with the same
    quantity bought (8a) and the same amount paid (8b), both above zero, the input used (question 3) in
    both seasons.  On these lines the quantity bought and the amount are served as missing: the purchase
    stays on the 3C line, which for seed can have another line number.
    """
    return pd.Series(rainy.index.isin(_ecvma_2011_repeated(rainy, dry)['row']), index=rainy.index)


def derive_use_in_both_seasons(rainy, dry):
    """The 2C lines filed whole a second time in 3C, as a boolean Series.

    Registered as ``Niger::plot_inputs::use-in-both-seasons``.  The lines of
    :func:`derive_purchase_in_both_seasons` on which the quantity used (5a) and its unit (5b) are the
    same in 3C too.  On these lines the quantity used is served as missing as well: the use stays on the
    3C line.
    """
    x = _ecvma_2011_repeated(rainy, dry)
    x = x[x['use'].eq(x['use_3c']) & x['unit'].eq(x['unit_3c'])]
    return pd.Series(rainy.index.isin(x['row']), index=rainy.index)


def derive_unit_code_as_quantity_bought(raw, section):
    """The lines of one section whose quantity bought is a code of the unit list, as a boolean Series.

    Registered as ``Niger::plot_inputs::unit-code-as-quantity-bought``.  *raw* is the numeric read of
    the file of *section* (2C or 3C).  A line is True when, the input used and paid for (8b above
    zero), the quantity bought (8a) is the code of the line's own unit (5b) and is not the quantity
    used (5a), which is above zero; or when it is 99, the unit list's "Manquant".  The quantity bought
    has no unit question of its own.
    """
    x = _ecvma_2011_answers(raw, section)
    own = (x['paid'].gt(0) & x['use'].gt(0)
           & x['bought'].eq(x['unit']) & x['bought'].ne(x['use']))
    return pd.Series(raw.index.isin(x.index[own | x['bought'].eq(99)]), index=raw.index)


def _reviewed_answers_digest(lines, scope):
    """Bind the approved numeric keys and answers, independent of row order.

    Numeric reads may store an integer as a float or a nullable integer.
    Encode numbers exactly as the binary doubles read from the forms, and
    missing answers as JSON null. Keep repetitions in the sorted list.
    """
    records = []
    for row in lines.itertuples(index=False, name=None):
        answers = [None if pd.isna(v) else float(v).hex() for v in row]
        records.append(json.dumps(answers, separators=(',', ':')))
    payload = '\n'.join([scope, *sorted(records)])
    return hashlib.sha256(payload.encode('ascii')).hexdigest()


def _used_99_digest(lines, section):
    prefix, _ = _ECVMA_2011_INPUTS[section]
    columns = ['hid', *(prefix + q for q in ('02', '03', '04', '05a', '05b', '07', '08a', '08b'))]
    return _reviewed_answers_digest(lines[columns], section)


def derive_quantity_used_99(raw, section):
    """Return the lines approved for Niger::plot_inputs::quantity-used-99-unknown.

    Supply the numeric read of a complete section. A different set of
    candidates needs a new review. The build also checks the counts,
    including the case where a section loses every candidate.
    """
    prefix, _ = _ECVMA_2011_INPUTS[section]
    selected = (raw[prefix + '03'].eq(1) & raw[prefix + '05a'].eq(99)).fillna(False)
    if selected.any() and _used_99_digest(raw.loc[selected], section) != _ECVMA_2011_USED_99_SHA256[section]:
        raise AssertionError(f'plot_inputs 2011-12: the released lines changed in {section}. '
                             'Review the quantities used of 99 before applying the ruling.')
    return selected.astype(bool)


def ecvma_2011_input_rulings(rainy, dry):
    """``{section: {key: lines}}``: the lines of 2C and 3C with an answer to withhold.

    The seasons come first: a 2C line whose purchase is served in 3C has no quantity bought left, so
    it does not carry the unit code's key.  Its 3C line can.
    """
    twice = derive_purchase_in_both_seasons(rainy, dry)
    return {'2C': {PURCHASE_IN_BOTH_SEASONS: twice,
                   USE_IN_BOTH_SEASONS: derive_use_in_both_seasons(rainy, dry),
                   UNIT_CODE_AS_QUANTITY_BOUGHT: derive_unit_code_as_quantity_bought(rainy, '2C') & ~twice,
                   QUANTITY_USED_99: derive_quantity_used_99(rainy, '2C')},
            '3C': {UNIT_CODE_AS_QUANTITY_BOUGHT: derive_unit_code_as_quantity_bought(dry, '3C'),
                   QUANTITY_USED_99: derive_quantity_used_99(dry, '3C')}}


def check_ecvma_2011_input_rulings(rulings):
    """Stop the build unless every rule finds as many lines as it was ruled on.

    The message is in the output of the build script; the caller gets its ``CalledProcessError``."""
    found = {section: {key: int(lines.sum()) for key, lines in keys.items()}
             for section, keys in rulings.items()}
    if found != _ECVMA_2011_RULED:
        raise AssertionError(f'plot_inputs 2011-12: the released lines changed.  The rulings of GH #2395 '
                             f'and #2475 are for {_ECVMA_2011_RULED}; these files have {found}')


def withhold_ecvma_2011_answers(df, lines):
    """*df* with the ruled answers missing and the keys in ``Derivation``.  *lines* is key -> a
    boolean array in the order of *df*."""
    keys = pd.Series(pd.NA, index=df.index, dtype='string')
    for key, hit in lines.items():
        df.loc[hit, _ECVMA_2011_WITHHELD[key]] = float('nan')
        keys[hit] = [union_keys([old, key]) for old in keys[hit]]
    return df.assign(Derivation=keys)


def _ecvma_2011_filed(wave, key):
    """Section -> its released lines that carry *key*, under their own names, on ``(t, i, input_obs)``;
    and the whole files."""
    from lsms_library.paths import countries_root
    if wave != '2011-12':
        raise ValueError(f"{key} is ['2011-12'], not {wave!r}")
    data = Path(countries_root()) / 'Niger' / wave / 'Data' / 'NER_2011_ECVMA_v01_M_Stata8'
    raw = {section: tools.get_dataframe(str(data / name), convert_categoricals=False)
           for section, (_, name) in _ECVMA_2011_INPUTS.items()}
    out = {}
    rulings = ecvma_2011_input_rulings(raw['2C'], raw['3C'])
    if key == QUANTITY_USED_99:
        check_ecvma_2011_input_rulings(rulings)
    for section, keys in rulings.items():
        prefix, name = _ECVMA_2011_INPUTS[section]
        if key not in keys:
            continue
        lines = raw[section].loc[keys[key], ['hid'] + [
            prefix + q for q in ('02', '03', '04', '05a', '05b', '07', '08a', '08b')]]
        hh = lines['hid'].apply(i)
        obs = _ecvma_input_observations(hh, lines[prefix + '02'], data / name, script_path=__file__)
        out[section] = lines.set_axis(pd.MultiIndex.from_arrays(
            [[wave] * len(lines), hh, obs], names=['t', 'i', 'input_obs']))
    return out, raw


def _ecvma_2011_pairs(wave, key):
    """The two filed lines of each pair side by side, on the served 2C row."""
    filed, raw = _ecvma_2011_filed(wave, key)
    rainy = filed['2C']
    lines = raw['2C'].loc[ecvma_2011_input_rulings(raw['2C'], raw['3C'])['2C'][key]].index
    rows = _ecvma_2011_repeated(raw['2C'], raw['3C']).set_index('row')['row_3c'].loc[lines]
    dry = raw['3C'].loc[rows, [c.replace('as02cq', 'as03cq') for c in rainy if c != 'hid']]
    return pd.concat([rainy, dry.set_axis(rainy.index)], axis=1)


def inputs_purchase_in_both_seasons(wave):
    """The registry ``inputs`` callable of purchase-in-both-seasons: the 2C line and the 3C line of
    each purchase, side by side under their own names, on the served 2C row."""
    return _ecvma_2011_pairs(wave, PURCHASE_IN_BOTH_SEASONS)


def inputs_use_in_both_seasons(wave):
    """The registry ``inputs`` callable of use-in-both-seasons: as for the purchase, both lines."""
    return _ecvma_2011_pairs(wave, USE_IN_BOTH_SEASONS)


def inputs_unit_code_as_quantity_bought(wave):
    """The registry ``inputs`` callable of unit-code-as-quantity-bought: the filed lines of 2C and of
    3C, each under its own names, on the served row."""
    filed, _ = _ecvma_2011_filed(wave, UNIT_CODE_AS_QUANTITY_BOUGHT)
    return pd.concat([filed['2C'], filed['3C']])


def inputs_quantity_used_99(wave):
    """The registry ``inputs`` callable of quantity-used-99-unknown: the filed lines, under their own
    names, on the served row."""
    filed, _ = _ecvma_2011_filed(wave, QUANTITY_USED_99)
    return pd.concat(list(filed.values()))


_PLOT_INPUT_KEYS = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']


def _finish_plot_inputs(df, t):
    """Common tail for the wave-level plot_inputs scripts: coerce numeric
    columns, guarantee the full schema column set, build the
    (t, i, plot_id, input, crop, u, input_obs) index.

    Drops rows with no input identity (input NA) — a roster placeholder
    line, not a reported input.  The `crop` index level is filled with the
    CROP_NA sentinel wherever no crop applies (non-seed inputs, unresolved
    seed crops) so the index is fully non-null and no row is lost to the
    framework's NaN-key duplicate collapse.  The native unit `u` is filled
    likewise (a reported input may lack a unit), keeping `u` non-null."""
    for col in ['Quantity', 'Quantity_purchased']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
    # The amount paid and the purchase's own unit (GH #2395), only where the caller has them:
    # the ECVMA leaves (2011-12 records no purchase unit).  The EHCVM leaves attach theirs with
    # the other acquisition columns, and parcels have none.
    if 'Value_purchased' in df.columns:
        df['Value_purchased'] = pd.to_numeric(df['Value_purchased'], errors='coerce').astype('Float64')
    if 'Unit_purchased' in df.columns:
        df['Unit_purchased'] = df['Unit_purchased'].astype('string')
    bought = [col for col in ['Unit_purchased', 'Value_purchased'] if col in df.columns]
    marked = ['Derivation'] if 'Derivation' in df.columns else []    # 2011-12 only
    if 'Purchased' not in df.columns:
        df['Purchased'] = pd.NA
    df['Purchased'] = df['Purchased'].astype('boolean')
    if 'Applied' not in df.columns:
        df['Applied'] = pd.NA
    df['Applied'] = df['Applied'].astype('boolean')
    df['t'] = t
    if 'plot_id' not in df.columns:
        # Match the existing parcel key dtype without altering supplied IDs.
        df['plot_id'] = pd.Series(FARM_LEVEL, index=df.index, dtype='string')
    df['input'] = df['input'].astype('string')
    if 'crop' not in df.columns:
        df['crop'] = pd.NA
    df['crop'] = df['crop'].astype('string').fillna(CROP_NA)
    # A reported input may lack a recorded unit (e.g. a count of bags); fill
    # with the `Unknown` sentinel so the `u` index level is non-null and
    # survives the canonical de-dup collapse.  This is the fill the other
    # three `u` tables now share (GH #842); it used to write the French
    # `Manquant`, which is the spelling that was retired -- see U_NA.
    df = fill_missing_u(df)
    df = df[df['input'].notna()]
    # EHCVM keeps its existing grain and uniqueness guards. Only ECVMA has
    # recorded slot tokens; never invent a row ordinal for other inputs.
    if 'input_obs' not in df.columns:
        df['input_obs'] = 'unresolved_observation'
    df['input_obs'] = df['input_obs'].astype('string')
    keep = _PLOT_INPUT_KEYS + ['Quantity', 'Purchased', 'Quantity_purchased'] + bought + ['Applied'] + marked
    return df[keep].set_index(_PLOT_INPUT_KEYS)


# Each input pair reads its own numeric unit field. These menus are shared
# only where both own cards actually have the same codes (ledger #1696, sec. 3).
_PARCEL_USES = {'s16aq22': 'Manure?', 's16aq27': 'Inorganic Fertilizer?',
                's16aq30': 'Phytosanitary products?'}
_PARCEL_AMOUNTS = {
    's16aq24a': ('s16aq24b', 'Organic manure'),
    's16aq29a1': ('s16aq29a2', 'Urea'),
    's16aq29b1': ('s16aq29b2', 'Phosphate'),
    's16aq29c1': ('s16aq29c2', 'NPK'),
    's16aq29d1': ('s16aq29d2', 'DAP'),
    's16aq31a1': ('s16aq31a2', 'Pesticide'),
    's16aq31b1': ('s16aq31b2', 'Fungicide'),
    's16aq31c1': ('s16aq31c2', 'Herbicide'),
    's16aq31d1': ('s16aq31d2', 'Other phytosanitary'),
}
_PARCEL_Q24_CORE = {1: 'Kg', 5: 'Charrette asine', 6: 'Charrette bovine',
                    7: 'Seau', 8: 'Panier'}
_PARCEL_Q24_UNIT = {
    '2018-19': _PARCEL_Q24_CORE | {
        2: 'Sac de 100 kg', 3: 'Sac de 50 kg', 4: 'Sac (25 Kg)', 9: 'Autre'},
    '2021-22': _PARCEL_Q24_CORE | {
        2: 'Gros sac', 3: 'Sac Moyen', 4: 'Petit sac', 9: 'Camion benne', 10: 'Autre'},
}
_PARCEL_Q29_UNIT = {
    '2018-19': {1: 'Kg', 2: 'Tonne', 3: 'Sac', 4: 'Autre'},
    '2021-22': {1: 'Kg', 2: 'Sac de 5 kg', 3: 'Sac de 10 kg', 4: 'Sac (25 Kg)',
                5: 'Sac de 50 kg', 6: 'Tiya', 7: 'Tas', 9: 'Autre'},
}
_PARCEL_Q31_UNIT = {1: 'Gramme', 2: 'Kg', 3: 'Litre', 4: 'Sachet'}


def _parcel_source_numbers(values, context):
    """Require numeric observations, including integers in object containers."""
    if (not pd.api.types.is_numeric_dtype(values.dtype)
            or pd.api.types.is_bool_dtype(values.dtype)):
        if pd.api.types.infer_dtype(values, skipna=True) not in (
                'integer', 'floating', 'mixed-integer-float', 'empty'):
            raise ValueError(f'{context} requires numeric source values')
    try:
        numbers = pd.to_numeric(values, errors='raise').astype('Float64')
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f'{context} requires numeric source values') from None
    if not np.isfinite(numbers.dropna()).all():
        raise ValueError(f'{context} requires finite source values')
    return numbers


def _parcel_input_quantity(values, wave, field):
    quantity = _parcel_source_numbers(values, f'Niger plot_inputs {wave} s16a {field}')
    if wave == '2021-22' and field == 's16aq24a':
        # Both own questionnaires p. 72: 98 means unknown under corralling.
        # It affects only this amount, never the independent Q22 answer.
        quantity = quantity.mask(quantity.eq(98))
    return quantity


def ehcvm_parcel_plot_inputs(src, wave):
    """Project own s16a records; never use s16b acquisition, area or a reducer."""
    context = f'Niger plot_inputs {wave} s16a'
    identities = ['grappe', 'menage', 's16aq02', 's16aq03']
    columns = identities + list(_PARCEL_USES) + [
        col for amount, (unit, _) in _PARCEL_AMOUNTS.items() for col in (amount, unit)]
    if not src.columns.is_unique:
        raise ValueError(f'{context} repeats a source column')
    if missing := [column for column in columns if column not in src]:
        raise ValueError(f'{context} lacks {missing}')
    src = src.loc[:, columns].reset_index(drop=True)

    answers = {field: _parcel_source_numbers(src[field], f'{context} {field}')
               for field in _PARCEL_USES}
    for field, value in answers.items():
        if (value.notna() & ~value.isin((1, 2))).any():
            raise ValueError(f'{context} {field} requires own use codes 1/2')
    quantities = {field: _parcel_input_quantity(src[field], wave, field)
                  for field in _PARCEL_AMOUNTS}
    content = pd.DataFrame({**answers, **quantities}).notna().any(axis=1)
    key = src.loc[content, identities].copy()
    for field in identities:
        values = _parcel_source_numbers(key[field], f'{context} {field}')
        if not (values.notna() & values.gt(0) & values.mod(1).eq(0)).all():
            raise ValueError(f'{context} {field} requires a positive integer parcel key')

    # The same keys and formatting as plot_features_for_wave, not another
    # identity inferred from the household roster or from plot area.
    household = (key[['grappe', 'menage']].apply(i, axis=1).astype('string') if len(key)
                 else pd.Series(index=key.index, dtype='string'))
    plot = key['s16aq02'].map(tools.format_id).astype('string') + '_' + (
        key['s16aq03'].map(tools.format_id).astype('string'))
    ids = pd.DataFrame({'i': household, 'plot_id': plot})
    if ids.duplicated().any():
        raise ValueError(f'{context} repeats a parcel key')

    pieces = []
    for field, name in _PARCEL_USES.items():
        answer = answers[field].dropna()
        pieces.append(ids.loc[answer.index].assign(
            input=name, Applied=answer.map({1: True, 2: False}).astype('boolean')))
    for field, (unit, name) in _PARCEL_AMOUNTS.items():
        quantity = quantities[field].dropna()
        codes = _parcel_source_numbers(src.loc[quantity.index, unit], f'{context} {unit}')
        card = (_PARCEL_Q24_UNIT[wave] if unit == 's16aq24b' else
                _PARCEL_Q29_UNIT[wave] if unit.startswith('s16aq29') else _PARCEL_Q31_UNIT)
        if (codes.notna() & ~codes.isin(card)).any():
            raise ValueError(f'{context} {unit} contains a code outside its own unit card')
        pieces.append(ids.loc[quantity.index].assign(
            input=name, Quantity=quantity, u=codes.map(card).astype('string')))

    parcels = _finish_plot_inputs(pd.concat(pieces, ignore_index=True), wave)
    if not parcels.index.is_unique:
        raise ValueError(f'{context} repeats a parcel/input key')
    return parcels


def ehcvm_plot_inputs_with_parcels(household, parcels):
    """Append parcel records beside the old household roster, without a join."""
    if (not household.index.get_level_values('plot_id').isin([FARM_LEVEL]).all()
            or parcels.index.get_level_values('plot_id').isin([FARM_LEVEL]).any()
            or household.index.names != parcels.index.names
            or set(parcels.columns) - set(household.columns)):
        raise ValueError('Niger plot_inputs cannot combine invalid household or parcel grains')
    parcels = parcels.reindex(columns=household.columns).astype(household.dtypes.to_dict())
    combined = pd.concat([household, parcels])
    if not combined.index.is_unique:
        raise ValueError('Niger plot_inputs household and parcel rows repeat an input key')
    combined.attrs = dict(household.attrs)
    return combined


# ---------------------------------------------------------------------------
# livestock (GAP 4 — item-level livestock at (t, i, animal))
# ---------------------------------------------------------------------------
#
# One row per REPORTED (household, species) the household owns/raised.  This
# is the raw livestock roster the WB .do code (NER_ECVMA1.do:1103-1108,
# NER_ECVMA2.do:1170-1177) reads and then THROWS AWAY down to a single
# engaged-in-livestock y/n binary (recode as4aq05 ... ; collapse (max)).  We
# keep the pre-collapse roster: head count owned now, head acquired/sold, and
# herd value where the source reports it.  The WB HH binary is recoverable as
# groupby(['t','i']).any() over these rows; TLU is a Σ(head × factor)
# transform — neither is a column here (item-level / reported-values rule).
#
# GRAIN = (t, i, animal): ONE row per (household, canonical species owned).
# NO `v`: 'livestock' is in the framework's _no_v_join set, so the
# household-level rows carry no cluster level and the framework does NOT join
# one from sample().  `animal` is the harmonized species Preferred Label.
#
# SUB-TYPE COLLAPSE (why the wave tail sums within (t, i, animal)).  The
# ECVMA roster lists each animal SUB-TYPE on its own line — bœuf, taureau,
# vache, taurillon, génisse and veau are six separate rows that all
# harmonize to the single species "Cattle" (likewise mouton/brebis ->
# Sheep, bouc/chèvre -> Goats, the three camel sub-types -> Camels, ...).
# Those sub-type lines are NOT independent species items: they are age/sex
# strata of one species the household owns.  So the per-species head count
# IS the natural item grain (a household owning 2 bœuf + 1 vache owns 3
# Cattle), and _finish_livestock SUMS HeadCount / HeadAcquired / HeadSold
# within (t, i, animal).  This is the species-level item, NOT a forbidden
# aggregation: TLU (cross-species Σ head×factor), a herd-value total, and
# the WB engaged-in-livestock binary are the transformations the GAP rule
# forbids as columns — all three are CROSS-species rollups, recovered by a
# transformations fn over these rows (the binary = groupby(['t','i']).any()).
# Summing age/sex strata of ONE species is not a cross-species rollup.  The
# EHCVM waves already report one row per species (codes 1-11), so the sum is
# a no-op there; it only merges the ECVMA sub-type lines.  After the sum the
# (t, i, animal) index is unique, so no rows are lost to the framework's
# canonical-index de-dup collapse (groupby().first()).
#
# Livestock instrument by wave (all four waves have one):
#   2011-12  ecvmaas4a_p2  : as4aq04 species code, as4aq05 owned(1/2) gate,
#                            as4aq11 head owned by HH, as4aq38 head 12mo ago,
#                            as4aq43 head bought, as4aq51 head sold on hoof,
#                            as4aq55 net sale value.  NO current herd value.
#   2014-15  ECVMA2_AS4AP2 : same layout, UPPERCASE columns (AS4AQ*); i from
#                            (GRAPPE, MENAGE, EXTENSION).
#   2018-19  s17_me_ner2018: s17q02 species code, s17q03 owned(1/2) gate (all
#                            rows ==1 — roster pre-filtered to owned species),
#                            s17q06 head owned by HH, s17q08 head bought,
#                            s17q10 head sold on hoof.  NO current herd value.
#   2021-22  s17_me_ner2021: same as 2018-19 EXCEPT the species code lives in
#                            s17q01 (s17q02 absent); 1-11 value scheme is
#                            identical.
#
# Columns by wave: HeadCount (owned now) and HeadSold are in every wave;
# HeadAcquired = number bought in the last 12 months (the single reported
# "acquired" flow, matching EHCVM s17q08 "Combien avez-vous achetés"; births
# and gifts are separate flows, not folded in).  Value = herd value where the
# source records it — NO Niger wave asks a current herd value, so Value is
# all-NaN and therefore OMITTED from the schema entirely (an all-NaN column
# would only trip the sanity checker; per the GAP rule "only include columns
# the source actually records").  The reported sale value (as4aq55) is a
# FLOW value, not a herd stock value, so it is deliberately not emitted as
# Value.


def _species_maps():
    """Load the two species code->Preferred Label dicts (ECVMA 3-digit
    codes, EHCVM 1-11 codes) from categorical_mapping.org.  Keyed on the
    integer Code, like harmonize_tenure / harmonize_soil — so the wave
    scripts load convert_categoricals=False and map the raw integer code."""
    ecvma = _harmonized_codes('harmonize_species_ecvma')
    ehcvm = _harmonized_codes('harmonize_species_ehcvm')
    return ecvma, ehcvm


def _finish_livestock(df, t):
    """Common tail for the wave-level livestock scripts: coerce numeric
    columns, drop unresolved-species placeholder rows, SUM the head counts
    within (t, i, animal) so each (household, canonical species) is one row,
    and build the (t, i, animal) index.  Mirrors _finish_crop_production /
    _finish_plot_inputs in shape, but unlike those it aggregates: the ECVMA
    roster's animal SUB-TYPE lines (bœuf/vache/... all -> Cattle) are
    age/sex strata of one species, so the per-species head count is the
    natural item grain (see module note).  HeadCount / HeadAcquired /
    HeadSold are Float64 (head counts, nullable); the sum uses min_count=1
    so an all-NaN group stays NaN rather than becoming 0.  Value is NOT a
    column: no Niger wave records a current herd value (see module note)."""
    cols = ['HeadCount', 'HeadAcquired', 'HeadSold']
    for col in cols:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
    df['t'] = t
    df['animal'] = df['animal'].astype('string')
    # Drop rows with no resolved species (animal NA) — a roster placeholder
    # line, not a reported owned-animal record.  i must also be non-null for
    # a valid household key.
    df = df[df['animal'].notna() & df['i'].notna()]
    # Sum sub-type strata onto the canonical species (no-op for the EHCVM
    # waves, which already report one row per species).  min_count=1 keeps an
    # all-NaN group NaN.
    df = (df.groupby(['t', 'i', 'animal'], dropna=False)[cols]
            .sum(min_count=1)
            .reset_index())
    keep = ['t', 'i', 'animal'] + cols
    df = df[keep]
    df = df.set_index(['t', 'i', 'animal'])
    return df


# ---------------------------------------------------------------------------
# plot_labor (GAP 3 — item-level plot labor at (t, i, plot, source))
# ---------------------------------------------------------------------------
#
# One row per REPORTED labor SOURCE on a plot.  source in {family, hired,
# other} (the "other" = free / exchange labor exists only in the ECVMA
# waves; the EHCVM s16a parcel module records family vs non-family only, so
# it emits {family, hired}).  COLUMNS, reported values only:
#   PersonDays — reported person-days of that source on the plot.
#   Wage       — cash PAID to hired labor (where the survey records it);
#                NaN for family / other (no cash changes hands).
#
# This is the REPORTED person-day item, NOT the WB collapsed plot total.
# The WB .do (NER_ECVMA1.do:676-858, NER_ECVMA2.do:768-...) reads exactly
# these reported day cells, rowtotals them into PPtotal_/PHtotal_*_labor_days
# and finally total_labor_days / total_family_labor_days /
# total_hired_labor_days / hired_labor_value (a median-wage valuation).  ALL
# of those sums / valuations are TRANSFORMATIONS over these rows, never
# columns here (item-level / reported-values discipline):
#   total_labor_days        = Σ PersonDays over all sources on a plot
#   total_family_labor_days = Σ PersonDays where source=='family'
#   total_hired_labor_days  = Σ PersonDays where source=='hired'
#   hired_labor_value       = median-wage valuation over the hired rows
#
# WITHIN-SOURCE SUM is NOT a forbidden rollup (mirrors livestock summing
# age/sex strata).  The surveys report a labor source as several reported
# day cells — one per family member, or per hired-worker gender category,
# and across the post-planting (PP) and post-harvest (PH) seasons / phases.
# Those cells are strata of the SAME (plot, source) labor item, so the
# per-(plot, source) person-day total IS the natural item grain.  The
# forbidden rollups are the CROSS-source ones (total_labor_days) and the
# wage VALUATION — both recovered by a transformations fn over these rows.
#
# GRAIN = (t, i, plot, source).  `plot` = "{field_no}_{parcel_no}" aligns
# with crop_production's plot key and plot_features' plot_id (verified
# 100% on the EHCVM waves, ~78-92% on the ECVMA waves — labor is reported
# on plots that carry no harvest record, which is expected).  v is NOT baked
# in (household-linked; the framework joins it from sample()).
#
# Plot-labor instrument by wave:
#   2011-12  ecvmaas1_p1 (PP) + ecvmaas1_p2 (PH).  Family days
#            as02aq20b..25b (PP) / as02aq28b..33b,36b..41b (PH); hired
#            as02aq27{a/b-d/e} (PP) / as02aq35,43 (PH) with e=wage; other
#            as02aq26 (PP) / as02aq34,42 (PH).  Day sentinel 99/999, wage
#            sentinel 999999.  plot = concat(hid, as01q03, as01q05).
#   2014-15  ECVMA2_AS2AP1 (PP) + ECVMA2_AS2AP2 (PH).  Same scheme,
#            UPPERCASE; PP plot = (AS01Q01, AS01Q03), PH plot =
#            (AS02AQ01, AS02AQ03); i from (GRAPPE, MENAGE).
#   2018-19  s16a_me_ner2018 — family days s16aq33b_*/35b_*/37b_* (per
#            member, prep/maint/harvest); non-family (hired)
#            s16aq39/41/43 {a=#workers, b=days, c=wage} per gender category.
#            EHCVM has no "other" labor.  plot = (s16aq02, s16aq03).
#   2021-22  s16a_me_ner2021 — identical s16a labor-grid scheme.
#
# A wave with no plot-labor module is silently skipped by the country-level
# concatenator (no parquet emitted); see _/plot_labor.py.


# Canonical labor-source Preferred Labels (the `source` index level).  Tiny
# fixed vocabulary assigned in code (not read from a raw label column), so it
# is an inline mapping rather than a categorical_mapping table.
LABOR_SOURCE_FAMILY = 'family'
LABOR_SOURCE_HIRED = 'hired'
LABOR_SOURCE_OTHER = 'other'


def _coerce_days(series, sentinels=(99, 999)):
    """Numeric person-day cell -> Float64, with the survey's day sentinels
    (99 family / 999 hired-or-other 'no answer') mapped to NA."""
    s = pd.to_numeric(series, errors='coerce').astype('Float64')
    for sv in sentinels:
        s = s.where(s != sv, pd.NA)
    return s


def _coerce_wage(series, sentinel=999999):
    """Numeric wage cell -> Float64, with the 999999 'no answer' sentinel
    mapped to NA.  Used for the cash paid to hired labor."""
    s = pd.to_numeric(series, errors='coerce').astype('Float64')
    return s.where(s != sentinel, pd.NA)


def _na_exact(series, codes):
    """Numeric cell -> Float64 with each EXACT value in *codes* mapped to NA.

    Retained as a small utility; Niger's GH #865 / #1088 / #1436 / #1462 / #1560
    unlabelled missing codes now live in ``Niger/_/missing_codes.yml`` and are
    decoded at the source read by ``get_dataframe`` (GH #2219).
    """
    s = pd.to_numeric(series, errors='coerce').astype('Float64')
    for code in codes:
        s = s.where(s != code, pd.NA)
    return s


def plot_labor_ehcvm(src, t):
    """Build plot_labor for one EHCVM wave (2018-19 / 2021-22) from its
    s16a parcel module.  EHCVM records family vs non-family (hired) plot
    labor only (no free / exchange 'other' source).  Shared by the two
    EHCVM wave scripts since the s16a labor-grid scheme is identical
    (member-day grids s16aq{33,35,37}b_*, hired grids s16aq{39,41,43}{a,b,c}_*;
    a = #workers, b = days, c = wage).  See the wave scripts' docstrings and
    the module note for the grain / column contract.

    Returns the long (i, plot, source, PersonDays, Wage) frame ready for
    _finish_plot_labor (which sums onto the (t, i, plot, source) grain)."""
    cols = list(src.columns)

    def _num(col):
        return pd.to_numeric(src[col], errors='coerce').astype('Float64')

    hh = src.apply(lambda r: i(pd.Series([r['grappe'], r['menage']],
                                         index=['grappe', 'menage'])),
                   axis=1)
    field = src['s16aq02'].apply(tools.format_id)
    parcel = src['s16aq03'].apply(tools.format_id)
    plot = field.astype('string') + '_' + parcel.astype('string')

    # family: sum member-day cells across the three phase grids
    fam_cols = [c for c in cols
                if c.startswith('s16aq33b_')
                or c.startswith('s16aq35b_')
                or c.startswith('s16aq37b_')]
    fam_days = sum(_num(c).fillna(0) for c in fam_cols)
    fam_any = pd.concat([_num(c).notna() for c in fam_cols], axis=1).any(axis=1)
    fam_days = fam_days.where(fam_any.values, pd.NA)
    # Rule (c) (ruling G8): a phase gate answered No beside a positive count of
    # its own grid is overruled; the count is served, as before, and keyed.
    # The interview skips a grid after a No, so no such row is held (ledger
    # sweep-plot-labor-keys-20261221, raw gate counts).
    assert set(_EHCVM_PLOT_LABOR_GATES) <= set(cols), f'Niger {t} s16a: a phase gate is missing'
    fam_go = np.zeros(len(src), dtype=bool)
    for gate, grid in zip(_EHCVM_PLOT_LABOR_GATES[:3], ('s16aq33b_', 's16aq35b_', 's16aq37b_')):
        fam_go |= said_no_beside(src[gate], src[[c for c in fam_cols if c.startswith(grid)]])
    fam = pd.DataFrame({
        'i': hh.values, 'plot_id': plot.values,
        'source': LABOR_SOURCE_FAMILY,
        'PersonDays': fam_days.values, 'Wage': pd.NA,
        # GH #2142 (U3): the members' day cells, summed over the three phases
        'Derivation': line_keys(fam_days.notna().to_numpy(),
                                {MEMBER_DAY_SUM: True, GATE_OVERRULED: fam_go}).to_numpy(),
    })

    # hired: Σ(#workers × days) person-days, Σ wage, over phase × category
    hired_days = pd.Series(0.0, index=src.index, dtype='Float64')
    hired_wage = pd.Series(0.0, index=src.index, dtype='Float64')
    any_days = pd.Series(False, index=src.index)
    any_wage = pd.Series(False, index=src.index)
    hired_go = np.zeros(len(src), dtype=bool)
    for base, gate in zip(['s16aq39', 's16aq41', 's16aq43'], _EHCVM_PLOT_LABOR_GATES[3:]):
        products = []
        for ac in [c for c in cols if c.startswith(base + 'a_')]:
            suf = ac[len(base + 'a'):]   # e.g. '_1' (keeps the underscore)
            bc, cc = base + 'b' + suf, base + 'c' + suf
            workers = _num(ac)
            days = _num(bc) if bc in cols else pd.Series(pd.NA, index=src.index, dtype='Float64')
            wage = _num(cc) if cc in cols else pd.Series(pd.NA, index=src.index, dtype='Float64')
            pd_cell = workers * days
            products.append(pd_cell)
            hired_days = hired_days.add(pd_cell.fillna(0))
            any_days = any_days | pd_cell.notna().values
            hired_wage = hired_wage.add(wage.fillna(0))
            any_wage = any_wage | wage.notna().values
        if products:
            hired_go |= said_no_beside(src[gate], pd.concat(products, axis=1))
    hired_days = hired_days.where(any_days.values, pd.NA)
    hired_wage = hired_wage.where(any_wage.values, pd.NA)
    hired = pd.DataFrame({
        'i': hh.values, 'plot_id': plot.values,
        'source': LABOR_SOURCE_HIRED,
        'PersonDays': hired_days.values, 'Wage': hired_wage.values,
        # ruling G9 Q1: a x b, registered against the printed "jours total"
        'Derivation': line_keys(hired_days.notna().to_numpy(),
                                {WORKERS_TIMES_DAYS: True, GATE_OVERRULED: hired_go}).to_numpy(),
    })

    return pd.concat([fam, hired], ignore_index=True)


def _finish_plot_labor(df, t):
    """Common tail for the wave-level plot_labor scripts.

    `df` arrives with columns [i, plot, source, PersonDays, Wage] — one row
    per (plot, source) labor cell already reduced to a person-day count and
    (for hired) a wage.  This SUMS PersonDays / Wage within
    (t, i, plot, source) so the strata (family members, hired-worker gender
    categories, PP/PH seasons) collapse onto the natural (plot, source) item
    grain (see module note — a within-source sum, NOT a cross-source rollup).
    min_count=1 keeps an all-NA group NA rather than 0.  Rows with no plot,
    no source, or no person-days at all are dropped (roster placeholders, not
    reported labor).

    A ``Derivation`` column on the lines (``labor_days.line_keys``) is carried
    to the summed row by ``labor_days.union_line_keys``, AFTER the collapse
    and beside it: the numeric sum is untouched (GH #2142)."""
    df = df.copy()
    df['t'] = t
    df['source'] = df['source'].astype('string')
    df['plot_id'] = df['plot_id'].astype('string')
    df['PersonDays'] = pd.to_numeric(df.get('PersonDays'), errors='coerce').astype('Float64')
    if 'Wage' not in df.columns:
        df['Wage'] = pd.NA
    df['Wage'] = pd.to_numeric(df['Wage'], errors='coerce').astype('Float64')
    df = df[df['i'].notna() & df['plot_id'].notna() & df['source'].notna()]
    by = ['t', 'i', 'plot_id', 'source']
    keys = union_line_keys(df, by) if 'Derivation' in df.columns else None
    df = (df.groupby(['t', 'i', 'plot_id', 'source'], dropna=False)[['PersonDays', 'Wage']]
            .sum(min_count=1)
            .reset_index())
    if keys is not None:
        assert keys.index.equals(pd.MultiIndex.from_frame(df[by])), \
            'plot_labor: the keys and the sums are grouped differently'
        df['Derivation'] = keys.to_numpy()
    # Drop (plot, source) rows that carry no reported labor at all (both
    # PersonDays and Wage NA) — a survey skip, not a reported labor item.
    df = df[df['PersonDays'].notna() | df['Wage'].notna()]
    df = df.set_index(['t', 'i', 'plot_id', 'source'])
    return df


def ecvma_labor_line_keys(cells, days, gate=None):
    """``Derivation`` of one ECVMA labour line (``labor_days.line_keys``).

    *cells* are the line's day cells as summed (``_coerce_days``), *days* its
    ``PersonDays`` as the wave script serves it, *gate* its "did you use this
    source?" question (None for family labour).  The days are a sum of
    per-member (family) or per-category (men / women / children: "combien de
    jours au total ces personnes", ECVMA 2A.26/27) day cells, so the line
    carries ``::plot_labor::member-day-sum`` (GH #2142, ruling U3; the
    category totals confirmed 2026-12-21).  The wave scripts' ``_rows`` follow
    rule (c): where the gate is No over blank cells the line is served 0,
    rule (c)'s gate zero, and carries ``::plot_labor::gate-zero`` alone
    (ruling G8).  Where the No sits beside a recorded day the days are served
    and the line carries ``::plot_labor::gate-overruled`` beside the sum's key
    (ruling Q2, 2026-12-21: one line, 2011-12 post-planting 2A.26a, 1 day,
    which "the No wins" used to serve as 0).  Beside recorded zeros the 0 is
    their sum (none is held).
    """
    block = pd.concat(list(cells), axis=1)
    n = len(block)
    blank = block.isna().all(axis=1).to_numpy(dtype=bool)
    positive = block.gt(0).fillna(False).any(axis=1).to_numpy(dtype=bool)
    if gate is None:
        said_no = np.zeros(n, dtype=bool)
    else:
        said_no = pd.to_numeric(gate, errors='coerce').eq(2).fillna(False).to_numpy(dtype=bool)
    return line_keys(pd.Series(days).notna().to_numpy(),
                     {MEMBER_DAY_SUM: True, GATE_OVERRULED: said_no & positive},
                     gate_zero=said_no & blank)


# The ECVMA labour lines the wave scripts read (2011-12 and 2014-15
# ``_/plot_labor.py``), for ``plot_labor_inputs``: per file, the plot columns
# and the (source, gate, day cells, wage) of each line.  The scripts keep their
# own literals; the served-tier test of the inputs reproduces every keyed row
# from this table, so the two cannot drift apart silently.
_ECVMA_PLOT_LABOR = {
    '2011-12': (
        ('NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p1.dta', ('as01q03', 'as01q05'), (
            (LABOR_SOURCE_FAMILY, None, tuple(f'as02aq{q}b' for q in range(20, 26)), None),
            (LABOR_SOURCE_HIRED, 'as02aq27a', ('as02aq27b', 'as02aq27c', 'as02aq27d'), 'as02aq27e'),
            (LABOR_SOURCE_OTHER, 'as02aq26a', ('as02aq26b', 'as02aq26c', 'as02aq26d'), None))),
        ('NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p2.dta', ('as01q03', 'as01q05'), (
            (LABOR_SOURCE_FAMILY, None,
             tuple(f'as02aq{q}b' for q in (*range(28, 34), *range(36, 42))), None),
            (LABOR_SOURCE_HIRED, 'as02aq35a', ('as02aq35b', 'as02aq35c', 'as02aq35d'), 'as02aq35e'),
            (LABOR_SOURCE_HIRED, 'as02aq43a', ('as02aq43b', 'as02aq43c', 'as02aq43d'), 'as02aq43e'),
            (LABOR_SOURCE_OTHER, 'as02aq34a', ('as02aq34b', 'as02aq34c', 'as02aq34d'), None),
            (LABOR_SOURCE_OTHER, 'as02aq42a', ('as02aq42b', 'as02aq42c', 'as02aq42d'), None))),
    ),
    '2014-15': (
        ('NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2AP1.dta', ('AS01Q01', 'AS01Q03'), (
            (LABOR_SOURCE_FAMILY, None, tuple(f'AS02AQ{q}B' for q in range(17, 23)), None),
            (LABOR_SOURCE_HIRED, 'AS02AQ24A', ('AS02AQ24B', 'AS02AQ24C', 'AS02AQ24D'), 'AS02AQ24E'),
            (LABOR_SOURCE_OTHER, 'AS02AQ23A', ('AS02AQ23B', 'AS02AQ23C', 'AS02AQ23D'), None))),
        ('NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2AP2.dta', ('AS02AQ01', 'AS02AQ03'), (
            (LABOR_SOURCE_FAMILY, None,
             tuple(f'AS02AQ{q}B' for q in (*range(28, 34), *range(36, 42))), None),
            (LABOR_SOURCE_HIRED, 'AS02AQ35A', ('AS02AQ35B', 'AS02AQ35C', 'AS02AQ35D'), 'AS02AQ35E'),
            (LABOR_SOURCE_OTHER, 'AS02AQ34A', ('AS02AQ34B', 'AS02AQ34C', 'AS02AQ34D'), None),
            (LABOR_SOURCE_HIRED, 'AS02AQ43A', ('AS02AQ43B', 'AS02AQ43C', 'AS02AQ43D'), 'AS02AQ43E'),
            (LABOR_SOURCE_OTHER, 'AS02AQ42A', ('AS02AQ42B', 'AS02AQ42C', 'AS02AQ42D'), None))),
    ),
}
_EHCVM_PLOT_LABOR_GATES = ('s16aq32', 's16aq34', 's16aq36', 's16aq38', 's16aq40', 's16aq42')
_EHCVM_PLOT_LABOR_CELLS = tuple(f's16aq{q}{x}_' for q in ('33', '35', '37') for x in 'ab') + \
    tuple(f's16aq{q}{x}_' for q in ('39', '41', '43') for x in 'abc')


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Niger (GH #2142; G8, G9 Q1).

    One row per source row of each built wave (or of *wave*), indexed
    ``(t, i, plot_id)`` with the raw household id (``derivation_inputs`` walks
    it through ``updated_ids``) built as the wave scripts build it: the
    2011-12 ``hid``, the 2014-15 ``(GRAPPE, MENAGE, EXTENSION)`` (GH #679),
    the EHCVM ``(grappe, menage)``.  Rows without a household or a plot are
    left out, as ``_finish_plot_labor`` leaves them out.  Columns by their
    original names, as read.

    ECVMA (2011-12, 2014-15): one row per post-planting and one per
    post-harvest file row, so a plot appears twice (and more where 2014-15
    repeats a post-harvest parcel key); each line's gate, day cells and wage
    (``_ECVMA_PLOT_LABOR``), and each day and wage cell again as summed,
    ``<name>_summed`` (99 / 999 and 999999 blank: ``_coerce_days``,
    ``_coerce_wage``).  The member id cells are not read.  EHCVM (2018-19,
    2021-22): the six phase gates, the member id and day cells of 16A.33 /
    35 / 37, and the worker, day and pay cells of 16A.39 / 41 / 43; the
    builder sums them as read.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    frames = []
    for t in ('2011-12', '2014-15', '2018-19', '2021-22'):
        if wave is not None and str(wave) != t:
            continue
        data = Path(countries_root()) / 'Niger' / t / 'Data'
        if t in _ECVMA_PLOT_LABOR:
            parts = []
            for fn, (fcol, pcol), lines in _ECVMA_PLOT_LABOR[t]:
                src = get_dataframe(str(data / fn), convert_categoricals=False)
                if t == '2011-12':
                    hh = src['hid'].apply(lambda x: i(x) if pd.notna(x) else pd.NA)
                else:
                    hh = src.apply(lambda r: i(pd.Series(
                        [r['GRAPPE'], r['MENAGE'], r['EXTENSION']],
                        index=['GRAPPE', 'MENAGE', 'EXTENSION'])), axis=1)
                cols, summed = [], {}
                for _source, gate, cells, wage in lines:
                    cols += [c for c in (gate, *cells, wage) if c is not None]
                    summed.update({f'{c}_summed': _coerce_days(src[c]) for c in cells})
                    if wage is not None:
                        summed[f'{wage}_summed'] = _coerce_wage(src[wage])
                parts.append((src, hh, fcol, pcol,
                              pd.concat([src[cols], pd.DataFrame(summed, index=src.index)],
                                        axis=1)))
        else:
            src = get_dataframe(str(data / f's16a_me_ner{t[:4]}.dta'), convert_categoricals=False)
            hh = src.apply(lambda r: i(pd.Series([r['grappe'], r['menage']],
                                                 index=['grappe', 'menage'])), axis=1)
            cols = [c for c in src.columns
                    if c in _EHCVM_PLOT_LABOR_GATES or c.startswith(_EHCVM_PLOT_LABOR_CELLS)]
            parts = [(src, hh, 's16aq02', 's16aq03', src[cols])]
        for src, hh, fcol, pcol, cells in parts:
            plot = (src[fcol].apply(tools.format_id).astype('string') + '_'
                    + src[pcol].apply(tools.format_id).astype('string'))
            keep = (hh.notna() & plot.notna()).to_numpy()
            out = cells[keep].copy()
            out.insert(0, 'plot_id', plot[keep].to_numpy())
            out.insert(0, 'i', hh[keep].to_numpy())
            out.insert(0, 't', t)
            frames.append(out.set_index(['t', 'i', 'plot_id']))
    if not frames:
        raise KeyError(f'Niger plot_labor is built for 2011-12, 2014-15, 2018-19 and '
                       f'2021-22, not {wave!r}')
    return pd.concat(frames)


# ---------------------------------------------------------------------------
# people_last7days (GAP 3 — individual 7-day activity at (t, i, pid))
# ---------------------------------------------------------------------------
#
# One row per individual, carrying the REPORTED 7-day (last-week) labor
# participation the survey records.  Mirrors the target schema in the GAP
# ranking (the per-individual activity feature; Uganda's existing
# `people_last7days` is a legacy HH-level Men/Women/Boys/Girls count and is a
# DIFFERENT, older construct — this is the (t, i, pid) individual feature the
# 6 new countries are meant to gain).  COLUMNS, reported per-individual:
#   farm_work  — worked on own farm/garden/livestock (bool)
#   SOB_work   — worked in own business / commerce (bool)
#   wage_work  — worked for a wage / employer (bool)
#              REFERENCE PERIOD VARIES BY WAVE (GH #877): 7 days in 2014-15
#              and the EHCVM waves; 2011-12 asks no 7-day question -- its
#              three dummies are all 30-day (wage_work ms04q01, GH #882).
#   farm_hrs   — annual-average weekly hours on farm work (float; ECVMA only)
#   SB_hrs     — annual-average weekly hours in own business (float; ECVMA)
#   wage_hrs   — annual-average weekly hours in wage work (float; ECVMA)
#              NOT hours in the last 7 days.  Per-job formula differs by wave
#              (2014-15 m*w*d*h/52; 2011-12 m*(52/12)*d*h/52 == m*d*h/12,
#              which DIVERGES from NER_ECVMA1.do:1413 -- see GH #877 and
#              Niger/_/CONTENTS.org).
#   Industry   — broad industry of the (main) job: Agriculture / Fishing /
#                Mining / Manufacturing / Construction / Services (str;
#                ECVMA only — derived from the WB code's section-code ranges)
#   working_age— existing Age >= 6 flag, not the EHCVM Section 4A filter
#
# NO rollups (the WB nb_members_working_age HH total is a transformation, not
# a column here).  Industry is stored as ONE harmonized label rather than the
# WB's six ind_* dummies (a wide encoding of one categorical); the ranges
# come straight from the WB .do (NER_ECVMA1.do:1386-1391) and do not vary
# across waves, so the mapping lives in code (no per-wave label variation to
# harmonize via a categorical table).
#
# 7-day instrument by wave:
#   2011-12  ecvmaind_p1p2 — ms04q03/05/02 (farm/SOB/wage work, 1=Oui),
#            ms04q24 industry section code, ms04q29-31/55-57 month/day/hour
#            per job (av weekly hours = month*day*hour/52), ms04q23/51 the
#            job's occupation code -> farm/SB/wage job classifier, ms01q06a
#            age (working_age = age>=6).  ID = hid-ms01q00.
#   2014-15  ECVMA2_MS04P1 merged to ECVMA2_MS01P1 — MS04Q01/02/03
#            (farm/SOB/wage), MS04Q23 industry, MS04Q25-28/51-53 + week
#            (av weekly hours = month*week*day*hour/52), MS01Q06A age.
#            ID = hhid-MS01Q00 with i from (GRAPPE, MENAGE).
#   2018-19  s04_me_ner2018 — 7-day dummies s04q06 (own farm/garden/
#            livestock/fishing -> farm_work), s04q07 (paid own account ->
#            SOB_work), s04q08 (paid employee/State/employer -> wage_work).
#            The EHCVM 7-day module records hours only for UNPAID domestic
#            tasks (q01-05), not for productive work in an ECVMA-comparable
#            per-activity form, and the industry is recorded as 12-month
#            occupation codes, not the WB 7-day section ranges — so
#            farm_hrs/SB_hrs/wage_hrs and Industry are NA in EHCVM (declared
#            for cross-wave schema parity).  working_age from s01 Age>=6.
#            pid = s01q00a (matches household_roster).
#   2021-22  s04a_me_ner2021 — same s04 7-day dummy scheme (s04q06/07/08).
#
# The two ECVMA waves carry the full schema; the EHCVM waves carry the
# dummies + working_age and leave hours / Industry NA.  Every wave has a
# 7-day labor module, so all four are wired.


# WB industry section-code ranges (NER_ECVMA1.do:1386-1391 / ECVMA2:1409-14).
# The code is a section of the national activity classification; the WB
# buckets it into six broad industries.  Stored as one `Industry` label.
def _industry_label(code_series):
    """Map a numeric activity-section code to a broad Industry Preferred
    Label using the WB .do ranges.  Returns NA where the code is missing /
    out of every range (e.g. the not-working / no-job sentinel)."""
    c = pd.to_numeric(code_series, errors='coerce')
    out = pd.Series(pd.NA, index=c.index, dtype='string')
    out = out.mask((c >= 11) & (c <= 40), 'Agriculture')
    out = out.mask((c == 51) | (c == 52), 'Fishing')
    out = out.mask((c >= 60) & (c <= 72), 'Mining')
    out = out.mask((c >= 81) & (c <= 292), 'Manufacturing')
    out = out.mask((c >= 301) & (c <= 302), 'Construction')
    out = out.mask((c >= 310) & (c <= 430), 'Services')
    return out


def _yn_bool(series, yes=1, no=2):
    """Map a 1=Oui / 2=Non survey item to nullable boolean (other codes,
    e.g. 9 'no answer', -> NA)."""
    s = pd.to_numeric(series, errors='coerce')
    out = pd.Series(pd.NA, index=s.index, dtype='boolean')
    out = out.mask(s == yes, True)
    out = out.mask(s == no, False)
    return out


def people_last7days_ehcvm(s04, s01, t, pid_col='s01q00a', age_col='age'):
    """Build people_last7days for one EHCVM wave (2018-19 / 2021-22).

    EHCVM's 7-day labor module (s04) records only the three participation
    DUMMIES in an ECVMA-comparable form:
      s04q06 -> farm_work (worked >=1h on own farm/garden/livestock/fishing)
      s04q07 -> SOB_work  (worked >=1h for own account / own business)
      s04q08 -> wage_work (worked >=1h for an employer / the State / others)
    The module records HOURS only for UNPAID domestic tasks (q01-05), and the
    industry only as 12-month occupation codes (not the WB 7-day section
    ranges), so farm_hrs / SB_hrs / wage_hrs and Industry are left NA (the
    _finish tail fills them).  working_age = roster Age >= 6; Age (`age_col`)
    is merged from the s01 roster on (grappe, menage, `pid_col`) — the same
    person key household_roster uses.  pid = `pid_col`.

    The person key differs by wave: 2018-19 uses ``s01q00a``; 2021-22 uses
    ``membres__id`` (matching each wave's household_roster pid).  Returns the
    (i, pid, farm_work, SOB_work, wage_work, working_age) frame ready for
    _finish_people_last7days.

    AGE: the caller adds `age_col` to s01, the age household_roster serves (each
    wave's mapping.roster_age), so the flag and the roster cannot disagree.
    working_age is the existing Age >= 6 flag, not the EHCVM Section 4A
    eligibility rule (GH #1927)."""
    key = ['grappe', 'menage', pid_col]
    merged = s04[key + ['s04q06', 's04q07', 's04q08']].merge(
        s01[key + [age_col]], on=key, how='left')

    hh = merged.apply(lambda r: i(pd.Series([r['grappe'], r['menage']],
                                            index=['grappe', 'menage'])),
                      axis=1)
    pid = merged[pid_col].apply(tools.format_id)

    age = pd.to_numeric(merged[age_col], errors='coerce')
    working_age = (age >= 6)
    # Keep working_age NA where age is entirely unknown (rather than False).
    working_age = working_age.where(age.notna(), pd.NA)

    df = pd.DataFrame({
        'i': hh.values,
        'pid': pid.values,
        'farm_work': _yn_bool(merged['s04q06']).values,
        'SOB_work': _yn_bool(merged['s04q07']).values,
        'wage_work': _yn_bool(merged['s04q08']).values,
        'working_age': working_age.values,
    })
    return df


# Value labels that declare a code to be MISSING rather than a quantity.
# ECVMA spells it "manquant" (2011-12, lower case) / "Manquant" (2014-15).
# Kept deliberately TIGHT: this list must only ever hold labels that mean
# "no answer", never a substantive category.  GH #877.
_MISSING_VALUE_LABELS = {'manquant', 'missing'}


def _num_no_declared_missing(src, col, value_labels):
    """`src[col]` as a number, with the survey's OWN declared missing code NA.

    The ms04 time-use variables are read with ``convert_categoricals=False``
    (the rest of the module needs numbers), which hands back the raw code --
    so ``ms04q31 == 9`` arrives as nine days per week and ``ms04q56 == 99`` as
    ninety-nine hours per day.  Both are the ``manquant`` code declared in the
    file's own value labels, and multiplying them into an hours formula is how
    2011-12 came to serve 7,410 hours in a week (GH #877).

    The code is looked up PER VARIABLE from the value labels, never masked
    blanket: 610 people genuinely report ``ms04q30 == 9`` hours a day, and
    that variable's missing code is 99, not 9.  Pass ``value_labels`` from
    ``local_tools.get_categorical_mapping(<the same .dta>)``; a variable with
    no value labels (2014-15 ``MS04Q26``) is returned unmasked.
    """
    s = pd.to_numeric(src[col], errors='coerce')
    labels = None
    try:
        if col in value_labels:
            labels = dict(value_labels[col])
    except (TypeError, KeyError):
        labels = None
    if not labels:
        return s
    codes = [float(k) for k, lab in labels.items()
             if str(lab).strip().lower() in _MISSING_VALUE_LABELS]
    if not codes:
        return s
    return s.mask(s.isin(codes))


def _finish_people_last7days(df, t):
    """Common tail for the wave-level people_last7days scripts: coerce dtypes,
    guarantee the full schema column set (NA where a wave lacks a field),
    drop rows with no individual key, and build the (t, i, pid) index."""
    df = df.copy()
    df['t'] = t
    df['pid'] = df['pid'].astype('string')
    for col in ['farm_work', 'SOB_work', 'wage_work', 'working_age']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = df[col].astype('boolean')
    for col in ['farm_hrs', 'SB_hrs', 'wage_hrs']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
    if 'Industry' not in df.columns:
        df['Industry'] = pd.NA
    df['Industry'] = df['Industry'].astype('string')
    df = df[df['i'].notna() & df['pid'].notna()]
    # One row per (t, i, pid): keep the first reported line per individual
    # (the source rosters are already one-row-per-person; this guards the
    # 2014-15 m:1 labor->roster merge against any stray duplicate).
    keep = ['t', 'i', 'pid', 'farm_work', 'SOB_work', 'wage_work',
            'farm_hrs', 'SB_hrs', 'wage_hrs', 'Industry', 'working_age']
    df = df[keep]
    # GH #637 key-soundness review (2026-07-21).  KEY SOUND for 2011-12,
    # 2018-19 and 2021-22 -- 25,125 / 35,406 / 44,320 rows, ZERO duplicates,
    # this collapse is a no-op.
    #
    # 2014-15 was KEY BROKEN until GH #679 (2026-09-24).  ECVMA2 identifies a
    # household by (GRAPPE, MENAGE, EXTENSION); `i` used to be built from
    # (GRAPPE, MENAGE) only, so the 59 households that share a
    # (GRAPPE, MENAGE) with another (EXTENSION 2 = split-off, or 1 = moved)
    # had no `i` of their own and their members' line numbers collided with
    # the other household's -- 420 rows in 210 (t, i, pid) groups, EXTENSION
    # differing in 210 of 210, and `.first()` merging each pair into one
    # person who was never enumerated (GRAPPE 2, MENAGE 1, line 1: a 56-year-
    # old in extension 0 and a 29-year-old in extension 2).  Every 2014-15
    # table now keys on all three columns (2014-15/_/data_info.yml and the
    # five wave scripts), and panel_ids.py links extensions 0 and 1 -- not the
    # split-offs -- to the 2011-12 parent.  With the full key the
    # (t, i, pid) index is unique in every wave and this collapse is a no-op
    # everywhere; it stays as a guard against a stray duplicate in the
    # 2014-15 m:1 labor->roster merge.
    df = (df.groupby(['t', 'i', 'pid'], dropna=False, as_index=False).first())
    df = df.set_index(['t', 'i', 'pid'])
    return df


# ---------------------------------------------------------------------------
# community_prices (GAP C — item-level community/market food prices)
# ---------------------------------------------------------------------------
#
# One row per REPORTED (cluster/EA × food item × unit) surveyed price from the
# ECVMA *community* price questionnaire (section CS07).  This is the OURS-ONLY
# parity arm (GAP_RANKING.org GAP C): the WB panel surveys no community prices
# — their crop_price_EA is an HH-median imputation, programs.do:31-89 — so this
# is a surveyed price we record where they only impute.  REPORTED values only:
# any median / mean across clusters, or a community->household price join, is a
# TRANSFORMATION over these rows, never a column here.
#
# GRAIN = (t, v, j, u, variety, visit, obs) -- one row per SURVEY-RECORDED
# price (GH #840).  This is a CLUSTER-level feature: `v` is the community
# questionnaire's `grappe` (EA), formatted into the SAME v keyspace as
# sample() (`v: grappe`/`v: GRAPPE` there), so community_prices.v == sample().v
# for the same cluster and the surveyed price joins households.  There is NO
# household `i`, so _join_v_from_sample does not apply and `v` IS declared in
# the index (not framework-joined).  `j` is on the SHARED harmonize_food
# Preferred Labels (so a priced food joins food_acquired consumption and the
# GAP-1 crop_production harvest); `u` on the shared `u` table.
#   variety -- the cs07q02 variety CODE as a string ('7011' = product 701,
#              variety 1).  CS07 prices 90 varieties of 45 products, and the
#              variety often carries the unit basis ("mais blanc vendu en sac
#              de 100 kg" vs "mais blanc vendu a la tia").  The code, not the
#              label: the codes are identical in all four files while the
#              labels change case (2011-12 p1 vs p2) and drop their product
#              prefix (2014-15).  The file's own label is `Description`.
#   visit   -- the field passage, 1 or 2 in each ECVMA wave.
#   obs     -- the CS07 observation slot 1-3 (the form's 1st/2nd/3rd
#              relevé).  Two files contain known duplicate entries.
#              2011-12 passage 2 ships 150 of its 232 grappes twice.
#              2014-15 passage 1 has two forms agreeing on the obs-1 Price
#              of all 67 varieties both price.  The FIRST entry is served
#              (GH #1087, ruling @ligon 2026-11-04).  A second entry's slot
#              that repeats a first-entry row is a copy; the 30 that repeat
#              nothing are not served, and the first entry's rows of that
#              record carry `second_entry_disagrees` = True.  See
#              derive_cs07_first_entry. In 2014-15 passage 2, two forms
#              of uncertain relationship both stay, the second with obs
#              4-6 (#2335).  2018-19 s05 is a different mechanism
#              and keeps obs 3 / 4.
# Within a first entry nothing is selected.  Until GH #840 one row per
# (t, v, j, u) was kept -- post-harvest passage first, then questionnaire order
# -- and this comment's own `obs` sentence below was not true of the code.
#
# WAVE COVERAGE: three of the four waves carry a GRAPPE-level community price
# module -- the two ECVMA waves (CS07) and EHCVM 2018-19 (section 5 of the
# community questionnaire, s05_co_ner2018.dta; wired by GH #823).  2021-22's
# community questionnaire stops at s04_co, and its only price files are
# ehcvm_prix_ner2021 (region × milieu × point_de_vente, NO grappe -- not the EA
# grain) and ehcvm_nsu (a region/strata p50/mu MEDIAN -- a forbidden
# imputation), so 2021-22 has no wave script and is absent, NOT faked.  (This
# comment used to say 2018-19 "ships no community price file at all"; it does,
# and 2018-19 ships no ehcvm_prix / ehcvm_nsu file.)
#
# Community-price instrument by wave:
#   2011-12  ECVMA CS07: ecvmacoms07_p1 (passage 1) + ecvmacoms07_p2 (passage 2).
#            grappe; cs07q01 item; THREE (price, qty, unit) triples:
#            (cs07q03, cs07q04, cs07q05), (cs07q06, cs07q07, cs07q08),
#            (cs07q09, cs07q10, cs07q11).  Unit is a STRING column per triple.
#   2014-15  ECVMA CS07: comprixcs07 and COMPRIXC07P2. Each form records
#            grappe, the cs07q01 item and ONE unit column
#            cs07q03 shared by THREE (price, qty) pairs: (cs07q04, cs07q05),
#            (cs07q06, cs07q07), (cs07q08, cs07q09).
#   2018-19  EHCVM s05: s05_co_ner2018.  One row per (grappe, s05q01 product,
#            s05q02 unit-size) with TWO price readings, s05q03 "Relevé 1 Prix"
#            and s05q04 "Relevé 2 Prix" -> obs 1 / 2, and NO quantity: the
#            Niger CAPI price questionnaire prices ONE item of the selected
#            unit-size (Quantity = 1 is the registered derivation
#            Niger::community_prices::one-item-per-price).  No variety field
#            (variety = the canonical 'unknown_variety'); visit = vague.  See
#            _s05_code_maps / _s05_community_prices below.
# The CS07 files load convert_categoricals=True so the item / unit labels
# arrive as the strings harmonize_food / u key on; s05 is joined to the
# household food module BY CODE instead (see _s05_code_maps).
#
# COLUMNS (reported, item-level):
#   Price    — the surveyed price the enumerator recorded for `Quantity` units
#              of the item in unit `u` in that cluster (CFA francs).  The
#              instrument records up to three price observations per
#              variety on a questionnaire. Each is kept as its own row (the within-
#              cluster observation index is carried as `obs` so the rows do not
#              collapse).  NOT averaged — an across-observation mean is a
#              transformation.
#   Quantity — the measured quantity that Price was recorded for, in unit `u`
#              (e.g. Price=11000 for Quantity=50, u='Sac de 50 kg').  This is
#              the native price-per-quantity basis the survey gives; the per-kg
#              unit value Price/Quantity (×kg-factor) is a transformation.
# A price of 0 / sentinel (9999 / 99999), and rows whose unit is the
# 'produit absent' / 'manquant' missing-marker, carry no surveyed price and are
# dropped.  `obs` keeps the multiple within-cluster observations as
# distinct rows without summing.
#   second_entry_disagrees -- CS07 only: True on a first-entry row whose record
#              has a second entry that disagrees (GH #1087). NA on 2018-19
#              s05 and both forms of uncertain status in 2014-15 passage 2.


def _community_prices_maps(dirs=None):
    """Load the harmonize_food (item -> j Preferred Label) and u (unit ->
    Preferred Label) string maps, keyed on Original Label — exactly the two
    shared label tables crop_production / food_acquired use, so a priced food
    joins consumed food and harvested crop on (j, u).

    ``dirs`` defaults to the cwd-relative wave/country rungs a wave script
    sees; a caller running elsewhere (a registry ``inputs`` callable) passes
    the absolute wave and country ``_/`` directories instead."""
    kw = {} if dirs is None else {'dirs': [str(d) for d in dirs]}
    item_map = tools._get_packaged_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        **kw, **{'Preferred Label': 'Preferred Label'})
    unit_map = tools._get_packaged_categorical_mapping(
        tablename='u', idxvars='Original Label',
        **kw, **{'Preferred Label': 'Preferred Label'})
    return item_map, unit_map


def _item_labels(item_series, item_map):
    """Map a community-price item column (string labels from
    convert_categoricals=True) through harmonize_food (keyed on Original
    Label).  Unmapped labels pass through unchanged (kept visible, flagged by
    the sanity checker)."""
    lab = item_series.astype('string')
    return lab.map(lambda x: item_map.get(x, x) if pd.notna(x) else pd.NA).astype('string')


# CS07 price/quantity missing codes (GH #1088: 9999, 99999, 9999.9 /
# 9999.900390625) live in Niger/_/missing_codes.yml and are decoded at the
# source read by get_dataframe (GH #2219).  _community_price_slots enforces
# only the positivity rule (Price > 0, Quantity > 0).
# Unit Preferred Labels that mark the product as absent / missing in the
# cluster — these rows carry no surveyed price and are dropped.
#
# This set keys on the Preferred Label the `u` table produces, so it MOVED with
# the `Manquant` -> `Unknown` retirement (GH #842): leaving it spelled
# `Manquant` would have silently stopped dropping CS07's 'produit absent' rows.
#
# NOTE, recorded because the two meanings are genuinely conflated HERE and only
# here: in the CS07 unit list the missing-unit marker and the product-absent
# marker are the same kind of answer ('manquant' / 'produit absent'), and both
# now resolve to `Unknown`.  Everywhere else in Niger `Unknown` means only
# "amount reported, unit not recorded".  See CONTENTS.org "The `u` sentinel".
_COMMUNITY_MISSING_UNITS = {U_NA}

# Every served column of a community_prices row except the manufactured `obs`
# (`slot` stands in for the form's own slot): the content-equality key of
# _community_price_triples' duplicate-entry drop.
_COMMUNITY_PRICE_CONTENT = ['v', 'j', 'u', 'variety', 'visit', 'slot',
                            'Price', 'Quantity', 'Description']

# CS07 varieties whose `j` is set by VARIETY CODE, overriding the cs07q01
# product label (GH #1090).  HARMONISATION CHOICE, ruled by @ligon 2026-11-03,
# not instrument evidence.  CS07 product "Riz" (cs07q01) maps through
# harmonize_food to `Autre Riz local` for BOTH its varieties, which served
# imported rice as local:
#   7031 "Riz thailandais vendu en vrac au kilo" -> `Riz importé non parfumé`,
#        the household EHCVM label for imported non-scented rice (96-99% of
#        household imported-rice rows: 3,646 of 3,719 in 2018-19, 5,064 of
#        5,095 in 2021-22).  The variety label does not say scented or not;
#        non-scented is the choice, so the price joins the modal household
#        imported-rice item on (j, u).
#   7032 "Riz local vendu en vrac au kilo" keeps `Autre Riz local` (no entry
#        here): the label does not decide Riz du Niger versus Autre Riz local.
# Keyed on the cs07q02 CODE, which is identical in all four CS07 files (the
# labels are not).  `variety` and `Description` are unchanged.
#
# Pepper, palm oil and bread (maintainer ruling, 2026-12-24): the household form
# of these waves has ONE item for what EHCVM later splits, so both varieties take
# the wave's food name (table `ecvma_food`) and join food_acquired on `j`.
# harmonize_food would give the narrower EHCVM names (`Piment frais`, `Huile de
# palme rouge`, `Pain traditionnel`), which 2018-19 keeps.
_CS07_VARIETY_J = {
    '7031': 'Riz importé non parfumé',
    '7111': 'Pain', '7112': 'Pain',                      # baguette, local bread
    '7461': 'Piment', '7462': 'Piment',                  # fresh, dried
    '7791': 'Huile de palme', '7792': 'Huile de palme',  # refined, unrefined
}


#: The (price, quantity, unit) columns of each CS07 observation slot.  2011-12
#: gives each slot its own unit column; 2014-15 shares one across the three.
CS07_TRIPLES = {
    '2011-12': (('cs07q03', 'cs07q04', 'cs07q05'),
                ('cs07q06', 'cs07q07', 'cs07q08'),
                ('cs07q09', 'cs07q10', 'cs07q11')),
    '2014-15': (('cs07q04', 'cs07q05', 'cs07q03'),
                ('cs07q06', 'cs07q07', 'cs07q03'),
                ('cs07q08', 'cs07q09', 'cs07q03')),
}
#: CS07 files (under each wave's ``Data/``) reviewed for double entry (#1087).
#: Read by the registry ``inputs`` callable below; the wave scripts keep their
#: own literal paths, which is how the content hash finds the DVC sidecars.
_CS07_FILES = {
    '2011-12': (('NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta', 1),
                ('NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta', 2)),
    '2014-15': (('NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta', 1),),
}
# COMPRIXC07P2 has no established duplicate entries. Keep it outside
# _CS07_FILES, the set reviewed under the #1087 deletion rule.
_CS07_2014_P2 = 'NER_2014_ECVMA-II_v02_M_STATA8/COMPRIXC07P2.dta'
#: Column on the served CS07 rows, GH #1087.  See derive_cs07_first_entry.
SECOND_ENTRY_FLAG = 'second_entry_disagrees'


def _community_price_slots(df, item_map, unit_map, triples, passage=1,
                           codes=None):
    """Reshape a wide CS07 community-price frame into one long row per recorded
    price of every record, first entry and second, under the two lossless drops
    below.  Columns: ``v, j, u, variety, visit, obs, Description, Price,
    Quantity`` plus the bookkeeping ``rank`` (0 for a record's first entry),
    ``slot`` and ``source_row`` (zero-based row of the file as read).

    `triples` is a list of (price_col, qty_col, unit_col) -- the unit_col may be
    a single shared column repeated across triples (2014-15) or per-triple
    (2011-12).  The instrument records up to three within-questionnaire price
    observations; the k-th triple is observation slot `obs = k`.  `codes` is
    the SAME file read with convert_categoricals=False (same rows, same
    order): it supplies the cs07q02 variety CODE, and it is what the exact-
    duplicate test runs on.  `v` is the grappe formatted into the sample()
    keyspace; `j` via harmonize_food; `u` via the u table; `visit` is
    `passage` (the field visit: 1 = post-planting, 2 = post-harvest).

    Two files contain duplicate entries of a questionnaire (GH #840,
    red team r1). For 2014-15 passage 2, call this separately by form
    ordinal via _cs07_2014_visit2 so both questionnaires survive.

    * 2011-12 passage 2 (ecvmacoms07_p2) ships 150 of its 232 grappes as two
      contiguous 90-row blocks.  13,478 of the second block's 13,500 rows are
      byte-identical to the first; the other 22 differ in one to nine cells
      (a unit code 2 vs 7, a 0 vs 1 quantity, a 9999 sentinel on one side, a
      reading entered one slot over, a `cs07q02l` label).
    * 2014-15 passage 1 also has two questionnaires in one community. They
      agree on the obs-1 Price of all 67 varieties both price, on the obs-1
      Quantity of 63 and on the unit of 64.

    So two drops, both lossless, in this order:

    1. a wide row byte-identical to an earlier one (the 13,478) is dropped
       BEFORE the melt -- that is what keeps `rank` (below) a count of
       distinct records;
    2. AFTER the melt and the no-price filters, a row identical in EVERY
       served column to a row already served -- (v, j, u, variety, visit,
       slot, Price, Quantity, Description); only the manufactured `obs`
       differs -- is dropped.  This is the step byte-identity cannot do:
       `numquest` (grappe 212) and a re-keyed label (2011-12 grappe 52) make
       the wide rows differ while every price they carry is a repeat.  134
       rows go here (2011-12 17, 2014-15 117).  It is the #323 lossless
       de-dup class, not a selection: the dropped row is a copy, and which
       copy keeps the lower `obs` is fixed (the first record's).

    What remains with ``rank > 0`` is the 30 slots that repeat NO first-entry
    row.  derive_cs07_first_entry decides what happens to them (GH #1087).

    Rows with no usable price (NA / 0 / sentinel) or a missing-marker unit are
    dropped here so they never reach the index."""
    if codes is None:
        raise ValueError("_community_price_slots: pass `codes`, the same CS07 "
                         "file read with convert_categoricals=False (GH #840)")
    if len(codes) != len(df):
        raise ValueError("_community_price_slots: `codes` and `df` differ in "
                         "length; they must be the same file in the same order")
    df = df.reset_index(drop=True)
    codes = codes.reset_index(drop=True)
    keep = ~codes.duplicated(keep='first')
    df, codes = df[keep], codes[keep]

    # Rank of a record among the file's records for its (grappe, variety):
    # 0 for the first, 1 for a second questionnaire / re-entry, ...
    order = (codes.sort_values('numquest', kind='stable').index
             if 'numquest' in codes.columns else codes.index)
    rank = (codes.loc[order].groupby(['grappe', 'cs07q02'], dropna=False)
                 .cumcount().reindex(codes.index))

    v = df['grappe'].apply(tools.format_id).astype('string')
    j = _item_labels(df['cs07q01'].astype(str).str.strip(), item_map)
    variety = pd.to_numeric(codes['cs07q02']).astype('Int64').astype('string')
    # A variety-code override wins over the product label (GH #1090).
    j = variety.map(_CS07_VARIETY_J).astype('string').fillna(j)
    description = df['cs07q02'].astype('string').str.strip()
    pieces = []
    for slot, (pcol, qcol, ucol) in enumerate(triples, start=1):
        price = pd.to_numeric(df[pcol], errors='coerce').astype('Float64')
        qty = pd.to_numeric(df[qcol], errors='coerce').astype('Float64')
        # Missing codes (9999 / 9999.9 / 9999.900390625 / 99999, GH #1088) are
        # decoded at the source read via Niger/_/missing_codes.yml (GH #2219).
        # Keep only strictly positive quantities; non-positive values are not a
        # measured basis (the surveyed Price row is still kept).
        qty = qty.where(qty > 0, pd.NA)
        u = _unit_labels(df[ucol].astype(str).str.strip(), unit_map)
        piece = pd.DataFrame({
            'v': v.values, 'j': j.values, 'u': u.values,
            'variety': variety.values, 'visit': passage,
            'obs': (slot + 3 * rank).values, 'slot': slot, 'rank': rank.values,
            'source_row': df.index.values,
            'Description': description.values,
            'Price': price.values, 'Quantity': qty.values,
        })
        pieces.append(piece)
    out = pd.concat(pieces, ignore_index=True)
    # Drop rows with no surveyed price (sentinels decoded at the source read).
    out = out[out['Price'].notna() & (out['Price'] > 0)]
    out = out[~out['u'].isin(_COMMUNITY_MISSING_UNITS)]
    # A second record's slot that repeats a served row in every served column
    # is a duplicate entry, not an observation (docstring, step 2).  After the
    # price filters, so a second record that prices a slot the first left
    # empty is kept.  Lowest `obs` first: the first record's row is the one
    # that stays.
    out = (out.sort_values('obs', kind='stable')
              .drop_duplicates(_COMMUNITY_PRICE_CONTENT, keep='first')
              .sort_index())
    return out


def derive_cs07_first_entry(slots):
    """Serve a CS07 record's FIRST entry, and say where a second one disagrees.

    Registered as ``Niger::community_prices::first-entry-of-duplicate``, a
    deletion entry (``rows: 0``): the rows it removes have nowhere to carry a
    key, so the registry is their disclosure and
    ``Country.derivation_inputs(key)`` returns them.  Ruling @ligon 2026-11-04
    (GH #1087): the second entries are duplicate entries of one questionnaire
    (see _community_price_slots), so a slot of one is not a further reading.

    *slots* is the frame _community_price_slots returns.  THE RULE: every row of
    ``rank`` 0 is served as ``obs = slot``, no row of a higher rank is served,
    and :data:`SECOND_ENTRY_FLAG` is True on every served row of a (grappe,
    variety, passage) with a higher-rank row left, False on every other.

    It is a property of the RECORD, because "a disagreeing second entry exists"
    is: it does not say which slot disagrees, and a flagged row's own slot may
    agree with the second entry.  ``derivation_inputs`` has the slot.  Measured
    (held files): 30 slots leave (2011-12 15, 2014-15 15), 23 records.  One
    record has no first-entry row to carry the flag: 2011-12 passage 2, variety
    7311, whose first entry holds the 99999 sentinel and whose second holds a
    price.  That price is the record's only one and is no longer served.

    THE FLAG IS ONE-DIRECTIONAL, and this is a known blind spot.  It sees a second
    entry that prices a slot differently, not one that blanks it: a 0 or a sentinel
    never reaches *slots*.  In the held files 5 served slots have a second entry at
    0 (4) or at a sentinel (1), and 3 of them sit in 2 records that nothing else
    flags, so those stay False.  Disclosed, not extended: a blanked slot offers no
    competing reading, and the first entry's price is served either way.
    """
    key = ['v', 'variety', 'visit']
    second = pd.MultiIndex.from_frame(slots.loc[slots['rank'] > 0, key])
    out = slots[slots['rank'] == 0].copy()
    out['obs'] = out['slot']
    out[SECOND_ENTRY_FLAG] = pd.array(
        pd.MultiIndex.from_frame(out[key]).isin(second), dtype='boolean')
    return out.drop(columns=['rank', 'slot', 'source_row'])


def _community_price_triples(df, item_map, unit_map, triples, passage=1,
                             codes=None):
    """Long (v, j, u, variety, visit, obs, Description, Price, Quantity,
    second_entry_disagrees) rows of a wide CS07 frame, one per recorded price of
    each record's first entry: _community_price_slots, then
    derive_cs07_first_entry.  This selection is deliberately HERE and not in
    _finish_community_prices: that tail is the builder GH #840 says selects
    nothing, and a test greps it for `drop_duplicates`."""
    return derive_cs07_first_entry(_community_price_slots(
        df, item_map, unit_map, triples, passage=passage, codes=codes))


def _cs07_2014_visit2(labels, codes, item_map, unit_map):
    """Serve both questionnaires where re-entry is uncertain (#2335).

    Number the complete forms within each community before dropping empty
    prices. Each form owns its three slots, even if another form has exactly
    the same answers. The ordinal says nothing about interview chronology.
    """
    codes = codes.reset_index(drop=True).rename(columns=str.lower)
    labels = labels.reset_index(drop=True).rename(columns=str.lower)
    key = ['grappe', 'numquest', 'cs07q02']
    if (len(codes) != len(labels) or codes[key].isna().any().any()
            or codes.duplicated(key).any() or not codes['passage'].eq(2).fillna(False).all()):
        raise ValueError('2014-15 CS07 visit 2 needs one line per community, form and variety')

    # Only this file capitalizes the initial letter of the beef label.
    item_map = {**item_map, 'Viande de boeuf': item_map['viande de boeuf']}
    forms = codes.groupby('grappe')['numquest']
    ordinal = forms.rank(method='dense').astype('int64') - 1
    repeated = forms.transform('nunique').gt(1)
    frames = []
    for rank, group in codes.groupby(ordinal):
        # Within this slice each (community, variety) occurs once. The
        # ordinary CS07 expansion applies the same unit and missing rules.
        part = _community_price_slots(labels.loc[group.index], item_map, unit_map,
                                      CS07_TRIPLES['2014-15'], passage=2, codes=group)
        source = group.index.take(part['source_row'])
        part['source_row'] = source
        part['obs'] = part['slot'] + 3 * rank
        part[SECOND_ENTRY_FLAG] = pd.array([False] * len(part), dtype='boolean')
        part.loc[repeated.loc[source].to_numpy(), SECOND_ENTRY_FLAG] = pd.NA
        frames.append(part.drop(columns=['rank', 'slot']))
    return pd.concat(frames, ignore_index=True)


def _cs07_source_slots(wave):
    """Read the CS07 grids subject to the #1087 first-entry rule.

    Called from ``derivation_inputs`` inside ``missing_codes.native()``: yield
    the raw ``codes`` frame unchanged so returned inputs carry stored values,
    while decoding copies for ``_community_price_slots`` so slot selection
    matches the build (GH #2219).
    """
    from lsms_library import missing_codes
    from lsms_library.paths import countries_root
    root = countries_root() / 'Niger'
    item_map, unit_map = _community_prices_maps(dirs=[root / wave / '_', root / '_'])
    for name, passage in _CS07_FILES[wave]:
        rel = f'{wave}/Data/{name}'
        src = str(root / rel)
        labels = tools.get_dataframe(src, convert_categoricals=True)
        codes = tools.get_dataframe(src, convert_categoricals=False).reset_index(drop=True)
        labels_dec, _, _ = missing_codes.decode(labels, 'Niger', rel)
        codes_dec, _, _ = missing_codes.decode(codes, 'Niger', rel)
        slots = _community_price_slots(labels_dec, item_map, unit_map,
                                       CS07_TRIPLES[wave], passage=passage,
                                       codes=codes_dec)
        yield codes, slots


def inputs_cs07_second_entries(wave):
    """The registry ``inputs`` callable of first-entry-of-duplicate: one row per
    slot derive_cs07_first_entry does not serve, keyed ``(t, v, variety, visit,
    slot)``.  The columns are the second entry's whole source row, under its own
    variable names, so a slot's price, quantity and unit are in the
    :data:`CS07_TRIPLES` columns of ``slot``; ``source_row`` is its zero-based
    row in the file (2011-12 passage 2's two blocks share one ``numquest``)."""
    frames = []
    for codes, slots in _cs07_source_slots(wave):
        slots = slots[slots['rank'] > 0]
        frame = codes.loc[slots['source_row'].values].reset_index(drop=True)
        frame = frame.assign(t=wave, v=slots['v'].values,
                             variety=slots['variety'].values,
                             visit=slots['visit'].values,
                             slot=slots['slot'].values,
                             source_row=slots['source_row'].values)
        frames.append(frame)
    return pd.concat(frames, ignore_index=True).set_index(
        ['t', 'v', 'variety', 'visit', 'slot'])


CS07_INFERRED_GRAMS = 'Niger::community_prices::inferred-grams'
# GH #2335. The ten CS07 variety codes whose forms specify sale by the kilo.
# Labels change across waves. A sack labelled "100 kg" is a different variety.
_CS07_BY_KILO = {'7031', '7032', '7042', '7661', '7662', '7664', '7681', '7691', '7702', '7931'}
_CS07_GRAMS_SHA256 = {
    '2011-12': '1bc5931307b50bc853d9880ff3b62d2a97eb05d708d4e2ef91b7088f3bbbf4b9',
    '2014-15': '2c72fcbb95238fabca2fe92dc3ca971a4c15c03b52f61817650c6ec6f6125585',
    '2014-15/P2': '2a79910c2bac872824c6c79b4b1e6c1cee1664f639fbb2dec5f7584192466299',
}


def _cs07_reviewed_grams(first, wave):
    """Check the 2011–12 wave or either complete 2014–15 visit (#2335)."""
    kg = first['u'].eq('Kg')
    q = first['Quantity']
    price = first['Price']
    # The price evidence is specific to the variety and the visit. A group
    # without a reported one-kilogram price cannot supply it. Exclude 999
    # explicitly because derivation_inputs also sees the codes masked by #2161.
    peers = price.where(kg & q.eq(1)).groupby([first['visit'], first['variety']])
    selected = (kg & first['variety'].isin(_CS07_BY_KILO)
                & q.between(500, 2000) & q.ne(999)
                & price.between(peers.transform('min'), peers.transform('max'))).fillna(False)
    # The diagnostic alone never authorizes a change. Check the slot keys,
    # quoted weights and prices against the separately approved sets.
    columns = ['v', 'variety', 'visit', 'obs', 'Price', 'Quantity']
    reviewed = first.loc[selected, columns]
    scope, count = wave, 20
    if wave == '2014-15' and first['visit'].eq(2).all():
        scope, count = '2014-15/P2', 43
        # Every selected quote has both an exact one-kg price in another
        # community and a gram quote within 10% on both measured amounts.
        for row in reviewed.itertuples():
            same = first['variety'].eq(row.variety)
            one = kg & q.eq(1) & price.eq(row.Price) & first['v'].ne(row.v)
            gram = (first['u'].eq('Gramme')
                    & q.between(.9 * row.Quantity, 1.1 * row.Quantity)
                    & price.between(.9 * row.Price, 1.1 * row.Price))
            if not (same & one).any() or not (same & gram).any():
                raise AssertionError('CS07 visit 2 lost a comparison for inferred grams (GH #2335)')
    if (len(reviewed) != count or first.loc[selected, SECOND_ENTRY_FLAG].fillna(True).any()
            or _reviewed_answers_digest(reviewed, scope) != _CS07_GRAMS_SHA256[scope]):
        raise AssertionError(f'community_prices {wave}: the reviewed CS07 readings changed. '
                             'Review their units before applying the gram correction (GH #2335).')
    return selected


def derive_cs07_inferred_grams(first, wave):
    """Serve the reviewed CS07 weights as grams, retaining the quoted numbers.

    Pass all 2011-12 observations after the #1087 comparison or one
    complete 2014-15 visit. One 2014-15 unit covers three slots. Only a reviewed slot
    changes unit, even when the other two slots also report a price.
    """
    selected = _cs07_reviewed_grams(first, wave)
    out = first.copy()
    out.loc[selected, 'u'] = 'Gramme'
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out.loc[selected, 'Derivation'] = CS07_INFERRED_GRAMS
    return out


# Public CS07 variety codes and preferred labels for full-tiya cereals.
CS07_TIYA_CEREALS = {
    '7013': 'Maïs en grain', '7014': 'Maïs en grain',
    '7022': 'Mil', '7053': 'Sorgho', '7054': 'Sorgho',
}
CS07_TIYA_KG = 'Niger::community_prices::full-tiya-kilograms'
CS07_TIYA_BOWL = 'Niger::community_prices::full-tiya-bowl'
CS07_TIYA_WITHHELD = 'Niger::community_prices::full-tiya-weight-withheld'
_CS07_TIYA_SHA256 = '658ee237c404ef697325601b825f58a54c67e5610e10480aac504ea8d304a560'


def _cs07_tiya_keys(quotes):
    """Identify the approved set across both 2014–15 visits (GH #2636).

    A small positive gram reading is only a candidate. Bind the complete set
    of slot keys, prices and quantities, as in #2335. Refuse changed evidence
    rather than infer a new unit from the threshold.
    """
    selected = (quotes['u'].eq('Gramme') & quotes['variety'].isin(CS07_TIYA_CEREALS)
                & quotes['Price'].gt(0) & quotes['Quantity'].gt(0)
                & quotes['Quantity'].lt(100)).fillna(False)
    key = ['v', 'variety', 'visit', 'obs']
    reviewed = quotes.loc[selected]
    # Q01 supplies the Preferred product before any caller's label override.
    # Q02 alone cannot prove it. A missing product would disappear in
    # _finish_community_prices but still be selected by derivation_inputs.
    product = reviewed['variety'].map(CS07_TIYA_CEREALS).astype('string')
    if (len(reviewed) != 8 or reviewed[SECOND_ENTRY_FLAG].fillna(True).any()
            or 'j' not in reviewed
            or not reviewed['j'].astype('string').eq(product).fillna(False).all()
            or ('t' in quotes and not quotes['t'].eq('2014-15').fillna(False).all())
            or not reviewed['visit'].isin([1, 2]).all()
            or ('Derivation' in reviewed and reviewed['Derivation'].notna().any())
            or quotes.duplicated(key, keep=False)[selected].any()
            or not reviewed['v'].astype('string').str.fullmatch(r'[1-9][0-9]*', na=False).all()
            or _reviewed_answers_digest(reviewed[key + ['Price', 'Quantity']],
                                         'Niger/2014-15/CS07/GH2636') != _CS07_TIYA_SHA256):
        raise AssertionError('Review the changed CS07 cereal readings before applying GH #2636.')
    keys = pd.Series(pd.NA, index=quotes.index, dtype='string')
    second = selected & quotes['visit'].eq(2)
    maize = quotes['variety'].map(CS07_TIYA_CEREALS).eq('Maïs en grain')
    keys.loc[second & ~maize] = CS07_TIYA_KG
    keys.loc[second & maize] = CS07_TIYA_BOWL
    keys.loc[selected & quotes['visit'].eq(1)] = CS07_TIYA_WITHHELD
    return keys


def derive_cs07_tiya_weights(quotes, wave):
    """Apply #2636 per slot after #1087, form numbering and #2335.

    The quoted number stands for kilograms or a whole bowl in visit 2.
    The visit-1 quote has no defensible weight. Preserve its price and
    recorded unit, and expose the original quantity separately.
    """
    out = quotes.copy()
    if wave != '2014-15':
        return out
    keys = _cs07_tiya_keys(out)
    kg = keys.eq(CS07_TIYA_KG).fillna(False)
    bowl = keys.eq(CS07_TIYA_BOWL).fillna(False)
    unknown = keys.eq(CS07_TIYA_WITHHELD).fillna(False)
    # Both visit-2 corrections replace the file's own Gramme label.
    out['u_native'] = out['u'].where(kg | bowl).astype('string')
    out['Quantity_native'] = out['Quantity'].where(unknown).astype('Float64')
    out.loc[kg, 'u'] = 'Kg'
    out.loc[bowl, 'u'] = 'Tiya'
    out.loc[unknown, 'Quantity'] = pd.NA
    out.loc[keys.notna(), 'Derivation'] = keys[keys.notna()]
    return out


def _cs07_source_observations(wave):
    """Recover native inputs with slot selection as in the CS07 scripts."""
    frames = []
    for codes, slots in _cs07_source_slots(wave):
        first = derive_cs07_first_entry(slots)
        first['source_row'] = slots['source_row']
        frames.append(first.join(codes, on='source_row', validate='many_to_one'))
    first = pd.concat(frames, ignore_index=True)
    if wave != '2014-15':
        yield first
        return

    from lsms_library import missing_codes
    from lsms_library.paths import countries_root
    root = countries_root() / 'Niger'
    rel = f'{wave}/Data/{_CS07_2014_P2}'
    path = str(root / rel)
    labels = tools.get_dataframe(path, convert_categoricals=True)
    codes = tools.get_dataframe(path, convert_categoricals=False).reset_index(drop=True)
    maps = _community_prices_maps(dirs=[root / wave / '_', root / '_'])
    labels_dec, _, _ = missing_codes.decode(labels, 'Niger', rel)
    codes_dec, _, _ = missing_codes.decode(codes, 'Niger', rel)
    second = _cs07_2014_visit2(labels_dec, codes_dec, *maps)
    second_inputs = second.join(codes, on='source_row', validate='many_to_one')
    # Product, variety and unit codes need nulls on the other visit.
    native_codes = ('cs07q01', 'cs07q02', 'cs07q03')
    yield first.astype({k: 'Int64' for k in native_codes})
    yield second_inputs.astype({k.upper(): 'Int64' for k in native_codes})


def inputs_cs07_inferred_grams(wave):
    """Source answers for the reviewed slots, joined by the unit-independent key.

    ``u`` gives the recorded unit in library spelling. The native price, weight
    and unit code for each ``obs`` are in its :data:`CS07_TRIPLES` columns.
    The 2014-15 second visit uses upper-case CS07Q names. Preserve the
    spelling in each file and leave the other visit's columns empty.
    """
    frames = [part.loc[_cs07_reviewed_grams(part, wave)]
              for part in _cs07_source_observations(wave)]
    reviewed = pd.concat(frames, ignore_index=True)
    return reviewed.assign(t=wave).set_index(['t', 'v', 'variety', 'visit', 'obs'])


def _inputs_cs07_tiya(wave, key):
    """Unaltered CS07 answers by original variable name, including the shared unit."""
    if wave != '2014-15':
        raise ValueError('GH #2636 applies only to 2014–15.')
    slots = pd.concat(_cs07_source_observations(wave), ignore_index=True)
    reviewed = slots.loc[_cs07_tiya_keys(slots).eq(key)].drop(columns='source_row')
    return reviewed.assign(t=wave).set_index(['t', 'v', 'variety', 'visit', 'obs'])


def inputs_cs07_tiya_kg(wave):
    return _inputs_cs07_tiya(wave, CS07_TIYA_KG)


def inputs_cs07_tiya_bowl(wave):
    return _inputs_cs07_tiya(wave, CS07_TIYA_BOWL)


def inputs_cs07_tiya_withheld(wave):
    return _inputs_cs07_tiya(wave, CS07_TIYA_WITHHELD)


COMMUNITY_PRICES_INDEX = ['t', 'v', 'j', 'u', 'variety', 'visit', 'obs']


def _finish_community_prices(df, t):
    """Common tail for the wave-level community_prices scripts: tag t, coerce
    numeric columns, drop rows missing any index key, and build the
    (t, v, j, u, variety, visit, obs) index -- one row per survey-recorded
    price.

    NO ROW IS SELECTED HERE (GH #840; @ligon 2026-10-18).  Until #840 this kept
    ONE observation per (t, v, j, u) -- post-harvest (passage 2) before
    post-planting (passage 1), then questionnaire order -- and so discarded
    other varieties, other passages and other observation slots of the same
    cell, by row order.  A duplicate key is now an error: the instrument
    records one price per (cluster, questionnaire, variety, passage, slot).
    The CS07 builder has already applied #1087 where appropriate and numbered
    both 2014-15 passage 2 forms (#2335). :data:`SECOND_ENTRY_FLAG` is
    passed through. A wave that
    does not set it (2018-19 s05, whose second records stay obs 3 / 4) carries
    NA."""
    df = df.copy()
    for col in ['Price', 'Quantity']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
    df['t'] = t
    df['v'] = df['v'].astype('string')
    df['j'] = df['j'].astype('string')
    df['u'] = df['u'].astype('string')
    df['variety'] = df['variety'].astype('string')
    df['visit'] = pd.to_numeric(df['visit']).astype('int64')
    df['obs'] = pd.to_numeric(df['obs']).astype('int64')
    df['Description'] = df['Description'].astype('string')
    if SECOND_ENTRY_FLAG not in df.columns:
        df[SECOND_ENTRY_FLAG] = pd.NA
    df[SECOND_ENTRY_FLAG] = df[SECOND_ENTRY_FLAG].astype('boolean')
    # Every index level must be non-null (the framework drops NaN-key rows).
    #
    # DELIBERATELY A DROP, NOT A `fill_missing_u` (GH #842).  Measured on the
    # raw CS07 grids: 795 price-bearing observations in 2011-12 (218 in
    # passage 1, 577 in passage 2) and 0 in 2014-15 carry a usable price with
    # NO unit column value at all.  `community_prices.Price` is defined as the
    # price for `Quantity` units of `u`, so such a row has no basis to be a
    # price OF anything -- unlike a crop line, where the reported harvest
    # Quantity is still a fact worth serving with an `Unknown` unit.
    # Revisiting it is a data decision, not a sentinel decision.  (The 795 is
    # the pre-#840 count, taken before 2011-12 p2's duplicated grappe blocks
    # were removed; it is a count of source rows, not of served rows.)
    df = df[df['v'].notna() & df['j'].notna() & df['u'].notna()]
    assert df['variety'].notna().all(), \
        f"community_prices {t}: a priced row has no cs07q02 variety code"
    dup = df.duplicated(COMMUNITY_PRICES_INDEX, keep=False)
    assert not dup.any(), (
        f"community_prices {t}: {int(dup.sum())} rows share a "
        f"{tuple(COMMUNITY_PRICES_INDEX)} key -- a broken key, not a cell to "
        "select from (GH #840)")
    # Redundant i==v level (positioned before j) so the framework's map_index
    # does not swap j->i for an i-less index; _normalize_dataframe_index then
    # drops the undeclared i, leaving the declared grain.  Mirrors the
    # Mali/Malawi/Tanzania/Ethiopia community_prices shim.
    df['i'] = df['v']
    keep = ['t', 'v', 'i', 'j', 'u', 'variety', 'visit', 'obs',
            'Price', 'Quantity', 'Description', SECOND_ENTRY_FLAG]
    keep.extend(col for col in ('Derivation', 'u_native', 'Quantity_native') if col in df)
    df = df[keep]
    df = df.set_index(['t', 'v', 'i', 'j', 'u', 'variety', 'visit', 'obs']).sort_index()
    return df


# ---------------------------------------------------------------------------
# EHCVM 2018-19 section 5 (s05_co_ner2018.dta) -- GH #823
# ---------------------------------------------------------------------------
#
# The instrument (Niger CAPI "Qx Communautaire Prix- NIGER_V1_VF", UEMOA
# regional catalogue entry 48; NOT the Excel file WB catalog 4296 ships under
# Niger's name, which is Chad's template): per market, product existence, up
# to six unit-sizes (5.02), then "5.03 Relevé 1 Prix (en FCFA)" and "5.04
# Relevé 2 Prix (en FCFA)", both integer, multiple of 5, > 0.  No quantity,
# no variety.  Measured on the held file (Niger CONTENTS.org, GH #823):
# 42,247 rows, 504 grappes, every grappe in one vague, 160 (grappe, product,
# unit-size) keys twice -- 20 byte-identical, 140 with different prices.

#: The two price readings, in form order -> obs 1, 2.
S05_PRICE_SLOTS = ('s05q03', 's05q04')
#: s05 names no variety finer than the product: the canonical sentinel
#: (lsms_library/data_info.yml, missing_level_sentinels: community_prices).
S05_VARIETY = 'unknown_variety'
#: The served columns a second record's slot must repeat to be a copy (the
#: GH #840 content-equality drop; `slot` stands in for the manufactured obs).
_S05_CONTENT = ['v', 'j', 'u', 'variety', 'visit', 'slot', 'Price',
                'Description']


def _s05_unit_label(code, hh_units, hh_sizes, unit_map, decode=lambda s: s):
    """Served ``u`` for one s05 ``releveID`` code.

    ``releveID = 10 * s07bq03b + s07bq03c``: the community unit-size code is
    the HOUSEHOLD food module's unit code with its size code (0 Taille unique,
    1 Petit, 2 Moyen, 3 Grand, 4 Quart, 5 Demi, 6 Entier) as the last digit
    (all 74 used codes; Niger CONTENTS.org).  The unit part is resolved through
    the household's own label for that unit code, by the household pipeline
    (mojibake decode, then the ``u`` table), so a size-0 code serves exactly
    the ``u`` Niger ``food_acquired`` serves (``Kg``, ``Litre``, ``Tiya``).  A
    sized code keeps its size INSIDE the label, Uganda's ``Unit (Size)`` form
    with the household's own size word: ``Tas (Petit)``, ``Tiya (Entier)``.
    Never ``Tas, petit`` -> ``Tas``: a small heap is not a heap, and no
    conversion between sizes exists.

    The size comes from the code's DIGIT, never from the s05 value label:
    releveID 1252 / 1253 are labelled ``Louche ..., grand`` / ``..., moyen``
    in the .dta, the reverse of the digit, while the CAPI instrument's own
    code list prints 1252 = moyen, 1253 = grand -- the digit agrees with the
    instrument.

    A code whose unit or size part the household label sets lack raises
    ``KeyError``: there is no honest label to serve."""
    unit_code, size_code = divmod(int(code), 10)
    base = decode(str(hh_units[unit_code]).strip()).strip()
    base = unit_map.get(base, base)
    if size_code == 0:
        return base
    size = decode(str(hh_sizes[size_code]).strip()).strip()
    return f'{base} ({size})'


def _s05_code_maps(item_codes, unit_codes, hh_categories, item_map, unit_map,
                   decode=lambda s: s):
    """``(j_by_code, u_by_code)`` for the s05 product and unit-size codes.

    Joined to the household food module BY CODE (GH #823 decision D3): the
    s05 file and s07b_me_ner2018 share the ``produitID`` code list, but not its
    strings -- s05 stores mostly clean UTF-8 (``Thé vert``; 2 of 55 product
    and 3 of 74 unit labels are mojibake, e.g. ``MÃ¢choiron``), s07b the
    double-encoded form 2018-19's ``mapping.py`` repairs (``ThÃ©``), and three s05 codes name
    a NARROWER product than the household's label for the same code (67
    ``Pastèque`` vs ``Pastèque, Melon``; 77 ``Courge/courgette`` vs
    ``Aubergine, Courge/Courgette``; 130 ``Thé vert`` vs ``Thé``).  So ``j`` is
    the household's label for the code through the household pipeline
    (``harmonize_food`` on the raw label, then the decode) -- the j Niger
    ``food_acquired`` serves -- and the s05 label is kept as ``Description``.

    ``hh_categories`` is ``get_dataframe(s07b, categories_only=True)``:
    ``{variable: {code: label}}`` for ``s07bq01``, ``s07bq03b`` and
    ``s07bq03c``.  Both maps must be one-to-one over the codes served, or two
    source keys would share a served key; that raises."""
    hh_items = {int(k): v for k, v in hh_categories['s07bq01'].items()}
    hh_units = {int(k): v for k, v in hh_categories['s07bq03b'].items()}
    hh_sizes = {int(k): v for k, v in hh_categories['s07bq03c'].items()}
    j_by_code = {}
    for code in sorted({int(c) for c in item_codes}):
        raw = str(hh_items[code]).strip()
        j_by_code[code] = str(decode(item_map.get(raw, raw))).strip()
    u_by_code = {int(c): _s05_unit_label(c, hh_units, hh_sizes, unit_map, decode)
                 for c in sorted({int(c) for c in unit_codes})}
    for name, m in (('product', j_by_code), ('unit-size', u_by_code)):
        labels = pd.Series(m)
        clash = labels[labels.duplicated(keep=False)]
        if len(clash):
            raise ValueError(f"s05 {name} codes share a served label: "
                             f"{clash.to_dict()}")
    return j_by_code, u_by_code


def _s05_community_prices(codes, labels, j_by_code, u_by_code):
    """Reshape s05_co_ner2018 into long community_prices rows -- one per
    recorded price.  Returns columns ``v, j, u, variety, visit, obs,
    Description, Price`` (no Quantity: the file records none).

    ``codes`` is the file read with ``convert_categoricals=False``, ``labels``
    the same file with labels (same rows, same order); ``labels`` supplies
    only ``Description``, the s05 product label as recorded.

    * Rows whose ``Existe`` is not 1 carry no price (none in the held file).
    * A byte-identical repeat of an earlier row (20 in the held file) is a
      copy and is dropped before ranking (the GH #840 lossless class).
    * Records sharing a (grappe, s05q01, s05q02) key are ranked in file
      order; slot ``k`` of the ``r``-th record is ``obs = k + 2 * r`` --
      s05q03 / s05q04 are obs 1 / 2, a second record's are obs 3 / 4 (the
      CS07 ``slot + 3 * rank`` convention, two slots here).  140 keys in the
      held file have a second, disagreeing record (GH #823 decision D5).
    * After the melt, a second record's slot identical in every served column
      to the first record's SAME slot is a copy and is dropped (10 in the held
      file); every other reading is served, none averaged or selected.
    * Rows with no usable price (NA / not positive) are dropped (none in the
      held file: its prices are already cleaned).

    ``v`` = format_id(grappe), the ``sample()`` keyspace; ``visit`` = vague
    (each grappe is fielded in exactly one vague); ``variety`` = the
    canonical ``unknown_variety``."""
    if len(codes) != len(labels):
        raise ValueError("_s05_community_prices: `codes` and `labels` must be "
                         "the same file in the same order")
    codes = codes.reset_index(drop=True)
    labels = labels.reset_index(drop=True)
    keep = (pd.to_numeric(codes['Existe'], errors='coerce') == 1)
    keep &= ~codes.duplicated(keep='first')
    codes, labels = codes[keep], labels[keep]
    key = ['grappe', 's05q01', 's05q02']
    rank = codes.groupby(key, sort=False).cumcount()

    v = codes['grappe'].map(tools.format_id).astype('string')
    j = codes['s05q01'].map(lambda c: j_by_code[int(c)]).astype('string')
    u = codes['s05q02'].map(lambda c: u_by_code[int(c)]).astype('string')
    visit = pd.to_numeric(codes['vague']).astype('int64')
    description = labels['s05q01'].astype('string').str.strip()
    from lsms_library.ehcvm import community_price_slots
    base = pd.DataFrame({
        'v': v.values, 'j': j.values, 'u': u.values,
        'variety': S05_VARIETY, 'visit': visit.values,
        'Description': description.values,
    }, index=codes.index)
    # Niger admits only valid positive prices. Coerce locally before the
    # shared strict expander, after raw-copy detection (ledger #1226 §§2-4).
    prices = codes[list(S05_PRICE_SLOTS)].apply(pd.to_numeric, errors='coerce')
    out = community_price_slots(base, prices, S05_PRICE_SLOTS, rank)
    # The shared helper returns one complete block per slot, in slot order.
    # Keep that slot for copy checks independently of obs and its repeat rank.
    out['slot'] = np.repeat(np.arange(1, len(S05_PRICE_SLOTS) + 1), len(base))
    out = out[out['Price'].notna() & (out['Price'] > 0)]
    out = (out.sort_values('obs', kind='stable')
              .drop_duplicates(_S05_CONTENT, keep='first')
              .sort_index())
    return out[['v', 'j', 'u', 'variety', 'visit', 'obs', 'Description', 'Price']]


def _s05_raw_inputs(decode=lambda s: s, wave='2018-19'):
    """The raw s05 answers behind every served 2018-19 community price, at
    the SOURCE-ROW grain, under their original variable names (grappe, vague,
    Existe, s05q01, s05q02, s05q03, s05q04), plus the served join keys
    ``t, v, j, u, visit`` computed by the build's own code maps.  All 42,247
    rows, the 20 byte-identical copies included: one source row is up to two
    served rows (obs 1/2, or 3/4 for a key's second record)."""
    from lsms_library.paths import countries_root
    root = countries_root() / 'Niger'
    wave_dir, country_dir = root / wave / '_', root / '_'
    src = str(root / wave / 'Data' / 's05_co_ner2018.dta')
    codes = tools.get_dataframe(src, convert_categoricals=False)
    hh_cats = tools.get_dataframe(str(root / wave / 'Data' / 's07b_me_ner2018.dta'),
                                  categories_only=True)
    item_map, unit_map = _community_prices_maps(dirs=[wave_dir, country_dir])
    j_by_code, u_by_code = _s05_code_maps(codes['s05q01'].unique(),
                                          codes['s05q02'].unique(), hh_cats,
                                          item_map, unit_map, decode)
    out = codes.copy()
    out['t'] = wave
    out['v'] = codes['grappe'].map(tools.format_id).astype('string')
    out['j'] = codes['s05q01'].map(lambda c: j_by_code[int(c)]).astype('string')
    out['u'] = codes['s05q02'].map(lambda c: u_by_code[int(c)]).astype('string')
    out['visit'] = pd.to_numeric(codes['vague']).astype('int64')
    return out.set_index(['t', 'v', 'j', 'u', 'visit'])


def interview_date(df):
    """Melt EHCVM per-visit interview start/end timestamps onto a `visit`
    index. q23/q24/q25 a/b = visit 1/2/3 start/end -> int_start/int_end[_v2/_v3].
    Delegates to local_tools.melt_visit_intervals -> 'Interview start' /
    'Interview end'; collapsing `visit` with `first` reproduces the legacy
    single-date table."""
    return tools.melt_visit_intervals(df)


def concat_wave_parquets(table, waves=None):
    """Concatenate declared wave outputs, REFUSING a missing output (GH #1123).

    The one implementation behind Niger's five country concatenators,
    ``_/{plot_inputs, crop_production, livestock, plot_labor,
    people_last7days}.py``.  Each runs with cwd ``Niger/_`` (the Makefile
    recipe and the framework's ``try_script`` fallback both run it there) and
    keeps its own ``to_parquet(p, '../var/<table>.parquet')`` call, because
    ``_resolve_data_path`` infers the destination from the calling script.

    Country/Wave metadata owns eligibility, including native scripts and YAML
    keys. A genuinely undeclared wave is skipped before output access; a
    declared missing or unreadable output fails before the caller can write
    a partial country frame. ``waves`` optionally selects registered logical
    waves for existing subset callers; country compilers discover all waves.
    See ledger 1287-niger-five-compiler-declarations, especially the retained
    Make-producer routing limitation. The historical Python fallback could
    serve 29,034 plot_inputs rows with all 13,401 of 2018-19 gone; current
    failed Make recipes are terminal under GH #1288.

    The parquet is looked up where ``to_parquet`` writes it, under
    ``data_root()`` (as ``Ethiopia/_/food_coping.py`` does), never in-tree
    (GH #803).  Only an ABSENT wave parquet is caught: a stale one left by an
    earlier successful build is read like any other.
    """
    from lsms_library import Country

    country = Country('Niger')
    pieces = []
    parcel_parts = []
    seen_physical, seen_logical = set(), set()
    for t in country.waves if waves is None else waves:
        wave = country[t]
        if table not in wave.data_scheme:
            continue
        # A native/YAML physical output may contain several logical years.
        # Preserve it whole once for distinct logical aliases, without a t
        # filter or native-row reduction (integration ledger §§3-5). Explicit
        # repetitions of the same logical wave retain legacy multiplicity.
        physical = wave.file_path.resolve()
        repeated_logical = t in seen_logical
        seen_logical.add(t)
        if physical in seen_physical and not repeated_logical:
            continue
        seen_physical.add(physical)
        fn = Path(tools.data_root('Niger')) / wave.wave_folder / '_' / f'{table}.parquet'
        if not fn.exists():
            raise FileNotFoundError(
                f'Niger {table}: wave {t} declares {table} '
                f'but its parquet was not built; refusing '
                f'to concatenate the other waves without it (GH #1123).  Run that '
                f'wave script and read its error.')
        piece = tools.get_dataframe(fn)
        pieces.append(piece)
        if table == 'plot_inputs':
            parcel_parts.append((t, piece))
    result = pd.concat(pieces)
    if table == 'plot_inputs':
        from lsms_library._parcel_operand import attach_country_build
        attach_country_build(result, parcel_parts, country=country.name, table=table, raw_households=True)
    return result
