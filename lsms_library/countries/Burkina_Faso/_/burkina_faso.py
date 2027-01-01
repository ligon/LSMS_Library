#!/usr/bin/env python

import pandas as pd
import numpy as np
import json
from ligonlibrary.dataframes import from_dta
import lsms_library.local_tools as tools


def i(value):
    '''
    Formatting household id from composite (grappe/zd, menage).
    Matches existing convention: str(grappe) + str(menage).rjust(3, '0')
    '''
    return tools.format_id(value.iloc[0]) + tools.format_id(value.iloc[1], zeropadding=3)


def ehcvm_i(grappe, menage):
    '''Canonical EHCVM household id reconciling with ``sample()``.

    The Burkina EHCVM 2018-19 ``sample`` table builds ``i`` as
    ``format_id(grappe) + '0' + format_id(menage, zeropadding=2)`` —
    grappe, a literal ``'0'`` separator, then the menage zero-padded to
    TWO digits.  (Verified empirically: this gives a 100% i-key
    intersection with ``sample().i`` across s00/s01/s04/s16a/s16b/s16c/s17.)

    This deliberately differs from the older :func:`i` above, which uses
    ``format_id(grappe) + format_id(menage, zeropadding=3)`` (no separator,
    3-digit menage).  The two AGREE only for two-digit menage; for the
    ~17% of households with a three-digit menage (100-527) they diverge —
    e.g. grappe=472, menage=141 -> :func:`i` makes ``'472141'`` but
    ``sample()`` (and this helper) make ``'4720141'``.  Using :func:`i`
    for the agriculture/livestock rosters therefore stranded ~17% of
    households off ``sample()`` (the GAP-4 livestock i-key bug).  New
    EHCVM features (livestock, crop_production, plot_inputs, plot_labor,
    people_last7days) MUST use this helper.  ``i`` is left untouched
    because ``food_acquired`` / ``plot_features`` already depend on it.

    Returns None if either component is missing.
    '''
    g = tools.format_id(grappe)
    m = tools.format_id(menage, zeropadding=2)
    if g is None or m is None:
        return None
    return g + '0' + m

# ---------------------------------------------------------------------------
# Household-id NAMESPACES for the independent samples (GH #1244, #1276)
# ---------------------------------------------------------------------------
#
# Every wave builds ``i`` from its cluster SERIAL and the household number, and
# the serials of independent draws overlap: EMC 2014 numbers its ZD 1-900,
# EHCVM-1 its grappes 1-585, the 2021-22 cross-section 586-1185.  So unrelated
# households shared served ids: 583 between 2014 (``zd + menage.zfill(3)``)
# and 2018-19 (``grappe + '0' + menage.zfill(2)``), and 9 between the 2021-22
# cross-section and 2018-19 (for a three-digit menage m, 2018-19's (g, m)
# spells g + '0' + m, the same string as the cross-section's (10g, m)).  A
# cross-wave ``groupby('i')`` merged them.
#
# @ligon's ruling on #1244: namespace the samples that are NOT the EHCVM-1
# panel lineage, Niger's way (``niger.i`` prefixes EHCVM ids ``'E_'`` to keep
# them apart from ECVMA's).  The 2018-19 ids and the 2021-22 panel component's
# ids stay as they are: they are linked through ``panel_ids`` / ``updated_ids``.
#
# * ``EMC_`` -- the 2014 Enquete Multisectorielle Continue sample.  The whole
#   acronym, not Niger's one letter: ``E`` would read as EHCVM to anyone who
#   knows Niger's ``E_``.
# * ``CS_`` -- the 2021-22 EHCVM-2 cross-section (WB 6277,
#   ``Data/Cross_Section/``), Malawi's name for the same component (its
#   ``cs_i`` / ``'cs-17-'``) in Niger's spelling.  Burkina has one
#   cross-section sample; a later independent sample needs its own prefix.
#
# Letters cannot occur in the numeric ids, so a prefixed id can never equal an
# unprefixed one, whatever the serials do.
EMC_PREFIX = 'EMC_'
CROSS_SECTION_PREFIX = 'CS_'


def emc_i(zd, menage):
    '''2014 (EMC) household id: ``'EMC_' + zd + menage.zfill(3)``.'''
    z = tools.format_id(zd)
    m = tools.format_id(menage, zeropadding=3)
    if z is None or m is None:
        return None
    return EMC_PREFIX + z + m


def cross_section_i(grappe, menage):
    '''2021-22 cross-section (WB 6277) household id:
    ``'CS_' + grappe + menage.zfill(3)`` -- the country :func:`i` format, so
    the digits after the prefix are the survey's own ``hhid``.'''
    g = tools.format_id(grappe)
    m = tools.format_id(menage, zeropadding=3)
    if g is None or m is None:
        return None
    return CROSS_SECTION_PREFIX + g + m


def cs_i(value):
    '''``data_info.yml`` formatter for a ``Cross_Section/`` file entry:
    ``i: [grappe, menage, {mapping: cs_i}]`` (a per-file override).'''
    return cross_section_i(value.iloc[0], value.iloc[1])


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

# ---------------------------------------------------------------------------
# plot_features (GH #167; EHCVM cluster)
# ---------------------------------------------------------------------------
#
# Burkina Faso copies the Mali EHCVM reference implementation (PR #284):
# a single per-wave agriculture-parcel file s16a_me_bfa{year} with a
# uniform column scheme.  The only country-specific piece is the
# household-id formatter, which MUST match the one the wave's ``sample()``
# uses (GH #460) — and that DIFFERS BY WAVE:
#   * 2018-19: mapping.py overrides ``i()`` to ``ehcvm_i`` (grappe + '0' +
#     2-digit menage), so sample() / household_roster carry 7-char ids for
#     3-digit menage.  plot_features 2018-19 passes ``ehcvm_i``.
#   * 2021-22: mapping.py has NO ``i()`` override, so sample() / roster fall
#     back to the country-level ``i()`` (grappe + 3-digit menage, no '0'
#     separator).  plot_features 2021-22 passes that old formatter.
# ``plot_features_for_wave`` takes ``id_fn`` so each wave's plot_features.py
# selects the formatter matching its own sample().  Hardcoding the old
# ``i()`` (the pre-#460 behavior) stranded ~30% of 2018-19 plot_features
# households (3-digit menage) off sample() — the #460 i-key 0.846 bug.


def _harmonized_codes(tablename, key='Code', value='Preferred Label'):
    """Load a ``{int code -> Preferred Label}`` dict from
    ``categorical_mapping.org`` for one of the plot_features harmonize_*
    tables.  Codes whose Preferred Label is blank / '---' map to NA so
    the corresponding column stays NaN.  Mirrors Mali / Uganda."""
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


# GH #1963, ruling 2026-12-13.  Frozen medians of 2014 EMC Y09C, on positive
# Y09A and Y09C with Y09B = Plat Yoruba and at least 30 reports per Y04B.
# The two EHCVM crop leaves read only their own survey.  The calibration test
# recomputes this whole table from the EMC file, including the 3 kg cells.
EMC_PLATE_KG = {
    'Niébé': 3.0, 'Sorgho': 3.0, 'Mil': 3.0, 'Maïs': 3.0, 'Riz Paddy': 3.0,
    'Sésame': 3.0, 'Voandzou': 3.0, 'Arachide': 2.0, 'Gombo': 2.0, 'Oseille': 1.5,
}
PLATE_UNIT = 'Plat yorouba'
KEY_EMC_PLATE_KG = 'Burkina_Faso::crop_production::emc-plate-kg'


# GH #1976, ruling 2026-12-31. Harvest only, with no weight for Sac moyen.
HARVEST_CONTAINER_UNITS = {4: 'Tine', 6: 'Sac gros'}
HARVEST_CONTAINER_KG = {'Tine': 20.0, 'Sac gros': 100.0}
KEY_HARVEST_CONTAINER_KG = 'Burkina_Faso::crop_production::harvest-container-kg'
# The grain on which an estimate joins its source answers. The served row also has u,
# condition and production_obs, so uniqueness here is a property of the release.
_CONTAINER_TRACE_LEVELS = ['t', 'i', 'plot_id', 'crop']


def _check_crop_unit(codes, units, code, label):
    matches = pd.to_numeric(codes, errors='coerce').eq(code).fillna(False)
    if not np.array_equal(matches, units.eq(label).fillna(False)):
        raise ValueError(f'Burkina Faso crop unit code {code} and {label!r} disagree')


def check_plate_codes(codes, units):
    """Bind the #1723 crop spelling to unit code 3 in both directions, before placement."""
    _check_crop_unit(codes, units, 3, PLATE_UNIT)


def check_harvest_container_codes(codes, units):
    """Reject changes in either direction between the harvest codes and folded labels."""
    num = pd.to_numeric(codes, errors='coerce')
    broken = sorted(num[num.notna() & num.mod(1).ne(0)].unique())
    if broken:
        raise ValueError(f'Burkina Faso crop unit codes that are not whole numbers: {broken}')
    for code, label in HARVEST_CONTAINER_UNITS.items():
        _check_crop_unit(codes, units, code, label)


def _refuse_shared_trace_key(index):
    keys = index.to_frame(index=False)[_CONTAINER_TRACE_LEVELS]
    shared = keys[keys.duplicated(keep=False)].drop_duplicates()
    if len(shared):
        raise ValueError(
            f'{KEY_HARVEST_CONTAINER_KG}: {len(shared)} plot-crop(s) hold more than one '
            f'estimate, so their inputs would join to the wrong row, e.g. '
            f'{shared.head(3).to_dict("records")}')


def _plate_rates(crop):
    return crop.map(EMC_PLATE_KG).fillna(3.0)


def _positive_kg(count, rates):
    quantity = pd.to_numeric(count, errors='coerce').astype('float64')
    with np.errstate(over='ignore'):
        kg = quantity * rates
    return kg.where(kg.gt(0) & np.isfinite(kg))


def derive_emc_plate_kg(plates, crop):
    """Estimate a harvest or sale total in kg from a positive count of plates."""
    return _positive_kg(plates, _plate_rates(crop))


def derive_harvest_container_kg(containers, container_unit):
    """Estimate missing harvest kg using the two EHCVM rates chosen in GH #1976."""
    return _positive_kg(containers, container_unit.map(HARVEST_CONTAINER_KG).astype('float64'))


def _stamp_kg(out, added, key):
    from lsms_library.derivations import union_keys
    if 'Derivation' not in out:
        out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out.loc[added, 'Derivation'] = pd.array(
        [union_keys((prior, key)) for prior in out.loc[added, 'Derivation']], dtype='string')
    return out


def add_emc_plate_kg(frame):
    """Fill each role independently after unit folding, placement and recorded kg."""
    out = frame.copy()
    if not out.index.get_level_values('t').isin(['2018-19', '2021-22']).all():
        raise ValueError(f'{KEY_EMC_PLATE_KG} covers the two EHCVM waves only')
    crop = out.index.get_level_values('crop').to_series(index=out.index)
    added = pd.Series(False, index=out.index)
    for field, units in [('Quantity', out.index.get_level_values('u')),
                         ('Quantity_sold', out['Unit_sold'])]:
        target = field + '_kg'
        if target not in out:
            out[target] = pd.Series(pd.NA, index=out.index, dtype='Float64')
        plate = pd.Series(units, index=out.index).eq(PLATE_UNIT).fillna(False)
        need = plate & out[target].isna()
        estimates = derive_emc_plate_kg(out.loc[need, field], crop[need]).dropna()
        out.loc[estimates.index, target] = estimates
        added.loc[estimates.index] = True
    return _stamp_kg(out, added, KEY_EMC_PLATE_KG)


def add_harvest_container_kg(frame):
    """Fill only missing harvest totals after recorded kg, placement and plates."""
    if not frame.index.get_level_values('t').isin(['2018-19', '2021-22']).all():
        raise ValueError(f'{KEY_HARVEST_CONTAINER_KG} covers the two EHCVM waves only')
    out = frame.copy()
    units = pd.Series(out.index.get_level_values('u'), index=out.index)
    estimates = derive_harvest_container_kg(out['Quantity'], units)
    added = out['Quantity_kg'].isna() & estimates.notna()
    _refuse_shared_trace_key(out.index[added])
    out.loc[added, 'Quantity_kg'] = estimates[added]
    return _stamp_kg(out, added, KEY_HARVEST_CONTAINER_KG)


def _crop_kg_inputs_2018():
    """The two quantities have distinct unit codes on the same plot-crop record."""
    from lsms_library.paths import countries_root
    root = countries_root() / 'Burkina_Faso'
    path = root / '2018-19' / 'Data' / 's16c_me_bfa2018.dta'
    raw = tools.get_dataframe(path, convert_categoricals=False)
    labels = tools.get_dataframe(path, convert_categoricals=True)
    crop_map = tools.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label', dirs=[str(root / '_') + '/'],
        **{'Preferred Label': 'Preferred Label'})
    raw = raw.loc[:, ['grappe', 'menage', 's16cq02', 's16cq03', 's16cq04',
                      's16cq12a', 's16cq12b', 's16cq16a', 's16cq16b']].copy()
    raw['i'] = [ehcvm_i(g, m) for g, m in zip(raw['grappe'], raw['menage'])]
    raw['plot_id'] = (raw['s16cq02'].map(tools.format_id).astype(str) + '_'
                      + raw['s16cq03'].map(tools.format_id).astype(str))
    raw['crop'] = labels['s16cq04'].astype('string').replace(crop_map)
    # The builder's check, so that a relabelled release stops the inputs too (GH #1976).
    unit_map = tools.get_categorical_mapping(
        tablename='u', idxvars='Original Label', dirs=[str(root / '_') + '/'],
        **{'Preferred Label': 'Preferred Label'})
    check_harvest_container_codes(
        raw['s16cq12b'], labels['s16cq12b'].astype('string').replace(unit_map))
    return raw


def _plate_inputs_2018():
    raw = _crop_kg_inputs_2018()
    return pd.concat([
        raw.assign(role=role, plates=raw[qty]).loc[raw['crop'].notna() & raw[unit].eq(3)]
        for role, qty, unit in [('harvest', 's16cq12a', 's16cq12b'),
                                ('sale', 's16cq16a', 's16cq16b')]])


def inputs_emc_plate_kg(wave):
    """Original answers, plate count and applied rate for each estimated role."""
    from lsms_library.derivations import resolve_callable
    if wave == '2018-19':
        raw = _plate_inputs_2018()
    elif wave == '2021-22':
        raw = resolve_callable(
            'lsms_library.countries.Burkina_Faso.2021-22._.mapping:plate_inputs')(PLATE_UNIT)
    else:
        raise ValueError(f'{KEY_EMC_PLATE_KG} does not cover {wave!r}')
    raw = raw.loc[derive_emc_plate_kg(raw['plates'], raw['crop']).notna()].copy()
    raw['kg_per_plate'] = _plate_rates(raw['crop'])
    raw['t'] = wave
    return raw.set_index(['t', 'i', 'plot_id', 'crop', 'role'])


def inputs_harvest_container_kg(wave):
    """Original harvest answers or the single-unit dispositions behind each estimate."""
    from lsms_library.derivations import resolve_callable
    if wave == '2018-19':
        raw = _crop_kg_inputs_2018()[['i', 'plot_id', 'crop', 's16cq02', 's16cq03',
                                      's16cq04', 's16cq12a', 's16cq12b']]
        raw = raw.loc[raw['crop'].notna()].copy()
        raw['containers'] = raw['s16cq12a']
        raw['container_unit'] = raw['s16cq12b'].map(HARVEST_CONTAINER_UNITS)
    elif wave == '2021-22':
        raw = resolve_callable(
            'lsms_library.countries.Burkina_Faso.2021-22._.mapping:harvest_container_inputs')(
                HARVEST_CONTAINER_UNITS)
    else:
        raise ValueError(f'{KEY_HARVEST_CONTAINER_KG} does not cover {wave!r}')
    estimates = derive_harvest_container_kg(raw['containers'], raw['container_unit'])
    raw = raw.loc[estimates.notna()].copy()
    raw['kg_per_container'] = raw['container_unit'].map(HARVEST_CONTAINER_KG)
    raw['t'] = wave
    raw = raw.set_index(_CONTAINER_TRACE_LEVELS)
    _refuse_shared_trace_key(raw.index)
    return raw


def plot_features_for_wave(t, source, colmap, id_fn=None):
    """Build canonical ``plot_features`` for one Burkina Faso EHCVM wave.

    Uses the Mali EHCVM area/tenure pattern with Burkina's household-id
    formatter and optional parcel coordinates. Returns a DataFrame indexed by
    ``(t, i, plot_id)`` with columns ``Area`` (hectares float),
    ``AreaUnit`` ('hectares'), ``Tenure``, ``TenureSystem``,
    ``SoilType`` (str), and ``Irrigated`` (nullable bool).

    Required ``colmap`` keys: grappe, menage, field_no, parcel_no,
    area_gps, gps_measured, area_est, area_est_unit, tenure,
    tenure_system, soil_type, water_source.

    ``id_fn(grappe, menage) -> str`` selects the household-id formatter,
    which MUST match the one the wave's ``sample()`` uses (GH #460).
    The 2018-19 wave's ``mapping.py`` overrides ``i()`` to the canonical
    ``ehcvm_i`` form (``grappe + '0' + 2-digit menage``), so its sample /
    roster carry 7-char ids for 3-digit menage; the 2021-22 wave has no
    such override, so its sample / roster fall back to the country-level
    :func:`i` (``grappe + 3-digit menage``, no separator).  Hardcoding
    :func:`i` here therefore stranded ~30% of 2018-19 plot_features
    households off ``sample()`` (the #460 plot_features 0.846 i-key bug).
    Each wave's ``plot_features.py`` passes the formatter matching its own
    ``sample()``; the default is :func:`ehcvm_i` (the canonical EHCVM id).

    Optional ``latitude`` / ``longitude`` colmap keys supply independent
    nullable-float coordinates on the same retained source rows. Missing keys
    leave that wave unchanged; a declared missing source column raises.
    Burkina 2021-22 records these in s16aq46; 2018-19 has no coordinates.
    s16aq47 is an area, not a coordinate.
    """
    if id_fn is None:
        id_fn = ehcvm_i
    tenure_map = _harmonized_codes('harmonize_tenure')
    tenure_system_map = _harmonized_codes('harmonize_tenure_system')
    soil_map = _harmonized_codes('harmonize_soil')
    water_map = _harmonized_codes('harmonize_water')

    c = colmap

    # Drop s16a placeholder rows for non-farming households: one row per
    # household with NO field/parcel number and every plot attribute
    # blank.  Keeping them would emit a content-free "nan_nan" plot_id.
    src = source[source[c['field_no']].notna() & source[c['parcel_no']].notna()].copy()

    # Household id: composite (grappe, menage) via the wave-supplied
    # formatter (must match the wave's sample(); see docstring, GH #460).
    hh = src.apply(lambda r: id_fn(r[c['grappe']], r[c['menage']]), axis=1)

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
    for source_key, output_name in [('latitude', 'Latitude'),
                                    ('longitude', 'Longitude')]:
        if source_key in c:
            df[output_name] = pd.array(src[c[source_key]], dtype='Float64')
    df = df.set_index(['t', 'i', 'plot_id'])
    return df


def interview_date(df):
    """Melt EHCVM per-visit interview start/end timestamps onto a `visit`
    index. q23/q24/q25 a/b = visit 1/2/3 start/end -> int_start/int_end[_v2/_v3].
    Delegates to local_tools.melt_visit_intervals -> 'Interview start' /
    'Interview end'; collapsing `visit` with `first` reproduces the legacy
    single-date table."""
    return tools.melt_visit_intervals(df)


# GH #1696: own EHCVM parcel input cards and the existing plot_features key
# (Burkina s16a ledger sections 2-4). The 2021-22 source is Panel only.
_S16A_INPUT_KEY = ['t', 'i', 'plot_id', 'input', 'crop', 'u']
_S16A_KEY_FIELDS = ['grappe', 'menage', 's16aq02', 's16aq03']
_S16A_USE = (
    ('s16aq22', 'manure_use'),
    ('s16aq27', 'inorganic_fertilizer'),
    ('s16aq30', 'phytosanitary'),
)
_S16A_AMOUNTS = (
    ('s16aq24a', 's16aq24b', 'Engrais organiques-Fumure'),
    ('s16aq29a1', 's16aq29a2', 'Engrais inorganiques - Ur\u00e9e'),
    ('s16aq29b1', 's16aq29b2', 'Engrais inorganiques - Phosphates'),
    ('s16aq29c1', 's16aq29c2', 'Engrais inorganiques - NPK/Formule unique'),
    ('s16aq29d1', 's16aq29d2', 'DAP et autres engrais inorganiques'),
    ('s16aq31a1', 's16aq31a2', 'Produits phytosanitaires - Pesticides'),
    ('s16aq31b1', 's16aq31b2', 'Produits phytosanitaires - Fongicides'),
    ('s16aq31c1', 's16aq31c2', 'Produits phytosanitaires - Herbicides'),
    ('s16aq31d1', 's16aq31d2', 'Autres produits phytosanitaires'),
)
_S16A_Q24_COMMON = {
    1: 'Kg', 2: 'Gros sac', 3: 'Sac moyen', 4: 'Petit sac',
    5: 'Charrette asine', 6: 'Charrette bovine', 7: 'Seau', 8: 'Panier',
}
_S16A_Q24 = {
    '2018-19': {**_S16A_Q24_COMMON, 9: 'Autre (\u00e0 pr\u00e9ciser)'},
    '2021-22': {
        **_S16A_Q24_COMMON, 9: 'Camion benne', 10: 'Autre (\u00e0 sp\u00e9cifier)',
        11: 'Unknown [Burkina_Faso 2021-22 s16aq24b=11]',
    },
}
_S16A_Q29 = {
    '2018-19': {1: 'Kilogramme', 2: 'Tonne', 3: 'Sac', 4: 'Autre'},
    '2021-22': {
        1: 'Kilogramme', 2: 'Tonne', 3: 'Sac', 4: 'Sac (25 kg)',
        5: 'Sac (50 kg)', 6: 'Sac (100 kg)', 7: 'Autre',
    },
}
_S16A_Q31 = {1: 'Gramme', 2: 'Kg', 3: 'Litres', 4: 'Sachet'}
_S16A_PANEL_Q23 = {
    1: 'Parcage direct (animaux dans la parcelle avec intention)',
    2: 'Parcage indirect (animaux dans la parcelle sans intention)',
    3: 'Achat',
    4: "animaux propres (d\u00e9chets d'animaux produits \u00e0 la maison)",
    5: 'Autre',
    6: 'Unknown [Burkina_Faso 2021-22 s16aq23=6]',
}
_S16A_YES_NO = {1: True, 2: False}
_S16A_CROP_NA = '(not crop-specific)'
_S16A_UNIT_NA = 'Unknown'
_S16A_FARM_LEVEL = 'Farm-level'


def _s16a_decode(values, card, wave, field, dtype='string'):
    """Decode one exact own card, refusing new nonmissing source codes."""
    unknown = values.notna() & ~values.isin(card)
    if unknown.any():
        raise ValueError(f'plot_inputs {wave} s16a {field}: '
                         f'{int(unknown.sum())} unlisted source code(s)')
    return values.map(card).astype(dtype)


def ehcvm_s16a_plot_inputs(source, wave):
    """Own parcel use answers and measured amounts on the plot_features key.

    No household values or inferred amounts enter this projection. Preserve
    reported zeros and independent use answers, including Panel Q22 Yes when
    Q24a is blank or 9999. Q23 is a separate provenance field on the Panel
    Q22 answer, not a purchase flag or quantity (Burkina ledger section 3).
    """
    from lsms_library.ehcvm import served_unit_labels

    if wave not in _S16A_Q24:
        raise ValueError(f'unsupported Burkina s16a wave: {wave}')
    panel = wave == '2021-22'
    required = [*_S16A_KEY_FIELDS, *(field for field, _ in _S16A_USE),
                *(c for amount, unit, _ in _S16A_AMOUNTS for c in (amount, unit))]
    if panel:
        required.append('s16aq23')
    missing = [c for c in required if c not in source]
    if missing or not source.columns.is_unique:
        raise ValueError(f'plot_inputs {wave} s16a invalid source columns; missing {missing}')
    src = source.loc[:, required].reset_index(drop=True)
    for field in required:
        if not pd.api.types.is_numeric_dtype(src[field]) or pd.api.types.is_bool_dtype(src[field]):
            raise ValueError(f'plot_inputs {wave} s16a {field} requires numeric source data')

    answers = {field: _s16a_decode(src[field], _S16A_YES_NO, wave, field, 'boolean')
               for field, _ in _S16A_USE}
    amounts = {field: src[field].astype('Float64') for field, _, _ in _S16A_AMOUNTS}
    if not all(np.isfinite(values.dropna()).all() for values in amounts.values()):
        raise ValueError(f'plot_inputs {wave} s16a quantities must be finite')
    if panel:
        amounts['s16aq24a'] = amounts['s16aq24a'].mask(amounts['s16aq24a'].eq(9999))
        acquisition = _s16a_decode(src['s16aq23'], _S16A_PANEL_Q23, wave, 's16aq23')
        if (acquisition.notna() & ~answers['s16aq22'].fillna(False)).any():
            raise ValueError(f'plot_inputs {wave} s16a Q23 without an explicit Q22 Yes')
    else:
        acquisition = pd.Series(pd.NA, index=src.index, dtype='string')

    # A blank one-field answer does not erase the other fields on the parcel.
    content = pd.DataFrame({**answers, **amounts}).notna().any(axis=1)
    keys = src.loc[content, _S16A_KEY_FIELDS]
    if not (keys.gt(0) & keys.mod(1).eq(0)).fillna(False).all(axis=None):
        raise ValueError(f'plot_inputs {wave} s16a content needs positive integer parcel keys')
    native_hh = keys[['grappe', 'menage']]
    hh = pd.Series(
        [i(row) if panel else ehcvm_i(row.iloc[0], row.iloc[1])
         for _, row in native_hh.iterrows()], index=keys.index, dtype='string')
    plot_id = (keys['s16aq02'].map(tools.format_id).astype('string') + '_'
               + keys['s16aq03'].map(tools.format_id).astype('string'))
    if pd.DataFrame({'i': hh, 'plot_id': plot_id}).duplicated().any():
        raise ValueError(f'plot_inputs {wave} s16a repeats a parcel key')
    input_map = tools.get_categorical_mapping(
        tablename='harmonize_input', idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})

    def rows(mask, label, *, quantity=None, unit=_S16A_UNIT_NA, applied=None,
             provenance=None):
        index = src.index[mask]
        return pd.DataFrame({
            't': wave, 'i': hh.loc[index], 'plot_id': plot_id.loc[index],
            'input': label, 'crop': _S16A_CROP_NA, 'u': unit,
            'Quantity': pd.Series(quantity, index=index, dtype='Float64'),
            'Applied': pd.Series(applied, index=index, dtype='boolean'),
            's16aq23': pd.Series(provenance, index=index, dtype='string'),
        }, index=index)

    pieces = []
    for field, native in _S16A_USE:
        label = input_map.get(native)
        if not label or not label.endswith('?'):
            raise ValueError(f'plot_inputs {wave} s16a {field} requires a use-answer label')
        answer = answers[field]
        pieces.append(rows(answer.notna(), label, applied=answer,
                           provenance=acquisition if field == 's16aq22' else None))

    for field, unit_field, native in _S16A_AMOUNTS:
        # The already-ruled Panel literal and 2018 DAP fold match s16b.
        label = native if panel and field == 's16aq29d1' else input_map.get(native)
        if not label or label.endswith('?'):
            raise ValueError(f'plot_inputs {wave} s16a {field} requires an input label')
        quantity = amounts[field]
        mask = quantity.notna()
        if unit_field == 's16aq24b':
            card = _S16A_Q24[wave]
        elif unit_field.startswith('s16aq29'):
            card = _S16A_Q29[wave]
        else:
            card = _S16A_Q31
        own_unit = _s16a_decode(src.loc[mask, unit_field], card, wave, unit_field)
        labels = own_unit.dropna().unique()
        unit = own_unit.replace(dict(zip(labels, served_unit_labels('Burkina_Faso', labels))))
        pieces.append(rows(mask, label, quantity=quantity, unit=unit.fillna(_S16A_UNIT_NA)))

    out = pd.concat(pieces, ignore_index=True).set_index(_S16A_INPUT_KEY)
    if not out.index.is_unique:
        raise ValueError(f'plot_inputs {wave} s16a repeats a parcel/input key')
    return out


def ehcvm_plot_inputs_with_parcels(household, parcels):
    """Keep all s16b reports before s16a on disjoint keys, never pooled."""
    if list(household.index.names) != [key for key in _S16A_INPUT_KEY if key != 'plot_id']:
        raise ValueError('unexpected Burkina s16b plot_inputs key')
    if list(parcels.index.names) != _S16A_INPUT_KEY:
        raise ValueError('unexpected Burkina s16a plot_inputs key')
    if parcels.index.get_level_values('plot_id').isin([_S16A_FARM_LEVEL]).any():
        raise ValueError('s16a parcel rows must never be plot_id Farm-level')

    attrs = household.attrs.copy()
    farm_id = pd.array([_S16A_FARM_LEVEL] * len(household), dtype='string')
    household = (household.assign(plot_id=farm_id)
                 .set_index('plot_id', append=True).reorder_levels(_S16A_INPUT_KEY))
    household['Applied'] = pd.Series(pd.NA, index=household.index, dtype='boolean')
    household['s16aq23'] = pd.Series(pd.NA, index=household.index, dtype='string')
    # Raw Panel s16b integers remain exact integers when unrelated parcels
    # need NA. Promote only to the corresponding nullable width, not float.
    types = {}
    if not parcels.empty:
        for name, dtype in household.dtypes.items():
            if name not in parcels and isinstance(dtype, np.dtype) and dtype.kind in 'iu':
                prefix = 'Int' if dtype.kind == 'i' else 'UInt'
                types[name] = f'{prefix}{8 * dtype.itemsize}'
    household = household.astype(types)
    extra = set(parcels) - set(household)
    if extra:
        raise ValueError(f'unexpected Burkina s16a plot_inputs columns: {sorted(extra)}')
    parcels = parcels.copy()
    # Reconcile string representations without changing keys on either
    # grain or the dtypes of the existing household index levels.
    parcels.index = parcels.index.set_levels([
        labels.astype(old.dtype)
        for labels, old in zip(parcels.index.levels, household.index.levels)])
    for name, dtype in household.dtypes.items():
        if name in parcels:
            parcels[name] = parcels[name].astype(dtype)
        else:
            parcels[name] = pd.Series(index=parcels.index, dtype=dtype)
    out = pd.concat([household, parcels.loc[:, household.columns]])
    if not out.index.is_unique:
        raise ValueError('Burkina household and parcel plot_inputs rows collide')
    out.attrs = attrs
    return out


# ---------------------------------------------------------------------------
# plot_labor registry inputs (GH #2142; G9 Q1)
# ---------------------------------------------------------------------------

_PLOT_LABOR_GATES = ('s16aq32', 's16aq34', 's16aq36', 's16aq38', 's16aq40', 's16aq42')
_PLOT_LABOR_CELLS = tuple(f's16aq{q}{x}_' for q in ('33', '35', '37') for x in 'ab') + \
    tuple(f's16aq{q}{x}_' for q in ('39', '41', '43') for x in 'abc')


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Burkina Faso (GH #2142; G9 Q1).

    ``plot_labor`` is built for 2018-19 only (``2018-19/_/plot_labor.py``, a
    self-contained script).  One row per s16a parcel row with a household and
    a plot, indexed ``(t, i, plot_id)``: the raw household id as the script
    builds it (:func:`ehcvm_i`; ``derivation_inputs`` walks it through
    ``updated_ids``) and ``"{s16aq02}_{s16aq03}"``.  Columns by their original
    names, as read, which is how the script sums them: the six phase gates
    (16A.32 / 34 / 36 family, 16A.38 / 40 / 42 non-family), the member id and
    day cells of 16A.33 / 35 / 37, and the worker (``a``), day (``b``) and pay
    (``c``) cells of 16A.39 / 41 / 43.
    """
    from pathlib import Path
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    t = '2018-19'
    if wave is not None and str(wave) != t:
        raise KeyError(f'Burkina Faso plot_labor is built for 2018-19 only, not {wave!r}')
    src = get_dataframe(str(Path(countries_root()) / 'Burkina_Faso' / t / 'Data'
                            / 's16a_me_bfa2018.dta'), convert_categoricals=False)
    hh = src.apply(lambda r: ehcvm_i(r['grappe'], r['menage']), axis=1)
    plot = (src['s16aq02'].apply(tools.format_id).astype('string') + '_'
            + src['s16aq03'].apply(tools.format_id).astype('string'))
    keep = (hh.notna() & plot.notna()).to_numpy()
    cols = [c for c in src.columns
            if c in _PLOT_LABOR_GATES or c.startswith(_PLOT_LABOR_CELLS)]
    out = src.loc[keep, cols].copy()
    out.insert(0, 'plot_id', plot[keep].to_numpy())
    out.insert(0, 'i', hh[keep].to_numpy())
    out.insert(0, 't', t)
    return out.set_index(['t', 'i', 'plot_id'])
