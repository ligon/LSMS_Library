# Formatting Functions for Benin
import pandas as pd
import lsms_library.local_tools as tools


def i(value):
    '''
    Formatting household id
    '''
    return tools.format_id(value.iloc[0])+tools.format_id(value.iloc[1],zeropadding=3)


# ---------------------------------------------------------------------------
# plot_features (GH #167; EHCVM cluster)
# ---------------------------------------------------------------------------
#
# Benin is an EHCVM sibling of the Mali reference implementation.  The
# single 2018-19 wave uses the s16a agriculture-parcel module with the
# uniform EHCVM column scheme.  The shared harmonization lives here in
# ``plot_features_for_wave``; the wave's ``_/plot_features.py`` is a thin
# loader that hands the raw DataFrame plus a column map to it.  ``i`` is
# the Benin EHCVM composite household id built with this module's ``i()``
# formatter so it matches ``sample().i`` natively.


def _harmonized_codes(tablename, key='Code', value='Preferred Label'):
    """Load a ``{int code -> Preferred Label}`` dict from
    ``categorical_mapping.org`` for one of the plot_features harmonize_*
    tables.  Codes whose Preferred Label is blank / '---' map to NA so
    the corresponding column stays NaN.  Mirrors the Mali helper."""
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
    """Build canonical ``plot_features`` for one Benin EHCVM wave.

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
    * ``plot_id = "{field_no}_{parcel_no}"`` — unique within
      ``(grappe, menage)``.
    * ``Area`` prefers the GPS measurement (already hectares) where
      ``gps_measured == 1``; otherwise the farmer estimate converted to
      hectares (m^2 / 10000).  No GPS coordinate columns: EHCVM s16a has
      no decimal-degree parcel GPS, so Latitude / Longitude are deferred
      (as in Uganda / Mali).
    """
    tenure_map = _harmonized_codes('harmonize_tenure')
    tenure_system_map = _harmonized_codes('harmonize_tenure_system')
    soil_map = _harmonized_codes('harmonize_soil')
    water_map = _harmonized_codes('harmonize_water')

    c = colmap

    # Drop the s16a placeholder rows for non-farming households: rows with
    # NO field/parcel number and every plot attribute blank.  Keeping them
    # would emit a content-free "nan_nan" plot_id per household.
    src = source[source[c['field_no']].notna() & source[c['parcel_no']].notna()].copy()

    # Household id: EHCVM composite (grappe, menage) via benin.i().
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
    # data-entry outliers many orders of magnitude too large (e.g. Benin
    # max ~711,000 ha, Guinea-Bissau ~281,000,000 ha) against sane medians
    # of ~1 ha.  NaN out anything outside the plausible agronomic range —
    # above 1000 ha (a single smallholder parcel above this is an error) or
    # non-positive (zero / negative ha is impossible).  Rows are kept; only
    # the Area value is dropped.  The AreaUnit line below already clears the
    # unit wherever Area becomes NA.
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
    """Melt EHCVM per-visit interview start/end timestamps onto a `visit`
    index. q23/q24/q25 a/b = visit 1/2/3 start/end -> int_start/int_end[_v2/_v3].
    Delegates to local_tools.melt_visit_intervals -> 'Interview start' /
    'Interview end'; collapsing `visit` with `first` reproduces the legacy
    single-date table."""
    return tools.melt_visit_intervals(df)


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Benin (GH #2142):
    ``lsms_library.labor_days.ehcvm_labor_inputs`` for each built wave."""
    from lsms_library.labor_days import ehcvm_labor_inputs
    # 2021-22's ids are 2018's with this prefix (2021-22/_/mapping.py ID_PREFIX)
    built = {
        '2018-19': ('Benin/2018-19/Data/s16a_me_ben2018.dta', i),
        '2021-22': ('Benin/2021-22/Data/s16a_me_ben2021.dta', lambda r: 'E2_' + i(r)),
    }
    if wave is not None and str(wave) not in built:
        raise KeyError(f'Benin plot_labor has no wave {wave!r}; waves: {sorted(built)}')
    return pd.concat([ehcvm_labor_inputs(path, t, household)
                      for t, (path, household) in built.items() if wave in (None, t)])


# ---------------------------------------------------------------------------
# GH #2767: harvests whose number is kilograms and whose unit says otherwise
# ---------------------------------------------------------------------------
#
# Ruling (@ligon, 2026-12-31): keep the recorded Quantity and unit in every row; read the
# number as kilograms where the household's own sale price supports that and rules out
# the recorded unit; leave the kilograms missing, with a flag, where a harvest is
# impossible and cannot be corrected.  Every limit below was written down before the rule
# was run, from rows harvested or sold in Kg: .coder/ledger/2767-benin-harvest-units.md.
#
# Second ruling, same day: a sale of the same crop in Kg is evidence too (KEY_KG_SALE), and
# a sale in sacks at a kilogram's price is flagged with its values unchanged (KEY_SALE_PRICED).
# Those limits were NOT blind: the ledger's section 6 says what had been seen.

KEY_NUMBER_IS_KG = 'Benin::crop_production::number-read-as-kg'
KEY_HARVEST_WITHHELD = 'Benin::crop_production::impossible-harvest-kg-withheld'
KEY_SALE_WITHHELD = 'Benin::crop_production::impossible-sale-kg-withheld'
KEY_KG_SALE = 'Benin::crop_production::number-read-as-kg-from-kg-sale'
KEY_SALE_PRICED = 'Benin::crop_production::sale-priced-like-kilograms'

#: Other households that must sell the crop by the Kg in the wave, and harvests in Kg.
MIN_KG_REPORTS = 30
#: The same for a sale itself recorded in Kg, whose unit the price only corroborates.
MIN_KG_REPORTS_KG_SALE = 10
#: Price per recorded unit over the reference price per Kg: about p10 to p90 of Kg sales.
PRICE_BAND = 1.5
#: Read in the recorded unit, the price per Kg must fall below this share of the reference.
RECORDED_UNIT_MAX = 0.1
#: Smallest share sold (p5 of rows harvested and sold in Kg).
MIN_SHARE_SOLD = 0.25
#: The number over the crop's median Kg harvest: about p5 to p95 of Kg harvests.
HARVEST_BAND = 10
#: Above BOTH, a harvest is impossible (the ruling's two limits).
IMPOSSIBLE_KG = 100_000
IMPOSSIBLE_KG_PER_HA = 50_000


def stated_kg(units):
    """The kilograms one unit weighs by its own label: Kg, Tonne, quintal, `Sac (N Kg)`."""
    units = units.astype('string').str.strip()
    named = units.str.casefold().map({'kg': 1.0, 'quintal': 100.0, 'tonne': 1000.0})
    sack = units.str.extract(r'^Sac \((\d+) Kg\)$', expand=False)
    return pd.to_numeric(named, errors='coerce').astype('float64').fillna(
        pd.to_numeric(sack, errors='coerce').astype('float64'))


def plot_area_readings(s16a):
    """Each parcel's two recorded areas in hectares, and the larger (`area_max`).

    `s16a` is read with ``convert_categoricals=False``.  The GPS area counts where the
    parcel was measured (s16aq45 = 1); the farmer's estimate is in hectares or square
    metres (s16aq09b).  Each is used only above 0 and up to 1,000 ha, as in
    :func:`plot_features_for_wave`.
    """
    raw = s16a[s16a['s16aq02'].notna() & s16a['s16aq03'].notna()]
    number = lambda name: pd.to_numeric(raw[name], errors='coerce').astype('float64')
    usable = lambda area: area.where((area > 0) & (area <= 1000))
    out = pd.DataFrame({
        'i': raw.apply(lambda r: i(pd.Series([r['grappe'], r['menage']])), axis=1).astype('string'),
        'plot_id': (raw['s16aq02'].apply(tools.format_id).astype('string') + '_'
                    + raw['s16aq03'].apply(tools.format_id).astype('string')),
        'area_gps': usable(number('s16aq47').where(number('s16aq45').eq(1))),
        'area_estimate': usable(number('s16aq09a') / number('s16aq09b').map({1: 1.0, 2: 1e4})),
    })
    out['area_max'] = out[['area_gps', 'area_estimate']].max(axis=1)
    return out


def _median_of_others(price, household, group, wanted):
    """For each row of `wanted`: the median `price` of its group's rows held by OTHER
    households, and how many such households there are."""
    pools = {name: rows for name, rows in pd.DataFrame(
        {'price': price, 'household': household, 'group': group}).dropna().groupby('group')}
    median = pd.Series(float('nan'), index=price.index)
    support = pd.Series(0, index=price.index)
    for row in price.index[wanted]:
        pool = pools.get(group[row])
        if pool is not None:
            others = pool[pool['household'] != household[row]]
            median[row] = others['price'].median()
            support[row] = others['household'].nunique()
    return median, support


def harvest_unit_evidence(df, areas):
    """What :func:`derive_harvest_units` judges, one row per row of `df` (one wave).

    `df` has a unique index and columns i, plot_id, crop, u, Quantity, Quantity_sold,
    Unit_sold, Value_sold.  The reference is looked up only where the harvest or the sale is
    in a sack or tonne; elsewhere it is NaN and `other_sellers` 0.
    """
    number = lambda name: pd.to_numeric(df[name], errors='coerce').astype('float64')
    harvest, sold, value = map(number, ('Quantity', 'Quantity_sold', 'Value_sold'))
    unit, unit_sold = (df[c].astype('string').str.strip() for c in ('u', 'Unit_sold'))
    crop, household = (df[c].astype('string') for c in ('crop', 'i'))
    mass, mass_sold = stated_kg(unit), stated_kg(unit_sold)
    price = (value / sold).where((value > 0) & (sold > 0))
    by_kg = unit_sold.eq('Kg').fillna(False).astype(bool)
    same_unit = unit.eq(unit_sold).fillna(False).astype(bool) & (mass > 1)
    reference, sellers = _median_of_others(price.where(by_kg), household, crop,
                                           ((mass > 1) | (mass_sold > 1)) & price.notna())
    kg_harvest = harvest.where(unit.eq('Kg').fillna(False).astype(bool) & (harvest > 0))
    usual = kg_harvest.groupby(crop).agg(['median', 'count'])
    out = pd.DataFrame({
        'same_unit': same_unit,
        'kg_per_unit': mass,
        'price': price,
        'reference_price': reference,
        'other_sellers': sellers,
        'usual_harvest': crop.map(usual['median'].where(usual['count'] >= MIN_KG_REPORTS)),
        'share_sold': sold / harvest,
    }, index=df.index)
    ratio = price / reference
    size = harvest / out['usual_harvest'].astype('float64')
    price_of_a_kg = ratio.between(1 / PRICE_BAND, PRICE_BAND)
    share = out['share_sold'].between(MIN_SHARE_SOLD, 1)
    out['number_is_kg'] = (
        out['same_unit'] & (sellers >= MIN_KG_REPORTS) & price_of_a_kg
        & (ratio / mass < RECORDED_UNIT_MAX) & share
        & size.between(1 / HARVEST_BAND, HARVEST_BAND))
    # The sale is in Kg, so its price says nothing of the harvest's unit: a true sack harvest
    # may sell a few kilograms.  Only a harvest over the ruling's 100 tonnes is read this way.
    out['kg_sale_shows_kg'] = (
        by_kg & (mass > 1) & (harvest * mass > IMPOSSIBLE_KG)
        & (sellers >= MIN_KG_REPORTS_KG_SALE) & price_of_a_kg & share)
    corrected = out['number_is_kg'] | out['kg_sale_shows_kg']
    area = pd.MultiIndex.from_frame(df[['i', 'plot_id']].astype('string')).map(
        areas.set_index(['i', 'plot_id'])['area_max'].to_dict())
    out['area_max'] = pd.to_numeric(pd.Series(area, index=df.index), errors='coerce')
    for name, kg in (('harvest', harvest * mass), ('sale', sold * mass_sold)):
        out[f'{name}_kg_recorded'] = kg
        out[f'{name}_impossible'] = (~corrected & (kg > IMPOSSIBLE_KG)
                                     & (kg / out['area_max'] > IMPOSSIBLE_KG_PER_HA))
    # Where the household did sell sacks, 8 "sacks" at 344 each is a slip in the value, not in
    # the number; so the number sold must be of the size of a harvest in kilograms.
    out['sale_priced_like_kg'] = (
        ~corrected & ~out['sale_impossible'] & (mass_sold > 1) & (sellers >= MIN_KG_REPORTS)
        & price_of_a_kg & (ratio / mass_sold < RECORDED_UNIT_MAX)
        & (sold / out['usual_harvest'].astype('float64')).between(1 / HARVEST_BAND, HARVEST_BAND))
    return out


def derive_harvest_units(df, areas):
    """Serve the kilograms the ruling of GH #2767 allows, and flag those it withholds.

    Quantity, u, Quantity_sold and Unit_sold are returned unchanged.  Where the number is
    kilograms, `Quantity_kg` and `Quantity_sold_kg` are the two numbers themselves; where a
    sale in Kg shows it, only `Quantity_kg`, since that sale states its own kilograms.
    Where the harvest, or the sale, is impossible, its key in `Derivation` tells
    ``transformations.harvest_kg`` (``sold_kg_factors``) to serve no kilograms, not even
    the unit label's own.  KEY_SALE_PRICED changes nothing: it flags the sale.
    """
    from lsms_library.derivations import union_keys

    found = harvest_unit_evidence(df, areas)
    out = df.copy()
    reads = found['number_is_kg']
    from_sale = found['kg_sale_shows_kg']
    for kg, name, mask in (('Quantity_kg', 'Quantity', reads | from_sale),
                           ('Quantity_sold_kg', 'Quantity_sold', reads)):
        out[kg] = pd.to_numeric(df[name], errors='coerce').astype('Float64').where(mask)
    keys = (df['Derivation'] if 'Derivation' in df else pd.Series(pd.NA, index=df.index))
    keys = keys.astype('string').copy()
    for mask, key in ((reads, KEY_NUMBER_IS_KG), (from_sale, KEY_KG_SALE),
                      (found['sale_priced_like_kg'], KEY_SALE_PRICED),
                      (found['harvest_impossible'], KEY_HARVEST_WITHHELD),
                      (found['sale_impossible'], KEY_SALE_WITHHELD)):
        keys[mask] = pd.array([union_keys((value, key)) for value in keys[mask]], dtype='string')
    out['Derivation'] = keys
    return out


def plot_areas(path, prefix=''):
    """:func:`plot_area_readings` of one wave's s16a file; `prefix` is that of the wave's ids."""
    areas = plot_area_readings(tools.get_dataframe(path, convert_categoricals=False))
    areas['i'] = prefix + areas['i']
    return areas


def _harvest_unit_inputs(wave, which):
    """One row per served row the rule marks as `which`, at (t, i, plot_id, crop).

    The household's own answers under the file's names, then what they were judged
    against.  The reference price and usual harvest come from the other rows of the wave
    recorded in Kg, which the served table holds unchanged.
    """
    from contextvars import Context
    from pathlib import Path

    from lsms_library.derivations import resolve_callable
    from lsms_library.paths import countries_root

    data = Path(countries_root()) / 'Benin' / wave / 'Data'
    # each wave's parcel file, and its ids' prefix (2021-22/_/mapping.py ID_PREFIX)
    parcels, prefix = {'2018-19': ('s16a_me_ben2018.dta', ''),
                       '2021-22': ('s16a_me_ben2021.dta', 'E2_')}[wave]

    def judged():
        rows, raw = resolve_callable(
            f'lsms_library.countries.Benin.{wave}._.mapping:harvest_unit_rows')(data)
        return rows, raw, plot_areas(str(data / parcels), prefix)

    # A fresh context, because derivation_inputs reads natively and the rule judges the
    # decoded values the build does (2021-22 holds a sale of 9,999 "Tonne", a missing-value
    # code).  No row it marks holds a decoded cell, so the answers are the stored ones.
    rows, raw, areas = Context().run(judged)
    found = harvest_unit_evidence(rows, areas)
    out = rows[['i', 'plot_id', 'crop'] + raw].join(found[[
        'kg_per_unit', 'price', 'reference_price', 'other_sellers', 'usual_harvest',
        'share_sold', 'area_max', 'harvest_kg_recorded', 'sale_kg_recorded']])
    out = out[found[which]].assign(t=wave)
    out = out.merge(areas[['i', 'plot_id', 'area_gps', 'area_estimate']],
                    on=['i', 'plot_id'], how='left')
    return out.set_index(['t', 'i', 'plot_id', 'crop'])


def inputs_number_is_kg(wave):
    """Registry `inputs` of KEY_NUMBER_IS_KG."""
    return _harvest_unit_inputs(wave, 'number_is_kg')


def inputs_harvest_withheld(wave):
    """Registry `inputs` of KEY_HARVEST_WITHHELD."""
    return _harvest_unit_inputs(wave, 'harvest_impossible')


def inputs_sale_withheld(wave):
    """Registry `inputs` of KEY_SALE_WITHHELD."""
    return _harvest_unit_inputs(wave, 'sale_impossible')


def inputs_kg_sale(wave):
    """Registry `inputs` of KEY_KG_SALE."""
    return _harvest_unit_inputs(wave, 'kg_sale_shows_kg')


def inputs_sale_priced_like_kg(wave):
    """Registry `inputs` of KEY_SALE_PRICED."""
    return _harvest_unit_inputs(wave, 'sale_priced_like_kg')
