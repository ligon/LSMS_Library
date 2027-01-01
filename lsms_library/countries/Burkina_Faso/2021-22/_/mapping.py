# Formatting Functions for Burkina Faso 2021-22
import pandas as pd
import numpy as np
import lsms_library.local_tools as tools
# GH #2212: the `consumption` hook (ehcvm_welfare, served long), here and not in
# the country module, so that only the waves wiring it fold it into their hashes.
from lsms_library.consumption import ehcvm_welfare as consumption  # noqa: F401
from lsms_library.build_transforms import add_visit_level
from lsms_library.transformations import (
    food_acquired_to_canonical as _food_acquired_canonical)

from lsms_library.ehcvm import (
    derivation_key as _derivation_key,
    food_acquired_with_unit_weights as _food_acquired_with_unit_weights,
    inputs_unit_weight as _inputs_unit_weight,
    inputs_last_purchase as _inputs_last_purchase,
)

# GH #876.  The wide frame's `Expenditure` used to be `s07bq08`, the value of
# ONE purchase made up to 30 days ago, sitting beside a 7-day consumption
# `Quantity`.  `_food_acquired_ehcvm` derives it instead -- purchased Quantity
# x (s07bq08 / s07bq07a), NA where the last purchase used a different unit --
# and stamps the registry key on every purchased row.  See lsms_library/ehcvm.py
# and Burkina_Faso/_/derivations.yml.
FOOD_ACQUIRED_DERIVATION = _derivation_key('Burkina_Faso')

#: Issue 1965.  s07bq03b and s07bq07b label one code book twice, in both component
#: files (panel and cross-section), and the labels carry no code prefix.  Two codes
#: differ in spelling only: 136 is `Sac (25 Kg)` and `Sac (25kg)`, 138 `Sac (50 Kg)`
#: and `Sac (50kg)`.  `ehcvm._unit_key` folds case and punctuation but keeps the
#: space, so unit_match read those purchases as another unit and served Expenditure
#: NA (1 panel row, 6 cross-section rows; every one has equal codes).  Every other
#: code has the same label in both variables, except 135 `Sac (100 Kg)`, which
#: s07bq03b leaves unlabelled and no consumption row uses.  2018-19's two label
#: sets are identical.  Put on s07bq03b's spelling, as Togo and Guinea-Bissau
#: 2021-22 do; the registry inputs keep the file's own spelling.
_PURCHASE_UNIT_AS_CONSUMPTION_UNIT = {'Sac (25kg)': 'Sac (25 Kg)',
                                      'Sac (50kg)': 'Sac (50 Kg)'}


def LastPurchaseUnitCode(value):
    '''s07bq07b, on s07bq03b's spelling of the same code (issue 1965).'''
    if isinstance(value, str):
        return _PURCHASE_UNIT_AS_CONSUMPTION_UNIT.get(value, value)
    return value

# GH #812.  `strata` is the documented stratum, region x milieu, as a label.  It
# is a construction, so `sample` carries its registry key: see
# lsms_library/ehcvm.py and Burkina_Faso/_/derivations.yml.
from lsms_library.ehcvm import (  # noqa: E402
    stamp_region_milieu_stratum as _stamp_region_milieu_stratum,
    strata_label,
)


def sample(df):
    return _stamp_region_milieu_stratum(df, 'Burkina_Faso')

# GH #1452: `Quantity_kg` from the survey's own unit-weight table, national median;
# which file and column, and why: lsms_library.ehcvm.NSU_TABLES.


# ---------------------------------------------------------------------------
# food_acquired: both components of the round (GH #1276, R34 2026-12-11)
# ---------------------------------------------------------------------------
#
# 2021-22 is one round in two WB catalog entries with the same section 7B: the panel
# (6224, Data/Panel/) and the cross-section (6277, Data/Cross_Section/, households
# 'CS_'-prefixed by burkina_faso.cs_i, the #1244 namespace).  data_info.yml lists
# both files.  Three shared ehcvm functions assume ONE file: the hook
# (food_acquired_with_unit_weights) joins the unit-weight table to the wide frame by
# POSITION against NSU_TABLES['Burkina_Faso']['sources']['2021-22'], the panel s07b,
# and refuses any other frame; inputs_last_purchase and inputs_unit_weight unpack a
# one-file `file:`.  ehcvm.py serves eight countries and is not edited for one, so:
#
# * the panel rows go through the shared hook unchanged for validation. The
#   amount rule below applies only after both positional checks (#2054).
# * the cross-section rows go through _with_unit_weights_from, the same steps with
#   the cross-section's own s07b as the positional source, the same national table
#   (Panel/ehcvm_nsu_bfa2021.dta: the cross-section's copy is the same 20,493 rows)
#   and the same two keys;
# * every build runs _with_unit_weights_from on the panel rows too and refuses to
#   serve unless it reproduces the shared hook exactly (_check_mirror), so the two
#   components cannot drift onto different rules without the build failing;
# * the two inputs callables read each file with its own per-file override.

_FOOD_WAVE = '2021-22'
#: burkina_faso.CROSS_SECTION_PREFIX (GH #1244); a test pins the two equal.
_CS_PREFIX = 'CS_'
CROSS_SECTION_S07B = 'Cross_Section/s07b_me_bfa2021.dta'

from lsms_library import ehcvm as _ehcvm  # noqa: E402
from lsms_library.derivations import union_keys as _union_keys  # noqa: E402


def _cross_section_rows(frame):
    """True on a row whose household is a cross-section one (`CS_` prefix)."""
    i = pd.Series(frame.index.get_level_values('i'), dtype='string')
    return i.str.startswith(_CS_PREFIX).fillna(False).to_numpy(dtype=bool)


def _food_data_dir():
    from lsms_library.paths import countries_root
    return countries_root() / 'Burkina_Faso' / _FOOD_WAVE / 'Data'


def _national_weights():
    spec = _ehcvm.NSU_TABLES['Burkina_Faso']
    tab = tools.get_dataframe(_food_data_dir() / spec['table'], convert_categoricals=False)
    return _ehcvm.nsu_unit_weights(tab, product=spec['product'], unit=spec['unit'],
                                   size=spec['size'], weight=spec['weight'], year=spec['year'])


def _unit_weight_factor(frame, source, report=True):
    """ehcvm._nsu_factor, with ``source`` (a file under Data/) as the positional source."""
    raw = tools.get_dataframe(_food_data_dir() / source, convert_categoricals=False)
    for mine, theirs in (('Quantity', 's07bq03a'), ('LastPurchaseValue', 's07bq08')):
        a = pd.to_numeric(frame[mine], errors='coerce').to_numpy(dtype=float)
        b = pd.to_numeric(raw[theirs], errors='coerce').to_numpy(dtype=float)
        if not np.array_equal(a, b, equal_nan=True):
            raise _ehcvm.UnitWeightJoinError(
                f'Burkina_Faso {_FOOD_WAVE}: the wide food_acquired rows are not {source} '
                f'row for row ({mine} != {theirs}), so its codes cannot be read by position')
    labels = _ehcvm._served_labels('Burkina_Faso', frame.index.get_level_values('u'))
    factor = _ehcvm.derive_nsu_kg_factor(raw['s07bq01'], raw['s07bq03b'], raw['s07bq03c'],
                                         labels, _national_weights())
    if report:
        _ehcvm._report_overruled_labels('Burkina_Faso', f'{_FOOD_WAVE} ({source})', labels, factor)
    return factor


def _with_unit_weights_from(frame, source, report=True):
    """ehcvm.food_acquired_with_unit_weights, with ``source`` as the positional source."""
    factor = _unit_weight_factor(frame, source, report=report)
    out = _ehcvm.food_acquired_ehcvm(frame.assign(kg_factor=factor), FOOD_ACQUIRED_DERIVATION)
    kg = pd.to_numeric(out['Quantity_kg'], errors='coerce').to_numpy(dtype=float)
    kg = np.where(out.index.duplicated(keep=False), np.nan, kg)
    out['Quantity_kg'] = kg
    weight_key = _ehcvm.nsu_derivation_key('Burkina_Faso')
    current = out[_ehcvm.DERIVATION_COLUMN].astype(object)
    joined = {v: _union_keys([v, weight_key]) for v in current.dropna().unique()}
    stamped = current.map(joined).where(current.notna(), weight_key)
    out[_ehcvm.DERIVATION_COLUMN] = pd.Series(
        np.where(np.isfinite(kg), stamped.to_numpy(dtype=object), current.to_numpy(dtype=object)),
        index=out.index, dtype='string')
    return out


def _check_mirror(panel, served):
    """Refuse to serve unless _with_unit_weights_from reproduces the shared hook on the
    panel rows: the cross-section is served by the former, the panel by the latter."""
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        mirror = _with_unit_weights_from(
            panel, _ehcvm.NSU_TABLES['Burkina_Faso']['sources'][_FOOD_WAVE], report=False)
    try:
        pd.testing.assert_frame_equal(mirror, served, check_exact=True)
    except AssertionError as e:
        raise _ehcvm.UnitWeightJoinError(
            f'Burkina_Faso {_FOOD_WAVE}: the cross-section copy of the unit-weight hook no '
            f'longer reproduces lsms_library.ehcvm.food_acquired_with_unit_weights on the '
            f'panel rows; update 2021-22/_/mapping.py to match ({e})') from None


def food_acquired(df):
    """``food_acquired`` post-processor: canonical reshape + ``visit = 1``.

    EHCVM fields the consumption module ONCE (its ``vague`` is a sample split
    — which households are surveyed when — not a repeated measure, and
    ``food_acquired_to_canonical`` drops it upstream).  The country's 2014 EMC
    wave DOES repeat it, four times, so ``food_acquired`` carries a ``visit``
    level; this wave gets the constant ``1`` so all three waves share one index
    shape and the country-level concat aligns.  That is exactly what
    ``build_transforms.add_visit_level`` is for.

    The panel's two unavailable last bills (exact 9,999, #2054) are decoded
    at the read (GH #1983, Burkina_Faso/_/missing_codes.yml), so the shared
    hook and its mirror price them as missing.  The cross-section runs
    through its own copy of the hook.
    """
    cross = _cross_section_rows(df)
    cross_section, df = df[cross], df[~cross]
    out = _food_acquired_with_unit_weights(df, FOOD_ACQUIRED_DERIVATION, wave='2021-22')
    _check_mirror(df, out)
    if len(cross_section):
        out = pd.concat([out, _with_unit_weights_from(cross_section, CROSS_SECTION_S07B)])
    return add_visit_level(out, visit=1)


def _component_reads(wave_obj, spec):
    """``[(file, frame)]``: each ``food_acquired`` source file read with its own
    per-file override, as ``Wave.grab_data`` reads it."""
    mapping = wave_obj.column_mapping('food_acquired', spec)
    mapping.pop('df_edit', None)
    mapping.pop('datetime_specs', None)
    return [(fn, tools.df_data_grabber(str(wave_obj.file_path / 'Data' / fn),
                                       cols['idxvars'], **cols['myvars']))
            for fn, cols in mapping.items()]


def _last_purchase_answers(wave):
    """``[(file, frame)]``: ehcvm.inputs_last_purchase, one frame per source file."""
    from lsms_library.country import Country
    wave_obj = Country('Burkina_Faso')[wave]
    spec = dict(wave_obj.resources['food_acquired'])
    spec['idxvars'] = {k: v for k, v in spec['idxvars'].items() if k in ('i', 'j')}
    spec['myvars'] = {name: name for name in _ehcvm.RAW_VARIABLES}
    out = []
    for fn, frame in _component_reads(wave_obj, spec):
        frame = frame.reset_index()
        frame['t'] = wave
        frame = frame.set_index(['t', 'i', 'j'])[_ehcvm.RAW_VARIABLES]
        out.append((fn, _ehcvm._normalise_index_as_served(frame, wave_obj)))
    return out


def _extracted_units(wave, fn, quantity):
    """ehcvm._extracted_units for one source file."""
    from lsms_library.country import Country
    wave_obj = Country('Burkina_Faso')[wave]
    spec = dict(wave_obj.resources['food_acquired'])
    spec['idxvars'] = {k: v for k, v in spec['idxvars'].items() if k == 'u'}
    spec['myvars'] = {'s07bq03a': 's07bq03a'}
    frame = dict(_component_reads(wave_obj, spec))[fn]
    read = pd.to_numeric(frame['s07bq03a'], errors='coerce').to_numpy(dtype=float)
    if not np.array_equal(read, quantity, equal_nan=True):
        raise _ehcvm.UnitWeightJoinError(
            f'Burkina_Faso {wave}: the extraction of u is not {fn} row for row')
    return np.asarray(_ehcvm._normalise_index_as_served(frame, wave_obj)
                      .index.get_level_values('u'), dtype=object)


def inputs_food_acquired(wave):
    """The registry `inputs` callable: raw section-7B answers at (t, i, j).

    A wave-level wrapper rather than a `functools.partial` in the country
    module, so that binding the country name does not put this code in
    Burkina_Faso/_/burkina_faso.py -- which is in EVERY Burkina_Faso table's cache
    fingerprint.  2018-19 is ehcvm.inputs_last_purchase; 2021-22 is the same read
    over both source files (GH #1276).
    """
    if wave != _FOOD_WAVE:
        return _inputs_last_purchase('Burkina_Faso', wave)
    return pd.concat([frame for _, frame in _last_purchase_answers(wave)])


def inputs_food_acquired_unit_weight(wave):
    """The registry `inputs` callable of the unit-weight derivation (GH #1452).

    2018-19 is ehcvm.inputs_unit_weight; 2021-22 is the same frame built from each
    source file against that file, then stacked (GH #1276).
    """
    if wave != _FOOD_WAVE:
        return _inputs_unit_weight('Burkina_Faso', wave)
    weights = _national_weights()
    parts = []
    for fn, answers in _last_purchase_answers(wave):
        out = answers[[c for c in _ehcvm.NSU_RAW_VARIABLES if c != 's07bq01']].copy()
        raw = tools.get_dataframe(_food_data_dir() / fn, convert_categoricals=False)
        if len(raw) != len(out):
            raise _ehcvm.UnitWeightJoinError(
                f'Burkina_Faso {wave}: {len(out)} input rows, {len(raw)} in {fn}')
        raw_q = pd.to_numeric(raw['s07bq03a'], errors='coerce').to_numpy(dtype=float)
        if not np.array_equal(pd.to_numeric(out['s07bq03a'], errors='coerce').to_numpy(dtype=float),
                              raw_q, equal_nan=True):
            raise _ehcvm.UnitWeightJoinError(
                f'Burkina_Faso {wave}: the input frame is not {fn} row for row')
        labels = _ehcvm._served_labels('Burkina_Faso', _extracted_units(wave, fn, raw_q))
        out.insert(0, 's07bq01', raw['s07bq01'].to_numpy())
        out['unit_code'] = raw['s07bq03b'].to_numpy()
        out['size_code'] = raw['s07bq03c'].to_numpy()
        out['nsu_kg_per_unit'] = _ehcvm.derive_nsu_kg_factor(
            raw['s07bq01'], raw['s07bq03b'], raw['s07bq03c'], labels.to_numpy(), weights)
        out['stated_kg'] = labels.map(_ehcvm._stated_kg).to_numpy(dtype=float)
        found = out['nsu_kg_per_unit'].notna().to_numpy()
        # The table's own wave: every weight is joined on the code.
        out['nsu_join'] = pd.Series(np.where(found, 'code', None), index=out.index, dtype='string')
        parts.append(out)
    return pd.concat(parts)

# ---------------------------------------------------------------------------
# cluster_features: a panel grappe's 2018-19 fix (GH #1057)
# ---------------------------------------------------------------------------
#
# 2021-22 ships no cluster GPS: no grappe file in either catalog entry, and the
# panel cover's GPS__* are 0 of 3,227 populated.  The panel re-interviews
# households "tracked within the EA" (bid_bfa_ehcvm2.pdf p. 4) and grappe ==
# grappe_EHCVM1 for all 3,227, so a panel grappe IS a 2018-19 EA and the fix
# carries.  Three grappes name a different province in the two waves, which puts
# that identity in doubt for them (GH #1059), six carry a fix far from their own
# parcels, and three carry a copy of another grappe's reading, so all twelve stay NA
# by ruling.  The cross-section has no 2018-19 antecedent; its household GPS is not a
# cluster fix.
PANEL_GPS_DERIVATION = 'Burkina_Faso::cluster_features::panel-grappe-gps-from-2018-19'

# Seno/Yagha, Poni/Noumbiel, Kompienga/Gourma.  The first two have a 2018-19 fix;
# the third has none, so its exclusion changes nothing served.
_GPS_PROVINCE_CHANGED_GRAPPES = ('19', '365', '549')

# The fix lies more than 25 km from the median of the grappe's own 2021-22 parcels
# (s16aq46; km 104.7, 103.7, 51.4, 44.5, 29.3, 28.8), where the median carried grappe
# is 1.6 km away.  Ruling of 2026-11-04.  The list is literal so that a build never
# reads s16a; tests/test_gh1060_1057_burkina_cluster_features.py recomputes it from
# the parcels.
_GPS_FAR_FROM_PARCELS_GRAPPES = ('103', '104', '240', '237', '229', '226')

# Rounded copies of another grappe's reading, so not a reading of this grappe in either
# wave: 2018-19/_/mapping.py withholds them there.  Ruling of 2026-11-05.  226, 237, 240
# and 365 are copies too, and are listed above.
_GPS_COPIED_READING_GRAPPES = ('216', '218', '350')

_GPS_NOT_CARRIED_GRAPPES = (_GPS_PROVINCE_CHANGED_GRAPPES + _GPS_FAR_FROM_PARCELS_GRAPPES
                            + _GPS_COPIED_READING_GRAPPES)

_GPS_COLUMNS = {'Latitude': 'coordonnes_gps__Latitude',
                'Longitude': 'coordonnes_gps__Longitude'}


def derive_panel_grappe_gps(df):
    """Keep a panel grappe's 2018-19 fix, and stamp the rows that carry one.

    Takes the merged frame: the ``v`` index level, and ``Latitude`` / ``Longitude``
    from ``df_geo``.  Blanks the excluded grappes, then stamps ``Derivation`` on
    every row still carrying a coordinate.  Row order is preserved.  With neither
    column present (``df_geo`` could not be fetched, which the GH #675 drop stamp
    reports) there is nothing carried and nothing to stamp.
    """
    out = df.copy()
    present = [c for c in _GPS_COLUMNS if c in out.columns]
    if not present:
        return out
    excluded = out.index.get_level_values('v').isin(_GPS_NOT_CARRIED_GRAPPES)
    out.loc[excluded, present] = np.nan
    carried = out[present].notna().any(axis=1).to_numpy()
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out.loc[carried, 'Derivation'] = PANEL_GPS_DERIVATION
    return out


def cluster_features(df):
    """``cluster_features`` post-processor: see :func:`derive_panel_grappe_gps`."""
    return derive_panel_grappe_gps(df)


def inputs_cluster_features(wave='2021-22'):
    """The registry `inputs` callable: the 2018-19 fix behind each row that carries
    one, one row per grappe, at ``(t, v)`` with ``t`` the wave it is served in.

    ``grappe_EHCVM1`` is the panel cover's own pointer to the 2018-19 grappe, the
    link the construction rests on.  An excluded grappe's fix is not returned,
    because no served row was computed from it.
    """
    if wave != '2021-22':
        raise ValueError(f'{PANEL_GPS_DERIVATION} covers 2021-22 only, not {wave!r}')
    from lsms_library.paths import countries_root
    root = countries_root() / 'Burkina_Faso'
    gps = tools.get_dataframe(root / '2018-19' / 'Data' / 'grappe_gps_bfa2018.dta')
    cover = tools.get_dataframe(root / wave / 'Data' / 'Panel' / 's00_me_bfa2021.dta')
    out = gps[['grappe', *_GPS_COLUMNS.values()]].merge(
        cover[['grappe', 'grappe_EHCVM1']].drop_duplicates(), on='grappe')
    v = out['grappe'].map(tools.format_id)
    keep = out[list(_GPS_COLUMNS.values())].notna().any(axis=1) & ~v.isin(_GPS_NOT_CARRIED_GRAPPES)
    return out[keep].assign(t=wave, v=v[keep]).set_index(['t', 'v'])


FIES_ITEMS = ['Worried', 'HealthyDiet', 'FewFoods', 'SkippedMeal',
              'AteLess', 'RanOut', 'Hungry', 'WholeDay']


def food_security(df):
    '''
    FAO 8-item FIES post-processor (EHCVM §8A).

    The YAML maps s08aq01..08 (Oui/Non) to True/False, with
    'Ne sait pas'/'Refus' -> None.  Here we coerce each item to a
    nullable boolean and compute FIES_score = count of True across the
    8 items.  FIES_score is NaN only when ALL 8 items are NaN; otherwise
    a NaN item contributes 0 to the count (standard for the raw FIES
    affirmative-count screener).
    '''
    for c in FIES_ITEMS:
        df[c] = df[c].astype('boolean')

    items = df[FIES_ITEMS]
    score = items.sum(axis=1, skipna=True)              # True counts as 1
    all_na = items.isna().all(axis=1)
    score = score.astype('Int64')
    score[all_na] = pd.NA
    df['FIES_score'] = score
    return df


COPING_LABELS = {
    1: "Utilisation de son épargne",
    2: "Aide de parents ou d'amis",
    3: "Aide du gouvernement/l'Etat",
    4: "Aide d'organisations religieuses ou d'ONG",
    5: "Marier les enfants",
    6: "Changement des habitudes de consommation",
    7: "Achat d'aliments moins chers",
    8: "Membres actifs ont pris des emplois supplémentaires",
    9: "Membres adultes inactifs/chômeurs ont pris des emplois",
    10: "Enfants de moins de 15 ans amenés à travailler",
    11: "Les enfants ont été déscolarisés",
    12: "Migration de membres du ménage",
    13: "Réduction des dépenses de santé/d'éducation",
    14: "Obtention d'un crédit",
    15: "Vente des actifs agricoles",
    16: "Vente des biens durables du ménage",
    17: "Vente de terrain/immeubles/Maisons",
    18: "Louer/mettre ses terres en gages",
    19: "Vente du stock de vivres",
    20: "Pratique plus importante des activités de pêche",
    21: "Vente de bétail",
    22: "Confiage des enfants à d'autres ménages",
    23: "Engagé dans des activités spirituelles",
    24: "Pratique de la culture de contre saison",
    25: "Autre stratégie",
    26: "Aucune stratégie",
}


def Age(value):
    '''
    Convert French month names to integers for the DOB components.

    Burkina Faso s01q03b (month) uses French month names when loaded via DVC
    with convert_categoricals=True (e.g. 'Janvier', 'Février', ..., 'Décembre').
    'Ne sait pas' ('don't know') is the sentinel for unknown month; it maps to
    None so age_handler falls back to year-only age computation.
    Returns a list [s01q04a, s01q03a(day), s01q03b(month int), s01q03c(year)].

    Pass scalar inputs through for callers that bind this formatter by
    name (#321). The 2021-22 assets declaration now maps s12q07 explicitly
    (#2058), so its years of possession bypass this roster formatter.
    '''
    if not isinstance(value, pd.Series):
        return value
    month_map = {'Janvier': 1, 'Février': 2, 'Mars': 3, 'Avril': 4, 'Mai': 5,
                 'Juin': 6, 'Juillet': 7, 'Août': 8, 'Septembre': 9,
                 'Octobre': 10, 'Novembre': 11, 'Décembre': 12}
    result = list(value)
    result[2] = month_map.get(value.iloc[2])
    return result


#: s01q00aa (is [NAME] still a member of the household?), as the held panel file decodes
#: it (OUI / NON).  The cross-section carries the column, blank on all 47,090 rows.
_STILL_MEMBER = {'oui': True, 'non': False}


def departed_members(still_member, reason, months):
    '''GH #1565 (ruling @ligon 2026-12-01, the Guinea-Bissau form): the leavers the panel
    s01 lists are served, flagged.  Returns ``(Departed, DepartureReason)``.

    ``Departed`` is True where s01q00aa says NON and False on every other row, including
    the rows the question was not put to (new panel members, the whole cross-section).
    ``DepartureReason`` is s01q00b's own value label, filled only on a departed row.  Two
    refusals keep the rule what it was measured to be (held panel s01, 2026-12-02: 4,161
    NON, the same 4,161 rows carry a reason and every other payload column blank):

    * a reason on a row that has not left (the reason belongs to a leaver only);
    * a ``MonthsSpent`` answer on a leaver.  The ruling serves a leaver's MonthsSpent as
      NA so household_characteristics and household size do not change; none is
      recorded, so nothing is withheld here.  Were one recorded, withholding it would be
      a construction needing its own registry key, as Guinea-Bissau's
      ``departed-monthsspent-withheld``.'''
    still = pd.Series(still_member).astype('string').str.strip().str.lower()
    unknown = sorted(set(still.dropna()) - set(_STILL_MEMBER))
    if unknown:
        raise ValueError(f'Burkina_Faso 2021-22 s01q00aa: unknown answers {unknown}')
    gone = ~still.map(_STILL_MEMBER).fillna(True).astype(bool).to_numpy()
    # Positional throughout: the three inputs are columns of one frame, row for row.
    reason = pd.Series(np.asarray(reason, dtype=object), index=still.index,
                       dtype='string').str.strip()
    stray = int((reason.notna().to_numpy() & ~gone).sum())
    if stray:
        raise ValueError(f'Burkina_Faso 2021-22 s01q00b: a departure reason on {stray} '
                         'row(s) that s01q00aa does not record as having left')
    answered = int((pd.notna(np.asarray(months, dtype=object)) & gone).sum())
    if answered:
        raise ValueError(f'Burkina_Faso 2021-22: {answered} leaver(s) carry an s01q12 '
                         'answer; withholding it needs a registered derivation key')
    return pd.Series(gone, index=still.index, dtype='boolean'), reason.where(gone)


def household_roster(df):
    '''
    Recover Age from date-of-birth components when s01q04a is null, and flag the
    leavers (``departed_members``, GH #1565).

    Age list in data_info.yml: [s01q04a, s01q03a(day), s01q03b(month), s01q03c(year)].
    s01q03b uses French month names (Janvier…Décembre) after categorical conversion;
    the Age() function above maps them to integers.  'Ne sait pas' maps to None, so
    age_handler falls back to year-only computation.
    A birth year after the visit's leaves the age unknown.

    A leaver's row is blank but for the flag and the reason; without them the framework's
    all-null finalizer deleted it (country.py, _finalize_result).
    '''
    df = df.copy()
    departed, reason = departed_members(df['StillMember'], df['DepartureReason'],
                                        df['MonthsSpent'])
    df['Departed'], df['DepartureReason'] = departed.array, reason.array
    df = df.drop(columns=['StillMember'])

    def _age_from_row(x):
        age_raw = x["Age"][0]
        # Pass None for missing/negative direct-age so age_handler falls through to DOB columns
        try:
            age_val = None if (pd.notna(age_raw) and int(float(age_raw)) < 0) else age_raw
        except OverflowError:
            age_val = None
        result = tools.age_handler(age=age_val, d=x["Age"][1], m=x["Age"][2], y=x["Age"][3],
                                   interview_date=x["interview_date"], interview_year=2021)
        # A baby born in the year of the visit is 0 (ruling 31(a)); age_handler gives NaN,
        # never a negative age, for a birth date after the visit.
        return tools.infant_age(result, x["Age"][3], x["interview_date"])

    df["Age"] = df.apply(_age_from_row, axis=1)
    df = df.drop('interview_date', axis='columns')
    return df


from pathlib import Path as _ShockPath  # noqa: E402
# GH #1917: one row per experienced shock.  The occurrence rule is the
# country's (``../../_/burkina_faso_shocks.py``), which ``../../_/mapping.py``
# also binds as the hook of the waves that have none of their own.
import lsms_library._formatting_leaf as _formatting_leaf  # noqa: E402
_experienced_shocks = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'burkina_faso_shocks.py',
    'experienced_shocks')
# Marks a row whose coping grid was answered, before the grid becomes the coping
# set or positions (NA on a row that chose nothing): membership evidence only.
_mark_coping_grid = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'burkina_faso_shocks.py',
    'mark_coping_grid')


def shocks(df):
    df = _mark_coping_grid(df)
    cope_cols = [c for c in df.columns if c.startswith('Cope')]

    how_coped = {0: [], 1: [], 2: []}
    for _, row in df[cope_cols].iterrows():
        # Unlabelled in this file, but the values are the instrument's ranks:
        # every row holds 1, 1-2 or 1-2-3, and code 25 keeps its rank (GH #1556).
        ranked = []
        for c in cope_cols:
            num = int(c.replace('Cope', ''))
            val = row[c]
            try:
                val = float(val)
            except (ValueError, TypeError):
                continue
            if val >= 1:
                ranked.append((val, COPING_LABELS.get(num, f'Strategy {num}')))
        ranked.sort(key=lambda x: x[0])
        found = [label for _, label in ranked]
        for k in range(3):
            how_coped[k].append(found[k] if k < len(found) else np.nan)

    df['HowCoped0'] = how_coped[0]
    df['HowCoped1'] = how_coped[1]
    df['HowCoped2'] = how_coped[2]
    df = df.drop(columns=cope_cols)
    return _experienced_shocks(df)


# --- crop_production (GH #1436 second residual, #824, #1437) -------------------------
#
# The 2021-22 builder is crop_production.py beside this file; these helpers are shared
# with the registry `inputs` callables below, so the decoding is written once.  Names
# carry a leading underscore, a `derive_` or an `inputs_` prefix: every callable here is
# also a formatting function keyed by its name, and none may shadow a column or a table.
#
# THE IDENTITY OF A CROP IS ITS CODE.  s16cq04 ("Id in cultures") and s16dq01 ("Id in
# culture_utilisation_annuel") are Survey Solutions roster ids, and the code is the link
# between them: every one of the 6,603 s16d crop records has an s16c line of the same
# code in the same household (5,080 do by label), the 23 s16d code-55 records all sit
# with s16c code-55 lines and none with 65, and the 24 code-65 records all sit with 65
# (measured 2026-11-13).  The two files carry DIFFERENT value-label sets: s16c says
# 3 'Riz', 8 'Niébé/Haricot', 9 'Voandzou (pois de terre)', 27 'Laitue (salade)', 53
# 'Agrume', 54 'Manguier', 55 'Autre (à préciser)' and leaves 58, 64, 65 bare; s16d says
# 3 'Riz Paddy', 8 'Niébé', 9 'Voandzou', 27 'Laitue', 65 'Autre (à préciser)' and leaves
# 53-58 and 64 bare.  s16c's set is the list that ends at 55 'Autre' (Burkina 2018-19,
# Niger and Cote d'Ivoire 2021-22); the codes the file holds are those of the list that
# runs to 65 (Mali, Togo, Benin, Senegal, Guinea-Bissau 2021-22: 55 Anacarde / Caju, 58
# Banane douce, 64 Soja, 65 Autre).  So a sale is matched to its harvest lines by CODE:
# by label, 332 of the 1,548 sales find no line, by code none.
#
# The served label is the harvest file's own, through harmonize_food as in 2018-19,
# except (and but for the four display aliases of CROP_DISPLAY_ALIASES, GH #1723,
# applied to the decoded label AFTER this selection and never to a join):
# * 55, 58 and 64, whose s16c label is wrong or absent, take the label the file's own
#   roster text gives them (CROP_CODES_FROM_TEXT, registered as
#   Burkina_Faso::crop_production::crop-code-from-roster-text);
# * a code s16c leaves bare takes s16d's label (65 'Autre (à préciser)');
# * a code neither file labels, or whose label the other file gives to a different code,
#   keeps its source-qualified identity (none today).

KEY_HH_CROP_SALE = 'Burkina_Faso::crop_production::hh-crop-sale-single-row'
KEY_HARVEST_TO_DATE = 'Burkina_Faso::crop_production::harvest-to-date'
KEY_HARVEST_DISPOSITIONS = 'Burkina_Faso::crop_production::harvest-from-dispositions'
KEY_CROP_FROM_TEXT = 'Burkina_Faso::crop_production::crop-code-from-roster-text'
KEY_SURVEY_KG = 'Burkina_Faso::crop_production::survey-kg-estimate'
KEY_SOLD_KG = 'Burkina_Faso::crop_production::sold-kg-estimate'
KEY_BLANK_STOCK_WITHHELD = 'Burkina_Faso::crop_production::blank-stock-total-withheld'
_CROP_WAVE = '2021-22'
FARM_LEVEL = 'Farm-level'
CROP_OBS_NA = 'unresolved_observation'

#: THE SURVEY'S KILOGRAMS (GH #1722, ruling @ligon 2026-12-01, "serve both kilogram
#: fields").  s16cq16c, "16C.16c. Estimation Quantite totale UML en kg", is the line's
#: harvest in kg, and s16dq05c, "16D.05c. Estimation Quantite totale UML en kg du produit
#: vendu", the sale's, both TOTALS (Mali's and Niger's rule, GH #1436 / #1560).  The held
#: release (6224 v01 by content) labels neither value and the 6224 DDI declares no
#: category or range for either.  s16cq16c holds no code; s16dq05c holds the module's
#: code (S16D_CODES) on 4 sales.  Counts: Burkina_Faso/_/CONTENTS.org, 2026-12-01.
#:
#: THE s16d CODE (ruling @ligon 2026-12-01 on GH #1722, "Mask 9999 throughout s16d"; the
#: treatment of Niger's ruled 9999, 2026-11-12 "Sold-kg details" (b)).  s16d writes 9999,
#: unlabelled and undeclared in the DDI, for an amount it does not know: on s16dq02a
#: (consumed, 17 records), s16dq03a (given, 2), s16dq05a (sold, 3), s16dq05c (sold kg, 4)
#: and s16dq18 (the expected unit price, 16, which no builder reads); s16dq13a, s16dq17a,
#: s16dq06 and s16dq10 hold none.  An s16d QUANTITY (S16D_QUANTITIES: the 6224 DDI's
#: continuous two-decimal "quantite" answers and the kg) is read through _s16d_quantity,
#: NA on the code.  One value to remove to reverse it.
S16D_CODES = (9999,)
S16D_QUANTITIES = ('s16dq02a', 's16dq03a', 's16dq05a', 's16dq05c', 's16dq13a', 's16dq17a')


def _s16d_quantity(values):
    """An s16d quantity as float64, NA on the module's code (S16D_CODES)."""
    q = pd.to_numeric(values, errors='coerce').astype('float64')
    return q.mask(q.isin(S16D_CODES))


def _s16d_coded(records_codes, fields):
    """True on an s16d record any of whose ``fields`` holds the module's code."""
    return pd.concat([pd.to_numeric(records_codes[v], errors='coerce').isin(S16D_CODES)
                      for v in fields], axis=1).any(axis=1)


def derive_survey_kg_estimate(kilograms, quantity):
    """2021-22 s16cq16c -> ``Quantity_kg``: THE IDENTITY, bar a 0 beside a positive
    s16cq16a, which is no answer rather than a harvest of nothing and is NA (8 rows).
    Registered as Burkina_Faso::crop_production::survey-kg-estimate.  Returns float64."""
    kg = pd.to_numeric(kilograms, errors='coerce').astype('float64')
    return kg.mask(kg.eq(0) & pd.to_numeric(quantity, errors='coerce').gt(0))


def derive_sold_kg_estimate(kilograms, quantity_sold, value_sold):
    """2021-22 s16dq05c -> ``Quantity_sold_kg``: the sale's kilograms, a TOTAL, as
    recorded, never divided into a factor.  NA on the module's code (S16D_CODES, 4 sales)
    and on a 0 on a SALE, a record with a positive sold quantity (s16dq05a, read through
    the same code mask) or a positive value (s16dq06): a sale of nothing is no answer (11
    sales, every one with a positive value; 9 beside a positive sold quantity and 2 beside
    a coded one).  Registered as Burkina_Faso::crop_production::sold-kg-estimate.
    Returns float64."""
    kg = _s16d_quantity(kilograms)
    sale = (_s16d_quantity(quantity_sold).gt(0)
            | pd.to_numeric(value_sold, errors='coerce').gt(0))
    return kg.mask(kg.eq(0) & sale)

#: Codes labelled from the file's own roster text (s16cq03b, "Roster list question", the
#: enumerator's name for the line), measured 2026-11-13 on s16c_me_bfa2021.dta: 55 names
#: anacarde / cajou on 54 of 59 lines, whose households are in Cascades 26, Hauts-Bassins
#: 17, Sud-Ouest 12 and Centre-Ouest 2, the cashew belt; 58 names banane on 5 of 5; 64
#: names soja / soya on 88 of 92.  The labels are those of the 2021-22 EHCVM-2 list the
#: codes come from (Mali, Togo, Benin, Senegal).  Ruling default (coordinator, 2026-11-13,
#: "labelled from the file's own free text", basis derived-from-data).
CROP_CODES_FROM_TEXT = {55: 'Anacarde', 58: 'Banane douce', 64: 'Soja'}

#: Display aliases, 2021-22 only (GH #1723; ruling @ligon 2026-11-25, "Align all four crop
#: labels"): ``{code: (the label the code decodes to, the label served)}``.  s16c carries
#: the labels of the list that ends at 55; for these four codes s16d's own value label and
#: 2018-19's served spelling are the right-hand word (_/CONTENTS.org, the 2026-11-13 table),
#: so 2021-22 serves it and a crop keeps one spelling across the two EHCVM waves and
#: across plot_inputs' seed crops (GH #1119).  An alias is bound to the CODE and to the
#: decoded label together: it renames nothing else, changes no code, join, quantity,
#: Derivation key or raw answer, and is applied in _crop_label_table only, the one table
#: the builder and every `inputs_` helper read.  Not a registered derivation: no value is
#: computed, and the served word is a source label of the same code, as for code 65.
CROP_DISPLAY_ALIASES = {
    3: ('Riz', 'Riz Paddy'),
    8: ('Niébé/Haricot', 'Niébé'),
    9: ('Voandzou (pois de terre)', 'Voandzou'),
    27: ('Laitue (salade)', 'Laitue'),
}


class CropAliasError(Exception):
    """A display alias met a label it is not bound to, or would fold two codes into one
    crop.  An ``Exception`` and no builtin subclass, so no handler reads it as absence."""


#: The four s16d dispositions, each with its quantity <var>a and unit <var>b.
_DISPOSITION_UNITS = ('s16dq02b', 's16dq03b', 's16dq05b', 's16dq13b')


def _crop_household_ids(frame):
    """The native 2021-22 panel `i`: burkina_faso.i's rule, grappe + menage.zfill(3).
    The framework walks it to the 2018-19 id exactly once (updated_ids.json)."""
    return pd.Series([tools.format_id(g) + tools.format_id(m, zeropadding=3)
                      for g, m in zip(frame['grappe'], frame['menage'])],
                     index=frame.index, dtype='string')


def _crop_plot_ids(frame):
    """`{s16cq02}_{s16cq03}`: the spelling of plot_features' plot_id."""
    return (frame['s16cq02'].apply(tools.format_id).astype('string') + '_'
            + frame['s16cq03'].apply(tools.format_id).astype('string'))


def _crop_row_observations(n_rows, source_path, *, script_path):
    """Constructed ``row:<fingerprint>:<n>`` tokens for s16c, which records no line id
    (the Niger 2021-22 rule, GH #1360).  ``n`` is the zero-based row of the file as read,
    BEFORE any filter, so a token names one physical line of one held release; the
    fingerprint is ``source_fingerprint`` of the literal path the script reads, and a
    source without a DVC sidecar is refused."""
    from pathlib import Path

    from lsms_library.local_tools import source_fingerprint
    path = Path(source_path)
    if not path.is_absolute():
        path = Path(script_path).resolve().parent / path
    reference = source_fingerprint(path.resolve())
    if not reference.startswith('dvc:'):
        raise ValueError('Burkina_Faso constructed crop observations require a declared sidecar')
    return 'row:' + reference + ':' + pd.Series(np.arange(n_rows)).astype('string')


def _code_labels(labelled, codes, field):
    """``{code: label or None}`` of one variable, from its labelled and numeric reads.
    A code the file leaves bare (the labelled read returns the number) maps to None.
    Refuses a code read with two different labels, and a code that is not a whole number,
    which `int` would fold onto another code (GH #1976)."""
    num = pd.to_numeric(codes, errors='coerce')
    broken = sorted(num[num.notna() & num.mod(1).ne(0)].unique())
    if broken:
        raise ValueError(f'{field}: codes that are not whole numbers: {broken}')
    text = labelled.astype('string').str.strip()
    out = {}
    for code, label in zip(num, text):
        if pd.isna(code):
            continue
        code = int(code)
        bare = pd.isna(label) or pd.to_numeric(pd.Series([label]), errors='coerce').eq(code).iloc[0]
        out.setdefault(code, set()).add(None if bare else str(label))
    bad = sorted(c for c, labels in out.items() if len(labels) > 1)
    if bad:
        raise ValueError(f'{field}: codes read with two labels: {bad}')
    return {c: next(iter(labels)) for c, labels in sorted(out.items())}


def _qualified(field, code):
    return f'Unknown [Burkina_Faso {_CROP_WAVE} {field}={int(code)}]'


def derive_crop_code_label(code, harvest_labels, record_labels):
    """The served crop of one 2021-22 code (see the block comment above): the roster-text
    label for a code in CROP_CODES_FROM_TEXT, else s16c's label unless s16d gives that
    word to another code, else s16d's label, else the source-qualified identity."""
    code = int(code)
    if code in CROP_CODES_FROM_TEXT:
        return CROP_CODES_FROM_TEXT[code]
    claimed = {}
    for c, label in record_labels.items():
        if label is not None:
            claimed.setdefault(label, set()).add(c)
    label = harvest_labels.get(code)
    if label is not None and not (claimed.get(label, {code}) - {code}):
        return label
    other = record_labels.get(code)
    if label is None and other is not None:
        return other
    return _qualified('s16cq04', code)


def _crop_display_aliases(decoded, harvest_labels, record_labels):
    """``decoded`` (``{code: label}`` from derive_crop_code_label) with the four display
    aliases of CROP_DISPLAY_ALIASES applied (GH #1723).  Each alias is bound to its code
    AND the label that code decodes to:

    * a code the wave does not hold is skipped, and the same word on any other code is
      left alone;
    * a code already decoding to the served word is left as it is;
    * a code decoding to anything else, or labelled by s16d with a third word, is refused
      (a silent pass would split the crop across waves again);
    * an alias whose served word is the decoded label, or either file's own label, of a
      DIFFERENT code is refused: it would fold two codes into one crop.

    Codes 55, 58, 64 and 65 are not aliased and may not be: their labels are settled by
    derive_crop_code_label."""
    special = sorted(set(CROP_DISPLAY_ALIASES) & (set(CROP_CODES_FROM_TEXT) | {65}))
    if special:
        raise CropAliasError(f'crop display alias on a specially labelled code: {special}')
    out = dict(decoded)
    for code, (expected, served) in CROP_DISPLAY_ALIASES.items():
        if code not in decoded:
            continue
        label = decoded[code]
        other_file = record_labels.get(code)
        if label not in (expected, served) or other_file not in (None, expected, served):
            raise CropAliasError(
                f'crop code {code}: the alias is bound to {expected!r}, but the code '
                f'decodes to {label!r} (s16d: {other_file!r})')
        clash = sorted(c for c in set(decoded) | set(harvest_labels) | set(record_labels)
                       if c != code and served in (decoded.get(c), harvest_labels.get(c),
                                                   record_labels.get(c)))
        if clash:
            raise CropAliasError(
                f'crop code {code}: {served!r} already names code(s) {clash}; the alias '
                'would fold two codes into one crop')
        out[code] = served
    return out


def _crop_label_table(harvest_labels, record_labels, food_map):
    """``{code: served crop label}`` for the wave: the decoded label, its display alias
    where one is bound (GH #1723), then harmonize_food, as 2018-19 passes its own."""
    codes = sorted(set(harvest_labels) | set(record_labels) | set(CROP_CODES_FROM_TEXT))
    decoded = _crop_display_aliases(
        {code: derive_crop_code_label(code, harvest_labels, record_labels) for code in codes},
        harvest_labels, record_labels)
    table = {code: food_map.get(label, label) for code, label in decoded.items()}
    # harmonize_food (which passes the four served words through today, as it does for
    # 2018-19) may not fold an aliased crop onto another code's.
    for code in CROP_DISPLAY_ALIASES:
        shared = sorted(c for c, label in table.items()
                        if code in table and c != code and label == table[code])
        if shared:
            raise CropAliasError(
                f'crop code {code}: served {table[code]!r} is also code(s) {shared}')
    return table


#: The one label on which the five unit fields differ: s16d's word for unit 3.
_UNIT_LABEL_ALIASES = {'Yorouba': 'Plat Yoruba'}


def _unit_code_table(pairs):
    """``{code: label}`` for the UML codes of the 2021-22 crop unit fields, read as one list:
    the harvest field's label first (``pairs`` is ordered), else the first other field
    that labels the code, else the qualified identity ``UML=<code>``.  Each field has its
    own value-label set; all five label codes 1-7 alike but for spelling (3: 'Plat
    Yoruba' in s16c, 'Yorouba' in s16d) and none labels a code above 7, so that a bare
    code means one unit in every field is ASSUMED, not shown (measured 2026-11-13).  Two
    fields labelling a code differently are refused, because the table would keep the
    first label and serve the other field's answers in the wrong unit (GH #1976)."""
    table = {}
    for labels in pairs:
        for code, label in labels.items():
            if label is None:
                continue
            first = table.setdefault(code, label)
            if len({_UNIT_LABEL_ALIASES.get(x, x) for x in (first, label)}) > 1:
                raise ValueError(f'crop unit code {code}: the fields label it both '
                                 f'{first!r} and {label!r}')
    for labels in pairs:
        for code in labels:
            table.setdefault(code, _qualified('UML', code))
    return table


def _served_units(codes, table):
    """Unit codes -> the label the API serves for them (the merged read-path `u` table,
    ehcvm.served_unit_labels), so `u`, Unit_sold and the dispositions share one
    vocabulary ('Kilogramme' -> 'Kg', as the read path does).  NA stays NA."""
    from lsms_library.ehcvm import served_unit_labels
    num = pd.to_numeric(codes, errors='coerce')
    raw = pd.Series([pd.NA if pd.isna(c) else table[int(c)] for c in num],
                    index=codes.index, dtype='string')
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('Burkina_Faso', known)))
    return raw.map(served).astype('string')


def _crop_maps():
    """harmonize_food and the harvest-condition table, as the 2018-19 builder reads them."""
    food = tools.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label', dirs=[str(_country_dir()) + '/'],
        **{'Preferred Label': 'Preferred Label'})
    return food


def _country_dir():
    from lsms_library.paths import countries_root
    return countries_root() / 'Burkina_Faso' / '_'


def _raw_crop_file(name):
    from lsms_library.paths import countries_root
    path = countries_root() / 'Burkina_Faso' / _CROP_WAVE / 'Data' / 'Panel' / name
    return (tools.get_dataframe(str(path), convert_categoricals=True),
            tools.get_dataframe(str(path), convert_categoricals=False))


def _crop_tables(c_lab, c_num, d_lab, d_num):
    """The crop and unit code tables of the wave, from the files as read."""
    crop = _crop_label_table(_code_labels(c_lab['s16cq04'], c_num['s16cq04'], 's16cq04'),
                             _code_labels(d_lab['s16dq01'], d_num['s16dq01'], 's16dq01'),
                             _crop_maps())
    unit = _unit_code_table(
        [_code_labels(c_lab['s16cq16b'], c_num['s16cq16b'], 's16cq16b')]
        + [_code_labels(d_lab[f], d_num[f], f) for f in _DISPOSITION_UNITS])
    return crop, unit


def _stock_yes_blank(records_codes):
    """True on an s16d record answering 16D.12 (a stock?) Oui, code 1, with no 16D.13a
    amount (GH #2202): 8 panel crop records, all with a stock unit."""
    return (pd.to_numeric(records_codes['s16dq12'], errors='coerce').eq(1)
            & pd.to_numeric(records_codes['s16dq13a'], errors='coerce').isna())


def _dispositions(records, records_codes, unit_table, *, withhold_blank_stock=True):
    """s16d, one row per (i, crop CODE), with its four dispositions on the served units.

    A record with a disposition quantity coded 9999 (18 crop records) is left out: one of
    its parts is unknown, so no sum of the others is its harvest (ruling 2026-12-01 on
    GH #1722, "Mask 9999 throughout s16d").  Masking the code and summing the rest would
    serve 14 new totals that each omit a disposition the household reported.  A code in
    the sold kilograms alone (s16dq05c) leaves the sum known and the record in.

    A record whose stock is answered Oui with no amount (:func:`_stock_yes_blank`) is left
    out for the same reason (ruling @ligon 2026-12-21 on GH #2202): 3 of its 8 records
    would otherwise give a served total that omits the stock.  ``withhold_blank_stock=False``
    keeps them, for :func:`derive_blank_stock_total_withheld` to find those 3."""
    from lsms_library.ehcvm import DISPOSITIONS
    keep = ~_s16d_coded(records_codes, [f'{var}a' for var in DISPOSITIONS]).to_numpy()
    if withhold_blank_stock:
        keep &= ~_stock_yes_blank(records_codes).to_numpy()
    records_codes = records_codes[keep]
    out = pd.DataFrame({
        'i': _crop_household_ids(records_codes).to_numpy(),
        'crop': pd.to_numeric(records_codes['s16dq01']).astype('int64').astype('string').to_numpy()})
    for var in DISPOSITIONS:
        out[f'{var}a'] = _s16d_quantity(records_codes[f'{var}a']).to_numpy()
        out[f'{var}b'] = _served_units(records_codes[f'{var}b'], unit_table).to_numpy()
    return out


def _raw_crop_frames():
    """s16c (crop rows only) and s16d (exact repeats and crop-less placeholders removed),
    each with the served t, i, crop and crop_code beside the answers as recorded, and
    s16c's served plot_id."""
    from lsms_library.ehcvm import hh_crop_records
    c_lab, c_num = _raw_crop_file('s16c_me_bfa2021.dta')
    d_lab, d_num = _raw_crop_file('s16d_me_bfa2021.dta')
    crop_table, unit_table = _crop_tables(c_lab, c_num, d_lab, d_num)
    keep = c_num['s16cq04'].notna().to_numpy()
    c_lab, c_num = c_lab[keep], c_num[keep]
    d_num = hh_crop_records(d_num)
    # A record with no crop code is the placeholder of a household with no crop (1,164).
    d_num = d_num[d_num['s16dq01'].notna()]
    d_lab = d_lab.loc[d_num.index]
    for lab, num, field in ((c_lab, c_num, 's16cq04'), (d_lab, d_num, 's16dq01')):
        lab['t'] = _CROP_WAVE
        lab['i'] = _crop_household_ids(num).to_numpy()
        lab['crop_code'] = pd.to_numeric(num[field], errors='coerce').astype('Int64').to_numpy()
        lab['crop'] = pd.array([crop_table[int(c)] for c in lab['crop_code']], dtype='string')
    c_lab['plot_id'] = _crop_plot_ids(c_num).astype(str).to_numpy()
    return c_lab, c_num, d_lab, d_num, unit_table


def inputs_hh_crop_sale(wave):
    """Registry `inputs`: the s16d sale as recorded, with the field and parcel of the one
    s16c line of the same crop CODE it went on, one row per keyed served row, at
    (t, i, plot_id, crop), the served line's grain."""
    if wave != _CROP_WAVE:
        raise ValueError(f'{KEY_HH_CROP_SALE} covers {_CROP_WAVE} only, not {wave!r}')
    from lsms_library.ehcvm import is_crop_sale
    harvest, _, records, _, _ = _raw_crop_frames()
    sold = records[is_crop_sale(_s16d_quantity(records['s16dq05a']), records['s16dq06']).to_numpy()]
    lines = harvest.groupby(['i', 'crop_code']).size()
    single = lines[lines == 1].index
    harvest = harvest[harvest.set_index(['i', 'crop_code']).index.isin(single)]
    out = sold[['t', 'i', 'crop', 'crop_code', 's16dq01', 's16dq04', 's16dq05a', 's16dq05b',
                's16dq05c', 's16dq05d', 's16dq06']].merge(
                    harvest[['i', 'crop_code', 'plot_id', 's16cq02', 's16cq03']],
                    on=['i', 'crop_code'], how='inner', validate='one_to_one')
    return out.set_index(['t', 'i', 'plot_id', 'crop'])


def inputs_harvest_to_date(wave):
    """Registry `inputs`: the unfinished s16c rows with a recorded quantity, at
    (t, i, plot_id, crop), the served line's grain."""
    if wave != _CROP_WAVE:
        raise ValueError(f'{KEY_HARVEST_TO_DATE} covers {_CROP_WAVE} only, not {wave!r}')
    harvest = _raw_crop_frames()[0]
    keep = (harvest['s16cq11'].astype('string').str.strip().eq('Non').fillna(False)
            & pd.to_numeric(harvest['s16cq16a'], errors='coerce').notna())
    return harvest.loc[keep.to_numpy(), ['t', 'i', 'plot_id', 'crop', 's16cq02', 's16cq03',
                                         's16cq11', 's16cq12', 's16cq16a', 's16cq16b',
                                         's16cq16c']].set_index(['t', 'i', 'plot_id', 'crop'])


def inputs_survey_kg_estimate(wave):
    """Registry `inputs`: the s16c lines whose s16cq16c is served, with the quantity, unit,
    state and finished answer beside the kilograms, as recorded, at (t, i, plot_id, crop),
    the served line's grain."""
    if wave != _CROP_WAVE:
        raise ValueError(f'{KEY_SURVEY_KG} covers {_CROP_WAVE} only, not {wave!r}')
    harvest = _raw_crop_frames()[0]
    keep = derive_survey_kg_estimate(harvest['s16cq16c'], harvest['s16cq16a']).notna()
    return harvest.loc[keep.to_numpy(), ['t', 'i', 'plot_id', 'crop', 's16cq02', 's16cq03',
                                         's16cq11', 's16cq16a', 's16cq16b', 's16cq16c',
                                         's16cq16d']].set_index(['t', 'i', 'plot_id', 'crop'])


def _place_crop_records(harvest, records):
    """Label s16d inputs with the plot or Farm-level row receiving the answer."""
    lines = harvest.groupby(['i', 'crop_code'])['plot_id'].agg(['size', 'first'])
    placed = lines.reindex(pd.MultiIndex.from_arrays([records['i'], records['crop_code']]))
    return records.assign(plot_id=np.where(
        placed['size'].to_numpy() == 1, placed['first'].to_numpy(), FARM_LEVEL))


def inputs_sold_kg_estimate(wave):
    """Registry `inputs`: the s16d sales whose s16dq05c is served, as recorded, at
    (t, i, plot_id, crop): the crop's single s16c line, or 'Farm-level' for a crop on two
    or more lines, as the sale is placed."""
    if wave != _CROP_WAVE:
        raise ValueError(f'{KEY_SOLD_KG} covers {_CROP_WAVE} only, not {wave!r}')
    from lsms_library.ehcvm import is_crop_sale
    harvest, _, records, _, _ = _raw_crop_frames()
    keep = (is_crop_sale(_s16d_quantity(records['s16dq05a']), records['s16dq06'])
            & derive_sold_kg_estimate(records['s16dq05c'], records['s16dq05a'],
                                      records['s16dq06']).notna())
    out = _place_crop_records(harvest, records[keep.to_numpy()])
    return out[['t', 'i', 'plot_id', 'crop', 's16dq01', 's16dq04', 's16dq05a', 's16dq05b',
                's16dq05c', 's16dq06']].set_index(['t', 'i', 'plot_id', 'crop'])


def _blank_stock_pairs(records_codes):
    """The (i, crop CODE) pairs holding a :func:`_stock_yes_blank` record."""
    blank = records_codes[_stock_yes_blank(records_codes).to_numpy()]
    return pd.MultiIndex.from_arrays([
        _crop_household_ids(blank).to_numpy(),
        pd.to_numeric(blank['s16dq01']).astype('int64').astype('string').to_numpy()],
        names=['i', 'crop'])


def derive_blank_stock_total_withheld(served, dispositions, blank, key):
    """Key the rows whose harvest-from-dispositions total is withheld (GH #2202).

    ``served`` is the builder's frame after :func:`ehcvm.derive_hh_crop_harvest_total`, with
    ``finished`` beside it and the crop CODE in ``crop``; ``dispositions`` is
    :func:`_dispositions` with ``withhold_blank_stock=False``; ``blank`` the pairs of
    :func:`_blank_stock_pairs`.  A blank pair that would have qualified for a total is
    keyed where the total would have gone: its single s16c line, or the crop's Farm-level
    row.  Nothing else moves: the row keeps what it had, no Quantity and its own unit, as a
    9999 total does.  A withheld total with no row to carry the key is refused (none
    today: all 3 are on a single line)."""
    from lsms_library.ehcvm import harvest_totals
    plots = served['plot_id'].ne(FARM_LEVEL).fillna(True).astype(bool).to_numpy()
    would = harvest_totals(served[plots], dispositions)
    would = would[would.index.isin(blank)]
    pair = pd.MultiIndex.from_frame(served[['i', 'crop']])
    target = ((plots & pair.isin(would.index[would['lines'].eq(1)]))
              | (~plots & pair.isin(would.index[would['lines'].gt(1)])))
    if pair[target].nunique() != len(would) or int(target.sum()) != len(would):
        raise ValueError(f'{key}: {len(would)} withheld totals, {int(target.sum())} rows to key')
    if pd.to_numeric(served.loc[target, 'Quantity'], errors='coerce').notna().any():
        raise ValueError(f'{key}: a withheld total sits on a row with a quantity')
    out = served.copy()
    derivation = out['Derivation'].astype('string').copy()
    derivation[target] = pd.array([_union_keys((value, key)) for value in derivation[target]],
                                  dtype='string')
    out['Derivation'] = derivation
    return out


def inputs_blank_stock_total_withheld(wave):
    """Registry `inputs`: the s16d record of each withheld total, its four dispositions,
    the stock answer and unit as recorded, at (t, i, plot_id, crop), the row that carries
    the key."""
    if wave != _CROP_WAVE:
        raise ValueError(f'{KEY_BLANK_STOCK_WITHHELD} covers {_CROP_WAVE} only, not {wave!r}')
    from lsms_library.ehcvm import DISPOSITIONS, harvest_totals
    harvest, _, records, records_codes, unit_table = _raw_crop_frames()
    lines = pd.DataFrame({'i': harvest['i'].to_numpy(),
                          'crop': harvest['crop_code'].astype('string').to_numpy(),
                          'Quantity': pd.to_numeric(harvest['s16cq16a'], errors='coerce').to_numpy(),
                          'finished': harvest['s16cq11'].astype('string').to_numpy()})
    would = harvest_totals(lines, _dispositions(records, records_codes, unit_table,
                                                withhold_blank_stock=False))
    would = would[would.index.isin(_blank_stock_pairs(records_codes))]
    pair = pd.MultiIndex.from_arrays([records['i'], records['crop_code'].astype('string')])
    out = _place_crop_records(harvest, records[pair.isin(would.index)])
    raw = [f'{var}{part}' for var in DISPOSITIONS for part in 'ab'] + ['s16dq12']
    return out[['t', 'i', 'plot_id', 'crop', 's16dq01'] + raw].set_index(
        ['t', 'i', 'plot_id', 'crop'])


def _crop_disposition_totals(harvest, records, records_codes, unit_table):
    """Reproduce the builder's eligible one-unit harvests, aligned with s16d."""
    from lsms_library.ehcvm import harvest_totals
    lines = pd.DataFrame({'i': harvest['i'].to_numpy(),
                          'crop': harvest['crop_code'].astype('string').to_numpy(),
                          'Quantity': pd.to_numeric(harvest['s16cq16a'], errors='coerce').to_numpy(),
                          'finished': harvest['s16cq11'].astype('string').to_numpy()})
    totals = harvest_totals(lines, _dispositions(records, records_codes, unit_table))
    pair = pd.MultiIndex.from_arrays([records['i'], records['crop_code'].astype('string')])
    return totals.reindex(pair).set_axis(records.index)


def inputs_harvest_from_dispositions(wave):
    """Registry `inputs`: the s16d answers behind each derived total, its four quantities
    and units as recorded, one row per keyed served row, at (t, i, plot_id, crop): the
    crop's single s16c line, or 'Farm-level' for a crop on two or more lines."""
    if wave != _CROP_WAVE:
        raise ValueError(f'{KEY_HARVEST_DISPOSITIONS} covers {_CROP_WAVE} only, not {wave!r}')
    from lsms_library.ehcvm import DISPOSITIONS
    harvest, _, records, records_codes, unit_table = _raw_crop_frames()
    totals = _crop_disposition_totals(harvest, records, records_codes, unit_table)
    out = _place_crop_records(harvest, records[totals['Quantity'].notna()])
    raw = [f'{var}{part}' for var in DISPOSITIONS for part in 'ab']
    return out[['t', 'i', 'plot_id', 'crop', 's16dq01'] + raw].set_index(['t', 'i', 'plot_id', 'crop'])


def harvest_container_inputs(container_units):
    """GH #1976. Reuse the recorded-kg mask and the builder's disposition placement."""
    from lsms_library.ehcvm import DISPOSITIONS
    harvest, c, records, d, unit_table = _raw_crop_frames()
    fields = ['i', 'plot_id', 'crop']
    line = harvest[fields].join(
        c[['s16cq02', 's16cq03', 's16cq04', 's16cq11', 's16cq16a', 's16cq16b', 's16cq16c']])
    line['containers'] = c['s16cq16a']
    line['container_unit'] = c['s16cq16b'].map(container_units)
    missing = derive_survey_kg_estimate(c['s16cq16c'], c['s16cq16a']).isna()

    totals = _crop_disposition_totals(harvest, records, d, unit_table)
    raw = ['s16dq01', 's16dq12'] + [f'{var}{part}' for var in DISPOSITIONS for part in 'ab']
    placed = _place_crop_records(harvest, records)[fields].join(d[raw])
    placed['containers'] = totals['Quantity']
    placed['container_unit'] = totals['u']
    return pd.concat([line.loc[missing], placed], ignore_index=True)


def plate_inputs(plate_unit):
    """2021-22 raw codes and amounts for #1963, one row per estimated role.

    All 23 recorded plate harvests already have kg in the held release.
    A plate sale can have its own estimate on a derived harvest row.
    """
    from lsms_library.ehcvm import DISPOSITIONS
    harvest, c, records, d, unit_table = _raw_crop_frames()
    totals = _crop_disposition_totals(harvest, records, d, unit_table)
    placed = _place_crop_records(harvest, records)
    fields = ['i', 'plot_id', 'crop']
    c_raw = c[['s16cq02', 's16cq03', 's16cq04', 's16cq11', 's16cq16a', 's16cq16b', 's16cq16c']]
    d_raw = d[['s16dq01', 's16dq05c', 's16dq06']
              + [f'{var}{part}' for var in DISPOSITIONS for part in 'ab']]
    line = (c['s16cq16b'].eq(3) & derive_survey_kg_estimate(c['s16cq16c'], c['s16cq16a']).isna())
    sale = (d['s16dq05b'].eq(3)
            & derive_sold_kg_estimate(d['s16dq05c'], d['s16dq05a'], d['s16dq06']).isna())
    disposition = totals['u'].eq(plate_unit).fillna(False)
    sources = placed[fields].join(d_raw)
    # Assign before selecting. Assigning a full Series to a zero-row selection
    # (all 23 plate harvests have kg) would recreate rows with empty keys.
    return pd.concat([
        harvest[fields].join(c_raw).assign(role='harvest', plates=c['s16cq16a']).loc[line],
        sources.assign(role='harvest', plates=totals['Quantity']).loc[disposition],
        sources.assign(role='sale', plates=_s16d_quantity(d['s16dq05a'])).loc[sale]])


def inputs_crop_code_from_text(wave):
    """Registry `inputs`: every row whose crop label came from the roster text, with the
    code and the text it rests on: the s16c lines of those codes at (t, i, plot_id, crop),
    and for a crop on two or more lines the s16d record a Farm-level row may carry, at
    (t, i, 'Farm-level', crop)."""
    if wave != _CROP_WAVE:
        raise ValueError(f'{KEY_CROP_FROM_TEXT} covers {_CROP_WAVE} only, not {wave!r}')
    harvest, _, records, _, _ = _raw_crop_frames()
    codes = list(CROP_CODES_FROM_TEXT)
    lines = harvest[harvest['crop_code'].isin(codes)]
    n = lines.groupby(['i', 'crop_code']).size()
    farm = records[records['crop_code'].isin(codes)].copy()
    many = pd.MultiIndex.from_arrays([farm['i'], farm['crop_code']]).isin(n[n > 1].index)
    farm = farm[many].assign(plot_id=FARM_LEVEL)
    out = pd.concat([lines[['t', 'i', 'plot_id', 'crop', 'crop_code', 's16cq04', 's16cq03b']],
                     farm[['t', 'i', 'plot_id', 'crop', 'crop_code', 's16dq01']]],
                    ignore_index=True)
    return out.set_index(['t', 'i', 'plot_id', 'crop'])


# --- crop_disposition (GH #2015, rulings @ligon 2026-12-21) ------------------------
# s16d of the panel, one record per (household, crop CODE) and no plot: consumed
# (s16dq02), given (s16dq03), sold (s16dq05, gate s16dq04) and in stock (s16dq13, gate
# s16dq12), one row per record and per use, through lsms_library.crop_disposition.
# The records are crop_production's (_raw_crop_frames: exact repeats and the 1,164
# crop-less placeholders out), and so are the id, crop label, unit and 9999 mask.  A
# quantity holding the module's code (S16D_CODES) is served NA with Response 'coded'.
# The state fold is the crop_production script's: harmonize_crop_condition_ehcvm1,
# strictly, by code.  The cross-section's s16d is not wired, as crop_production's is not.
import lsms_library.crop_disposition as _crop_disposition  # noqa: E402

KEY_DISPOSITION_CROP_FROM_TEXT = 'Burkina_Faso::crop_disposition::crop-code-from-roster-text'
#: A sale's kilograms are crop_production's (ruling Q1, 2026-12-21), through the same
#: functions: ``derive_sold_kg_estimate`` (a 0 on a sale NA, the module's code NA), then
#: a plate sale with none filled by ``burkina_faso.derive_emc_plate_kg`` (the 2014 EMC
#: kilograms per plate).  The siblings of crop_production's two keys.
KEY_DISPOSITION_SOLD_KG = 'Burkina_Faso::crop_disposition::sold-kg-estimate'
KEY_DISPOSITION_PLATE_KG = 'Burkina_Faso::crop_disposition::emc-plate-kg'
#: s16dq05b's code for 'Plat yorouba', as plate_inputs selects a plate sale
#: (burkina_faso.check_plate_codes binds the code to the served label).
_PLATE_CODE = 3
_EMC_PLATE_KG = 'lsms_library.countries.Burkina_Faso._.burkina_faso:derive_emc_plate_kg'


def _disposition_states(codes, field):
    """A state answer by code through the crop_production script's fold table; a code
    outside it is refused, a blank stays NA."""
    from lsms_library.ehcvm import crop_condition_codes
    table = tools.get_categorical_mapping(
        tablename='harmonize_crop_condition_ehcvm1', idxvars='Code',
        dirs=[str(_country_dir()) + '/'], **{'Preferred Label': 'Preferred Label'})
    table = {int(code): token for code, token in table.items()}
    if sorted(table) != [1, 2, 3, 4, 5]:
        raise _crop_disposition.CropDispositionError(
            f'harmonize_crop_condition_ehcvm1: {table}')
    num = pd.to_numeric(codes, errors='coerce')
    outside = num.notna() & ~num.isin(list(table))
    if outside.any():
        raise _crop_disposition.CropDispositionError(
            f'{field}: {int(outside.sum())} code(s) outside harmonize_crop_condition_ehcvm1')
    return crop_condition_codes(num, table)


def crop_disposition(df):
    """Every use of every s16d crop record; *df* (the YAML read of the same file) is
    used only to check that the hook read no more records than the file holds."""
    from lsms_library.ehcvm import crop_condition_labels
    c_lab, c_num, lab, num, unit_table = _raw_crop_frames()
    if len(num) > len(df) or not lab.index.equals(num.index):
        raise _crop_disposition.CropDispositionError(
            f'Burkina_Faso 2021-22 crop_disposition: {len(num)} records, YAML {len(df)} rows')
    from_text = lab['crop_code'].isin(list(CROP_CODES_FROM_TEXT)).to_numpy()
    keys = pd.DataFrame({
        't': lab['t'].to_numpy(),
        'i': lab['i'].astype('string').to_numpy(),
        'crop': lab['crop'].astype('string').to_numpy(),
        'Derivation': pd.array(np.where(from_text, KEY_DISPOSITION_CROP_FROM_TEXT, None),
                               dtype='string'),
    })
    kg, recorded, plated = _disposition_sold_kg(lab, num)
    answers = _crop_disposition.ehcvm2_answers(
        lab, num,
        quantity=lambda f: _s16d_quantity(num[f]).to_numpy(),
        coded=lambda f: _s16d_coded(num, [f]).to_numpy(),
        units=lambda f: _served_units(num[f], unit_table).to_numpy(),
        conditions=lambda f: _disposition_states(num[f], f).to_numpy(),
        condition_labels=lambda f: crop_condition_labels(lab[f]).to_numpy(),
        sold_kg=kg.to_numpy(),
        sold_derivation=pd.array(
            np.where(recorded, KEY_DISPOSITION_SOLD_KG,
                     np.where(plated, KEY_DISPOSITION_PLATE_KG, None)), dtype='string'))
    out = _crop_disposition.assemble(keys, answers, ['t', 'i', 'crop', 'use'])
    flags = _harvest_flags(
        c_lab['i'].astype(str).to_numpy(), c_lab['crop'].astype(str).to_numpy(),
        c_lab['s16cq11'].astype('string').str.strip().to_numpy(),
        (pd.to_numeric(c_num['s16cq16a'], errors='coerce').notna()
         | pd.to_numeric(c_num['s16cq16c'], errors='coerce').notna()).to_numpy())
    return _attach_harvest_flags(out, flags)


def _harvest_flags(i, crop, finished, recorded):
    """Each household-crop's s16c lines (crop_production's: crop rows only), read as
    #2015's filter reads them (ruling Q7 (a), @ligon 2026-12-22): ``harvest_finished``
    True where every line answers s16cq11 "Oui", False where any line answers
    otherwise, NA where some line is blank and none answers otherwise;
    ``harvest_recorded`` True where any line records s16cq16a (quantity harvested) or
    s16cq16c (its kilograms), else False.  Indexed (i, crop); Mali's hook reads its file
    the same way."""
    lines = pd.DataFrame({'i': i, 'crop': crop,
                          'oui': pd.Series(finished).eq('Oui').fillna(False).to_numpy(bool),
                          'other': (pd.Series(finished).notna()
                                    & pd.Series(finished).ne('Oui')).to_numpy(bool),
                          'recorded': np.asarray(recorded, dtype=bool)})
    g = lines.groupby(['i', 'crop'], sort=False)
    other, oui = g['other'].any(), g['oui'].all()
    finished = pd.array(np.where(other, False, np.where(oui, True, None)), dtype='boolean')
    return pd.DataFrame({'harvest_finished': finished,
                         'harvest_recorded': pd.array(g['recorded'].any(), dtype='boolean')},
                        index=other.index)


def _attach_harvest_flags(out, flags):
    """``harvest_finished`` / ``harvest_recorded`` on every use row of a record, from its
    household-crop's s16c lines; NA on a record with no s16c line."""
    at = pd.MultiIndex.from_arrays([out.index.get_level_values('i').astype(str),
                                    out.index.get_level_values('crop').astype(str)])
    got = flags.reindex(at)
    for col in ('harvest_finished', 'harvest_recorded'):
        out[col] = pd.array(got[col].to_numpy(), dtype='boolean')
    return out


def _disposition_sold_kg(lab, num):
    """A sale's kilograms per s16d record, by crop_production's two rules in its order:
    the recorded total (``derive_sold_kg_estimate``), then, where that is NA on a plate
    sale, the 2014 EMC estimate (``burkina_faso.derive_emc_plate_kg``, on the served
    crop label).  Returns ``(kg, recorded, plated)``: float64, and two masks."""
    from lsms_library.derivations import resolve_callable
    if not num.index.is_unique:
        raise _crop_disposition.CropDispositionError(
            'Burkina_Faso 2021-22 crop_disposition: s16d records not uniquely indexed')
    kg = derive_sold_kg_estimate(num['s16dq05c'], num['s16dq05a'], num['s16dq06'])
    recorded = kg.notna().to_numpy()
    need = (pd.to_numeric(num['s16dq05b'], errors='coerce').eq(_PLATE_CODE).fillna(False)
            & kg.isna())
    estimate = resolve_callable(_EMC_PLATE_KG)(
        _s16d_quantity(num.loc[need, 's16dq05a']),
        lab.loc[need, 'crop'].astype('string')).dropna()
    kg = kg.copy()
    kg.loc[estimate.index] = estimate
    return kg, recorded, kg.index.isin(estimate.index)


def inputs_crop_disposition_sold_kg_estimate(wave):
    """Registry `inputs` of KEY_DISPOSITION_SOLD_KG: crop_production's own (the s16d sales
    whose s16dq05c is served), at (t, i, crop), the grain of the sold row it keys."""
    return inputs_sold_kg_estimate(wave).droplevel('plot_id')


def inputs_crop_disposition_emc_plate_kg(wave):
    """Registry `inputs` of KEY_DISPOSITION_PLATE_KG: the sale role of crop_production's
    emc-plate-kg inputs (the plate count and the rate applied), at (t, i, crop)."""
    from lsms_library.derivations import resolve_callable
    raw = resolve_callable(
        'lsms_library.countries.Burkina_Faso._.burkina_faso:inputs_emc_plate_kg')(wave)
    return raw.xs('sale', level='role').droplevel('plot_id')


def inputs_crop_disposition_crop_code_from_text(wave):
    """Registry `inputs` of KEY_DISPOSITION_CROP_FROM_TEXT: the s16d records of codes 55,
    58 and 64, with the code and the s16c roster text their label rests on, at
    (t, i, crop), the served record's grain (every use row of the record carries it)."""
    if wave != _CROP_WAVE:
        raise ValueError(f'{KEY_DISPOSITION_CROP_FROM_TEXT} covers {_CROP_WAVE} only, '
                         f'not {wave!r}')
    harvest, _, records, _, _ = _raw_crop_frames()
    codes = list(CROP_CODES_FROM_TEXT)
    recs = records[records['crop_code'].isin(codes)]
    text = (harvest[harvest['crop_code'].isin(codes)]
            .groupby('crop_code')['s16cq03b'].agg(lambda s: sorted(set(s.dropna().astype(str)))))
    out = recs[['t', 'i', 'crop', 'crop_code', 's16dq01']].copy()
    out['s16cq03b'] = out['crop_code'].map(text)
    return out.set_index(['t', 'i', 'crop'])


# --- planned_crop_sales (GH #2209) ----------------------------------------------------
# What the household expects to sell from its stock, and at what unit price
# (the panel's s16d, 16D.12 to 16D.18, by household and crop).  The rules are lsms_library.planned_crop_sales'; the
# decoders are crop_disposition's (_raw_crop_frames), so a crop, unit or state reads
# the same in both tables.  A forecast is never added to harvest, sales or stocks.
import lsms_library.planned_crop_sales as _planned_crop_sales  # noqa: E402

KEY_PLANNED_CROP_FROM_TEXT = 'Burkina_Faso::planned_crop_sales::crop-code-from-roster-text'
#: An expected price of 9999 is served NA, `coded` (decided on GH #2209, 2026-12-24).  No
#: code is printed at 16D.18: the reading rests on the manual's use of 9999 for "does not
#: know" elsewhere and on 13 of the 16 records leaving the quantity blank.
PLANNED_PRICE_CODES = (9999,)


def planned_crop_sales(df):
    """One row per panel s16d record with a crop (no plot: ``Farm-level``); *df* (the YAML
    read of the same file) only checks that the hook read no more records than it holds.
    The cross-section's s16d is left out, as crop_production leaves it out (R34)."""
    from lsms_library.ehcvm import crop_condition_labels
    _, _, lab, num, unit_table = _raw_crop_frames()
    if len(num) > len(df):
        raise _planned_crop_sales.PlannedCropSalesError(
            f'Burkina_Faso 2021-22: {len(num)} s16d records, YAML {len(df)} rows')
    from_text = lab['crop_code'].isin(list(CROP_CODES_FROM_TEXT)).to_numpy()
    keys = pd.DataFrame({
        't': lab['t'].to_numpy(),
        'i': lab['i'].to_numpy(),
        'plot_id': _planned_crop_sales.FARM_LEVEL,
        'crop': lab['crop'].to_numpy(),
        'Derivation': pd.array(np.where(from_text, KEY_PLANNED_CROP_FROM_TEXT, None),
                               dtype='string'),
    })
    return _planned_crop_sales.planned_sales(
        keys, lab, num, _planned_crop_sales.EHCVM2,
        units=lambda f: _served_units(num[f], unit_table),
        conditions=lambda f: _disposition_states(num[f], f),
        condition_labels=lambda f: crop_condition_labels(lab[f]),
        quantity_codes=S16D_CODES, price_codes=PLANNED_PRICE_CODES)


def inputs_planned_crop_sales_crop_code_from_text(wave):
    """Registry `inputs` of KEY_PLANNED_CROP_FROM_TEXT: crop_disposition's inputs for the
    same codes, at (t, i, plot_id, crop), this table's grain."""
    out = inputs_crop_disposition_crop_code_from_text(wave)
    out = out.assign(plot_id=_planned_crop_sales.FARM_LEVEL)
    return out.set_index('plot_id', append=True).reorder_levels(['t', 'i', 'plot_id', 'crop'])


from lsms_library.ehcvm_transfers import private_transfers as _transfers  # noqa: E402


def private_transfers(df):
    """Join the household questions to the numbered cash receipts (#2276)."""
    return _transfers(df, 'Burkina_Faso', '2021-22')
