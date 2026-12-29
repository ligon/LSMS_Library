# Formatting functions for Niger 2021-22
import pandas as pd
import numpy as np
import lsms_library.local_tools as tools
# GH #2212: the `consumption` hook (ehcvm_welfare, served long), here and not in
# the country module, so that only the waves wiring it fold it into their hashes.
from lsms_library.consumption import ehcvm_welfare as consumption  # noqa: F401
from lsms_library.build_transforms import add_visit_level as _add_visit_level

# The country module holds the shared `u` sentinel (GH #842).  Wave modules
# are imported by the framework with the country `_/` on sys.path, so this is
# the same import shape the wave-level build scripts use.
import sys as _sys
from pathlib import Path as _Path
_sys.path.append(str(_Path(__file__).resolve().parents[2] / '_'))
from niger import fill_missing_u as _fill_missing_u  # noqa: E402
from lsms_library.transformations import (
    food_acquired_to_canonical as _food_acquired_canonical)

from lsms_library.ehcvm import (
    coping_autre_rank_key as _coping_autre_rank_key,
    derive_coping_autre_rank as _derive_coping_autre_rank,
    inputs_coping_autre_rank as _inputs_coping_autre_rank,
)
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
# and Niger/_/derivations.yml.
FOOD_ACQUIRED_DERIVATION = _derivation_key('Niger')

# GH #812.  `strata` is the documented stratum, region x milieu, as a label.  It
# is a construction, so `sample` carries its registry key: see
# lsms_library/ehcvm.py and Niger/_/derivations.yml.
from lsms_library.ehcvm import (  # noqa: E402
    sample_with_linked_proxy as _sample_with_linked_proxy,
    strata_label,
)


def sample(df):
    return _sample_with_linked_proxy(df, 'Niger')


def subjective_well_being(df):
    """Drop the rows without an answer here, before the ids are linked (no table serves them).

    s20a has a blank row for each of 347 household numbers that are not on the cover.  Two of
    them, 95-4 and 479-6, are the 2018-19 numbers of today's 95-11 and 479-11 (GH #2425), so
    their rows would share an id with those households; ``id_walk`` refuses that.
    """
    return df.dropna(subset=['Own Step'])


# GH #1452: `Quantity_kg` from the survey's own unit-weight table, national median;
# which file and column, and why: lsms_library.ehcvm.NSU_TABLES.


def inputs_food_acquired(wave):
    """The registry `inputs` callable: raw section-7B answers at (t, i, j).

    A wave-level wrapper rather than a `functools.partial` in the country
    module, so that binding the country name does not put this code in
    Niger/_/niger.py -- which is in EVERY Niger table's cache
    fingerprint.
    """
    return _inputs_last_purchase('Niger', wave)


def inputs_food_acquired_unit_weight(wave):
    """The registry `inputs` callable of the unit-weight derivation (GH #1452)."""
    return _inputs_unit_weight('Niger', wave)
from collections import defaultdict



def food_acquired(df):
    """``food_acquired`` post-processor: canonical reshape + `u` sentinel.

    This wave used to alias ``food_acquired_to_canonical`` directly.  It now
    wraps it so a missing unit is filled with the ``Unknown`` sentinel.

    The reshape drops every row left with no measurement, so the rows that
    reach the fill are exactly the rows the table serves; ``fill_missing_u``
    changes a value, never a row count.  A row that reported an amount with no
    unit gets the ``Unknown`` sentinel instead of a NaN on the declared ``u``
    index level, which the next ``groupby`` would delete silently (GH #842 --
    the rationale is in ``niger.py`` at ``U_NA``).

    THIS is the wave with the defect #842 measured: 12 of 131,092 rows here
    reported a Quantity with no unit and were served with ``u`` NaN (2018-19
    has none).
    """
    df = _food_acquired_with_unit_weights(
        df, FOOD_ACQUIRED_DERIVATION, wave='2021-22')
    # One food recall. The sample split vague is not a second visit (#1997).
    return _add_visit_level(_fill_missing_u(df))


_FIES_ITEMS = ['Worried', 'HealthyDiet', 'FewFoods', 'SkippedMeal',
               'AteLess', 'RanOut', 'Hungry', 'WholeDay']


def _to_fies_bool(s):
    '''Coerce a FIES item column to nullable boolean.  The YAML
    ``mapping: {Oui: True, Non: False}`` runs through df_data_grabber,
    which leaves UNMAPPED values ("Ne sait pas" / "Refus" / NaN)
    UNCHANGED rather than turning them into NaN.  So we keep only genuine
    True/False and send everything else (residual strings, NaN) to
    pd.NA.'''
    return s.map(lambda x: True if x is True else (False if x is False else pd.NA)).astype('boolean')


def food_security(df):
    '''food_security post-processor: coerce the 8 FIES items to nullable
    boolean and compute FIES_score (count of True across the 8 items;
    NaN only when ALL 8 items are NaN).  See the food_security block in
    data_info.yml for the EHCVM s08aq01..08 -> FAO item mapping.
    '''
    for c in _FIES_ITEMS:
        df[c] = _to_fies_bool(df[c])
    items = df[_FIES_ITEMS]
    all_na = items.isna().all(axis=1)
    score = items.eq(True).sum(axis=1)
    df['FIES_score'] = score.where(~all_na).astype('Int64')
    return df


def v(value):
    '''
    Formatting cluster id (grappe is a single column).
    '''
    return tools.format_id(value)


def i(value):
    '''
    Formatting household id from (grappe, menage).
    Uses '0' separator + zero-padded menage to prevent collisions.
    Prefixed with 'E_' to distinguish from ECVMA waves.
    '''
    grappe = tools.format_id(value.iloc[0])
    menage = tools.format_id(value.iloc[1], zeropadding=2)
    if grappe is None or menage is None:
        return None
    return 'E_' + grappe + '0' + menage


def Sex(value):
    '''
    Formatting sex variable from numeric Stata label.
    '''
    if value == 'Masculin' or value == 1:
        return 'M'
    if value == 'Féminin' or value == 2:
        return 'F'


def Age(value):
    '''
    Pass through Age list; numeric coercion of "." sentinels is done in
    household_roster() before age_handler is called.

    The function name ``Age`` collides with the ``assets`` myvar
    ``Age: s12q07`` (item age in years), which the framework binds to
    this formatter by name (column_mapping in country.py).  That path
    passes a *scalar*, not the roster's DOB Series; pass scalars
    through unchanged so assets extraction does not crash on
    ``list(<float>)`` (closes #321).
    '''
    if not isinstance(value, pd.Series):
        return value
    return list(value)


def Relationship(value):
    '''
    Formatting relationship variable from numeric Stata label.
    '''
    if pd.isna(value):
        return value
    return str(value).title()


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

# Mapping from 2021-22 string values to strategy rank (1-indexed)
_STRATEGY_RANK = {
    'Première stratégie': 1,
    'Deuxième strategie': 2,
    'Troisième stratégie': 3,
}


#: GH #1562: the inferred option-25 position, where it sits beside a ranked strategy.
CODE25_RANK_DERIVATION = _coping_autre_rank_key('Niger')


def inputs_shocks_code25_rank(wave='2021-22'):
    """Registry `inputs`: the raw s14bq05__1..26 of the rows the shocks hook stamps."""
    return _inputs_coping_autre_rank('Niger', wave)


from pathlib import Path as _ShockPath  # noqa: E402
# GH #1917: one row per experienced shock.  The occurrence rule is the
# country's (``../../_/niger_shocks.py``), which ``../../_/mapping.py``
# also binds as the hook of the waves that have none of their own.
import lsms_library._formatting_leaf as _formatting_leaf  # noqa: E402
_experienced_shocks = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'niger_shocks.py',
    'experienced_shocks')
# Marks a row whose coping grid was answered, before the grid becomes the coping
# set or positions (NA on a row that chose nothing): membership evidence only.
_mark_coping_grid = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'niger_shocks.py',
    'mark_coping_grid')


def shocks(df):
    df = _mark_coping_grid(df)
    cope_cols = [c for c in df.columns if c.startswith('Cope')]

    how_coped = {0: [], 1: [], 2: []}
    derivation = []
    for _, row in df[cope_cols].iterrows():
        # In 2021-22, cope columns contain rank strings instead of binary indicators.
        # Collect (rank, label) pairs and sort by rank to get ordered coping strategies.
        ranked = []
        unranked = []
        for c in cope_cols:
            num = int(c.replace('Cope', ''))
            val = row[c]
            if pd.isna(val):
                continue
            rank = _STRATEGY_RANK.get(str(val))
            if rank is not None:
                ranked.append((rank, COPING_LABELS.get(num, f'Strategy {num}')))
            elif str(val) == 'Oui':
                unranked.append(COPING_LABELS.get(num, f'Strategy {num}'))

        # Code 25 (Autre strategie) alone carries the Oui/Non label set, so its
        # rank is not in the file (GH #1556).  It takes the rank no other
        # strategy holds: ranks are otherwise gapless, and Burkina, which keeps
        # the raw rank, shows 25 always filling the next one.  The instrument
        # allows three strategies, so a fourth falls off the three served slots
        # below and is dropped (0 held rows).
        # GH #1562: beside a ranked strategy the position is inferred, and the
        # row carries the registered key (ruling 2026-11-13, "Keep slot,
        # registered").  Alone, option 25 is the only answer: not in doubt.
        derivation.append(CODE25_RANK_DERIVATION if (unranked and ranked) else pd.NA)
        held = {rank for rank, _ in ranked}
        for label in unranked:
            rank = _derive_coping_autre_rank(held)
            held.add(rank)
            ranked.append((rank, label))

        ranked.sort(key=lambda x: x[0])
        found = [label for _, label in ranked]

        for k in range(3):
            how_coped[k].append(found[k] if k < len(found) else np.nan)

    df['HowCoped0'] = how_coped[0]
    df['HowCoped1'] = how_coped[1]
    df['HowCoped2'] = how_coped[2]
    df['Derivation'] = pd.array(derivation, dtype='string')
    df = df.drop(columns=cope_cols)
    return _experienced_shocks(df)


_MONTH = {'Janvier': 1, 'Février': 2, 'Mars': 3, 'Avril': 4, 'Mai': 5, 'Juin': 6,
          'Juillet': 7, 'Août': 8, 'Septembre': 9, 'Octobre': 10, 'Novembre': 11,
          'Décembre': 12}


# GH #2211. File markers for data_info.yml and the shared EHCVM screen builder.
import lsms_library.ehcvm_participation as _participation  # noqa: E402
from lsms_library.ehcvm_participation import (  # noqa: E402, F401
    _fp_cover, _fp_crops,
)


def farm_participation(df):
    return _participation.from_yaml('Niger', '2021-22', df)


# --- planned_crop_sales (GH #2209) ----------------------------------------------------
# What the household expects to sell from its stock, and at what unit price
# (s16d, 16D.12 to 16D.18, by household and crop).  The rules are lsms_library.planned_crop_sales'; the
# decoders are crop_production's own (niger.py), so a crop, unit or state reads
# the same in both tables.  A forecast is never added to harvest, sales or stocks.
import contextlib as _contextlib  # noqa: E402

import lsms_library.planned_crop_sales as _planned_crop_sales  # noqa: E402


def planned_crop_sales(df):
    """One row per (household, crop) of s16d (no plot: ``Farm-level``); *df* (the YAML
    read of the same file) only checks that the hook read that file, row for row."""
    from lsms_library.paths import countries_root
    from niger import (_crop_condition_labels, _crop_labels, _crop_maps,
                       _crop_sold_conditions, _unit_labels, i as niger_i)
    path = str(countries_root() / 'Niger' / '2021-22' / 'Data' / 's16d_me_ner2021.dta')
    # niger.py resolves its categorical tables relative to the working directory.
    with _contextlib.chdir(_Path(__file__).resolve().parent):
        lab = tools.get_dataframe(path, convert_categoricals=True)
        num = tools.get_dataframe(path, convert_categoricals=False)
        if not len(lab) == len(num) == len(df):
            raise _planned_crop_sales.PlannedCropSalesError(
                f'Niger 2021-22: s16d read {len(lab)} rows, YAML {len(df)}')
        # The file repeats a crop's record once per harvest line: 3,329 exact copies, and
        # 212 that differ only in the amount consumed (s16dq02a).  All 212 say no stock;
        # the build stops if one ever holds a plan or a forecast.
        keep = _planned_crop_sales.one_record_per_crop(
            num, _planned_crop_sales.EHCVM2, 's16dq01')
        lab, num = lab[keep], num[keep]
        crop_map, unit_map = _crop_maps()
        keys = pd.DataFrame({
            't': '2021-22',
            'i': [niger_i(pd.Series([g, m], index=['grappe', 'menage']))
                  for g, m in zip(num['grappe'], num['menage'])],
            'plot_id': _planned_crop_sales.FARM_LEVEL,
            'crop': _crop_labels(num['s16dq01'], lab['s16dq01'], crop_map).to_numpy(),
        })

        def units(field):
            u = _unit_labels(lab[field], unit_map)
            return u.where(u.ne('Unknown'), pd.NA)

        return _planned_crop_sales.planned_sales(
            keys, lab, num, _planned_crop_sales.EHCVM2, units=units,
            conditions=lambda f: _crop_sold_conditions(num[f], 'harmonize_crop_condition_ehcvm2'),
            condition_labels=lambda f: _crop_condition_labels(lab[f]))


def _birth_month(value):
    '''s01q03b as a number, from its label or its code.  Anything else raises.'''
    if pd.isna(value) or value in ('.', 'Ne sait pas'):
        return np.nan
    try:
        month = float(_MONTH.get(value, value))
    except ValueError:
        month = np.nan
    if month not in range(1, 13):
        raise ValueError(f'Niger 2021-22 s01q03b: expected a month of birth, got {value!r}')
    return month


def roster_age(stated, day, month, year, visit):
    '''
    One person's age: the stated age, else the birth date at the household's visit, else
    0 for a baby born in the year of the visit (``infant_age``).

    ``household_roster`` serves it and ``people_last7days.working_age`` tests it, so
    the two cannot disagree.  Arguments are s01q04a, s01q03a, s01q03b, s01q03c ("."
    is missing) and s00q23a as a date.  The month may be its label or its code.
    Until 2026-12-22 the label was lost, so each age was 2021 minus the birth year.
    '''
    stated, day, year = (pd.to_numeric(x, errors='coerce') for x in (stated, day, year))
    age = tools.age_handler(
        age=None if pd.isna(stated) else stated,
        d=day, m=_birth_month(month), y=year,
        interview_date=visit, interview_year=2021)
    # A baby born in the year of the visit is 0 (ruling 31(a)).
    return tools.infant_age(age, year, visit)


def household_roster(df):
    '''Serve ``roster_age``.  ``Age`` arrives as [s01q04a, s01q03a, s01q03b, s01q03c].'''
    df["Age"] = df.apply(lambda x: roster_age(*x["Age"], x["interview_date"]), axis=1)
    df = df.drop('interview_date', axis='columns')
    return df


# GH #2343 (ruling @ligon 2026-12-23): an organic-fertilizer total of 98 in a household
# whose own 16A.24 amounts include the code 98 is served unknown (the shared rule,
# lsms_library.ehcvm.derive_unknown_manure_total; Niger::plot_inputs::organic-total-98-unknown).
def inputs_unknown_manure_total(wave='2021-22'):
    '''Registry `inputs`: each organic total served unknown, as released, at (t, i, input).

    `i` and `input` as plot_inputs.py builds them (niger.i, harmonize_input).'''
    from lsms_library.ehcvm import unknown_manure_total_inputs
    from lsms_library.paths import countries_root
    here = _Path(countries_root()) / 'Niger'
    country = tools.get_formatting_functions(here / '_' / 'niger.py', 'niger')
    input_map = tools.get_categorical_mapping(
        tablename='harmonize_input', idxvars='Original Label',
        dirs=[str(here / wave / '_'), str(here / '_')], **{'Preferred Label': 'Preferred Label'})
    data = here / wave / 'Data'
    labels = tools.get_dataframe(str(data / 's16b_me_ner2021.dta'), convert_categoricals=True)
    codes = tools.get_dataframe(str(data / 's16b_me_ner2021.dta'), convert_categoricals=False)
    s16a = tools.get_dataframe(str(data / 's16a_me_ner2021.dta'), convert_categoricals=False)
    applied = (codes['s16bq02'] == 1).to_numpy()
    codes, labels = codes[applied].copy(), labels[applied]
    codes['i'] = [country['i'](pd.Series([g, m], index=['grappe', 'menage']))
                  for g, m in zip(labels['grappe'], labels['menage'])]
    codes['input'] = country['_input_labels'](labels['s16bq01'], input_map).to_numpy()
    return unknown_manure_total_inputs(codes, s16a, wave)


from lsms_library.ehcvm_transfers import private_transfers as _transfers  # noqa: E402


def private_transfers(df):
    """Join the household questions to the numbered cash receipts (#2276)."""
    return _transfers(df, 'Niger', '2021-22')


def plantings(frame):
    """Niger 2021-22 stand and crop observations (GH #2575)."""
    from lsms_library.ehcvm_plantings import ehcvm_from_yaml
    return ehcvm_from_yaml(frame, 'Niger', '2021-22')
