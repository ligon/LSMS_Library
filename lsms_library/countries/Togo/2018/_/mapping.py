# Formatting Functions for Togo 2018
import pandas as pd
import lsms_library.local_tools as tools
# GH #2212: the `consumption` hook (ehcvm_welfare, served long), here and not in
# the country module, so that only the waves wiring it fold it into their hashes.
from lsms_library.consumption import ehcvm_welfare as consumption  # noqa: F401
from lsms_library.ehcvm import coping_set_from_grid as _coping_set_from_grid
from lsms_library.ehcvm import (
    derivation_key as _derivation_key,
    food_acquired_ehcvm as _food_acquired_ehcvm,
    inputs_last_purchase as _inputs_last_purchase,
    inputs_region_milieu_stratum as _inputs_region_milieu_stratum,
    stamp_region_milieu_stratum as _stamp_region_milieu_stratum,
    strata_label,
)


# GH #1575; reuse the GH812 construction (ledger 1575-togo1575-stratawiring §2).
def inputs_strata(wave):
    return _inputs_region_milieu_stratum('Togo', wave)


def sample(df):
    return _stamp_region_milieu_stratum(df, 'Togo')


# GH #876.  `food_acquired` is no longer the bare canonical reshape: the wide
# frame's `Expenditure` used to be `s07bq08`, the value of ONE purchase made up
# to 30 days ago, sitting beside a 7-day consumption `Quantity`.  The hook
# derives it instead -- purchased Quantity x (s07bq08 / s07bq07a), NA where the
# last purchase used a different unit -- and stamps the registry key on every
# purchased row.  See lsms_library/ehcvm.py and Togo/_/derivations.yml.
FOOD_ACQUIRED_DERIVATION = _derivation_key('Togo')

#: GH #1557, ruling @ligon 2026-11-12, "Decode 2018 with 2021 labels (Recommended)".
#: This file's s07bq03b keeps no value labels and `ehcvm_units` (built from the sibling
#: countries' labels) names no 659, 660 or 662.  Togo 2021-22's own s07b labels them Main,
#: Quartier and Tête, and its unit-weight file ehcvm_nsu_tgo2021.dta uses them for the same
#: goods 2018 records them on: 659 Main on Banane douce and Plantain (2018: Banane douce
#: 437, Plantain 77 rows), 660 Quartier on six meats (2018: goat, mutton, other meat,
#: beef), 662 Tête on Igname, Manioc, Taro (2018: Igname 1,317, Manioc 148, Plantain 21).
#: So the code book is read as one across the waves.  Code 114 (one row) has no label in
#: either wave and stays a code.  The only change this ruling makes to an older wave.
UNIT_CODES_DECODED_FROM_2021 = {'659': 'Main', '660': 'Quartier', '662': 'Tête'}


def _decode_unit(value):
    '''A bare 659, 660 or 662 as 2021-22 labels it; anything else unchanged.'''
    key = str(value).strip()
    if key.endswith('.0'):
        key = key[:-2]
    return UNIT_CODES_DECODED_FROM_2021.get(key, value)


def food_acquired(df):
    # The unit level only: ConsumptionUnitCode and LastPurchaseUnitCode keep the codes
    # that unit_match compares, so no Expenditure moves.
    df = df.rename(index=_decode_unit, level='u')
    return _food_acquired_ehcvm(df, FOOD_ACQUIRED_DERIVATION)


def inputs_food_acquired(wave):
    """The registry `inputs` callable: raw section-7B answers at (t, i, j).

    A wave-level wrapper rather than a `functools.partial` in the country
    module, so that binding the country name does not put this code in
    `Togo/_/togo.py` -- which is in EVERY Togo table's cache fingerprint.
    """
    return _inputs_last_purchase('Togo', wave)

# ---------------------------------------------------------------------------
# cluster_features -- reduce the household-level EHCVM cover page to CLUSTER
# grain (GH #323).
#
# `cluster_features` is declared `(t, v)` -- one row per grappe -- but its
# `df_main` source `../Data1/s00_me_tgo2018.dta` is the EHCVM *household* cover
# page: 6,171 rows = 6,171 households across 540 grappes.  (`df_geo`,
# `grappe_gps_tgo2018.dta`, is already exactly one row per grappe -- 540 -- so
# every duplicate comes from `df_main`.)  Feeding that straight through emitted
# 6,171 rows for a 540-row table.  All 6,171 sat on a duplicated `(t, v)`
# tuple (no grappe holds fewer than 3 households), of which 5,631 were EXCESS
# -- rows repeating a `(t, v)` already seen -- for the framework to reduce with
# `groupby().first()`.
#
# That is an EXTRACTION bug, not an aggregation one, so it is fixed HERE rather
# than by declaring a reducer (decision D1 of
# `slurm_logs/DESIGN_grain_collapse_sites_2026-07-13.org`: the core does not
# aggregate, and the answer to a manufactured duplicate is to stop
# manufacturing it).  The table should never have had duplicates at all.
#
# NO ROWS ARE DESTROYED BY THIS -- measured, not assumed.  All 540 grappes
# carry exactly one distinct Region (`s00q01`) and one distinct Rural
# (`s00q04`) value, so the framework's collapse was VALUE-lossless and (post-PR
# #614) correctly silent about it.  What this hook buys is therefore not
# recovered rows but three other things:
#
#   1. the `(t, v)` grain is correct BY CONSTRUCTION instead of by accident of
#      a downstream reduction the policy says not to lean on;
#   2. the cluster-constancy of Region/Rural is CHECKED on every build rather
#      than assumed -- `.first()` on a cluster that ever stopped being constant
#      would return a silently WRONG Region (that is exactly the Kazakhstan
#      1996 / CotedIvoire grappe 648 failure), and `reduce_to_agreed` RAISES
#      `GrainConflict` instead, naming the offending grappes;
#   3. the L2-wave parquet stops carrying 6,171 rows for a 540-row table.
#
# This is the SHIPPED helper (`lsms_library/build_transforms.py`, PR #618),
# used exactly as its docstring prescribes -- not a private copy.  Its NaN
# reading is the repo's: a grappe where one household reports `Maritime` and
# another reports nothing keeps `Maritime` (completion, not contradiction --
# `tests/test_gh323_grain_contract.py::test_p2_complementary_missingness_is_
# COMPLETION_not_fabrication`).  Only an actual disagreement raises.  An
# earlier draft of this file hand-rolled the reduction with
# `nunique(dropna=False)`, i.e. NaN-as-contradiction.  That does NOT fire on
# today's Togo data (the 5 GPS-less grappes are wholly GPS-less, so their
# `nunique(dropna=False)` is still 1) -- it is LATENT: the first partial GPS
# fix, or one blank Region, would have converted a correct completion into a
# dead build.  See `.coder/ledger/323-togo.md` §7.
#
# Compare `CotedIvoire/_/cotedivoire.py::cluster_features` (`fc3be203`), which
# projects the same EHCVM cover page for the same reason; it predates this
# helper and resolves conflicts by strict majority because grappe 648 genuinely
# disagrees.  Togo has no disagreeing grappe, so the default `on_conflict=
# 'raise'` costs nothing today and is the stronger contract tomorrow.
# ---------------------------------------------------------------------------
from lsms_library.transformations import (
    collapse_to_cluster_grain as cluster_features,
)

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

    Togo s01q03b (month) uses French month names (Janvier, Février, ...)
    identical to Senegal 2018-19 — the audit incorrectly described them as
    plain integers.  Convert month to int so tools.age_handler() can
    compute age from DOB.

    The list [s01q04a, s01q03a(day), s01q03b(month), s01q03c(year)] is
    passed to household_roster() via tools.age_handler().

    The function name ``Age`` collides with the ``assets`` myvar
    ``Age: s12q07`` (item age in years), which the framework binds to
    this formatter by name (column_mapping in country.py).  That path
    passes a *scalar*, not the roster's DOB Series; pass scalars
    through unchanged so assets extraction does not crash on
    ``list(<float>)`` (closes #321).
    '''
    if not isinstance(value, pd.Series):
        return value
    month_map = {'Janvier': 1, 'Février': 2, 'Mars': 3, 'Avril': 4, 'Mai': 5,
                 'Juin': 6, 'Juillet': 7, 'Août': 8, 'Septembre': 9,
                 'Octobre': 10, 'Novembre': 11, 'Décembre': 12}
    result = list(value)
    result[2] = month_map.get(value.iloc[2])
    return result


class ShockLayoutError(Exception):
    """Section 14.04 differs from the documented five/six-column layout.

    Not a ValueError/KeyError/RuntimeError: build fallbacks must not hide it.
    """


def _food_effects_by_vague(df):
    """Select stock and purchases per row, preserving mapped missing answers.

    Vague 1: d = stock, e = purchases, f blank.  Vague 2: d = livestock,
    e = stock, f = purchases (GH #1561).  The raw f sentinel checks this
    layout independently of the answer-to-boolean mapping, as in the core
    EHCVM 2018-19 hooks.  The same e is purchases in vague 1 and stock in 2.
    """
    vague = pd.to_numeric(df.pop('vague'))
    stock_vague2 = df.pop('StockVague2')
    purchases = df.pop('PurchasesVague2')
    five = vague.eq(1)
    asked = stock_vague2.notna() | df['AffectedFoodStock'].notna()
    if not vague.isin([1, 2]).all() or purchases[five].notna().any() \
            or purchases[~five & asked].isna().any():
        raise ShockLayoutError(
            f"s14q04f should be blank in vague 1 and filled in vague 2: "
            f"{int(purchases[five].notna().sum())} filled in vague 1, "
            f"{int(purchases[~five & asked].isna().sum())} blank in vague 2, "
            f"vague values {sorted(vague.dropna().unique().tolist())}")
    df['AffectedFoodStock'] = df['AffectedFoodStock'].where(five, stock_vague2)
    df['AffectedConsumption'] = df['AffectedConsumption'].where(~five, stock_vague2)
    return df


from pathlib import Path as _ShockPath  # noqa: E402
# GH #1958 (GH #1917's rule): one row per experienced shock.  The occurrence rule
# is the country's (``../../_/togo_shocks.py``), loaded by path as Niger's,
# Burkina Faso's and Mali's wave hooks load theirs.
import lsms_library._formatting_leaf as _formatting_leaf  # noqa: E402
_experienced_shocks = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'togo_shocks.py',
    'experienced_shocks')
# Marks a row whose coping grid was answered, before the grid becomes the coping
# set (NA on a row that chose nothing): membership evidence only.
_mark_coping_grid = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'togo_shocks.py',
    'mark_coping_grid')


def shocks(df):
    """The coping SET from the s14q05__N grid; HowCoped0..2 NA (GH #1562).

    The grid records which strategies were chosen, not their order (ruling
    2026-11-12), so the set only: ehcvm.coping_set_from_grid, which says which
    cell values count as chosen.  Then the GH #1917 occurrence rule (GH #1958):
    every shock the household reported is a row, with Experienced and Rank
    (s14q03).  The grid is marked first: a grid answered with nothing chosen has
    no coping set, yet it is a follow-up (ruling 2026-12-11, item 4).  Vague 2's
    s14q04d (the cheptel) is not served, and needs no mark: a vague-2 row
    carrying it without s14q04f is refused by _food_effects_by_vague, and
    s14q04f is served.
    """
    df = _food_effects_by_vague(df)
    return _experienced_shocks(
        _coping_set_from_grid(_mark_coping_grid(df), COPING_LABELS, country="Togo"))


FIES_ITEMS = ['Worried', 'HealthyDiet', 'FewFoods', 'SkippedMeal',
              'AteLess', 'RanOut', 'Hungry', 'WholeDay']


def food_security(df):
    '''Compute the harmonized FIES_score from the 8 FAO FIES items.

    The 8 experience items (Worried..WholeDay) arrive as booleans
    (Oui->True, Non->False, Ne sait pas / Refus -> NaN) from the YAML
    `mapping:` blocks.  FIES_score is the row-wise count of True items
    (0–8). It is missing only when all eight items are missing, including
    households that refused or answered “Ne sait pas” throughout.
    '''
    items = df[FIES_ITEMS]
    score = items.sum(axis=1, skipna=True)
    all_na = items.isna().all(axis=1)
    score = score.where(~all_na, other=pd.NA)
    df[items.columns] = items.astype('boolean')
    df['FIES_score'] = score.astype('Int64')
    return df


def roster_age(stated, day, month, year, visit):
    '''
    One person's age: the stated age, else the birth date at the household's visit, else
    0 for a baby born in the year of the visit (``infant_age``).

    ``household_roster`` serves it and ``people_last7days.working_age`` tests it, so the
    two cannot disagree.  The first four arguments are what ``Age`` returns; ``visit`` is
    s00q23a.
    '''
    # -1 in the stated age is no answer; age_handler then uses the birth date.
    if pd.notna(stated) and int(float(stated)) < 0:
        stated = None
    age = tools.age_handler(age=stated, d=day, m=month, y=year,
                            interview_date=visit, interview_year=2018)
    return tools.infant_age(age, year, visit)


def household_roster(df):
    '''
    Recover Age from date-of-birth components when s01q04a is null.

    The ``Frère, sœur`` Relationship label this cp1252 file writes is
    decoded by the reader since GH #805 (``get_dataframe`` re-decodes a
    pre-118 file's cp1252 strings); the wave-level ``_decode_cp1252`` that
    GH #801 put here is retired.

    Age list in data_info.yml: [s01q04a, s01q03a(day), s01q03b(month), s01q03c(year)].
    Togo s01q03b is a numeric integer month (1-12), not French text — no month_map needed.
    DOB columns use true NaN (no 9999 sentinel), so no additional sentinel handling required.
    '''
    df['Age'] = df.apply(lambda x: roster_age(*x['Age'], x['interview_date']), axis=1)
    df = df.drop('interview_date', axis='columns')
    return df


# GH #2211. File markers for data_info.yml and the shared EHCVM screen builder.
import lsms_library.ehcvm_participation as _participation  # noqa: E402
from lsms_library.ehcvm_participation import (  # noqa: E402, F401
    _fp_cover, _fp_crops, _fp_livestock, _fp_fishing,
)


def farm_participation(df):
    return _participation.from_yaml('Togo', '2018', df)

