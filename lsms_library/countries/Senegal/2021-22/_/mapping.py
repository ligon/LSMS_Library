# Formatting  Functions for Senegal 2021-22
import pandas as pd
import numpy as np
import lsms_library.local_tools as tools
# GH #2212: the `consumption` hook (ehcvm_welfare, served long), here and not in
# the country module, so that only the waves wiring it fold it into their hashes.
from lsms_library.consumption import ehcvm_welfare as consumption  # noqa: F401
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
# and Senegal/_/derivations.yml.
FOOD_ACQUIRED_DERIVATION = _derivation_key('Senegal')

# GH #812.  `strata` is the documented stratum, region x milieu, as a label.  It
# is a construction, so `sample` carries its registry key: see
# lsms_library/ehcvm.py and Senegal/_/derivations.yml.
from lsms_library.ehcvm import (  # noqa: E402
    sample_with_linked_proxy as _sample_with_linked_proxy,
    strata_label,
)


def sample(df):
    return _sample_with_linked_proxy(df, 'Senegal')

# GH #1452: `Quantity_kg` from the survey's own unit-weight table, national median;
# which file and column, and why: lsms_library.ehcvm.NSU_TABLES.


def inputs_food_acquired(wave):
    """The registry `inputs` callable: raw section-7B answers at (t, i, j).

    A wave-level wrapper rather than a `functools.partial` in the country
    module, so that binding the country name does not put this code in
    Senegal/_/senegal.py -- which is in EVERY Senegal table's cache
    fingerprint.
    """
    return _inputs_last_purchase('Senegal', wave)


def inputs_food_acquired_unit_weight(wave):
    """The registry `inputs` callable of the unit-weight derivation (GH #1452)."""
    return _inputs_unit_weight('Senegal', wave)


def food_acquired(df):
    df = _withhold_salt_per_capita_rows(df)   # marks the withheld records; see below
    out = _food_acquired_with_unit_weights(
        df, FOOD_ACQUIRED_DERIVATION, wave='2021-22')
    return out[out.index.get_level_values('j') != _WITHHELD_J]


# ---------------------------------------------------------------------------
# Salt in kg at a fixed amount per person is not served (ruling @ligon
# 2026-11-12, "Remove, registered")
# ---------------------------------------------------------------------------
#
# 100 records of s07b_me_sen2021.dta, all product 139 (`Sel`) in kg, size-free,
# have s07bq03a = 0.0199997 kg x a whole number of persons, and that number is the
# household's `hhsize` (ehcvm_welfare_sen2021) on every one; 34% of the wave's 294
# salt-in-kg records.  No other record of any product or unit meets that constant.
# It reads as "0.02 kg a person" rounded, which is how the 2026-11-12 data check
# reported it; no record equals 0.02 x hhsize.  No document explains them.  The
# source records go, every row they become with them; a deletion, disclosed by
# `Senegal::food_acquired::salt-per-capita-withheld` (`rows: 0`).
#
# The selector reads s07b alone (red team of 2026-11-12, F1): "a whole multiple of
# the constant" picks the same 100 records as "the constant x hhsize" did, so the
# build does not read the welfare file and cannot fail when it is unavailable.  The
# welfare `hhsize` is read only by the `inputs` callable, as the evidence that each
# multiple is the household's size.
SALT_PER_CAPITA_KEY = 'Senegal::food_acquired::salt-per-capita-withheld'
#: The fixed amount, kg per household member, as the file holds it.
SALT_KG_PER_PERSON = 0.0199997
#: The records' cell in s07b's own codes: product, consumption unit, size.
_SALT_CELL = {'s07bq01': 139, 's07bq03b': 100, 's07bq03c': 0}
#: How far ``s07bq03a / SALT_KG_PER_PERSON`` may sit from a whole number.  Measured
#: on the released file (2026-11-12): the 100 selected records sit at most 3.6e-15
#: from one, and the nearest of the other 194 positive salt-in-kg records 4.5e-5
#: away; every tolerance from 1e-12 to 1e-5 selects the same 100.  A value typed on
#: a 0.01 kg grid cannot come close below 600 kg: a whole multiple of 0.02 kg, j x
#: 0.02, sits 1.5e-5 x j away (0.02 kg 1.5e-5, 0.1 kg 7.5e-5), and an odd multiple
#: of 0.01 kg about 0.5 away.
_SALT_TOLERANCE = 1e-9
_SALT_SOURCE = 's07b_me_sen2021.dta'
#: Read by :func:`inputs_salt_per_capita` only (evidence), never by the build.
_SALT_HOUSEHOLD_SIZE = 'ehcvm_welfare_sen2021.dta'
#: The withheld rows' `j` while the shared reshape runs; never served.
_WITHHELD_J = '\x00withheld: salt per capita'


class SaltPerCapitaJoinError(Exception):
    """The wide frame or the household-size file is not what the rule reads.

    Subclasses ``Exception``: a derived food table must not read it as a failed
    build (GH #1546)."""


def _salt_raw(wave='2021-22'):
    """``s07b_me_sen2021.dta`` in its codes, every record, in file order."""
    if wave != '2021-22':
        raise ValueError(f'{SALT_PER_CAPITA_KEY} covers 2021-22 only, not {wave!r}')
    from lsms_library.paths import countries_root
    data = countries_root() / 'Senegal' / wave / 'Data'
    return tools.get_dataframe(str(data / _SALT_SOURCE), convert_categoricals=False)


def _household_size(raw, wave='2021-22'):
    """The welfare file's ``hhsize`` for each record of ``raw``, by (grappe, menage).

    Evidence for :func:`inputs_salt_per_capita`; the build never calls it."""
    from lsms_library.paths import countries_root
    data = countries_root() / 'Senegal' / wave / 'Data'
    welfare = tools.get_dataframe(str(data / _SALT_HOUSEHOLD_SIZE), convert_categoricals=False)

    def key(frame):
        return pd.MultiIndex.from_arrays(
            [pd.to_numeric(frame[c], errors='coerce') for c in ('grappe', 'menage')])

    size = pd.Series(pd.to_numeric(welfare['hhsize'], errors='coerce').to_numpy(),
                     index=key(welfare))
    if size.index.duplicated().any():
        raise SaltPerCapitaJoinError(f'{_SALT_HOUSEHOLD_SIZE} repeats a (grappe, menage)')
    return size.reindex(key(raw)).to_numpy()


def salt_per_capita_rows(raw):
    """Boolean ndarray: salt in kg at a whole multiple of 0.0199997 kg.

    ``raw`` is s07b in its codes (:func:`_salt_raw`).  A record is selected when it
    is product 139 in kg, size-free, with ``s07bq03a`` positive and within
    :data:`_SALT_TOLERANCE` of ``n x SALT_KG_PER_PERSON`` for a whole ``n >= 1``.
    No household size is read: on the released file ``n`` is the welfare
    ``hhsize`` on all 100 selected records (:func:`inputs_salt_per_capita`).
    """
    def col(name):
        return pd.to_numeric(raw[name], errors='coerce').to_numpy(dtype=float)

    q = col('s07bq03a')
    with np.errstate(invalid='ignore', divide='ignore'):
        multiple = q / SALT_KG_PER_PERSON
        persons = np.round(multiple)
        hit = (q > 0) & (persons >= 1) & (np.abs(multiple - persons) < _SALT_TOLERANCE)
        for name, code in _SALT_CELL.items():
            hit &= col(name) == code
    return hit


def _withhold_salt_per_capita_rows(df):
    """The wide frame with the withheld records' ``j`` set to :data:`_WITHHELD_J`.

    Marked, not dropped: the shared hook's unit-weight join reads the source by
    position and refuses a frame that is not the file row for row.  Every row a
    marked record becomes carries the mark, and :func:`food_acquired` drops them.
    """
    raw = _salt_raw()
    served = pd.to_numeric(df['Quantity'], errors='coerce').to_numpy(dtype=float)
    held = pd.to_numeric(raw['s07bq03a'], errors='coerce').to_numpy(dtype=float)
    if len(raw) != len(df) or not np.array_equal(served, held, equal_nan=True):
        raise SaltPerCapitaJoinError(
            f'the wide food_acquired frame is not {_SALT_SOURCE} row for row')
    hit = salt_per_capita_rows(raw)
    if not hit.any():
        return df
    idx = df.index.to_frame(index=False)
    j = idx['j'].astype(object).to_numpy(copy=True)
    j[hit] = _WITHHELD_J
    try:
        idx['j'] = pd.array(j, dtype=idx['j'].dtype)
    except (TypeError, ValueError):
        idx['j'] = j
    out = df.copy()
    out.index = pd.MultiIndex.from_frame(idx)
    return out


def inputs_salt_per_capita(wave='2021-22'):
    """The registry ``inputs`` callable: the withheld records at ``(t, i, j)``.

    The file's own names and codes, indexed as the served table is
    (:func:`inputs_food_acquired` supplies the index), with ``hhsize`` from the
    welfare file beside them: the evidence that each record's whole multiple of
    the constant is its household's size.  This callable reads the welfare file;
    the build does not.
    """
    raw = _salt_raw(wave)
    frame = _inputs_last_purchase('Senegal', wave)
    held = pd.to_numeric(raw['s07bq03a'], errors='coerce').to_numpy(dtype=float)
    keyed = pd.to_numeric(frame['s07bq03a'], errors='coerce').to_numpy(dtype=float)
    if len(raw) != len(frame) or not np.array_equal(held, keyed, equal_nan=True):
        raise SaltPerCapitaJoinError(f'the input frame is not {_SALT_SOURCE} row for row')
    hit = salt_per_capita_rows(raw)
    columns = ['vague', 's07bq01', 's07bq03a', 's07bq03b', 's07bq03c', 's07bq04',
               's07bq05', 's07bq06', 's07bq07a', 's07bq07b', 's07bq07c', 's07bq08']
    out = raw.loc[hit, columns].copy()
    out['hhsize'] = _household_size(raw, wave)[hit]
    out.index = frame.index[hit]
    return out
from collections import defaultdict

def v(value):
    '''
    Formatting cluster id (grappe is now a single column)
    '''
    return tools.format_id(value)

def i(value):
    '''
    Formatting household id from (grappe, menage).
    Uses '0' separator + zero-padded menage to prevent collisions
    (e.g., grappe=1,menage=23 vs grappe=12,menage=3).
    '''
    return tools.format_id(value.iloc[0]) + '0' + tools.format_id(value.iloc[1], zeropadding=2)

def Sex(value):
    '''
    Formatting sex variable
    '''
    if value == 'Féminin':
        return 'f'
    if value == 'Masculin':
        return 'm'

def Age(value):
    '''
    Formatting age from date components
    '''
    month_map = {'Janvier': 1, 'Février': 2, 'Mars': 3, 'Avril': 4, 'Mai': 5,
                 'Juin': 6, 'Juillet': 7, 'Août': 8, 'Septembre': 9,
                 'Octobre': 10, 'Novembre': 11, 'Décembre': 12}
    result = list(value)
    result[2] = month_map.get(value.iloc[2])
    return result

def Birthplace(value):
    '''
    Formatting birthplace variable
    '''
    if pd.isna(value):
        return value
    else:
        return value.title()

def Relationship(value):
    '''Title-case the s01q02 label, and keep a missing answer MISSING.

    GH #813.  The former guard was ``if value:``, and a float ``nan`` is
    TRUTHY -- so every unanswered ``s01q02`` went through
    ``str(nan).title()`` and was served as the literal string ``'Nan'``.
    That is 15,201 of this wave's 78,732 person-rows (and 3 in 2018-19):
    Survey Solutions pre-populates the roster grid from the 2018-19
    enumeration (``s01qpreload_*``, populated in 15,200 of the 15,201) and
    the interviewer left every live Section-1 column blank -- ``s01q01``,
    ``s01q03a``, ``s01q04a``, ``s01q00`` and ``s01q12`` are ALL null on
    exactly those rows.  They are CAPI ghost rows, which is why
    ``household_roster`` below drops rows whose Sex, Age and Relationship
    are all null -- a filter that could never fire while this function
    guaranteed a non-null string.

    A missing answer is ``pd.NA``.  Non-null values are title-cased exactly
    as before, and ``pd.isna`` leaves nothing else changed.
    '''
    if pd.isna(value):
        return pd.NA
    return str(value).title()

def Region(value):
    '''
    Formatting region variable
    '''
    return value



FIES_ITEMS = ['Worried', 'HealthyDiet', 'FewFoods', 'SkippedMeal',
              'AteLess', 'RanOut', 'Hungry', 'WholeDay']


def food_security(df):
    '''
    Compute FIES_score: count of True across the 8 FAO FIES items.
    The score is missing only when no item has a yes or no response.
    '''
    items = df[FIES_ITEMS].apply(lambda c: c.map({True: True, False: False}))
    score = items.sum(axis=1, min_count=1)
    all_na = items.isna().all(axis=1)
    score = score.where(~all_na, other=np.nan)
    df[items.columns] = items.astype('boolean')
    df['FIES_score'] = score.astype('Int64')
    return df


def previous_i(value):
    '''
    Formatting previous household id from (grappe, menage).
    Must match i() format: format_id(grappe) + '0' + format_id(menage, zp=2).
    '''
    return tools.format_id(value.iloc[0]) + '0' + tools.format_id(value.iloc[1], zeropadding=2)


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


from pathlib import Path as _ShockPath  # noqa: E402
# GH #1958 (GH #1917's rule): one row per experienced shock.  The occurrence rule
# is the country's (``../../_/senegal_shocks.py``), loaded by path as Niger's,
# Burkina Faso's and Mali's wave hooks load theirs.
import lsms_library._formatting_leaf as _formatting_leaf  # noqa: E402
_experienced_shocks = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'senegal_shocks.py',
    'experienced_shocks')
# Marks a row whose coping grid was answered, before the grid becomes the
# positions (NA on a row that chose nothing): membership evidence only.
_mark_coping_grid = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'senegal_shocks.py',
    'mark_coping_grid')


# GH #1731: the inferred option-25 position is the shared rule, registered as
# Benin's, Guinea-Bissau's, Mali's, Niger's and Togo's (ruling 2026-11-13, "Keep
# slot, registered").
from lsms_library.ehcvm import (  # noqa: E402
    coping_autre_rank_key as _coping_autre_rank_key,
    derive_coping_autre_rank as _derive_coping_autre_rank,
    inputs_coping_autre_rank as _inputs_coping_autre_rank,
)

#: GH #1731: the inferred option-25 position, where it sits beside a ranked strategy.
CODE25_RANK_DERIVATION = _coping_autre_rank_key('Senegal')


def inputs_shocks_code25_rank(wave='2021-22'):
    """Registry `inputs`: the raw s14bq05__1..26 of the rows the shocks hook stamps."""
    return _inputs_coping_autre_rank('Senegal', wave)


def shocks(df):
    '''HowCoped0..2 by the survey's own rank: s14bq05__N holds a rank label or Non.

    Column 25, `Autre stratégie`, carries the Oui/Non label set, so its rank is not
    in the file (GH #1556): it takes the rank no other strategy holds
    (`ehcvm.derive_coping_autre_rank`).  Beside a ranked strategy the position is
    inferred and the row carries `Senegal::shocks::code25-rank-inferred` (GH #1731);
    alone it is the household's only answer and carries no key.  All 65 rows that
    choose it here choose nothing else, so no served row carries the key today.
    The instrument allows three strategies, so a fourth falls off the three served
    slots and is dropped (0 held rows).

    Then the GH #1917 occurrence rule (GH #1958): every shock the household reported
    is a row, with Experienced, Month and Year.  The grid is marked first: a grid
    answered with nothing chosen has no position, yet it is a follow-up (ruling
    2026-12-11, item 4).
    '''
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

        # GH #1731: beside a ranked strategy the position is inferred, and the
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
    # Written only where a row carries the key, as Mali's hook does: a column NA
    # on every row fails the all-null checks (PR #2172 review).
    if any(not pd.isna(d) for d in derivation):
        df['Derivation'] = pd.array(derivation, dtype='string')
    return _experienced_shocks(df.drop(columns=cope_cols))


def household_roster(df):
    '''
    Formatting dataframe to calculate ages
    '''

    # The previous -1 pre-strip and negative-result post-null in this
    # function were subsumed by the 2026-04-25 age_handler hardening
    # (commit 63866d8e): age_handler now rejects sentinel and
    # out-of-biological-range inputs at the source via _is_plausible_age
    # and [0, 120] clamps on the DOB and year-math fallback paths.
    def _age_from_row(x):
        return tools.age_handler(
            age=x["Age"][0], d=x["Age"][1], m=x["Age"][2], y=x["Age"][3],
            interview_date=x["interview_date"], interview_year=2021,
        )

    df["Age"] = df.apply(_age_from_row, axis=1)
    df = df.drop('interview_date', axis='columns')

    # Drop CAPI preload ghost rows: Survey Solutions pre-populates a fixed
    # roster grid from a prior enumeration round (s01qpreload_* columns).
    # Rows where the interviewer did not fill in Section-1 live columns
    # (s01q01-s01q04a) remain as blank entries.  Drop any row where all
    # three of Sex, Age, and Relationship are null.
    df = df.dropna(subset=['Sex', 'Age', 'Relationship'], how='all')

    return df


# GH #2343 (ruling @ligon 2026-12-23): an organic-fertilizer total of 98 in a household
# whose own 16A.24 amounts include the code 98 is served unknown (the shared rule,
# lsms_library.ehcvm.derive_unknown_manure_total; Senegal::plot_inputs::organic-total-98-unknown).
def inputs_unknown_manure_total(wave='2021-22'):
    '''Registry `inputs`: each organic total served unknown, as released, at (t, i, input).'''
    from pathlib import Path

    from lsms_library.ehcvm import unknown_manure_total_inputs
    from lsms_library.paths import countries_root
    here = Path(countries_root()) / 'Senegal'
    s16b_plot_inputs = tools.get_formatting_functions(
        here / '_' / 's16b_2021.py', 's16b_2021')['s16b_plot_inputs']
    household_id = tools.get_formatting_functions(here / '_' / 'senegal.py', 'senegal')['i']
    maps = {name: tools.get_categorical_mapping(
        tablename=name, idxvars='Original Label', dirs=[str(here / wave / '_'), str(here / '_')],
        **{'Preferred Label': 'Preferred Label'})
        for name in ('harmonize_input', 'harmonize_seed_crop', 'u')}
    data = here / wave / 'Data'
    raw = tools.get_dataframe(str(data / 's16b_me_sen2021.dta'), convert_categoricals=False)
    s16a = tools.get_dataframe(str(data / 's16a_me_sen2021.dta'), convert_categoricals=False)
    frame = s16b_plot_inputs(raw, household_id=household_id,
                             input_map=maps['harmonize_input'],
                             seed_crop_map=maps['harmonize_seed_crop'], unit_map=maps['u'])
    return unknown_manure_total_inputs(frame.reset_index(), s16a, wave)


# --- crop_production 2021-22 (GH #2747) ------------------------------------

KEY_HH_CROP_SALE = 'Senegal::crop_production::hh-crop-sale-single-row'
KEY_HARVEST_TO_DATE = 'Senegal::crop_production::harvest-to-date'
KEY_HARVEST_DISPOSITIONS = 'Senegal::crop_production::harvest-from-dispositions'
KEY_SURVEY_KG = 'Senegal::crop_production::survey-kg-estimate'
KEY_SOLD_KG = 'Senegal::crop_production::sold-kg-estimate'


def strip_code_prefix(value):
    '''Strip the leading numeric code prefix (e.g. "1. Kg" -> "Kg") from an
    EHCVM-2 Stata value label; NA stays NA.'''
    import re
    if pd.isna(value):
        return pd.NA
    return re.sub(r'^\d+\s*\.\s*', '', str(value).strip())


def household_ids(frame):
    '''The pre-walk `i` of each row of a (grappe, menage) file, matching sample().i.'''
    return frame[['grappe', 'menage']].apply(i, axis=1)


def plot_ids(frame, field, parcel):
    '''`{field}_{parcel}`: the spelling of plot_features' plot_id.'''
    return (frame[field].apply(tools.format_id).astype('string') + '_'
            + frame[parcel].apply(tools.format_id).astype('string'))


def _food_table():
    from pathlib import Path
    from lsms_library.paths import countries_root
    root = Path(countries_root()) / 'Senegal'
    return tools.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        dirs=[f'{root / "2021-22" / "_"}/', f'{root / "_"}/'],
        **{'Preferred Label': 'Preferred Label'})


def crop_labels(codes):
    '''The served crop of each crop code, read BY CODE off s16cq04's value labels.

    s16dq01 carries no value labels for codes 53-60 (Agrume, Manguier, Anacarde,
    Ananas, Banane douce, goyavier, Noix de coco), four of which occur in s16d.
    s16cq04 labels every code used in either file, with a leading "<N>. " prefix.
    Stripping the prefix aligns every shared crop with 2018-19 and plot_inputs;
    unmapped labels pass through unchanged, matching 2018-19 and Benin 2021-22.
    '''
    from pathlib import Path
    from lsms_library.paths import countries_root
    names = tools.get_dataframe(
        str(Path(countries_root()) / 'Senegal' / '2021-22' / 'Data'
            / 's16c_me_sen2021.dta'),
        categories_only=True)['s16cq04']
    table = _food_table()
    served = {}
    for code, label in names.items():
        clean = strip_code_prefix(label)
        served[int(code)] = table.get(clean, clean)
    codes = pd.to_numeric(codes, errors='coerce').astype('Int64')
    unknown = sorted(set(codes.dropna().astype(int)) - set(served))
    if unknown:
        raise ValueError(f'Senegal 2021-22 crop codes with no s16cq04 label: {unknown}')
    return codes.map(served).astype('string')


def unit_labels(series):
    '''Strip EHCVM-2 numeric prefixes and map through the merged `u` table; NA stays NA.'''
    from lsms_library.ehcvm import served_unit_labels
    raw = series.astype('string').map(strip_code_prefix)
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('Senegal', known)))
    return raw.map(served).astype('string')


# The release bindings below are specific to Senegal EHCVM-2 (ledger #2747 §§2–5).
_CROP_PAIR = ['i', 'crop']
_PLOT_FIELDS = ['s16cq02', 's16cq03', 's16cq04', 's16cq11', 's16cq12',
                's16cq16a', 's16cq16b', 's16cq16c', 's16cq16d']
_SALE_FIELDS = ['s16dq01', 's16dq04', 's16dq05a', 's16dq05b', 's16dq05c', 's16dq06']


def derive_crop_kg_estimate(kilograms, quantity):
    '''The estimated total in 16C.16c or 16D.05c, after missing-code decoding.

    A zero beside a positive native amount is no answer (#1436). A reported
    weight on its own survives, including a zero with no native quantity.
    '''
    kg = pd.to_numeric(kilograms, errors='raise').astype('float64')
    amount = pd.to_numeric(quantity, errors='raise')
    return kg.mask(kg.eq(0) & amount.gt(0).fillna(False))


def _crop_source(wave, path, crop):
    '''Pair the stored numeric answers with this file's own value labels.

    The ordinary label read also files the build's missing-code audit.
    Numeric answers stay available to derivation_inputs, including codes.
    Crop joins use 16C's numeric identifiers until the final display step.
    '''
    if wave != '2021-22':
        raise ValueError(f'Senegal crop_production covers 2021-22 only, not {wave!r}')
    from lsms_library import missing_codes
    raw = tools.get_dataframe(path, convert_categoricals=False, missing_codes=False)
    labels = tools.get_dataframe(path, convert_categoricals=True)
    if not raw.index.equals(labels.index):
        raise ValueError('Senegal crop_production: misaligned label and code reads')
    raw = raw.loc[raw[crop].notna()].copy()
    raw['i'] = household_ids(raw).astype('string')
    raw['crop'] = raw[crop].astype('Int64')
    decoded, mask, _ = missing_codes.decode(raw, *missing_codes.locate(path))
    return raw, decoded, labels.loc[raw.index], mask


def crop_harvest_lines(wave, source=None):
    '''16C plot inputs and native harvest answers before attaching 16D.'''
    from lsms_library.paths import countries_root
    if source is None:
        source = countries_root() / 'Senegal' / wave / 'Data' / 's16c_me_sen2021.dta'
    raw, decoded, labels, _ = _crop_source(wave, source, 's16cq04')
    if raw[['s16cq02', 's16cq03']].isna().any(axis=None):
        raise ValueError('Senegal crop_production: a crop line lacks a plot')
    out = raw[_CROP_PAIR + _PLOT_FIELDS].copy()
    out['plot_id'] = plot_ids(raw, 's16cq02', 's16cq03')
    out['u'] = unit_labels(labels['s16cq16b'])
    out['Quantity'] = decoded['s16cq16a']
    out['Quantity_kg'] = derive_crop_kg_estimate(decoded['s16cq16c'], decoded['s16cq16a'])
    out['finished'] = labels['s16cq11'].map(strip_code_prefix).astype('string')
    if not out['finished'].equals(
            raw['s16cq11'].map({1: 'Oui', 2: 'Non', 3: 'Récolte nulle'}).astype('string')):
        raise ValueError('Senegal crop_production: unexpected 16C.11 harvest status')
    inter = labels['s16cq07'].astype('string').map(strip_code_prefix)
    out['intercropped'] = inter.map({'Association de cultures': True, 'Pure': False}).astype('boolean')
    if not out['intercropped'].isna().equals(raw['s16cq07'].isna()):
        raise ValueError('Senegal crop_production: unexpected 16C.07 association')
    return out


def crop_disposition_records(wave, source=None):
    '''Stored and decoded 16D answers. Both views have the same source index.

    Select rows on decoded values even inside missing_codes.native() (#2336).
    In 16D unit 19 is Autre. In 16C it is Charette and Autre is 21.
    '''
    from lsms_library.ehcvm import CODED_OPERAND, DISPOSITIONS
    from lsms_library.paths import countries_root
    if source is None:
        source = countries_root() / 'Senegal' / wave / 'Data' / 's16d_me_sen2021.dta'
    raw, out, labels, mask = _crop_source(wave, source, 's16dq01')
    if out is raw:  # No code matched. Keep numeric units for duplicate checks and inputs.
        out = raw.copy()
    out[CODED_OPERAND] = False
    if mask is not None:
        operands = [v + 'a' for v in DISPOSITIONS if v + 'a' in mask]
        out[CODED_OPERAND] = mask[operands].any(axis=1)
    for field in DISPOSITIONS:
        unit = field + 'b'
        out[unit] = unit_labels(labels[unit])
        other = out[unit].eq('Autre (à préciser)').fillna(False)
        if (other != raw[unit].eq(19)).any():
            raise ValueError(f'Senegal crop_production: unexpected {unit} unit dictionary')
    return raw, out


def crop_sales(raw, records):
    '''Filter sales before checking duplicates, comparing all stored fields.'''
    from lsms_library.ehcvm import hh_crop_records, is_crop_sale
    sale = is_crop_sale(records['s16dq05a'], records['s16dq06'])
    kept = hh_crop_records(raw.loc[sale]).index
    sold = records.loc[kept]
    return sold[_CROP_PAIR].assign(
        Quantity_sold=sold['s16dq05a'], Unit_sold=sold['s16dq05b'],
        Value_sold=sold['s16dq06'],
        Quantity_sold_kg=derive_crop_kg_estimate(sold['s16dq05c'], sold['s16dq05a']))


def _same_other_unit(records):
    '''Several positive 'other' quantities need one explicit common unit.

    Keep a lone positive amount in its own other unit. Do not publish any
    write-in. Unspecified or incompatible units cannot justify addition.
    '''
    from lsms_library.ehcvm import DISPOSITIONS
    positive = pd.DataFrame({
        v: records[v + 'a'].gt(0) & records[v + 'b'].eq('Autre (à préciser)')
        for v in DISPOSITIONS
    }).fillna(False)
    count = positive.sum(axis=1)
    names = pd.DataFrame({
        v: records[v + 'b_autre'].astype('string').str.strip().str.casefold()
        .str.replace(r'\s+', ' ', regex=True).replace('', pd.NA).where(positive[v])
        for v in DISPOSITIONS
    })
    return count.le(1) | (names.count(axis=1).eq(count) & names.nunique(axis=1).eq(1))


def harvest_dispositions(lines, raw, records):
    '''16D candidates for ehcvm.harvest_totals, one per eligible pair.

    Count any reported plot kg as a recorded harvest (#2747, ledger §6).
    Two duplicate non-sale pairs already have native harvests. Exclude
    ineligible pairs first, then reject conflicts before checking units.
    '''
    from lsms_library.ehcvm import hh_crop_records
    admissible = (lines['finished'].eq('Oui').fillna(False)
                  & lines['Quantity'].isna() & lines['Quantity_kg'].isna())
    ok = admissible.groupby([lines['i'], lines['crop']]).all()
    eligible = pd.MultiIndex.from_frame(raw[_CROP_PAIR]).isin(ok.index[ok])
    keep = hh_crop_records(raw.loc[eligible]).index
    candidates = records.loc[keep]
    return candidates.loc[_same_other_unit(candidates)]


def _crop_inputs(frame, wave):
    '''Replace crop codes with served labels, leaving household rekeying to Country.'''
    return (frame.assign(t=wave, crop=crop_labels(frame['crop']))
            .set_index(['t', 'i'] + (['plot_id'] if 'plot_id' in frame else []) + ['crop']))


def inputs_hh_crop_sale(wave='2021-22'):
    '''The original sale and plot identifiers behind a single-line attachment.'''
    lines = crop_harvest_lines(wave)
    raw, records = crop_disposition_records(wave)
    sold = crop_sales(raw, records)
    single = lines.loc[~lines.duplicated(_CROP_PAIR, keep=False)]
    out = raw.loc[sold.index, _CROP_PAIR + _SALE_FIELDS].merge(
        single[_CROP_PAIR + ['s16cq02', 's16cq03', 's16cq04']],
        on=_CROP_PAIR, how='inner', validate='one_to_one')
    return _crop_inputs(out, wave)


def inputs_sold_kg_estimate(wave='2021-22'):
    '''Original 16D answers for each sale with a served kilogram total.'''
    raw, records = crop_disposition_records(wave)
    sold = crop_sales(raw, records).dropna(subset=['Quantity_sold_kg'])
    return _crop_inputs(raw.loc[sold.index, _CROP_PAIR + _SALE_FIELDS], wave)


def inputs_harvest_to_date(wave='2021-22'):
    '''The unfinished plot lines that report a native amount or kg alone.'''
    lines = crop_harvest_lines(wave)
    keep = lines['finished'].eq('Non') & lines[['Quantity', 'Quantity_kg']].notna().any(axis=1)
    return _crop_inputs(lines.loc[keep, _CROP_PAIR + ['plot_id'] + _PLOT_FIELDS], wave)


def inputs_survey_kg_estimate(wave='2021-22'):
    '''Original 16C answers for each plot with a served kilogram total.'''
    lines = crop_harvest_lines(wave).dropna(subset=['Quantity_kg'])
    return _crop_inputs(lines[_CROP_PAIR + ['plot_id'] + _PLOT_FIELDS], wave)


def _disposition_inputs(wave, *, refused):
    '''One original 16D record per total, with 16C answers in plot order.

    For a multi-plot crop each 16C field is a tuple. Keeping the plot
    evidence together avoids repeating a household's disposition amounts.
    '''
    from lsms_library.ehcvm import CODED_OPERAND, DISPOSITIONS, harvest_totals
    lines = crop_harvest_lines(wave)
    raw, records = crop_disposition_records(wave)
    candidates = harvest_dispositions(lines, raw, records)
    pairs = harvest_totals(lines, candidates).index
    if refused:
        otherwise = harvest_totals(lines, candidates.drop(columns=CODED_OPERAND)).index
        pairs = otherwise.difference(pairs)
    fields = ['s16dq01'] + [v + suffix for v in DISPOSITIONS for suffix in ('a', 'b')]
    chosen = pd.MultiIndex.from_frame(candidates[_CROP_PAIR]).isin(pairs)
    disp = raw.loc[candidates.index[chosen], _CROP_PAIR + fields]
    plots = lines.loc[pd.MultiIndex.from_frame(lines[_CROP_PAIR]).isin(pairs)]
    evidence = plots.sort_values('plot_id').groupby(_CROP_PAIR)[_PLOT_FIELDS].agg(tuple)
    return _crop_inputs(disp.join(evidence, on=_CROP_PAIR, validate='one_to_one'), wave)


def inputs_harvest_from_dispositions(wave='2021-22'):
    '''The 16D answers and corresponding plot fields behind each harvest total.'''
    return _disposition_inputs(wave, refused=False)


def inputs_harvest_from_dispositions_refused(wave='2021-22'):
    '''Stored answers where an amount code prevents an otherwise eligible sum.'''
    return _disposition_inputs(wave, refused=True)
