# Formatting functions for CotedIvoire 2021-22 (EHCVM-2).  See _/CONTENTS.org "2021-22 wired".
import re
import warnings

import numpy as np
import pandas as pd

import lsms_library.local_tools as tools
# GH #2212: the `consumption` hook (ehcvm_welfare, served long), here and not in
# the country module, so that only the waves wiring it fold it into their hashes.
from lsms_library.consumption import ehcvm_welfare as consumption  # noqa: F401

from lsms_library.ehcvm import (
    derivation_key as _derivation_key,
    derive_region_milieu_stratum as _derive_region_milieu_stratum,
    food_acquired_ehcvm as _food_acquired_ehcvm,
    inputs_last_purchase as _inputs_last_purchase,
)

# The same projection as Togo 2021-22: Region, Rural and the GPS point are constant
# within a grappe, and this raises, naming the grappes, on the day one is not.
from lsms_library.transformations import (
    collapse_to_cluster_grain as cluster_features,
)

#: `i` of this wave.  11,589 of the 12,965 (grappe, menage) keys also occur in 2018-19,
#: and the head of the household under a recurring key agrees with the head under another
#: key of the same grappe as often as with its own (GH #1697): the keys do not name the same
#: household.  No link is served, so the ids must not be able to meet.
ID_PREFIX = 'E2_'


def i(value):
    '''Household id from (grappe, menage): 2018-19's form, with this wave's prefix.  None
    where the file has no key: s08a has 728 such rows, s14b 1,408 with no menage.'''
    grappe, menage = value.iloc[0], value.iloc[1]
    if pd.isna(grappe) or pd.isna(menage):
        return None
    return ID_PREFIX + tools.format_id(grappe) + tools.format_id(menage, zeropadding=3)


def pid(value):
    '''Person id, membres__id or numind: the file's member number.'''
    return tools.format_id(value)


def _upper(value):
    return value.upper() if isinstance(value, str) else value


#: This wave's own strata key (F1 of the GH #1697 red team; the maintainer accepted the
#: case fold on 2026-11-12, "the registry must reproduce it (own key)").  2018-19 keeps
#: `CotedIvoire::sample::region-milieu-stratum`, whose function serves the labels as filed.
KEY_STRATUM = 'CotedIvoire::sample::region-milieu-stratum-upper-region'


def derive_upper_region_milieu_stratum(region, milieu):
    '''GH #1575's region x milieu label with the region upper-cased first: the registered
    function of `KEY_STRATUM`, which reproduces the served value from the raw s00q01 and
    s00q04.  The shared ``ehcvm.derive_region_milieu_stratum`` does the rest, with its
    rules unchanged: NA where either label is missing or blank, a code refused.  This file
    labels 23 of the 33 regions in lower case (`poro`, `gÔh`) on 2018-19's codes, and
    upper case is 2018-19's label on all 33.'''
    return _derive_region_milieu_stratum(_upper(region), milieu)


def strata_label_upper_region(row):
    '''[s00q01, s00q04]: `derive_upper_region_milieu_stratum`, as a cell formatter.  The
    region part of `strata` is therefore `cluster_features.Region` (mapping.Region).'''
    return derive_upper_region_milieu_stratum(row.iloc[0], row.iloc[1])


def sample(df):
    '''Stamp this wave's strata key on every row with a stratum, and on no other.'''
    out = df.copy()
    key = pd.Series(KEY_STRATUM, index=out.index, dtype='string')
    out['Derivation'] = key.where(out['strata'].notna())
    return out


def Region(value):
    '''s00q01, on 2018-19's spelling: this file labels 23 of the 33 regions in lower case
    (`poro`, `gÔh`), on the same codes; upper-casing gives 2018-19's label on all 33.'''
    return _upper(value)


_MONTH = {'Janvier': 1, 'Février': 2, 'Mars': 3, 'Avril': 4, 'Mai': 5, 'Juin': 6,
          'Juillet': 7, 'Août': 8, 'Septembre': 9, 'Octobre': 10, 'Novembre': 11,
          'Décembre': 12}


def Age(value):
    '''[s01q04a, s01q03a, s01q03b, s01q03c], with the month label as a number.

    The name collides with the `assets` myvar `Age: s12q07`, which the framework
    binds to this by name with a scalar; a scalar passes through (GH #321).
    '''
    if not isinstance(value, pd.Series):
        return value
    result = list(value)
    result[2] = _MONTH.get(value.iloc[2])
    return result


def roster_age(stated, day, month, year, visit):
    '''
    One person's age: the stated age, else the birth date at the household's visit, else
    0 for a baby born in the year of the visit (``infant_age``).

    ``household_roster`` serves it and ``people_last7days.working_age`` tests it, so the
    two cannot disagree.  The first four arguments are what ``Age`` returns; ``visit`` is
    s00q23a.
    '''
    if pd.isna(stated):
        stated = None
    age = tools.age_handler(age=stated, d=day, m=month, y=year,
                            interview_date=visit, interview_year=2021)
    return tools.infant_age(age, year, visit)


def household_roster(df):
    '''Age from the stated years, else from the birth date and the interview date.

    s01q04a is filled on 3,918 of 64,491 members and s01q03c on all of them.  One member
    has the year 1900 and no stated age; age_handler judges it.
    '''
    df['Age'] = df.apply(lambda x: roster_age(*x['Age'], x['interview_date']), axis=1)
    return df.drop('interview_date', axis='columns')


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

AFFECTED = ['AffectedIncome', 'AffectedAssets', 'AffectedProduction', 'AffectedConsumption']

_RANK = {'Première stratégie': 0, 'Deuxième strategie': 1, 'Troisième stratégie': 2}


from lsms_library.ehcvm import (  # noqa: E402
    coping_autre_rank_key as _coping_autre_rank_key,
    derive_coping_autre_rank as _derive_coping_autre_rank,
    inputs_coping_autre_rank as _inputs_coping_autre_rank,
)

#: GH #1731: the inferred option-25 position, where it sits beside a ranked strategy.
CODE25_RANK_DERIVATION = _coping_autre_rank_key('CotedIvoire')


def inputs_shocks_code25_rank(wave='2021-22'):
    """Registry `inputs`: the raw s14bq05__1..26 of the rows the shocks hook stamps."""
    return _inputs_coping_autre_rank('CotedIvoire', wave)


from pathlib import Path as _ShockPath  # noqa: E402
# GH #1958 (GH #1917's rule): the occurrence rule is the country's
# (``../../_/cotedivoire_shocks.py``), loaded by path as the other EHCVM
# countries' wave hooks load theirs.
import lsms_library._formatting_leaf as _formatting_leaf  # noqa: E402
_experienced_shocks = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'cotedivoire_shocks.py',
    'experienced_shocks')
# Marks a row whose coping grid was answered, before the grid becomes the
# positions (NA on a row that chose nothing): membership evidence only.
_mark_coping_grid = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'cotedivoire_shocks.py',
    'mark_coping_grid')


def shocks(df):
    '''HowCoped0..2 by the survey's own rank: s14bq05__N holds a rank label or Non,
    where 2018-19's s14q05__N held an indicator.

    Column 25, "Autre strategie", is the exception: 25 of the 26 columns carry the
    `strategie` label set and this one `nonoui`, so it says Oui with no rank.  It
    takes the least rank no ranked strategy holds (`ehcvm.derive_coping_autre_rank`,
    GH #1731), which is the first empty slot; a fourth strategy has no slot.  Beside
    a ranked strategy the position is inferred and the row carries
    `CotedIvoire::shocks::code25-rank-inferred`; alone it is the household's only
    answer and carries no key.  In the release all 15 of its rows name no other
    strategy, so no row carries the key.  Each ranked strategy keeps its own slot,
    as before.

    Then the GH #1917 occurrence rule (GH #1958), on the followed-up rows ONLY: they
    gain Experienced, Month and Year, and no row is added.  The rows this file
    reports with no follow-up (7,885) stay unserved, because its keys are damaged and
    the rule refuses them (31 with no complete (i, Shock) key, 66 sharing a key with
    another reported shock): _/CONTENTS.org, GH #1958 entry.  The grid is marked
    first: a grid answered with nothing chosen has no position, yet it is a follow-up
    (ruling 2026-12-11, item 4).
    '''
    # Only a row with follow-ups is served: the framework would drop the rest anyway, and
    # with them gone the grain audit counts this file's real collisions, not empty rows.
    # Kept under GH #1958 until the key question is ruled (see the docstring).
    df = df[df[AFFECTED].notna().any(axis=1)].copy()
    df = _mark_coping_grid(df)
    cope = [c for c in df.columns if c.startswith('Cope')]
    how = {0: [], 1: [], 2: []}
    derivation = []
    for _, row in df[cope].iterrows():
        ranked = [np.nan, np.nan, np.nan]
        for c in cope:
            rank = _RANK.get(row[c])
            if rank is not None:
                ranked[rank] = COPING_LABELS[int(c.replace('Cope', ''))]
        held = {k + 1 for k in range(3) if not pd.isna(ranked[k])}
        autre = row['Cope25'] == 'Oui'
        # GH #1731: beside a ranked strategy the position is inferred, and the
        # row carries the registered key.  Alone, option 25 is not in doubt.
        derivation.append(CODE25_RANK_DERIVATION if (autre and held) else pd.NA)
        if autre:
            rank = _derive_coping_autre_rank(held)
            if rank <= 3:
                ranked[rank - 1] = COPING_LABELS[25]
        for k in range(3):
            how[k].append(ranked[k])
    for k in range(3):
        df[f'HowCoped{k}'] = how[k]
    # Written only where a row carries the key, as Mali's and Togo's hooks do: a
    # column NA on every row fails the all-null checks (PR #2172 review).
    if any(not pd.isna(d) for d in derivation):
        df['Derivation'] = pd.array(derivation, dtype='string')
    return _experienced_shocks(df.drop(columns=cope))


_HEAD = 'Chef de ménage'


def _head_links(frame):
    '''{row of an education line: the roster's pid} for the heads numbered differently.

    `ehcvm_individu` numbers the head 1 in the 86 households whose roster has no member 1
    (`membres__id` 2 to 11).  A line is linked only where it is its household's one line with
    no member, that household has one member with no line, both are the head, the sexes
    are equal and the ages are within a year (the stated age, else 2021 less the birth year).
    Anything else is left on its own number.  Ruled 2026-12-23 (GH #2295).
    '''
    lines = frame[frame['MemberNumber'].isna()]
    members = frame[frame['LineNumber'].isna()]
    pairs = (lines[~lines['i'].duplicated(keep=False)].reset_index(names='row')
             .merge(members[~members['i'].duplicated(keep=False)], on='i',
                    suffixes=('', '_member')))
    line, member = (lambda c: pairs[f'Line{c}']), (lambda c: pairs[f'Member{c}_member'])
    age = pd.to_numeric(member('Age'), errors='coerce').fillna(
        2021 - pd.to_numeric(member('BirthYear'), errors='coerce'))
    same = ((line('Relationship').astype(str) == _HEAD)
            & (member('Relationship').astype(str) == _HEAD)
            & (line('Sex').astype(str) == member('Sex').astype(str))
            & ((pd.to_numeric(line('Age'), errors='coerce') - age).abs() <= 1))
    return pairs[same].set_index('row')['pid_member']


def individual_education(df):
    '''The file's lines, with the 86 heads on the roster's number (`_head_links`).'''
    if 'MemberNumber' not in df.columns:
        raise RuntimeError('CotedIvoire 2021-22 individual_education needs s01_me_civ2021.dta '
                           'to link 86 household heads to household_roster (GH #2295)')
    levels = list(df.index.names)
    frame = df.reset_index()
    links = _head_links(frame)
    frame.loc[links.index, 'pid'] = links
    frame = frame[frame['LineNumber'].notna()]
    unlinked = int(frame['MemberNumber'].isna().sum()) - len(links)
    if unlinked:
        warnings.warn(f'CotedIvoire 2021-22 individual_education: {unlinked} lines match no '
                      f'roster member and keep their own number (GH #2295)')
    # The merge sorts its keys as text; put the lines back in the file's order.
    frame = (frame.assign(LineCluster=pd.to_numeric(frame['v']))
             .sort_values(['LineCluster', 'LineHousehold', 'LineNumber']))
    helpers = [c for c in frame.columns if c.startswith(('Line', 'Member'))]
    return frame.drop(columns=helpers).set_index(levels)


FIES_ITEMS = ['Worried', 'HealthyDiet', 'FewFoods', 'SkippedMeal',
              'AteLess', 'RanOut', 'Hungry', 'WholeDay']


def food_security(df):
    '''FIES_score: the count of True among the 8 items, NA where all 8 are missing.

    The file's 728 rows with no grappe and no menage hold nothing and are not households.
    '''
    df = df[df.index.get_level_values('i').notna()].copy()
    items = df[FIES_ITEMS]
    score = items.sum(axis=1, skipna=True).where(~items.isna().all(axis=1), other=pd.NA)
    df[items.columns] = items.astype('boolean')
    df['FIES_score'] = score.astype('Int64')
    return df


def interview_date(df):
    '''Visits as the country's hook melts them, for households interviewed: a Non rempli
    household records no start, and 167 of the 728 record an end.'''
    df = df[df['Result'].astype('string').str.strip().ne('Non rempli')].drop(columns='Result')
    return tools.melt_visit_intervals(df)


# --- food_acquired ------------------------------------------------------------------

FOOD_ACQUIRED_DERIVATION = _derivation_key('CotedIvoire')

_UNIT_CODE_PREFIX = re.compile(r'^\d+\.\s*')

#: A label of this file that names what 2018-19 spells otherwise.  The rest keep their
#: words, including the units 2018-19 kept apart and this file does not (`Bol/Cope`,
#: `Papier/feuille d'emballage`).
_UNIT_SPELLING = {'Cueillère': 'Cuillère'}


def _unit_label(value):
    '''s07bq03b, without the code: `139. Sachet` is 2018-19's `Sachet`.  The country's u
    table then serves it, as it serves 2018-19's.'''
    if not isinstance(value, str):
        return value
    label = _UNIT_CODE_PREFIX.sub('', value).strip()
    return _UNIT_SPELLING.get(label, label)


# --- s07bq03a: the producer's H and L rows (GH #1697) --------------------------------
#
# Ruling @ligon 2026-11-12, "H to NA, flag L (Recommended)", on the evidence of
# burst/isa-sm-20261112/reports/ehcvm2-s07bq03a-docsearch/REPORT.md §3 and _/CONTENTS.org
# "s07bq03a: H withheld, L flagged".  A positive s07bq03a off the quarter grid with four or
# more decimals (H) is read as the household's answer replaced by the producer with a
# region x milieu median per adult equivalent, re-expressed in the reported unit (UEMOA /
# World Bank, EHCVM Document de travail no 4, "Mesure de la pauvreté", 2019, §2.2: "la
# valeur aberrante sera remplacée par la médiane dans la région et le milieu de
# résidence"), which no document says was written into this file.  The row's s07bq04 and
# s07bq05 are off the grid with it (2,721 of 2,722 and 2,047 of 2,047 rows), so every
# quantity the row serves is withheld.  Off the grid with at most three decimals (L) is
# flagged and served: partly a conversion between unit triplets, low-to-moderate
# confidence.  2018-19, the control, has no H row and 2,868 L-shaped ones.

KEY_REPLACED = 'CotedIvoire::food_acquired::s07bq03a-outlier-replaced-withheld'
KEY_CONVERTED = 'CotedIvoire::food_acquired::s07bq03a-partial-triplet-conversion'

#: The recording grid of the instrument (2018-19: 99.0% of positive s07bq03a on it).
GRID = 0.25
#: The fewest decimals that mark a replaced value.
REPLACED_DECIMALS = 4
#: Relative tolerance of "is an integer" when counting decimals: the file holds some values
#: at single precision.  Between 1e-7 and 1e-5 the H count moves by 244 of 20,507 rows.
DECIMAL_TOLERANCE = 1e-6
CLASS_REPLACED = 'replaced'
CLASS_CONVERTED = 'converted'


def _decimals(x, most=8):
    x = np.asarray(x, dtype=float)
    out = np.full(x.shape, most + 1)
    for d in range(most, -1, -1):
        y = x * 10 ** d
        ok = np.abs(y - np.round(y)) <= DECIMAL_TOLERANCE * np.maximum(1.0, np.abs(y))
        out = np.where(ok, d, out)
    return out


def classify_s07bq03a(s07bq03a):
    ''''replaced' (H), 'converted' (L) or None for each s07bq03a.  The registered function
    of both keys.

    H: positive, off the quarter grid, and four or more decimals; L: positive, off the
    quarter grid, three decimals or fewer.  "On the grid" and "d decimals" are judged at
    the relative tolerance `DECIMAL_TOLERANCE`.
    '''
    q3 = pd.to_numeric(pd.Series(np.ravel(s07bq03a)), errors='coerce').to_numpy(dtype=float)
    k = q3 / GRID
    off = (q3 > 0) & ~(np.abs(k - np.round(k)) <= DECIMAL_TOLERANCE * np.maximum(1.0, np.abs(k)))
    d = _decimals(np.where(np.isnan(q3), 0.0, q3))
    out = np.full(q3.shape, None, dtype=object)
    out[off & (d >= REPLACED_DECIMALS)] = CLASS_REPLACED
    out[off & (d < REPLACED_DECIMALS)] = CLASS_CONVERTED
    return out


def _shared(df):
    '''GH #876: purchased Quantity x s07bq08 / s07bq07a, keyed; size in u (GH #1224).

    A row where s07bq04 + s07bq05 = s07bq03a exactly purchased nothing.  The shared hook
    subtracts in two orders, so 12 such rows reach the reshape at 1.1e-16 instead of 0; the
    file's own residual has no value between 0 and 0.001.  They go the way a true zero goes.
    '''
    out = _food_acquired_ehcvm(df, FOOD_ACQUIRED_DERIVATION)
    float_residue = (out.index.get_level_values('s') == 'purchased') & (out['Quantity'] < 1e-9).to_numpy()
    return out[~float_residue]


def _add_key(out, key, rows=None):
    from lsms_library.derivations import union_keys
    current = out['Derivation'].astype(object).to_numpy()
    rows = np.ones(len(out), dtype=bool) if rows is None else np.asarray(rows, dtype=bool)
    out['Derivation'] = pd.Series([union_keys([c, key]) if r else c for c, r in zip(current, rows)],
                                  index=out.index, dtype='string')
    return out


def _withhold_collisions(out, key):
    '''A withheld row that shares its served key (t, v, i, j, u, s) with another row -- two
    items of the file under one served j -- would be summed with it by the core collapse,
    which skips an NA, and the sum would be served as if whole.  So every row of such a
    group is withheld and keyed: no NA quantity leaves a valued row.'''
    keyed = out['Derivation'].fillna('').astype(str).str.split('+').apply(lambda ks: key in ks).to_numpy()
    dup = out.index.duplicated(keep=False)
    hit = keyed & dup
    if not hit.any():
        return out
    group = out.index.isin(out.index[hit])
    out = out.copy()
    out.loc[group, 'Quantity'] = np.nan
    out.loc[group, 'Expenditure'] = np.nan
    return _add_key(out, key, group)


def food_acquired(df):
    '''GH #876's construction, with the H rows withheld and the L rows flagged (GH #1697).

    `u` is respelled here because a one-column idxvar binds format_id, not a formatter;
    ConsumptionUnitCode and LastPurchaseUnitCode keep the code, which unit_match reads.

    Every served row of an H source row (purchased, produced, in-kind, as the filed
    quantities make them) carries Quantity NA and Expenditure NA under `KEY_REPLACED`: no
    NA quantity leaves a valued purchase.  Every served row of an L source row is served
    as filed under `KEY_CONVERTED`.
    '''
    df = df.rename(index=_unit_label, level='u')
    kind = classify_s07bq03a(df['Quantity'])
    parts = []
    rest = pd.isna(kind)
    if rest.any():
        parts.append(_shared(df[rest]))
    converted = kind == CLASS_CONVERTED
    if converted.any():
        parts.append(_add_key(_shared(df[converted]), KEY_CONVERTED))
    replaced = kind == CLASS_REPLACED
    if replaced.any():
        out = _shared(df[replaced])
        out['Quantity'] = np.nan
        out['Expenditure'] = np.nan
        parts.append(_add_key(out, KEY_REPLACED))
    return _withhold_collisions(pd.concat(parts), KEY_REPLACED)


S07BQ03A_RAW_VARIABLES = ['s07bq03a', 's07bq03b', 's07bq03c', 's07bq04', 's07bq05']


def _inputs_s07bq03a(wave, kind):
    '''The raw rows of one class, at (t, i, j), that are served at least one row.'''
    raw = _inputs_last_purchase('CotedIvoire', wave)
    raw = raw[classify_s07bq03a(raw['s07bq03a']) == kind]
    return raw[S07BQ03A_RAW_VARIABLES].copy()


def inputs_outlier_replaced(wave):
    '''Registry `inputs`: the H rows, s07bq03a, s07bq04 and s07bq05 as filed.'''
    return _inputs_s07bq03a(wave, CLASS_REPLACED)


def inputs_partial_triplet_conversion(wave):
    '''Registry `inputs`: the L rows, as filed.'''
    return _inputs_s07bq03a(wave, CLASS_CONVERTED)


def inputs_food_acquired(wave):
    """The registry `inputs` callable: raw section-7B answers at (t, i, j)."""
    return _inputs_last_purchase('CotedIvoire', wave)


# --- the wave's scripts, and the registry's raw inputs ------------------------------

KEY_HH_CROP_SALE = 'CotedIvoire::crop_production::hh-crop-sale-single-row'
KEY_HARVEST_TO_DATE = 'CotedIvoire::crop_production::harvest-to-date'
KEY_HARVEST_DISPOSITIONS = 'CotedIvoire::crop_production::harvest-from-dispositions'

#: The four dispositions of s16d: consumed, given, sold, in stock.
DISPOSITIONS = ('s16dq02', 's16dq03', 's16dq05', 's16dq13')


def household_ids(frame):
    '''The served `i` of each row of a (grappe, menage) file.'''
    return frame.apply(lambda r: i(pd.Series([r['grappe'], r['menage']])), axis=1)


def plot_ids(frame, field, parcel):
    '''`{field}_{parcel}`: the spelling of plot_features' plot_id.'''
    return (frame[field].apply(tools.format_id).astype('string') + '_'
            + frame[parcel].apply(tools.format_id).astype('string'))


def _levels():
    from pathlib import Path

    from lsms_library.paths import countries_root
    root = Path(countries_root()) / 'CotedIvoire'
    return [f'{root / "2021-22" / "_"}/', f'{root / "_"}/']


def crop_labels(series):
    '''A crop label through harmonize_food.  One the table does not name passes as
    recorded, and a code with no value label as its number: 56 to 60, 3,946 rows, whose
    names no document gives (_/CONTENTS.org, "2021-22 wired").'''
    table = tools.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label', dirs=_levels(),
        **{'Preferred Label': 'Preferred Label'})

    def label(value):
        if pd.isna(value):
            return pd.NA
        if isinstance(value, (int, float, np.integer, np.floating)):
            return tools.format_id(value)
        text = str(value).strip()
        return table.get(text, text)

    return pd.Series([label(v) for v in series], index=series.index, dtype='string')


def s16d_units(codes):
    '''Each s16d unit by code, on the served label.  The file labels 1 to 7 here and the
    rest are the codes of section 7B's list; harmonize_unit_s16d has them, read off this
    file.  A code on neither stays as its number.'''
    from lsms_library.ehcvm import served_unit_labels
    table = tools.get_categorical_mapping(
        tablename='harmonize_unit_s16d', idxvars='Code', dirs=_levels(),
        **{'Preferred Label': 'Preferred Label'})
    table = {int(code): label for code, label in table.items()}
    numbers = pd.to_numeric(codes, errors='coerce')
    raw = pd.Series([pd.NA if pd.isna(n) else table.get(int(n), tools.format_id(n)) for n in numbers],
                    index=codes.index, dtype='string')
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('CotedIvoire', known)))
    return raw.map(served).astype('string')


def _raw_crop_file(wave, name, crop):
    '''One crop file as recorded, with the served t, i and crop.'''
    from pathlib import Path

    from lsms_library.paths import countries_root
    src = tools.get_dataframe(str(Path(countries_root()) / 'CotedIvoire' / wave / 'Data' / name),
                              convert_categoricals=True)
    src = src[src[crop].notna()].copy()
    src['t'] = wave
    src['i'] = household_ids(src).astype('string').values
    src['crop'] = crop_labels(src[crop]).values
    return src


def inputs_hh_crop_sale(wave):
    '''Registry `inputs`: the s16d sale as recorded, with the field and parcel of the
    one s16c row it went on, one row per keyed served row, at (t, i, crop).'''
    from lsms_library.ehcvm import is_crop_sale
    harvest = _raw_crop_file(wave, 's16c_me_civ2021.dta', 's16cq04')
    sold = _raw_crop_file(wave, 's16d_me_civ2021.dta', 's16dq01')
    sold = sold[is_crop_sale(sold['s16dq05a'], sold['s16dq06'])]
    lines = harvest.groupby(['i', 'crop']).size()
    single = lines[lines == 1].index
    harvest = harvest[harvest.set_index(['i', 'crop']).index.isin(single)]
    out = sold[['t', 'i', 'crop', 's16dq01', 's16dq04', 's16dq05a', 's16dq05b', 's16dq06']].merge(
        harvest[['i', 'crop', 's16cq02', 's16cq03']], on=['i', 'crop'], how='inner',
        validate='one_to_one')
    return out.set_index(['t', 'i', 'crop'])


def inputs_harvest_to_date(wave):
    '''Registry `inputs`: the unfinished rows with a recorded quantity, at (t, i, crop).'''
    src = _raw_crop_file(wave, 's16c_me_civ2021.dta', 's16cq04')
    src = src[src['s16cq11'].astype('string').str.strip().eq('Non') & src['s16cq16a'].notna()]
    return src[['t', 'i', 'crop', 's16cq02', 's16cq03', 's16cq11', 's16cq12', 's16cq16a',
                's16cq16b']].set_index(['t', 'i', 'crop'])


def inputs_harvest_from_dispositions(wave):
    '''Registry `inputs`: every s16d record with its dispositions, at (t, i, crop).'''
    src = _raw_crop_file(wave, 's16d_me_civ2021.dta', 's16dq01')
    columns = [f'{var}{part}' for var in DISPOSITIONS for part in 'ab']
    return src[['t', 'i', 'crop', 's16dq01'] + columns].set_index(['t', 'i', 'crop'])


def _decoded(frame, path, columns):
    '''``frame`` with each of ``columns`` NA where the read decodes a missing-value code, as
    the build reads the file (_/missing_codes.yml), also inside ``derivation_inputs``, whose
    reads are native (``missing_codes.native``).  ``frame`` is indexed by the file's row
    labels.  On a frame the read already decoded it changes nothing.'''
    from lsms_library import missing_codes
    where = missing_codes.locate(path)
    if where is None:
        return frame
    native = tools.get_dataframe(path, convert_categoricals=False, missing_codes=False)
    mask = missing_codes.decode(native, *where)[1]
    if mask is None:
        return frame
    out = frame.copy()
    for col in columns:
        if col in mask.columns:
            hit = mask[col].reindex(out.index, fill_value=False).to_numpy(dtype=bool)
            out[col] = out[col].mask(hit)
    return out


def refused_harvest_pairs(wave):
    '''The (i, crop) pairs whose harvest-from-dispositions total ``ehcvm.harvest_totals``
    refuses for a decoded operand (maintainer ruling 2026-12-21, GH #2161): every other
    rule keeps them, so they are in its result without the ``coded_operand`` column and
    not with it.  Built as 2021-22/_/crop_production.py builds them, on the values it
    reads, decoded: read natively, a 9999 would be a positive disposition (and an
    s16cq16a of 9999 a recorded harvest), and a pair whose only disposition it was would
    count as refused.'''
    from pathlib import Path

    from lsms_library import missing_codes
    from lsms_library.ehcvm import CODED_OPERAND, harvest_totals
    from lsms_library.paths import countries_root
    data = Path(countries_root()) / 'CotedIvoire' / wave / 'Data'
    operands = [f'{var}a' for var in DISPOSITIONS]

    def read(name, columns):
        path = str(data / name)
        labels = tools.get_dataframe(path, convert_categoricals=True)
        codes = _decoded(tools.get_dataframe(path, convert_categoricals=False), path, columns)
        return labels, codes

    labels, codes = read('s16c_me_civ2021.dta', ['s16cq16a'])
    keep = codes['s16cq04'].notna().values
    labels, codes = labels[keep], codes[keep]
    lines = pd.DataFrame({
        'i': household_ids(codes).astype('string').values,
        'crop': crop_labels(labels['s16cq04']).values,
        'Quantity': pd.to_numeric(codes['s16cq16a'], errors='coerce').values,
        'finished': labels['s16cq11'].astype('string').values,
    })
    path = str(data / 's16d_me_civ2021.dta')
    native = tools.get_dataframe(path, convert_categoricals=False, missing_codes=False)
    where = missing_codes.locate(path)
    mask = None if where is None else missing_codes.decode(native, *where)[1]
    coded = pd.Series(False, index=native.index)
    if mask is not None:
        present = [c for c in operands if c in mask.columns]
        if present:
            coded = mask[present].any(axis=1).reindex(native.index, fill_value=False)
    labels, codes = read('s16d_me_civ2021.dta', operands)
    keep = codes['s16dq01'].notna().values
    labels, codes, coded = labels[keep], codes[keep], coded[keep]
    flagged = pd.DataFrame({'i': household_ids(codes).astype('string').values,
                            'crop': crop_labels(labels['s16dq01']).values})
    for var in DISPOSITIONS:
        flagged[f'{var}a'] = pd.to_numeric(codes[f'{var}a'], errors='coerce').values
        flagged[f'{var}b'] = s16d_units(codes[f'{var}b']).values
    flagged[CODED_OPERAND] = coded.to_numpy(dtype=bool)
    kept = harvest_totals(lines, flagged.drop(columns=CODED_OPERAND)).index
    return kept.difference(harvest_totals(lines, flagged).index)


def inputs_harvest_from_dispositions_refused(wave):
    '''Registry `inputs` of the deletion entry: the s16d records of the refused pairs as
    recorded (the decoded operand reads as its stored code), at (t, i, crop).  2021-22: 3
    records, each the pair's only s16c line.'''
    refused = refused_harvest_pairs(wave)
    src = _raw_crop_file(wave, 's16d_me_civ2021.dta', 's16dq01')
    columns = [f'{var}{part}' for var in DISPOSITIONS for part in 'ab']
    out = src[src.set_index(['i', 'crop']).index.isin(refused)]
    return out[['t', 'i', 'crop', 's16dq01'] + columns].set_index(['t', 'i', 'crop'])
