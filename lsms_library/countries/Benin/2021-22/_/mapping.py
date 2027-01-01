# Formatting functions for Benin 2021-22 (EHCVM-2).  See _/CONTENTS.org "2021-22 wired".
import numpy as np
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.derivations import union_keys as _union_keys
# GH #2212: the `consumption` hook (ehcvm_welfare, served long), here and not in
# the country module, so that only the waves wiring it fold it into their hashes.
from lsms_library.consumption import ehcvm_welfare as consumption  # noqa: F401

from lsms_library.ehcvm import (
    coping_autre_rank_key as _coping_autre_rank_key,
    derive_coping_autre_rank as _derive_coping_autre_rank,
    inputs_coping_autre_rank as _inputs_coping_autre_rank,
)
from lsms_library.ehcvm import (
    derivation_key as _derivation_key,
    food_acquired_with_unit_weights as _food_acquired_with_unit_weights,
    inputs_last_purchase as _inputs_last_purchase,
    inputs_unit_weight as _inputs_unit_weight,
)

# GH #1575's construction, extended to this wave (ruling 2026-11-12, "Same rule as
# #1575"): `strata` is the cover's department label and milieu label, by the shared
# helper, and `sample` stamps the registry key on every row with a stratum.  The
# registry's `inputs` callable is 2018-19's, which reads each wave's own cover.
from lsms_library.ehcvm import (  # noqa: E402
    stamp_region_milieu_stratum as _stamp_region_milieu_stratum,
    strata_label,
)


GROUP_A_KEY = 'Benin::panel_ids::same-key-roster-continuation'


def _linked_ids():
    """Validate both Design A sources before masking on the original IDs."""
    from lsms_library.country import _read_crosswalk_json
    from lsms_library.paths import countries_root, data_root

    paths = []

    def read(name):
        # Country.load_json_cache checks the private JSON first.
        path = data_root('Benin') / '_' / f'{name}.json'
        if not path.exists():
            path = countries_root() / 'Benin' / '_' / path.name
        paths.append(path)
        return _read_crosswalk_json(path, name)

    updated = read('updated_ids')
    links = updated.get('2021-22')
    if (set(updated) != {'2018-19', '2021-22'} or updated['2018-19'] or not links
            or any(not prev.isdecimal() or cur != ID_PREFIX + prev for cur, prev in links.items())
            or read('panel_ids') != {f'2021-22,{k}': f'2018-19,{v}' for k, v in links.items()}):
        raise ValueError(
            'Benin sample requires paired same-key links to 2018-19: every link must join a '
            '2021-22 household to the 2018-19 household with the same number, in both files. '
            f'Read {" and ".join(map(str, paths))}. Supply both files together, or remove '
            'the private ones to use the installed links.')
    return set(links)


def sample(df):
    """Stamp the stratum and any roster link. Every linked household has a panel_weight.

    The survey ships no longitudinal weight, so panel_weight is the cross-sectional
    poids of each household linked to 2018-19, flagged Panel or not, as in Senegal,
    Niger, Mali and Togo (ruling 2026-12-31, GH #1738, replacing that day's NA for the
    45 Non panel continuations). In a cluster with both, the Non panel poids has a
    median of 2.18 times the Panel one.
    """
    out = _stamp_region_milieu_stratum(df, 'Benin')
    ids = pd.Index(out.index.get_level_values('i') if 'i' in out.index.names else out['i'])
    flag = out.pop('PanelHH').astype('string').str.strip()
    if not flag.isin(['Panel', 'Non panel']).all():
        raise ValueError('Benin sample requires a known PanelHH flag on every household')
    if ids.has_duplicates or not ids.astype(str).str.startswith(ID_PREFIX, na=False).all():
        raise ValueError('Benin sample requires unique raw 2021-22 household IDs')
    linked = ids.isin(_linked_ids())
    derived = linked & flag.eq('Non panel')
    out.loc[derived, 'Derivation'] = out.loc[derived, 'Derivation'].map(
        lambda key: _union_keys([key, GROUP_A_KEY]))
    out['panel_weight'] = out['panel_weight'].where(linked)
    return out


#: `i` of this wave, as built.  6,994 of the 8,032 (grappe, menage) keys also occur in
#: 2018-19, so the raw ids carry a prefix and cannot meet.  The link is the committed
#: crosswalk (_/panel_ids.py, _/updated_ids.json, GH #1705 and #1738). Only native
#: links and the high-confidence same-key continuations take the bare earlier ID.
#: Every other household keeps its own prefix. panel_ids.py relies on
#: the prefix for its no-chain / no-rename-onto-occupied guarantee: do not remove it.
ID_PREFIX = 'E2_'


def i(value):
    '''Household id from (grappe, menage): 2018-19's form, with this wave's prefix.'''
    return ID_PREFIX + tools.format_id(value.iloc[0]) + tools.format_id(value.iloc[1], zeropadding=3)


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
    '''Flag the people s01 records as having left, including those without a coded
    reason (GH #1565). The question is blank on some current members.

    s01q04a is filled on 42 of the 42,660 members and s01q03c on the other 42,618.  A
    birth date just after the interview gives a negative age, served NA, as 2018-19.
    '''
    df = df.copy()
    still = df.pop('StillMember').astype('string').str.strip().str.lower().fillna('')
    if not still.isin(['oui', 'non', '']).all():
        raise ValueError('Benin 2021-22 s01q00aa: unknown membership answer')
    gone = still.eq('non').astype('boolean')
    reason = df['DepartureReason'].astype('string').str.strip().replace('', pd.NA)
    if (reason.notna() & ~gone).any():
        raise ValueError('Benin 2021-22 s01q00b: reason without a departure')
    # Even a coded refusal counts as present under #1983.
    answered = df['MonthsSpent'].notna() | df.get('ResidenceMissingCode', False)
    if (gone & answered).any():
        raise ValueError('Benin 2021-22 s01q12: residence answer on a leaver')
    df['Departed'], df['DepartureReason'] = gone, reason
    df['MonthsSpent'] = df['MonthsSpent'].astype('Int64')

    df['Age'] = df.apply(lambda x: roster_age(*x['Age'], x['interview_date']), axis=1)
    # A False flag alone must not save an empty row from the all-null finalizer.
    live = df[['Sex', 'Age', 'Relationship', 'MonthsSpent']].notna().any(axis=1)
    return df.loc[gone | live].drop(columns='interview_date')


def cluster_features(df):
    '''The cover to (t, v), and a refusal if a grappe straddles two values.

    The same projection as 2018-19/_/mapping.py.  Region, Rural and the GPS point are
    constant within each of the 670 grappes.
    '''
    levels = list(df.index.names)
    spread = df.groupby(level=levels, observed=True).nunique(dropna=False)
    straddling = spread[(spread > 1).any(axis=1)]
    if len(straddling):
        raise ValueError(f'Benin cluster_features 2021-22: {len(straddling)} grappes carry '
                         f'more than one value:\n{straddling.head(10)}')
    return df[~df.index.duplicated(keep='first')]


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

_STRATEGY_RANK = {
    'Première stratégie': 1,
    'Deuxième strategie': 2,
    'Troisième stratégie': 3,
}


#: GH #1562: the inferred option-25 position, where it sits beside a ranked strategy.
CODE25_RANK_DERIVATION = _coping_autre_rank_key('Benin')


def inputs_shocks_code25_rank(wave='2021-22'):
    """Registry `inputs`: the raw s14bq05__1..26 of the rows the shocks hook stamps."""
    return _inputs_coping_autre_rank('Benin', wave)


from pathlib import Path as _ShockPath  # noqa: E402
# GH #1958 (GH #1917's rule): one row per experienced shock.  The occurrence rule
# is the country's (``../../_/benin_shocks.py``), loaded by path as Niger's,
# Burkina Faso's and Mali's wave hooks load theirs.
import lsms_library._formatting_leaf as _formatting_leaf  # noqa: E402
_experienced_shocks = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'benin_shocks.py',
    'experienced_shocks')
# Marks a row whose coping grid was answered, before the grid becomes the
# positions (NA on a row that chose nothing): membership evidence only.
_mark_coping_grid = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'benin_shocks.py',
    'mark_coping_grid')


def shocks(df):
    '''HowCoped0..2 by the survey's own rank: s14bq05__N holds a rank label or Non.

    Column 25, `Autre stratégie`, carries the Oui/Non label set, so its rank is not in
    the file.  It takes the rank no other strategy holds, as Niger's hook after GH #1556:
    ranks are otherwise gapless, and Burkina, which keeps the raw rank, shows 25 always
    filling the next one.  34 rows choose it here, 13 of them beside another strategy.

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
    return _experienced_shocks(df.drop(columns=cope_cols))


FIES_ITEMS = ['Worried', 'HealthyDiet', 'FewFoods', 'SkippedMeal',
              'AteLess', 'RanOut', 'Hungry', 'WholeDay']


def food_security(df):
    '''FIES_score: the count of True among the 8 items, NA where all 8 are missing.'''
    items = df[FIES_ITEMS].apply(lambda c: c.map({True: 1, False: 0}))
    score = items.sum(axis=1, skipna=True).where(~items.isna().all(axis=1), other=np.nan)
    df = df.copy()
    df[items.columns] = items.astype('boolean')
    df['FIES_score'] = score.astype('Int64')
    return df


FOOD_ACQUIRED_DERIVATION = _derivation_key('Benin')

#: s07bq03b and s07bq07b label one code book twice, and each lacks a code the other has:
#: 102 has no label in s07bq03b (47 rows) and is `Alvéole` in s07bq07b (126); 207 is
#: `Chaîne en bois` in s07bq03b (41) and has none in s07bq07b (13).  The questionnaire's
#: unit list prints both (PDF pp. 113-115).  A code with no label arrives as a number, so
#: unit_match would read it as another unit and the row would serve Expenditure NA.  The
#: other five differences fold under `_unit_key`: Kg/kg, Boite/Boîte, Bol/bol,
#: Morceau/morceau, Tongolo/tongolo.
_CONSUMPTION_UNIT_WITHOUT_LABEL = {102: 'Alvéole'}
_PURCHASE_UNIT_WITHOUT_LABEL = {207: 'Chaîne en bois'}


def _named_code(value, names):
    if isinstance(value, (int, float, np.integer, np.floating)) and pd.notna(value):
        return names.get(int(value), value)
    return value


def ConsumptionUnitCode(value):
    '''s07bq03b, with the label this variable lacks.'''
    return _named_code(value, _CONSUMPTION_UNIT_WITHOUT_LABEL)


def LastPurchaseUnitCode(value):
    '''s07bq07b, with the label this variable lacks.'''
    return _named_code(value, _PURCHASE_UNIT_WITHOUT_LABEL)


def food_acquired(df):
    '''GH #876: purchased Quantity x s07bq08 / s07bq07a, keyed; size in u (GH #1224).

    GH #1598: `Quantity_kg` from the survey's own national unit-weight table, as the
    four #1452 countries; which file and column, and why: lsms_library.ehcvm.NSU_TABLES.
    '''
    return _food_acquired_with_unit_weights(df, FOOD_ACQUIRED_DERIVATION, wave='2021-22')


def inputs_food_acquired(wave):
    """The registry `inputs` callable: raw section-7B answers at (t, i, j)."""
    return _inputs_last_purchase('Benin', wave)


def inputs_food_acquired_unit_weight(wave):
    """The registry `inputs` callable of the unit-weight derivation (GH #1598)."""
    return _inputs_unit_weight('Benin', wave)


# --- the wave's scripts, and the registry's raw inputs ------------------------------

KEY_HH_CROP_SALE = 'Benin::crop_production::hh-crop-sale-single-row'
KEY_HARVEST_TO_DATE = 'Benin::crop_production::harvest-to-date'
KEY_HARVEST_DISPOSITIONS = 'Benin::crop_production::harvest-from-dispositions'


def household_ids(frame):
    '''The served `i` of each row of a (grappe, menage) file.'''
    return frame.apply(lambda r: i(pd.Series([r['grappe'], r['menage']])), axis=1)


def plot_ids(frame, field, parcel):
    '''`{field}_{parcel}`: the spelling of plot_features' plot_id.'''
    return (frame[field].apply(tools.format_id).astype('string') + '_'
            + frame[parcel].apply(tools.format_id).astype('string'))



# GH #2343 (ruling @ligon 2026-12-23): an organic-fertilizer total of 98 in a household
# whose own 16A.24 amounts include the code 98 is served unknown (the shared rule,
# lsms_library.ehcvm.derive_unknown_manure_total; Benin::plot_inputs::organic-total-98-unknown).
from lsms_library.ehcvm import (  # noqa: E402
    unknown_manure_total_inputs as _unknown_manure_total_inputs,
)

#: No line of this wave is unknown by name (GH #2343).
UNKNOWN_MANURE_TOTAL_EXCEPTIONS = ()


def inputs_unknown_manure_total(wave='2021-22'):
    '''Registry `inputs`: each organic total served unknown, as released, at (t, i, input).'''
    from pathlib import Path

    from lsms_library.paths import countries_root
    here = Path(countries_root()) / 'Benin'
    data = here / wave / 'Data'
    codes = tools.get_dataframe(str(data / 's16b_me_ben2021.dta'), convert_categoricals=False)
    labels = tools.get_dataframe(str(data / 's16b_me_ben2021.dta'), convert_categoricals=True)
    s16a = tools.get_dataframe(str(data / 's16a_me_ben2021.dta'), convert_categoricals=False)
    applied = (codes['s16bq02'] == 1).to_numpy()
    codes, labels = codes[applied].copy(), labels[applied]
    table = tools.get_categorical_mapping(
        tablename='harmonize_input', idxvars='Original Label',
        dirs=[str(here / wave / '_'), str(here / '_')], **{'Preferred Label': 'Preferred Label'})
    codes['i'] = household_ids(codes).astype('string').to_numpy()
    codes['input'] = (labels['s16bq01'].astype('string').str.strip().map(table)
                      .astype('string').to_numpy())
    return _unknown_manure_total_inputs(codes, s16a, wave,
                                        exceptions=UNKNOWN_MANURE_TOTAL_EXCEPTIONS)


def members(frame):
    '''Keep current members for people_last7days. s04a has no answers on the
    leavers that household_roster flags via s01q00aa (GH #1565).'''
    from pathlib import Path

    from lsms_library.paths import countries_root
    roster = tools.get_dataframe(str(Path(countries_root()) / 'Benin' / '2021-22' / 'Data'
                                     / 's01_me_ben2021.dta'), convert_categoricals=True)
    gone = roster[roster['s01q00aa'].astype('string').str.strip().str.lower().eq('non').fillna(False)]
    key = ['grappe', 'menage', 'membres__id']
    out = frame.merge(gone[key].assign(_gone=True), on=key, how='left', validate='one_to_one')
    return out[out['_gone'].isna()].drop(columns='_gone')


def _food_table():
    from pathlib import Path

    from lsms_library.paths import countries_root
    root = Path(countries_root()) / 'Benin'
    return tools.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        dirs=[f'{root / "2021-22" / "_"}/', f'{root / "_"}/'],
        **{'Preferred Label': 'Preferred Label'})


def crop_labels(codes):
    '''The served crop of each crop code, read BY CODE off s16cq04's value labels.

    s16dq01 labels only codes 1-47 and 65: its 1,089 rows of codes 51-64, 919 of them
    Soja, carry no label at all, and it spells 42 and 65 otherwise than s16cq04
    (`Amarante (Tchapata)` and `Amarante(Tchapata)`).  So a join of s16d to s16c on the
    labels misses 1,098 of the 7,701 pairs that join on the codes.  A label the table does
    not name passes as recorded, as in 2018-19 (Soja, Anacarde).
    '''
    from pathlib import Path

    from lsms_library.paths import countries_root
    names = tools.get_dataframe(str(Path(countries_root()) / 'Benin' / '2021-22' / 'Data'
                                    / 's16c_me_ben2021.dta'), categories_only=True)['s16cq04']
    table = _food_table()
    served = {int(code): table.get(str(label).strip(), str(label).strip())
              for code, label in names.items()}
    codes = pd.to_numeric(codes, errors='coerce').astype('Int64')
    unknown = sorted(set(codes.dropna().astype(int)) - set(served))
    if unknown:
        raise ValueError(f'crop codes with no s16cq04 label: {unknown}')
    return codes.map(served).astype('string')


def _raw_crop_file(wave, name, crop):
    '''One crop file as recorded, with the served t, i and crop.'''
    from pathlib import Path

    from lsms_library.paths import countries_root
    path = str(Path(countries_root()) / 'Benin' / wave / 'Data' / name)
    src = tools.get_dataframe(path, convert_categoricals=True)
    codes = tools.get_dataframe(path, convert_categoricals=False)
    keep = codes[crop].notna().values
    src, codes = src[keep].copy(), codes[keep]
    src['t'] = wave
    src['i'] = household_ids(codes).astype('string').values
    src['crop'] = crop_labels(codes[crop]).values
    src['_crop_code'] = pd.to_numeric(codes[crop], errors='coerce').astype('Int64').values
    return src


def sale_records(wave):
    '''s16d, one row per (household, crop), as recorded.  The file repeats a crop's record
    once per harvest line (627 exact repeats, compared on the codes).'''
    from pathlib import Path

    from lsms_library.ehcvm import CODED_OPERAND, hh_crop_records
    from lsms_library.paths import countries_root
    path = str(Path(countries_root()) / 'Benin' / wave / 'Data' / 's16d_me_ben2021.dta')
    codes = tools.get_dataframe(path, convert_categoricals=False)
    labels = tools.get_dataframe(path, convert_categoricals=True)
    kept = hh_crop_records(codes).index
    out = labels.loc[kept].copy()
    out['s16dq01'] = codes.loc[kept, 's16dq01']
    out['t'] = wave
    out['i'] = household_ids(codes.loc[kept]).astype('string').values
    out['crop'] = crop_labels(codes.loc[kept, 's16dq01']).values
    out[CODED_OPERAND] = coded_operands(path).reindex(kept, fill_value=False).to_numpy(dtype=bool)
    return out


def coded_operands(path):
    '''True on an s16d record one of whose disposition quantities (<var>a) holds a
    missing-value code that the read decodes (Benin/_/missing_codes.yml: s16dq02a and
    s16dq05a = 9999).  Its (i, crop) gets no harvest-from-dispositions total
    (maintainer ruling 2026-12-21, GH #2161).  Judged on the stored values, so the
    served build and a native read (derivation_inputs) mark the same records.'''
    from lsms_library import missing_codes
    from lsms_library.ehcvm import DISPOSITIONS
    native = tools.get_dataframe(path, convert_categoricals=False, missing_codes=False)
    coded = pd.Series(False, index=native.index)
    where = missing_codes.locate(path)
    mask = missing_codes.decode(native, *where)[1] if where else None
    if mask is not None:
        operands = [f'{var}a' for var in DISPOSITIONS if f'{var}a' in mask.columns]
        if operands:
            coded = mask[operands].any(axis=1).reindex(native.index, fill_value=False)
    return coded


def unit_labels(series):
    '''Each unit label as the API serves it; NA stays NA.'''
    from lsms_library.ehcvm import served_unit_labels
    raw = series.astype('string').str.strip()
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('Benin', known)))
    return raw.map(served).astype('string')


def dispositions(records):
    '''s16d, one row per (i, crop), with its dispositions on the served unit labels.'''
    from lsms_library.ehcvm import CODED_OPERAND, DISPOSITIONS
    out = pd.DataFrame({'i': records['i'].values, 'crop': records['crop'].values})
    for var in DISPOSITIONS:
        out[f'{var}a'] = pd.to_numeric(records[f'{var}a'], errors='coerce').values
        out[f'{var}b'] = unit_labels(records[f'{var}b']).values
    if CODED_OPERAND in records.columns:
        out[CODED_OPERAND] = records[CODED_OPERAND].to_numpy(dtype=bool)
    return out


def crop_rows(path, extra=None):
    '''The served crop rows before kilograms, and the number of s16c lines behind them.

    s16c's harvest lines, each s16d sale on one row, and the harvest from the dispositions
    (the docstring of crop_production.py says why).  `path` is s16c's, and
    `extra(labels, codes)` returns further columns of its lines, read by label and by code.
    '''
    from lsms_library.ehcvm import (derive_hh_crop_harvest_total, derive_hh_crop_sale_attachment,
                                    is_crop_sale, stamp_harvest_to_date)
    labels = tools.get_dataframe(path, convert_categoricals=True)
    codes = tools.get_dataframe(path, convert_categoricals=False)
    keep = codes['s16cq04'].notna().values
    labels, codes = labels[keep], codes[keep]
    assert not codes[['s16cq02', 's16cq03']].isna().any(axis=None), 'a crop row with no plot'
    harvest = pd.DataFrame({
        'i': household_ids(codes).astype('string').values,
        'plot_id': plot_ids(codes, 's16cq02', 's16cq03').values,
        'crop': crop_labels(codes['s16cq04']).values,
        'u': unit_labels(labels['s16cq16b']).values,
        'Quantity': pd.to_numeric(codes['s16cq16a'], errors='coerce').values,
        'intercropped': labels['s16cq07'].astype('string').str.strip().map(
            {'Association de cultures': True, 'Pure': False}).astype('boolean').values,
        'finished': labels['s16cq11'].astype('string').values,
        **(extra(labels, codes) if extra else {}),
    })

    records = sale_records('2021-22')
    sold = records[is_crop_sale(records['s16dq05a'], records['s16dq06'])]
    sales = pd.DataFrame({
        'i': sold['i'].values,
        'crop': sold['crop'].values,
        'Quantity_sold': pd.to_numeric(sold['s16dq05a'], errors='coerce').values,
        'Unit_sold': unit_labels(sold['s16dq05b']).values,
        'Value_sold': pd.to_numeric(sold['s16dq06'], errors='coerce').values,
    })

    df = derive_hh_crop_sale_attachment(harvest, sales, KEY_HH_CROP_SALE)
    recorded = pd.to_numeric(df['Quantity'], errors='coerce').astype('float64').sum()
    df = stamp_harvest_to_date(df, KEY_HARVEST_TO_DATE)
    df = derive_hh_crop_harvest_total(df, dispositions(records), KEY_HARVEST_DISPOSITIONS)
    df = df.drop(columns='finished')

    # Conservation: every sale is on exactly one served row, unchanged, and no harvest moved.
    on_a_row = df[df['Quantity_sold'].notna() | df['Value_sold'].notna()]
    assert len(on_a_row) == len(sales), 'crop_production 2021-22: a sale moved or doubled'
    assert on_a_row['Value_sold'].sum() == sales['Value_sold'].sum()
    assert on_a_row['Quantity_sold'].sum() == sales['Quantity_sold'].sum()
    derived = df['Derivation'].astype('string').str.contains(
        'harvest-from-dispositions', regex=False).fillna(False)
    assert df.loc[~derived, 'Quantity'].sum() == recorded, (
        'crop_production 2021-22: a recorded harvest moved')
    return df, len(harvest)


def harvest_unit_rows(data):
    '''`crop_rows` with the answers GH #2767's rule reads, for `benin.inputs_*`;
    `data` is the wave's Data directory.'''
    from lsms_library.ehcvm import DISPOSITIONS
    of_line = ['s16cq02', 's16cq03', 's16cq04', 's16cq16a', 's16cq16b']
    of_crop = [f'{var}{part}' for var in DISPOSITIONS for part in 'ab'] + ['s16dq05c', 's16dq06']
    rows, _ = crop_rows(f'{data}/s16c_me_ben2021.dta',
                        lambda labels, codes: {name: labels[name].values for name in of_line})
    records = sale_records('2021-22')[['i', 'crop'] + of_crop]
    rows = rows.merge(records, on=['i', 'crop'], how='left', validate='many_to_one')
    return rows, of_line + of_crop


def inputs_hh_crop_sale(wave):
    '''Registry `inputs`: the s16d sale as recorded, with the field and parcel of the
    one s16c row it went on, one row per keyed served row, at (t, i, crop).'''
    from lsms_library.ehcvm import is_crop_sale
    harvest = _raw_crop_file(wave, 's16c_me_ben2021.dta', 's16cq04')
    sold = sale_records(wave)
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
    src = _raw_crop_file(wave, 's16c_me_ben2021.dta', 's16cq04')
    src = src[src['s16cq11'].astype('string').str.strip().eq('Non') & src['s16cq16a'].notna()]
    return src[['t', 'i', 'crop', 's16cq02', 's16cq03', 's16cq11', 's16cq12', 's16cq16a',
                's16cq16b']].set_index(['t', 'i', 'crop'])


def inputs_harvest_from_dispositions(wave):
    '''Registry `inputs`: the s16d answers behind the derived totals, at (t, i, crop), the
    four quantities and their units as recorded, one row per keyed served row.'''
    from lsms_library.ehcvm import DISPOSITIONS, harvest_totals
    harvest = _raw_crop_file(wave, 's16c_me_ben2021.dta', 's16cq04')
    records = sale_records(wave)
    lines = harvest.assign(Quantity=harvest['s16cq16a'], finished=harvest['s16cq11'])
    totals = harvest_totals(lines, dispositions(records))
    raw = [f'{var}{part}' for var in DISPOSITIONS for part in 'ab']
    out = records[records.set_index(['i', 'crop']).index.isin(totals.index)]
    return out[['t', 'i', 'crop', 's16dq01'] + raw].set_index(['t', 'i', 'crop'])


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
    not with it.  On the values the build reads, decoded: read natively, a 9999 would be
    a positive disposition, and a pair whose only one it was would count as refused.'''
    from pathlib import Path

    from lsms_library.ehcvm import CODED_OPERAND, DISPOSITIONS, harvest_totals
    from lsms_library.paths import countries_root
    data = Path(countries_root()) / 'Benin' / wave / 'Data'
    harvest = _decoded(_raw_crop_file(wave, 's16c_me_ben2021.dta', 's16cq04'),
                       str(data / 's16c_me_ben2021.dta'), ['s16cq16a'])
    records = _decoded(sale_records(wave), str(data / 's16d_me_ben2021.dta'),
                       [f'{var}a' for var in DISPOSITIONS])
    lines = harvest.assign(Quantity=pd.to_numeric(harvest['s16cq16a'], errors='coerce'),
                           finished=harvest['s16cq11'])
    flagged = dispositions(records)
    kept = harvest_totals(lines, flagged.drop(columns=CODED_OPERAND)).index
    return kept.difference(harvest_totals(lines, flagged).index)


def inputs_harvest_from_dispositions_refused(wave):
    '''Registry `inputs` of the deletion entry: the s16d records of the refused pairs as
    recorded (the decoded operand reads as its stored code), at (t, i, crop).  Empty when
    no pair is refused, as in 2021-22 (2 records with a decoded operand, 0 refused).'''
    from lsms_library.ehcvm import DISPOSITIONS
    refused = refused_harvest_pairs(wave)
    records = sale_records(wave)
    raw = [f'{var}{part}' for var in DISPOSITIONS for part in 'ab']
    out = records[records.set_index(['i', 'crop']).index.isin(refused)]
    return out[['t', 'i', 'crop', 's16dq01'] + raw].set_index(['t', 'i', 'crop'])


# GH #2211. File markers for data_info.yml and the shared EHCVM screen builder.
import lsms_library.ehcvm_participation as _participation  # noqa: E402
from lsms_library.ehcvm_participation import (  # noqa: E402, F401
    _fp_cover, _fp_crops, _fp_fishing,
)


def farm_participation(df):
    return _participation.from_yaml('Benin', '2021-22', df)
