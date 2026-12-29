# Formatting Functions for Mali 2021-22
from pathlib import Path as _Path
import pandas as pd
from lsms_library.local_tools import format_id
import numpy as np
import lsms_library.local_tools as tools
# GH #2212: the `consumption` hook (ehcvm_welfare, served long), here and not in
# the country module, so that only the waves wiring it fold it into their hashes.
from lsms_library.consumption import ehcvm_welfare as consumption  # noqa: F401

# Own config-tree binding, identical to the existing EACI wave override pattern.
# The namespace is kept (a dict, so not collected as a formatter) because the
# crop_disposition hook below binds the crop_production decoders from it too.
_MALI = tools.get_formatting_functions(
    _Path(__file__).resolve().parents[2] / '_' / 'mali.py',
    '_mali_ehcvm21_namespace')
_ehcvm21_i = _MALI['ehcvm21_i']

def i(value):
    '''2021-22 raw key: EHCVM21_; only approved panel maps return bare IDs.'''
    return _ehcvm21_i(value)

from lsms_library.ehcvm import (
    COPING_RANK_LABELS as _COPING_RANK_LABELS,
    COPING_UNRANKED_OPTION as _COPING_UNRANKED_OPTION,
    coping_autre_rank_key as _coping_autre_rank_key,
    derive_coping_autre_rank as _derive_coping_autre_rank,
    inputs_coping_autre_rank as _inputs_coping_autre_rank,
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
# and Mali/_/derivations.yml.
FOOD_ACQUIRED_DERIVATION = _derivation_key('Mali')

# GH #812.  `strata` is the documented stratum, region x milieu, as a label.  It
# is a construction, so `sample` carries its registry key: see
# lsms_library/ehcvm.py and Mali/_/derivations.yml.
from lsms_library.ehcvm import (  # noqa: E402
    sample_with_linked_proxy as _sample_with_linked_proxy,
    strata_label,
)


def sample(df):
    return _sample_with_linked_proxy(df, 'Mali')

# GH #1452: `Quantity_kg` from the survey's own unit-weight table, national median;
# which file and column, and why: lsms_library.ehcvm.NSU_TABLES.


def inputs_food_acquired(wave):
    """The registry `inputs` callable: raw section-7B answers at (t, i, j).

    A wave-level wrapper rather than a `functools.partial` in the country
    module, so that binding the country name does not put this code in
    Mali/_/mali.py -- which is in EVERY Mali table's cache
    fingerprint.
    """
    return _inputs_last_purchase('Mali', wave)


def inputs_food_acquired_unit_weight(wave):
    """The registry `inputs` callable of the unit-weight derivation (GH #1452)."""
    return _inputs_unit_weight('Mali', wave)


def food_acquired(df):
    return _food_acquired_with_unit_weights(
        df, FOOD_ACQUIRED_DERIVATION, wave='2021-22')

COPING_LABELS = {
    1: "Utilisation de son épargne",
    2: "Aide de parents ou d'amis",
    3: "Aide du gouvernement/l'Etat",
    4: "Aide d'organisations religieuses ou d'ONG",
    5: "Marier au moins une de ses filles",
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


def pid(value):
    '''
    Formatting person id from single membres__id column.
    Overrides the country-level pid() which expects 3 components.
    '''
    return tools.format_id(value)


def interview_date(value):
    '''
    Pass through interview_date as a scalar.
    Overrides the country-level interview_date(df) which expects a DataFrame.
    '''
    return value


def Sex(value):
    '''
    Formatting sex variable (numeric codes: 1=Masculin, 2=Féminin)
    '''
    if value == 1 or value == 'Masculin':
        return 'm'
    if value == 2 or value == 'Féminin':
        return 'f'


_MONTH_MAP = {
    'Janvier': 1, 'Février': 2, 'Mars': 3, 'Avril': 4, 'Mai': 5,
    'Juin': 6, 'Juillet': 7, 'Août': 8, 'Septembre': 9,
    'Octobre': 10, 'Novembre': 11, 'Décembre': 12,
}


def Age(value):
    '''
    Convert 4-element Age list [s01q04a, s01q03a, s01q03b, s01q03c].
    s01q03b is a French month string (or 'Ne sait pas'); convert to integer.
    Numeric sentinel masking (9999) and age_handler call happen in household_roster(df).

    The function name ``Age`` collides with the ``assets`` myvar
    ``Age: s12q07`` (item age in years), which the framework binds to
    this formatter by name (column_mapping in country.py).  That path
    passes a *scalar*, not the roster's DOB Series; pass scalars
    through unchanged so assets extraction does not crash on
    ``list(<float>)`` (closes #321).
    '''
    if not isinstance(value, pd.Series):
        return value
    result = list(value)
    m_raw = value.iloc[2]
    if pd.isna(m_raw):
        result[2] = None
    else:
        result[2] = _MONTH_MAP.get(str(m_raw))
    return result


def household_roster(df):
    '''
    Formatting dataframe to calculate ages.
    Sentinel 9999 masks missing day/year components before passing to age_handler.
    s01q03b was converted to int by Age(); 'Ne sait pas' becomes None via _MONTH_MAP miss.
    '''

    def _age_from_row(x):
        age_raw = x["Age"][0]
        # 9999 is the sentinel for unknown age; pass None so age_handler falls through to dob columns
        age_val = None if (pd.notna(age_raw) and float(age_raw) >= 9999) else age_raw
        d_raw = x["Age"][1]
        d_val = None if (pd.notna(d_raw) and float(d_raw) >= 9999) else d_raw
        m_val = x["Age"][2]  # already None if 'Ne sait pas' or missing
        y_raw = x["Age"][3]
        y_val = None if (pd.notna(y_raw) and float(y_raw) >= 9999) else y_raw
        result = tools.age_handler(age=age_val, d=d_val, m=m_val, y=y_val,
                                   interview_date=x["interview_date"], interview_year=2021)
        # A baby born in the year of the visit is 0 (ruling 31(a)).
        return tools.infant_age(result, y_val, x["interview_date"])

    df["Age"] = df.apply(_age_from_row, axis=1)
    df = df.drop('interview_date', axis='columns')

    return df


CODE25_RANK_DERIVATION = _coping_autre_rank_key('Mali')


def inputs_shocks_code25_rank(wave='2021-22'):
    """The native operands of the mixed code-25 answers occupying a served slot."""
    if wave != '2021-22':
        raise ValueError(f'Mali code-25 rank inputs are scoped to 2021-22, not {wave}')
    raw = _inputs_coping_autre_rank('Mali', wave)
    other = raw.drop(columns=f's14bq05__{_COPING_UNRANKED_OPTION}')
    # The shared reader returns all mixed answers. If all three ranks were
    # reported, no inferred position is served (or stamped) in Mali.
    full = np.logical_and.reduce([
        other.eq(label).any(axis=1).to_numpy(dtype=bool)
        for label in _COPING_RANK_LABELS
    ])
    return raw.iloc[~full]


from pathlib import Path as _ShockPath  # noqa: E402
# GH #1917: one row per experienced shock.  The occurrence rule is the
# country's (``../../_/mali_shocks.py``), which ``../../_/mapping.py``
# also binds as the hook of the waves that have none of their own.
import lsms_library._formatting_leaf as _formatting_leaf  # noqa: E402
_experienced_shocks = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'mali_shocks.py',
    'experienced_shocks')
# Marks a row whose coping grid was answered, before the grid becomes the coping
# set or positions (NA on a row that chose nothing): membership evidence only.
_mark_coping_grid = _formatting_leaf.load_callable(
    _ShockPath(__file__).absolute().parents[2] / '_' / 'mali_shocks.py',
    'mark_coping_grid')


def shocks(df):
    df = _mark_coping_grid(df)
    cope_cols = [c for c in df.columns if c.startswith('Cope')]

    how_coped = {0: [], 1: [], 2: []}
    inferred = []
    for _, row in df[cope_cols].iterrows():
        ranked = [np.nan, np.nan, np.nan]
        held = set()
        autre = None
        for c in cope_cols:
            num = int(c.replace('Cope', ''))
            val = row[c]
            rank = _COPING_RANK_LABELS.get(val)
            if rank is not None:
                ranked[rank - 1] = COPING_LABELS.get(num, f'Strategy {num}')
                held.add(rank)
            elif num == _COPING_UNRANKED_OPTION and str(val) == 'Oui':
                autre = COPING_LABELS[num]

        # GH #1731: keep the least free slot and register the inference only
        # beside a reported rank. Keep physical rank gaps and the three-slot
        # limit. Alone, the only answer is unambiguously first.
        stamped = False
        if autre is not None:
            slot = _derive_coping_autre_rank(held) - 1
            if slot < len(ranked):
                ranked[slot] = autre
                stamped = bool(held)
        inferred.append(stamped)
        for k in range(3):
            how_coped[k].append(ranked[k])

    df['HowCoped0'] = how_coped[0]
    df['HowCoped1'] = how_coped[1]
    df['HowCoped2'] = how_coped[2]
    if any(inferred):
        df['Derivation'] = pd.array(
            [CODE25_RANK_DERIVATION if stamp else pd.NA for stamp in inferred],
            dtype='string',
        )
    return _experienced_shocks(df.drop(columns=cope_cols))


def panel_ids(df):
    '''
    filter the dataframe to only include the second visit
    '''
    df = df[(df.index.get_level_values('visit') == '2') & (df['in_previous_wave'] == 1)]
    def previous_i(value):

        return (format_id(value.iloc[0]) or '') + '0' + (format_id(value.iloc[1], zeropadding=2) or '')
    df['previous_i'] = df[['previous_v', 'previous_hid']].apply(previous_i, axis=1)
    df = df.reset_index().loc[:, ['i', 'previous_i']].drop_duplicates().set_index('i')
    return df

_FIES_ITEMS = ['Worried', 'HealthyDiet', 'FewFoods', 'SkippedMeal',
               'AteLess', 'RanOut', 'Hungry', 'WholeDay']


def food_security(df):
    '''Compute FIES_score from the 8 FAO FIES experience items.

    The §8A YAML maps Oui and Non to booleans. The same binary responses
    used to count yes answers populate the nullable item columns. Other
    responses are missing, including any residual nonresponse labels.
    The score is missing only when there are no binary responses.
    '''
    items = df[_FIES_ITEMS].apply(lambda c: c.map({True: 1, False: 0}))
    score = items.sum(axis=1, skipna=True)
    all_na = items.isna().all(axis=1)
    score = score.where(~all_na, np.nan)
    df = df.copy()
    df[items.columns] = items.astype('boolean')
    df['FIES_score'] = score.astype('Int64')
    return df


class ClusterGpsError(Exception):
    """A Mali cluster coordinate is not a number (GH #2083).

    Subclasses ``Exception``, as ``IdWalkError``, Burkina's ``EmcSampleError``
    and Tanzania's ``SplitOffClusterError`` do.  ``Country._market_lookup``
    catches ``ValueError``, ``KeyError`` and ``FileNotFoundError`` and skips
    the wave with a warning, so the ``ValueError`` this used to be served a
    ``market=`` request every row of the wave with ``m`` NA (review of PR
    #2205, F6).  With parallel build workers a class in a by-path
    ``mapping.py`` does not pickle, so it reaches the parent as
    ``errors.WaveWorkerError``, also an ``Exception`` subclass.  The held
    files give it nothing to refuse.  The same class as in
    ``2018-19/_/mapping.py``: each wave's ``mapping.py`` is loaded by path,
    so each defines its own.
    """


def cluster_features(df):
    """Serve the cluster GPS as numbers at the Wave API too (GH #2083).

    The coordinates are read with their value labels, so after the GH #1983
    decode the column holds floats and NA in an ``object`` column, and
    ``to_parquet``'s object guard writes every value as text: the first
    ordinary read and every warm read returned strings, only
    ``LSMS_NO_CACHE`` floats.  Casting here, before the write, gives the same
    floats on all three reads.  A value that is not a number (an undecoded
    label) raises ``ClusterGpsError`` rather than becoming NA.
    """
    df = df.copy()
    for col in ('Latitude', 'Longitude'):
        if col in df.columns:
            try:
                df[col] = pd.to_numeric(df[col], errors='raise').astype('float64')
            except (ValueError, TypeError) as exc:
                raise ClusterGpsError(f'Mali cluster_features {col}: not a number ({exc})') from exc
    return df


# --- crop_disposition (GH #2015, rulings @ligon 2026-12-21) ------------------------
# s16d, one record per (household, crop) and no plot: what was consumed (s16dq02),
# given (s16dq03), sold (s16dq05, gated by s16dq04) and is in stock (s16dq13, gated by
# s16dq12), one row per record and per use, through lsms_library.crop_disposition.
# The household id, crop label, unit and state are crop_production's own decoders
# (mali.py, bound from _MALI above), so the two tables decode a record alike.  Read in
# the wave's _/ directory, as the crop_production script runs, because mali.py
# resolves its categorical tables relative to the working directory.
import contextlib as _contextlib  # noqa: E402

import lsms_library.crop_disposition as _crop_disposition  # noqa: E402

#: A sale's kilograms are crop_production's (ruling Q1, 2026-12-21): mali.py's
#: ``ehcvm_sold_kilograms``, a 0 beside a sale NA.  Each one served carries this key,
#: the sibling of ``Mali::crop_production::sold-kg-estimate`` (same function).
KEY_DISPOSITION_SOLD_KG = 'Mali::crop_disposition::sold-kg-estimate'


def crop_disposition(df):
    """Every use of every s16d record; *df* (the YAML read of the same file) is used
    only to check that the hook read the file the YAML declares, row for row."""
    from lsms_library.paths import countries_root
    path = countries_root() / 'Mali' / '2021-22' / 'Data' / 's16d_me_mli2021.dta'
    with _contextlib.chdir(_Path(__file__).resolve().parent):
        lab = tools.get_dataframe(str(path), convert_categoricals=True)
        num = tools.get_dataframe(str(path), convert_categoricals=False)
        if len(lab) != len(df) or len(num) != len(lab):
            raise _crop_disposition.CropDispositionError(
                f'Mali 2021-22 crop_disposition: s16d read {len(lab)} rows, YAML {len(df)}')
        keys = pd.DataFrame({
            't': '2021-22',
            'i': _MALI['ehcvm_household_ids'](lab, wave='2021-22').astype('string').to_numpy(),
            'crop': _MALI['ehcvm_crop_labels'](lab['s16dq01']).to_numpy(),
        })
        kg = _MALI['ehcvm_sold_kilograms'](num['s16dq05c'], num['s16dq05a'])
        answers = _crop_disposition.ehcvm2_answers(
            lab, num,
            quantity=lambda f: pd.to_numeric(num[f], errors='coerce').to_numpy(),
            units=lambda f: _MALI['ehcvm_unit_labels'](lab[f]).to_numpy(),
            conditions=lambda f: _MALI['ehcvm_crop_sold_conditions'](num[f]).to_numpy(),
            condition_labels=lambda f: _MALI['ehcvm_crop_condition_labels'](lab[f]).to_numpy(),
            sold_kg=kg.to_numpy(),
            sold_derivation=_crop_disposition.keyed(kg.notna(), KEY_DISPOSITION_SOLD_KG))
        out = _crop_disposition.assemble(keys, answers, ['t', 'i', 'crop', 'use'])
        lines = tools.get_dataframe(str(path.with_name('s16c_me_mli2021.dta')),
                                    convert_categoricals=True)
        lines_num = tools.get_dataframe(str(path.with_name('s16c_me_mli2021.dta')),
                                        convert_categoricals=False)
        flags = _harvest_flags(
            _MALI['ehcvm_household_ids'](lines, wave='2021-22').astype(str).to_numpy(),
            _MALI['ehcvm_crop_labels'](lines['s16cq04']).astype(str).to_numpy(),
            lines['s16cq11'].astype('string').str.strip().to_numpy(),
            (pd.to_numeric(lines_num['s16cq16a'], errors='coerce').notna()
             | pd.to_numeric(lines_num['s16cq16c'], errors='coerce').notna()).to_numpy())
        return _attach_harvest_flags(out, flags)


def _harvest_flags(i, crop, finished, recorded):
    """Each household-crop's s16c lines, read as #2015's filter reads them (ruling Q7
    (a), @ligon 2026-12-22): ``harvest_finished`` True where every line answers
    s16cq11 "Oui", False where any line answers otherwise, NA where some line is blank
    and none answers otherwise; ``harvest_recorded`` True where any line records
    s16cq16a ("Quantite deja recoltee") or s16cq16c (its kilograms), else False.
    Indexed (i, crop)."""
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


# GH #2211 stage 1, ruling Q10 (d) (2026-12-22): farm_participation on the
# YAML path.  data_info.yml stacks the cover (s00) and the s16a parcel roster;
# `_fp_file` says which file each row came from.  Imported as a module so no
# builder name becomes a formatting function of this wave.
import lsms_library.farm_participation as _fp  # noqa: E402

_FP_WAVE = '2021-22'
_FP_S16A = 's16a_me_mli2021'
_FP_FILES = {'cover': 's00q08', 'screen': 's16aq00'}


def _fp_cover_row(value):
    '''farm_participation: the row was read from the cover, s00.'''
    return 'cover'


def _fp_screen_row(value):
    '''farm_participation: the row was read from the s16a parcel roster.'''
    return 'screen'


def farm_participation(df):
    """One row per interviewed household and screen question (GH #2211).

    The cover's interviewed households (``s00q08`` 1 or 2, 'Rempli') are the
    spine; 16A.00 (``s16aq00``) answers crops / campaign / plot-roster for the
    households of s16a.  A row whose file cannot be placed, or whose own
    file's column is blank where the file always records it, is refused: under
    a file list a mis-named column arrives NaN rather than raising, so these
    checks stand in for the ``KeyError`` a single-file read would give.
    Same rows as the wave script withdrawn at b08d6f0ee (d77c649fb).
    """
    from lsms_library.paths import countries_root
    rows = df.reset_index()
    source = rows.pop('_fp_file')
    unplaced = ~source.isin(list(_FP_FILES))
    if unplaced.any():
        raise ValueError(f'Mali {_FP_WAVE} farm_participation: {int(unplaced.sum())} rows '
                         f'from no known file ({sorted(source[unplaced].astype(str).unique())})')
    if not rows['t'].eq(_FP_WAVE).all():
        raise ValueError(f'Mali {_FP_WAVE} farm_participation: a row of another wave')
    parts = {name: rows.loc[source.eq(name)] for name in _FP_FILES}
    for name, part in parts.items():
        if part.empty:
            raise ValueError(f'Mali {_FP_WAVE} farm_participation: no {name} rows')
        for other, var in _FP_FILES.items():
            if other != name and part[var].notna().any():
                raise ValueError(f'Mali {_FP_WAVE} farm_participation: {var} on a {name} row')
    cover, screen = parts['cover'], parts['screen']
    if cover['s00q08'].isna().any():
        raise ValueError(f'Mali {_FP_WAVE} farm_participation: s00q08 blank on '
                         f'{int(cover["s00q08"].isna().sum())} cover rows')
    if screen['s16aq00'].isna().all():
        raise ValueError(f'Mali {_FP_WAVE} farm_participation: s16aq00 blank on every s16a row')
    done = cover['s00q08'].isin({1, 2})
    country = countries_root() / 'Mali'
    screens = {_FP_S16A: _fp.read_screen(
        _FP_S16A, country / _FP_WAVE / 'Data' / f'{_FP_S16A}.dta',
        frame=screen, ids=screen['i'], columns=['s16aq00'])}
    questions = [_fp.Question('crops', 'campaign', 'plot-roster',
                              (_fp.Source(_FP_S16A, 's16aq00', season='2021/22'),))]
    out, counts = _fp.build(_FP_WAVE, cover.loc[done, 'i'], screens, questions)
    _fp.check_spine(_FP_WAVE, counts, int((~done).sum()), _fp.load_spine(country))
    return out


# --- planned_crop_sales (GH #2209) ----------------------------------------------------
# What the household expects to sell from its stock, and at what unit price
# (s16d, 16D.12 to 16D.18, by household and crop).  The rules are lsms_library.planned_crop_sales'; the
# decoders are crop_production's own (mali.py), so a crop, unit or state reads
# the same in both tables.  A forecast is never added to harvest, sales or stocks.
import lsms_library.planned_crop_sales as _planned_crop_sales  # noqa: E402


def planned_crop_sales(df):
    """One row per s16d record (no plot: ``Farm-level``); *df* (the YAML read of the same
    file) only checks that the hook read that file, row for row.  Seven records leave the
    yes/no blank and give a forecast; one leaves both blank beside a sale purpose."""
    from lsms_library.paths import countries_root
    path = str(countries_root() / 'Mali' / '2021-22' / 'Data' / 's16d_me_mli2021.dta')
    with _contextlib.chdir(_Path(__file__).resolve().parent):
        lab = tools.get_dataframe(path, convert_categoricals=True)
        num = tools.get_dataframe(path, convert_categoricals=False)
        if not len(lab) == len(num) == len(df):
            raise _planned_crop_sales.PlannedCropSalesError(
                f'Mali 2021-22: s16d read {len(lab)} rows, YAML {len(df)}')
        keys = pd.DataFrame({
            't': '2021-22',
            'i': _MALI['ehcvm_household_ids'](lab, wave='2021-22').to_numpy(),
            'plot_id': _planned_crop_sales.FARM_LEVEL,
            'crop': _MALI['ehcvm_crop_labels'](lab['s16dq01']).to_numpy(),
        })
        return _planned_crop_sales.planned_sales(
            keys, lab, num, _planned_crop_sales.EHCVM2,
            units=lambda f: _MALI['ehcvm_unit_labels'](lab[f]),
            conditions=lambda f: _MALI['ehcvm_crop_sold_conditions'](num[f]),
            condition_labels=lambda f: _MALI['ehcvm_crop_condition_labels'](lab[f]))


# --- market_prices (GH #2297) ------------------------------------------------------
# ehcvm_prix_mli2021: one row per price recorded at a sales point.  Every row is
# served as its own observation.

#: The file's columns, and the only ones served.  Another country's file of this name
#: carries an interviewer column, so the hook refuses a file with any other column; the
#: error counts such columns and does not name them.
PRIX_COLUMNS = ('region', 'milieu', 'annee', 'mois', 'semaine', 'produitID', 'variete',
                'releve', 'poids', 'unite', 'prix', 'typeprix')

#: Product codes 1-165 are section 7B's (s07bq01), but the two files' labels differ on
#: these.  Code -> the s07b spelling, which harmonize_food keys on.
PRIX_FOOD_SPELLINGS = {
    13: 'Semoule de mais',
    43: 'Machoiron',
    64: "Huile d'arachide raffinée",
    106: "Autres légumes en feuilles (Feuille d'oseille, feuille de manioc, "
         "feuille de citrouille (Djéboulou))",
    107: 'Autre légumes frais n.d.a',
    109: 'Petits pois',
    118: "Pâte d'arachide",
    136: 'Miel',
    139: 'Sel',
    148: 'Vinaigre de citron',
    151: 'Poivre',
    153: 'Noix de cola',
    154: 'Autres produits alimentaires (Gari, Tamarin)',
    155: 'Café en poudre',
    156: 'Café soluble',
    157: 'Thé',
}
#: Foods section 7B does not list.  They keep the price file's label.
PRIX_FOOD_UNMATCHED = {47, 48, 49, 143}
#: The last food code; every code from 201 is a non-food good, a service or a rent.
PRIX_LAST_FOOD = 165

#: Unit codes 100+ are s07bq03b's.  Code -> the s07b spelling, which the `u` table keys on
#: (it folds `Avec os au Kg` and `Sans os au Kg` to `Kg` on read, as for food_acquired;
#: SourceUnit keeps them apart).  Codes below 100 are the price file's own list.
PRIX_UNIT_SPELLINGS = {100: 'kg', 101: 'litre', 103: 'Avec os au Kg', 107: 'boite',
                       113: 'bouteille', 129: 'Paquet', 139: 'sachet industriel',
                       140: 'Sans os au Kg', 141: 'Sans os au tas', 147: 'unité'}
PRIX_SOURCES = {1: 'IHPC', 2: 'EHCVM'}


class MarketPriceError(Exception):
    """ehcvm_prix is not the file this wiring was written for (never a failed build)."""


def market_price_observations(lab, num, fingerprint, foods, t='2021-22'):
    """The price file, labelled (*lab*) and coded (*num*), as market_prices rows.

    *foods* maps a harmonize_food `Code` to its Preferred Label.  One row out per row in,
    in file order; `price_obs` is that order (zero-based) in the fingerprinted source."""
    for frame in (lab, num):
        if set(frame.columns) != set(PRIX_COLUMNS):
            raise MarketPriceError(
                f'Mali 2021-22 market_prices: expected {len(PRIX_COLUMNS)} columns, found '
                f'{len(frame.columns)}; missing {sorted(set(PRIX_COLUMNS) - set(frame.columns))}. '
                'Check what was added (a person\'s name is never served) before wiring it.')
    if len(lab) != len(num):
        raise MarketPriceError('Mali 2021-22 market_prices: labelled and coded reads differ in length')

    def code(column):
        out = pd.to_numeric(num[column], errors='coerce').astype('Int64').reset_index(drop=True)
        if out.isna().any() and column != 'typeprix':
            raise MarketPriceError(f'Mali 2021-22 market_prices: {column} is blank on '
                                   f'{int(out.isna().sum())} rows')
        return out

    def label(column):
        return lab[column].astype('string').str.strip().reset_index(drop=True)

    product, unit = code('produitID'), code('unite')
    native, native_unit = label('produitID'), label('unite')
    food = product <= PRIX_LAST_FOOD
    key = product.map(PRIX_FOOD_SPELLINGS).astype('string').fillna(native)
    j = key.map(foods).astype('string').where(food)
    lost = sorted(set(product[food & j.isna()]) - PRIX_FOOD_UNMATCHED)
    if lost:
        raise MarketPriceError(f'Mali 2021-22 market_prices: food product codes {lost} have no '
                               'harmonize_food label')
    milieu = label('milieu').map({'Urbain': 'Urban', 'Rural': 'Rural'})
    source = code('typeprix')
    if milieu.isna().any() or not set(source.dropna()) <= set(PRIX_SOURCES):
        raise MarketPriceError('Mali 2021-22 market_prices: unknown milieu or price source')
    out = pd.DataFrame({
        't': t,
        'Region': label('region'),
        'Rural': milieu.astype('string'),
        'j': j.fillna(native),
        'u': unit.map(PRIX_UNIT_SPELLINGS).astype('string').fillna(native_unit),
        'price_obs': [f'row:{fingerprint}:{n}' for n in range(len(num))],
        'Price': pd.to_numeric(num['prix'], errors='coerce').astype(float).to_numpy(),
        'Quantity': pd.to_numeric(num['poids'], errors='coerce').astype(float).to_numpy(),
        'Year': code('annee'), 'Month': code('mois'), 'Week': code('semaine'),
        'Reading': code('releve'),
        'Variety': code('variete').astype('string'),
        'PriceSource': source.map(PRIX_SOURCES).astype('string'),
        'Description': native,
        'SourceProductCode': product.astype('string'),
        'SourceUnit': native_unit,
        'SourceUnitCode': unit.astype('string'),
    })
    return out.set_index(['t', 'Region', 'Rural', 'j', 'u', 'price_obs'])


def market_prices(df):
    """Every row of ehcvm_prix; *df* (the YAML read) only checks that the hook read
    the file the YAML declares."""
    from lsms_library.paths import countries_root
    root = countries_root() / 'Mali'
    path = root / '2021-22' / 'Data' / 'ehcvm_prix_mli2021.dta'
    lab = tools.get_dataframe(str(path), convert_categoricals=True)
    num = tools.get_dataframe(str(path), convert_categoricals=False)
    if len(num) != len(df):
        raise MarketPriceError(f'Mali 2021-22 market_prices: read {len(num)} rows, YAML {len(df)}')
    foods = tools.df_from_orgfile(str(root / '_' / 'categorical_mapping.org'), name='harmonize_food')
    foods = foods.dropna(subset=['Code', 'Preferred Label']).set_index('Code')['Preferred Label']
    return market_price_observations(lab, num, tools.source_fingerprint(path), foods.to_dict())


# GH #2343 (ruling @ligon 2026-12-23): an organic-fertilizer total of 98 in a household
# whose own 16A.24 amounts include the code 98 is served unknown (the shared rule,
# lsms_library.ehcvm.derive_unknown_manure_total; Mali::plot_inputs::organic-total-98-unknown).
def inputs_unknown_manure_total(wave='2021-22'):
    '''Registry `inputs`: each organic total served unknown, as released, at (t, i, input).'''
    from lsms_library.ehcvm import unknown_manure_total_inputs
    from lsms_library.paths import countries_root
    here = _Path(countries_root()) / 'Mali'
    adapter = tools.get_formatting_functions(here / '_' / 's16b_header_adapter.py',
                                             's16b_header_adapter')
    country = tools.get_formatting_functions(here / '_' / 'mali.py', 'mali')
    data = here / wave / 'Data'
    raw = tools.get_dataframe(str(data / 's16b_me_mli2021.dta'), convert_categoricals=False)
    s16a = tools.get_dataframe(str(data / 's16a_me_mli2021.dta'), convert_categoricals=False)
    household = adapter['s16b_plot_inputs_for_wave'](raw, wave,
                                                     household_id=country['ehcvm21_i'])
    return unknown_manure_total_inputs(country['applied_s16b_lines'](raw, household), s16a,
                                       wave)


from lsms_library.ehcvm_transfers import private_transfers as _transfers  # noqa: E402


def private_transfers(df):
    """Join the household questions to the numbered cash receipts (#2276)."""
    return _transfers(df, 'Mali', '2021-22')


def plantings(frame):
    """Mali 2021-22 stand and crop observations (GH #2575)."""
    from lsms_library.ehcvm_plantings import ehcvm_from_yaml
    return ehcvm_from_yaml(frame, 'Mali', '2021-22')
