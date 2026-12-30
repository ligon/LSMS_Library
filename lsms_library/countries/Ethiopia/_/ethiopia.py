import numpy as np
import pandas as pd
from collections import defaultdict
from lsms_library._cfe import use_indices  # re-exported via formatting_functions
import warnings
import json
from lsms_library.labor_days import (WEEKS_TIMES_DAYS, WORKERS_TIMES_DAYS, line_keys,
                                     nobody_worked, union_line_keys)
from lsms_library.local_tools import get_dataframe, DVCFS, format_id, df_from_orgfile, age_in_months
import os

# Wave list used by harmonized_food_labels() and other helpers.
# NB: panel_ids no longer uses this dict -- see panel_ids.py for the
# bespoke chain that goes W3->W2->W1 via household_id2 identity mapping.
Waves = {'2011-12':(),
         '2013-14':('sect_cover_hh_w2.dta','household_id2','household_id'),
         '2015-16':('sect_cover_hh_w3.dta','household_id2','household_id'),
         '2018-19':(),  # Entirely new sample drawn
         '2021-22':(),
         }


def _read_food_label_table(fn):
    """Load the harmonized-food label table as a wide DataFrame.

    Unit #0 migration (2026-06-14): the canonical food-item label table now
    lives as ``#+name: harmonize_food`` inside ``categorical_mapping.org``
    (was the standalone ``food_items.org``).  Read it via the org-table
    reader.  A bare pipe-table file (e.g. the legacy ``nonfood_items.org``,
    which has no ``#+name`` header) still parses -- ``df_from_orgfile`` with
    ``name=None`` grabs the first table in the file.  Pass the
    ``categorical_mapping.org`` path to pick up ``harmonize_food`` explicitly.
    """
    import os
    base = os.path.basename(str(fn))
    if base == 'categorical_mapping.org':
        from lsms_library.local_tools import all_dfs_from_orgfile
        return all_dfs_from_orgfile(fn, encoding='utf-8')['harmonize_food']
    # Legacy / code-keyed tables (nonfood_items.org): bare pipe table.
    from lsms_library.local_tools import df_from_orgfile
    return df_from_orgfile(fn, name=None, to_numeric=False)


def harmonized_food_labels(fn='../../_/categorical_mapping.org',key=list(Waves.keys()),value='Preferred Label'):
    # Harmonized food labels.  Reads the canonical ``harmonize_food`` table
    # (Unit #0); ``df_from_orgfile`` already nulls '---' cells, so the
    # replace('---', ...) calls below are now defensive no-ops kept for the
    # rare legacy bare-pipe path.
    food_items = _read_food_label_table(fn)
    food_items.columns = [str(s).strip() for s in food_items.columns]
    food_items = food_items.astype(object).where(food_items.notna(), pd.NA)
    food_items = food_items.loc[:,food_items.count()>0]
    drop = [c for c in ['FTC Code', 'FDC ID'] if c in food_items.columns]
    if drop:
        food_items = food_items.drop(columns=drop)
    food_items = food_items.apply(lambda x: x.astype(object).map(
        lambda s: s.strip() if isinstance(s, str) else s))

    if type(key) == list :
        for k in key:
            if type(k) is not str:  # Assume a series of foods
                myfoods = set(k.values)
                for k in food_items.columns:
                    if len(myfoods.difference(set(food_items[k].values)))==0: # my foods all in key
                        break

        food_items = food_items[key + [value]].replace('---', pd.NA).dropna(how = 'all')
    else:
        food_items = food_items[[key] + [value]].replace('---', pd.NA).dropna(how = 'all')

    food_items = food_items.set_index(key)

    return food_items.squeeze().str.strip().to_dict()


def harmonize_food_union_map(fn='../../_/categorical_mapping.org', value='Preferred Label'):
    """Union of every per-wave column of ``harmonize_food`` -> Preferred Label.

    Mirrors Malawi's ``harmonize_food_labels`` cross-wave union (GH #216): a
    raw food string documented in *any* wave column resolves to its Preferred
    Label regardless of which wave is being processed.  Applied at the
    WAVE-script level (in :func:`food_acquired`) so the resolved ``j`` label
    persists into each wave parquet -- the country-API concat path
    (``load_from_waves``) then sees clean labels with no further rename.
    """
    food_items = _read_food_label_table(fn)
    food_items.columns = [str(s).strip() for s in food_items.columns]
    # Aggregate Label can repeat an earlier card answer, e.g. Meat (GH #2654).
    wave_cols = [c for c in food_items.columns
                 if c not in (value, 'Aggregate Label', 'FTC Code', 'FDC ID')]
    unify = {}
    for col in wave_cols:
        for _, row in food_items.iterrows():
            v = row.get(col)
            p = row.get(value)
            if pd.isna(v) or pd.isna(p):
                continue
            v_str = str(v).strip()
            p_str = str(p).strip()
            if v_str in ('', '---') or p_str in ('', '---'):
                continue
            unify.setdefault(v_str, p_str)
    return unify

def _sum_expenditures_from_file(fn, purchased, away, produced, given, itmcd, HHID,
                                 units=None, itemlabels=None, convert_categoricals=False):
    """Inline replacement for lsms.tools.get_food_expenditures (file-opening path)."""
    df = get_dataframe(fn, convert_categoricals=convert_categoricals)
    sources = {'purchased': purchased, 'away': away, 'produced': produced, 'given': given}
    varnames = {v: k for k, v in sources.items() if v is not None}
    varnames[HHID] = 'HHID'
    varnames[itmcd] = 'itmcd'
    if units is not None:
        varnames[units] = 'units'
    df = df.rename(columns=varnames)
    value_cols = [k for k, v in sources.items() if v is not None]
    for col in value_cols:
        df[col] = df[col].astype(np.float64)
    try:
        df['itmcd'] = df['itmcd'].astype(float)
        df = df.loc[~np.isnan(df['itmcd'])]
        df['itmcd'] = df['itmcd'].astype(int)
    except (ValueError, TypeError):
        pass
    if itemlabels is not None:
        df = df.replace({'itmcd': itemlabels})
    valvars = ['HHID', 'itmcd'] + value_cols
    if units is not None:
        df['units'] = df['units'].fillna(0).astype(int)
        g = df.loc[:, valvars + ['units']].groupby(['HHID', 'units', 'itmcd'])
        x = g.sum().sum(axis=1).unstack('itmcd')
    else:
        g = df.loc[:, valvars].groupby(['HHID', 'itmcd'])
        x = g.sum().sum(axis=1).unstack('itmcd')
    x = x.fillna(0)
    if itemlabels is not None:
        x = x.loc[:, x.columns.isin(itemlabels.values())]
    return x


def _household_identification_from_file(fn, HHID='HHID', urban='urban', region='region',
                                         urban_converter=None, region_converter=None,
                                         convert_categoricals=True, **kwargs):
    """Inline replacement for lsms.tools.get_household_identification_particulars."""
    df = get_dataframe(fn, convert_categoricals=convert_categoricals)
    df = df.rename(columns={HHID: 'HHID', urban: 'urban', region: 'region'})
    if kwargs:
        df = df.rename(columns={v: k for k, v in kwargs.items()})
    if urban_converter is not None:
        df['urban'] = df['urban'].apply(urban_converter)
    if region_converter is not None:
        df['region'] = df['region'].apply(region_converter)
    df['region'] = df['region'].apply(lambda s: str(s).lower())
    df['urban'] = df['urban'].apply(lambda x: x == 1)
    try:
        if df['HHID'].iloc[0].split('.')[-1] == '0':
            df['HHID'] = df['HHID'].apply(lambda x: '%d' % int(float(x)))
    except (ValueError, AttributeError):
        pass
    columns = ['urban', 'region'] + list(kwargs.keys())
    df = df.loc[:, ['HHID'] + columns]
    df = df.set_index('HHID')
    return df.loc[:, columns]


def _household_roster_from_file(fn, sex='sex', age='age', HHID='HHID',
                                  months_spent='months_spent', sex_converter=None,
                                  months_converter=None, Age_ints=None,
                                  convert_categoricals=True):
    """Inline replacement for lsms.tools.get_household_roster (file-opening path)."""
    df = get_dataframe(fn, convert_categoricals=convert_categoricals)
    cols = [c for c in [HHID, sex, age, months_spent] if c in df.columns]
    df = df.loc[:, cols].rename(columns={HHID: 'HHID', sex: 'sex', age: 'age',
                                          months_spent: 'months_spent'})
    if months_converter is not None:
        df['months_spent'] = df['months_spent'].apply(months_converter)
    if sex_converter is not None:
        df['sex'] = df['sex'].apply(sex_converter)
    df = df.dropna(how='any')
    df['sex'] = df['sex'].apply(lambda s: str(s[0]).lower())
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


def food_acquired(fn, myvars):
    """Reshape Ethiopia's food_acquired into the canonical (t, i, j, u, s) form.

    GH #874.  Every served quantity is a number the ESS actually asked for.

    ESS Household Questionnaire SECTION 5A / 6A (FOOD LAST 7 DAYS) asks, per
    (household, item):

      1. did you consume any [ITEM]?
      2. how much in TOTAL did your household consume?          (Q2 + unit)
      3. how much came from PURCHASES?                          (Q3 + unit)
      4. how much did you SPEND?                                (Q4, birr)
      5. how much came from OWN PRODUCTION?                     (Q5 + unit)
      6. how much came from GIFTS AND OTHER SOURCES?            (Q6 + unit)

    so the three acquisition sources are reported directly, each with its
    own unit code:

      * ``s='purchased'`` : Quantity = Q3, unit = Q3's unit, Expenditure = Q4
      * ``s='produced'``  : Quantity = Q5, unit = Q5's unit, Expenditure NaN
      * ``s='inkind'``    : Quantity = Q6, unit = Q6's unit, Expenditure NaN

    Q4 is the only monetary field in the module and it is attached to Q3, so
    produced and in-kind rows carry no Expenditure -- the survey never values
    them (``_/CONTENTS.org`` "The ESS asks NO value of own-consumption").
    Q2 is the sum of the three and is NOT served as a row; it is read only to
    screen self-contradictory Q5 answers (below).

    What this replaced (GH #874, 2026-09-12).  Until now the wave scripts read
    only Q2/Q3/Q4 and this function derived
    ``Produced = (Q2 - Q3).clip(lower=0)``, which
    ``build_transforms.food_acquired_to_canonical`` then inverted into
    ``purchased = Q2 - Produced = min(Q2, Q3)``.  So Ethiopia served a
    residual -- gifts, food aid and any Q2-vs-Q3 disagreement folded into
    "own production" -- had no ``s='inkind'`` row at all, and silently
    truncated a purchase that exceeded the week's consumption.  Q5 and Q6
    were never read.  This function therefore no longer calls
    ``food_acquired_to_canonical`` (whose contract IS the residual split);
    it builds the long form per source, like ``nigeria.food_acquired_for_wave``.

    Units.  Each source now keeps its OWN unit code.  The old single-``u``
    approximation (documented here as a ~0.3% accuracy loss) existed only to
    satisfy the canonical helper's one-row-one-unit contract and is gone with
    it.  A unit code is recorded in these files only where the corresponding
    quantity is > 0, so a row kept for its Expenditure alone (Q3 = 0 but
    Q4 > 0) can have no unit; those get the ``'Unknown'`` sentinel rather
    than a NaN index key, which the core grain collapse would DELETE
    (CLAUDE.md, "Grain Collapse" §3b; the landed Niger/Burkina #842 pattern).

    Screen (GH #874 decision 3).  ``Q5 > Q2`` -- more own production consumed
    than total consumption -- is self-contradictory, and only the direct
    question can be at fault (mostly decimal slips).  It is COUNTED and
    warned about, never clipped, dropped or NaN'd -- and so are the same
    contradiction on the other two sources (``Q3 > Q2``, ``Q6 > Q2``), which
    the old residual construction silently truncated away: same
    contract as ``transformations._screen_reported_factors`` and
    ``quantity_audit.check_quantities``.  The double-count class
    ``Q3 = Q5 = Q2 > 0`` (the same quantity entered as both purchased and
    own-produced) is counted alongside it.  Both counts are measured only on
    rows whose Q5 unit agrees with the Q2 unit (a zero Q5 is unit-vacuous).

    Parameters
    ----------
    fn : str
        Path to the wave's SECTION 5A / 6A file, read via ``get_dataframe``.
    myvars : dict
        Maps the canonical names ``item``, ``HHID``, ``quantity``/``units``
        (Q2), ``quantity_purchased``/``units_purchased``/``value_purchased``
        (Q3/Q4), ``quantity_produced``/``units_produced`` (Q5) and
        ``quantity_inkind``/``units_inkind`` (Q6) to this wave's source
        columns.

    Returns
    -------
    pd.DataFrame
        Indexed on ``(t, i, j, u, s)`` with columns ``Quantity``,
        ``Expenditure``.  ``v`` is intentionally absent -- joined from
        ``sample()`` at API time.
    """
    from lsms_library.transformations import _finalize_canonical_food_acquired

    df = get_dataframe(fn, convert_categoricals=True)

    df = df.loc[:, list(myvars.values())].rename(columns={v: k for k, v in myvars.items()})

    _UNIT_COLS = ('units', 'units_purchased', 'units_produced', 'units_inkind')

    # Correct unit labels (title-case + a few historical typos).  Preserved
    # from the legacy implementation -- keeps `u` values consistent with the
    # countries/Ethiopia/_/conversion_to_kgs.json keys that downstream code
    # still references for kg conversion.  Applied to ALL FOUR unit columns
    # now that each source carries its own (GH #874); it used to run on two.
    for _col in _UNIT_COLS:
        df[_col] = df[_col].astype(str).str.title()
    # Strip the survey's "NNN. " code prefix that ESS embeds in the unit
    # value labels (e.g. "1. Kilogram", "171. Sini Small") so `u` carries a
    # clean label, not a code-prefixed string (GH #223 Layer 2).  Applied
    # only to the unit columns -- item names / IDs may legitimately start
    # with a digit.  "1. Kilogram" -> "Kilogram" then resolves via KNOWN_METRIC
    # / the global u.org (-> "Kg"); container labels stay native.
    for _col in _UNIT_COLS:
        df[_col] = (df[_col].str.replace(r'^\s*\d+\.\s*', '', regex=True)
                            .str.strip()
                            .replace({'Nan': pd.NA, 'None': pd.NA, '': pd.NA,
                                      # 2011-12 ships a literal '0' as the
                                      # unit code on 3 rows (2 on Q2, 1 on
                                      # Q3, Wheat / 5,000).  The prefix strip
                                      # above needs a '.', so it survives as a
                                      # junk `u`.  It records no unit, so it
                                      # takes the same sentinel as the rest.
                                      '0': pd.NA}))
    rep = {r'\s+': ' ',
           'Meduim': 'Medium',
           'Kubaya ': 'Kubaya/Cup ',
           'Milliliter': 'Mili Liter'}
    df = df.replace(rep, regex=True)

    # Coerce HHID to canonical integer-string form when it lands as float
    # (some Ethiopia waves' household_id columns import as float64).
    if df['HHID'].dtype == float:
        df['HHID'] = df['HHID'].astype(str).str.split('.').str[0].replace('nan', pd.NA)

    Q2 = pd.to_numeric(df['quantity'], errors='coerce')
    Q3 = pd.to_numeric(df['quantity_purchased'], errors='coerce')
    Q5 = pd.to_numeric(df['quantity_produced'], errors='coerce')
    Q6 = pd.to_numeric(df['quantity_inkind'], errors='coerce')
    Q4 = pd.to_numeric(df['value_purchased'], errors='coerce')

    # Derive `t` from the wave folder name.  Wave scripts cd into
    # countries/Ethiopia/<wave>/_/ before importing this helper, so the
    # parent directory of cwd is the wave label.  Mirrors the established
    # script-path pattern in Tanzania / Malawi.
    import os
    wave = os.path.basename(os.path.dirname(os.getcwd()))
    df['t'] = wave

    # --- Screen: impossible DIRECT answers (GH #874).  Count, warn, serve. --
    # A zero Q5 is unit-vacuous (no unit is recorded on a zero quantity), so
    # the comparison is taken where Q5 = 0 or the Q5 unit equals the Q2 unit.
    def _comparable(q, unit_col):
        # A zero quantity is unit-vacuous (no unit is recorded on it), so it
        # is always comparable; otherwise the two labels must agree.  NA on
        # either side propagates through `==` as NA, which is neither True
        # nor False -- `fillna(False)` makes "we cannot tell" mean "not
        # counted", which is the conservative direction for a screen.
        return ((q.fillna(0) == 0) | (df[unit_col] == df['units'])).fillna(False)

    def _exceeds_total(q, unit_col):
        return (_comparable(q, unit_col) & Q2.notna() & q.notna() & (q > Q2))

    impossible = _exceeds_total(Q5, 'units_produced')
    n_exceeds = {'purchased': int(_exceeds_total(Q3, 'units_purchased').sum()),
                 'produced': int(impossible.sum()),
                 'inkind': int(_exceeds_total(Q6, 'units_inkind').sum())}
    double_count = (_comparable(Q5, 'units_produced')
                    & (Q2 > 0) & (Q3 == Q2) & (Q5 == Q2)).fillna(False)
    n_impossible, n_double = int(impossible.sum()), int(double_count.sum())
    # A unit code is recorded only on a positive quantity -- but not always.
    # Count the positive quantities that arrive with NO unit code: those are
    # served under the 'Unknown' sentinel below (never NaN, never dropped).
    n_nounit = {s: int(((q > 0) & u.isna()).sum())
                for s, (q, u) in {'purchased': (Q3, df['units_purchased']),
                                  'produced': (Q5, df['units_produced']),
                                  'inkind': (Q6, df['units_inkind'])}.items()}
    if n_impossible or n_double or any(n_nounit.values()):
        warnings.warn(
            f"Ethiopia {wave} food_acquired (GH #874): rows whose source "
            f"quantity EXCEEDS total consumption (Q2), by source: {n_exceeds}; "
            f"{n_double} rows report the same quantity as both purchased and "
            f"own-produced (Q3 = Q5 = Q2 > 0); positive quantities with no unit "
            f"code (served as u='Unknown'): {n_nounit}.  All served unchanged -- "
            f"the survey's answers are not clipped, dropped or NaN'd.",
            stacklevel=2)

    # Resolve raw food strings to canonical Preferred Labels at the WAVE
    # level (Unit #0 / Malawi pattern).  The raw `item` is the Stata value
    # label the categorical read surfaced -- per-wave name strings that vary
    # in casing, code prefixes ("101. Teff"), typos ("PuUrchased Injera")
    # and Stata truncation ("Greens (kale, cabbage, e").  The
    # harmonize_food union map (every per-wave column of categorical_mapping
    # .org's harmonize_food table -> Preferred Label) covers all of these,
    # so the resolved label persists into this wave's parquet and the
    # country-API concat path sees clean `j` labels.  Strings absent from
    # the map pass through unchanged.
    food_map = harmonize_food_union_map(fn='../../_/categorical_mapping.org')
    df['item'] = df['item'].astype(str).str.strip().replace(food_map)

    # --- One long-form row per reported source, each in its own unit. -------
    sources = {'purchased': (Q3, df['units_purchased'], Q4),
               'produced': (Q5, df['units_produced'], None),
               'inkind': (Q6, df['units_inkind'], None)}

    pieces = []
    for s, (qty, unit, expenditure) in sources.items():
        pieces.append(pd.DataFrame({
            't': df['t'].values,
            'i': df['HHID'].values,
            'j': df['item'].values,
            'u': unit.values,
            's': s,
            'Quantity': qty.values,
            'Expenditure': (expenditure.values if expenditure is not None
                            else np.full(len(df), np.nan)),
        }))

    out = pd.concat(pieces, ignore_index=True)
    # A unit is recorded only on a positive quantity, so an expenditure-only
    # purchased row has none.  Sentinel, not NaN: a NaN index key is DELETED
    # by the core grain collapse's groupby (CLAUDE.md "Grain Collapse" §3b).
    out['u'] = out['u'].fillna('Unknown')

    return _finalize_canonical_food_acquired(out)


def food_expenditures(fn='',purchased=None,away=None,produced=None,given=None,item='item',HHID='HHID'):
    food_items = harmonized_food_labels(fn='../../_/categorical_mapping.org')

    expenditures = _sum_expenditures_from_file(fn, purchased, away, produced, given,
                                                itmcd=item, HHID=HHID, itemlabels=food_items)

    expenditures.index.name = 'j'
    expenditures.columns.name = 'i'

    expenditures = expenditures[expenditures.columns.intersection(food_items.values())]

    return expenditures


def food_quantities(fn='',item='item',HHID='HHID',
                    purchased=None,away=None,produced=None,given=None,units=None):
    food_items = harmonized_food_labels(fn='../../_/categorical_mapping.org')

    quantities = _sum_expenditures_from_file(fn, purchased, away, produced, given,
                                              itmcd=item, HHID=HHID, units=units,
                                              itemlabels=food_items)

    quantities.index.names = ['j','u']
    quantities.columns.name = 'i'

    return quantities

def age_sex_composition(fn,sex='sex',sex_converter=None,age='age',months_spent='months_spent',HHID='HHID',months_converter=None, convert_categoricals=True,Age_ints=None,fn_type='stata'):

    if Age_ints is None:
        # Match Uganda FCT categories
        Age_ints = ((0,4),(4,9),(9,14),(14,19),(19,31),(31,51),(51,100))

    df = _household_roster_from_file(fn, sex=sex, age=age, HHID=HHID,
                                      months_spent=months_spent,
                                      sex_converter=sex_converter,
                                      months_converter=months_converter,
                                      Age_ints=Age_ints,
                                      convert_categoricals=convert_categoricals)
    df.index.name = 'j'
    df.columns.name = 'k'

    return df


def other_features(fn,urban=None,region=None,HHID='HHID',urban_converter=None):

    df = _household_identification_from_file(fn, HHID=HHID, urban=urban, region=region,
                                              urban_converter=urban_converter)
    df.index.name = 'j'
    df.columns.name = 'k'

    return df

def change_id(x,fn=None,id0=None,id1=None,transform_id1=None):
    """Replace instances of id0 with id1.

    The identifier id0 is assumed to be unique.

    If mapping id0->id1 is not one-to-one, then id1 modified with
    suffixes of the form _%d, with %d replaced by a sequence of
    integers.
    """
    idx = x.index.names

    if fn is None:
        x = x.reset_index()
        if x['j'].dtype==float:
            x['j'] = x['j'].astype(str).apply(lambda s: s.split('.')[0]).replace('nan',pd.NA)
        elif x['j'].dtype==int:
            x['j'] = x['j'].astype(str)
        elif x['j'].dtype==str:
            x['j'] = x['j'].replace('',pd.NA)

        x = x.set_index(idx)

        return x

    id = get_dataframe(fn)

    id = id[[id0,id1]]

    for column in id:
        if id[column].dtype==float:
            id[column] = id[column].astype(str).apply(lambda s: s.split('.')[0]).replace('nan',pd.NA)
        elif id[column].dtype==int:
            id[column] = id[column].astype(str).replace('nan',pd.NA)
        elif id[column].dtype==object:
            id[column] = id[column].replace('nan',pd.NA)
            id[column] = id[column].replace('',pd.NA)

    ids = dict(id[[id0,id1]].values.tolist())

    if transform_id1 is not None:
        ids = {k:transform_id1(v) for k,v in ids.items()}

    d = defaultdict(list)

    for k,v in ids.items():
        d[v] += [k]

    d.pop(np.nan, None)  # Get rid of nan key, if any
    d.pop(pd.NA, None)

    updated_id = {}
    for k,v in d.items():
        if len(v)==1: updated_id[v[0]] = k
        else:
            for it,v_element in enumerate(v):
                updated_id[v_element] = '%s_%d' % (k,it)

    x = x.reset_index()
    x['j'] = x['j'].map(updated_id).fillna(x['j'])
    x = x.set_index(idx)

    assert x.index.is_unique, "Non-unique index."

    return x

def panel_attrition(df,return_ids=False,waves=None):
    """
    Produce an upper-triangular) matrix showing the number of households (j) that
    transition between rounds (t) of df.
    """
    idxs = df.reset_index().groupby('t')['j'].apply(list).to_dict()

    if waves is None:
        waves = list(Waves.keys())

    foo = pd.DataFrame(index=waves,columns=waves)
    IDs = {}
    for m,s in enumerate(waves):
        for t in waves[m:]:
            IDs[(s,t)] = set(idxs[s]).intersection(idxs[t])
            foo.loc[s,t] = len(IDs[(s,t)])

    if return_ids:
        return foo,IDs
    else:
        return foo


# ---------------------------------------------------------------------
# plot_features (GH #167) — ESS post-planting parcel/field join
# ---------------------------------------------------------------------
#
# ESS records farm land at two granularities in the post-planting (pp)
# round:
#   - sect2_pp  : one row per PARCEL (holder_id, household_id, parcel_id)
#                 with the lasting parcel attributes Tenure / SoilType.
#   - sect3_pp  : one row per FIELD  (holder_id, household_id, parcel_id,
#                 field_id) with field-level Area / Irrigated.
# plot_features emits ONE ROW PER FIELD, broadcasting the parcel-level
# attributes onto each of the parcel's fields via a LEFT JOIN on the
# composite key (holder_id, household_id, parcel_id).
#
# CRITICAL: the join key MUST include holder_id.  A single household can
# host several "holders" (decision-makers) who each number their parcels
# from 1; joining on (household_id, parcel_id) alone collides those and
# inflates the result by +265..+1567 rows/wave.  Verified empirically:
# with holder_id in the key the merged row count equals the sect3 row
# count exactly in every wave (0 inflation).
#
# plot_id = format_id(holder_id)_format_id(parcel_id)_format_id(field_id)
# — globally unique within (t, i).
#
# GPS: the public ESS GPS coordinates are 100% redacted to the literal
# string "**CONFIDENTIAL**" in every wave, so Latitude / Longitude are
# DEFERRED (not emitted).  The GPS-*measured field area* (sq metres) is
# NOT redacted and is the primary Area source.
#
# Area: GPS sq-metres / 10000 -> hectares where present (AreaUnit =
# 'hectares').  Where only a farmer estimate in a non-metric local unit
# (Timad/Kert/Boy/...) exists, we cannot convert (local-unit->ha factors
# are not in the repo), so Area = NaN and AreaUnit = the native unit name.

PLOT_AREA_UNIT_HA = 'hectares'


def _eth_orgfile_path():
    """Resolve Ethiopia/_/categorical_mapping.org from any wave-script CWD."""
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, 'categorical_mapping.org'),
        os.path.abspath(os.path.join('..', '..', '_', 'categorical_mapping.org')),
        'categorical_mapping.org',
    ]
    return next((c for c in candidates if os.path.exists(c)), candidates[0])


def _harmonize_wave_keyed(name):
    """Load a (Wave, Code) -> Preferred Label dict from categorical_mapping.org."""
    df = df_from_orgfile(_eth_orgfile_path(), name=name,
                         set_columns=True, to_numeric=True)
    out = {}
    for _, row in df.iterrows():
        wv = str(row['Wave']).strip()
        c = row['Code']
        try:
            c = int(c)
        except (TypeError, ValueError):
            pass
        lab = row.get('Preferred Label')
        if pd.isna(lab):
            continue
        out[(wv, c)] = str(lab).strip()
    return out


def _harmonize_code_label(name):
    """Load a Code -> Preferred Label dict (not wave-keyed)."""
    df = df_from_orgfile(_eth_orgfile_path(), name=name,
                         set_columns=True, to_numeric=True)
    out = {}
    for _, row in df.iterrows():
        c = row['Code']
        try:
            c = int(c)
        except (TypeError, ValueError):
            pass
        lab = row.get('Preferred Label')
        if pd.isna(lab):
            continue
        out[c] = str(lab).strip()
    return out


def _map_int_codes(series, code_map):
    """Map a numeric (raw Stata code) Series through ``code_map``.

    Returns a 'string' Series with pd.NA where the code is absent."""
    if series is None:
        return None
    out = pd.to_numeric(series, errors='coerce').astype('Int64').map(code_map)
    return out.astype('string').where(out.notna(), pd.NA)


def _yesno_bool_col(df, col, yes, no):
    """Recode a reported numeric Yes/No code column to nullable boolean.

    ``yes`` / ``no`` are the integer codes for True / False in this wave's
    questionnaire (they flip between waves for some ESS items).  Codes that
    are neither (incl. NaN / "don't know") stay ``pd.NA``.  Returns an
    all-NA ``boolean`` Series indexed like ``df`` when ``col`` is absent.

    Unlike the broader ``_yesno_bool`` (which collapses unrecognized codes to
    False), this preserves ``pd.NA`` for unanswered rows -- so the plot
    attribute distinguishes "reported No" from "not asked".  The
    ``.fillna(False)`` on each condition is what keeps a <NA> code from being
    masked to True/False (``Series.mask`` treats a <NA> condition as masking).
    """
    if not col or col not in df.columns:
        return pd.Series(pd.NA, index=df.index, dtype='boolean')
    code = pd.to_numeric(df[col], errors='coerce').astype('Int64')
    out = pd.Series(pd.NA, index=df.index, dtype='boolean')
    out = out.mask((code == yes).fillna(False), True)
    out = out.mask((code == no).fillna(False), False)
    return out


# ---------------------------------------------------------------------------
# WB-shipped local AREA-unit conversion (GH #853)
# ---------------------------------------------------------------------------

#: The WB local-area-unit conversion file, shipped in four of five wave
#: directories under this one name.  **2021-22 has no sidecar because the
#: World Bank shipped no such file for ESPS-5** -- EPAR's do-file says so
#: outright (`EPAR_UW_Ethiopia_ESS_W5.do:324`: "this file does not exist in
#: the WB W5 download.  EPAR borrowed the land unit conversion factor file
#: from previous ESS waves").  **We do NOT borrow.**  Borrowing would mint a
#: 2021-22 `Area` out of a 2018-19 woreda table with nothing in the returned
#: data saying so; GH #853 "What it must NOT do" forbids exactly that.  W5's
#: local-unit plots keep `Area` NaN and `AreaUnit` = the native unit name.
#:
#: The four sidecars carry three distinct md5s but the SAME 259 rows: the
#: differences are Stata storage types (`local_unit`/`conversion` int8+float64
#: in W1/W2, float32 in W3/W4), not content.  Measured 2026-09-09.
LOCAL_AREA_UNIT_FILE = 'ET_local_area_unit_conversion.dta'
LOCAL_AREA_UNIT_WAVES = ('2011-12', '2013-14', '2015-16', '2018-19')


def local_area_unit_factors(waves=None):
    """Square metres per LOCAL AREA UNIT, by woreda (WB shipped table).

    ANALYST-CALLABLE, and also the table
    :func:`plot_features_for_wave` consumes to fill ``Area`` for a field
    reported only as a farmer estimate in a local unit.

    Parameters
    ----------
    waves : str or iterable of str, optional
        Default: every wave that SHIPS the file
        (:data:`LOCAL_AREA_UNIT_WAVES`).  Naming 2021-22 raises -- see
        :data:`LOCAL_AREA_UNIT_FILE` for why we do not borrow.

    Returns
    -------
    pd.DataFrame
        Indexed by ``(t, region, zone, woreda, AreaUnit)`` -- the first three
        being the survey's own numeric ``saq01`` / ``saq02`` / ``saq03``
        codes -- with columns ``SqmPerUnit`` (float) and ``Source``.

    Notes
    -----
    **Join on the raw integer hierarchy, not on EPAR's string keys.**  EPAR
    pads and concatenates ``region``/``zone``/``woreda`` into hierarchical
    strings on both sides (`W5.do:325-341` for the conversion file, `:195-225`
    for everything else) -- and the two paddings DISAGREE: the general helper
    pads the REGION only (`W5.do:198`) and leaves ``saq02``/``saq03``
    unpadded, so zone 1 in region 1 becomes ``"011"``; the conversion-file
    block pads all three (`:330` for zone, `:336` for woreda), giving
    ``"0101"``.  Both sides are strings, so Stata raises nothing.  Their merge
    reports ``13,312 not matched`` and ``1,566 matched`` (`:695-696`) and
    ``// 19 changes`` (`:703`) -- EPAR's verbatim inline counts; the
    denominator 14,878 is DERIVED (13,312 + 1,566) and happens to equal the
    row count of ``sect3_pp_w5.dta``, but EPAR never writes it.  The
    raw ``(region, zone, woreda)`` integer triple is the same hierarchy
    without the collision risk, and is what this loader and
    :func:`plot_features_for_wave` use.

    **Coverage is intrinsically partial.**  The table has 259 rows covering
    206 woredas x 4 local units (Timad 198, Boy 33, Senga 18, Kert 10) in 9
    regions.  It says nothing about Tilm, Medeb, Rope, Ermija or "Other", and
    nothing about the woredas it omits.  A field in an uncovered
    (woreda, unit) cell keeps ``Area`` NaN -- that is the correct answer, not
    a gap to be filled by a median.  EPAR fills those holes from its own
    weighted zone / region / national medians of ``GPS area / reported
    area`` (`W5.do:657-711`); that is imputation from the survey's own data,
    a different and later layer, and it is deliberately NOT done here.
    """
    if waves is None:
        waves = list(LOCAL_AREA_UNIT_WAVES)
    elif isinstance(waves, str):
        waves = [waves]
    else:
        waves = list(waves)
    missing = [w for w in waves if w not in LOCAL_AREA_UNIT_WAVES]
    if missing:
        raise ValueError(
            f"Ethiopia ships no {LOCAL_AREA_UNIT_FILE} for wave(s) {missing}; "
            f"the file exists only for {list(LOCAL_AREA_UNIT_WAVES)}.  The "
            "World Bank shipped none for 2021-22 (ESPS-5).  Borrowing an "
            "earlier wave's woreda table into that wave is a documented "
            "decision, not a default -- GH #853.")

    unit_map = _harmonize_wave_keyed('harmonize_area_unit')
    pieces = []
    for t in waves:
        raw = get_dataframe(f'Ethiopia/{t}/Data/{LOCAL_AREA_UNIT_FILE}',
                            convert_categoricals=False)
        df = pd.DataFrame({
            't': t,
            'region': pd.to_numeric(raw['region'], errors='coerce').astype('Int64'),
            'zone': pd.to_numeric(raw['zone'], errors='coerce').astype('Int64'),
            'woreda': pd.to_numeric(raw['woreda'], errors='coerce').astype('Int64'),
            'SqmPerUnit': pd.to_numeric(raw['conversion'], errors='coerce'),
        })
        # Decode the local-unit code through the SAME wave-keyed table
        # plot_features uses for AreaUnit, so the two sides speak one
        # vocabulary by construction rather than by coincidence.  (The
        # file's own Stata value labels agree -- Timad / Boy / Senga / Kert
        # -- but agreeing is not the same as being the same table.)
        code = pd.to_numeric(raw['local_unit'], errors='coerce').astype('Int64')
        df['AreaUnit'] = code.map(
            lambda x: unit_map.get((t, int(x))) if pd.notna(x) else pd.NA
        ).astype('string').values
        df['Source'] = f'WB ET_local_area_unit_conversion ({t})'
        pieces.append(df)

    out = pd.concat(pieces, ignore_index=True)
    out = out[np.isfinite(out['SqmPerUnit']) & (out['SqmPerUnit'] > 0)]
    idx = ['t', 'region', 'zone', 'woreda', 'AreaUnit']
    out = out.dropna(subset=idx)
    dup = out.duplicated(subset=idx, keep=False)
    if dup.any():
        raise ValueError(
            f"Ethiopia local_area_unit_factors: {int(dup.sum())} row(s) are "
            f"duplicated on {idx}: e.g. "
            f"{out[dup].head().to_dict('records')}.  A woreda cannot have two "
            "sizes for one local unit; resolve it here with a stated rule "
            "rather than letting a merge fan the plot rows out.")
    return out.set_index(idx)[['SqmPerUnit', 'Source']].sort_index()


#: Implausibility reference for a CONVERTED plot area, and the multiple of it
#: above which the row is COUNTED (never refused, never clipped).
#:
#: The reference is the 99th percentile of GPS-MEASURED field area **within
#: the row's own region and wave**.  That number is stable across the corpus
#: -- 0.60 to 3.07 ha over all four convertible waves x nine regions -- so
#: "flagged" means the same thing in 2011-12 as in 2015-16.
#:
#: It replaces an earlier per-wave *maximum* GPS area, which was a screen that
#: REFUSED (left `Area` NaN).  Two things were wrong with that, and the second
#: is the house rule.  (a) The max is set by a single GPS outlier and ran
#: 4.93 / 9.91 / 19.81 / 126.41 / 425.71 ha by wave against a p99 of ~1 ha in
#: every wave, so the same converted 18 ha field was refused in 2011-12 and
#: served in 2013-14 -- a 43x swing in what the word meant.  (b) **A refusal
#: is a clip by another name**: NaN-ing a row on the strength of a screen
#: deletes the survey's own answer.  `transformations._screen_reported_factors`
#: counts and serves; so does the `QuantityImplausibleWarning` path
#: ("NOTHING HAS BEEN CHANGED"); so does this.
#:
#: K = 5 measured 2026-09-10: it flags 26 / 3 / 2 / 2 = 33 of 2,273 converted
#: rows (1.5%), a work queue.  K = 10 flags 3 and says nothing; K = 2 would
#: flag the ordinary right tail (the converted p90 is ~1.2x the reference).
PLOT_AREA_IMPLAUSIBLE_MULTIPLE = 5.0


def _convert_local_area_units(t, field, colmap, area_ha, native_unit):
    """Fill ``Area`` from the WB woreda table where no GPS area exists.

    Returns ``(area_ha, n_converted, n_implausible)``.  GPS stays preferred: a
    row that already carries a GPS-measured area is never touched, per GH
    #853 ("Never override a GPS-measured Area with a local-unit
    conversion").

    EVERY row the table can convert IS CONVERTED AND SERVED.  Implausibility
    is **counted and reported, never acted on** -- no row is refused, no
    value is clipped -- against
    :data:`PLOT_AREA_IMPLAUSIBLE_MULTIPLE` x the 99th percentile of
    GPS-measured field area in the row's own region and wave.  The count goes
    to the build log; the rows stay in the data, exactly as the survey
    reported them times the factor the World Bank published.

    CAVEAT ON THE FACTORS THEMSELVES, measured 2026-09-10 and not adjudicated
    here: converted areas sit systematically ABOVE the GPS distribution even
    after conditioning on region -- the ratio of the converted median to the
    GPS median runs 2.4x to 17.6x in every large (wave, region) cell, never
    below 2.4x.  A selection story is available (a field the enumerator could
    not walk is a field that is large or remote) and so is a factor-inflation
    story, and nothing in this repo separates them.  Treat a converted `Area`
    as a coarser measurement than a GPS one, not as its equal.
    """
    c = colmap
    est_col = c.get('area_est')
    if not est_col or est_col not in field.columns:
        return area_ha, 0, 0
    if t not in LOCAL_AREA_UNIT_WAVES:
        # 2021-22: the WB shipped no table and we do not borrow one.
        return area_ha, 0, 0

    geo = {k: c.get(k, d) for k, d in
           (('region', 'saq01'), ('zone', 'saq02'), ('woreda', 'saq03'))}
    if any(v not in field.columns for v in geo.values()):
        return area_ha, 0, 0

    est = pd.to_numeric(field[est_col], errors='coerce')
    target = area_ha.isna().to_numpy() & (est > 0).fillna(False).to_numpy() \
        & native_unit.notna().to_numpy()
    if not target.any():
        return area_ha, 0, 0

    region = pd.to_numeric(field[geo['region']], errors='coerce').astype('Int64')
    factors = local_area_unit_factors([t]).reset_index()
    probe = pd.DataFrame({
        'region': region,
        'zone': pd.to_numeric(field[geo['zone']], errors='coerce').astype('Int64'),
        'woreda': pd.to_numeric(field[geo['woreda']], errors='coerce').astype('Int64'),
        'AreaUnit': native_unit.astype('string').values,
        '_est': est.values,
        '_pos': np.arange(len(field)),
    })[target]
    merged = probe.merge(factors[['region', 'zone', 'woreda', 'AreaUnit',
                                  'SqmPerUnit']],
                         on=['region', 'zone', 'woreda', 'AreaUnit'],
                         how='left')
    assert len(merged) == len(probe), (
        'local area-unit merge fanned rows out -- the factor table is not '
        'unique on (region, zone, woreda, AreaUnit)')
    converted = merged['_est'] * merged['SqmPerUnit'] / 10000.0
    served = converted.notna()

    out = area_ha.copy()
    pos = merged.loc[served, '_pos'].to_numpy()
    out.iloc[pos] = converted[served].to_numpy()
    n_converted = int(served.sum())

    # The count, taken AFTER serving.  Nothing below changes `out`.
    gps_ha = pd.to_numeric(field[c['area_gps']], errors='coerce') / 10000.0
    gps_ha = gps_ha.where(gps_ha > 0)
    ref = merged['region'].map(gps_ha.groupby(region).quantile(0.99))
    flagged = (converted > PLOT_AREA_IMPLAUSIBLE_MULTIPLE * ref).fillna(False)
    n_implausible = int((flagged & served).sum())

    if n_implausible:
        worst = (converted[flagged & served] / ref[flagged & served]).max()
        warnings.warn(
            f"Ethiopia {t} plot_features: {n_implausible} of {n_converted} "
            "local-unit area conversion(s) exceed "
            f"{PLOT_AREA_IMPLAUSIBLE_MULTIPLE:g}x the 99th percentile of "
            "GPS-measured field area in their own region (worst "
            f"{worst:.1f}x).  NOTHING HAS BEEN CHANGED -- every one of them is "
            "SERVED exactly as the survey's estimate times the World Bank's "
            "factor, because refusing a row on the strength of a screen "
            "deletes the survey's own answer.  Read this as a work queue on "
            "the farmer-estimate column and the woreda factor (GH #853), and "
            "note that converted areas run 2.4x-17.6x above the within-region "
            "GPS median generally -- these are the tail of that, not a "
            "separate defect.",
            UserWarning, stacklevel=3)
    return out, n_converted, n_implausible


PLOT_GEOVARIABLE_COLUMNS = ['plot_twi', 'plot_srtm', 'plot_srtmslp',
                           'dist_household']


def _plot_geovariables_for_fields(field, geovar, colmap):
    """Align WB values to existing fields without merging their payload.

    Reuses native holder-aware identity (ledger #1150 §§2–4). W2/W3's
    output household_id2 is deliberately NOT the source join household_id.
    Duplicate keys, including collisions after format_id, are errors.
    """
    c = colmap
    keys = [c['holder_id'], c['join_hhid'], c['parcel_id'], c['field_id']]
    geo = geovar.rename(columns={'parcelroster_id': c['parcel_id'],
                                 'fieldroster_id': c['field_id']})
    def key_index(frame):
        return pd.MultiIndex.from_arrays(
            [frame[k].map(format_id) for k in keys], names=keys)
    source_index = key_index(geo)
    if geo[keys].isna().any(axis=None):
        raise ValueError('plot geovariables have missing native keys')
    if not source_index.is_unique:
        raise ValueError('plot geovariables have duplicate/conflicting native keys')
    values = geo[PLOT_GEOVARIABLE_COLUMNS].copy()
    values.index = source_index
    aligned = values.reindex(key_index(field))
    aligned.index = field.index
    return aligned


def _attach_plot_geovariables(out, field, geovar, colmap):
    """Attach WB native values to assembled fields; preserve payload and attrs.

    PlotSlope is percent in all five sources, as in Nigeria's source
    dictionaries (GH #1150). This is passthrough, not a library derivation.
    """
    raw = _plot_geovariables_for_fields(field, geovar, colmap)
    for source, target in [('plot_twi', 'PlotWetnessIndex'),
                           ('plot_srtm', 'PlotElevation'),
                           ('plot_srtmslp', 'PlotSlope')]:
        out[target] = pd.to_numeric(raw[source], errors='raise').array
    # WB text "NA" and empty/whitespace strings are missing, not zero.
    # Numeric W1-W3 distances never round-trip through text.
    distance = raw['dist_household']
    if not pd.api.types.is_numeric_dtype(distance):
        distance = distance.astype('string').str.strip()
        distance = distance.replace({'': pd.NA, 'NA': pd.NA})
    out['PlotDistanceToHousehold'] = pd.to_numeric(distance, errors='raise').array
    return out


def plot_features_for_wave(t, sect2, sect3, colmap, geovar=None):
    """Build canonical ``plot_features`` for one Ethiopia ESS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2013-14"``), used as the ``t`` index value AND
        as the wave key for the wave-keyed harmonize tables.
    sect2 : pd.DataFrame
        Raw ``sect2_pp_w{N}.dta`` (parcel roster), loaded with
        ``convert_categoricals=False`` so categorical columns carry the
        integer codes the harmonize tables key on.
    sect3 : pd.DataFrame
        Raw ``sect3_pp_w{N}.dta`` (field roster), same loading.
    colmap : dict
        Per-wave column-name map.  Required keys:
            hhid       — household id column EMITTED as ``i`` (must match
                         sample().i: household_id2 for W2/W3, else
                         household_id).  Carried from sect3.
            join_hhid  — household id column used in the parcel JOIN key
                         (always 'household_id', present in both files).
            holder_id, parcel_id, field_id — join-key + plot_id columns.
            area_gps   — sect3 GPS field-area column (square metres).
            area_unit  — sect3 farmer-estimate area-unit code column.
            acquire    — sect2 "how acquired" code column (-> Tenure).
        Optional keys (NaN where omitted / not asked):
            soil_type   — sect2 soil-type code column (absent in W1).
            certificate — sect2 "parcel has a certificate?" code column
                          (1=Yes/2=No: pp_s2q04 W1-W3, s2q03 W4-W5).
            fallow      — sect3 field land-status code column (status
                          code 3 == Fallow: pp_s3q03 W1-W3, s3q03 W4-W5).
            erosion     — sect3 "erosion-control structure?" code column
                          (pp_s3q32 W1-W3, s3q38 W4-W5).
            erosion_yes / erosion_no — the wave's Yes / No integer codes
                          for ``erosion`` (default 1 / 2; W1-W3 flip to
                          2 / 1).

        Optional keys for the GH #853 local-area-unit conversion (skipped
        entirely when ``area_est`` is absent):
            area_est    — sect3 farmer-estimate AREA VALUE column
                          (``pp_s3q02_a`` W1-W3, ``s3q02a`` W4-W5), the
                          quantity whose unit ``area_unit`` names.
            region / zone / woreda — the geography columns the WB woreda
                          factor table keys on (default ``saq01`` /
                          ``saq02`` / ``saq03``).

    geovar : pd.DataFrame, optional
        WB plot covariates, attached on the full native field key. Adds
        PlotElevation (metres), PlotWetnessIndex, PlotDistanceToHousehold
        (km), and PlotSlope (percent, unchanged WB value). Omitted inputs add no columns.

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id)`` with columns
        ``Area`` (hectares, float), ``AreaUnit`` (str), ``Tenure`` (str),
        ``TenureSystem`` (str, always NaN — ESS has no analogue),
        ``SoilType`` (str), ``Irrigated`` (nullable bool), ``Fallow``
        (nullable bool, field land-status == Fallow), ``ErosionProtection``
        (nullable bool, reported erosion-control structure), ``Certificate``
        (nullable bool, parcel has a land-use certificate).  GPS
        Latitude / Longitude are NOT emitted (source 100% redacted).

    ``Area`` is the GPS-measured field area in hectares wherever the survey
    measured one -- GPS is ALWAYS preferred.  Where it did not and the
    farmer's estimate is in a local unit the WB's woreda table covers, the
    estimate is converted (GH #853; see :func:`_convert_local_area_units`).
    Where neither is available ``Area`` stays NaN and ``AreaUnit`` carries
    the native unit name.
    """
    c = colmap
    acquire_map = _harmonize_wave_keyed('harmonize_acquire')
    area_unit_map = _harmonize_wave_keyed('harmonize_area_unit')
    soil_map = _harmonize_code_label('harmonize_soil')

    # --- Parcel-level attributes (sect2), keyed for the join ---
    key = [c['holder_id'], c['join_hhid'], c['parcel_id']]
    parcel = sect2.copy()
    # Tenure: wave-keyed acquire code -> canonical tenure.
    parcel['_Tenure'] = parcel[c['acquire']].pipe(
        lambda s: pd.to_numeric(s, errors='coerce').astype('Int64').map(
            lambda code: acquire_map.get((t, int(code))) if pd.notna(code) else pd.NA
        )).astype('string')
    if c.get('soil_type') and c['soil_type'] in parcel.columns:
        parcel['_SoilType'] = _map_int_codes(parcel[c['soil_type']], soil_map)
    else:
        parcel['_SoilType'] = pd.Series(pd.NA, index=parcel.index, dtype='string')

    # Certificate: reported parcel-level question "does this parcel have a
    # certificate?" (pp_s2q04 W1-W3, s2q03 W4-W5), coded 1=Yes / 2=No in
    # every wave.  REPORTED value only -- we do NOT apply the WB's
    # acquire-based override (cert:=0 for rented/borrowed/sharecropped),
    # which is an imputation, not the surveyed answer.
    parcel['_Certificate'] = _yesno_bool_col(parcel, c.get('certificate'),
                                             yes=1, no=2)

    parcel_attrs = (parcel[key + ['_Tenure', '_SoilType', '_Certificate']]
                    .drop_duplicates(subset=key))

    # --- Field-level rows (sect3) ---
    field = sect3.copy()

    # Area: GPS square-metres -> hectares where present.
    area_sqm = pd.to_numeric(field[c['area_gps']], errors='coerce')
    area_ha = (area_sqm / 10000.0).astype('Float64')
    area_ha = area_ha.where(area_sqm > 0, pd.NA)

    # AreaUnit: 'hectares' where GPS area is present; otherwise the
    # native farmer-estimate unit name (Area stays NaN there).
    # `harmonize_area_unit` is WAVE-KEYED, so `_harmonize_wave_keyed` hands
    # back {(wave, code): label} -- slice it to THIS wave before mapping bare
    # codes through it.  Until 2026-09-09 this line passed the tuple-keyed
    # dict straight to `_map_int_codes`, which maps a bare int, so EVERY
    # lookup missed and `AreaUnit` was <NA> on 100% of the 9,727 non-GPS
    # fields -- silently, because the column was still "present".  That
    # contradicted `Ethiopia/_/CONTENTS.org` ("AreaUnit carries the native
    # unit name"), which had never actually been true.  Found while wiring
    # GH #853, whose conversion joins ON this label.  Compare the sibling
    # `harmonize_acquire` use above, which slices correctly via a lambda.
    _wave_area_units = {code: lab for (wave, code), lab in area_unit_map.items()
                        if wave == t}
    native_unit = _map_int_codes(field[c['area_unit']], _wave_area_units) \
        if c.get('area_unit') and c['area_unit'] in field.columns \
        else pd.Series(pd.NA, index=field.index, dtype='string')
    area_unit = pd.Series(pd.NA, index=field.index, dtype='string')
    area_unit = area_unit.where(area_ha.isna(), PLOT_AREA_UNIT_HA)
    area_unit = area_unit.where(area_ha.notna(), native_unit)

    # GH #853: fill Area for fields with NO GPS measurement whose only area
    # is a farmer estimate in a local unit, using the WB's shipped
    # woreda x local-unit table.  Deliberately AFTER `area_unit` is fixed:
    # `AreaUnit` keeps the NATIVE unit name on a converted row, which is what
    # the canonical schema asks for ("original survey unit before conversion
    # to hectares", lsms_library/data_info.yml plot_features.AreaUnit) and
    # which makes `Area` non-null vs null the record of whether the woreda
    # table could serve the row.  'hectares' therefore continues to mean
    # exactly "this area came from the GPS measurement".
    area_ha, _n_conv, _n_implausible = _convert_local_area_units(
        t, field, c, area_ha, native_unit)

    # Irrigated: 1=Yes, 2=No.
    irr = pd.to_numeric(field[c['irrigated']], errors='coerce').astype('Int64')
    irrigated = pd.Series(pd.NA, index=field.index, dtype='boolean')
    irrigated = irrigated.mask(irr == 1, True)
    irrigated = irrigated.mask(irr == 2, False)

    # Fallow: reported field-level land-status question (pp_s3q03 W1-W3,
    # s3q03 W4-W5); status code 3 == "Fallow" in every wave.  True for the
    # fallow status, False for any other reported status, NA if unanswered.
    fal = pd.to_numeric(field.get(c.get('fallow')), errors='coerce').astype('Int64') \
        if c.get('fallow') and c['fallow'] in field.columns \
        else pd.Series(pd.NA, index=field.index, dtype='Int64')
    # True iff status == 3 (Fallow), False for any other reported status,
    # NA where the status was not recorded.  (Note: a comparison against a
    # masked Int64 yields <NA> for missing codes, and Series.mask treats a
    # <NA> condition as "mask" -- so guard each mask with .fillna(False).)
    fallow = pd.Series(pd.NA, index=field.index, dtype='boolean')
    fallow = fallow.mask(fal.notna(), False)
    fallow = fallow.mask((fal == 3).fillna(False), True)

    # ErosionProtection: reported field-level question "is there an erosion-
    # control structure on this field?" (pp_s3q32 W1-W3 coded 2=Yes/1=No;
    # s3q38 W4-W5 coded 1=Yes/2=No -- the Yes code flips, so the wave script
    # passes the wave's yes/no codes via the colmap).
    erosion = _yesno_bool_col(field, c.get('erosion'),
                              yes=c.get('erosion_yes', 1),
                              no=c.get('erosion_no', 2))

    # Join parcel attributes onto field rows (LEFT, on the holder-aware key).
    field = field.merge(parcel_attrs, on=key, how='left')

    hh = field[c['hhid']].apply(format_id)
    plot_id = (field[c['holder_id']].apply(format_id).astype(str) + '_'
               + field[c['parcel_id']].apply(format_id).astype(str) + '_'
               + field[c['field_id']].apply(format_id).astype(str))

    out = pd.DataFrame({
        't':                 t,
        'i':                 hh.values,
        'plot_id':           plot_id.values,
        'Area':              area_ha.values,
        'AreaUnit':          area_unit.values,
        'Tenure':            field['_Tenure'].astype('string').values,
        'TenureSystem':      pd.Series(pd.NA, index=field.index, dtype='string').values,
        'SoilType':          field['_SoilType'].astype('string').values,
        'Irrigated':         irrigated.values,
        'Fallow':            fallow.values,
        'ErosionProtection': erosion.values,
        'Certificate':       field['_Certificate'].astype('boolean').values,
    })
    if geovar is not None:
        out = _attach_plot_geovariables(out, field, geovar, c)
    out = out.dropna(subset=['i', 'plot_id'])
    out = out.set_index(['t', 'i', 'plot_id'])
    return out


# food_coping (CSI / rCSI coping-strategies battery; GH #332, Family B).
#
# ESS Section 7 ("Food Security"), household-level file sect7_hh_w{1,2,3}.
# Question hh_s7q02_{a..h} = "In the past 7 days, how many days have you or
# someone in your HH had to: [strategy]?" (integer 0-7, "IF NO DAYS, RECORD
# ZERO").  This is the 8-item Coping Strategies Index, which embeds the 5
# reduced-CSI (rCSI) strategies (LessPreferred, BorrowFood, LimitPortion,
# RestrictAdults, ReduceMeals) plus three survey-specific items.  Item
# wording was confirmed verbatim from the ESS3 HH Questionnaire (Section 7,
# Q2, columns A-H); the W1/W2 .dta labels are byte-identical (Stata
# truncates them at 80 chars but the prefixes match exactly).
#
# Wave wiring: i is the wave-native household id matching household_roster /
# sample (household_id for W1; household_id2 for W2/W3).  The cross-wave
# id_walk to panel-canonical ids is applied once at the country level.
FOOD_COPING_STRATEGIES = {
    'hh_s7q02_a': 'LessPreferred',   # Rely on less preferred foods? (rCSI)
    'hh_s7q02_b': 'LimitVariety',    # Limit the variety of foods eaten?
    'hh_s7q02_c': 'LimitPortion',    # Limit portion size at mealtimes? (rCSI)
    'hh_s7q02_d': 'ReduceMeals',     # Reduce number of meals eaten in a day? (rCSI)
    'hh_s7q02_e': 'RestrictAdults',  # Restrict consumption by adults for small children to eat? (rCSI)
    'hh_s7q02_f': 'BorrowFood',      # Borrow food, or rely on help from a friend/relative? (rCSI)
    'hh_s7q02_g': 'NoFood',          # Have no food of any kind in your household?
    'hh_s7q02_h': 'WholeDay',        # Go a whole day and night without eating anything?
}


def food_coping_for_wave(t, df, hhid):
    """Reshape the ESS Section 7 CSI day-count battery to long form.

    Parameters
    ----------
    t : str
        Wave label (e.g. '2011-12').
    df : pd.DataFrame
        Raw sect7_hh_w*.dta frame.
    hhid : str
        Source household-id column matching the wave's roster/sample i
        ('household_id' for W1, 'household_id2' for W2/W3).

    Returns
    -------
    pd.DataFrame
        Index (t, i, Strategy); column ``Days`` (Int64, 0-7).  One row per
        (household, coping strategy).  Rows with a missing Days value are
        dropped (the strategy was not answered for that household).
    """
    cols = list(FOOD_COPING_STRATEGIES)
    out = df[[hhid] + cols].copy()
    out['i'] = out[hhid].apply(format_id)
    out = out.drop(columns=[hhid])

    long = out.melt(id_vars='i', value_vars=cols,
                    var_name='_var', value_name='Days')
    long['Strategy'] = long['_var'].map(FOOD_COPING_STRATEGIES)
    long = long.drop(columns='_var')
    long['t'] = t

    long['Days'] = pd.to_numeric(long['Days'], errors='coerce')
    # Valid domain is 0-7 days within the 7-day recall window.  ESS W3 has
    # one data-entry outlier (LimitPortion = 8); drop out-of-domain values.
    long.loc[(long['Days'] < 0) | (long['Days'] > 7), 'Days'] = pd.NA
    long['Days'] = long['Days'].astype('Int64')
    long = long.dropna(subset=['i', 'Days'])

    long = long.set_index(['t', 'i', 'Strategy']).sort_index()
    return long


# crop_production (GAP 1 — item-level harvest at (t, i, plot, crop))
# ---------------------------------------------------------------------
#
# ESS post-harvest §9 (sect9_ph) records one row per HARVEST LINE of a field
# roster: the crop the farmer grew on a field, the REPORTED harvest quantity,
# and the native reporting unit.  This is the clean item-level source.  We
# emit exactly those reported fields — NO unit->kg conversion, NO yield, NO
# main-crop / value-share rollups (those are transformations, per the
# parity-loop hard rule).
#
# Grain / IDs: plot_id == format_id(holder_id)_format_id(parcel_id)_
# format_id(field_id) and i == format_id(household_id[2]), IDENTICAL to
# plot_features (so crop_production joins plot_features on (t, i, plot)).
#
# production_obs (GH #1461): (t, i, plot_id, j, u) does not identify a line.
# A plot can hold two crop CODES `harmonize_crop` folds onto one label (KALE /
# CABBAGE / SPINACH -> 'Leafy Greens') in every wave, and in W4/W5 two roster
# lines of one code.  The canonical `production_obs` level names the line:
#   W1-W3  `reported:crop_code:<n>` -- the §9 line's own crop code, unique
#          within a plot once the W2 repeat records below are gone.  These
#          files ship no documented line id: W2's ph_s9q00 / q0a / q0c / q0d
#          only echo parcel, field, crop code and crop name.  W3's `obs` looks
#          like a roster counter and never repeats within a plot, but it has no
#          variable label and 251 nulls, while W3's crop code is complete.
#   W4/W5  `reported:crop_id:<n>` -- "Unique Crop Identifier", the instrument's
#          line id, unique within a plot on every row.
#
# §9 REPEAT RECORDS (GH #1461): W2 ships 605 records twice, identical on all 43
# columns.  They are one record listed twice, not a second harvest: every pair
# is adjacent in the file, no record appears three times, the §4 roster lists
# each of the 605 (plot, crop) keys exactly once (and no key twice anywhere),
# and §9's sibling files §10 / §11 / §12 repeat nothing.  The builder drops the
# repeat on the full raw record before anything is projected (the Malawi IHS3
# 2010-11 rule, `malawi.drop_repeated_records`) and warns the count.  W1, W3,
# W4 and W5 ship none.
#
# Columns (all REPORTED, item-level):
#   Quantity        reported harvest quantity (native unit)
#   u               native harvest unit (Preferred Label via the `u` table)
#   Quantity_sold   reported quantity sold (§11 sale module; §12 for the
#                   tree/fruit/vegetable/root crops in W1-W3, GH #820)
#   Value_sold      reported sale value (Birr; same two modules)
#   planting_month  Gregorian planting month 1-12 (sect4_pp / §4)
#   harvest_month   Gregorian harvest-END month 1-12 (§9)
#   intercropped    field was a mixed stand (bool)
#   perennial       crop is a perennial/tree crop (bool, crop-code property)
#
# crop labels: code-keyed `harmonize_crop` table (overridden per wave by
# `harmonize_crop_wave` for the codes whose meaning changes -- 9, 19, 86;
# GH #1252) whose Preferred Labels REUSE the food labels (Maize,
# Sorghum, Teff, Wheat, Barley, Rice, ...) so crop_production.j joins
# food_acquired.j; non-food crops (Cotton,
# Enset, Gesho, Chat, Coffee, ...) get their own Preferred Labels.
#
# SALES GRAIN CAVEAT: the §11 sale module is keyed (household, holder,
# crop) — NOT (plot, crop).  A holder who grows one crop on several plots
# reports a single sale figure that cannot be split across plots without
# fabricating an allocation.  We therefore attach Quantity_sold /
# Value_sold to a §9 row ONLY where the (holder, crop) maps to exactly ONE served §9
# harvest line (unambiguous; `hh-crop-sale-single-row`).  Where the crop is on
# several served lines -- several plots, or (W4/W5, GH #1461) several roster lines of
# one plot -- or on none, the sale goes on ONE row of its own with plot_id =
# 'Farm-level', no Quantity, u = 'Unknown' and its own Unit_sold (GH #1457, the
# ruling on GH #843 option (d)): we never duplicate or arbitrarily split a
# reported value.  (Cross-wave aggregate harvest_sold lives in transformations,
# not here.)
#
# §12 -- THE SECOND SALE MODULE (W1-W3 only; GH #820).  In ESS1-ESS3 §11 is
# headed "CROP DISPOSITION -- EXCLUDE TREE/FRUIT/VEGETABLE/ROOT CROPS"
# (W1: "EXCLUDE TREE/ROOT CROPS"), and those crops have their own module,
# "SECTION 12. TREES/FRUIT/VEGETABLE/ROOT CROPS" (sect12_ph_w{1,2,3}), which
# asks the same disposition questions: Q6 did you sell (1 Yes / 2 No), Q7
# total quantity sold, Q8 total value sold (Birr; W2/W3 add "IF SOLD
# IN-KIND, PLEASE RECORD THE CASH VALUE OF SALES").  Q7's unit is KG in W1
# and W2 (questionnaire header and variable label) and a coded unit in W3
# (ph_s12q0b, the same `unit_code` list as the §9 harvest unit).  §12 is
# keyed (household, holder, crop) -- the SAME grain as §11, no parcel/field
# -- so it is attached by exactly the SALES GRAIN CAVEAT rule above
# (`_attach_sect12_sales`).  On a §9 row it only fills
# Quantity_sold / Value_sold that §11 left empty, and stamps
# those rows `Derivation = 'Ethiopia::crop_production::sect12-sale-period'`
# (registered in Ethiopia/_/derivations.yml): §12's Q2/Q3 put its sales in
# the LAST COMPLETED PRODUCTION PERIOD (or the last 12 months), not in the
# season the §9 row and §11's sales describe -- a value served under a name
# implying a different window.
#
# §12's own harvest question (Q3, kilograms harvested in the past 12 months,
# per holder-crop), by wave.  In W2/W3 §9 is headed "CROP HARVEST BY FIELD --
# INCLUDE TREE/ROOT CROPS" and every §12 (holder, crop) pair has a §9 field
# row, so §12 Q3 would double-count the harvest §9 already serves: it is not
# used.  In W1 §9 is headed "EXCLUDE TREE/ROOT CROPS" (not a filter: 1,606
# released §9 keys carry §12 codes) and most W1 §12 pairs have NO §9 row.
# Since GH #1570 (ruling @ligon 2026-10-23 on PR #1257) a W1 §12 line that
# is not a sale, whose (household, holder, crop) is on exactly one §4 field
# and has no §9 line, serves its Q3 on that field, stamped
# `Ethiopia::crop_production::sect12-q3-harvest` (`_sect12_harvest_lines`);
# every other line's Q3 is held and counted (`Sect12HarvestWarning`).  A W1
# §12 sale that no §9 row holds has its own Farm-level row (GH #1457), unless
# it is eligible in the same way and records Q3: then its sale rides on that
# field row instead (ruling @ligon 2026-12-11, R31(iv)).
# W4/W5 (ESS4 / ESPS-5) fold the module into §11 ("LIST ALL CROPS HARVESTED
# ... FOR PERMANENT CROPS PLEASE INCLUDE ..."), ship no sect12_ph file, and
# need nothing here.

# WB perennial/tree crop-code list (ETH_ESS1.do:415 PERENNIAL/FRUIT set).
PERENNIAL_CROP_CODES = frozenset({
    19, 20, 22, 34, 35, 37, 38, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50,
    55, 65, 66, 71, 72, 74, 75, 76, 81, 82, 84, 85, 86, 98, 99, 108, 111,
    112, 113, 114, 115, 116, 117, 122,
})


#: A WB perennial code whose meaning changes between waves counts as perennial
#: only in the waves where it carries the meaning the list was written for.
#: ETH_ESS1.do built the list against W1's labels, where 19 is CACTUS; from
#: 2015-16 code 19 is RED KIDNEY BEANS, a field legume (the WB do-files reuse
#: the W1 list unchanged in ESS2-ESS5).  The survey's own per-crop flag agrees:
#: W4 PP s4q15 says permanent/tree for 4 of 308 kidney-bean rows, W5 for 0 of
#: 316 (GH #1252).  Code 9 (ROMAN in W1/W2) is not on the WB list and is not
#: added; 86 has no served crop row outside W1.
PERENNIAL_CODE_MEANING = {19: 'Cactus'}


def _eth_crop_label_map():
    """Load the code-keyed harmonize_crop table -> {crop_code: Preferred Label}.

    The code-keyed table gives each code's meaning from 2015-16 on; where the
    wave is known, use :func:`_eth_crop_label_map_for_wave` (GH #1252)."""
    return _harmonize_code_label('harmonize_crop')


def _eth_crop_label_map_for_wave(t):
    """``harmonize_crop`` for wave ``t``: the code-keyed table overlaid with
    that wave's rows of the wave-keyed ``harmonize_crop_wave`` (GH #1252).

    Three ESS crop codes change meaning across waves -- 9 ROMAN (W1/W2) ->
    MUNG BEAN, 19 CACTUS (W1/W2) -> RED KIDNEY BEANS, 86 FALLOW LAND (W1
    post-harvest) -> TEMPORARY GR -- so a code-keyed decode served W1/W2
    cactus as kidney beans.  The override table lists only the (wave, code)
    cells that differ; every other code falls through.  Every per-wave crop
    decode goes through here (``crop_production_for_wave``,
    ``plot_inputs_for_wave``, ``_crop_cf_table``, ``inputs_sect12_sale``), so
    a row's ``j`` and its shipped kg factor are decoded alike."""
    out = dict(_eth_crop_label_map())
    t = str(t)
    out.update({c: lab for (w, c), lab in
                _harmonize_wave_keyed('harmonize_crop_wave').items() if w == t})
    return out


def _perennial_codes_for_wave(t, crop_map=None):
    """:data:`PERENNIAL_CROP_CODES` for wave ``t`` (GH #1252): a code in
    :data:`PERENNIAL_CODE_MEANING` counts only where the wave's label is the
    meaning the WB list was written for."""
    crop_map = _eth_crop_label_map_for_wave(t) if crop_map is None else crop_map
    return frozenset(c for c in PERENNIAL_CROP_CODES
                     if c not in PERENNIAL_CODE_MEANING
                     or crop_map.get(c) == PERENNIAL_CODE_MEANING[c])


def _clean_unit_label(series):
    """Normalize a §9/§11 harvest unit label to a canonical `u` value.

    Strips the survey 'NNN. ' code prefix, title-cases, and canonicalizes
    the harvest module's parenthesized size suffix ``(Small)/(Medium)/
    (Large)`` to the `` Small/ Medium/ Large`` form the `u` table (and the
    food_acquired units) already use -- so harvest units resolve through
    the SAME `u` table the food units use rather than fragmenting the unit
    axis with a parallel parenthesized scheme.  Also folds a handful of
    known synonyms / Stata truncations onto their `u`-table label."""
    s = series.astype('string')
    s = s.str.replace(r'^\s*\d+\.\s*', '', regex=True).str.strip()
    # Drop the U+FFFD replacement-char mojibake ESS W5 embeds in a few
    # labels (e.g. "Zorba/Akara � Large").
    s = s.str.replace('�', '', regex=False)
    # ... and the DOUBLE-ENCODED form of the same character, which is what
    # the ESS W3 (2015-16) sect9 harvest file actually stores (GH #832).
    # The line above was written for exactly this label and silently missed
    # it: the bytes on disk are U+FFFD's UTF-8 (EF BF BD) re-read as
    # Latin-1/cp1252 and re-encoded, so the decoded text is the three
    # characters U+00EF U+00BF U+00BD ('ï¿½'), not U+FFFD, and a
    # U+FFFD strip cannot see it.  Measured on the raw column:
    #     'Zorba/Akara ï¿½  Large' -> [.., 0xef, 0xbf, 0xbd, 0x20, 0x20, ..]
    # STRIP IT BEFORE ``str.title()``.  Title-casing upper-cases the leading
    # 'ï' to 'Ï', which is why the label reaches the parquet spelled
    # 'Zorba/Akara Ï¿½ Large' -- the U+00CF form exists only
    # downstream of the title-case and matching on it here would never fire.
    # (The second alternative below is belt-and-braces for a caller that hands
    # in an already-title-cased label; it is not what fires on ESS W3.)
    #
    # Evidence that the damaged and clean labels are ONE unit, not two:
    # the same wave's own WB conversion table (Crop_CF_Wave3.dta) lists the
    # very same three size-qualified names CLEANLY, under codes 191/192/193
    # ("191. Zorba/Akara Small", "192. ... Medium", "193. ... Large"), and
    # 2018-19 / 2021-22 ship the clean form in sect9 itself.  So this is an
    # encoding repair, not a spelling merge, and it does NOT collapse the
    # Small/Medium/Large granularity -- the size qualifier is preserved.
    #
    # Effect: 550 crop_production rows in 2015-16 (220 Large / 168 Medium /
    # 162 Small) leave the off-axis label and land on the same `u` that
    # 2018-19 and 2021-22 already use -- and therefore become matchable
    # against the shipped conversion table, which had the factors all along.
    s = s.str.replace('ï¿½', '', regex=False)
    s = s.str.replace('Ï¿½', '', regex=False)
    s = s.str.title()
    s = s.str.replace(r'\s+', ' ', regex=True)
    # Normalize the recurring "Meduim" misspelling BEFORE size matching.
    s = s.str.replace('Meduim', 'Medium', regex=False)
    # Parenthesized size suffix "(Small)" -> " Small" (tolerating the
    # Stata-truncated "(Smal"/"(Medi"/"(Larg" and bare "(Mediu" forms).
    s = s.str.replace(r'\s*\(\s*Smal[l]?\s*\)?\s*$', ' Small', regex=True)
    s = s.str.replace(r'\s*\(\s*Med(?:i|iu|ium)?\s*\)?\s*$', ' Medium', regex=True)
    s = s.str.replace(r'\s*\(\s*Larg[e]?\s*\)?\s*$', ' Large', regex=True)
    s = s.str.replace(r'\s+', ' ', regex=True).str.strip()
    s = s.str.replace('Joniya Kysha', 'Joniya/Kasha', regex=False)
    # W2 lists Kurbet (6) separately from Kuintal (2). Keep the title-cased
    # label on both harvests and uses. The factor file has no row for 6 (#2254).
    syn = {
        'Kilogram': 'Kg', 'Kuintal': 'Quintal', 'Quntal': 'Quintal',
        'Meduim': 'Medium',
        'Kubaya Small': 'Kubaya/Cup Small',
        'Kubaya Medium': 'Kubaya/Cup Medium',
        'Kubaya Large': 'Kubaya/Cup Large',
        'Akumada(Dawela) Lekota Small': 'Akumada/Dawla/Lekota Small',
        'Akumada(Dawela) Lekota Large': 'Akumada/Dawla/Lekota Large',
        'Madaberiya/Nuse/Shera/Chiret Small': 'Madaberia/Nuse/Shera/Cheret Small',
        'Madaberiya/Nuse/Shera/Chiret Medium': 'Madaberia/Nuse/Shera/Cheret Medium',
        'Madaberiya/Nuse/Shera/Chiret Large': 'Madaberia/Nuse/Shera/Cheret Large',
        'Others(Specify)': 'Other (Specify)',
        'Other(Specify)': 'Other (Specify)',
    }
    s = s.replace(syn)
    return s.replace({'': pd.NA, '0': pd.NA})


# Ethiopian-calendar month code -> Gregorian month number (1-12).  ESS
# records the local-calendar month; this deterministic relabel (the same
# recode the WB do-files apply) is a label normalization, not an
# aggregate.  Codes 1/13 -> September (9), 2 -> October, ... 12 -> August.
_ETH_MONTH_TO_GREG = {1: 9, 13: 9, 2: 10, 3: 11, 4: 12, 5: 1, 6: 2,
                      7: 3, 8: 4, 9: 5, 10: 6, 11: 7, 12: 8}


def _greg_month(series, *, wave=None):
    """Recode an ESS local-calendar month, optionally auditing its native code."""
    codes = pd.to_numeric(series, errors='coerce')
    if wave is not None:
        _audit_crop_month(series, codes, wave)
    # The old lookup remains the serving authority. Neither a fractional
    # code nor a text label becomes valid because we now report the parse.
    return codes.map(_ETH_MONTH_TO_GREG).astype('Int64')


def _audit_crop_month(raw, codes, wave):
    from lsms_library.datetime_parse import (
        _PARTITION, _SUBSETS, _blank, _record_datetime_report, parse_datetime,
    )

    owner = dict(country='Ethiopia', table='crop_production', column=raw.name,
                 wave=wave, wave_folder=wave, kind='month', calendar='ethiopian')
    if raw.empty:
        # This call has an opened column, not a missing one. The generic
        # parser returns no report for zero rows, and the existing crop
        # empty helper is Gregorian-only (ledger #1045, §5).
        _record_datetime_report({**dict.fromkeys(('n', *_PARTITION, *_SUBSETS), 0),
                                 'site': 'parse_datetime', **owner})
        return

    # Do not let the shared parser reinterpret text as a month name. A
    # present nonnumeric value is unreadable, not a blank or a sentinel.
    operand = codes.astype('float64')
    if not pd.api.types.is_numeric_dtype(raw.dtype):
        unreadable = codes.isna() & ~raw.map(_blank)
        if unreadable.any():
            operand = operand.astype(object).mask(unreadable, '<non-numeric month code>')
    parse_datetime(operand, **owner)


# ---------------------------------------------------------------------------
# WB-shipped crop conversion factors (GH #852)
# ---------------------------------------------------------------------------
#
# Four ESS waves ship a World Bank crop x unit x region kg-conversion table.
# It is ANALYST-CALLABLE and is NEVER stored: `crop_production.KgFactor` is
# reserved for a per-row REPORTED factor (`lsms_library/data_info.yml`,
# Columns.crop_production.KgFactor), and a table lookup baked into a parquet
# would hide both the de-duplication rule below and the region decision.
# Hand the result to `transformations.harvest_kg(cp, shipped_factors=...)`,
# which serves it as the `shipped` layer (below `reported`, above
# `survey_median`).

#: The WB crop-conversion file shipped in each wave directory.  2011-12 (W1)
#: has NO such file and must never be given a fabricated one.
#:
#: 2018-19's `Crop_CF_Wave4.dta` and 2021-22's `crop_cf_wave5.dta` are ONE
#: BYTE-IDENTICAL BLOB under two names (md5 `299c2700...` on both sidecars) --
#: the World Bank shipped no new factor file for ESPS-5, which is also why
#: EPAR's W5 do-file reaches for an earlier wave's land-unit file
#: (`EPAR_UW_Ethiopia_ESS_W5.do:324`).  The loader reads the file that ships
#: in each wave's own directory, so the same numbers are served under BOTH
#: `t` values.  That is deliberate: it is the factor table the WB published
#: WITH that wave, not a borrow we performed.
CROP_CF_FILES = {
    '2013-14': 'Crop_CF_Wave2.dta',
    '2015-16': 'Crop_CF_Wave3.dta',
    '2018-19': 'Crop_CF_Wave4.dta',
    '2021-22': 'crop_cf_wave5.dta',
}

#: The table is WIDE: one factor column per region, plus a NATIONAL column.
#: Region codes are read off the Stata variable labels, which name them
#: outright (measured on `Crop_CF_Wave4.dta`):
#:   mean_cf1 TIGRAY, mean_cf2 AFAR, mean_cf3 AMHARA, mean_cf4 OROMIYA,
#:   mean_cf6 BENISHANGUL GUMUZ, mean_cf7 SNNP, mean_cf12 GAMBELLA,
#:   mean_cf99 "SOMALIE, DIRE DAWA, & HARAR".
#: `99` is a POOLED cell, not a region code in the survey's `saq01` scheme.
#: EPAR expands it into codes 5 / 13 / 15 (`W5.do:766-773`); we serve it as
#: shipped and leave the expansion to a caller who wants it, so that what we
#: return is what the file says.
CROP_CF_REGION_COLUMNS = {
    1: 'mean_cf1', 2: 'mean_cf2', 3: 'mean_cf3', 4: 'mean_cf4',
    6: 'mean_cf6', 7: 'mean_cf7', 12: 'mean_cf12', 99: 'mean_cf99',
}

#: The national column.  It is the WB's OWN national figure, shipped in the
#: file -- serving it is transcription, not an aggregate we computed.
CROP_CF_NATIONAL_COLUMN = 'mean_cf_nat'

#: The ONE duplicated key in the shipped tables, and the rule that resolves
#: it.  `Crop_CF_Wave4.dta` / `crop_cf_wave5.dta` carry crop_code 74 ("ENSET
#: ESIR MEDIUM") x unit_cd 62 TWICE, at 4.34 and 6.125.  We keep **4.34** and
#: drop 6.125, for continuity with Wave 3 -- the same resolution EPAR reaches
#: (`EPAR_UW_Ethiopia_ESS_W5.do:800-802`, and the commented-out block at
#: `:345-353` that states the reason: "Based on W3 data, we have chosen to
#: retain cf=4.34 (and drop cf=6.125) for continuity").
#:
#: This MUST be done here.  `transformations._shipped_factor_lookup` REFUSES
#: an ambiguous table rather than averaging two factors or letting a
#: `groupby().first()` pick one -- de-duplication is the loader's deliberate
#: act (GH #852 "What it must NOT do"; `CLAUDE.md` Grain Collapse).
CROP_CF_DUPLICATE_RULE = {'crop_code': 74, 'unit_cd': 62, 'drop_above': 5.0}

#: Unit codes the harvest file and the factor file name differently, whose
#: factor serves the harvest file's name too: ``{wave: {code: section 9 name}}``
#: (GH #2134, @ligon ruling 28, 2026-12-22).  2021-22's own printed post-harvest
#: card names these four as the factor file does (Bunch Small, Bunch Medium,
#: Kunna Large, Box/Casa).  Keyed on the wave and the code, never through
#: `_clean_unit_label`, which reads every wave: in 2013-14 Zelela and Bunch are
#: two units.  The served `u` keeps section 9's name.  NOT here: 43 (its harvests
#: weigh about a third of the Bunch Large factor), 172 (Sini Large against Sini
#: Medium) and 5 (centilitres against millilitres).
CROP_CF_HARVEST_NAMES = {
    '2021-22': {41: 'Zelela Small', 42: 'Zelela Medium',
                113: 'Kunna/Mishe/Kefer/Enkib', 6: 'Box'},
}


def _crop_cf_table(t):
    """Read ONE wave's WB crop-conversion file, decoded to canonical labels.

    Returns a long frame with columns ``t``, ``j`` (crop Preferred Label),
    ``u`` (canonical unit label), ``region`` (Int64 code) and ``KgFactor``,
    plus a ``national`` flag row set.  Codes are decoded through the SAME
    tables the wave's `crop_production` script uses -- `harmonize_crop` for
    the crop code (`_eth_crop_label_map`) and `_clean_unit_label` on the
    file's own Stata value labels for the unit -- so `j` and `u` speak the
    frame's vocabulary rather than the WB's codes.  A vocabulary mismatch
    here does not raise; it silently matches nothing (see
    `transformations._shipped_factor_lookup`), which is why
    :func:`crop_conversion_factors` reports the match rate.

    A code in :data:`CROP_CF_HARVEST_NAMES` has each of its rows twice, once
    under each file's name for the unit; the harvest name's ``Source`` gives the
    code and the factor file's name.
    """
    fn = CROP_CF_FILES[t]
    path = f'Ethiopia/{t}/Data/{fn}'
    raw = get_dataframe(path, convert_categoricals=False)
    lab = get_dataframe(path, convert_categoricals=True)

    df = pd.DataFrame({
        'crop_code': pd.to_numeric(raw['crop_code'], errors='coerce').astype('Int64'),
        'unit_cd': pd.to_numeric(raw['unit_cd'], errors='coerce').astype('Int64'),
    })
    # The DELIBERATE de-duplication (see CROP_CF_DUPLICATE_RULE).
    r = CROP_CF_DUPLICATE_RULE
    nat = pd.to_numeric(raw[CROP_CF_NATIONAL_COLUMN], errors='coerce')
    drop = ((df['crop_code'] == r['crop_code'])
            & (df['unit_cd'] == r['unit_cd'])
            & (nat > r['drop_above'])).fillna(False)
    keep = ~drop.to_numpy()
    raw = raw[keep]
    lab = lab[keep]
    df = df[keep]
    # A duplicate the stated rule does NOT cover is a NEW defect, not
    # something to absorb quietly.
    still = df.duplicated(subset=['crop_code', 'unit_cd'], keep=False)
    if still.any():
        raise ValueError(
            f"Ethiopia {t} {fn}: {int(still.sum())} row(s) remain duplicated on "
            f"(crop_code, unit_cd) after the stated de-duplication rule "
            f"{r}: e.g. {df[still].head().to_dict('records')}.  Resolve the new "
            "duplicate with a stated rule here -- harvest_kg's shipped layer "
            "refuses an ambiguous table rather than picking one.")

    # the wave's own crop decode (GH #1252): Crop_CF_Wave2 labels 19 CACTUS
    # and 9 ROMAN, exactly as the W2 crop rows they must join.
    df['j'] = df['crop_code'].map(_eth_crop_label_map_for_wave(t)).astype('string')
    df['u'] = _clean_unit_label(lab['unit_cd']).values
    df['t'] = t

    wave_no = int(''.join(ch for ch in fn if ch.isdigit()))
    df['Source'] = f'WB Crop_CF Wave {wave_no}'

    pieces = []
    national = df.copy()
    national['region'] = pd.NA
    national['KgFactor'] = pd.to_numeric(
        raw[CROP_CF_NATIONAL_COLUMN], errors='coerce').values
    national['_national'] = True
    pieces.append(national)
    for code, col in CROP_CF_REGION_COLUMNS.items():
        if col not in raw.columns:
            continue
        piece = df.copy()
        piece['region'] = code
        piece['KgFactor'] = pd.to_numeric(raw[col], errors='coerce').values
        piece['_national'] = False
        pieces.append(piece)
    names = CROP_CF_HARVEST_NAMES.get(t, {})
    for piece in list(pieces) if names else []:
        same = piece[piece['unit_cd'].isin(names)].copy()
        same['Source'] = (same['Source'] + ', unit code ' + same['unit_cd'].astype(str)
                          + ' (' + same['u'] + ')')
        same['u'] = same['unit_cd'].map(names).astype(df['u'].dtype)
        pieces.append(same)
    out = pd.concat(pieces, ignore_index=True)
    out['region'] = out['region'].astype('Int64')
    return out


def crop_conversion_factors(waves=None, region=False, by_code=True):
    """The WB's shipped crop x unit kg factors, ready for ``harvest_kg``.

    ANALYST-CALLABLE, never stored.  Pass the result straight through::

        import ethiopia
        from lsms_library.transformations import harvest_kg
        cp = Country('Ethiopia').crop_production()
        hk = harvest_kg(cp, shipped_factors=ethiopia.crop_conversion_factors())

    Parameters
    ----------
    waves : str or iterable of str, optional
        Wave ids to load.  Default: every wave that SHIPS a file, i.e.
        :data:`CROP_CF_FILES` (2013-14, 2015-16, 2018-19, 2021-22).
        **2011-12 has no such file and never gets one** -- naming it raises,
        because a factor invented for W1 is exactly the fabrication GH #852
        forbids.
    region : bool, default False
        ``False`` (default) returns the table keyed ``(t, j, u)`` carrying
        the file's OWN national column (:data:`CROP_CF_NATIONAL_COLUMN`).
        ``True`` returns it keyed ``(t, j, u, region)`` from the per-region
        columns (:data:`CROP_CF_REGION_COLUMNS`), for a caller who has
        resolved a lower-case ``region`` level onto ``crop_production``.
    by_code : bool, default True
        ``True`` (default) keys the table on the wave's own crop code as well,
        ``(t, j, crop_code, u)``, which ``crop_production`` serves as the
        ``crop_code`` column (GH #2133, ruling A3).  ``harmonize_crop`` folds
        KALE 56, SPINACH 69 and CABBAGE 52 onto ``Leafy Greens``, and the WB
        factors for kale and spinach disagree on the Esir units; keyed on the
        code, each crop keeps its own factor and nothing is dropped.
        ``False`` returns the ``(t, j, u)`` table, for a frame without the
        column: the 10 disagreeing Leafy Greens keys are DROPPED, with a
        warning, as before GH #2133.

    Returns
    -------
    pd.DataFrame
        Indexed by ``(t, j, crop_code, u)`` -- ``(t, j, u)`` when
        ``by_code=False``, plus ``region`` when ``region=True`` -- with columns
        ``KgFactor`` (kg per ONE unit of ``u``, the same meaning the canonical
        ``crop_production.KgFactor`` carries) and ``Source``.  The index is
        unique, which is what ``transformations._shipped_factor_lookup``
        requires.  Keyed on the code, a row whose crop has no factor gets
        none, even where another code with its label has one: cabbage (52)
        no longer borrows a kale or spinach factor through ``Leafy Greens``.
        Without ``crop_code`` on the frame the Leafy Greens keys make the
        table ambiguous, so ``harvest_kg`` refuses it, naming the key the frame
        lacks; pass ``by_code=False`` there.

    Notes
    -----
    **2021-22 unit names.**  Section 9 of 2021-22 calls codes 41, 42, 113 and 6
    Zelela Small, Zelela Medium, an unsized Kunna/Mishe/Kefer/Enkib and Box; the
    factor file calls them Bunch Small, Bunch Medium, Kunna Large and Box/Casa.
    Both names carry the factor (:data:`CROP_CF_HARVEST_NAMES`, GH #2134), and
    ``Source`` says so on the harvest name.  For codes 41, 42 and 113 the factor is
    above what the same households weigh (median household kg over factor 0.52,
    0.51 and 0.77).

    **Why national is the default.**  The shipped table is WIDE -- one factor
    column per region PLUS ``mean_cf_nat``, the World Bank's own national
    figure.  Serving that column is transcription; no aggregate is computed
    and none would be acceptable (``CLAUDE.md`` -- core never aggregates, and
    a median over regions would invent a factor the WB did not publish).
    Region keying is offered but is not the default because
    ``crop_production`` carries NO region level today: the framework joins
    only ``v`` (``_join_v_from_sample``), and ``cluster_features.Region`` is
    an un-harmonised STRING (21 spellings for 11 regions cross-wave; see
    ``Ethiopia/_/CONTENTS.org``), not the numeric ``saq01`` code this table
    keys on.  Measured cost of the national default (2026-09-09): of the §9
    harvest rows the table can serve at all, the share landing on a
    ``(j, u)`` whose factor actually VARIES by region is 10.2% (2013-14),
    45.6% (2015-16), 38.3% (2018-19), 28.7% (2021-22) -- material, not
    negligible.  The clean fix is upstream: ``sect9_ph`` carries ``saq01`` on
    100% of rows in every wave, so a wave-script change could emit a native
    ``region`` level.  That is a `crop_production` schema change and is
    deliberately NOT done here (GH #852 is a read-time layer).

    **NOT EPAR's product.**  EPAR reshapes this file, synthesises unit 52
    from 51/53, ``fillin``s the crop x unit x region grid and then fills the
    holes from a per-``(unit, region)`` mean across crops
    (``EPAR_UW_Ethiopia_ESS_W5.do:776-797``, whose own comment calls that
    last step "a rough estimate ... when the crop code is unknown").  We read
    the RAW table rows only.  Everything EPAR adds after ``fillin`` is
    imputation, and this loader must not launder it into a "shipped" factor.
    """
    if waves is None:
        waves = list(CROP_CF_FILES)
    elif isinstance(waves, str):
        waves = [waves]
    else:
        waves = list(waves)

    missing = [w for w in waves if w not in CROP_CF_FILES]
    if missing:
        raise ValueError(
            f"Ethiopia ships no WB crop-conversion file for wave(s) {missing}; "
            f"the file exists only for {sorted(CROP_CF_FILES)}.  2011-12 (ESS1) "
            "has no Crop_CF sidecar at all and must NOT be given another wave's "
            "factors -- that wave stays on harvest_kg's other layers (GH #852).")

    frames = [_crop_cf_table(t) for t in waves]
    out = pd.concat(frames, ignore_index=True)

    out = out[out['_national']] if not region else out[~out['_national']]
    out = out.drop(columns=['_national', 'unit_cd'] + ([] if by_code else ['crop_code']))

    # A factor must be finite and > 0 to be a factor; and a row with no crop
    # label or no unit label has no key.  Dropping these is not a judgement
    # call -- an unusable value cannot serve a row either way.
    out['KgFactor'] = pd.to_numeric(out['KgFactor'], errors='coerce')
    out = out[np.isfinite(out['KgFactor']) & (out['KgFactor'] > 0)]
    out = out.dropna(subset=['j', 'u'])

    idx = (['t', 'j'] + ([CROP_CODE_COLUMN] if by_code else []) + ['u']
           + (['region'] if region else []))
    if by_code:
        out[CROP_CODE_COLUMN] = out[CROP_CODE_COLUMN].astype('Int64')
    if not region:
        out = out.drop(columns=['region'])
    # Two distinct WB codes can decode to the same canonical (j, u) -- an
    # EXACT repeat is lossless and dropped; a genuine disagreement is a real
    # ambiguity and is raised, never reduced.
    out = out.drop_duplicates(subset=idx + ['KgFactor', 'Source'])
    dup = out.duplicated(subset=idx, keep=False)
    if dup.any() and by_code:
        # Keyed on the code, a repeat would be two unit codes of one crop that
        # decode to one unit label with different factors: not a known case
        # (measured 2026-12-21: none), so it is refused, never resolved.
        raise ValueError(
            f"Ethiopia crop_conversion_factors: {int(dup.sum())} rows share a "
            f"{idx} key with different factors: "
            f"{out.loc[dup, idx + ['KgFactor']].head(6).to_dict('records')}")
    if dup.any():
        # A DECODE collision, not a WB defect: two distinct WB crop codes
        # carry different factors and our own `harmonize_crop` folds them
        # onto one Preferred Label.  Measured 2026-09-09, the whole set is
        # KALE (56) and SPINACH (69) -> 'Leafy Greens' on the Esir units:
        # 2 rows in 2013-14 and 6 in each of 2015-16 / 2018-19 / 2021-22.
        # We DROP those keys rather than pick or average, and say so.  On
        # this (t, j, u) table the label is all there is to choose on, and it
        # names both crops.  Averaging would be the grain collapse `CLAUDE.md`
        # forbids; picking one would be a `groupby().first()` with a nicer
        # name.  The rows simply fall through to harvest_kg's other layers.
        # The default table (by_code=True) keys on the crop code that
        # `crop_production` serves since GH #2133, and has no such key.
        lost = out.loc[dup, idx].drop_duplicates()
        warnings.warn(
            f"Ethiopia crop_conversion_factors: DROPPED {len(lost)} key(s) "
            f"({int(dup.sum())} rows of {len(out)}) that DISAGREE on "
            f"{idx} after decoding -- distinct WB crop codes that "
            "harmonize_crop folds onto one Preferred Label (KALE 56 and "
            "SPINACH 69 -> 'Leafy Greens' is the whole known set).  Neither "
            "factor is served: this table (by_code=False) has only the label "
            "to choose on, and this loader never averages two factors.  The "
            "default, by_code=True, keys on crop_production's crop_code column "
            "and keeps both (GH #2133).  Keys: "
            f"{sorted(map(tuple, lost.to_numpy()))[:6]}",
            UserWarning, stacklevel=2)
        out = out[~dup]
    return out.set_index(idx)[['KgFactor', 'Source']].sort_index()


class Sect12SaleWarning(UserWarning):
    """ESS §12 (tree/fruit/vegetable/root crop) sale lines that were read
    but NOT attached to a ``crop_production`` row (GH #820).

    Raised at BUILD time, inside the wave script's ``make`` subprocess, so a
    warm read of the cached table never shows it (the framework has no
    stamp-and-replay for a country warning).  The durable record of its
    counts is ``Ethiopia/_/CONTENTS.org``, "§12 wired as a second sale
    source"; re-derive them with a cold build (``LSMS_NO_CACHE=1`` is soft
    for script-path waves -- clear the Ethiopia cache instead)."""


class Sect9RepeatRecordWarning(UserWarning):
    """§9 records dropped because they repeat an earlier record in every
    column of the file (GH #1461; W2 only, 605 records).

    Raised at BUILD time, like :class:`Sect12SaleWarning`, so a warm read does
    not show it.  The durable record is ``Ethiopia/_/CONTENTS.org``."""


class Sect12HarvestWarning(Sect12SaleWarning):
    """W1 §12 lines and the Q3 harvest row each one does or does not get
    (GH #1570): one count per class of :data:`SECT12_HARVEST_CLASSES`.

    The same mechanism as :class:`Sect12SaleWarning`, of which it is a
    subclass: raised at BUILD time in the wave script's ``make`` subprocess,
    so a warm read never shows it; the durable record is
    ``Ethiopia/_/CONTENTS.org``, "W1 §12 Q3 harvest rows (GH #1570)"."""


#: The registry key stamped on ``crop_production.Derivation`` for every row
#: whose ``Quantity_sold`` / ``Value_sold`` came from §12 (GH #820).  Entry:
#: ``Ethiopia/_/derivations.yml``.  What is derived is the WINDOW: §12 Q6-Q8
#: are sales of the crop collected in the last completed production period
#: (or the last 12 months), served on a season-harvest row beside §11's
#: season sales.
SECT12_SALE_DERIVATION = 'Ethiopia::crop_production::sect12-sale-period'

#: The waves that ship §12 (sect12_ph), its file, and the household id the
#: wave's crop_production emits as ``i`` (household_id2 in W2/W3, which is
#: what matches sample().i -- see CONTENTS.org "Household id emitted as i").
SECT12_FILES = {
    '2011-12': ('sect12_ph_w1.dta', 'household_id'),
    '2013-14': ('sect12_ph_w2.dta', 'household_id2'),
    '2015-16': ('sect12_ph_w3.dta', 'household_id2'),
}

#: §12's original variables, as they are spelled in each wave's file: keys,
#: the production period (Q2: EC year / month, begin and end), the harvest
#: (Q3; W3 adds a unit), and the disposition (Q6 sold?, Q7 quantity sold --
#: W3 adds its unit ph_s12q0b --, Q8 value sold).
SECT12_RAW_VARIABLES = {
    '2011-12': ['holder_id', 'crop_code', 'ph_s12q02_a', 'ph_s12q02_b',
                'ph_s12q02_c', 'ph_s12q02_d', 'ph_s12q03', 'ph_s12q06',
                'ph_s12q07', 'ph_s12q08'],
    '2013-14': ['holder_id', 'crop_code', 'ph_s12q02_a', 'ph_s12q02_b',
                'ph_s12q02_c', 'ph_s12q02_d', 'ph_s12q03', 'ph_s12q06',
                'ph_s12q07', 'ph_s12q08'],
    '2015-16': ['holder_id', 'crop_code', 'ph_s12q02_a', 'ph_s12q02_b',
                'ph_s12q02_c', 'ph_s12q02_d', 'ph_s12q03_a', 'ph_s12q03_b',
                'ph_s12q06', 'ph_s12q07', 'ph_s12q0b', 'ph_s12q08'],
}


def derive_sect12_sale(sold_flag, quantity_sold, value_sold):
    """§12 Q6/Q7/Q8 -> the ``Quantity_sold`` / ``Value_sold`` it serves (GH #820).

    THE IDENTITY, plus the one reading §11 also makes: Q6 == 2 ("NO", skip to
    Q10a) with Q7 and Q8 both blank is a sale of 0.  A positive Q7 or Q8 next
    to a "No" is returned exactly as reported (the §11 path used to overwrite
    it with 0; since GH #1253 both read it through :func:`_no_sale_reading`).
    Everything else is returned unchanged.

    The derivation registered for it
    (``Ethiopia::crop_production::sect12-sale-period``) is about the WINDOW,
    not the arithmetic: the numbers are §12's answers, but §12 asks about
    the crop collected in the last completed production period (Q2; "IF
    THERE IS NO PARTICULAR PRODUCTION PERIOD, USE THE LAST 12 MONTHS"), and
    the row they are served on is a season-harvest row beside §11's season
    sales -- CLAUDE.md "Derived Values", "a value served under a name
    implying a different window -- the function is the identity and the
    registry is the point".  No options, by rule.

    Returns a DataFrame with columns ``Quantity_sold`` and ``Value_sold``
    (Float64), aligned with the inputs.
    """
    q, v = _no_sale_reading(sold_flag, quantity_sold, value_sold)
    return pd.DataFrame({'Quantity_sold': q, 'Value_sold': v})


def _no_sale_reading(sold_flag, quantity_sold, value_sold):
    """The ESS reading of a "did you sell?" = No (code 2) line, shared by §11
    and §12 (GH #820 / #1253).

    A "No" skips the quantity and value questions, so on a "No" line whose
    quantity and value are both blank or zero, a BLANK cell is a sale of 0.
    That is the only cell this changes: a value recorded beside the "No"
    (positive, or an explicit 0) is returned exactly as reported -- the "No"
    is never used to overwrite an answer -- and where the line records a
    positive quantity or value, its other blank cell is left blank (the
    answers contradict the flag; nothing is read into the gap).  A missing
    flag zeroes nothing: only a positive "No" is a zero (the #1250 rule).
    Returns ``(quantity_sold, value_sold)`` as Float64 Series on the flag's
    positional index.
    """
    flag = pd.to_numeric(pd.Series(sold_flag), errors='coerce').astype('Int64')
    q = pd.to_numeric(pd.Series(quantity_sold), errors='coerce').astype('Float64')
    v = pd.to_numeric(pd.Series(value_sold), errors='coerce').astype('Float64')
    q.index = flag.index
    v.index = flag.index
    no = (flag == 2).fillna(False)
    pos = ((q > 0) | (v > 0)).fillna(False)
    zero = no & ~pos
    q = q.mask(zero & q.isna(), 0.0)
    v = v.mask(zero & v.isna(), 0.0)
    return q, v


# GH #1959 (ruling A3, 2026-12-21, "unit facts only"): four constructions of
# W1-W3 sale and harvest cells, each a REGISTERED derivation
# (``Ethiopia/_/derivations.yml``), each stamped on exactly the rows whose
# served number it changed.
#: W1 §9 harvest and W1/W2 §11 sale: KILOS plus GRAMS / 1000.
KILOS_PLUS_GRAMS = 'Ethiopia::crop_production::kilos-plus-grams'
#: W1 §11 sale value: BIRR plus BIRR DECIMAL / 100.
BIRR_PLUS_DECIMAL = 'Ethiopia::crop_production::birr-plus-decimal'
#: The one served §9 row of a holder-crop whose sale quantity is in a unit other
#: than the row's ``u``: the quantity, in ``Unit_sold`` (its value as recorded,
#: a blank included).
SALE_QUANTITY_IN_SALE_UNIT = 'Ethiopia::crop_production::sale-quantity-in-sale-unit'
#: A §12 line with Q7 = 0 recorded beside a positive Q8: 0 kg sold.
SECT12_Q7_ZERO_SOLD = 'Ethiopia::crop_production::sect12-q7-zero-sold'


def _whole_plus_part(whole, part, per, *, blank_whole_is_zero):
    """``whole + part / per`` where ``part`` is positive; ``whole`` as recorded
    elsewhere (GH #1959).  Where ``whole`` is blank beside a positive ``part``:
    ``part / per`` if ``blank_whole_is_zero`` (KILOS beside GRAMS, the
    maintainer's ruling of 2026-12-21: a sub-kilo quantity), else blank (BIRR
    beside its DECIMAL, not ruled).  A blank ``whole`` beside a blank or zero
    ``part`` stays blank either way.  Returns ``(value Float64 Series on a
    RangeIndex, used ndarray[bool])``."""
    w = pd.to_numeric(pd.Series(whole).reset_index(drop=True), errors='coerce').astype('Float64')
    p = pd.to_numeric(pd.Series(part).reset_index(drop=True), errors='coerce').astype('Float64')
    used = (p.gt(0) & (w.notna() | bool(blank_whole_is_zero))).fillna(False).to_numpy(dtype=bool)
    out = w.copy()
    out[used] = w[used].fillna(0) + p[used] / per
    return out, used


def derive_kilos_plus_grams(kilos, grams):
    """KILOS + GRAMS / 1000, the W1 §9 harvest (``ph_s9q12_a`` / ``_b``) and
    the W1 and W2 §11 sale (``ph_s11q03_a`` / ``_b``) (GH #1959).

    The questionnaire records each as two boxes, KILOS and GRAMS, and the
    released gram columns hold whole numbers below 1,000 (W1 §9 max 970, W1
    §11 970, W2 §11 990).  Where GRAMS is positive the served kilograms are
    KILOS + GRAMS / 1000, a blank KILOS read as 0 (W1 §9 12 lines and W2 §11 3
    carry grams beside a blank KILOS, 3.385 kg: a sub-kilo quantity, by the
    maintainer's ruling of 2026-12-21); elsewhere KILOS as recorded, so both
    boxes blank stays blank.  W3's ``ph_s11q03_b`` is a UNIT selector, not
    grams: never passed here.  Returns a Float64 Series, positional.  No
    options, by rule.
    """
    return _whole_plus_part(kilos, grams, 1000.0, blank_whole_is_zero=True)[0]


def derive_birr_plus_decimal(birr, decimal):
    """BIRR + BIRR DECIMAL / 100, the W1 §11 sale value (``ph_s11q04_a`` /
    ``_b``) (GH #1959).

    Read as hundredths of a Birr (cents).  The released decimal holds whole
    numbers 1-94; 184 of its 242 positive answers are 1, which as hundredths
    is 0.01 Birr.  The range does not establish the denominator, so this is a
    modelling choice (ruling A3).  A blank BIRR stays blank (3 lines carry a
    decimal beside one; the 2026-12-21 ruling that reads a blank KILOS beside
    GRAMS as 0 names grams only).  Returns a Float64 Series, positional.
    """
    return _whole_plus_part(birr, decimal, 100.0, blank_whole_is_zero=False)[0]


def derive_sale_quantity_in_sale_unit(quantity_sold, sale_quantity, sale_unit):
    """The sale quantity on the one served §9 row of a holder-crop whose sale was
    recorded in a unit other than the row's harvest ``u`` (GH #1959 (c)).

    ``quantity_sold`` is the row's cell after the unit-matched attach;
    ``sale_quantity`` / ``sale_unit`` the holder-crop sale's quantity and unit
    where it has ONE unit (the Farm-level reading,
    :func:`derive_hh_crop_sale_attachment`), all row for row, on the rows the
    sale is attached to.  A row with no quantity and a sale quantity in one
    recorded unit gets that quantity, and ``Unit_sold`` says the unit, as a
    Farm-level row's does.  Nothing is converted.  The row's sale VALUE does
    not enter: a recorded value rides beside the quantity, and a blank one stays
    blank (ruling A3, 2026-12-21, and the 2026-12-21 ruling on a sale with no
    value).  Returns a DataFrame (positional): ``Quantity_sold`` (Float64),
    ``Unit_sold`` (string, NA where not filled) and ``filled`` (bool).
    """
    q = pd.to_numeric(pd.Series(quantity_sold).reset_index(drop=True), errors='coerce').astype('Float64')
    sq = pd.to_numeric(pd.Series(sale_quantity).reset_index(drop=True), errors='coerce').astype('Float64')
    su = pd.Series(sale_unit).reset_index(drop=True).astype('string')
    fill = (q.isna() & sq.notna() & su.notna()).fillna(False).to_numpy(dtype=bool)
    return pd.DataFrame({'Quantity_sold': q.mask(fill, sq),
                         'Unit_sold': su.where(fill, pd.NA),
                         'filled': fill})


def derive_sect12_q7_zero_sold(quantity_sold, value_sold):
    """True on a §12 line whose Q7 (quantity sold, KG) is a recorded 0 beside a
    positive Q8 (value sold) (GH #1959 (d)): served as 0 kg sold, in ``Kg``.

    ``quantity_sold`` / ``value_sold`` are :func:`derive_sect12_sale`'s, which
    leaves a recorded answer as recorded (it zeroes only a blank beside a No
    with nothing positive), so a 0 here beside a positive value is a recorded
    0.  W1 2 lines, W2 2, W3 none.  Such a line is a sale by its value; the
    stated 0 is what was answered.  Returns ndarray[bool], positional.
    """
    q = pd.to_numeric(pd.Series(quantity_sold).reset_index(drop=True), errors='coerce')
    v = pd.to_numeric(pd.Series(value_sold).reset_index(drop=True), errors='coerce')
    return ((q == 0) & (v > 0)).fillna(False).to_numpy(dtype=bool)


def inputs_sect12_sale(wave):
    """The raw §12 answers behind the ``sect12-sale-period`` rows (GH #820).

    Re-reads ``sect12_ph_w{N}.dta`` through ``get_dataframe`` (codes, not
    labels) and returns EVERY line, unfiltered, indexed ``(t, i, j)`` --
    ``i`` the wave-native household id the wave's ``crop_production`` emits
    (``derivation_inputs`` walks it through ``updated_ids`` as the served
    table is walked), ``j`` the crop through the same ``harmonize_crop`` decode
    -- with the ORIGINAL variable names as columns
    (:data:`SECT12_RAW_VARIABLES`).  The input grain is (holder, crop), so
    ``holder_id`` is a column: a served row's holder is the prefix of its
    ``plot_id`` (``holder_parcel_field``).  Nothing is cached.
    """
    from lsms_library.paths import countries_root
    if wave not in SECT12_FILES:
        raise ValueError(
            f"ESS §12 (sect12_ph) ships only for {sorted(SECT12_FILES)}, not "
            f"{wave!r}: ESS4 / ESPS-5 fold the tree-crop module into §11.")
    fn, hh = SECT12_FILES[wave]
    path = countries_root() / 'Ethiopia' / wave / 'Data' / fn
    raw = get_dataframe(str(path), convert_categoricals=False)
    code = pd.to_numeric(raw['crop_code'], errors='coerce').astype('Int64')
    cols = SECT12_RAW_VARIABLES[wave]
    out = raw[cols].copy()
    out.index = pd.MultiIndex.from_arrays(
        [pd.Series(wave, index=raw.index).values,
         raw[hh].apply(format_id).values,
         code.map(_eth_crop_label_map_for_wave(wave)).astype('string').values],
        names=['t', 'i', 'j'])
    return out


#: The registry key stamped on ``crop_production.Derivation`` for every W4/W5
#: row whose crop the post-planting roster flags PERMANENT (GH #1256).  Entry:
#: ``Ethiopia/_/derivations.yml``.  What is derived is the WINDOW: the form puts a
#: permanent crop's harvest (§9 Q4/Q5) and sales (§11) on a fixed 12 months, March
#: 10, 2018 - March 9, 2019 (ESS4) or March 10, 2021 - March 9, 2022 (ESPS-5),
#: while the season rows beside it are this
#: agricultural season.  The W1-W3 analogue is SECT12_SALE_DERIVATION.
PERMANENT_CROP_WINDOW_DERIVATION = 'Ethiopia::crop_production::permanent-crop-12-month-window'

#: Waves whose §9 / §11 carry the permanent-crop window, the files and the
#: crop-code / flag variables (W5's §11 crop code is ``s11q01b``).
PERMANENT_WINDOW_SOURCES = {
    '2018-19': dict(s9='sect9_ph_w4.dta', s9_code='s9q00b', s4='sect4_pp_w4.dta',
                    s4_code='s4q01b', s11='sect11_ph_w4.dta', s11_code='s11q01'),
    '2021-22': dict(s9='sect9_ph_w5.dta', s9_code='s9q00b', s4='sect4_pp_w5.dta',
                    s4_code='s4q01b', s11='sect11_ph_w5.dta', s11_code='s11q01b'),
}

#: The original variables behind the window rows: §9 harvest (Q4 harvested?,
#: Q5 quantity + unit, Q8 harvest months), the §4 permanent / tree flag
#: (Q15), and §11's permanent-crop block (Q2 last completed production
#: period, Q3 harvest in the last 12 months, Q4 trees) and sales (Q7 sold?,
#: Q11 quantity + unit, Q12 value).
PERMANENT_WINDOW_S9_VARIABLES = ['holder_id', 'parcel_id', 'field_id', 's9q00b', 's9q04',
                                 's9q05a', 's9q05b', 's9q08a', 's9q08b']
PERMANENT_WINDOW_S11_VARIABLES = ['holder_id', 's11q02a1', 's11q02a2', 's11q02b1', 's11q02b2',
                                  's11q03a1', 's11q03a2', 's11q04', 's11q07', 's11q11a',
                                  's11q11b', 's11q12']


def derive_permanent_crop_window(quantity, quantity_sold, value_sold):
    """W4/W5 permanent-crop rows -> the ``Quantity`` / ``Quantity_sold`` /
    ``Value_sold`` they serve (GH #1256): THE IDENTITY.

    The numbers are served exactly as ``crop_production`` serves every row
    (§9 Q5 for ``Quantity``; §11 Q11 / Q12 through the §11 sale rule for the
    sale columns).  What the registered derivation
    (``Ethiopia::crop_production::permanent-crop-12-month-window``) records is
    the WINDOW: for a permanent crop the ESS4 post-harvest questionnaire asks
    for the crop "harvested between March 10, 2018 to March 9, 2019" (§9 Q4;
    §11 Q1's header; ESPS-5: March 10, 2021 to March 9, 2022), a
    fixed 12 months, while every other row beside it is this agricultural season -- CLAUDE.md "Derived Values": "a value served
    under a name implying a different window -- the function is the identity
    and the registry is the point".  No options, by rule; the build does not
    call it, because there is nothing to compute.
    """
    return pd.DataFrame({'Quantity': quantity, 'Quantity_sold': quantity_sold,
                         'Value_sold': value_sold})


def inputs_permanent_crop_window(wave):
    """The raw answers behind the ``permanent-crop-12-month-window`` rows (GH #1256).

    One long frame indexed ``(t, i, j)`` (``i`` the wave-native
    ``household_id``; ``j`` through :func:`_eth_crop_label_map_for_wave`), with
    a ``module`` column naming the source of each line and the ORIGINAL
    variable names as columns:

    * ``sect9_ph`` -- EVERY §9 harvest row (plot-crop grain;
      :data:`PERMANENT_WINDOW_S9_VARIABLES`) with the §4 roster's ``s4q15``
      joined on (holder, parcel, field, crop) -- the flag the stamp reads (an
      ambiguous key, whose §4 lines disagree, carries <NA>);
    * ``sect11_ph`` -- EVERY §11 line (holder-crop grain;
      :data:`PERMANENT_WINDOW_S11_VARIABLES`), whose sales the build attaches
      to a crop's single §9 line (the SALES GRAIN CAVEAT).

    A served row's §9 line is found by ``(t, i, j)`` plus its ``plot_id``
    (``holder_parcel_field``); its §11 lines by ``(t, i, j)`` plus the
    holder.  Nothing is cached.
    """
    from lsms_library.paths import countries_root
    if wave not in PERMANENT_WINDOW_SOURCES:
        raise ValueError(
            f"the permanent-crop 12-month window is an ESS4 / ESPS-5 §9/§11 "
            f"design ({sorted(PERMANENT_WINDOW_SOURCES)}), not {wave!r}; W1-W3 "
            f"put permanent crops in §12 (sect12-sale-period).")
    src = PERMANENT_WINDOW_SOURCES[wave]
    d = countries_root() / 'Ethiopia' / wave / 'Data'
    cmap = _eth_crop_label_map_for_wave(wave)
    s9 = get_dataframe(str(d / src['s9']), convert_categoricals=False)
    s4 = get_dataframe(str(d / src['s4']), convert_categoricals=False)
    s11 = get_dataframe(str(d / src['s11']), convert_categoricals=False)

    def _key(df, code):
        return pd.DataFrame({
            '_k': (df['holder_id'].apply(format_id).astype(str) + '_'
                   + df['parcel_id'].apply(format_id).astype(str) + '_'
                   + df['field_id'].apply(format_id).astype(str)).values,
            '_c': pd.to_numeric(df[code], errors='coerce').astype('Int64').values})

    k4 = _key(s4, src['s4_code'])
    k4['s4q15'] = pd.to_numeric(s4['s4q15'], errors='coerce').astype('Int64').values
    k4 = k4.dropna(subset=['_c'])
    agree = k4.groupby(['_k', '_c'])['s4q15'].nunique(dropna=False) == 1
    flag = (k4.drop_duplicates(['_k', '_c']).set_index(['_k', '_c'])['s4q15']
              .where(agree))
    k9 = _key(s9, src['s9_code'])
    a = s9[PERMANENT_WINDOW_S9_VARIABLES].copy()
    a['s4q15'] = pd.MultiIndex.from_frame(k9).map(flag.to_dict()).values
    a['s4q15'] = pd.to_numeric(a['s4q15'], errors='coerce').astype('Int64')
    a.insert(0, 'module', 'sect9_ph')
    a.index = pd.MultiIndex.from_arrays(
        [pd.Series(wave, index=s9.index).values,
         s9['household_id'].apply(format_id).values,
         k9['_c'].map(cmap).astype('string').values], names=['t', 'i', 'j'])

    b = s11[PERMANENT_WINDOW_S11_VARIABLES].copy()
    b[src['s11_code']] = s11[src['s11_code']].values
    b.insert(0, 'module', 'sect11_ph')
    c11 = pd.to_numeric(s11[src['s11_code']], errors='coerce').astype('Int64')
    b.index = pd.MultiIndex.from_arrays(
        [pd.Series(wave, index=s11.index).values,
         s11['household_id'].apply(format_id).values,
         c11.map(cmap).astype('string').values], names=['t', 'i', 'j'])
    return pd.concat([a, b])


#: The keys of a household-crop sale (GH #1457).  Entries: ``_/derivations.yml``.
HH_CROP_SALE_SINGLE_ROW = 'Ethiopia::crop_production::hh-crop-sale-single-row'
HH_CROP_SALE_SUMMED = 'Ethiopia::crop_production::hh-crop-sale-records-summed'
HH_CROP_SALE_TWO_UNITS = 'Ethiopia::crop_production::hh-crop-sale-two-units'

#: `plot_id` of a sale the survey does not resolve to a plot.  STRUCTURAL, the
#: canonical sentinel (lsms_library/data_info.yml, `plot_id:`).
FARM_LEVEL = 'Farm-level'


def _is_sale(frame):
    """A sale is a line with a positive sold quantity or a positive sale value."""
    return (pd.to_numeric(frame['Quantity_sold'], errors='coerce').astype('float64').gt(0)
            | pd.to_numeric(frame['Value_sold'], errors='coerce').astype('float64').gt(0))


def derive_hh_crop_sale_attachment(lines, nlines):
    """One row per (household, holder, crop) with a sale, and where it goes.

    ``lines`` holds one row per §11 or §12 sale line that IS a sale: ``_hh``,
    ``_holder``, ``_code``, ``_sunit``, ``Quantity_sold``, ``Value_sold``.  ``nlines``
    is :func:`_s9_lines_per_holder_crop`.  Returns the sale's amounts with:

    * ``attached``: exactly one §9 line of the (holder, crop).  Its row holds the sale,
      keyed :data:`HH_CROP_SALE_SINGLE_ROW`.  Otherwise, two or more lines or none, the
      sale has ONE row of its own, on ``plot_id = 'Farm-level'``, unsplit.
    * ``Value_sold``: summed over the lines: Birr add.  ``sum(min_count=1)``.
    * ``Quantity_sold`` / ``Unit_sold``: summed within one unit.  Two units leave both NA
      (Nigeria's ruling B on GH #843): no sum across units is served, and the lines stay in
      ``derivation_inputs``.
    * ``Derivation``: :data:`HH_CROP_SALE_SINGLE_ROW` where attached, joined with
      :data:`HH_CROP_SALE_SUMMED` where 2+ lines in one unit were summed or
      :data:`HH_CROP_SALE_TWO_UNITS` where they span units.  ``derivations.MULTI_SEP``, sorted.

    Optional boolean line columns (GH #1959): ``_grams`` (the quantity read GRAMS,
    :func:`derive_kilos_plus_grams`) and ``_decimal`` (the value read BIRR DECIMAL,
    :func:`derive_birr_plus_decimal`) add :data:`KILOS_PLUS_GRAMS` /
    :data:`BIRR_PLUS_DECIMAL` to the group's ``Derivation`` where its quantity /
    value is served; ``_zero_stated`` (:func:`derive_sect12_q7_zero_sold`) makes
    a recorded 0 a stated quantity, so the group serves 0 in its unit and carries
    :data:`SECT12_Q7_ZERO_SOLD`.
    """
    from lsms_library.derivations import union_keys
    keys = ['_hh', '_holder', '_code']
    grouped = lines.groupby(keys, sort=True)
    out = pd.DataFrame({'n_records': grouped.size()})
    out['Value_sold'] = grouped['Value_sold'].sum(min_count=1)
    zero = (lines['_zero_stated'].fillna(False).to_numpy(dtype=bool)
            if '_zero_stated' in lines.columns else np.zeros(len(lines), dtype=bool))
    qpos = pd.to_numeric(lines['Quantity_sold'], errors='coerce').astype('float64').gt(0).to_numpy()
    stated = lines[(qpos | zero) & lines['_sunit'].notna().to_numpy()].groupby(keys)
    n_units = stated['_sunit'].nunique().reindex(out.index, fill_value=0)
    out['Quantity_sold'] = stated['Quantity_sold'].sum(min_count=1).reindex(out.index).where(n_units == 1)
    out['Unit_sold'] = stated['_sunit'].first().reindex(out.index).astype('string').where(n_units == 1)
    parts = []
    for col, key, served in (('_grams', KILOS_PLUS_GRAMS, 'Quantity_sold'),
                             ('_decimal', BIRR_PLUS_DECIMAL, 'Value_sold'),
                             ('_zero_stated', SECT12_Q7_ZERO_SOLD, 'Quantity_sold')):
        if col in lines.columns:
            used = lines.assign(_u=lines[col].fillna(False).astype(bool)).groupby(keys)['_u'].any()
            on = used.reindex(out.index, fill_value=False).to_numpy(dtype=bool) & out[served].notna().to_numpy()
            parts.append((key, on))
    out = out.reset_index()
    holder_lines = nlines.astype({'_holder': 'string'})
    out = out.astype({'_holder': 'string'}).merge(holder_lines, on=['_holder', '_code'], how='left')
    out['_nlines'] = out['_nlines'].fillna(0)
    out['attached'] = out['_nlines'].eq(1)
    n_units = n_units.reset_index(drop=True)
    picks = zip(out['attached'], (out['n_records'] > 1) & (n_units <= 1), n_units > 1)
    out['Derivation'] = pd.array(
        [union_keys(k for k, on in zip((HH_CROP_SALE_SINGLE_ROW, HH_CROP_SALE_SUMMED,
                                        HH_CROP_SALE_TWO_UNITS), pick) if on)
         for pick in picks], dtype='string')
    if parts:
        have = out['Derivation'].astype('string')
        out['Derivation'] = pd.array(
            [union_keys([a] + [k for k, on in parts if on[n]]) if any(on[n] for _, on in parts) else a
             for n, a in enumerate(have)], dtype='string')
    return out


def _stamp_unit_facts(out):
    """Stamp the GH #1959 keys on the §9 rows whose served number they made, and
    drop the private flags (``_k_grams``, ``_k_fill``, ``_k_zero``, ``_fill_unit``).
    The §11 sale's own component keys ride in on its attachment key already
    (:func:`derive_hh_crop_sale_attachment`)."""
    from lsms_library.derivations import union_keys
    flags = []
    if '_k_grams' in out.columns:
        flags.append((KILOS_PLUS_GRAMS, out['_k_grams'].to_numpy(dtype=bool)
                      & out['Quantity'].notna().to_numpy()))
    if '_k_fill' in out.columns:
        flags.append((SALE_QUANTITY_IN_SALE_UNIT, out['_k_fill'].to_numpy(dtype=bool)))
    if '_k_zero' in out.columns:
        flags.append((SECT12_Q7_ZERO_SOLD, out['_k_zero'].to_numpy(dtype=bool)))
    if flags and any(on.any() for _, on in flags):
        have = (out['Derivation'].astype('string') if 'Derivation' in out.columns
                else pd.Series(pd.NA, index=out.index, dtype='string')).to_numpy(dtype=object)
        out = out.copy()
        out['Derivation'] = pd.array(
            [union_keys([a] + [k for k, on in flags if on[n]]) if any(on[n] for _, on in flags) else a
             for n, a in enumerate(have)], dtype='string')
    return out.drop(columns=[col for col in ('_k_grams', '_k_fill', '_k_zero', '_fill_unit')
                             if col in out.columns])


def _farm_level_rows(t, placed, module, crop_map, perennial_codes, U_UNKNOWN,
                     permanent=None, derivation=None):
    """The Farm-level rows of a sale's ``placed`` frame, one per unattached record.

    ``module`` ('s11' or 's12') and the record's holder and code name it, because one
    household can hold two holders who each sold the crop (W1-W5: 11 / 28 / 35 / 6 / 11
    such pairs).  ``u`` describes a harvest, which this row does not have, so it is the
    missing-unit sentinel; the sale's unit is in ``Unit_sold``.  ``permanent`` (W4/W5) is
    the §4 flag per (holder, crop); ``derivation`` is §12's window key.
    """
    from lsms_library.derivations import union_keys
    row = placed[~placed['attached']].copy()
    code = row['_code'].astype('Int64')
    labels = code.map(crop_map).astype('string')
    out = pd.DataFrame({
        't': t, 'i': row['_hh'].astype(str).values, 'plot_id': FARM_LEVEL,
        '_holder': row['_holder'].values, '_code': code.values,
        # A code the table does not carry passes through as itself (data_info.yml, `j`).
        'j': labels.where(labels.notna(), code.astype('string')).values,
        'Quantity': pd.Series(pd.NA, index=row.index, dtype='Float64').values,
        'production_obs': (f'reported:{module}:' + row['_holder'].astype('string') + ':'
                           + code.astype('string')).values,
        'u': U_UNKNOWN,
        'harvest_month': pd.Series(pd.NA, index=row.index, dtype='Int64').values,
        'intercropped': pd.Series(pd.NA, index=row.index, dtype='boolean').values,
        'perennial': code.map(lambda x: int(x) in perennial_codes).astype('boolean').values,
        'planting_month': pd.Series(pd.NA, index=row.index, dtype='Int64').values,
        'Quantity_sold': row['Quantity_sold'].astype('Float64').values,
        'Value_sold': row['Value_sold'].astype('Float64').values,
        'Unit_sold': row['Unit_sold'].astype('string').values,
    })
    stamp = row['Derivation'].astype('string').values
    if derivation is not None:
        stamp = [union_keys((value, derivation)) for value in stamp]
    if permanent is not None:
        flagged = pd.MultiIndex.from_frame(row[['_holder', '_code']]).isin(permanent)
        stamp = [union_keys((value, PERMANENT_CROP_WINDOW_DERIVATION)) if on else value
                 for value, on in zip(stamp, flagged)]
    out['Derivation'] = pd.array(stamp, dtype='string')
    return out


#: Per wave, what the wave scripts read for a §11 sale and the §9 lines it is placed
#: against (they stay the source of truth; a test checks these names are in them).
_S11_RAW = {
    '2011-12': dict(s11='sect11_ph_w1.dta', hh='household_id', code='crop_code', flag='ph_s11q01',
                    qty='ph_s11q03_a', unit=None, value='ph_s11q04_a',
                    qty_grams='ph_s11q03_b', value_decimal='ph_s11q04_b',
                    s9='sect9_ph_w1.dta', s9_code='crop_code', s9_unit=None, s9_qty='ph_s9q12_a',
                    s9_qty_grams='ph_s9q12_b'),
    '2013-14': dict(s11='sect11_ph_w2.dta', hh='household_id2', code='crop_code', flag='ph_s11q01',
                    qty='ph_s11q03_a', unit=None, value='ph_s11q04',
                    qty_grams='ph_s11q03_b',
                    s9='sect9_ph_w2.dta', s9_code='crop_code', s9_unit='ph_s9q04_b', s9_qty='ph_s9q04_a'),
    '2015-16': dict(s11='sect11_ph_w3.dta', hh='household_id2', code='crop_code', flag='ph_s11q01',
                    qty='ph_s11q03_a', unit='ph_s11q03_b', value='ph_s11q04',
                    s9='sect9_ph_w3.dta', s9_code='crop_code', s9_unit='ph_s9q04_b', s9_qty='ph_s9q04_a'),
    '2018-19': dict(s11='sect11_ph_w4.dta', hh='household_id', code='s11q01', flag='s11q07',
                    qty='s11q11a', unit='s11q11b', value='s11q12',
                    s9='sect9_ph_w4.dta', s9_code='s9q00b', s9_unit='s9q05b', s9_qty='s9q05a'),
    '2021-22': dict(s11='sect11_ph_w5.dta', hh='household_id', code='s11q01b', flag='s11q07',
                    qty='s11q11a', unit='s11q11b', value='s11q12',
                    s9='sect9_ph_w5.dta', s9_code='s9q00b', s9_unit='s9q05b', s9_qty='s9q05a'),
}


def _inputs_hh_crop_sale(wave, key):
    """The raw §11 lines behind the rows carrying ``key``, at (t, i, j), under their
    own names.  One sale can be several lines, which is what a summed row is, and
    ``holder_id`` is a column: a Farm-level row's holder is in its ``production_obs``, a
    harvest row's in its ``plot_id``.  Re-reads the sources; nothing is cached."""
    from lsms_library.paths import countries_root
    if wave not in _S11_RAW:
        raise ValueError(f'{key} is on {sorted(_S11_RAW)}, not {wave!r}')
    spec = _S11_RAW[wave]
    data = countries_root() / 'Ethiopia' / wave / 'Data'
    raw = get_dataframe(str(data / spec['s11']), convert_categoricals=False)
    s9 = get_dataframe(str(data / spec['s9']), convert_categoricals=False)
    repeat = s9.duplicated(keep='first').to_numpy()
    s9 = s9[~repeat]
    # The build's own "served": a recorded unit (W1 fixes kilos) or quantity.
    if spec['s9_unit']:
        unit = get_dataframe(str(data / spec['s9']), convert_categoricals=True)[spec['s9_unit']][~repeat]
        unit = _clean_unit_label(pd.Series(unit.values, index=s9.index))
    else:
        unit = pd.Series('Kg', index=s9.index)
    nlines = _s9_lines_per_holder_crop(pd.DataFrame({
        '_holder': s9['holder_id'].apply(format_id).values,
        '_code': pd.to_numeric(s9[spec['s9_code']], errors='coerce').astype('Int64').values,
        'u': unit.values,
        'Quantity': pd.to_numeric(s9[spec['s9_qty']], errors='coerce').values}))
    qty, grams = _raw_whole_plus_part(raw, spec['qty'], spec.get('qty_grams'), 1000.0,
                                      blank_whole_is_zero=True)
    value, decimal = _raw_whole_plus_part(raw, spec['value'], spec.get('value_decimal'), 100.0,
                                          blank_whole_is_zero=False)
    lines = pd.DataFrame({
        '_hh': raw[spec['hh']].apply(format_id).astype('string').values,
        '_holder': raw['holder_id'].apply(format_id).astype('string').values,
        '_code': pd.to_numeric(raw[spec['code']], errors='coerce').astype('Int64').values,
        '_sunit': (raw[spec['unit']].astype('string').values if spec['unit'] else 'Kg'),
        # GH #1959: KILOS + GRAMS / 1000 and BIRR + DECIMAL / 100, as the build reads them.
        'Quantity_sold': qty.astype('float64').to_numpy(na_value=np.nan),
        'Value_sold': value.astype('float64').to_numpy(na_value=np.nan),
        '_grams': grams, '_decimal': decimal,
    }, index=raw.index).dropna(subset=['_holder', '_code'])
    lines = lines[_is_sale(lines).to_numpy()]
    placed = derive_hh_crop_sale_attachment(lines, nlines)
    carrying = placed[placed['Derivation'].str.contains(key, regex=False, na=False)]
    picked = lines.reset_index().merge(carrying[['_holder', '_code']].drop_duplicates(),
                                       on=['_holder', '_code'])['index']
    names = [n for n in ('holder_id', spec['code'], spec['flag'], spec['qty'], spec.get('qty_grams'),
                         spec['unit'], spec['value'], spec.get('value_decimal')) if n]
    out = raw.loc[picked, names].copy()
    crop_map = _eth_crop_label_map_for_wave(wave)
    out.index = pd.MultiIndex.from_arrays(
        [pd.Series(wave, index=out.index).values,
         raw.loc[picked, spec['hh']].apply(format_id).values,
         pd.to_numeric(raw.loc[picked, spec['code']], errors='coerce').astype('Int64')
           .map(crop_map).astype('string').values], names=['t', 'i', 'j'])
    return out


def inputs_hh_crop_sale_single_row(wave):
    """Registry ``inputs`` callable of ``hh-crop-sale-single-row``."""
    return _inputs_hh_crop_sale(wave, HH_CROP_SALE_SINGLE_ROW)


def inputs_hh_crop_sale_records_summed(wave):
    """Registry ``inputs`` callable of ``hh-crop-sale-records-summed``."""
    return _inputs_hh_crop_sale(wave, HH_CROP_SALE_SUMMED)


def inputs_hh_crop_sale_two_units(wave):
    """Registry ``inputs`` callable of ``hh-crop-sale-two-units``."""
    return _inputs_hh_crop_sale(wave, HH_CROP_SALE_TWO_UNITS)


def _raw_whole_plus_part(raw, whole, part, per, *, blank_whole_is_zero):
    """``raw[whole] + raw[part] / per`` by :func:`_whole_plus_part`, on ``raw``'s
    index; ``raw[whole]`` as read where ``part`` is None (GH #1959)."""
    if not part:
        w = pd.to_numeric(raw[whole], errors='coerce').astype('Float64')
        return w, np.zeros(len(raw), dtype=bool)
    value, used = _whole_plus_part(raw[whole], raw[part], per,
                                   blank_whole_is_zero=blank_whole_is_zero)
    value.index = raw.index
    return value, used


def _inputs_index(wave, raw, hh, code):
    """``(t, i, j)`` for raw lines: the wave-native household id and the crop's
    Preferred Label through the wave's ``harmonize_crop`` decode."""
    return pd.MultiIndex.from_arrays(
        [pd.Series(wave, index=raw.index).values,
         raw[hh].apply(format_id).values,
         pd.to_numeric(raw[code], errors='coerce').astype('Int64')
           .map(_eth_crop_label_map_for_wave(wave)).astype('string').values],
        names=['t', 'i', 'j'])


#: GH #1959 (a): wave -> [(section, file, household id, crop code, KILOS, GRAMS,
#: line keys)] read by ``kilos-plus-grams``.
_GRAMS_SOURCES = {
    '2011-12': [('s9', 'sect9_ph_w1.dta', 'household_id', 'crop_code', 'ph_s9q12_a', 'ph_s9q12_b',
                 ('holder_id', 'parcel_id', 'field_id')),
                ('s11', 'sect11_ph_w1.dta', 'household_id', 'crop_code', 'ph_s11q03_a', 'ph_s11q03_b',
                 ('holder_id', 'ph_s11q01'))],
    '2013-14': [('s11', 'sect11_ph_w2.dta', 'household_id2', 'crop_code', 'ph_s11q03_a', 'ph_s11q03_b',
                 ('holder_id', 'ph_s11q01'))],
}


def inputs_kilos_plus_grams(wave):
    """Registry ``inputs`` of ``kilos-plus-grams`` (GH #1959): every raw line whose
    served kilograms read its GRAMS -- GRAMS positive, a blank KILOS read as 0 --
    in W1 §9 (harvest) and W1 / W2 §11 (sale), under their own names, at
    ``(t, i, j)`` with a ``section`` column.  A W1 §9 line names its plot
    (``holder_id`` / ``parcel_id`` / ``field_id``: the served ``plot_id``); a §11
    line its ``holder_id`` (its sale sits on the holder-crop's one row, or on a
    Farm-level row).  Re-reads the sources; nothing is cached."""
    from lsms_library.paths import countries_root
    if wave not in _GRAMS_SOURCES:
        raise ValueError(f'kilos-plus-grams is on {sorted(_GRAMS_SOURCES)}, not {wave!r}')
    frames = []
    for section, fn, hh, code, kilos, grams, keys in _GRAMS_SOURCES[wave]:
        raw = get_dataframe(str(countries_root() / 'Ethiopia' / wave / 'Data' / fn),
                            convert_categoricals=False)
        if section == 's9':
            raw = raw[~raw.duplicated(keep='first').to_numpy()]
        _, used = _whole_plus_part(raw[kilos], raw[grams], 1000.0, blank_whole_is_zero=True)
        got = raw.loc[used, list(keys) + [code, kilos, grams]].copy()
        got.insert(0, 'section', section)
        got.index = _inputs_index(wave, raw.loc[used], hh, code)
        frames.append(got)
    return pd.concat(frames)


def inputs_birr_plus_decimal(wave):
    """Registry ``inputs`` of ``birr-plus-decimal`` (GH #1959): every W1 §11 line
    whose served value read its BIRR DECIMAL -- BIRR recorded and the decimal
    positive -- under its own names, at ``(t, i, j)``.  Re-reads the source."""
    from lsms_library.paths import countries_root
    if wave != '2011-12':
        raise ValueError(f'birr-plus-decimal is on 2011-12, not {wave!r}')
    raw = get_dataframe(str(countries_root() / 'Ethiopia' / wave / 'Data' / 'sect11_ph_w1.dta'),
                        convert_categoricals=False)
    _, used = _whole_plus_part(raw['ph_s11q04_a'], raw['ph_s11q04_b'], 100.0,
                               blank_whole_is_zero=False)
    got = raw.loc[used, ['holder_id', 'crop_code', 'ph_s11q01', 'ph_s11q04_a', 'ph_s11q04_b']].copy()
    got.index = _inputs_index(wave, raw.loc[used], 'household_id', 'crop_code')
    return got


#: GH #1959 (c): the sale-unit variable of each wave's §11 / §12 (None: kilograms
#: by the instrument).  §12 ships for W2 / W3 only (SECT12_FILES); W1's §9 is in Kg.
_SALE_UNIT_VARIABLES = {
    '2013-14': dict(s11=None, s12=None),
    '2015-16': dict(s11='ph_s11q03_b', s12='ph_s12q0b'),
    '2018-19': dict(s11='s11q11b', s12=None),
    '2021-22': dict(s11='s11q11b', s12=None),
}


def inputs_sale_quantity_in_sale_unit(wave):
    """Registry ``inputs`` of ``sale-quantity-in-sale-unit`` (GH #1959 (c)).

    The raw §11 lines (and W2 / W3 §12 lines, ``section`` says which) of every
    holder-crop that has exactly one served §9 line and some sale line holding a
    quantity (W2 §11: kilos plus grams, GH #1959 (a)) in a recorded unit other
    than that §9 line's harvest unit -- under their own names, at ``(t, i, j)``.
    The rows carrying the key are among these: the build fills only a row whose
    sale lines are in ONE unit and that holds no quantity in its own unit (its
    value as recorded, a blank included), and a 0 only where §12 records Q7 = 0
    beside a positive Q8, so this is a superset by those conditions (the
    ``inputs_sect12_sale`` precedent: the lines, unfiltered by what the row then
    holds).  Units are compared as the build compares them, decoded labels
    through :func:`_clean_unit_label`.  Re-reads the sources.
    """
    from lsms_library.paths import countries_root
    if wave not in _SALE_UNIT_VARIABLES:
        raise ValueError(f'sale-quantity-in-sale-unit is on {sorted(_SALE_UNIT_VARIABLES)}, '
                         f'not {wave!r}')
    spec = _S11_RAW[wave]
    data = countries_root() / 'Ethiopia' / wave / 'Data'
    s9 = get_dataframe(str(data / spec['s9']), convert_categoricals=False)
    repeat = s9.duplicated(keep='first').to_numpy()
    s9 = s9[~repeat]
    u9 = get_dataframe(str(data / spec['s9']), convert_categoricals=True)[spec['s9_unit']][~repeat]
    s9f = pd.DataFrame({
        '_holder': s9['holder_id'].apply(format_id).astype('string').values,
        '_code': pd.to_numeric(s9[spec['s9_code']], errors='coerce').astype('Int64').values,
        'u': _clean_unit_label(pd.Series(u9.values, index=s9.index)).astype('string').values,
        'Quantity': pd.to_numeric(s9[spec['s9_qty']], errors='coerce').values})
    s9f = s9f[_s9_line_is_served(s9f)]
    one = s9f.groupby(['_holder', '_code'], dropna=True)['u'].agg(['size', 'first'])
    one = one[one['size'] == 1]['first'].rename('_u9')
    frames = []
    units = _SALE_UNIT_VARIABLES[wave]
    grams = spec.get('qty_grams')
    sources = [('s11', spec['s11'], spec['hh'], spec['code'], spec['qty'], grams, units['s11'],
                ['holder_id', spec['code'], spec['flag'], spec['qty'], grams, units['s11'],
                 spec['value']])]
    if wave in SECT12_FILES:
        fn, hh = SECT12_FILES[wave]
        sources.append(('s12', fn, hh, 'crop_code', 'ph_s12q07', None, units['s12'],
                        ['holder_id', 'crop_code', 'ph_s12q06', 'ph_s12q07', units['s12'], 'ph_s12q08']))
    for section, fn, hh, code, qty, part, unit, names in sources:
        raw = get_dataframe(str(data / fn), convert_categoricals=False)
        if unit:
            lab = get_dataframe(str(data / fn), convert_categoricals=True)[unit]
            su = _clean_unit_label(pd.Series(lab.values, index=raw.index)).astype('string')
        else:
            su = pd.Series('Kg', index=raw.index, dtype='string')
        L = pd.DataFrame({
            '_holder': raw['holder_id'].apply(format_id).astype('string'),
            '_code': pd.to_numeric(raw[code], errors='coerce').astype('Int64'),
            '_su': su, '_q': _raw_whole_plus_part(raw, qty, part, 1000,
                                                  blank_whole_is_zero=True)[0]}, index=raw.index)
        stated = L[L['_q'].notna().to_numpy() & L['_su'].notna().to_numpy()]
        pairs = stated.merge(one.reset_index(), on=['_holder', '_code'], how='inner')
        pairs = pairs[(pairs['_u9'].astype('string').fillna('<NA>')
                       != pairs['_su'].astype('string')).to_numpy()]
        on = pd.MultiIndex.from_frame(L[['_holder', '_code']]).isin(
            pd.MultiIndex.from_frame(pairs[['_holder', '_code']]))
        got = raw.loc[on, [n for n in names if n]].copy()
        got.insert(0, 'section', section)
        got.index = _inputs_index(wave, raw.loc[on], hh, code)
        frames.append(got)
    return pd.concat(frames)


def inputs_sect12_q7_zero_sold(wave):
    """Registry ``inputs`` of ``sect12-q7-zero-sold`` (GH #1959 (d)): every §12 line
    with Q7 = 0 recorded beside a positive Q8, unfiltered, under its own names
    (:data:`SECT12_RAW_VARIABLES`), at ``(t, i, j)``.  Re-reads the source."""
    raw = inputs_sect12_sale(wave)
    q = pd.to_numeric(raw['ph_s12q07'], errors='coerce')
    v = pd.to_numeric(raw['ph_s12q08'], errors='coerce')
    return raw[((q == 0) & (v > 0)).fillna(False).to_numpy()]


def _none_lines():
    """An empty ``nlines``: a frame of sales already known to reach no §9 row."""
    return pd.DataFrame({'_holder': pd.Series(dtype='string'), '_code': pd.Series(dtype='Int64'),
                         '_nlines': pd.Series(dtype='int64')})


def _s9_line_is_served(out):
    """True on a §9 line a holder-crop sale can sit on: one that will be SERVED.

    The empty-row filter of :func:`crop_production_for_wave` removes a line with no
    unit, no quantity and no sale, so such a line does not count where the holder has
    another of that crop, and takes no sale there (GH #1457: 462 sales in W2-W5, whose
    one served row was passed over for a line the filter then removed).  A holder-crop
    with no such line keeps all of its lines: one alone takes its sale, which is what
    keeps that row (the 2026-10-23 ruling), and two or more mean a Farm-level row.
    A frame with neither column (a count over keys alone) counts every line.
    """
    if 'u' not in out.columns or 'Quantity' not in out.columns:
        return np.ones(len(out), dtype=bool)
    content = (out['u'].notna() | out['Quantity'].notna())
    keys = [out['_holder'].astype('string'), out['_code']]
    any_content = content.groupby(keys, dropna=False).transform('any')
    return (content | ~any_content).to_numpy(dtype=bool)


def _s9_lines_per_holder_crop(out):
    """§9 served lines per (holder, crop): ``_holder``, ``_code``, ``_nlines``.

    The denominator of the SALES GRAIN CAVEAT, for §11 and §12 alike.  It counts
    LINES, not plots (GH #1461): with ``production_obs`` both lines of a crop
    listed twice on one plot are served, so a plot count would put the holder's
    one sale on both rows.  It counts SERVED lines (:func:`_s9_line_is_served`,
    GH #1457).
    """
    return (out[_s9_line_is_served(out)].dropna(subset=['_code'])
               .groupby(['_holder', '_code']).size()
               .rename('_nlines').reset_index())


def _attach_sect12_sales(t, out, sale12, colmap, sale12_unit_labels=None,
                         sale=None):
    """Fill §9 rows' empty sale columns from ESS §12 (GH #820).

    ``out`` is the in-progress frame of :func:`crop_production_for_wave`,
    still carrying its private ``_holder`` / ``_code`` keys, AFTER the §11
    sale merge.  ``sale12`` is the raw ``sect12_ph_w{N}.dta`` (codes, not
    labels); ``colmap`` supplies ``holder_id`` plus ``s12_crop_code``,
    ``s12_sold_flag``, ``s12_qty`` and ``s12_value``.
    ``sale12_unit_labels`` is the §12 sale-unit column DECODED to its survey
    labels (W3 ``ph_s12q0b``), aligned row-for-row with ``sale12``; ``None``
    means the instrument fixes the unit at KG (W1/W2 Q7, "(KG)").  ``sale``
    is the raw §11 file, used only to find (holder, crop) collisions.

    Every §12 line lands in exactly ONE of these seven classes (the partition
    is asserted in :func:`_report_sect12_sales`), and every class but the last
    is COUNTED and warned (:class:`Sect12SaleWarning`), never silently
    dropped:

    1. *placeholder* -- no holder or no crop code (W1 ships 873 blank
       roster lines).  Nothing to key on.
    2. *repeated* -- the (holder, crop) is listed on more than one §12 line
       (W2/W3; the lines disagree, mostly on the production period).  Which
       line, or what sum, is the holder's sale is not something the survey
       says, so the pair is treated as AMBIGUOUS and attached nowhere --
       the Malawi "attach nothing and COUNT IT" rule (GH #854), not a sum.
    3. *collides with §11* -- the (holder, crop) is also in §11.  §11 is
       the module the table has always served, so it WINS and the §12 line
       is not used: every row §11 fills stays byte-identical.  The two
       modules are never summed (they may record the same sale twice).
    4. *no §9 row* -- no harvest row of that crop for that holder (the W1
       case: W1 §9 EXCLUDES tree/root crops).  Nothing to attach to.
    5. *several §9 plots* -- the SALES GRAIN CAVEAT: a holder-level sale is
       never split across §9 lines.  W1-W3's §9 holds one line per (plot,
       crop) (GH #1461), so its several lines are several plots.

       A line of class 4 or 5 that IS a sale has its own Farm-level row (GH #1457),
       from the report's private ``'_farm'`` frame, keyed like class 7 -- or, in W1,
       its §12 Q3 harvest row on its one §4 field (GH #1570, class ``served_sale``
       of :func:`_sect12_harvest_lines`).
    6. *attached, then dropped* -- the line attached to its plot, but every
       §9 row it attached to is then removed by the build's empty-row filter
       in :func:`crop_production_for_wave` (``u`` missing and nothing to
       serve).  Since the 2026-10-23 ruling that filter keeps any row with a
       ``Value_sold``, so a line that carries a sale value can no longer land
       here (asserted in :func:`_report_sect12_sales`); only a line that
       filled nothing (Q6 not No, Q7 and Q8 blank) can, on a row that is
       genuinely empty.  Counted there, after the filter.
    7. *attached and served* -- exactly one §9 line: ``Value_sold`` is
       filled, and ``Quantity_sold`` where the sale unit equals the row's
       harvest ``u`` (as for §11; a §12 sale with no recorded unit attaches
       no quantity, it is NOT assumed to be Kg).

    The values are :func:`derive_sect12_sale` of Q6/Q7/Q8 -- the identity,
    plus Q6 = No with Q7/Q8 blank read as 0 -- and every row whose sale
    columns it fills is stamped ``Derivation =`` :data:`SECT12_SALE_DERIVATION`
    (a REGISTERED derivation: §12 sells the last production period's crop,
    the row is a season row; ``Ethiopia/_/derivations.yml``).

    The pass only fills cells §11 left NaN (asserted), and the row count and
    row keys are asserted unchanged: §12 cannot add, drop or duplicate a
    §9 row.  Returns ``(out, report)``; the report carries a private
    ``'_attached'`` frame of the attached (holder, crop) pairs, which
    :func:`_report_sect12_sales` consumes, and a private ``'_farm'`` frame of the
    sales of classes 4 and 5.
    """
    c = colmap
    s = sale12
    n0 = len(out)
    keys0 = out[['i', 'plot_id', '_holder', '_code', 'u']].copy()

    code = pd.to_numeric(s[c['s12_crop_code']], errors='coerce').astype('Int64')
    holder = s[c['holder_id']].apply(format_id).astype('string')
    holder = holder.where(holder.str.strip().str.len() > 0, pd.NA)
    sold = derive_sect12_sale(s[c['s12_sold_flag']].values,
                              s[c['s12_qty']].values, s[c['s12_value']].values)
    flag = pd.to_numeric(s[c['s12_sold_flag']], errors='coerce').astype('Int64')
    if sale12_unit_labels is not None:
        sunit = _clean_unit_label(
            pd.Series(sale12_unit_labels.values, index=s.index)).astype('string')
    else:
        sunit = pd.Series('Kg', index=s.index, dtype='string')
    f = pd.DataFrame({
        '_hh': s[c['hhid']].apply(format_id).values,
        '_holder': holder.values, '_code': code.values, '_sunit': sunit.values,
        '_flag': flag.values,
        'Quantity_sold': sold['Quantity_sold'].values,
        'Value_sold': sold['Value_sold'].values,
        # GH #1959 (d): Q7 = 0 recorded beside a positive Q8 is 0 sold, stated.
        '_zero_stated': derive_sect12_q7_zero_sold(sold['Quantity_sold'], sold['Value_sold']),
    })

    rep = {'wave': t, 'read': _sect12_tally(f)}

    # Q6 == No beside a positive Q7/Q8: left as reported by derive_sect12_sale;
    # counted here.
    no = (f['_flag'] == 2).fillna(False).to_numpy()
    pos = ((f['Quantity_sold'] > 0) | (f['Value_sold'] > 0)).fillna(False).to_numpy()
    rep['flag_no_but_positive_lines'] = int((no & pos).sum())

    # 1. placeholder lines
    blank = (f['_holder'].isna() | f['_code'].isna()).to_numpy()
    rep['placeholder'] = _sect12_tally(f[blank])
    f = f[~blank].copy()

    # 2. repeated (holder, crop) lines -> ambiguous, attached nowhere
    rpt = f.duplicated(['_holder', '_code'], keep=False).to_numpy()
    rep['repeated'] = _sect12_tally(f[rpt])
    f = f[~rpt].copy()

    # 3. collision with §11 -> §11 wins
    if sale is not None and c.get('s_crop_code') in getattr(sale, 'columns', ()):
        s11 = pd.DataFrame({
            '_holder': sale[c['holder_id']].apply(format_id).astype('string').values,
            '_code': pd.to_numeric(sale[c['s_crop_code']], errors='coerce').astype('Int64').values,
        }).dropna().drop_duplicates()
        coll = pd.MultiIndex.from_frame(f[['_holder', '_code']]).isin(
            pd.MultiIndex.from_frame(s11[['_holder', '_code']]))
    else:
        coll = np.zeros(len(f), dtype=bool)
    rep['collides_s11'] = _sect12_tally(f[coll])
    f = f[~coll].copy()

    # 4./5. linkage through the §9 lines (the SALES GRAIN CAVEAT)
    #
    # A folded key -- the §9 row shares (i, plot_id, j, u) with a row of a
    # DIFFERENT crop code harmonize_crop folds onto one label -- needs no class
    # of its own any more (GH #1461): production_obs keeps both rows, and each
    # code has its own line to attach to.  It used to be counted and not
    # attached, because the core collapse then chose between the two rows.
    nlines = _s9_lines_per_holder_crop(out)
    nlines['_holder'] = nlines['_holder'].astype('string')
    f = f.merge(nlines, on=['_holder', '_code'], how='left')
    f['_nlines'] = f['_nlines'].fillna(0)
    rep['no_s9_row'] = _sect12_tally(f[f['_nlines'] == 0])
    rep['several_s9_plots'] = _sect12_tally(f[f['_nlines'] > 1])
    # A sale of those two classes gets a Farm-level row (GH #1457); `f` is unique on
    # (holder, crop) by step 2, so each is one record.
    rep['_farm'] = f[(f['_nlines'] != 1) & _is_sale(f).to_numpy()].drop(columns='_nlines')
    f = f[f['_nlines'] == 1]

    # 6./7. attach.  Unique on (holder, crop) by construction (step 2) --
    # asserted, because a fan-out here would silently duplicate a sale.
    assert not f.duplicated(['_holder', '_code']).any(), \
        f"{t}: §12 attach frame not unique on (holder, crop)"
    v12 = f[['_holder', '_code', 'Value_sold']].rename(columns={'Value_sold': '_v12'})
    q12 = (f[['_holder', '_code', '_sunit', 'Quantity_sold']]
           .rename(columns={'_sunit': 'u', 'Quantity_sold': '_q12'})
           .dropna(subset=['u']))
    work = out.copy()
    work['_holder'] = work['_holder'].astype('string')
    work['u'] = work['u'].astype('string')
    work = work.merge(v12, on=['_holder', '_code'], how='left')
    work = work.merge(q12, on=['_holder', '_code', 'u'], how='left')
    # The line's own quantity and unit, whatever the row's u (GH #1959 (c) / (d)).
    line = (f[['_holder', '_code', 'Quantity_sold', '_sunit', '_zero_stated']]
            .rename(columns={'Quantity_sold': '_lq', '_sunit': '_lu', '_zero_stated': '_lz'}))
    work = work.merge(line, on=['_holder', '_code'], how='left')
    assert len(work) == n0, f"{t}: §12 attach changed the row count {n0} -> {len(work)}"
    # The one served line takes it, not a line the filter then removes (GH #1457).
    served_line = _s9_line_is_served(work)
    hit_v = work['_v12'].notna().to_numpy() & served_line
    hit_q = work['_q12'].notna().to_numpy() & served_line
    assert work.loc[hit_v, 'Value_sold'].isna().all(), \
        f"{t}: §12 would overwrite a §11 Value_sold"
    assert work.loc[hit_q, 'Quantity_sold'].isna().all(), \
        f"{t}: §12 would overwrite a §11 Quantity_sold"
    # `out` and `work` share one positional order (left merges on a frame
    # with a fresh RangeIndex), so the fill is positional; cells the pass
    # does not touch keep their exact value and dtype.
    out = out.reset_index(drop=True).copy()
    work = work.reset_index(drop=True)
    if hit_v.any():
        out.loc[hit_v, 'Value_sold'] = work.loc[hit_v, '_v12'].astype(float).to_numpy()
    if hit_q.any():
        out.loc[hit_q, 'Quantity_sold'] = work.loc[hit_q, '_q12'].astype(float).to_numpy()
    # GH #1959 (c): the line's one served row, if the line's quantity is in another
    # unit, serves that quantity in its own Unit_sold, beside the line's value or
    # its blank; (d): a recorded Q7 = 0 beside a positive Q8 is served as 0, in the
    # line's unit (Kg), on either path.
    lz = work['_lz'].fillna(False).to_numpy(dtype=bool)
    lq = pd.to_numeric(work['_lq'], errors='coerce').astype('Float64')
    stated = (lq.gt(0).fillna(False).to_numpy(dtype=bool) | lz)
    r = derive_sale_quantity_in_sale_unit(out['Quantity_sold'],
                                          lq.where(stated, pd.NA), work['_lu'])
    fill12 = r['filled'].to_numpy(dtype=bool) & served_line
    if fill12.any():
        out.loc[fill12, 'Quantity_sold'] = r.loc[fill12, 'Quantity_sold'].astype(float).to_numpy()
    zero12 = lz & (hit_q | fill12)
    unit12 = fill12 | zero12
    if '_fill_unit' not in out.columns:
        out['_fill_unit'] = pd.Series(pd.NA, index=out.index, dtype='string')
    if '_k_fill' not in out.columns:
        out['_k_fill'] = False
    assert out.loc[unit12, '_fill_unit'].isna().all(), f"{t}: §12 would overwrite a §11 sale unit"
    out.loc[unit12, '_fill_unit'] = work.loc[unit12, '_lu'].astype('string').to_numpy()
    out['_k_fill'] = out['_k_fill'].to_numpy(dtype=bool) | fill12
    out['_k_zero'] = zero12
    # The registered stamp, on exactly the rows whose sale columns §12 filled.
    stamp = pd.Series(pd.NA, index=out.index, dtype='string')
    stamp[hit_v | hit_q | fill12] = SECT12_SALE_DERIVATION
    out['Derivation'] = stamp
    assert (out[['i', 'plot_id', '_holder', '_code', 'u']].astype('string')
            .equals(keys0.reset_index(drop=True).astype('string'))), \
        f"{t}: §12 attach moved a row key"

    rep['_attached'] = f[['_holder', '_code', 'Value_sold']].reset_index(drop=True)
    rep['rows_value_filled'] = int(hit_v.sum())
    rep['rows_positive_value_filled'] = int((work.loc[hit_v, '_v12'] > 0).sum())
    rep['rows_quantity_filled'] = int(hit_q.sum())
    rep['rows_quantity_in_sale_unit'] = int(fill12.sum())
    rep['rows_q7_zero_sold'] = int(zero12.sum())
    rep['rows_stamped'] = int((hit_v | hit_q | fill12).sum())
    return out, rep


def _sect12_tally(frame):
    """Lines / (holder, crop) pairs / positive-value lines / Birr of a §12 class."""
    v = frame['Value_sold']
    return {'lines': int(len(frame)),
            'pairs': int(frame[['_holder', '_code']].drop_duplicates().shape[0]),
            'positive_value_lines': int((v > 0).fillna(False).sum()),
            'birr': float(v[v > 0].sum()) if (v > 0).any() else 0.0}


def _report_sect12_sales(t, rep, kept):
    """Finish the §12 report AFTER the empty-row filter, and warn (GH #820).

    ``kept`` is the post-filter frame of :func:`crop_production_for_wave`,
    still carrying ``_holder`` / ``_code``.  An attached pair none of whose
    target rows survived is class 6, *attached then dropped*; the rest are
    class 7, *attached and served*.  Asserts the seven classes partition the
    lines read.  Returns the report (without its private frame).
    """
    att = rep.pop('_attached')
    rep.pop('_farm', None)
    alive = pd.MultiIndex.from_frame(
        kept[['_holder', '_code']].astype({'_holder': 'string'}).dropna())
    survived = pd.MultiIndex.from_frame(att[['_holder', '_code']]).isin(alive)
    rep['attached_then_dropped'] = _sect12_tally(att[~survived])
    rep['attached'] = _sect12_tally(att[survived])
    # A row carrying a sale value is never dropped (ruling 2026-10-23): no
    # line that brought a Value_sold may be in class 6.
    assert att.loc[~survived, 'Value_sold'].isna().all(), \
        f"{t}: §12 lines with a sale value were dropped by the empty-row filter"
    stamped = kept['Derivation'] == SECT12_SALE_DERIVATION if 'Derivation' in kept else None
    rep['rows_stamped_served'] = int(stamped.fillna(False).sum()) if stamped is not None else 0
    rep['rows_positive_value_served'] = int(
        (stamped.fillna(False) & (kept['Value_sold'] > 0).fillna(False)).sum()
    ) if stamped is not None else 0
    classes = ('placeholder', 'repeated', 'collides_s11', 'no_s9_row',
               'several_s9_plots', 'attached_then_dropped', 'attached')
    assert sum(rep[k]['lines'] for k in classes) == rep['read']['lines'], \
        f"{t}: §12 classes do not partition the {rep['read']['lines']} lines read"
    lost = classes[:-1]
    warnings.warn(
        f"Ethiopia/crop_production {t}: §12 (tree/fruit/vegetable/root crop "
        f"sales, GH #820) read {rep['read']['lines']} lines "
        f"({rep['read']['positive_value_lines']} with a positive sale value); "
        f"attached and served {rep['attached']['lines']} lines "
        f"({rep['attached']['positive_value_lines']} positive), stamping "
        f"{rep['rows_stamped_served']} §9 rows {SECT12_SALE_DERIVATION} "
        f"({rep['rows_positive_value_served']} with a positive Value_sold; "
        f"{rep['rows_stamped']} were filled before the empty-row filter).  "
        f"NOT attached to a §9 row, by class (lines / positive-value lines / Birr; "
        f"a sale in no_s9_row or several_s9_plots has a Farm-level row, GH #1457, "
        f"or in W1 its §12 Q3 harvest row, GH #1570): "
        + '; '.join(f"{k} {rep[k]['lines']}/{rep[k]['positive_value_lines']}/"
                    f"{rep[k]['birr']:,.0f}" for k in lost)
        + f".  Q6=No beside a positive Q7/Q8, kept as reported: "
        f"{rep['flag_no_but_positive_lines']}.  Build-time only: a warm read "
        f"does not repeat this.  See ethiopia._attach_sect12_sales.",
        Sect12SaleWarning, stacklevel=3)
    return rep


# W1 §12 Q3 harvest rows (GH #1570)
# ---------------------------------
#
# Ruling (@ligon, 2026-10-23, PR #1257 item 1): "W1 tree crops: serve them as
# new rows.  Harvest comes from §12 Q3 and the sale from Q6-Q8.  Rows are keyed
# to the crop's §4 field where it is unique and stamped with the window
# derivation."  A §12 line that is NOT a sale gets that row (class `served`),
# its sale read from Q6-Q8 as a §9 row reads it: a recorded No is 0 sold
# (ruling @ligon 2026-12-11, R31(iv)).  A §12 line that IS a sale had the
# Farm-level row GH #1457 gave it (`_attach_sect12_sales`, `rep['_farm']`).
# Under the same 2026-12-11 ruling an eligible sale that records Q3 is
# re-keyed: its Farm-level row is removed and its sale, cell for cell, rides
# on the field row carrying its Q3 (class `served_sale`), so a sale is never
# served on two rows.  An eligible sale with Q3 blank has no harvest for a
# field row to carry and keeps its Farm-level row (class `sale_at_farm_level`;
# the ruling's 805 are the sales that record Q3).  The overlap guard is the §9
# partner: a (holder, crop) that has any §9 line may have its harvest there
# already, so its Q3 is held, never served beside it.

#: The registry key stamped on every row whose ``Quantity`` is W1 §12 Q3 (GH
#: #1570).  Entry: ``Ethiopia/_/derivations.yml``.  What is derived is the
#: WINDOW and the KEY: Q3 asks for the kilograms harvested "in the past 12
#: months", served on the crop's §4 field beside §9's season rows.
SECT12_HARVEST_DERIVATION = 'Ethiopia::crop_production::sect12-q3-harvest'

#: The waves whose §12 Q3 is served as a harvest row, and the names the build
#: and ``inputs_sect12_q3_harvest`` read (the wave script's colmap must agree;
#: a test checks it).  W2/W3 are not here: there every §12 (holder, crop) has
#: a §9 row (CONTENTS.org, "§12 wired as a second sale source").
SECT12_HARVEST_SOURCES = {
    '2011-12': dict(s12='sect12_ph_w1.dta', s4='sect4_pp_w1.dta', s9='sect9_ph_w1.dta',
                    s11='sect11_ph_w1.dta', hhid='household_id', holder_id='holder_id',
                    parcel_id='parcel_id', field_id='field_id', crop_code='crop_code',
                    pl_crop_code='crop_code', s_crop_code='crop_code',
                    s12_crop_code='crop_code', s12_harvest='ph_s12q03',
                    s12_sold_flag='ph_s12q06', s12_qty='ph_s12q07', s12_value='ph_s12q08'),
}

#: Every §12 line lands in exactly one class, in this order of precedence (the
#: partition is asserted).  Only `served_sale` and `served` get a field row.
SECT12_HARVEST_CLASSES = (
    'placeholder',          # no holder or no crop code (W1 ships 873 blank roster lines)
    'repeated',             # (holder, crop) on two §12 lines: which is the harvest is not said
    'collides_s11',         # (holder, crop) also in §11 (§11 wins the sale; its crop is a §9 crop)
    'no_s4_field',          # no §4 line of (household, holder, crop): no field to key it to
    'several_s4_fields',    # two or more §4 fields: a harvest is never split (as a sale is not)
    's9_partner',           # the (holder, crop) has a §9 line: the overlap guard
    'conflicting_crop',     # see _sect12_harvest_lines: the crop may be one served under another code
    'sale_at_farm_level',   # a sale with Q3 blank: it keeps its GH #1457 Farm-level row
    'no_q3',                # not a sale, Q3 blank: no harvest was recorded
    'served_sale',          # a sale: its row, Quantity = Q3, takes its Farm-level row's sale
    'served',               # one row, Quantity = Q3 (kg), on the §4 field, sale from Q6-Q8
)

#: The classes whose line gets a field row.
SECT12_HARVEST_SERVED = ('served_sale', 'served')


def derive_sect12_q3_harvest(q3):
    """W1 §12 Q3 -> the ``Quantity`` its harvest row serves (GH #1570): THE IDENTITY.

    Q3 ("What was the total amount of [Fruit/Root Crop] harvested in the past
    12 months?", kilograms) is served as recorded, a recorded 0 as 0 kg.  The
    registered derivation (``Ethiopia::crop_production::sect12-q3-harvest``)
    records the WINDOW -- twelve months, beside §9 rows describing the last
    completed agricultural season -- and the KEY: §12 has no parcel or field,
    so the row's ``plot_id`` is the one §4 field of the (household, holder,
    crop).  No options, by rule; the build does not call it, because there is
    nothing to compute.
    """
    return pd.DataFrame({'Quantity': pd.to_numeric(pd.Series(q3), errors='coerce')
                         .astype('Float64')})


def _pairs_in(frame, other):
    """True where ``frame``'s (``_holder``, ``_code``) is among ``other``'s; a pair
    with a missing component is never in."""
    keys = ['_holder', '_code']
    left = frame[keys].astype({'_holder': 'string', '_code': 'Int64'})
    right = (other[keys].astype({'_holder': 'string', '_code': 'Int64'})
             .dropna().drop_duplicates().assign(_hit=True))
    hit = left.merge(right, on=keys, how='left')['_hit']
    return (hit.eq(True) & left.notna().all(axis=1).to_numpy()).to_numpy(dtype=bool)


def _s9_crop_keys(h, colmap, crop_labels=None):
    """(``_holder``, ``_code``, ``_identified``) of every §9 line of ``h``.

    ``_identified`` is False where the line names no crop the survey itself
    identifies: no code, or (given ``crop_labels``, the §9 crop column decoded
    with ``convert_categoricals=True``, aligned with ``h``) a code its own
    value labels do not name -- W1 has 4 lines without a code and one coded 90,
    which ``sect9_ph_w1``'s labels do not carry.
    """
    code = pd.to_numeric(h[colmap['crop_code']], errors='coerce').astype('Int64')
    ident = code.notna().to_numpy()
    if crop_labels is not None:
        labelled = np.array([isinstance(v, str) and v.strip() != ''
                             for v in pd.Series(crop_labels).astype(object)], dtype=bool)
        ident = ident & labelled
    return pd.DataFrame({'_holder': h[colmap['holder_id']].apply(format_id).astype('string').values,
                         '_code': code.values, '_identified': ident})


def _sect12_harvest_lines(t, sale12, planting, s9_keys, colmap, crop_map, sale=None):
    """Every §12 line, its :data:`SECT12_HARVEST_CLASSES` class, and its field (GH #1570).

    ``sale12`` is the raw §12 file, ``planting`` the raw §4, ``s9_keys`` is
    :func:`_s9_crop_keys` of the §9 lines, ``sale`` the raw §11 (for the
    collision class only).  Returns a frame positionally aligned with ``sale12``:
    ``_hh``, ``_holder``, ``_code``, ``j``, ``Quantity`` (Q3), ``Quantity_sold`` /
    ``Value_sold`` (:func:`derive_sect12_sale`: what tells a sale, and the sale of a
    ``served`` row), ``plot_id`` (the unique §4 field, else NA) and ``class``.

    The field match is (household, holder, native crop code) against §4, the
    roster §12 is asked from ("FOR ALL REPORTED IN SECTION 4").

    ``conflicting_crop`` holds a line whose crop could be one the table already
    serves, or will serve, under ANOTHER code: (a) its holder has a §9 line whose
    crop the survey does not identify (``_identified`` False); (b) its holder has
    a §9 line, (c) another §12 line, or (d) its §4 field has a §4 line, of a
    DIFFERENT native code that ``harmonize_crop`` serves under the same ``j``
    (in W1 almost all Kale / Lettuce / Spinach -> 'Leafy Greens').  (a) and (b)
    extend the §9 overlap guard to a §9 line that may be this crop; (c) and (d)
    are held because the served label cannot tell the two lines apart.  Held
    conservatively, and counted: a ruling can release them.
    """
    c = colmap
    s = sale12.reset_index(drop=True)
    code = pd.to_numeric(s[c['s12_crop_code']], errors='coerce').astype('Int64')
    holder = s[c['holder_id']].apply(format_id).astype('string')
    holder = holder.where(holder.str.strip().str.len() > 0, pd.NA)
    sold = derive_sect12_sale(s[c['s12_sold_flag']].values,
                              s[c['s12_qty']].values, s[c['s12_value']].values)
    f = pd.DataFrame({
        '_hh': s[c['hhid']].apply(format_id).astype('string').values,
        '_holder': holder.values,
        '_code': code.values,
        'j': code.map(crop_map).astype('string').values,
        'Quantity': pd.to_numeric(s[c['s12_harvest']], errors='coerce').astype('Float64').values,
        'Quantity_sold': sold['Quantity_sold'].values,
        'Value_sold': sold['Value_sold'].values,
    })
    cls = pd.Series(pd.NA, index=f.index, dtype='string')

    def mark(mask, name):
        free = cls.isna().to_numpy()
        cls[np.asarray(mask, dtype=bool) & free] = name

    blank = (f['_holder'].isna() | f['_code'].isna()).to_numpy()
    mark(blank, 'placeholder')
    mark(f.duplicated(['_holder', '_code'], keep=False).to_numpy() & ~blank, 'repeated')
    if sale is not None and c.get('s_crop_code') in getattr(sale, 'columns', ()):
        s11 = pd.DataFrame({
            '_holder': sale[c['holder_id']].apply(format_id).astype('string').values,
            '_code': pd.to_numeric(sale[c['s_crop_code']], errors='coerce').astype('Int64').values})
        mark(_pairs_in(f, s11), 'collides_s11')

    # The §4 field(s) of (household, holder, crop).
    k4 = pd.DataFrame({
        '_hh': planting[c['hhid']].apply(format_id).astype('string').values,
        '_holder': planting[c['holder_id']].apply(format_id).astype('string').values,
        '_code': pd.to_numeric(planting[c['pl_crop_code']], errors='coerce').astype('Int64').values,
        'plot_id': (planting[c['holder_id']].apply(format_id).astype(str) + '_'
                    + planting[c['parcel_id']].apply(format_id).astype(str) + '_'
                    + planting[c['field_id']].apply(format_id).astype(str)).values,
    }).dropna(subset=['_hh', '_holder', '_code']).drop_duplicates()
    fields = (k4.groupby(['_hh', '_holder', '_code'])['plot_id']
                .agg(_nfields='nunique', _field='first').reset_index())
    linked = f[['_hh', '_holder', '_code']].merge(fields, on=['_hh', '_holder', '_code'],
                                                  how='left')
    assert len(linked) == len(f), f"{t}: the §4 field match changed the §12 row count"
    nfields = linked['_nfields'].fillna(0).to_numpy()
    mark(nfields == 0, 'no_s4_field')
    mark(nfields > 1, 'several_s4_fields')
    f['plot_id'] = pd.array(np.where(nfields == 1, linked['_field'].astype(object), None),
                            dtype='string')

    # The overlap guard: any §9 line of the (holder, crop).
    mark(_pairs_in(f, s9_keys), 's9_partner')

    # Conflicting crops (docstring).
    unidentified = set(s9_keys.loc[~s9_keys['_identified'], '_holder'].dropna())
    conflict = f['_holder'].isin(unidentified).fillna(False).to_numpy(dtype=bool)
    f_j = f.reset_index().dropna(subset=['j'])

    def sibling(others, on):
        others = others.dropna(subset=on + ['_code']).drop_duplicates()
        m = f_j.merge(others.astype({k: 'string' for k in on}), on=on, suffixes=('', '_o'))
        hit = m.loc[(m['_code'] != m['_code_o']).fillna(False), 'index'].unique()
        return np.isin(f.index, hit)

    s9j = s9_keys.assign(j=s9_keys['_code'].map(crop_map).astype('string'))
    k4j = k4.assign(j=k4['_code'].map(crop_map).astype('string'))
    conflict = (conflict
                | sibling(s9j[['_holder', '_code', 'j']], ['_holder', 'j'])
                | sibling(f[['_holder', '_code', 'j']], ['_holder', 'j'])
                | sibling(k4j[['plot_id', '_code', 'j']], ['plot_id', 'j']))
    mark(conflict, 'conflicting_crop')

    sale_line = _is_sale(f).to_numpy(dtype=bool)
    no_q3 = f['Quantity'].isna().to_numpy()
    mark(sale_line & no_q3, 'sale_at_farm_level')
    mark(no_q3, 'no_q3')
    mark(sale_line, 'served_sale')
    mark(np.ones(len(f), dtype=bool), 'served')
    assert cls.notna().all()
    f['class'] = cls
    return f


def _sect12_harvest_tally(lines):
    """Lines / lines with a positive Q3 / kilograms of Q3, by class."""
    out = {}
    for k in SECT12_HARVEST_CLASSES:
        q = lines.loc[lines['class'] == k, 'Quantity'].astype('float64')
        out[k] = {'lines': int(len(q)), 'positive_q3_lines': int((q > 0).sum()),
                  'kg': float(q[q > 0].sum())}
    return out


def _report_sect12_harvest(t, lines):
    """Count every §12 line by its harvest class and warn (GH #1570).  Asserts the
    classes partition the lines read.  Returns the tally."""
    tally = _sect12_harvest_tally(lines)
    assert sum(v['lines'] for v in tally.values()) == len(lines), \
        f"{t}: §12 harvest classes do not partition the {len(lines)} lines read"
    served = lines[lines['class'].isin(SECT12_HARVEST_SERVED).to_numpy()]
    zero = int((served['Quantity'] == 0).fillna(False).sum())
    held = [k for k in SECT12_HARVEST_CLASSES if k not in SECT12_HARVEST_SERVED]
    n_served = sum(tally[k]['lines'] for k in SECT12_HARVEST_SERVED)
    warnings.warn(
        f"Ethiopia/crop_production {t}: §12 Q3 harvest rows (GH #1570) -- read "
        f"{len(lines)} §12 lines; served {n_served} rows on their one §4 field, "
        f"Quantity = Q3 ({sum(tally[k]['positive_q3_lines'] for k in SECT12_HARVEST_SERVED)} "
        f"positive, {zero} a recorded 0; "
        f"{sum(tally[k]['kg'] for k in SECT12_HARVEST_SERVED):,.1f} kg), stamped "
        f"{SECT12_HARVEST_DERIVATION}: {tally['served']['lines']} not a sale (sale from "
        f"Q6-Q8, a recorded No 0 sold) and {tally['served_sale']['lines']} sales moved "
        f"from their Farm-level row.  HELD, by class (lines / positive-Q3 lines / kg; "
        f"a sale_at_farm_level line keeps its Farm-level row): "
        + '; '.join(f"{k} {tally[k]['lines']}/{tally[k]['positive_q3_lines']}/"
                    f"{tally[k]['kg']:,.1f}" for k in held)
        + ".  Build-time only: a warm read does not repeat this.  See "
        "ethiopia._sect12_harvest_lines.",
        Sect12HarvestWarning, stacklevel=3)
    return tally


def _sect12_q3_row_sale(row):
    """The sale columns of the ``served`` §12 Q3 harvest rows (GH #1570; ruling
    @ligon 2026-12-11, R31(iv) (a): "the recorded Q6 = No part-A rows are served
    as 0 sold").

    The convention a §9 row that §12 fills already follows
    (:func:`_attach_sect12_sales`), applied unchanged: ``Quantity_sold`` /
    ``Value_sold`` are :func:`derive_sect12_sale` of Q6-Q8 (``row`` carries them
    from :func:`_sect12_harvest_lines`) -- the identity, and Q6 = No with Q7 and Q8
    blank is a sale of 0; ``Unit_sold`` is the row's ``u`` ('Kg', W1 Q7's unit by
    the instrument) where the quantity sold is positive, as on every row of the
    table; and a row whose sale columns this fills is stamped
    :data:`SECT12_SALE_DERIVATION` beside :data:`SECT12_HARVEST_DERIVATION`
    (``derivations.MULTI_SEP``).  A line with Q6 blank, or Yes with Q7/Q8 blank,
    has nothing to fill: NA, and only the harvest key.  A served line is never a
    sale (its class says so), so every filled value is 0.
    """
    from lsms_library.derivations import union_keys
    q = row['Quantity_sold'].astype('Float64')
    v = row['Value_sold'].astype('Float64')
    filled = (q.notna() | v.notna()).to_numpy()
    unit = pd.Series('Kg', index=row.index, dtype='string').where(
        q.gt(0).fillna(False).to_numpy(), pd.NA)
    both = union_keys((SECT12_HARVEST_DERIVATION, SECT12_SALE_DERIVATION))
    stamp = pd.array([both if on else SECT12_HARVEST_DERIVATION for on in filled],
                     dtype='string')
    return pd.DataFrame({'Quantity_sold': q.values, 'Value_sold': v.values,
                         'Unit_sold': unit.values, 'Derivation': stamp}, index=row.index)


def _moved_sect12_sale(t, row, moved_sales):
    """The sale of the ``served_sale`` lines: their Farm-level rows' own cells (GH #1570).

    Ruling @ligon 2026-12-11, R31(iv) (a): the W1 positive-sale lines on Farm-level
    carriers "are re-keyed to their unique-field rows ... No sale is ever served on two
    rows".  ``moved_sales`` is the slice of the §12 Farm-level frame
    (:func:`_farm_level_rows`) that the build REMOVED for these lines, one row per
    (holder, crop); its ``Quantity_sold`` / ``Value_sold`` / ``Unit_sold`` are copied
    unchanged -- the sale is moved, never re-derived, so the wave's sold totals and
    every sold cell (a Farm-level carrier's Q7 = 0 served as NA included, GH #1570
    part D) are what the carrier served -- and its ``Derivation`` keeps the carrier's
    keys beside :data:`SECT12_HARVEST_DERIVATION`.  Asserts one carrier per line and
    one line per carrier, of the same household.
    """
    from lsms_library.derivations import union_keys
    cols = {'Quantity_sold': 'Float64', 'Value_sold': 'Float64', 'Unit_sold': 'string',
            'Derivation': 'string'}
    n_moved = 0 if moved_sales is None else len(moved_sales)
    assert n_moved == len(row), \
        f"{t}: {len(row)} §12 sales to move onto a field row, {n_moved} Farm-level rows removed"
    if not len(row):
        return pd.DataFrame({c: pd.Series(dtype=d) for c, d in cols.items()}, index=row.index)
    keys = pd.DataFrame({'_hh': row['_hh'].astype('string').values,
                         '_holder': row['_holder'].astype('string').values,
                         '_code': row['_code'].astype('Int64').values})
    carrier = moved_sales[['i', '_holder', '_code'] + list(cols)].astype(
        {'i': 'string', '_holder': 'string', '_code': 'Int64'})
    m = keys.merge(carrier, on=['_holder', '_code'], how='left', validate='one_to_one',
                   indicator=True)
    assert (m['_merge'] == 'both').all(), f"{t}: a §12 sale to move has no Farm-level row"
    assert (m['i'] == m['_hh']).all(), f"{t}: a moved §12 sale changed household"
    return pd.DataFrame({
        'Quantity_sold': m['Quantity_sold'].astype('Float64').values,
        'Value_sold': m['Value_sold'].astype('Float64').values,
        'Unit_sold': m['Unit_sold'].astype('string').values,
        'Derivation': pd.array([union_keys((d, SECT12_HARVEST_DERIVATION))
                                for d in m['Derivation']], dtype='string'),
    }, index=row.index)


def _move_sect12_sales(t, farm12, lines):
    """Split the §12 Farm-level rows (GH #1457) into those that stay and those whose
    sale moves onto its line's field row (class ``served_sale``, GH #1570 R31(iv)).
    Returns ``(kept, moved)``; asserts every ``served_sale`` line had exactly one."""
    want = lines.loc[lines['class'] == 'served_sale', ['_holder', '_code']].astype(
        {'_holder': 'string', '_code': 'Int64'})
    have = farm12[['_holder', '_code']].astype({'_holder': 'string', '_code': 'Int64'})
    on = pd.MultiIndex.from_frame(have).isin(pd.MultiIndex.from_frame(want))
    moved = farm12[on]
    assert not moved.duplicated(['_holder', '_code']).any(), \
        f"{t}: a §12 sale to move has two Farm-level rows"
    assert len(moved) == len(want), \
        f"{t}: {len(want)} §12 sales to move, {len(moved)} Farm-level rows found"
    return farm12[~on], moved


def _sect12_harvest_rows(t, lines, crop_map, perennial_codes, planting_months=None,
                         intercrop_flags=None, moved_sales=None):
    """The ``served`` and ``served_sale`` lines of :func:`_sect12_harvest_lines` as
    ``crop_production`` rows.

    One row each: its §4 field's ``plot_id``, ``u = 'Kg'`` (Q3 is in kilograms),
    ``Quantity`` = Q3, ``production_obs = 'reported:s12:<holder>:<crop code>'`` (the
    §12 record, as on a §12 Farm-level row), ``planting_month`` from the same §4
    join a §9 row uses (``planting_months``, the build's own frame), ``intercropped``
    from the same §3 join (``intercrop_flags``), ``perennial`` from the code, no
    ``harvest_month`` (Q2's end month is the production period's, not a harvest
    date), and its sale: on a ``served`` line :func:`_sect12_q3_row_sale` (Q6-Q8 as a
    §9 row §12 fills reads them: a recorded Q6 = No is a sale of 0); on a
    ``served_sale`` line :func:`_moved_sect12_sale`, the cells of the Farm-level row
    ``moved_sales`` the build removed for it.
    """
    row = lines[lines['class'].isin(SECT12_HARVEST_SERVED).to_numpy()]
    code = row['_code'].astype('Int64')
    labels = row['j'].astype('string')
    na = lambda dtype: pd.Series(pd.NA, index=row.index, dtype=dtype).values
    moved = (row['class'] == 'served_sale').to_numpy()
    sale = pd.concat([_sect12_q3_row_sale(row[~moved]),
                      _moved_sect12_sale(t, row[moved], moved_sales)]).loc[row.index]
    out = pd.DataFrame({
        't': t, 'i': row['_hh'].astype(str).values,
        'plot_id': row['plot_id'].astype(str).values,
        '_holder': row['_holder'].values, '_code': code.values,
        # A code the table does not carry passes through as itself (data_info.yml, `j`).
        'j': labels.where(labels.notna(), code.astype('string')).values,
        'Quantity': row['Quantity'].astype('Float64').values,
        'production_obs': ('reported:s12:' + row['_holder'].astype('string') + ':'
                           + code.astype('string')).values,
        'u': 'Kg',
        'harvest_month': na('Int64'),
        'perennial': code.map(lambda x: int(x) in perennial_codes).astype('boolean').values,
        'Quantity_sold': sale['Quantity_sold'].values, 'Value_sold': sale['Value_sold'].values,
        'Unit_sold': sale['Unit_sold'].values,
        'Derivation': sale['Derivation'].values,
    })
    n0 = len(out)
    if planting_months is not None:
        out = out.merge(planting_months, on=['plot_id', '_code'], how='left')
    else:
        out['planting_month'] = pd.Series(pd.NA, index=out.index, dtype='Int64')
    if intercrop_flags is not None:
        out = out.merge(intercrop_flags, on='plot_id', how='left')
    else:
        out['intercropped'] = pd.Series(pd.NA, index=out.index, dtype='boolean')
    assert len(out) == n0, f"{t}: a §12 harvest row's joins changed the row count"
    return out


def inputs_sect12_q3_harvest(wave):
    """The raw §12 lines behind the ``sect12-q3-harvest`` rows (GH #1570).

    Re-reads §12, §4, §9 and §11 through ``get_dataframe`` and runs the build's
    own :func:`_sect12_harvest_lines`, so it returns exactly the lines the build
    served (classes :data:`SECT12_HARVEST_SERVED`: the non-sale lines and the sales
    moved off their Farm-level row): one per row, the ORIGINAL §12 variables
    (:data:`SECT12_RAW_VARIABLES`,
    plus ``crop_name``), the §4 ``parcel_id`` / ``field_id`` of the field the row is
    keyed to, and that field's ``plot_id`` -- the served row is the one at ``(t, i,
    j)`` with this ``plot_id`` (``derivation_inputs`` walks ``i`` through
    ``updated_ids`` as the served table is walked).  Indexed ``(t, i, j)``.
    Nothing is cached.
    """
    from lsms_library.paths import countries_root
    if wave not in SECT12_HARVEST_SOURCES:
        raise ValueError(
            f"§12 Q3 is served as a harvest row only in {sorted(SECT12_HARVEST_SOURCES)}, "
            f"not {wave!r}")
    src = SECT12_HARVEST_SOURCES[wave]
    data = countries_root() / 'Ethiopia' / wave / 'Data'
    s12 = get_dataframe(str(data / src['s12']), convert_categoricals=False)
    s4 = get_dataframe(str(data / src['s4']), convert_categoricals=False)
    s9 = get_dataframe(str(data / src['s9']), convert_categoricals=False)
    s9_labels = get_dataframe(str(data / src['s9']), convert_categoricals=True)[src['crop_code']]
    s11 = get_dataframe(str(data / src['s11']), convert_categoricals=False)
    repeat = s9.duplicated(keep='first').to_numpy()
    crop_map = _eth_crop_label_map_for_wave(wave)
    lines = _sect12_harvest_lines(
        wave, s12, s4, _s9_crop_keys(s9[~repeat], src, s9_labels[~repeat]), src, crop_map,
        sale=s11)
    served = lines['class'].isin(SECT12_HARVEST_SERVED).to_numpy()
    cols = list(dict.fromkeys(SECT12_RAW_VARIABLES[wave] + ['crop_name']))
    out = s12.reset_index(drop=True).loc[served, cols].copy()
    fields = (pd.DataFrame({
        'plot_id': (s4[src['holder_id']].apply(format_id).astype(str) + '_'
                    + s4[src['parcel_id']].apply(format_id).astype(str) + '_'
                    + s4[src['field_id']].apply(format_id).astype(str)).values,
        'parcel_id': s4[src['parcel_id']].values, 'field_id': s4[src['field_id']].values})
        .drop_duplicates('plot_id'))
    out['plot_id'] = lines.loc[served, 'plot_id'].astype('string').values
    out = out.merge(fields.astype({'plot_id': 'string'}), on='plot_id', how='left',
                    validate='many_to_one')
    labels = lines.loc[served, 'j'].astype('string')
    code = lines.loc[served, '_code'].astype('Int64').astype('string')
    out.index = pd.MultiIndex.from_arrays(
        [pd.Series(wave, index=out.index).values,
         lines.loc[served, '_hh'].astype(str).values,
         labels.where(labels.notna(), code).values], names=['t', 'i', 'j'])
    return out


# §9 FIELD KILOGRAM ESTIMATE (GH #2124).
#
# Beside the reported harvest in its own unit, ESS §9 asks the enumerator to
# record an estimate of that harvest in kilograms: W2/W3 Q5 ``ph_s9q05``
# ("Record estimate of [CROP] harvest given in Q4 in kgs"; W3's label omits the
# unit), W4/W5 Q6 ``s9q06`` ("RECORD THE ESTIMATE OF [CROP] HARVEST GIVEN IN Q4 IN
# KILOGRAMS", still citing Q4).  W1's §9 asks no such question: it records the
# harvest in kilos directly.  No estimate carries a value label.
#
# Served AS RECORDED on the §9 line it belongs to, in ``Quantity_kg_estimate``,
# with ``Quantity_kg_estimate_source`` naming the file and variable (NA where the
# estimate is).  It is NOT ``Quantity_kg``: that column is a line's kilograms and
# ``harvest_kg`` reads it first (``survey_kg``), while the estimate disagrees by
# more than 2x with a harvest recorded in kilograms on 272 of 9,147 W2 lines and
# with 100 kg a quintal on 645 of 13,972 quintal lines of W2-W5 (CONTENTS.org).
# No kilogram rung reads it; :func:`kg_estimate_receipt` sets it beside the factor
# ``harvest_kg`` applies.
SECT9_KG_ESTIMATE_COLUMNS = {'Quantity_kg_estimate': 'Float64',
                             'Quantity_kg_estimate_source': 'string'}

# W2 AUXILIARY CONVERSION-TABLE UNIT CODE (GH #2194).
#
# ``sect9_ph_w2`` carries ``ph_s9q04_b_cf``, "Conversion factor unit code (for
# merging with Crop_CF_Wave2)": its 30 code-label pairs are exactly
# ``Crop_CF_Wave2.unit_cd``'s.  It is recorded on 22,224 §9 lines.  On the 19,371
# outside Other (Specify) it restates the harvest unit (19,368 agree after
# ``_clean_unit_label``; the other 3 are on harvest unit codes with no value
# label, served ``Unknown``).  On an Other harvest it names the unit the write-in
# describes (2,853 of the 4,321 positive Other harvests carry one).  Served AS
# RECORDED: ``Unit_cf_code`` (the code) and ``Unit_cf`` (its value label, NA where
# the code has none).  No other wave, and no other section, carries such a code.
#
# The Crop_CF factor it names is NOT stored (the GH #852 convention, see
# ``crop_conversion_factors``) and is on no kilogram rung:
# :func:`crop_cf_candidates` offers it at read time, beside the reported unit and
# quantity and the field kilogram estimate.
SECT9_UNIT_CF_COLUMNS = {'Unit_cf_code': 'Int64', 'Unit_cf': 'string'}

#: Columns only a §9 line carries, with their dtypes.  A Farm-level sale row
#: (GH #1457) and a W1 §12 Q3 row (GH #1570) are not §9 lines: NA there.
SECT9_LINE_COLUMNS = {**SECT9_KG_ESTIMATE_COLUMNS, **SECT9_UNIT_CF_COLUMNS}


#: The served name of the wave's own crop code (GH #2133).  Wave-scoped: codes 9,
#: 19 and 86 change meaning between waves (GH #1252), so it is read with ``t``.
CROP_CODE_COLUMN = 'crop_code'


def _pad_sect9_line_columns(frame, out):
    """*frame* (Farm-level or §12 rows) with *out*'s §9-only columns, all NA."""
    missing = {col: pd.Series(pd.NA, index=frame.index, dtype=dtype)
               for col, dtype in SECT9_LINE_COLUMNS.items()
               if col in out.columns and col not in frame.columns}
    return frame.assign(**missing) if missing else frame


def crop_production_for_wave(t, harvest, planting, sale, colmap,
                             intercrop=None, unit_labels=None,
                             sale_unit_labels=None, sale12=None,
                             sale12_unit_labels=None, harvest_crop_labels=None, *,
                             audit_months=False, unit_cf_labels=None):
    """Build canonical ``crop_production`` for one Ethiopia ESS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2011-12"``), the ``t`` index value.
    harvest : pd.DataFrame
        Raw §9 post-harvest crop file (sect9_ph_w{N}.dta), loaded with
        ``convert_categoricals=False`` (codes; unit/crop label decode is
        done in-script against the harmonize tables).
    planting : pd.DataFrame or None
        Raw §4 post-planting crop file (sect4_pp_w{N}.dta) for the
        planting-month join, or None if unavailable.
    sale : pd.DataFrame or None
        Raw §11 post-harvest sale file (sect11_ph_w{N}.dta) for the
        sold-quantity / sold-value join, or None.
    colmap : dict
        Per-wave column map.  Required keys:
            hhid, holder_id, parcel_id, field_id  — id / plot_id columns
            crop_code                              — §9 crop code column
            quantity                               — §9 reported harvest qty
        Optional keys (NaN where omitted):
            production_id   — §9 line id column (W4/W5 ``crop_id``, "Unique
                              Crop Identifier"); omitted => the line's crop
                              code, which W1-W3 key on (GH #1461)
            unit            — §9 native harvest-unit code col (None => Kg,
                              W1 reports kilos directly)
            harvest_month   — §9 harvest-END month code col
            intercrop       — §9 pure/mixed-stand col (1=pure, 2=mixed)
            pl_crop_code, pl_month  — §4 crop-code + planting-month cols
            pl_permanent    — §4 per-crop permanent/tree flag (W4/W5
                              ``s4q15``, 1 = Yes); when given, rows of a
                              crop flagged permanent are stamped
                              ``PERMANENT_CROP_WINDOW_DERIVATION`` (GH #1256)
            s_crop_code, s_sold_flag, s_qty, s_value, s_unit  — §11 cols
                              (s_unit None => Kg, W1 sales report kilos)
            s12_crop_code, s12_sold_flag, s12_qty, s12_value — §12 cols
                              (required when ``sale12`` is given)
            s12_harvest     — §12 Q3 (W1 ``ph_s12q03``, kg harvested in the
                              past 12 months).  When given (W1 only), each §12
                              line of SECT12_HARVEST_CLASSES class ``served``
                              gets a row of its own on its one §4 field,
                              stamped ``SECT12_HARVEST_DERIVATION`` (GH #1570);
                              requires ``planting``
            kg_estimate     — §9 field kilogram estimate (W2/W3 ``ph_s9q05``,
                              W4/W5 ``s9q06``), served as recorded in
                              ``Quantity_kg_estimate`` (GH #2124)
            kg_estimate_source — the provenance served beside it in
                              ``Quantity_kg_estimate_source``
                              (``'<file>:<variable>'``); default the variable
            unit_cf         — §9 auxiliary conversion-table unit code (W2
                              ``ph_s9q04_b_cf``), served as recorded in
                              ``Unit_cf_code`` (GH #2194)
    intercrop : pd.DataFrame or None
        Optional plot-roster (sect3_pp) carrying a plot-level mixed-stand
        flag, used for W1 (which has no §9 stand variable).  When given,
        colmap must carry 'ic_holder_id'/'ic_parcel_id'/'ic_field_id'/
        'ic_flag' (flag: 1=No, 2=Yes per the WB recode).
    sale12 : pd.DataFrame or None
        Raw §12 tree/fruit/vegetable/root-crop file (sect12_ph_w{1,2,3}.dta),
        W1-W3 only.  Fills the sale columns §11 left empty, by the rules of
        :func:`_attach_sect12_sales` (GH #820); that attachment adds no row.
        A sale it cannot attach has a Farm-level row (GH #1457), and with
        colmap ``s12_harvest`` (W1) a non-sale line on one §4 field and no §9
        line has a harvest row (GH #1570, :func:`_sect12_harvest_lines`).
    sale12_unit_labels : pd.Series or None
        The §12 sale-unit column decoded to labels (W3 ``ph_s12q0b``);
        None => KG, the unit W1/W2 Q7 fix in the instrument.
    harvest_crop_labels : pd.Series or None
        The §9 crop column decoded with ``convert_categoricals=True``, aligned
        with ``harvest``.  Used only by the §12 harvest pass: a §9 line whose
        code its own value labels do not name does not identify its crop
        (:func:`_s9_crop_keys`).  None => only a missing code is unidentified.
    audit_months : bool
        The Wave writer owns the opened month operands and will stamp their
        reports. Pure assemblers and missing operands do not make receipts.
    unit_cf_labels : pd.Series or None
        colmap ``unit_cf`` decoded with ``convert_categoricals=True``, aligned
        with ``harvest``: its value labels, served in ``Unit_cf`` (a code with
        no label is NA there).  None => ``Unit_cf`` is NA.

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id, j, u, production_obs)``, unique
    (a repeat raises), with columns
        Quantity (float), Quantity_sold (float), Value_sold (float),
        planting_month (Int64), harvest_month (Int64),
        intercropped (boolean), perennial (boolean), and -- only when
        ``sale12`` is given -- Derivation (string: ``SECT12_SALE_DERIVATION``
        on the rows §12 filled, NA elsewhere; ``SECT12_HARVEST_DERIVATION`` on
        the W1 §12 Q3 harvest rows, 3,202 of whose 3,223 carry
        ``SECT12_SALE_DERIVATION`` too: the 2,397 recorded Q6 = No lines and
        the 805 moved sales) or -- only when colmap names
        ``pl_permanent`` -- Derivation (``PERMANENT_CROP_WINDOW_DERIVATION``
        on the permanent-crop rows, NA elsewhere).
        Then, only when colmap names ``kg_estimate``,
        ``Quantity_kg_estimate`` (Float64) and ``Quantity_kg_estimate_source``
        (string), NA on every row that is not a §9 line (GH #2124); and, only
        when it names ``unit_cf``, ``Unit_cf_code`` (Int64) and ``Unit_cf``
        (string), likewise (GH #2194).  And on every row, after
        ``Derivation`` and before those §9-line columns, ``crop_code`` (Int64):
        the wave's own crop code that ``j`` decodes (GH #2133).
    """
    from lsms_library.transformations import U_UNKNOWN

    c = colmap
    crop_map = _eth_crop_label_map_for_wave(t)   # GH #1252: codes drift by wave

    # §9 repeat records (GH #1461): a record identical to an earlier one in
    # EVERY column of the file is that record listed twice, not a second
    # harvest.  Judged on the full raw frame, before anything is projected.
    repeat = harvest.duplicated(keep='first').to_numpy()
    if repeat.any():
        warnings.warn(
            f"Ethiopia/crop_production {t}: dropped {int(repeat.sum())} §9 "
            f"records that repeat an earlier record in every column.  See "
            f"ethiopia.py, '§9 REPEAT RECORDS'.  Build-time only: a warm read "
            f"does not repeat this.",
            Sect9RepeatRecordWarning, stacklevel=2)
    h = harvest[~repeat].copy()
    if unit_labels is not None:
        unit_labels = unit_labels[~repeat]
    if harvest_crop_labels is not None:
        harvest_crop_labels = pd.Series(harvest_crop_labels).iloc[~repeat]
    if unit_cf_labels is not None:
        unit_cf_labels = pd.Series(unit_cf_labels).iloc[~repeat]
    # plot_id identical to plot_features.
    plot_id = (h[c['holder_id']].apply(format_id).astype(str) + '_'
               + h[c['parcel_id']].apply(format_id).astype(str) + '_'
               + h[c['field_id']].apply(format_id).astype(str))
    code = pd.to_numeric(h[c['crop_code']], errors='coerce').astype('Int64')
    # GH #1959 (a): W1 records the harvest as KILOS + GRAMS (registered).
    if c.get('quantity_grams'):
        quantity, harvest_grams = _whole_plus_part(h[c['quantity']], h[c['quantity_grams']], 1000.0,
                                                   blank_whole_is_zero=True)
    else:
        quantity = pd.to_numeric(h[c['quantity']], errors='coerce').astype('Float64')
        harvest_grams = np.zeros(len(h), dtype=bool)

    out = pd.DataFrame({
        't':       t,
        'i':       h[c['hhid']].apply(format_id).values,
        'plot_id': plot_id.values,
        '_holder': h[c['holder_id']].apply(format_id).values,
        '_code':   code.values,
        'j':       code.map(crop_map).astype('string').values,
        'Quantity': quantity.values,
        '_k_grams': harvest_grams,
    })
    # The native line coordinate (GH #1461): see "production_obs" above.
    line_id = c.get('production_id') or 'crop_code'
    line = pd.to_numeric(h[c.get('production_id') or c['crop_code']],
                         errors='coerce').astype('Int64')
    out['production_obs'] = (f'reported:{line_id}:' + line.astype('string')).values

    # The §9 field kilogram estimate (GH #2124; see SECT9_KG_ESTIMATE_COLUMNS),
    # as recorded on this line.  A 0 is served as 0.
    if c.get('kg_estimate'):
        est = pd.to_numeric(h[c['kg_estimate']], errors='coerce').astype('Float64')
        out['Quantity_kg_estimate'] = est.values
        out['Quantity_kg_estimate_source'] = pd.array(
            np.where(est.notna().to_numpy(dtype=bool),
                     c.get('kg_estimate_source') or c['kg_estimate'], None),
            dtype='string')

    # The W2 auxiliary conversion-table unit code (GH #2194; see
    # SECT9_UNIT_CF_COLUMNS), as recorded, and its value label.
    if c.get('unit_cf'):
        out['Unit_cf_code'] = pd.to_numeric(h[c['unit_cf']], errors='coerce').astype('Int64').values
        labels = (pd.Series(unit_cf_labels).to_numpy(dtype=object)
                  if unit_cf_labels is not None else np.full(len(h), None, dtype=object))
        out['Unit_cf'] = pd.array(
            [x if isinstance(x, str) else None for x in labels], dtype='string')

    # Native harvest unit (Preferred Label).  W1 reports kilos directly.
    if unit_labels is not None:
        # ``unit_labels`` is the §9 unit column DECODED to its survey label
        # (caller loads that one column with convert_categoricals=True),
        # aligned row-for-row with ``harvest``.  Normalize through the same
        # pipeline food_acquired uses so it resolves via the shared `u`
        # table.
        out['u'] = _clean_unit_label(
            pd.Series(unit_labels.values, index=h.index)).values
    else:
        # W1 reports kilograms directly (no unit code).
        out['u'] = 'Kg'

    month_wave = t if audit_months else None
    out['harvest_month'] = (_greg_month(h[c['harvest_month']], wave=month_wave).values
                            if c.get('harvest_month') and c['harvest_month'] in h.columns
                            else pd.NA)

    # intercropped: §9 mixed-stand (1=pure -> False, 2=mixed -> True), or
    # plot-roster fallback for W1.
    intercrop_flags = None   # the W1 §3 flags by plot_id, kept for GH #1570's rows
    if c.get('intercrop') and c['intercrop'] in h.columns:
        ic = pd.to_numeric(h[c['intercrop']], errors='coerce').astype('Int64')
        icbool = pd.Series(pd.NA, index=h.index, dtype='boolean')
        icbool = icbool.mask(ic == 1, False).mask(ic == 2, True)
        out['intercropped'] = icbool.values
    elif intercrop is not None and c.get('ic_flag'):
        ic_pid = (intercrop[c['ic_holder_id']].apply(format_id).astype(str) + '_'
                  + intercrop[c['ic_parcel_id']].apply(format_id).astype(str) + '_'
                  + intercrop[c['ic_field_id']].apply(format_id).astype(str))
        flag = pd.to_numeric(intercrop[c['ic_flag']], errors='coerce').astype('Int64')
        icb = pd.Series(pd.NA, index=intercrop.index, dtype='boolean')
        # An unknown comparison must not mask the result (GH #1923).
        icb = icb.mask((flag == 1).fillna(False), False)
        icb = icb.mask((flag == 2).fillna(False), True)
        ic_df = pd.DataFrame({'plot_id': ic_pid.values, 'intercropped': icb.values}) \
            .dropna(subset=['plot_id']).drop_duplicates('plot_id')
        out = out.merge(ic_df, on='plot_id', how='left')
        intercrop_flags = ic_df
    else:
        out['intercropped'] = pd.Series(pd.NA, index=out.index, dtype='boolean')

    # perennial: crop-code property, of the code's meaning IN THIS WAVE
    # (GH #1252: 19 is CACTUS in W1/W2, RED KIDNEY BEANS from W3).
    perennial_codes = _perennial_codes_for_wave(t, crop_map)
    out['perennial'] = out['_code'].map(
        lambda x: (int(x) in perennial_codes) if pd.notna(x) else pd.NA
    ).astype('boolean')

    # planting_month from §4, joined on (plot_id, crop_code).
    if planting is not None and c.get('pl_month'):
        p_pid = (planting[c['holder_id']].apply(format_id).astype(str) + '_'
                 + planting[c['parcel_id']].apply(format_id).astype(str) + '_'
                 + planting[c['field_id']].apply(format_id).astype(str))
        p_code = pd.to_numeric(planting[c['pl_crop_code']], errors='coerce').astype('Int64')
        pm = pd.DataFrame({
            'plot_id': p_pid.values,
            '_code':   p_code.values,
            'planting_month': _greg_month(planting[c['pl_month']], wave=month_wave).values,
        }).dropna(subset=['plot_id', '_code']).drop_duplicates(['plot_id', '_code'])
        out = out.merge(pm, on=['plot_id', '_code'], how='left')
        planting_months = pm
    else:
        out['planting_month'] = pd.Series(pd.NA, index=out.index, dtype='Int64')
        planting_months = None

    # GH #1256 (W4/W5): the post-planting roster's own per-crop permanent /
    # tree flag (PP §4 Q15, ``s4q15``), joined on (plot_id, crop code) like
    # planting_month.  A crop row is permanent only if EVERY §4 line of its
    # key says Yes (1): a key whose §4 lines disagree, or a §9 row with no §4
    # line, is not marked (counted in CONTENTS.org).  Used for the
    # PERMANENT_CROP_WINDOW_DERIVATION stamp below.
    permanent_pairs = None
    if planting is not None and c.get('pl_permanent'):
        n0 = len(out)
        pf = pd.DataFrame({
            'plot_id': (planting[c['holder_id']].apply(format_id).astype(str) + '_'
                        + planting[c['parcel_id']].apply(format_id).astype(str) + '_'
                        + planting[c['field_id']].apply(format_id).astype(str)).values,
            '_holder': planting[c['holder_id']].apply(format_id).astype('string').values,
            '_code': pd.to_numeric(planting[c['pl_crop_code']], errors='coerce').astype('Int64').values,
            '_yes': (pd.to_numeric(planting[c['pl_permanent']], errors='coerce') == 1).values,
        }).dropna(subset=['plot_id', '_code'])
        perm = (pf.groupby(['plot_id', '_code'], as_index=False)['_yes'].all()
                  .rename(columns={'_yes': '_permanent'}))
        # A Farm-level sale has no plot, so its flag is the holder's and crop's: every §4
        # line of them says Yes (GH #1457).
        by_holder = pf.groupby(['_holder', '_code'])['_yes'].all()
        permanent_pairs = by_holder[by_holder].index
        out = out.merge(perm, on=['plot_id', '_code'], how='left')
        assert len(out) == n0, f"{t}: the §4 permanent-flag join changed the row count"
        out['_permanent'] = out['_permanent'].eq(True).to_numpy(dtype=bool)

    # Sales: §11 is (household, holder, crop) grain.  Attach reported
    # sold-qty / sold-value ONLY where (holder, crop) maps to exactly one
    # §9 harvest line (see SALES GRAIN CAVEAT above).
    #
    # Value_sold (Birr) is unit-free and always attachable.  Quantity_sold
    # carries the SALE unit, which need not equal the harvest `u`; since we
    # never convert units, Quantity_sold is attached only on rows whose
    # harvest `u` equals the (single) sale unit reported for that
    # (holder, crop).  Where they differ it stays NaN (no cross-unit fib).
    out['Quantity_sold'] = pd.Series(pd.NA, index=out.index, dtype='Float64')
    out['Value_sold'] = pd.Series(pd.NA, index=out.index, dtype='Float64')
    placed11 = None
    if sale is not None and c.get('s_qty'):
        s = sale.copy()
        s_code = pd.to_numeric(s[c['s_crop_code']], errors='coerce').astype('Int64')
        s_holder = s[c['holder_id']].apply(format_id)
        sold_flag = (pd.to_numeric(s[c['s_sold_flag']], errors='coerce').astype('Int64')
                     if c.get('s_sold_flag') and c['s_sold_flag'] in s.columns else None)
        qty = pd.to_numeric(s[c['s_qty']], errors='coerce')
        val = (pd.to_numeric(s[c['s_value']], errors='coerce')
               if c.get('s_value') and c['s_value'] in s.columns else pd.NA)
        # GH #1959 (a) / (b): W1 and W2 record the sale quantity as KILOS + GRAMS,
        # W1 the value as BIRR + BIRR DECIMAL (registered derivations).
        grams = np.zeros(len(s), dtype=bool)
        decimal = np.zeros(len(s), dtype=bool)
        if c.get('s_qty_grams'):
            qty, grams = _whole_plus_part(s[c['s_qty']], s[c['s_qty_grams']], 1000.0,
                                          blank_whole_is_zero=True)
        if c.get('s_value_decimal'):
            val, decimal = _whole_plus_part(s[c['s_value']], s[c['s_value_decimal']], 100.0,
                                            blank_whole_is_zero=False)
        # sale unit label: pre-decoded labels (s_unit_labels) where the
        # sale unit is a coded column (W3-W5), else 'Kg' (W1/W2: the
        # instrument fixes the sale quantity in kilos).
        #
        # GH #1253 (c): a BLANK coded sale unit is NOT read as Kg.  In
        # W3-W5 the unit is blank essentially only behind Q1 = No (the
        # skip; raw lines: W3 6,181 of 6,181 blank units, W4 6,724 of 6,730
        # -- 5 have no flag, 1 is a Yes with quantity 0 --, W5 4,768 of 4,774
        # -- 6 Yes lines with quantity 0), and no line in any wave carries a
        # positive quantity with a blank unit.  Filling it with 'Kg' attached a "No"'s zero quantity
        # to the row's Quantity_sold ONLY when the harvest happened to be in
        # Kg (W3/W4/W5: 542 / 816 / 819 served rows) and to no other row --
        # a served zero decided by the harvest unit.  The unit stays NA,
        # and a line with no sale unit attaches no Quantity_sold (Value_sold,
        # being unit-free, still attaches): the rule the §12 path in this
        # same function already follows (GH #820), and the #1041 precedent
        # that an unrecorded unit is never a real one.  NA rather than the
        # 'Unknown' sentinel because the sale unit is not an index level
        # here (it is only a join key); the served table is identical
        # either way.
        if sale_unit_labels is not None:
            s_unit = _clean_unit_label(
                pd.Series(sale_unit_labels.values, index=s.index))
        else:
            s_unit = pd.Series('Kg', index=s.index)
        sdf = pd.DataFrame({
            '_hh':     s[c['hhid']].apply(format_id).values,
            '_holder': s_holder.values,
            '_code':   s_code.values,
            '_sunit':  s_unit.values,
            'Quantity_sold': qty.values,
            'Value_sold': val if np.isscalar(val) else val.values,
            '_grams': grams, '_decimal': decimal,
        })
        if sold_flag is not None:
            # GH #1253 (b): Q1 = 2 ("No", skip) reads a BLANK sale cell as a
            # sale of 0 -- and nothing else.  A value recorded beside the
            # "No" is kept as reported (it used to be overwritten with 0:
            # W1 has one such line, a positive Q3 quantity).  The same reading
            # as §12's (`derive_sect12_sale`); a missing flag zeroes nothing
            # (#1250's rule: only a positive "No" is a zero).
            q_read, v_read = _no_sale_reading(
                sold_flag.values, sdf['Quantity_sold'], sdf['Value_sold'])
            sdf['Quantity_sold'] = q_read.to_numpy(dtype=float, na_value=np.nan)
            sdf['Value_sold'] = v_read.to_numpy(dtype=float, na_value=np.nan)
        sdf = sdf.dropna(subset=['_holder', '_code'])
        # Aggregate to (holder, crop): sum Value_sold (unit-free); for
        # Quantity_sold sum WITHIN each sale unit and keep the per-unit
        # breakdown so we can match it against the harvest `u`.
        #
        # GH #1253 (a): ``sum(min_count=1)`` -- a group whose cells are ALL
        # blank stays NaN.  A bare ``.sum()`` served it as a sale of 0
        # (46 / 9 / 0 / 9 / 8 (holder, crop) groups' Value_sold in W1-W5):
        # a missing answer served as "sold nothing" (the class of #1250 /
        # #1184; precedent Panama/2008/_/food_acquired.py, GH #905).
        # Vectorised on purpose -- a per-group Python callable makes pandas
        # deepcopy ``attrs`` once per group (CLAUDE.md, GH #871).
        vagg = sdf.groupby(['_holder', '_code'], as_index=False)['Value_sold'].sum(min_count=1)
        # A line with no recorded sale unit (NA, see (c) above) attaches no
        # quantity: dropped here EXPLICITLY, not by groupby's dropna.
        qagg = (sdf.dropna(subset=['_sunit'])
                   .groupby(['_holder', '_code', '_sunit'], as_index=False)['Quantity_sold']
                   .sum(min_count=1))
        # Count §9 lines per (holder, crop); attach only when 1.
        nlines = _s9_lines_per_holder_crop(out)
        # Where each §11 sale goes (GH #1457); the Farm-level rows join below.
        placed11 = derive_hh_crop_sale_attachment(sdf[_is_sale(sdf).to_numpy()], nlines)
        keep = nlines[nlines['_nlines'] == 1][['_holder', '_code']]
        vagg = vagg.merge(keep, on=['_holder', '_code'], how='inner')
        qagg = qagg.merge(keep, on=['_holder', '_code'], how='inner')
        out = out.drop(columns=['Quantity_sold', 'Value_sold'])
        out = out.merge(vagg, on=['_holder', '_code'], how='left')
        # Quantity_sold joins additionally on the unit (harvest u == sale unit).
        out = out.merge(
            qagg.rename(columns={'_sunit': 'u'}),
            on=['_holder', '_code', 'u'], how='left')
        # The one served line takes it, not a line the filter below removes (GH #1457).
        out.loc[~_s9_line_is_served(out), ['Quantity_sold', 'Value_sold']] = np.nan
        # GH #1959 (c): the holder-crop's one served row, if its sale quantity is in
        # another unit, serves that quantity in its own Unit_sold, beside the sale's
        # value or its blank (registered).
        on_row = (placed11.loc[placed11['attached'], ['_holder', '_code', 'Quantity_sold', 'Unit_sold']]
                  .drop_duplicates(['_holder', '_code'])
                  .rename(columns={'Quantity_sold': '_sq', 'Unit_sold': '_su'}))
        out = out.reset_index(drop=True)
        fq = out[['_holder', '_code']].merge(on_row, on=['_holder', '_code'], how='left')
        assert len(fq) == len(out), f"{t}: the §11 fill join changed the row count"
        r = derive_sale_quantity_in_sale_unit(out['Quantity_sold'], fq['_sq'], fq['_su'])
        fill = r['filled'].to_numpy(dtype=bool) & np.asarray(_s9_line_is_served(out), dtype=bool)
        if fill.any():
            out.loc[fill, 'Quantity_sold'] = r.loc[fill, 'Quantity_sold'].astype(float).to_numpy()
        out['_fill_unit'] = r['Unit_sold'].where(fill, pd.NA).astype('string').to_numpy()
        out['_k_fill'] = fill

    # §12 (W1-W3): the tree/fruit/vegetable/root-crop sale module, which §11
    # excludes by its own header.  Fills only what §11 left empty (GH #820).
    rep12 = None
    if sale12 is not None:
        out, rep12 = _attach_sect12_sales(t, out, sale12, c,
                                          sale12_unit_labels=sale12_unit_labels,
                                          sale=sale)
        rep12_farm = rep12['_farm']

    # W1 §12 Q3 harvest rows (GH #1570): classify every §12 line now, against the
    # raw §9 lines; the rows join the frame with the Farm-level rows, after every
    # filter and stamp, so nothing above sees them.
    lines12 = None
    if sale12 is not None and c.get('s12_harvest'):
        if planting is None:
            raise ValueError(f"crop_production {t}: the §12 harvest rows are keyed to a "
                             f"§4 field, and no §4 file was given")
        lines12 = _sect12_harvest_lines(
            t, sale12, planting, _s9_crop_keys(h, c, harvest_crop_labels), c, crop_map,
            sale=sale)
        # A sale is exactly a Farm-level carrier of _attach_sect12_sales: the ones
        # that stay there and the ones that move onto their field row (GH #1570,
        # R31(iv)); no line that is not a sale is one.
        carried = set(zip(rep12_farm['_holder'].astype('string'),
                          rep12_farm['_code'].astype('Int64')))
        pairs = lambda k: set(zip(lines12.loc[lines12['class'] == k, '_holder'],
                                  lines12.loc[lines12['class'] == k, '_code']))
        assert (pairs('sale_at_farm_level') | pairs('served_sale')) <= carried, \
            f"{t}: a §12 sale held for, or moved from, its Farm-level row has none"
        assert not ((pairs('served') | pairs('no_q3')) & carried), \
            f"{t}: a §12 line that is not a sale has a Farm-level sale row"
        _report_sect12_harvest(t, lines12)

    out = out.dropna(subset=['i', 'plot_id', 'j'])
    # `u` is an index level (cannot be null).  A row may legitimately
    # report a quantity with an unrecorded unit -> tag it U_UNKNOWN (#1043),
    # distinct from a recorded Other (Specify) response; rows with no unit and
    # NOTHING to serve -- no quantity, no sold quantity, no sale value --
    # are empty placeholders -> drop.
    #
    # A row carrying a sale VALUE is never dropped (@ligon ruling,
    # 2026-10-23, on the GH #820 review's finding): this filter used to
    # ignore Value_sold, so a §9 row with no unit and no quantity lost the
    # §11 or §12 sale attached to it (§11: 1 / 2 / 27 / 32 rows with a
    # positive value in W2-W5; §12: 29 positive lines, 11,339 Birr).  Such a
    # row is now served with u = U_UNKNOWN (the no-unit tag above)
    # and only its Value_sold, which is unit-free.
    empty_u = out['u'].isna()
    out = out[~(empty_u & out['Quantity'].isna()
                & out['Quantity_sold'].isna() & out['Value_sold'].isna())]
    if rep12 is not None:
        # The private keys are still on the frame: the §12 report needs them
        # to tell an attached line that SURVIVED the two filters above from
        # one whose every row they removed.
        _report_sect12_sales(t, rep12, out)
    if '_permanent' in out.columns:
        # GH #1256: W4/W5 put a PERMANENT crop's harvest (§9 Q4/Q5, "for
        # permanent crop harvested between March 10, 2018 to March 9, 2019";
        # ESPS-5: March 10, 2021 to March 9, 2022)
        # and its sales (§11, "FOR PERMANENT CROPS PLEASE INCLUDE CROP
        # HARVESTED BETWEEN ...") on a fixed 12-month window, served beside
        # season rows.  Stamped on every row the §4 roster flags permanent
        # that serves one of those numbers -- after every filter above, so
        # the stamp rides only on served rows.  The values are not touched
        # (`derive_permanent_crop_window` is the identity).
        win = (out['_permanent'].to_numpy(dtype=bool)
               & out[['Quantity', 'Quantity_sold', 'Value_sold']].notna().any(axis=1).to_numpy())
        stamp = (out['Derivation'].astype('string') if 'Derivation' in out.columns
                 else pd.Series(pd.NA, index=out.index, dtype='string'))
        assert stamp[win].isna().all(), f"{t}: a row already carries a Derivation"
        stamp[win] = PERMANENT_CROP_WINDOW_DERIVATION
        out['Derivation'] = stamp
        out = out.drop(columns=['_permanent'])
    # GH #1457: the §11 keys on the one §9 row holding the sale, after every filter and
    # beside a window key; then every sale no §9 row holds, on its own row.
    out['Unit_sold'] = out['u'].astype('string').where(
        pd.to_numeric(out['Quantity_sold'], errors='coerce').astype('float64').gt(0).to_numpy(),
        pd.NA)
    # GH #1959 (c) / (d): a quantity served in the sale's own unit says so.
    if '_fill_unit' in out.columns:
        fu = out['_fill_unit'].astype('string')
        out['Unit_sold'] = fu.where(fu.notna(), out['Unit_sold'])
    farm_rows = []
    if placed11 is not None:
        on_row = placed11[placed11['attached']]
        hit = out[['_holder', '_code']].astype({'_holder': 'string'}).merge(
            on_row[['_holder', '_code', 'Derivation']].drop_duplicates(['_holder', '_code']).rename(
                columns={'Derivation': '_sale_key'}), on=['_holder', '_code'], how='left')['_sale_key']
        have = (out['Derivation'].astype('string') if 'Derivation' in out.columns
                else pd.Series(pd.NA, index=out.index, dtype='string')).reset_index(drop=True)
        from lsms_library.derivations import union_keys
        # A row holds its sale when it serves a positive quantity or value; a quantity
        # in another unit is served in its own Unit_sold (GH #1959 (c)), unconverted.
        holds = _is_sale(out).to_numpy(dtype=bool)
        out['Derivation'] = pd.array(
            [union_keys((a, b)) if on and pd.notna(b) else a
             for a, b, on in zip(have, hit, holds)], dtype='string')
        farm_rows.append(_farm_level_rows(t, placed11, 's11', crop_map, perennial_codes,
                                          U_UNKNOWN, permanent=permanent_pairs))
    out = _stamp_unit_facts(out)
    moved12 = None
    if rep12 is not None and sale12 is not None:
        if len(rep12_farm):
            farm12 = _farm_level_rows(
                t, derive_hh_crop_sale_attachment(rep12_farm, _none_lines()),
                's12', crop_map, perennial_codes, U_UNKNOWN, derivation=SECT12_SALE_DERIVATION)
            if lines12 is not None:
                # GH #1570, R31(iv): an eligible W1 sale that records Q3 leaves its
                # Farm-level row; its sale rides on its field row instead.
                farm12, moved12 = _move_sect12_sales(t, farm12, lines12)
            farm_rows.append(farm12)
    if lines12 is not None:
        h12 = _sect12_harvest_rows(t, lines12, crop_map, perennial_codes,
                                   planting_months=planting_months,
                                   intercrop_flags=intercrop_flags, moved_sales=moved12)
        h12 = _pad_sect9_line_columns(h12, out)
        assert set(h12.columns) == set(out.columns), \
            (sorted(set(h12.columns) ^ set(out.columns)))
        farm_rows.append(h12)
    farm_rows = [_pad_sect9_line_columns(f, out) for f in farm_rows if len(f)]
    if farm_rows:
        # In the §9 frame's dtypes, so adding them moves no existing column's dtype.
        measures = {c: out[c].dtype for c in ('Quantity', 'Quantity_sold', 'Value_sold')}
        out = pd.concat([out] + [f[out.columns].astype(measures) for f in farm_rows],
                        ignore_index=True)
    # GH #2133 (ruling A3): the wave's own crop code, served beside the folded label
    # ``j`` on every row (every builder above carries it), so a shipped table keyed
    # on the code reaches KALE 56 and SPINACH 69, which ``j`` reads as Leafy Greens.
    out = out.drop(columns=['_holder']).rename(columns={'_code': CROP_CODE_COLUMN})
    out[CROP_CODE_COLUMN] = pd.to_numeric(out[CROP_CODE_COLUMN], errors='raise').astype('Int64')
    if out[CROP_CODE_COLUMN].isna().any():
        raise ValueError(f"crop_production {t}: a served row has no crop code")
    out['u'] = out['u'].fillna(U_UNKNOWN)
    # production_obs names every line, so a repeat is a source defect: raise,
    # never reduce (GH #1461; the Tanzania GH #637 / Niger GH #1360 rule).
    if out['production_obs'].isna().any():
        raise ValueError(f"crop_production {t}: a served §9 line has no line id")
    out = out.set_index(['t', 'i', 'plot_id', 'j', 'u', 'production_obs'])
    if not out.index.is_unique:
        raise ValueError(
            f"crop_production {t}: production_obs does not identify every §9 "
            f"line ({int(out.index.duplicated().sum())} repeated)")
    # Stable column order.  `Derivation` exists only where §12 was read
    # (W1-W3: its registry key on the rows §12 filled) or the §4 permanent
    # flag was (W4/W5: the window key on permanent-crop rows); NA elsewhere.
    cols = ['Quantity', 'Quantity_sold', 'Value_sold', 'Unit_sold',
            'planting_month', 'harvest_month', 'intercropped', 'perennial']
    if 'Derivation' in out.columns:
        cols.append('Derivation')
    cols.append(CROP_CODE_COLUMN)
    cols += [col for col in SECT9_LINE_COLUMNS if col in out.columns]
    out = out[cols]
    return out


def kg_estimate_receipt(crop_production, **harvest_kg_factors_kwargs):
    """The §9 field kilogram estimate beside the factor ``harvest_kg`` applies.

    GH #2124.  *crop_production* is the served table
    (``Country('Ethiopia').crop_production()``, or any frame shaped like it).
    Returns its rows that carry a ``Quantity_kg_estimate``, on the same index
    (so ``production_obs`` and the native unit ``u`` are in it), with

    ``Quantity``, ``Quantity_kg_estimate``, ``Quantity_kg_estimate_source``
        as served;
    ``kg_per_unit``, ``KgFactorSource``
        what :func:`lsms_library.transformations.harvest_kg_factors` resolves for
        the row from *crop_production* and *harvest_kg_factors_kwargs* (pass
        ``shipped_factors=crop_conversion_factors()`` to apply the WB tables);
    ``Quantity_kg_applied``
        ``Quantity * kg_per_unit``, the row's kilograms in ``harvest_kg`` (NaN
        where no rung serves it);
    ``estimate_ratio``
        ``Quantity_kg_estimate / Quantity_kg_applied`` (NaN where the applied
        kilograms are not positive).

    A receipt, not a rung.  The factors are computed on *crop_production*
    exactly as ``harvest_kg`` computes them, and no rung reads the estimate.
    """
    from lsms_library.transformations import harvest_kg_factors

    cp = crop_production
    if 'Quantity_kg_estimate' not in cp.columns:
        raise KeyError("kg_estimate_receipt: no Quantity_kg_estimate column "
                       "(W2-W5 crop_production carry it; GH #2124)")
    f = harvest_kg_factors(cp, **harvest_kg_factors_kwargs)
    out = cp[['Quantity', 'Quantity_kg_estimate', 'Quantity_kg_estimate_source']].copy()
    out['kg_per_unit'] = f['kg_per_unit'].to_numpy(dtype='float64', na_value=np.nan)
    out['KgFactorSource'] = f['KgFactorSource'].to_numpy()
    qty = pd.to_numeric(out['Quantity'], errors='coerce').to_numpy(dtype='float64', na_value=np.nan)
    applied = qty * out['kg_per_unit'].to_numpy()
    est = pd.to_numeric(out['Quantity_kg_estimate'], errors='coerce').to_numpy(
        dtype='float64', na_value=np.nan)
    out['Quantity_kg_applied'] = applied
    with np.errstate(divide='ignore', invalid='ignore'):
        out['estimate_ratio'] = np.where(applied > 0, est / applied, np.nan)
    return out[~np.isnan(est)]


#: Where :func:`crop_cf_candidates` looks: W2, the one wave whose §9 carries an
#: auxiliary conversion-table unit code (GH #2194).
CROP_CF_CANDIDATE_WAVE = '2013-14'
#: The reported harvest unit the candidate covers.
CROP_CF_CANDIDATE_UNIT = 'Other (Specify)'


def _axis_values(df, name):
    """*name* as an index level or a column, positionally, as an object array."""
    if name in df.index.names:
        return np.asarray(df.index.get_level_values(name), dtype=object)
    return np.asarray(df[name], dtype=object)


def crop_cf_candidates(crop_production, table=None):
    """The WB Crop_CF factor a W2 Other harvest's auxiliary unit code names.

    GH #2194.  *crop_production* is the served table (or any frame shaped
    like it).  Returns its 2013-14 rows whose reported unit ``u`` is
    ``Other (Specify)``, on the same index, with

    ``Quantity``, ``Unit_cf_code``, ``Unit_cf``
        as served: the reported harvest in its reported unit, and the
        auxiliary conversion-table unit code ``ph_s9q04_b_cf`` with its label;
    ``crop_code``
        the ORIGINAL W2 crop code, read from ``production_obs``
        (``reported:crop_code:<n>``), so KALE and SPINACH, which ``j`` folds onto
        Leafy Greens, keep their own factors (GH #2133);
    ``cf_unit``
        the table's unit label for that code (``_clean_unit_label``);
    ``KgFactor_candidate``
        the NATIONAL factor (``mean_cf_nat``) for (crop code, unit code) in
        ``Crop_CF_Wave2`` as :func:`_crop_cf_table` reads it (its de-duplication
        rule applies), where ``candidate_status`` is ``candidate``, else NaN;
    ``candidate_status``
        ``no_unit_code`` (none recorded: a missing key stays missing),
        ``no_crop_code``, ``no_factor`` (no table row), ``factor_not_positive``,
        ``unit_label_differs`` (the label served is not the table's for that
        code), ``screened`` (refused by
        :func:`lsms_library.transformations._screen_reported_factors`, judged
        against the AUXILIARY unit, which the factor converts), or
        ``candidate``;
    ``Source``
        ``'<table Source>, national mean_cf_nat'`` on a candidate, else NA;
    ``Quantity_kg_candidate``
        ``Quantity * KgFactor_candidate``;
    ``Quantity_kg_estimate``, ``candidate_over_estimate``
        the field kilogram estimate (GH #2124) where the frame carries it, and
        ``Quantity_kg_candidate / Quantity_kg_estimate`` (NaN unless the
        estimate is positive).

    A candidate, not a weight.  This follows the GH #852 convention for WB
    shipped factors (see :func:`crop_conversion_factors`): a shipped factor is
    applied at read time and never written to ``crop_production``, and here it
    is not applied at all (maintainer ruling on GH #2194, 2026-12-21).  So
    nothing here is stored or reaches ``harvest_kg``, and the choice of weight
    stays the caller's.  A sale keeps its own unit: W2 records it in kilos,
    a sold quantity attaches only to a harvest recorded in the sale's unit,
    and nothing here reads ``Quantity_sold``.
    *table* (default ``_crop_cf_table('2013-14')``) is for tests.
    """
    from lsms_library.transformations import _screen_reported_factors

    cp = crop_production
    for col in SECT9_UNIT_CF_COLUMNS:
        if col not in cp.columns:
            raise KeyError(f"crop_cf_candidates: no {col} column "
                           f"(2013-14 crop_production carries it; GH #2194)")
    rows = ((pd.Series(_axis_values(cp, 't')).astype(str) == CROP_CF_CANDIDATE_WAVE)
            & (pd.Series(_axis_values(cp, 'u')).astype(str) == CROP_CF_CANDIDATE_UNIT)).to_numpy()
    sub = cp[rows]
    obs = pd.Series(_axis_values(sub, 'production_obs')).astype('string')
    crop = pd.to_numeric(obs.str.extract(r'^reported:crop_code:(\d+)$')[0],
                         errors='coerce').astype('Int64')
    code = sub['Unit_cf_code'].astype('Int64').reset_index(drop=True)

    tab = _crop_cf_table(CROP_CF_CANDIDATE_WAVE) if table is None else table
    nat = tab[tab['_national'].astype(bool)][['crop_code', 'unit_cd', 'u', 'KgFactor', 'Source']]
    keys = pd.DataFrame({'crop_code': crop.to_numpy(), 'unit_cd': code.to_numpy()})
    m = keys.merge(nat, on=['crop_code', 'unit_cd'], how='left', validate='many_to_one',
                   indicator=True)
    factor = pd.to_numeric(m['KgFactor'], errors='coerce').to_numpy(dtype='float64')
    aux_u = _clean_unit_label(sub['Unit_cf'].reset_index(drop=True))
    label_ok = (aux_u.astype('string') == m['u'].astype('string')).fillna(False).to_numpy(dtype=bool)
    _, rejected = _screen_reported_factors(pd.DataFrame({'u': aux_u.to_numpy()}), factor)
    status = np.select(
        [code.isna().to_numpy(), crop.isna().to_numpy(), (m['_merge'] != 'both').to_numpy(),
         ~(factor > 0), ~label_ok, np.asarray(rejected, dtype=bool)],
        ['no_unit_code', 'no_crop_code', 'no_factor', 'factor_not_positive',
         'unit_label_differs', 'screened'], default='candidate')
    ok = status == 'candidate'

    out = sub[['Quantity', 'Unit_cf_code', 'Unit_cf']].copy()
    out['crop_code'] = crop.to_numpy()
    out['cf_unit'] = pd.array(m['u'].astype('string').to_numpy(), dtype='string')
    out['KgFactor_candidate'] = np.where(ok, factor, np.nan)
    out['candidate_status'] = pd.array(status, dtype='string')
    out['Source'] = pd.array(np.where(ok, m['Source'].astype(str) + ', national mean_cf_nat', None),
                             dtype='string')
    qty = pd.to_numeric(out['Quantity'], errors='coerce').to_numpy(dtype='float64', na_value=np.nan)
    out['Quantity_kg_candidate'] = qty * out['KgFactor_candidate'].to_numpy()
    if 'Quantity_kg_estimate' in sub.columns:
        est = pd.to_numeric(sub['Quantity_kg_estimate'], errors='coerce').to_numpy(
            dtype='float64', na_value=np.nan)
        out['Quantity_kg_estimate'] = est
        with np.errstate(divide='ignore', invalid='ignore'):
            out['candidate_over_estimate'] = np.where(
                est > 0, out['Quantity_kg_candidate'].to_numpy() / est, np.nan)
    return out


# plot_inputs (GAP 2 — item-level ag inputs at (t, i, plot, input, j))
# ---------------------------------------------------------------------
#
# ESS records the inputs applied to a plot in the post-planting (pp) round
# across three sections, at THREE DIFFERENT GRAINS:
#
#   §3 plot roster (sect3_pp)  : ONE ROW PER FIELD.  Inorganic-fertilizer
#       use + reported kg per type (Urea / DAP / NPS), and organic-fertilizer
#       use dummies (Manure / Compost / Other Organic).  Fertilizer is a
#       PLOT-LEVEL input (no crop) -> these rows carry j = WHOLE_PLOT_SENTINEL.
#   §4 planting (sect4_pp)     : ONE ROW PER (FIELD, CROP).  Seed quantity
#       (kg) + the improved-seed flag (W2-W5; for W1 the seed quantity lives
#       in §5).  Pesticide use (a plot-crop dummy).  These are CROP-specific
#       -> j = the crop Preferred Label.
#   §5 seed (sect5_pp)         : seed PURCHASE detail (purchased y/n, purchased
#       qty kg, and, for W1, the seed quantity itself).  W1's §5 is at
#       (field, crop) grain; W2-W5's §5 is at (HOLDER, crop) grain (no
#       field_id), so its purchased columns attach to the §4 plot-crop seed
#       rows ONLY where the (holder, crop) maps to exactly ONE plot
#       (the same SALES GRAIN CAVEAT crop_production uses for §11 sales).
#
# We emit ONE ROW PER (plot, input[, crop]) carrying only REPORTED,
# item-level fields:
#   input               input identity (Preferred Label via harmonize_input)
#   Quantity            reported applied quantity (native unit u; kg here)
#   u                   native unit ('Kg' for every ESS input quantity)
#   Purchased           was the input purchased (nullable bool; seed rows)
#   Quantity_purchased  reported purchased quantity (kg; seed rows)
#   Improved            improved-seed flag (nullable bool; seed rows only)
#
# NO unit->kg re-conversion (the source already reports kg), NO nitrogen_kg
# / seed_kg sums, NO any-use roll-up flags, NO fertilizer totals -- those are
# transformations over these item rows (GAP 2 / GAP 7), not stored columns.
#
# Grain / IDs: plot_id == format_id(holder_id)_format_id(parcel_id)_
# format_id(field_id) and i == format_id(household_id[2]), IDENTICAL to
# plot_features / crop_production (so plot_inputs joins them on (t, i, plot)).
# crop labels reuse harmonize_crop (== the food Preferred Labels) so seed/
# pesticide rows' j joins crop_production.j and food_acquired.j.
#
# WHOLE_PLOT_SENTINEL: a plot-level (non-crop) input cannot carry a real
# crop label, but `j` is an index level (no nulls allowed; crop_production
# fills its `u` level the same way).  We tag those rows with a reserved,
# clearly-non-crop label so the index stays clean and the crop axis is never
# silently corrupted; downstream code selects crop-specific inputs with
# `j != '(not crop-specific)'` (GH #1119; task ledger §§3–4).
WHOLE_PLOT_SENTINEL = '(not crop-specific)'

# Reported nitrogen-fertilizer types whose kg is recorded per plot in §3.
# (N-content factors live in transformations, NEVER here.)
PLOT_INPUT_FERTILIZERS = ('Urea', 'DAP', 'NPS')
PLOT_INPUT_ORGANICS = ('Manure', 'Compost', 'Other Organic')


def _eth_input_label_map():
    """Load the code-keyed harmonize_input table -> {code: Preferred Label}.

    The table documents the shared ESS input taxonomy (Seed / Urea / DAP /
    NPS / Manure / Compost / Other Organic / Pesticide).  Labels are emitted
    directly in-script (as crop_production does for crops), so the table is
    the authoritative label source and a cross-country reference -- not a
    runtime auto-mapping (the index level is named ``input``, the table
    ``harmonize_input``, so the name-match auto-mapper does not fire)."""
    return _harmonize_code_label('harmonize_input')


def _yesno_bool(series, yes=1, no=2):
    """Recode an ESS 1=Yes / 2=No code Series to nullable boolean."""
    n = pd.to_numeric(series, errors='coerce').astype('Int64')
    out = pd.Series(pd.NA, index=n.index, dtype='boolean')
    return out.mask(n == yes, True).mask(n == no, False)


def _plot_id_from(df, c, holder='holder_id', parcel='parcel_id', field='field_id'):
    """holder_parcel_field plot_id, identical to plot_features/crop_production."""
    return (df[c[holder]].apply(format_id).astype(str) + '_'
            + df[c[parcel]].apply(format_id).astype(str) + '_'
            + df[c[field]].apply(format_id).astype(str))


# Section 4 of the post-planting interview. Q2 is the stand, Q3 the
# percentage planted with this crop. The line identifier changes in W4.
_PLANTING_ROSTERS = {
    '2011-12': ('sect4_pp_w1.dta', 'pp_s4q02', 'crop_code'),
    '2013-14': ('sect4_pp_w2.dta', 'pp_s4q02', 'crop_code'),
    '2015-16': ('sect4_pp_w3.dta', 'pp_s4q02', 'crop_code'),
    '2018-19': ('sect4_pp_w4.dta', 's4q02', 'crop_id'),
    '2021-22': ('sect4_pp_w5.dta', 's4q02', 'crop_id'),
}


def plantings(df):
    """Keep each Section 4 observation, including empty or contradictory stands."""
    from lsms_library.farm_participation import read_labels
    from lsms_library.paths import countries_root

    waves = df.index.get_level_values('t').unique()
    if len(waves) != 1 or waves[0] not in _PLANTING_ROSTERS:
        raise ValueError('Ethiopia plantings requires one post-planting wave')
    t = waves[0]
    filename, question, line = _PLANTING_ROSTERS[t]
    field = ['holder_id', 'parcel_id', 'field_id']
    if list(df.index.names) != ['t', 'i', *field, line]:
        raise ValueError(f'{filename}: unexpected Section 4 key')
    if not df.index.is_unique or df.index.to_frame(index=False).isna().any(axis=None):
        raise ValueError(f'{filename}: missing or repeated Section 4 key')
    rows = df.reset_index()
    rows['plot_id'] = _plot_id_from(rows, {k: k for k in field})
    rows['season'] = 'post-planting'
    coordinate = pd.to_numeric(rows[line]).astype('Int64')
    rows['planting_obs'] = 'reported:' + line + ':' + coordinate.astype('string')

    # W1–3 identify a line by crop code. W4–5 may repeat a code on one field.
    code = coordinate if line == 'crop_code' else rows['CropCode'].astype('Int64')
    crops = _eth_crop_label_map_for_wave(t)
    crops.update({k: name for (wave, k), name in
                  _harmonize_wave_keyed('harmonize_planting_crop').items() if wave == t})
    rows['CropCode'] = code
    rows['j'] = code.map(crops).astype('string').fillna('unknown_crop')
    # Grazing, forest and other land. W1 code 86 also conflicts across visits.
    land = code.isin([85, 89, 90, 99]) | (code.eq(86) & (t == '2011-12'))
    rows['LandUseConflict'] = land.astype('boolean').where(code.notna())

    labels = read_labels(countries_root() / 'Ethiopia' / t / 'Data' / filename)[question]
    stand = rows['StandCode'].astype('Int64')
    names = stand.astype('string').map(labels).astype('string')
    if (stand.notna() & (names.isna() | ~stand.isin([1, 2, 3]))).any():
        raise ValueError(f'{filename}: unknown Section 4 stand code')
    rows['StandCode'] = stand
    rows['Stand'] = names
    rows['intercropped'] = stand.eq(2).where(stand.isin([1, 2]))
    rows['percent_planted'] = rows['percent_planted'].astype('Float64')
    # Section 3 measures the field across land uses. Section 4 asks no
    # question about the total area planted. Never infer 100 from a pure stand.
    rows['PlotAreaPlanted'] = pd.Series(pd.NA, index=rows.index, dtype='Float64')
    rows['AreaUnit'] = pd.Series(pd.NA, index=rows.index, dtype='string')
    result = rows.set_index(['t', 'i', 'plot_id', 'j', 'season', 'planting_obs'])
    if not result.index.is_unique:
        raise ValueError(f'{filename}: repeated planting observation after forming plot_id')
    return result[['PlotAreaPlanted', 'AreaUnit', 'CropCode', 'StandCode', 'Stand',
                   'intercropped', 'percent_planted', 'LandUseConflict']]


def _purchase_value(df, col):
    """The recorded value of a purchase (Birr) in ``df[col]``, unedited (#2395).

    All <NA> where the wave names no such question; KeyError where it names one
    the file does not carry.  ESS 2018-19 ships urea's as text, with five answers
    that are not numbers ('21o'): those are <NA>, never a guessed amount.
    """
    if col is None:
        return pd.Series(pd.NA, index=df.index, dtype='Float64')
    return pd.to_numeric(df[col], errors='coerce').astype('Float64')


#: ``plot_id`` of a household's purchase that no one plot carries (Mali's P8 marker).
FARM_LEVEL = 'Farm-level'

#: The ESS "other inorganic / blended" fertilizer question.  Nigeria's label, not the
#: ``Other Fertilizer`` of Tanzania and Malawi: ``nitrogen_kg`` keys that one at a share
#: of 0, so it would serve 0 kg of nitrogen on a plot whose blend is not known.
OTHER_FERTILIZER = 'Other Inorganic Fertilizer'

#: Registry key of a fertilizer payment served divided by 100 (#2395).
PAYMENT_HUNDREDFOLD_KEY = 'Ethiopia::plot_inputs::payment-hundredfold'

#: Lines the rule names and that are divided, by wave and input.  Ruled for all three
#: waves (2026-12-24).
PAYMENT_HUNDREDFOLD = {
    '2013-14': {'Urea': 7, 'DAP': 1},
    '2015-16': {'Urea': 19, 'DAP': 1, 'NPS': 56},
    '2018-19': {'DAP': 4},
}

#: Lines the rule names too, read one by one and served as recorded (CONTENTS.org says why).
#: The rule runs on every fertilizer whose payment a wave records.  Any count but the ones
#: in these two tables, 0 where neither names the input, stops the build.
PAYMENT_HUNDREDFOLD_LEFT = {
    '2015-16': {OTHER_FERTILIZER: 1},
    '2018-19': {'NPS': 1},
    '2021-22': {'NPS': 1},
}

#: The same slip in seed payments: key, and the lines divided (2015-16 only; ruled 2026-12-24).
SEED_PAYMENT_HUNDREDFOLD_KEY = 'Ethiopia::plot_inputs::seed-payment-hundredfold'
SEED_PAYMENT_HUNDREDFOLD = {'2015-16': 21}

#: Section 3 of those waves: file, household, EA, {input: (kg used, kg bought, Birr)}.
_FERTILIZER_PAYMENT_COLUMNS = {
    '2013-14': ('sect3_pp_w2.dta', 'household_id2', 'ea_id2', {
        'Urea': ('pp_s3q16_a', 'pp_s3q16c', 'pp_s3q16d'),
        'DAP': ('pp_s3q19_a', 'pp_s3q19c', 'pp_s3q19d')}),
    '2015-16': ('sect3_pp_w3.dta', 'household_id2', 'ea_id', {
        'Urea': ('pp_s3q16', 'pp_s3q16c', 'pp_s3q16d'),
        'DAP': ('pp_s3q19', 'pp_s3q19c', 'pp_s3q19d'),
        'NPS': ('pp_s3q20a_2', 'pp_s3q20a_4', 'pp_s3q20a_5')}),
    '2018-19': ('sect3_pp_w4.dta', 'household_id', 'ea_id', {
        'DAP': ('s3q22a', 's3q22c', 's3q22d')}),
}


class PaymentScaleError(Exception):
    """The hundredfold rule names other lines than the ones it was reviewed on.
    An ``Exception``, not a ``ValueError``: it must not read as a failed build."""


def derive_payment_hundredfold(paid, bought, used, ea, holder):
    """Fertilizer payments with the ones 100 times too large divided by 100 (#2395).

    One wave, one input, one row per field.  Returns ``(payment, corrected)``.  The usual
    price is the median Birr per kg bought over the lines with both above 0.  A payment is
    divided by 100 where all four hold:

    1. its price is at least 30 times the usual price;
    2. the price after dividing is half to twice the usual price, or within 5 percent of a
       price another holder of the same EA recorded for the input;
    3. the kg bought are not 1/100 of the kg used, which puts the slip in the quantity
       (12 kg used, 0.12 bought, 163 Birr);
    4. the price is not the village's own: not within 15 percent of the median price the other
       holders of the EA recorded (onion seed at 1,700 where the others paid 1,500).
    """
    num = lambda x: pd.to_numeric(pd.Series(x).reset_index(drop=True),
                                  errors='coerce').astype('Float64').astype('float64')
    pay, kg, use = num(paid), num(bought), num(used)
    ea, holder = (pd.Series(x).reset_index(drop=True).astype(str) for x in (ea, holder))
    price = (pay / kg).where((pay > 0) & (kg > 0))
    usual = price.median()
    high = price.ge(30 * usual) & ~pd.Series(np.isclose(kg * 100, use, rtol=0.01))
    after = price / 100
    fits = after.between(usual / 2, 2 * usual)
    for k in high.index[high]:
        near = price[ea.eq(ea[k]) & holder.ne(holder[k])]
        fits[k] = ((fits[k] or near.between(after[k] * 0.95, after[k] * 1.05).any())
                   and not price[k] * 0.85 <= near.median() <= price[k] * 1.15)
    hit = (high & fits).to_numpy(dtype=bool)
    out = pay.where(~hit, pay / 100).astype('Float64')
    return out.to_numpy(dtype=object, na_value=pd.NA), hit


def derive_seed_payment_hundredfold(paid, bought, crop, ea, holder):
    """Seed payments with the ones 100 times too large divided by 100 (#2395).

    :func:`derive_payment_hundredfold` for each crop code of a wave's section 5 with at least
    five lines that have a price; fewer give no usual price.  Section 5 has no quantity used,
    so its third test does not apply.  Returns ``(payment, corrected)``.
    """
    x = pd.DataFrame({'paid': pd.to_numeric(pd.Series(np.asarray(paid)), errors='coerce'),
                      'kg': pd.to_numeric(pd.Series(np.asarray(bought)), errors='coerce'),
                      'crop': np.asarray(crop), 'ea': np.asarray(ea),
                      'holder': np.asarray(holder)}).astype({'paid': 'Float64', 'kg': 'Float64'})
    out, hit = x['paid'].copy(), pd.Series(False, index=x.index)
    priced = (x['paid'].gt(0) & x['kg'].gt(0)).fillna(False).astype(bool)
    for _, lines in x.groupby('crop'):
        if priced[lines.index].sum() >= 5:
            served, corrected = derive_payment_hundredfold(
                lines['paid'], lines['kg'], np.nan * lines['kg'], lines['ea'], lines['holder'])
            out[lines.index], hit[lines.index] = pd.array(served, dtype='Float64'), corrected
    return out.to_numpy(dtype=object, na_value=pd.NA), hit.to_numpy()


def inputs_seed_payment_hundredfold(wave='2015-16'):
    """Registry ``inputs`` of :data:`SEED_PAYMENT_HUNDREDFOLD_KEY`: every section 5 line whose
    payment was divided, as recorded and under its own variable names, at
    ``(t, i, plot_id, input, j)``, with the payment after dividing beside it.  A served row
    can add up several lines, so its payment is the sum over the household's lines, divided
    or not."""
    from lsms_library.paths import countries_root
    if wave not in SEED_PAYMENT_HUNDREDFOLD:
        raise ValueError(f'seed-payment-hundredfold is on {sorted(SEED_PAYMENT_HUNDREDFOLD)}, not {wave!r}')
    data = countries_root() / 'Ethiopia' / wave / 'Data'
    raw, planted = (get_dataframe(str(data / f'sect{k}_pp_w3.dta'), convert_categoricals=False)
                    for k in (5, 4))
    kg = raw['pp_s5q05_a'].add(raw['pp_s5q05_b'] / 1000, fill_value=0)
    served, hit = derive_seed_payment_hundredfold(
        raw['pp_s5q08'], kg, raw['crop_code'], raw['ea_id'], raw['holder_id'])
    x = raw.loc[hit, ['ea_id', 'holder_id', 'crop_code', 'pp_s5q01', 'pp_s5q03', 'pp_s5q05_a',
                      'pp_s5q05_b', 'pp_s5q08']].copy()
    x['Value_purchased'] = pd.array(served[hit], dtype='Float64')
    # On the holder's one plot of the crop, or on the Farm-level row (plot_inputs_for_wave).
    planted['_plot'] = _plot_id_from(planted, dict(holder_id='holder_id', parcel_id='parcel_id',
                                                   field_id='field_id'))
    plots = planted.groupby(['holder_id', 'crop_code'])['_plot'].agg(lambda p: sorted(set(p)))
    plots = [plots.get(k, []) for k in zip(x['holder_id'], x['crop_code'])]
    x.index = pd.MultiIndex.from_arrays(
        [[wave] * len(x), raw.loc[hit, 'household_id2'].apply(format_id),
         [p[0] if len(p) == 1 else FARM_LEVEL for p in plots], ['Seed'] * len(x),
         x['crop_code'].astype(int).map(_eth_crop_label_map_for_wave(wave))],
        names=['t', 'i', 'plot_id', 'input', 'j'])
    return x.sort_index()


def inputs_payment_hundredfold(wave):
    """Registry ``inputs`` of :data:`PAYMENT_HUNDREDFOLD_KEY`: every section 3 line whose
    payment was divided, as recorded and under its own variable names, at
    ``(t, i, plot_id, input)``, with the payment served and the usual price beside it."""
    from lsms_library.paths import countries_root
    if wave not in PAYMENT_HUNDREDFOLD:
        raise ValueError(f'payment-hundredfold is on {sorted(PAYMENT_HUNDREDFOLD)}, not {wave!r}')
    fn, hhid, ea, columns = _FERTILIZER_PAYMENT_COLUMNS[wave]
    raw = get_dataframe(str(countries_root() / 'Ethiopia' / wave / 'Data' / fn),
                        convert_categoricals=False)
    c = dict(holder_id='holder_id', parcel_id='parcel_id', field_id='field_id')
    got = []
    for name in PAYMENT_HUNDREDFOLD[wave]:
        used, bought, paid = columns[name]
        served, hit = derive_payment_hundredfold(raw[paid], raw[bought], raw[used],
                                                 raw[ea], raw['holder_id'])
        x = raw.loc[hit, [ea, 'holder_id', 'parcel_id', 'field_id', used, bought, paid]].copy()
        x['Value_purchased'] = pd.array(served[hit], dtype='Float64')
        both = raw[[paid, bought]].apply(pd.to_numeric, errors='coerce')
        both = both[(both > 0).all(axis=1)]
        x['usual_price'] = float((both[paid] / both[bought]).median())
        x.index = pd.MultiIndex.from_arrays(
            [[wave] * len(x), raw.loc[hit, hhid].apply(format_id), _plot_id_from(raw.loc[hit], c),
             [name] * len(x)], names=['t', 'i', 'plot_id', 'input'])
        got.append(x)
    return pd.concat(got).sort_index()


def _seed_purchase_quantities(quantity, group):
    """Sum section 5 kg by holder and crop, indexed by the result row number."""
    # GH #905: grouped summation can change cancellation and overflow on
    # repeated lines. Keep their original Series.sum, including blank lines.
    # A NaN outside the Float64 mask can signal even on a single line.
    unmasked_nan = quantity.notna() & pd.isna(quantity.to_numpy(dtype=float, na_value=np.nan))
    scalar = group.duplicated(keep=False) | unmasked_nan
    single = quantity[~scalar].groupby(group[~scalar]).sum(min_count=1)
    if not scalar.any():
        return single
    scalar_sums = quantity[scalar].groupby(group[scalar]).agg(lambda x: x.sum(min_count=1))
    return pd.concat([single, scalar_sums])


#: ``Carrier_role`` of a section 5 Farm-level seed-purchase row (GH #2395 / #2449).
SEED_PURCHASE_ROLE = 'reported_s5_purchase'


def _farm_level_seed(lines, crop_map):
    """One ``Farm-level`` seed row per household and crop for purchases no plot row holds.

    ``lines`` are section 5 lines (``i``, ``_code``, ``_bought``, ``Quantity_purchased``,
    ``Value_purchased``, ``Derivation``) of the holder-crops that are not on exactly one plot.  A line
    enters where the holder bought, or where it records an amount or a payment above 0;
    a plain "No" makes no row.  Missing stays missing.  Each row carries
    ``Carrier_role = SEED_PURCHASE_ROLE`` so application transforms exclude it from
    partial-plot counts (GH #2449).
    """
    x = lines.assign(j=lines['_code'].map(crop_map).astype('string'))
    yes, no = (x['_bought'].eq(v).fillna(False).astype(bool) for v in (True, False))
    x = x[yes | x['Quantity_purchased'].gt(0).fillna(False).astype(bool)
          | x['Value_purchased'].gt(0).fillna(False).astype(bool)]
    x = x.assign(_yes=yes, _no=no).dropna(subset=['i', 'j'])
    total = lambda v: v.sum(min_count=1)
    out = x.groupby(['i', 'j'], as_index=False).agg(
        _yes=('_yes', 'max'), _no=('_no', 'max'),
        Quantity_purchased=('Quantity_purchased', total),
        Value_purchased=('Value_purchased', total), Derivation=('Derivation', 'first'))
    out['Purchased'] = (pd.Series(pd.NA, index=out.index, dtype='boolean')
                        .mask(out.pop('_no').astype(bool), False)
                        .mask(out.pop('_yes').astype(bool), True))
    return out.assign(plot_id=FARM_LEVEL, input='Seed', u='Kg', Quantity=pd.NA,
                      Improved=pd.NA, Applied=pd.NA, Carrier_role=SEED_PURCHASE_ROLE)


def plot_inputs_for_wave(t, plot_roster, planting, seeds, colmap, labels=None):
    """Build canonical ``plot_inputs`` for one Ethiopia ESS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2011-12"``), the ``t`` index value.
    plot_roster : pd.DataFrame or None
        Raw §3 plot roster (sect3_pp_w{N}.dta), loaded with
        ``convert_categoricals=False``.  Source of the per-plot
        fertilizer (Urea/DAP/NPS kg) and organic-fertilizer dummies.
    planting : pd.DataFrame or None
        Raw §4 planting crop file (sect4_pp_w{N}.dta), source of the
        plot-crop seed quantity (W2-W5), the improved-seed flag, and the
        pesticide-use dummy.
    seeds : pd.DataFrame or None
        Raw §5 seed file (sect5_pp_w{N}.dta), source of seed PURCHASE
        detail (and, for W1, the seed quantity itself).
    colmap : dict
        Per-wave column map.  Recognised keys (all optional; a section is
        skipped when its keys are absent / the frame is None):
            hhid, holder_id, parcel_id, field_id   — id / plot_id columns

          § seed (the file carrying the plot-crop seed quantity):
            seed_src ∈ {'seeds', 'planting'}        — which frame holds qty
            seed_crop_code                          — crop code in seed_src
            seed_qty / seed_qty_a / seed_qty_b      — qty col, or kg+gram cols
            improved_code / improved_yes            — improved flag + yes-codes

          § seed purchase (always from §5):
            p_holder_id, p_crop_code                — §5 grain keys
            p_field_id, p_parcel_id                 — present only for W1 §5
            p_purch_flag                            — purchased y/n (2=No)
            p_purch_a / p_purch_b / p_purch_qty     — purchased kg (+gram)
            p_purch_value                           — Birr paid for it
            seed_hundredfold                        — lines whose payment is
                                                      divided by 100

          § fertilizer (§3 plot roster):
            urea_used, urea_kg, dap_used, dap_kg,
            nps_used, nps_kg                         — per-type use + kg
            urea_purch_kg, dap_purch_kg, nps_purch_kg — purchased kg (W2+)
            urea_purch_value, dap_purch_value,
            nps_purch_value                          — Birr paid for it (W2+)
            other_used, other_kg, other_purch_kg,
            other_purch_value                        — other inorganic (blends);
                                                       2013-14 asks no kg
            ea_id                                    — EA column: with it, the payments
                                                       are checked for a slip of 100 times
            hundredfold, hundredfold_left            — {input: lines} the check names:
                                                       divided by 100, left as recorded

          § organic (§3 plot roster):
            manure_used, compost_used, other_organic_used

          § pesticide (§4 planting):
            pest_crop_code, pest_used, pest_gate     — used + gate (2 zeros it)
    labels : dict or None
        Optional {input_code: Preferred Label} override; defaults to the
        harmonize_input table.

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id, input, j)`` with columns
        Quantity (float), u (str), Purchased (boolean),
        Quantity_purchased (float), Value_purchased (float),
        Improved (boolean), Applied (boolean), Derivation (str),
        Carrier_role (str).

    ``Value_purchased`` (#2395) is the Birr the survey records for the purchase:
    a blank is NA, a recorded 0 is 0, an answer that is not a number is NA.  It is
    not masked by the purchase flag.  A fertilizer payment above 0 is served even
    where the use and the amount are blank; a seed payment admits no plot row.  It follows
    ``Quantity_purchased``: a W2-W5 seed purchase is on the plot row where the
    (holder, crop) has exactly one plot, and otherwise on one ``Farm-level`` row
    per household and crop.  A payment ``derive_payment_hundredfold`` or
    ``derive_seed_payment_hundredfold`` divides by 100 carries its key in
    ``Derivation``.
    """
    from lsms_library.transformations import U_UNKNOWN

    c = colmap
    crop_map = _eth_crop_label_map_for_wave(t)   # GH #1252: codes drift by wave
    pieces = []

    # ---- SEED (plot-crop) -------------------------------------------
    seed_src = c.get('seed_src')
    src = {'seeds': seeds, 'planting': planting}.get(seed_src)
    if src is not None and c.get('seed_crop_code'):
        s = src.copy()
        # Optional seed-block gate (W4/W5 drop s4q15==1 immature/cut rows).
        if c.get('seed_drop_col') and c['seed_drop_col'] in s.columns:
            gate = pd.to_numeric(s[c['seed_drop_col']], errors='coerce')
            s = s[gate != c.get('seed_drop_val', 1)].copy()
        pid = _plot_id_from(s, c)
        code = pd.to_numeric(s[c['seed_crop_code']], errors='coerce').astype('Int64')
        # seed quantity (kg): either a single col or kg + gram pair.
        if c.get('seed_qty') and c['seed_qty'] in s.columns:
            qty = pd.to_numeric(s[c['seed_qty']], errors='coerce').astype('Float64')
        elif c.get('seed_qty_a') and c['seed_qty_a'] in s.columns:
            a = pd.to_numeric(s[c['seed_qty_a']], errors='coerce')
            g = (pd.to_numeric(s[c['seed_qty_b']], errors='coerce') * 0.001
                 if c.get('seed_qty_b') and c['seed_qty_b'] in s.columns
                 else pd.Series(0.0, index=s.index))
            qty = a.add(g, fill_value=0).astype('Float64').where(
                a.notna() | (g != 0), pd.NA)
        else:
            qty = pd.Series(pd.NA, index=s.index, dtype='Float64')
        qty = qty.mask(qty < 0, pd.NA)
        # improved flag.
        if c.get('improved_code') and c['improved_code'] in s.columns:
            ic = pd.to_numeric(s[c['improved_code']], errors='coerce').astype('Int64')
            yes = set(c.get('improved_yes', (2,)))
            improved = pd.Series(pd.NA, index=s.index, dtype='boolean')
            improved = improved.mask(ic.isin(list(yes)), True)
            improved = improved.mask(ic.notna() & ~ic.isin(list(yes)), False)
        else:
            improved = pd.Series(pd.NA, index=s.index, dtype='boolean')

        seed_df = pd.DataFrame({
            'i':        s[c['hhid']].apply(format_id).values,
            'plot_id':  pid.values,
            '_holder':  s[c['holder_id']].apply(format_id).values,
            '_code':    code.values,
            'j':        code.map(crop_map).astype('string').values,
            'input':    'Seed',
            'Quantity': qty.values,
            'u':        'Kg',
            'Improved': improved.values,
            'Applied':  pd.Series(pd.NA, index=s.index, dtype='boolean').values,
        })

        # Improved flag may instead live in the §4 planting file (W1: §5 has
        # no improved column).  Join it on (plot_id, crop) where requested.
        if (c.get('improved_join') and planting is not None
                and c.get('improved_code') and c['improved_code'] in planting.columns):
            ipl_pid = _plot_id_from(planting, c)
            ipl_code = pd.to_numeric(planting[c['pl_crop_code']], errors='coerce').astype('Int64') \
                if c.get('pl_crop_code') and c['pl_crop_code'] in planting.columns \
                else pd.to_numeric(planting.get(c['seed_crop_code']), errors='coerce').astype('Int64')
            iic = pd.to_numeric(planting[c['improved_code']], errors='coerce').astype('Int64')
            yes = set(c.get('improved_yes', (2,)))
            ibool = pd.Series(pd.NA, index=planting.index, dtype='boolean')
            ibool = ibool.mask(iic.isin(list(yes)), True)
            ibool = ibool.mask(iic.notna() & ~iic.isin(list(yes)), False)
            idf = pd.DataFrame({'plot_id': ipl_pid.values, '_code': ipl_code.values,
                                '_imp': ibool.values}) \
                .dropna(subset=['plot_id', '_code']).drop_duplicates(['plot_id', '_code'])
            seed_df = seed_df.merge(idf, on=['plot_id', '_code'], how='left')
            seed_df['Improved'] = seed_df.pop('_imp').astype('boolean')

        # Seed PURCHASE detail from §5 (purchased y/n, purchased kg).
        seed_df['Purchased'] = pd.Series(pd.NA, index=seed_df.index, dtype='boolean')
        seed_df['Quantity_purchased'] = pd.Series(pd.NA, index=seed_df.index, dtype='Float64')
        seed_df['Value_purchased'] = pd.Series(pd.NA, index=seed_df.index, dtype='Float64')
        s5_lines = None         # section 5 lines of a wave that asks no field
        if seeds is not None and c.get('p_purch_flag'):
            ps = seeds.copy()
            p_holder = ps[c['p_holder_id']].apply(format_id)
            p_code = pd.to_numeric(ps[c['p_crop_code']], errors='coerce').astype('Int64')
            # GH #1183 (@ligon ruling, 2026-11-03): a MISSING Q3 answer stays
            # missing.  ``_yesno_bool`` maps a <NA> code to False (Series.mask
            # treats a <NA> condition as masking); the missing-preserving
            # ``_yesno_bool_col`` keeps it <NA>.  1 = Yes / 2 = No.  The
            # explicit check keeps a KeyError for a mis-named colmap (the
            # helper would otherwise return an all-<NA> column).
            if c['p_purch_flag'] not in ps.columns:
                raise KeyError(c['p_purch_flag'])
            purch = _yesno_bool_col(ps, c['p_purch_flag'], yes=1, no=2)
            if c.get('p_purch_qty') and c['p_purch_qty'] in ps.columns:
                pqty = pd.to_numeric(ps[c['p_purch_qty']], errors='coerce').astype('Float64')
            elif c.get('p_purch_a') and c['p_purch_a'] in ps.columns:
                pa = pd.to_numeric(ps[c['p_purch_a']], errors='coerce')
                pg = (pd.to_numeric(ps[c['p_purch_b']], errors='coerce') * 0.001
                      if c.get('p_purch_b') and c['p_purch_b'] in ps.columns
                      else pd.Series(0.0, index=ps.index))
                pqty = pa.add(pg, fill_value=0).astype('Float64').where(
                    pa.notna() | (pg != 0), pd.NA)
            else:
                pqty = pd.Series(pd.NA, index=ps.index, dtype='Float64')
            # purchased flag No -> 0 purchased quantity (mirrors the .do).
            # Only an EXPLICIT No: ``fillna(False)`` keeps a missing answer
            # from being masked to a fabricated zero (GH #1183).  An amount
            # recorded beside a No is served, not zeroed (#2395, ruling
            # 2026-12-24: 63 lines of 2013-14).
            pqty = pqty.mask((purch == False).fillna(False) & ~pqty.gt(0).fillna(False), 0.0)
            pval = _purchase_value(ps, c.get('p_purch_value'))
            pkey = pd.Series(pd.NA, index=ps.index, dtype='string')
            if c.get('seed_hundredfold') is not None:
                paid, hit = derive_seed_payment_hundredfold(
                    pval, pqty, p_code, ps[c['ea_id']], ps[c['p_holder_id']])
                if int(hit.sum()) != c['seed_hundredfold']:
                    raise PaymentScaleError(
                        f"plot_inputs {t} Seed: {int(hit.sum())} payments look 100 times too large, not "
                        f"the {c['seed_hundredfold']} reviewed for {SEED_PAYMENT_HUNDREDFOLD_KEY}")
                pval = pd.Series(paid, index=ps.index, dtype='Float64')
                pkey = pkey.mask(hit, SEED_PAYMENT_HUNDREDFOLD_KEY)

            if c.get('p_field_id') and c['p_field_id'] in ps.columns:
                # W1: §5 carries field_id -> direct plot-crop join.
                p_pid = _plot_id_from(ps, c, parcel=c.get('p_parcel_id', 'parcel_id'),
                                      field=c['p_field_id'])
                pdf = pd.DataFrame({
                    'plot_id': p_pid.values, '_code': p_code.values,
                    'Purchased': purch.values, 'Quantity_purchased': pqty.values,
                    'Value_purchased': pval.values,
                }).dropna(subset=['plot_id', '_code']).drop_duplicates(['plot_id', '_code'])
                seed_df = seed_df.drop(columns=['Purchased', 'Quantity_purchased', 'Value_purchased'])
                seed_df = seed_df.merge(pdf, on=['plot_id', '_code'], how='left')
            else:
                # W2-W5: §5 is (holder, crop) grain -> attach only where the
                # (holder, crop) maps to exactly ONE plot (the SALES GRAIN
                # CAVEAT; never split a holder figure across plots).
                pagg = pd.DataFrame({
                    '_holder': p_holder.values, '_code': p_code.values,
                    '_purch_any': (purch == True).values,
                    'Quantity_purchased': pqty.values,
                    'Value_purchased': pval.values,
                    'Derivation': pkey.values,
                })
                s5_lines = pagg.assign(i=ps[c['hhid']].apply(format_id).values,
                                       _bought=purch.values)
                pagg = pagg.dropna(subset=['_holder', '_code'])
                grouped = pagg.groupby(['_holder', '_code'], as_index=False)
                # GH #1184: a Yes without a quantity stays missing. ngroup()
                # numbers the rows of the aggregation below in result order.
                bought_kg = _seed_purchase_quantities(pagg['Quantity_purchased'], grouped.ngroup())
                pa2 = grouped.agg(
                    _purch_any=('_purch_any', 'max'),
                    # The payment of those same lines; missing stays missing.
                    Value_purchased=('Value_purchased', lambda x: x.sum(min_count=1)),
                    Derivation=('Derivation', 'first'),
                )
                pa2.insert(3, 'Quantity_purchased', bought_kg)
                nplots = (seed_df.dropna(subset=['_code'])
                          .groupby(['_holder', '_code'])['plot_id'].nunique()
                          .rename('_n').reset_index())
                keep = nplots[nplots['_n'] == 1][['_holder', '_code']]
                pa2 = pa2.merge(keep, on=['_holder', '_code'], how='inner')
                seed_df = seed_df.drop(columns=['Purchased', 'Quantity_purchased', 'Value_purchased'])
                seed_df = seed_df.merge(pa2, on=['_holder', '_code'], how='left')
                seed_df['Purchased'] = seed_df.pop('_purch_any').astype('boolean')

        # Keep a seed row only if it carries a crop and SOME reported value.
        # (Value_purchased is not one of them: a payment admits no row, #2395.)
        seed_df = seed_df.dropna(subset=['j'])
        has_val = (seed_df['Quantity'].notna() | seed_df['Improved'].notna()
                   | seed_df['Purchased'].notna() | seed_df['Quantity_purchased'].notna())
        seed_df = seed_df[has_val]
        pieces.append(seed_df.drop(columns=['_holder', '_code']))
        if s5_lines is not None:
            # A purchase of a crop on several plots, or on none, is served once, on a
            # Farm-level row (#2395, ruling 2026-12-24, as Mali's P8).  So is one whose
            # single plot row is not the row kept below (two codes under one label).
            kept = seed_df[~seed_df.duplicated(['i', 'plot_id', 'j'])]
            on_plot = pd.MultiIndex.from_frame(
                kept[['_holder', '_code']].merge(keep, on=['_holder', '_code']))
            elsewhere = ~pd.MultiIndex.from_frame(s5_lines[['_holder', '_code']]).isin(on_plot)
            pieces.append(_farm_level_seed(s5_lines[elsewhere], crop_map))

    # ---- FERTILIZER + ORGANIC (plot-level, §3) ----------------------
    if plot_roster is not None:
        pr = plot_roster.copy()
        pid = _plot_id_from(pr, c)
        hh = pr[c['hhid']].apply(format_id)
        fert_specs = [
            ('Urea',          c.get('urea_used'), c.get('urea_kg'), c.get('urea_purch_kg'),
             c.get('urea_purch_value')),
            ('DAP',           c.get('dap_used'),  c.get('dap_kg'),  c.get('dap_purch_kg'),
             c.get('dap_purch_value')),
            ('NPS',           c.get('nps_used'),  c.get('nps_kg'),  c.get('nps_purch_kg'),
             c.get('nps_purch_value')),
            (OTHER_FERTILIZER, c.get('other_used'), c.get('other_kg'), c.get('other_purch_kg'),
             c.get('other_purch_value')),
        ]
        hundredfold, left = c.get('hundredfold') or {}, c.get('hundredfold_left') or {}
        for name, used_col, kg_col, purch_col, value_col in fert_specs:
            # 2013-14 asks whether other inorganic fertilizer was used, but no quantity.
            use_only = name == OTHER_FERTILIZER and used_col is not None and kg_col is None
            if not use_only and not (kg_col and kg_col in pr.columns):
                continue
            used = _yesno_bool(pr[used_col]) if (used_col and used_col in pr.columns) else None
            kg = (pd.Series(pd.NA, index=pr.index, dtype='Float64') if use_only
                  else pd.to_numeric(pr[kg_col], errors='coerce').astype('Float64'))
            paid = _purchase_value(pr, value_col).values
            key = pd.Series(pd.NA, index=pr.index, dtype='string')
            if value_col and c.get('ea_id'):
                divided, hit = derive_payment_hundredfold(
                    pr[value_col], pr[purch_col], kg, pr[c['ea_id']], pr[c['holder_id']])
                reviewed = hundredfold.get(name, left.get(name, 0))
                if int(hit.sum()) != reviewed:
                    raise PaymentScaleError(
                        f"plot_inputs {t} {name}: {int(hit.sum())} payments look 100 times too "
                        f"large, not the {reviewed} reviewed for {PAYMENT_HUNDREDFOLD_KEY}")
                if name in hundredfold:
                    paid, key = divided, key.mask(hit, PAYMENT_HUNDREDFOLD_KEY)
            pqty = (pd.to_numeric(pr[purch_col], errors='coerce').astype('Float64')
                    if purch_col and purch_col in pr.columns
                    else pd.Series(pd.NA, index=pr.index, dtype='Float64'))
            fert = pd.DataFrame({
                'i': hh.values, 'plot_id': pid.values,
                'j': WHOLE_PLOT_SENTINEL, 'input': name,
                'Quantity': kg.values, 'u': pd.NA if use_only else 'Kg',
                'Purchased': pd.Series(pd.NA, index=pr.index, dtype='boolean').values,
                'Quantity_purchased': pqty.values,
                'Value_purchased': pd.array(paid, dtype='Float64'),
                'Derivation': key.values,
                'Improved': pd.Series(pd.NA, index=pr.index, dtype='boolean').values,
                'Applied': (used.values if used is not None
                            else pd.Series(pd.NA, index=pr.index, dtype='boolean').values),
                '_used': (used.values if used is not None
                          else pd.Series(pd.NA, index=pr.index, dtype='boolean').values),
            })
            # ONE ROW PER FERTILIZER ACTUALLY APPLIED to a plot.  Keep a row
            # only where the type was used (used == True) OR a kg / purchased
            # quantity is reported; a plot that answered "did not use" is NOT
            # an applied-input row (no zero-quantity placeholder rows -- the
            # any-use roll-up is a transformation, not stored here).
            keep = ((fert['_used'] == True) | fert['Quantity'].notna()
                    | fert['Quantity_purchased'].notna())
            # Money paid and no amount is a row too (#2395: one Urea line of 2013-14
            # has 22 Birr and nothing else), and there a blank use answer stays blank.
            only_paid = fert['Value_purchased'].gt(0).fillna(False) & ~keep
            if used_col:
                fert['Applied'] = fert['Applied'].mask(only_paid & pr[used_col].isna().values, pd.NA)
            fert = fert[keep | only_paid].drop(columns='_used')
            # Drop a reported 0 kg that is really "not applied".
            fert['Quantity'] = fert['Quantity'].mask(fert['Quantity'] == 0, pd.NA)
            pieces.append(fert)

        org_specs = [('Manure', c.get('manure_used')),
                     ('Compost', c.get('compost_used')),
                     ('Other Organic', c.get('other_organic_used'))]
        for name, used_col in org_specs:
            if not (used_col and used_col in pr.columns):
                continue
            used = _yesno_bool(pr[used_col])
            org = pd.DataFrame({
                'i': hh.values, 'plot_id': pid.values,
                'j': WHOLE_PLOT_SENTINEL, 'input': name,
                'Quantity': pd.Series(pd.NA, index=pr.index, dtype='Float64').values,
                'u': pd.Series(pd.NA, index=pr.index, dtype='string').values,
                'Purchased': pd.Series(pd.NA, index=pr.index, dtype='boolean').values,
                'Quantity_purchased': pd.Series(pd.NA, index=pr.index, dtype='Float64').values,
                'Value_purchased': pd.Series(pd.NA, index=pr.index, dtype='Float64').values,
                'Improved': pd.Series(pd.NA, index=pr.index, dtype='boolean').values,
                'Applied': used.values,
            })
            # Organic fertilizer carries no reported quantity in ESS -- the
            # reported datum is the applied dummy, stored in ``Applied``.  Keep
            # only the plots where it was applied (Applied == True); the
            # Quantity / Purchased / *_purchased / Improved fields stay
            # NaN (they are seed-only / fertilizer-purchase fields).
            org = org[org['Applied'] == True]
            org['u'] = pd.NA
            pieces.append(org)

    # ---- PESTICIDE (plot-crop, §4) ----------------------------------
    if planting is not None and c.get('pest_used') and c['pest_used'] in planting.columns:
        pl = planting.copy()
        pid = _plot_id_from(pl, c)
        code = pd.to_numeric(pl[c['pest_crop_code']], errors='coerce').astype('Int64')
        used = _yesno_bool(pl[c['pest_used']])
        if c.get('pest_gate') and c['pest_gate'] in pl.columns:
            gate = pd.to_numeric(pl[c['pest_gate']], errors='coerce').astype('Int64')
            used = used.mask(gate == 2, False)
        pest = pd.DataFrame({
            'i': pl[c['hhid']].apply(format_id).values,
            'plot_id': pid.values,
            'j': code.map(crop_map).astype('string').values,
            'input': 'Pesticide',
            'Quantity': pd.Series(pd.NA, index=pl.index, dtype='Float64').values,
            'u': pd.Series(pd.NA, index=pl.index, dtype='string').values,
            'Purchased': pd.Series(pd.NA, index=pl.index, dtype='boolean').values,
            'Quantity_purchased': pd.Series(pd.NA, index=pl.index, dtype='Float64').values,
            'Value_purchased': pd.Series(pd.NA, index=pl.index, dtype='Float64').values,
            'Improved': pd.Series(pd.NA, index=pl.index, dtype='boolean').values,
            'Applied': used.values,
        })
        pest['u'] = pd.NA
        pest = pest.dropna(subset=['j'])
        # Pesticide carries no reported quantity in ESS -- the reported datum
        # is the applied dummy, stored in ``Applied``.  Keep only the applied
        # plot-crops; collapse duplicate (plot, crop) rows to plot-crop.
        pest = pest[pest['Applied'] == True]
        pest = (pest.groupby(['i', 'plot_id', 'j', 'input'], as_index=False)
                .agg({'Quantity': 'first', 'u': 'first', 'Purchased': 'first',
                      'Quantity_purchased': 'first', 'Value_purchased': 'first',
                      'Improved': 'first', 'Applied': 'max'}))
        pieces.append(pest)

    assert pieces, f"plot_inputs {t}: no input sections produced rows"
    out = pd.concat(pieces, ignore_index=True)
    out['t'] = t
    out = out.dropna(subset=['i', 'plot_id', 'input', 'j'])
    out['Quantity'] = out['Quantity'].astype('Float64')
    out['Quantity_purchased'] = out['Quantity_purchased'].astype('Float64')
    out['Value_purchased'] = out['Value_purchased'].astype('Float64')
    out['Purchased'] = out['Purchased'].astype('boolean')
    out['Improved'] = out['Improved'].astype('boolean')
    out['Applied'] = out['Applied'].astype('boolean')
    out['u'] = out['u'].astype('string')
    if 'Derivation' not in out.columns:
        out['Derivation'] = pd.NA
    out['Derivation'] = out['Derivation'].astype('string')
    if 'Carrier_role' not in out.columns:
        out['Carrier_role'] = pd.NA
    out['Carrier_role'] = out['Carrier_role'].astype('string')
    # #1118 / #1041: use-only observations remain inputs even without an
    # amount, but an absent unit is the existing sentinel (ledger §3/§4).
    out['u'] = out['u'].mask(out['u'].isna() | out['u'].str.strip().eq(''), U_UNKNOWN)
    out = out.set_index(['t', 'i', 'plot_id', 'input', 'j'])
    out = out[['Quantity', 'u', 'Purchased', 'Quantity_purchased',
               'Value_purchased', 'Improved', 'Applied', 'Derivation',
               'Carrier_role']]
    # Collapse any exact-duplicate index rows (defensive; e.g. a plot that
    # reports the same fertilizer type twice) by taking the first.
    out = out[~out.index.duplicated(keep='first')]
    return out.sort_index()


def _eth_species_label_map(t):
    """Load the wave-keyed harmonize_species -> {code: Preferred Label} for t."""
    wave_keyed = _harmonize_wave_keyed('harmonize_species')
    return {code: lab for (wv, code), lab in wave_keyed.items() if wv == t}


def livestock_for_wave(t, count, txn, colmap):
    """Build canonical ``livestock`` for one Ethiopia ESS §8 wave (GAP 4).

    Item-level livestock at ``(t, i, animal)`` -- one row per
    (household, canonical species).  Carries only the REPORTED fields the
    §8 roster records; anything a wave does not ask is NaN.  This is the
    *pre-collapse* roster the WB code throws away down to a single
    engaged-y/n binary (their =recode pp_saq13 ... collapse(max)=); we keep
    the head counts / transactions instead.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2011-12"``), the ``t`` index value AND the wave
        key for the wave-keyed harmonize_species table.
    count : pd.DataFrame
        Raw §8 livestock-roster file carrying the current head count
        (W1/W2 ``sect8a_ls`` -- which also carries the transactions; W3-W5
        ``sect8_1_ls``), loaded with ``convert_categoricals=False`` so the
        animal code column carries the integer codes harmonize_species
        keys on.
    txn : pd.DataFrame or None
        Raw §8 transaction file (W3-W5 ``sect8_2_ls``).  None for W1/W2,
        where the transaction columns live in the ``count`` frame itself.
    colmap : dict
        Per-wave column map.  Required keys:
            hhid        — household id column EMITTED as ``i`` (household_id2
                          for W2/W3, else household_id -- matches sample().i).
            holder_id   — holder id (join key for the count<->txn merge).
            animal_code — animal/species code column in ``count``.
            head_count  — current-head-count column in ``count``.
        Optional keys (NaN where the wave does not ask):
            t_animal_code   — animal code column in ``txn`` (W3-W5; defaults
                              to animal_code).
            t_holder_id     — holder id in ``txn`` (defaults to holder_id).
            head_acquired   — head purchased in last 12 months.
            head_sold       — head sold alive in last 12 months.
            sale_value      — total income from livestock sales (Birr).

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, animal)`` with columns
        HeadCount (float), HeadAcquired (float), HeadSold (float),
        SalesValue (float).  Summed over the raw animal sub-codes that share a
        canonical species within a household (e.g. Bulls+Oxen+Cows ->
        Cattle), which is the within-household roll-up to the (t, i, animal)
        grain -- NOT a WB-style collapse-to-binary.  Rows where the
        household reports neither any head nor any transaction for a
        species are dropped.
    """
    c = colmap
    species_map = _eth_species_label_map(t)
    assert species_map, f'livestock {t}: harmonize_species has no rows for this wave'

    def _num(df, key):
        col = c.get(key)
        if col is None or col not in df.columns:
            return None
        return pd.to_numeric(df[col], errors='coerce').astype('Float64')

    # ---- current head count (from `count`) --------------------------
    cnt = count.copy()
    code = pd.to_numeric(cnt[c['animal_code']], errors='coerce').astype('Int64')
    base = pd.DataFrame({
        'i':        cnt[c['hhid']].apply(format_id).values,
        '_holder':  cnt[c['holder_id']].apply(format_id).values,
        '_code':    code.values,
        'animal':   code.map(species_map).astype('string').values,
        'HeadCount': (_num(cnt, 'head_count') if c.get('head_count') else
                      pd.Series(pd.NA, index=cnt.index, dtype='Float64')).values,
    })

    # ---- transactions (same frame for W1/W2; `txn` for W3-W5) -------
    src = txn if txn is not None else count
    tx = src.copy()
    t_code = pd.to_numeric(tx[c.get('t_animal_code', c['animal_code'])],
                           errors='coerce').astype('Int64')
    txdf = pd.DataFrame({
        '_holder': tx[c.get('t_holder_id', c['holder_id'])].apply(format_id).values,
        '_code':   t_code.values,
        'HeadAcquired': (_num(tx, 'head_acquired') if c.get('head_acquired') else
                         pd.Series(pd.NA, index=tx.index, dtype='Float64')).values,
        'HeadSold': (_num(tx, 'head_sold') if c.get('head_sold') else
                     pd.Series(pd.NA, index=tx.index, dtype='Float64')).values,
        'SalesValue': (_num(tx, 'sale_value') if c.get('sale_value') else
                       pd.Series(pd.NA, index=tx.index, dtype='Float64')).values,
    })

    if txn is None:
        # W1/W2: count and txn are the same rows -> concatenate columns.
        merged = pd.concat([base, txdf.drop(columns=['_holder', '_code'])], axis=1)
    else:
        # W3-W5: join txn onto the count rows by (holder, raw code).
        merged = base.merge(txdf, on=['_holder', '_code'], how='left')

    merged = merged[merged['animal'].notna()].copy()

    # Within-household roll-up to the (t, i, animal) grain: sum the head
    # counts / transactions over the raw codes that share a canonical
    # species (and over multiple holders in one household).
    agg = merged.groupby(['i', 'animal'], dropna=True)[
        ['HeadCount', 'HeadAcquired', 'HeadSold', 'SalesValue']].sum(min_count=1)

    # Drop species the household neither owns nor transacts (all-NaN or
    # all-zero across every reported column).
    nonzero = agg.fillna(0).abs().sum(axis=1) > 0
    agg = agg[nonzero]

    agg = agg.reset_index()
    agg['t'] = t
    agg['i'] = agg['i'].astype('string')
    agg['animal'] = agg['animal'].astype('string')
    for col in ['HeadCount', 'HeadAcquired', 'HeadSold', 'SalesValue']:
        agg[col] = agg[col].astype('Float64')
    agg = agg.set_index(['t', 'i', 'animal'])
    agg = agg[['HeadCount', 'HeadAcquired', 'HeadSold', 'SalesValue']]
    return agg.sort_index()


def anthropometry_for_wave(t, health, roster, colmap):
    """Build item-level ``anthropometry`` for one Ethiopia ESS wave (GAP 5).

    Individual-level body measures at ``(t, i, pid)`` -- one row per
    measured individual, carrying only the REPORTED anthropometric data the
    ESS §3 health module records, plus the child Age/Sex needed to make the
    row self-describing for the downstream WHO-2006 z-score transform.

    This reproduces the *inputs* to the WB ``zscore06`` call
    (``ETH_ESS1.do:1217-1235`` and the parallel blocks in ESS2-5), NOT its
    outputs.  We deliberately DO NOT compute or store haz06 / waz06 / whz06 /
    bmiz06 / wasting / stunting: those require the WHO-2006 reference
    population and are a *transform* applied at query time, never a data-
    layer column.

    Source variables (confirmed per wave via get_dataframe):
      weight  hh_s3q22 (W1-W3) / s3q37 (W4-W5)   -- kg
      height  hh_s3q23 (W1-W3) / s3q38 (W4-W5)   -- cm; >200 set to NaN
              (the WB ``replace height=. if height>200`` data-clean; the
              raw §3 column carries clear unit-error outliers e.g. 971/993).
    No ESS wave records a MUAC (mid-upper-arm circumference) question, so
    the canonical ``MUAC`` column is declared for cross-country alignment but
    is legitimately all-NaN for Ethiopia.

    Age_months / Sex come from the §1 household roster (the same merge the
    WB code does: ``merge 1:1 household_id individual_id using household_roster``):
      Age_months = age_years * 12 + the §1 months beyond those years
                   (``local_tools.age_in_months``, GH #2355).  Where years is
                   blank the months answer is the whole age, as in all of W1.
                   The WB ``gen cage = age*12; replace cage = <months> if
                   age==.`` leaves the months out.
      Sex        = M / F from the §1 sex code (1=Male, 2=Female; the WB
                   ``female = sex==2``), via the same code map the roster
                   uses.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2011-12"``) -- the ``t`` index value.
    health : pd.DataFrame
        Raw §3 health file (sect3_hh), loaded convert_categoricals=False so
        the weight/height columns are numeric.
    roster : pd.DataFrame
        Raw §1 roster file (sect1_hh), convert_categoricals=False, carrying
        the age (years + months remainder) and sex codes.  Joined on the
        wave's (hhid, pid) key so Age_months/Sex attach per individual.
    colmap : dict
        Per-wave column map.  Required keys:
            hhid    household-id column EMITTED as ``i`` (and the merge key);
                    household_id2 for W2/W3 -- so i/pid MATCH household_roster
                    -- else household_id.
            pid     individual-id column EMITTED as ``pid`` (individual_id2
                    for W2/W3, else individual_id).
            weight  reported weight (kg) column in ``health``.
            height  reported height (cm) column in ``health``.
            r_hhid  hhid column in ``roster`` (for the merge; same scheme as
                    ``hhid``).
            r_pid   pid column in ``roster``.
            age_yr  age-in-years column in ``roster``.
            age_mo  age-in-months-remainder column in ``roster``.
            sex     sex code column in ``roster`` (1=Male, 2=Female).
        Optional keys (NaN where the wave does not ask):
            muac    mid-upper-arm-circumference column (no ESS wave has one).

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, pid)`` with columns
        Weight (Float64, kg), Height (Float64, cm), MUAC (Float64, cm),
        Age_months (Float64), Sex (string, M/F).
    Only individuals with at least one reported body measure (Weight,
    Height, or MUAC) are kept -- the §3 module is administered only to the
    sampled children, so the roster's un-measured members are dropped.
    """
    c = colmap

    def _num(df, key):
        col = c.get(key)
        if col is None or col not in df.columns:
            return None
        return pd.to_numeric(df[col], errors='coerce').astype('Float64')

    h = health.copy()
    weight = _num(h, 'weight')
    height = _num(h, 'height')
    if height is not None:
        # WB data-clean: implausible heights (>200 cm) are unit errors.
        height = height.mask(height > 200)
    muac = _num(h, 'muac')
    if muac is None:
        muac = pd.Series(pd.NA, index=h.index, dtype='Float64')
    if weight is None:
        weight = pd.Series(pd.NA, index=h.index, dtype='Float64')
    if height is None:
        height = pd.Series(pd.NA, index=h.index, dtype='Float64')

    anthro = pd.DataFrame({
        'i':      h[c['hhid']].apply(format_id).values,
        'pid':    h[c['pid']].apply(format_id).values,
        'Weight': weight.values,
        'Height': height.values,
        'MUAC':   muac.values,
    })

    # Keep only measured individuals (the §3 child-anthro sub-sample).
    measured = (anthro['Weight'].notna() | anthro['Height'].notna()
                | anthro['MUAC'].notna())
    anthro = anthro[measured].copy()

    # ---- attach self-describing Age_months / Sex from the §1 roster ----
    r = roster.copy()
    age_yr = pd.to_numeric(r[c['age_yr']], errors='coerce').astype('Float64')
    age_mo = (pd.to_numeric(r[c['age_mo']], errors='coerce').astype('Float64')
              if c.get('age_mo') and c['age_mo'] in r.columns else None)
    age_months = age_yr * 12 if age_mo is None else age_in_months(age_yr, age_mo)

    sex_code = pd.to_numeric(r[c['sex']], errors='coerce').astype('Int64')
    sex = sex_code.map({1: 'M', 2: 'F'}).astype('string')

    rinfo = pd.DataFrame({
        'i':          r[c['r_hhid']].apply(format_id).values,
        'pid':        r[c['r_pid']].apply(format_id).values,
        'Age_months': age_months.values,
        'Sex':        sex.values,
    }).drop_duplicates(subset=['i', 'pid'])

    out = anthro.merge(rinfo, on=['i', 'pid'], how='left')

    out['t'] = t
    out['i'] = out['i'].astype('string')
    out['pid'] = out['pid'].astype('string')
    for col in ['Weight', 'Height', 'MUAC', 'Age_months']:
        out[col] = out[col].astype('Float64')
    out['Sex'] = out['Sex'].astype('string')

    out = out.set_index(['t', 'i', 'pid'])
    out = out[['Weight', 'Height', 'MUAC', 'Age_months', 'Sex']]
    # Collapse any accidental duplicate measurement rows for an individual.
    out = out[~out.index.duplicated(keep='first')]
    return out.sort_index()


# =====================================================================
# GAP 3 -- LABOR / TIME-USE.  TWO distinct natural grains (do NOT collapse
# them into one wide table):
#   (1) plot_labor       (t, i, plot_id, source)  -- plot labor person-DAYS
#                        by source {family, hired, other}, with the reported
#                        cash wage paid to hired labor (NaN family/other).
#   (2) people_last7days (t, i, pid)              -- individual 7-day activity
#                        dummies / hours / wage-work industry / working_age.
#
# Both reproduce the *reported* item-level data the WB ESS code reads
# (plot days ETH_ESS1.do:554-799; individual ETH_ESS1.do:1242-1264).  We do
# NOT bake in the WB rollups -- total_labor_days / total_family_labor_days /
# total_hired_labor_days (egen rowtotal across sources) and hired_labor_value
# (valuation_median_wages median-wage imputation) are SUM / median-wage
# TRANSFORMS over these item rows, never stored columns.
# =====================================================================

# Canonical labor-source labels for the `source` index level of plot_labor.
# A small inline mapping (3 fixed values, identical across all ESS waves);
# no wave-keyed org table is needed because each source block is emitted
# in-script (analogous to crop_production emitting crop labels directly).
LABOR_SOURCES = ('family', 'hired', 'other')


#: Days per week of the seventh member in 2013-14's post-planting roster: the
#: file calls the column after `_z` `_ca`, not `_ka` as the post-harvest one does.
#: No other wave's post-planting roster has a seventh member.
_LABOR_DAYS_COLUMN = {'pp_s3q27_ka': 'pp_s3q27_ca'}


def labor_family_triples(prefix, n_members, sep='_'):
    """Generate the (did, weeks, days) column triples for an ESS family-labor
    block.  The §3-PP / §10-PH family roster lays each member's sub-columns
    out at a stride of 4 letters: a=did-work, b=#weeks, c=days/week, d=hours
    (then e,f,g,h for the next member, ...).  After 'z' the ESS questionnaire
    continues 'ka','la','ma','na','oa','pa' (the W1/W2 PH family block uses
    up to that extension for its 8 member slots). The 2013-14 planting
    roster uses ``ca`` for member seven's days. We only need (did, weeks,
    days) -- person-days = weeks * days, gated on did != 0.

    Parameters
    ----------
    prefix : str
        Column stem, e.g. ``'pp_s3q27'`` (W1-W3) or ``'s3q29'`` (W4-W5).
    n_members : int
        Number of member slots the wave records (6 PP / 8 PH for W1,
        7 PP / 8 PH for W2, 4 for W3-W5).
    sep : str
        Separator between stem and letter -- ``'_'`` for the hh_/pp_/ph_
        waves (W1-W3), ``''`` for the bare-stem waves (W4-W5).
    """
    import string
    seq = list(string.ascii_lowercase) + ['ka', 'la', 'ma', 'na', 'oa',
                                           'pa', 'qa', 'ra', 'sa', 'ta']
    out = []
    for m in range(n_members):
        i = m * 4
        days = f'{prefix}{sep}{seq[i + 2]}'
        out.append((f'{prefix}{sep}{seq[i]}',
                    f'{prefix}{sep}{seq[i + 1]}',
                    _LABOR_DAYS_COLUMN.get(days, days)))
    return out


def _eth_industry_label_map():
    """Load the harmonize_industry code -> Preferred Label dict.

    The wage-work industry of section 4 (hh_s4q11_b W1-W3 / s4q34d W4-W5)
    is recoded by the WB code into six dummies (ind_ag / ind_fish /
    ind_mining / ind_manuf / ind_const / ind_serv).  We keep the single
    REPORTED industry label per individual instead (richer than six
    dummies; the dummies are trivially derived downstream).  The
    code->coarse-industry collapse (1=Agriculture, 2=Fishing, 3=Mining,
    4|5=Manufacturing, 6=Construction, 7-18=Services) is the SAME across
    every ESS wave, so the table is plain (not wave-keyed)."""
    return _harmonize_code_label('harmonize_industry')


#: wave -> (file number, household id column, family member slots PP, PH)
_PLOT_LABOR_WAVES = {
    '2011-12': (1, 'household_id', 6, 8),
    '2013-14': (2, 'household_id2', 7, 8),
    '2015-16': (3, 'household_id2', 4, 4),
    '2018-19': (4, 'household_id', 4, 4),
    '2021-22': (5, 'household_id', 4, 4),
}


def plot_labor_colmap(wave):
    """``plot_labor_for_wave``'s column map for one wave.

    W1-W3 stem the hired / family / other blocks ``pp_s3q28_`` / ``pp_s3q27_``
    / ``pp_s3q29_`` and ``ph_s10q01_`` / ``02_`` / ``03_``; W4-W5
    ``s3q30`` / ``s3q29`` / ``s3q31`` and ``s10q01`` / ``02`` / ``03``.
    """
    n, hhid, pp_slots, ph_slots = _PLOT_LABOR_WAVES[wave]
    pp, ph, sep, hired, family, other = (('pp_', 'ph_', '_', 28, 27, 29) if n < 4
                                         else ('', '', '', 30, 29, 31))
    colmap = dict(
        hhid=hhid, holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
        pp_filter=(f'{pp}s3q03', (1, 2)),
        pp_f_members=labor_family_triples(f'{pp}s3q{family}', pp_slots, sep=sep),
        ph_f_members=labor_family_triples(f'{ph}s10q02', ph_slots, sep=sep))
    for block, stem, cells in (
            ('pp_h', f'{pp}s3q{hired}{sep}', ('n', 'd', 'w')),
            ('pp_o', f'{pp}s3q{other}{sep}', ('n', 'd')),
            ('ph_h', f'{ph}s10q01{sep}', ('n', 'd', 'w')),
            ('ph_o', f'{ph}s10q03{sep}', ('n', 'd'))):
        letters = iter('abcdefghi')
        for who in ('m', 'w', 'c'):
            for cell in cells:
                colmap[f'{block}_{cell}_{who}'] = stem + next(letters)
    return colmap


def _slots_in(df, members):
    """The (id, weeks, days) triples whose three columns the file carries, as
    the builder reads them."""
    return [slot for slot in members if set(slot) <= set(df.columns)]


def _zero_member_id(ids):
    """Only an explicit zero excludes the slot. A blank can have a time pair."""
    return pd.to_numeric(ids, errors='coerce').eq(0).fillna(False)


def _labor_line_keys(df, colmap, block):
    """Registry key of each line of one labour block (GH #2142): a sum of
    weeks x days a week for a family block (a slot whose member id is 0 is
    nobody's and adds nothing), else of workers x days, where some pair has
    both cells.  A hired or other line whose worker counts are 0 and whose days
    are blank -- how the form records that nobody was hired -- is a gate zero.
    Any other 0 served over no pair carries no key."""
    num = lambda col: pd.to_numeric(df[col], errors='coerce').astype('Float64')
    pair = pd.Series(False, index=df.index)
    if block.endswith('_f'):
        # _family_block can use the two time columns without a member-id
        # column. A reported id of zero still excludes the slot.
        for who, weeks, days in colmap[f'{block}_members']:
            if weeks not in df or days not in df:
                continue
            complete = num(weeks).notna() & num(days).notna()
            if who and who in df:
                complete &= ~_zero_member_id(df[who])
            pair |= complete
        return line_keys(pair, {WEEKS_TIMES_DAYS: True})

    def cells(kind):
        # Match the day builder when either the map or the file omits a cell.
        cols = [colmap.get(f'{block}_{kind}_{who}') for who in 'mwc']
        return df.reindex(columns=cols).apply(pd.to_numeric, errors='coerce')

    workers, days = cells('n'), cells('d')
    pair |= (workers.notna().to_numpy() & days.notna().to_numpy()).any(axis=1)
    nobody = nobody_worked(workers, days)
    return line_keys(pair | nobody, {WORKERS_TIMES_DAYS: True}, gate_zero=nobody)


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Ethiopia (GH #2142).

    One row per plot of the post-planting roster (Section 3, the cultivated
    and rented-out plots the builder keeps) and per plot and crop of the
    post-harvest labour file (Section 10), indexed ``(t, i, plot_id)``, cells
    by their original names.  ``PersonDays`` sums the two.  Each family slot's
    weeks come again as the builder uses them, ``<weeks>_summed``: 0 where the
    member id is 0.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if wave is not None and str(wave) not in _PLOT_LABOR_WAVES:
        raise KeyError(f'Ethiopia plot_labor has no wave {wave!r}; '
                       f'waves: {sorted(_PLOT_LABOR_WAVES)}')
    frames = []
    for w, (n, *_rest) in _PLOT_LABOR_WAVES.items():
        if wave is not None and str(wave) != w:
            continue
        c = plot_labor_colmap(w)
        for part, fn in (('pp', f'sect3_pp_w{n}.dta'), ('ph', f'sect10_ph_w{n}.dta')):
            raw = get_dataframe(str(countries_root() / 'Ethiopia' / w / 'Data' / fn),
                                convert_categoricals=False)
            if part == 'pp':
                col, keep = c['pp_filter']
                raw = raw[pd.to_numeric(raw[col], errors='coerce').isin(keep)]
            cells = [v for k, v in c.items()
                     if k.startswith((f'{part}_h_', f'{part}_o_'))]
            members = _slots_in(raw, c[f'{part}_f_members'])
            out = raw[cells + [x for triple in members for x in triple]].copy()
            for who, weeks, _days in members:
                nobody = _zero_member_id(raw[who])
                out[f'{weeks}_summed'] = pd.to_numeric(raw[weeks], errors='coerce').mask(nobody, 0)
            out.index = pd.MultiIndex.from_arrays(
                [[w] * len(raw), raw[c['hhid']].apply(format_id).to_numpy(),
                 _plot_id_from(raw, c).to_numpy()], names=['t', 'i', 'plot_id'])
            frames.append(out)
    return pd.concat(frames)


def plot_labor_for_wave(t, pp_roster, ph_labor, colmap):
    """Build canonical ``plot_labor`` for one Ethiopia ESS wave (GAP 3.2).

    Plot labor person-DAYS at ``(t, i, plot_id, source)`` -- one row per
    (plot, labor source) with ``source`` in {family, hired, other},
    carrying ONLY reported fields:

      PersonDays  reported person-days of that source applied to the plot.
                  The WB code builds per-source days as a SUM over the
                  man / woman / child member rows on the plot (egen rowtotal
                  of days_per_member; ETH_ESS1.do:561-655 for PP, 667-799 for
                  PH).  Summing the man/woman/child rows of ONE source to the
                  (plot, source) grain is the natural item-level datum here
                  (analogous to livestock summing within-species sub-codes) --
                  it is NOT the banned ``total_labor_days`` (an egen rowtotal
                  ACROSS sources / across PP+PH; ETH_ESS1.do:785-797).
      Wage        reported cash wage PAID to hired labor (mean of the reported
                  man / woman / child daily wages, pp_s3q28_c/f/i for PP and
                  ph_s10q01_c/f/i for PH).  This is the SURVEYED cash wage, NOT
                  the WB ``valuation_median_wages`` median-wage imputation
                  (ETH_ESS1.do:588-593) -- NaN for family / other rows.

    The ESS asks plot labor in TWO modules, both summed onto the same plot:
      * post-PLANTING (§3 plot roster, sect3_pp): hired pp_s3q28_* /
        s3q30* ; family pp_s3q27_* / s3q29* (weeks x days/week per member);
        other pp_s3q29_* / s3q31*.
      * post-HARVEST (§10 labor file, sect10_ph): hired ph_s10q01_* /
        s10q01* ; family ph_s10q02_* / s10q02* ; other ph_s10q03_* /
        s10q03*.  The PH file is plot x crop -- we sum its days over crops
        to the plot, since our grain is (plot, source), not (plot, crop).
    PP and PH person-days of the SAME source are summed onto one
    (plot, source) row (the survey's own two-season split of the same
    source's labor).  This stays WITHIN a single source, so it is not the
    forbidden cross-source rollup.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2011-12"``) -- the ``t`` index value.
    pp_roster : pd.DataFrame or None
        Raw §3 post-planting plot roster (sect3_pp_w{N}.dta),
        convert_categoricals=False.
    ph_labor : pd.DataFrame or None
        Raw §10 post-harvest labor file (sect10_ph_w{N}.dta), same loading.
    colmap : dict
        Per-wave column map.  Keys (a block is skipped if its frame is None
        or its keys are absent):
            hhid, holder_id, parcel_id, field_id  -- id / plot_id columns
            pp_filter        optional (col, keep_values) to drop non-cultivated
                             PP plots (the WB ``drop if !inlist(pp_s3q03,1,2)``)
          PP hired:  pp_h_n_m, pp_h_d_m, pp_h_w_m   (#men, days/man, wage/man)
                     pp_h_n_w, pp_h_d_w, pp_h_w_w   (women)
                     pp_h_n_c, pp_h_d_c, pp_h_w_c   (children)
          PP family: pp_f_members = list of (did_col, weeks_col, days_col)
                     triples (one per member slot; person-days = weeks*days).
          PP other:  pp_o_n_m, pp_o_d_m / _w / _c   (#, days/member; no wage)
          PH hired:  ph_h_*  (same shape as PP hired)
          PH family: ph_f_members  (list of (did_col, weeks_col, days_col))
          PH other:  ph_o_*  (same shape as PP other)

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id, source)`` with columns
        ``PersonDays`` (Float64), ``Wage`` (Float64, NaN for family/other),
        ``Derivation`` (the registry keys of the lines summed; GH #2142).
    """
    c = colmap

    def _num(df, key):
        col = c.get(key)
        if col is None or df is None or col not in df.columns:
            return None
        return pd.to_numeric(df[col], errors='coerce').astype('Float64')

    def _member_days(df, n_key, d_key):
        """person-days for one (#workers, days-per-worker) member group.

        Mirrors the WB ``replace days=0 if number==0; gen days =
        days_av * number``: zero workers contribute zero days; otherwise
        days-per-worker x number of workers."""
        n = _num(df, n_key)
        d = _num(df, d_key)
        if n is None or d is None:
            return None
        d = d.where(n != 0, 0)
        return d * n

    def _hired_block(df, prefix):
        """(PersonDays, Wage) for a hired block (man/woman/child days +
        reported daily wages)."""
        if df is None:
            return None, None
        parts = [
            _member_days(df, f'{prefix}_n_m', f'{prefix}_d_m'),
            _member_days(df, f'{prefix}_n_w', f'{prefix}_d_w'),
            _member_days(df, f'{prefix}_n_c', f'{prefix}_d_c'),
        ]
        parts = [p for p in parts if p is not None]
        if not parts:
            return None, None
        days = parts[0]
        for p in parts[1:]:
            days = days.add(p, fill_value=0)
        # reported cash daily wages (NOT a median imputation); zero out the
        # wage where that member group did not work, as the WB does before
        # taking medians, then average the reported member wages.
        wparts = []
        for n_key, w_key in ((f'{prefix}_n_m', f'{prefix}_w_m'),
                             (f'{prefix}_n_w', f'{prefix}_w_w'),
                             (f'{prefix}_n_c', f'{prefix}_w_c')):
            w = _num(df, w_key)
            n = _num(df, n_key)
            if w is None:
                continue
            if n is not None:
                w = w.where(n != 0)          # only members actually hired
            wparts.append(w)
        if wparts:
            wage = pd.concat(wparts, axis=1).mean(axis=1)
        else:
            wage = pd.Series(pd.NA, index=df.index, dtype='Float64')
        return days, wage.astype('Float64')

    def _other_block(df, prefix):
        """PersonDays for an other/exchange block (no wage)."""
        if df is None:
            return None
        parts = [
            _member_days(df, f'{prefix}_n_m', f'{prefix}_d_m'),
            _member_days(df, f'{prefix}_n_w', f'{prefix}_d_w'),
            _member_days(df, f'{prefix}_n_c', f'{prefix}_d_c'),
        ]
        parts = [p for p in parts if p is not None]
        if not parts:
            return None
        days = parts[0]
        for p in parts[1:]:
            days = days.add(p, fill_value=0)
        return days

    def _family_block(df, members):
        """PersonDays for a family block = Sum over member slots of
        weeks x days-per-week (WB: family_labor_days = number_weeks *
        days_per_week, summed across the member loop)."""
        if df is None or not members:
            return None
        total = None
        for did_col, weeks_col, days_col in members:
            weeks = pd.to_numeric(df[weeks_col], errors='coerce').astype('Float64') \
                if weeks_col in df.columns else None
            days = pd.to_numeric(df[days_col], errors='coerce').astype('Float64') \
                if days_col in df.columns else None
            if weeks is None or days is None:
                continue
            if did_col and did_col in df.columns:
                nobody = _zero_member_id(df[did_col])
                weeks = weeks.mask(nobody, 0)
                days = days.mask(nobody, 0)
            md = weeks * days
            total = md if total is None else total.add(md, fill_value=0)
        return total

    def _apply_pp_filter(df):
        if df is None:
            return None
        f = c.get('pp_filter')
        if not f:
            return df
        col, keep = f
        if col not in df.columns:
            return df
        v = pd.to_numeric(df[col], errors='coerce')
        return df[v.isin(keep)].copy()

    pp = _apply_pp_filter(pp_roster)
    ph = ph_labor

    pieces = []   # list of (frame_with_plot_id+i, source, days_series, wage_series_or_None)

    # ----- post-PLANTING (§3 plot roster) -----
    if pp is not None:
        pp_pid = _plot_id_from(pp, c)
        pp_i = pp[c['hhid']].apply(format_id)
        h_days, h_wage = _hired_block(pp, 'pp_h')
        f_days = _family_block(pp, c.get('pp_f_members'))
        o_days = _other_block(pp, 'pp_o')
        for src, days, wage in (('hired', h_days, h_wage),
                                ('family', f_days, None),
                                ('other', o_days, None)):
            if days is None:
                continue
            d = pd.DataFrame({'i': pp_i.values, 'plot_id': pp_pid.values,
                              'source': src, 'PersonDays': days.values,
                              'Derivation': _labor_line_keys(pp, c, f'pp_{src[0]}').to_numpy()})
            d['Wage'] = wage.values if wage is not None else pd.NA
            pieces.append(d)

    # ----- post-HARVEST (§10 labor file; plot x crop -> sum over crops) -----
    if ph is not None:
        ph_pid = _plot_id_from(ph, c)
        ph_i = ph[c['hhid']].apply(format_id)
        h_days, h_wage = _hired_block(ph, 'ph_h')
        f_days = _family_block(ph, c.get('ph_f_members'))
        o_days = _other_block(ph, 'ph_o')
        for src, days, wage in (('hired', h_days, h_wage),
                                ('family', f_days, None),
                                ('other', o_days, None)):
            if days is None:
                continue
            d = pd.DataFrame({'i': ph_i.values, 'plot_id': ph_pid.values,
                              'source': src, 'PersonDays': days.values,
                              'Derivation': _labor_line_keys(ph, c, f'ph_{src[0]}').to_numpy()})
            d['Wage'] = wage.values if wage is not None else pd.NA
            pieces.append(d)

    if not pieces:
        return pd.DataFrame(
            columns=['PersonDays', 'Wage', 'Derivation'],
            index=pd.MultiIndex.from_arrays([[], [], [], []],
                                            names=['t', 'i', 'plot_id', 'source']))

    out = pd.concat(pieces, ignore_index=True)
    out['PersonDays'] = pd.to_numeric(out['PersonDays'], errors='coerce').astype('Float64')
    out['Wage'] = pd.to_numeric(out['Wage'], errors='coerce').astype('Float64')

    # Drop rows with no reported days for that source (the source was not
    # used on that plot -- nothing reported, not a zero).
    out = out.dropna(subset=['plot_id'])
    out = out[out['PersonDays'].notna()].copy()
    out = out[out['i'].notna()].copy()

    # Aggregate PP + PH person-days of the SAME source onto one plot-source
    # row (the survey's two-season split of one source's labor; within-source,
    # NOT a cross-source rollup).  Wage = mean of reported wages across the
    # contributing hired rows (NaN where no cash wage reported).
    out['t'] = t
    out['i'] = out['i'].astype('string')
    out['plot_id'] = out['plot_id'].astype('string')
    out['source'] = out['source'].astype('string')
    by = ['t', 'i', 'plot_id', 'source']
    g = out.groupby(by, dropna=False)
    res = g.agg(PersonDays=('PersonDays', 'sum'),
                Wage=('Wage', 'mean'))
    keys = union_line_keys(out, by)
    assert keys.index.equals(res.index), 'plot_labor: keys and sums are grouped differently'
    res['Derivation'] = keys
    res['PersonDays'] = res['PersonDays'].astype('Float64')
    res['Wage'] = res['Wage'].astype('Float64')
    res = res[['PersonDays', 'Wage', 'Derivation']]
    return res.sort_index()


def people_last7days_for_wave(t, lab, colmap):
    """Build canonical ``people_last7days`` for one Ethiopia ESS wave (GAP 3.1).

    Individual 7-day activity at ``(t, i, pid)`` -- one row per roster
    member of section 4 (lab_roster, sect4_hh_w{N}.dta), carrying ONLY the
    REPORTED per-individual data the WB labor block reads
    (ETH_ESS1.do:1242-1264).  Mirrors Uganda's existing per-individual
    schema (the country we already have for this feature) so the six
    new countries match:

      farm_work / SOB_work / wage_work  reported did-this-activity dummies
                  (worked on the household farm / own non-farm business /
                  for a wage in the last 7 days; nullable bool).
      farm_hrs / SB_hrs / wage_hrs      reported hours on each activity.
      industry    the wage-work industry Preferred Label (harmonize_industry:
                  Agriculture / Fishing / Mining / Manufacturing /
                  Construction / Services), from the SAME code the WB recodes
                  into ind_ag..ind_serv dummies -- we keep the single label.
      working_age reported working-age flag (nullable bool).

    NO household rollups (the WB ``nb_members_working_age`` egen-total is a
    SUM transform over these rows; the ind_* six dummies are trivially
    derived from ``industry``).

    Per-wave source variables (confirmed via get_dataframe):
      W1-W3 (hh_s4* prefix; sect4_hh_w{1,2,3}):
        farm  hh_s4q04 (hours; recode else=1 -> work dummy)
        SOB   hh_s4q05 ; wage hh_s4q07
        employed-gate hh_s4q09 (==2 or missing zeroes the industry dummies)
        industry hh_s4q11_b ; working_age = (hh_s4q01 == "X")
        W2/W3 emit household_id2 / individual_id2.
      W4-W5 (s4* prefix; sect4_hh_w{4,5}):
        farm dummy s4q05 ; SOB dummy s4q08 ; wage dummy s4q12
        farm hrs s4q06 ; SB hrs s4q09 ; wage hrs s4q13
        working_age = (s4q00 == 1) ; industry s4q34d.

    Parameters
    ----------
    t : str
        Wave id -- the ``t`` index value.
    lab : pd.DataFrame
        Raw §4 labor roster (sect4_hh_w{N}.dta), convert_categoricals=False.
    colmap : dict
        Per-wave column map.  Keys:
            hhid, pid                 id columns EMITTED as i / pid (must match
                                      household_roster: household_id2 /
                                      individual_id2 for W2/W3, else
                                      household_id / individual_id).
          activity dummies (present where the wave records a separate dummy):
            farm_work, sob_work, wage_work
          activity hours:
            farm_hrs, sb_hrs, wage_hrs
          where the wave records ONLY hours (W1-W3), pass the hours column as
          BOTH the *_hrs and the *_work key with ``dummy_from_hours=True`` so
          the dummy is recoded from the hours (hours>0 -> worked).
            dummy_from_hours          bool -- recode dummies from hours columns
            industry                  wage-work industry code column
            employed_gate             optional code; ==no_code or missing
                                      zeroes the industry (WB hh_s4q09==2/.)
            employed_no               value of employed_gate meaning "not
                                      employed" (default 2)
            working_age               working-age flag column
            working_age_marker        value meaning working-age:
                                      "X" (W1-W3 string) or 1 (W4-W5 numeric)

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, pid)`` with columns
        farm_work, SOB_work, wage_work (boolean),
        farm_hrs, SB_hrs, wage_hrs (Float64),
        industry (string), working_age (boolean).
    """
    c = colmap
    df = lab.copy()
    industry_map = _eth_industry_label_map()

    def _hours(key):
        col = c.get(key)
        if col is None or col not in df.columns:
            return pd.Series(pd.NA, index=df.index, dtype='Float64')
        return pd.to_numeric(df[col], errors='coerce').astype('Float64')

    def _dummy(work_key, hours_series):
        """nullable-bool did-activity dummy.  If the wave has its own dummy
        column (1=yes/2=no), use it: 1 -> True, 2 -> False, blank -> NA;
        otherwise recode from hours: hours > 0 -> True, hours == 0 -> False,
        blank hours -> NA.

        A blank answer serves NA, not False (maintainer ruling 2026-12-21, GH
        #2161): False only where a gate or screen question says the person did
        no such work.  ESS W1-W3 put no per-activity gate before the hours
        questions (hh_s4q01 marks members aged 7 or more, the module's
        eligibility; hh_s4q09 asks about employment over 12 months), so there
        False comes from hours == 0 alone.  W4-W5 ask a per-activity screen
        (s4q05, s4q08, s4q12), so there False is its "no" (2) alone.  The NA
        paths are explicit because ``Series.mask`` treats an NA condition as a
        match: the former ``mask(h > 0, True).mask(h == 0, False)`` and
        ``_yesno_bool`` both served a blank as False."""
        col = c.get(work_key)
        if c.get('dummy_from_hours') or col is None or col not in df.columns:
            h = pd.to_numeric(hours_series, errors='coerce').astype('Float64')
            values = h.to_numpy(dtype='float64', na_value=np.nan)
            out = pd.Series(pd.NA, index=df.index, dtype='boolean')
            out[values > 0] = True
            out[values == 0] = False
            return out
        return _yesno_bool_col(df, col, yes=1, no=2)

    farm_hrs = _hours('farm_hrs')
    sb_hrs = _hours('sb_hrs')
    wage_hrs = _hours('wage_hrs')

    farm_work = _dummy('farm_work', farm_hrs)
    sob_work = _dummy('sob_work', sb_hrs)
    wage_work = _dummy('wage_work', wage_hrs)

    # working_age flag
    wa_col = c.get('working_age')
    marker = c.get('working_age_marker', 'X')
    if wa_col and wa_col in df.columns:
        col = df[wa_col]
        if isinstance(marker, str):
            working_age = (col.astype('string').str.strip() == marker)
        else:
            working_age = (pd.to_numeric(col, errors='coerce') == marker)
        working_age = working_age.astype('boolean')
    else:
        working_age = pd.Series(pd.NA, index=df.index, dtype='boolean')

    # wage-work industry label (reported, single label -- not the six dummies)
    ind_col = c.get('industry')
    if ind_col and ind_col in df.columns:
        industry = _map_int_codes(df[ind_col], industry_map)
        # WB zeroes the industry dummies for the not-employed; we blank the
        # reported industry label there so a stray code does not survive.
        gate = c.get('employed_gate')
        if gate and gate in df.columns:
            no = c.get('employed_no', 2)
            g = pd.to_numeric(df[gate], errors='coerce')
            industry = industry.where(~(g.isna() | (g == no)), pd.NA)
    else:
        industry = pd.Series(pd.NA, index=df.index, dtype='string')

    out = pd.DataFrame({
        'i':          df[c['hhid']].apply(format_id).values,
        'pid':        df[c['pid']].apply(format_id).values,
        'farm_work':  farm_work.values,
        'SOB_work':   sob_work.values,
        'wage_work':  wage_work.values,
        'farm_hrs':   farm_hrs.values,
        'SB_hrs':     sb_hrs.values,
        'wage_hrs':   wage_hrs.values,
        'industry':   industry.astype('string').values,
        'working_age': working_age.values,
    })
    out['t'] = t
    out['i'] = out['i'].astype('string')
    out['pid'] = out['pid'].astype('string')
    out = out.dropna(subset=['i', 'pid'])
    out = out.set_index(['t', 'i', 'pid'])
    out = out[['farm_work', 'SOB_work', 'wage_work',
               'farm_hrs', 'SB_hrs', 'wage_hrs', 'industry', 'working_age']]
    for col in ['farm_work', 'SOB_work', 'wage_work', 'working_age']:
        out[col] = out[col].astype('boolean')
    for col in ['farm_hrs', 'SB_hrs', 'wage_hrs']:
        out[col] = out[col].astype('Float64')
    out['industry'] = out['industry'].astype('string')
    # Collapse accidental duplicate roster rows for an individual.
    out = out[~out.index.duplicated(keep='first')]
    return out.sort_index()


def _strip_code_prefix(series):
    """Strip a leading ``"N. "`` numeric code prefix from a label Series.

    W4/W5 surface item/unit value labels as ``"1. Teff"`` / ``"1. Kilogram"``
    (the code embedded in the label text); W1-W3 surface bare labels.
    Returns a 'string' Series with the ``"\\d+\\. "`` prefix removed and
    surrounding whitespace stripped, so both forms key the same crosswalk.
    """
    import re
    s = series.astype('string')
    return s.str.replace(r'^\s*\d+\.\s*', '', regex=True).str.strip()


def community_prices_for_wave(t, df, colmap):
    """Build canonical ``community_prices`` for one Ethiopia ESS wave (GAP C).

    Item-level surveyed FOOD prices at ``(t, v, j, u)`` -- one row per
    (EA/cluster, food item, unit) from the ESS *community* price
    questionnaire (Section 10).  The price file differs by wave:

      W1 (2011-12)  sect10b1_com_w1  (the primary 'Marketplace' retail
                    outlet; the survey also fields a secondary outlet
                    sect10b2_com_w1 (Shops/Stalls) -- NOT wired, to keep one
                    market per cluster and the strict (t,v,j,u) grain, matching
                    W2-W5 which each field a single price file per EA).
                    Item/Unit are LABELS; price = Birr (f1) + cents (f2)/100,
                    quantity basis = whole (e1) + decimal (e2)/1000.
      W2 (2013-14)  sect10b2_com_w2  (single price file; sect10b1 is the
                    retail-outlet metadata).  Item/Unit labels; bare Weight
                    (q04) and Price (q05).
      W3 (2015-16)  sect10a2_com_w3  (single price file; sect10a1 is metadata).
                    Item/Unit labels; bare Weight / Price.
      W4 (2018-19)  sect10b_com_w4   Item/Unit value-LABELS carry a code
      W5 (2021-22)  sect10b_com_w5   prefix ("1. Teff"); availability gate
                    cs10bq00 ("is this item available in the market"); bare
                    Weight / Price.

    The reported datum is the surveyed ``Price`` (total Birr) for a
    ``Quantity`` amount of unit ``u`` (e.g. 3000 Birr for 100 Kg of Teff),
    so BOTH are carried -- the per-unit price is ``Price / Quantity``, a
    transformation, NEVER baked in here (mirrors how ``food_acquired``
    carries Quantity + Expenditure and lets ``food_prices`` derive the
    unit value).  NO median/mean across clusters, NO community->household
    imputation: this is the raw surveyed cluster price.

    Label unification: ``j`` resolves to ``harmonize_food`` Preferred Labels
    (so it joins ``food_acquired.j`` / ``crop_production.j``) via the
    ``harmonize_community_price`` crosswalk, falling back to the
    code-prefix-stripped raw string for the many exact-match food items.
    Rows whose item does NOT resolve to a ``harmonize_food`` label (the
    non-food community goods: Charcoal, Firewood, soap, Matches, ploughs,
    fertilizer, ...) are DROPPED -- this is the community-FOOD-price feature.
    ``u`` resolves to the shared ``u`` table Preferred Labels.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2018-19"``) -- the ``t`` index value.
    df : pd.DataFrame
        Raw community price file for the wave, loaded with
        ``convert_categoricals=True`` (so item/unit columns carry the Stata
        value-label strings the crosswalk keys on).
    colmap : dict
        Per-wave column map.  Keys:
            v        EA/cluster id column EMITTED as ``v`` (must match
                     sample().v: ea_id for W1/W4/W5, ea_id2 for W2/W3).
            item     surveyed item label column.
            unit     surveyed unit label column.
          price / quantity -- exactly ONE of these two forms:
            price, quantity                 single Birr / weight columns
                                            (W2-W5).
            price_whole, price_cents,
            qty_whole, qty_decimal          split Birr+cents / whole+decimal
                                            columns (W1: price = whole +
                                            cents/100, qty = whole +
                                            decimal/1000).
          optional:
            avail, avail_yes                availability-gate column + its
                                            "available" code; rows not
                                            flagged available are dropped
                                            (W4/W5 cs10bq00).

    Returns
    -------
    pd.DataFrame indexed by ``(t, v, j, u)`` with columns:
        ``Price``     reported surveyed price (Birr) for ``Quantity`` of ``u``.
        ``Quantity``  the native quantity basis the price refers to (the
                      survey's Weight/Amount field), carried so the per-unit
                      price is derivable downstream without baking it in.
    """
    return _price_index(_community_price_rows(t, df, colmap))


def _community_price_rows(t, df, colmap):
    """Keep the original row index through the food and availability filters."""
    c = colmap
    food_labels = set(harmonized_food_labels(fn=_eth_orgfile_path()).values())

    # Item / unit crosswalks (Original Label -> Preferred Label), keyed on
    # the code-prefix-stripped surveyed string.
    item_xwalk = df_from_orgfile(_eth_orgfile_path(),
                                 name='harmonize_community_price',
                                 set_columns=True, to_numeric=False,
                                 encoding='utf-8')
    item_map = {str(k).strip(): str(v).strip()
                for k, v in zip(item_xwalk['Original Label'],
                                item_xwalk['Preferred Label'])
                if pd.notna(v)}
    u_xwalk = df_from_orgfile(_eth_orgfile_path(), name='u',
                              set_columns=True, to_numeric=False,
                              encoding='utf-8')
    unit_map = {str(k).strip(): str(v).strip()
                for k, v in zip(u_xwalk['Original Label'],
                                u_xwalk['Preferred Label'])
                if pd.notna(v)}

    out = pd.DataFrame(index=df.index)
    out['v'] = df[c['v']].astype('string').str.strip()

    j_raw = _strip_code_prefix(df[c['item']])
    out['j'] = j_raw.map(lambda x: item_map.get(x, x) if pd.notna(x) else pd.NA)

    u_raw = _strip_code_prefix(df[c['unit']])
    out['u'] = u_raw.map(lambda x: unit_map.get(x, x) if pd.notna(x) else pd.NA)

    if 'price' in c:
        out['Price'] = pd.to_numeric(df[c['price']], errors='coerce')
    else:
        whole = pd.to_numeric(df[c['price_whole']], errors='coerce')
        cents = pd.to_numeric(df[c['price_cents']], errors='coerce').fillna(0)
        out['Price'] = whole + cents / 100.0
    if 'quantity' in c:
        out['Quantity'] = pd.to_numeric(df[c['quantity']], errors='coerce')
    else:
        qw = pd.to_numeric(df[c['qty_whole']], errors='coerce')
        qd = pd.to_numeric(df[c['qty_decimal']], errors='coerce').fillna(0)
        out['Quantity'] = qw + qd / 1000.0

    # Availability gate (W4/W5): drop items the enumerator marked unavailable.
    if 'avail' in c and c['avail'] in df.columns:
        avail = _strip_code_prefix(df[c['avail']])
        out = out[avail == str(c['avail_yes'])]

    out['t'] = t

    # Keep only FOOD items that resolve to a harmonize_food Preferred Label,
    # carrying a positive reported price, with a non-empty v / u.
    out = out[out['j'].isin(food_labels)]
    out = out[out['Price'].notna() & (out['Price'] > 0)]
    out = out[out['Quantity'].notna() & (out['Quantity'] > 0)]
    out = out[out['v'].notna() & (out['v'].str.len() > 0)]
    out = out[out['u'].notna() & (out['u'].str.len() > 0) & (out['u'] != 'nan')]

    out['Price'] = out['Price'].astype('Float64')
    out['Quantity'] = out['Quantity'].astype('Float64')
    out['v'] = out['v'].astype('string')
    out['j'] = out['j'].astype('string')
    out['u'] = out['u'].astype('string')
    return out


def _price_index(out):
    """Build the script's storage index before the framework drops the extra i."""
    # community_prices is a CLUSTER table -- there is no household i, the
    # natural grain is (t, v, j, u).  But the framework's
    # local_tools.map_index() (run on EVERY read path) unconditionally swaps
    # j -> i whenever a `j` index level is present and an `i` level is NOT (a
    # legacy food_acquired inversion).  That swap would rename our item level
    # `j` to `i`, drop `j`, and collapse the table to (t, v, u).  To keep `j`
    # intact WITHOUT touching the framework, carry a redundant `i` level (set
    # equal to the cluster v) positioned BEFORE `j`: map_index then sees i
    # present and j after i, so it does NOT swap, and the framework's
    # _normalize_dataframe_index drops the undeclared `i` (data_scheme
    # declares (t, v, j, u)), leaving the canonical (t, v, j, u) grain.  v
    # already in the index means _join_v_from_sample is skipped; the spurious
    # i==v never reaches the API.  This is the same pattern Malawi /
    # Mali / Tanzania community_prices use (see Malawi.assemble_community_prices).
    out['i'] = out['v']

    columns = ['Price', 'Quantity']
    if 'Derivation' in out:
        columns.append('Derivation')
    out = out.set_index(['t', 'v', 'i', 'j', 'u'])[columns]
    # One reported price per (t, v, j, u): keep the first where the survey
    # records two readings that map to the same key (W3 has a handful; this
    # is a stable de-dup, NOT an average across clusters).
    chk = out.reset_index()
    out = out[~chk.duplicated(['t', 'v', 'j', 'u']).values]
    return out.sort_index()


# GH #2632. Section 10B records the bill for the entire quantity. Compare
# native item codes within the round, before any food-name consolidation.
ESS10B_GRAMS = 'Ethiopia::community_prices::inferred-grams'
_ESS10B = {
    '2018-19': ('sect10b_com_w4.dta', 75, 'b3ce5a5dab395838f3360a58b35118ee25e76eb8ec01220a373db26531406546'),
    '2021-22': ('sect10b_com_w5.dta', 9, 'cdd817e04c2eff1e280b079a146a0ba488502bbaca7a4b14d0748663e1951b60'),
}
_ESS10B_COLUMNS = dict(v='ea_id', item='cs10bq02', unit='cs10bq03', price='cs10bq05',
                      quantity='cs10bq04', avail='cs10bq00', avail_yes='Yes')


def _ess10b_supported(raw):
    """Source positions supported as grams in one full wave. No household inputs."""
    from lsms_library.crop_valuation import _other_sellers

    valid = (raw.cs10bq00.eq(1) & raw.cs10bq04.gt(0) & raw.cs10bq05.gt(0)
             & raw.cs10bq02.notna() & raw.ea_id.notna())
    kg = raw.loc[valid & raw.cs10bq03.eq(1)]
    grams = raw.loc[valid & raw.cs10bq03.eq(2)]
    rate = kg.cs10bq05.astype(float) / kg.cs10bq04.astype(float)
    # Each other area gets one vote for the item, even if several outlets
    # supplied a price. Pass each median as a ratio with denominator one.
    keys = ['cs10bq02', 'ea_id']
    votes = rate.groupby([kg[k] for k in keys], sort=False).median().reset_index(name='rate')
    n = len(votes)
    votes['peer'], votes['others'] = _other_sellers(
        votes[['cs10bq02']], votes.ea_id.to_numpy(), np.ones(n, dtype=bool),
        votes.rate.to_numpy(), np.ones(n))
    x = kg.loc[kg.cs10bq04.eq(1000) & kg.cs10bq05.ne(1)].join(
        votes.set_index(keys)[['peer', 'others']], on=keys, validate='many_to_one')
    # With 1,000 g, the entire price is the rate per kg. Reject a plausible
    # transposition of the price and quantity fields.
    price = x.cs10bq05.astype(float)
    eligible = (x.others.ge(10) & (price / 1000 / x.peer).le(.01)
                & (price / x.peer).between(.5, 2)
                & ~(1000 / price / x.peer).between(.5, 2))
    one = kg.loc[kg.cs10bq04.eq(1)]
    grams = grams.loc[grams.cs10bq04.between(900, 1100)]
    supported = []
    for row in x.loc[eligible].itertuples():
        matches = (one.cs10bq02.eq(row.cs10bq02) & one.ea_id.ne(row.ea_id)
                   & one.cs10bq05.eq(row.cs10bq05))
        nearby = (grams.cs10bq02.eq(row.cs10bq02) & grams.ea_id.ne(row.ea_id)
                  & (grams.cs10bq05.astype(float) / row.cs10bq05).between(.9, 1.1))
        if matches.any() and grams.loc[nearby, 'ea_id'].nunique() >= 2:
            supported.append(row.Index)
    return supported


def _ess10b_review(wave, path):
    """Reconcile native codes with the mapped food rows and bind the approved set."""
    import hashlib

    _, expected, digest = _ESS10B[wave]
    labels = get_dataframe(path, convert_categoricals=True).reset_index(drop=True)
    raw = get_dataframe(path, convert_categoricals=False, missing_codes=False,
                        columns=['ea_id', 'cs10bq00', 'cs10bq02', 'cs10bq03',
                                 'cs10bq04', 'cs10bq05']).reset_index(drop=True)
    common = ['ea_id', 'cs10bq04', 'cs10bq05']
    if not raw[common].equals(labels[common]):
        raise ValueError(f'ESS {wave} price labels and codes do not align (#2632)')
    rows = _community_price_rows(wave, labels, _ESS10B_COLUMNS)
    selected = rows.index.intersection(_ess10b_supported(raw))
    inputs = rows.loc[selected].join(raw, validate='one_to_one')
    # Guard both the original reading and the key after the unit changes.
    # Each approved (t,v,j) has just one row, including all other units.
    duplicate = rows.duplicated(['t', 'v', 'j'], keep=False)
    if (len(inputs) != expected or duplicate.loc[selected].any()
            or not inputs.u.eq('Kg').all()):
        raise ValueError(f'ESS {wave} price selection changed or overlaps another quote (#2632)')
    records = sorted([r.v, r.j, float(r.cs10bq02).hex(), float(r.cs10bq03).hex(),
                      float(r.cs10bq04).hex(), float(r.cs10bq05).hex()]
                     for r in inputs.itertuples())
    payload = json.dumps([wave, records], separators=(',', ':')).encode('utf-8')
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError(f'ESS {wave} reviewed price answers changed. Recheck the units (#2632)')
    return rows, inputs


def derive_ess10b_inferred_grams(wave, path):
    """Compile ESS 10B with only the reviewed unit changes (#2632)."""
    rows, inputs = _ess10b_review(wave, path)
    rows['Derivation'] = pd.Series(pd.NA, index=rows.index, dtype='string')
    rows.loc[inputs.index, 'u'] = 'Gram'
    rows.loc[inputs.index, 'Derivation'] = ESS10B_GRAMS
    return _price_index(rows)


def inputs_ess10b_inferred_grams(wave):
    """Original unit and §10B answers on the unit-independent (t, v, j) key."""
    from lsms_library.paths import countries_root

    path = countries_root() / 'Ethiopia' / wave / 'Data' / _ESS10B[wave][0]
    _, inputs = _ess10b_review(wave, path)
    return inputs.set_index(['t', 'v', 'j'], verify_integrity=True).sort_index()


# GH #1120: narrowly reconciled locating-cover helpers; ledger §§2–5.
def ea_id2_crosswalk(*covers):
    """``{ea_id: ea_id2}`` from the ``(ea_id, ea_id2)`` pairs ``covers`` carry.

    ESS2 re-identified every W1 EA (``ea_id``, 11 characters) as ``ea_id2``
    (15 characters; a complete bijection, CONTENTS.org "Cluster (PSU)
    identifier"), and the W2 and W3 household covers carry both columns.  The
    W3 AGRICULTURE cover carries ``ea_id`` only, so its households need this
    crosswalk to reach W3's ``v`` keyspace (GH #1120 D1).  ``covers`` are raw
    frames, read with ``convert_categoricals=False``.  An ``ea_id`` that maps
    to more than one ``ea_id2`` across them (two do, in the W3 household
    cover) is AMBIGUOUS and is left out of the result: the caller refuses it
    rather than choosing one.
    """
    pairs = pd.concat([pd.DataFrame({'ea_id': c['ea_id'].apply(format_id).values,
                                     'ea_id2': c['ea_id2'].apply(format_id).values})
                       for c in covers], ignore_index=True)
    pairs = pairs.dropna()
    pairs = pairs[(pairs['ea_id'].str.strip() != '')
                  & (pairs['ea_id2'].str.strip() != '')].drop_duplicates()
    unique = pairs.groupby('ea_id')['ea_id2'].transform('nunique') == 1
    return pairs[unique].set_index('ea_id')['ea_id2'].to_dict()

def _agriculture_only_households(t, hh, pp, colmap, codes, ea_crosswalk=None):
    """The households the AGRICULTURE cover ``pp`` records and the household
    cover ``hh`` does not, one row each (GH #1120 D1), or ``None`` if there
    are none.  Both frames are read with ``convert_categoricals=False``.

    Columns: ``i``, ``v`` (the agriculture cover's EA -- ``colmap['pp_ea']``,
    default ``colmap['ea']`` -- placed in the household cover's keyspace
    through ``ea_crosswalk`` where given), ``weight`` (when ``colmap`` names
    one) and the raw ``codes`` columns.  The cover is HOLDER grain: a
    household's rows must agree on EA, weight and every code, or this RAISES;
    so does a blank EA or one the crosswalk cannot place (absent or
    ambiguous).  Nothing is guessed.
    """
    c = colmap
    pp_ea = c.get('pp_ea', c['ea'])
    hh_ids = set(hh[c['hhid']].apply(format_id).dropna())
    i = pp[c['hhid']].apply(format_id)
    keep = (i.notna() & (i.astype('string').str.strip() != '') & ~i.isin(hh_ids)).to_numpy()
    if not keep.any():
        return None
    a = pd.DataFrame({'i': i[keep].values,
                      '_ea': pp.loc[keep, pp_ea].apply(format_id).values})
    agree = ['_ea']
    # W2 linkage authority must agree at holder grain too (ledger §4).
    if t == '2013-14':
        for col in ('household_id', 'ea_id'):
            a[col] = pp.loc[keep, col].apply(format_id).values
            agree.append(col)
    if c.get('weight'):
        a['weight'] = pd.to_numeric(pp.loc[keep, c['weight']], errors='raise').astype(float).values
        agree.append('weight')
    for col in codes:
        a[col] = pd.to_numeric(pp.loc[keep, col], errors='raise').values
        agree.append(col)
    vary = a.groupby('i')[agree].nunique(dropna=False)
    n_vary = int((vary > 1).any(axis=1).sum())
    if n_vary:
        raise ValueError(
            f"{t}: {n_vary} agriculture-cover household(s) carry more than one "
            f"EA / weight / {' / '.join(codes)} code across their holder rows; "
            "which is the household's is not something the survey says.")
    a = a.drop_duplicates('i').reset_index(drop=True)
    v = a['_ea'].map(ea_crosswalk) if ea_crosswalk is not None else a['_ea']
    n_v = int((v.isna() | (v.astype('string').str.strip() == '')).sum())
    if n_v:
        raise ValueError(
            f"{t}: {n_v} agriculture-cover household(s) have no EA in the "
            "sample's v keyspace (blank, or not placed by the crosswalk -- "
            "absent from it or ambiguous in it).")
    a['v'] = v.values
    if t in ('2013-14', '2015-16'):
        if not a['v'].eq(a['i'].str[:15]).all():
            raise ValueError(f'{t}: recorded EA disagrees with household prefix cross-check')
    return a.drop(columns='_ea')

def _decode_codes(t, hh, hh_values, col, codes):
    """Decode agriculture-cover ``codes`` of variable ``col`` through the
    HOUSEHOLD cover: ``hh`` holds its codes (``convert_categoricals=False``),
    ``hh_values`` the value each household-cover row carries for ``col``
    (its label, or the value a built frame serves), row for row.  The two
    covers label the same codes differently, so decoding by code is what
    makes an agriculture household spelled as the household cover spells it.
    A code the household cover labels two ways, or never uses, RAISES."""
    m = pd.DataFrame({'code': pd.to_numeric(hh[col], errors='raise').values,
                      'label': pd.Series(hh_values).values})
    m = m.dropna(subset=['code']).drop_duplicates()
    if not m['code'].is_unique:
        raise ValueError(f"{t}: the household cover labels one {col} code two ways")
    lut = dict(zip(m['code'], m['label']))
    codes = pd.Series(codes).reset_index(drop=True)
    n_code = int((~codes.isin(list(lut))).sum())
    if n_code:
        raise ValueError(
            f"{t}: {n_code} agriculture-cover household(s) carry a {col} code "
            "the household cover never uses, so there is no household-cover "
            "label to decode it with.")
    return codes.map(lut)

def zone_key(region_code, zone_code):
    """``'RRZZ'``: the ESS Region code and Zone code, two digits each (GH #2156).

    ``cluster_features.District`` is the cover's ``saq02``, labelled "Zone
    Code" in all five household covers, and a zone code is numbered WITHIN its
    Region (``saq01``): measured 2026-12-21, 17 / 19 / 19 / 20 / 20 zone codes
    occur in more than one region (W1-W5).  The pair is the zone, and its
    padded form is the first four characters of the wave's EA id in every
    household of every wave (3,969 / 5,262 / 4,954 / 6,770 / 4,959 of them).
    Ruling A3 (2026-12-21): namespace it by Region at source, padded.

    Both inputs are codes (numbers, or W4/W5's zero-padded strings), row for
    row.  NA where either is NA; a code that is not a whole number in 0-99
    RAISES.  Returns a ``string`` Series on a fresh RangeIndex.
    """
    r = pd.to_numeric(pd.Series(region_code).reset_index(drop=True), errors='raise')
    z = pd.to_numeric(pd.Series(zone_code).reset_index(drop=True), errors='raise')
    for name, x in (('Region (saq01)', r), ('Zone (saq02)', z)):
        bad = x.notna() & ((x < 0) | (x > 99) | (x % 1 != 0))
        if bad.any():
            raise ValueError(f"zone_key: {int(bad.sum())} {name} code(s) are not a "
                             f"whole number in 0-99, e.g. {x[bad].head(3).tolist()}")
    pad = lambda x: x.astype('Int64').astype('string').str.zfill(2)
    return pad(r) + pad(z)


def _namespace_district(t, df, hh, hh_i):
    """*df* with ``District`` replaced by :func:`zone_key` of each household's
    cover codes (GH #2156).  ``hh`` is the household cover (codes) and ``hh_i``
    its formatted household ids, row for row.  A household the cover holds
    twice with two keys, or one it lacks, RAISES."""
    key = pd.Series(zone_key(hh['saq01'], hh['saq02']).values, index=hh_i.values)
    key = key[key.index.notna()]
    two = key.groupby(level=0).nunique(dropna=False) > 1
    if two.any():
        raise ValueError(f"{t}: {int(two.sum())} household(s) carry two Region / Zone "
                         "codes on the household cover")
    key = key[~key.index.duplicated()]
    i = pd.Series(df.index.get_level_values('i'))
    if not i.isin(key.index).all():
        raise ValueError(f"{t}: {int((~i.isin(key.index)).sum())} cluster_features "
                         "household(s) are not on the household cover")
    out = df.copy()
    out['District'] = i.map(key).to_numpy(dtype=object, na_value=None)
    out.attrs = df.attrs.copy()
    return out


def _check_district_is_ea_prefix(t, df):
    """The zone key is the first four characters of the EA id: asserted on every
    row, so a release that broke the identity would raise, not be served."""
    v = pd.Series(df.index.get_level_values('v')).astype('string')
    d = pd.Series(df['District'].to_numpy()).astype('string')
    bad = d.notna() & (d != v.str[:4])
    if bad.any():
        raise ValueError(f"{t}: {int(bad.sum())} cluster_features row(s) whose "
                         "Region / Zone key is not the prefix of their EA id")


CLUSTER_AGRICULTURE_SOURCES = {
    '2011-12': dict(cover='sect_cover_hh_w1.dta', agri='sect_cover_pp_w1.dta',
                    hhid='household_id', ea='ea_id', rural='rural', weight='pw',
                    geo=('Pub_ETH_HouseholdGeovariables_Y1.dta', 'LAT_DD_MOD', 'LON_DD_MOD')),
    '2013-14': dict(cover='sect_cover_hh_w2.dta', agri='sect_cover_pp_w2.dta',
                    hhid='household_id2', ea='ea_id2', rural='rural', weight='pw2',
                    geo=('Pub_ETH_HouseholdGeovars_Y2.dta', 'lat_dd_mod', 'lon_dd_mod')),
    '2015-16': dict(cover='sect_cover_hh_w3.dta', agri='sect_cover_pp_w3.dta',
                    hhid='household_id2', ea='ea_id2', pp_ea='ea_id', rural='rural', weight='pw_w3',
                    crosswalk=(('2015-16', 'sect_cover_hh_w3.dta'),
                               ('2013-14', 'sect_cover_hh_w2.dta')),
                    geo=('ETH_HouseholdGeovars_y3.dta', 'lat_dd_mod', 'lon_dd_mod')),
    '2018-19': dict(cover='sect_cover_hh_w4.dta', agri='sect_cover_pp_w4.dta',
                    hhid='household_id', ea='ea_id', rural='saq14', weight='pw_w4',
                    geo=('ETH_HouseholdGeovariables_Y4.dta', 'lat_mod', 'lon_mod')),
    '2021-22': dict(cover='sect_cover_hh_w5.dta', agri='sect_cover_pp_w5.dta',
                    hhid='household_id', ea='ea_id', rural='saq14', weight='pw_w5',
                    geo=('eth_householdgeovariables_y5.dta', 'lat_dd_mod', 'lon_dd_mod')),
}

def cluster_features(df):
    """``df_edit`` hook of every wave's YAML ``cluster_features`` (GH #1120 D1).

    ``sample()`` takes the households the survey recorded ONLY in the
    agriculture cover (:func:`with_agriculture_cover_households`), so
    ``sample.v`` holds EAs that have no household-cover row -- where recorded covers establish them -- and that ``cluster_features``, built from the household cover,
    did not hold.  ``sample.v`` and ``cluster_features.v`` must be one
    keyspace (the Nigeria ruling of 2026-10-23, GH #1261), so this hook
    appends, at the HOUSEHOLD grain the YAML frame has, the agriculture-only
    households of exactly those EAs; ``Wave.cluster_features`` then projects
    the frame onto ``(t, v)`` through the audited Site 2 collapse, as always.

    * Only EAs the household cover LACKS.  An EA it has keeps the household
      cover as authoritative (the YAML's own ``merge_how: left`` rationale),
      so every existing ``(t, v)`` row is unchanged; its agriculture-only
      households would add nothing but projection noise (W5: one sits 120 km
      from its EA's fix).
    * ``District`` is the zone keyed by its Region, ``'RRZZ'``
      (:func:`zone_key`, GH #2156), from the cover's own codes on EVERY row,
      household cover and agriculture cover alike, and asserted to be the
      first four characters of the row's EA id.
    * ``Region`` / ``Rural`` are decoded by CODE through the
      values this very frame's household-cover rows carry -- the household
      cover's labels, after the YAML's own ``mapping:`` -- so a new EA is
      spelled exactly as the YAML spells the others.  A code no household-
      cover row uses RAISES (:func:`_decode_codes`).
    * ``Latitude`` / ``Longitude`` come from the wave's geovariables file, by
      household, only where the household is in it (W3's are not; W5's 5 of
      29 are not) -- never borrowed from another EA or wave.
    * W3's agriculture cover carries only ``ea_id``: ``v`` comes through
      :func:`ea_id2_crosswalk`, as for ``sample``, and must be the prefix of
      its ``household_id2``.

    The hook reads the covers by path (``countries_root()``). Each wave also
    declares the hook-only inputs in its ``cluster_features.locating_covers``
    block, so changing a tracked sidecar invalidates the wave and country
    caches (GH #1288).
    """
    if df.empty or 't' not in (df.index.names or []) or 'v' not in df.index.names:
        return df
    waves = set(map(str, df.index.get_level_values('t')))
    if len(waves) != 1:
        return df
    t = waves.pop()
    spec = CLUSTER_AGRICULTURE_SOURCES.get(t)
    if spec is None:
        if 'District' in df.columns:
            # A bare zone code would be served (GH #2156): a wave must name its covers.
            raise ValueError(f"cluster_features {t}: no CLUSTER_AGRICULTURE_SOURCES "
                             "entry, so District cannot be keyed by its Region")
        return df
    from lsms_library.paths import countries_root
    root = countries_root() / 'Ethiopia'

    def _read(wave, fn, convert=False):
        return get_dataframe(str(root / wave / 'Data' / fn), convert_categoricals=convert)

    hh = _read(t, spec['cover'])
    hh_i = hh[spec['hhid']].apply(format_id)
    if 'District' in df.columns:
        # GH #2156 (ruling A3): District is the zone, keyed by its Region.
        df = _namespace_district(t, df, hh, hh_i)
        _check_district_is_ea_prefix(t, df)
    xw = (ea_id2_crosswalk(*[_read(w, f) for w, f in spec['crosswalk']])
          if spec.get('crosswalk') else None)
    rural = spec['rural']
    colmap = {k: spec[k] for k in ('hhid', 'ea', 'pp_ea', 'weight') if k in spec}
    a = _agriculture_only_households(t, hh, _read(t, spec['agri']), colmap,
                                     codes=['saq01', 'saq02', rural], ea_crosswalk=xw)
    if a is None:
        return df
    if xw is not None:
        n_pfx = int((a['v'].astype(str) != a['i'].astype(str).str[:15]).sum())
        assert n_pfx == 0, f"{t}: {n_pfx} crosswalked EAs are not their household_id2's prefix"
    a = a[~a['v'].isin(set(df.index.get_level_values('v')))].reset_index(drop=True)
    if a.empty:
        return df

    served = df.reset_index()
    served = served[~served['i'].duplicated()].set_index('i')
    new = pd.DataFrame({'t': t, 'v': a['v'].astype(object).values,
                        'i': a['i'].astype(object).values})
    for code, col in (('saq01', 'Region'), (rural, 'Rural')):
        if col in served.columns:
            new[col] = _decode_codes(t, hh, hh_i.map(served[col]).values, code,
                                     a[code]).values
    if 'District' in served.columns:
        # From the agriculture cover's own codes (GH #2156): a bare zone code
        # names a zone only with its Region, so it is not decoded by itself.
        new['District'] = zone_key(a['saq01'], a['saq02']).to_numpy(dtype=object,
                                                                     na_value=None)
    fn, lat, lon = spec['geo']
    geo = _read(t, fn)
    gi = geo[spec['hhid']].apply(format_id)
    g = pd.DataFrame({'Latitude': geo[lat].values, 'Longitude': geo[lon].values},
                     index=gi.values)
    g = g[g.index.isin(set(new['i']))]
    assert g.index.is_unique, f"{t}: {fn} gives a household two fixes"
    for col in ('Latitude', 'Longitude'):
        if col in served.columns:
            new[col] = new['i'].map(g[col]).values
    new = new.set_index(list(df.index.names))[list(df.columns)]
    result = pd.concat([df, new])
    result.attrs = df.attrs.copy()
    if 'District' in result.columns:
        _check_district_is_ea_prefix(t, result)
    return result

# GH #1741: `sample.strata` is a library construction.  Entry: `_/derivations.yml`.
REGION_RURAL_STRATUM = 'Ethiopia::sample::region-rural-stratum'


def derive_region_rural_stratum(region, rural):
    """``'<region label> <Rural>'``, the served ``sample.strata`` before spelling.

    ``region`` is the household cover's ``saq01`` label and ``rural`` the wave
    script's own ``Rural`` ('Rural' / 'Urban'); both are Series, row for row.
    This is the expression the five wave scripts and
    :func:`with_agriculture_cover_households` each spelled out before GH #1741,
    moved here unchanged, so a missing ``rural`` still yields the region alone
    and not NA.  The country's ``#+name: strata`` table folds region spellings
    at read time.  No options, by design (``SkunkWorks/derived_values.org``).
    """
    return (region.astype(str).str.strip() + ' ' + rural.fillna('')).str.strip()


def stamp_region_rural_stratum(sample):
    """Stamp the registry key on every ``sample`` row that has a ``strata``.

    Called by each wave script after the agriculture-cover households are
    appended, the last step that adds rows.
    """
    out = sample.copy()
    key = pd.Series(REGION_RURAL_STRATUM, index=out.index, dtype='string')
    out['Derivation'] = key.where(out['strata'].notna())
    out.attrs = sample.attrs.copy()
    return out


def inputs_region_rural_stratum(wave):
    """The raw cover answers behind one wave's ``strata``, at ``(t, i)``.

    One row per household, ``i`` wave-native (``household_id2`` in W2/W3;
    ``Country.derivation_inputs`` re-keys it).  ``saq01`` and ``rural`` (W1-W3)
    / ``saq14`` (W4/W5) hold the label the construction reads, the household
    cover's, and ``<name>_code`` the code recorded for the household.
    ``module`` names the cover.  A ``sect_cover_pp`` row is a household only the
    agriculture cover records (GH #1120 D1): it records codes, and its labels
    are the household cover's for those codes, as the build decodes them.
    """
    from lsms_library.paths import countries_root
    if wave not in CLUSTER_AGRICULTURE_SOURCES:
        raise ValueError(f"no Ethiopia cover is declared for {wave!r}; waves are "
                         f"{sorted(CLUSTER_AGRICULTURE_SOURCES)}")
    spec = CLUSTER_AGRICULTURE_SOURCES[wave]
    root = countries_root() / 'Ethiopia'

    def _read(w, fn, convert=False):
        return get_dataframe(str(root / w / 'Data' / fn), convert_categoricals=convert)

    names = ['saq01', spec['rural']]
    hh = _read(wave, spec['cover'])
    labels = _read(wave, spec['cover'], convert=True)
    rows = pd.DataFrame({'t': wave, 'i': hh[spec['hhid']].apply(format_id).values,
                         'module': 'sect_cover_hh'})
    for name in names:
        rows[name] = labels[name].astype(object).values
        rows[f'{name}_code'] = hh[name].values
    frames = [rows]
    xw = (ea_id2_crosswalk(*[_read(w, f) for w, f in spec['crosswalk']])
          if spec.get('crosswalk') else None)
    colmap = {k: spec[k] for k in ('hhid', 'ea', 'pp_ea', 'weight') if k in spec}
    a = _agriculture_only_households(wave, hh, _read(wave, spec['agri']), colmap,
                                     codes=names, ea_crosswalk=xw)
    if a is not None:
        extra = pd.DataFrame({'t': wave, 'i': a['i'].astype(object).values,
                              'module': 'sect_cover_pp'})
        for name in names:
            extra[name] = _decode_codes(wave, hh, labels[name].astype(str), name,
                                        a[name]).values
            extra[f'{name}_code'] = a[name].values
        frames.append(extra)
    return pd.concat(frames, ignore_index=True).set_index(['t', 'i'])


def with_agriculture_cover_households(sample, t, hh, hh_labels, pp, colmap,
                                      rural_map, ea_crosswalk=None):
    """Append to a wave's ``sample`` the households recorded ONLY in the
    agriculture cover (GH #1120 D1).

    ``sample`` is the wave script's household-cover frame, before
    ``set_index`` -- columns ``i, v, weight, Rural, strata, panel_weight, t``.
    It is returned unchanged when the agriculture cover holds no household
    the household cover lacks (W1), and otherwise with one row appended per
    such household; no existing row is touched.

    ``hh`` is the household cover read with ``convert_categoricals=False``
    and ``hh_labels`` the same file read with labels (the frame the script
    built ``sample`` from), row for row.  ``pp`` is the agriculture cover
    ``sect_cover_pp_w{N}``, codes.  ``colmap`` names ``hhid``, ``ea`` (the
    household cover's ``v`` column), ``weight`` and ``rural``; optionally
    ``pp_ea`` (the agriculture cover's EA column, default ``ea``) and
    ``region`` (default ``saq01``).  ``rural_map`` is the script's own
    label -> Rural/Urban map.  ``ea_crosswalk`` maps the agriculture cover's
    EA onto the household cover's ``v`` keyspace where the two differ (W3:
    :func:`ea_id2_crosswalk`).

    Rules, each enforced, never assumed:

    * the agriculture cover is HOLDER-grain; a household's rows must agree on
      EA, weight, region code and rural code before any reduction, and
      are then one row;
    * region and rural are decoded by CODE through the household cover's own
      labels, so a household strata string is spelled exactly as the
      household cover spells it.  The agriculture covers label the same codes
      differently (W1-W3 ``Oromiya`` / ``Gambella``; W4/W5 ``4. OROMIA``,
      ``1. RURAL``), and the ``strata`` table in ``categorical_mapping.org``
      knows only the household-cover spellings;
    * a code the household cover never uses, a blank EA, or an EA the
      crosswalk cannot place (absent or ambiguous) RAISES -- nothing is
      guessed.
    """
    c = colmap
    region = c.get('region', 'saq01')
    a = _agriculture_only_households(t, hh, pp, colmap, codes=[region, c['rural']],
                                     ea_crosswalk=ea_crosswalk)
    if a is None:
        return sample
    region_label = _decode_codes(t, hh, hh_labels[region].astype(str), region, a[region])
    rural_label = _decode_codes(t, hh, hh_labels[c['rural']].astype(str), c['rural'],
                                a[c['rural']])
    v = a['v']
    rural = rural_label.map(rural_map)
    strata = derive_region_rural_stratum(region_label, rural)
    extra = pd.DataFrame({
        'i': a['i'].astype(object).values,
        'v': v.astype(object).values,
        'weight': a['weight'].values,
        'Rural': rural.astype(object).values,
        'strata': strata.astype(object).values,
    })
    extra['panel_weight'] = extra['weight']
    extra['t'] = t
    extra = extra[list(sample.columns)]
    result = pd.concat([sample, extra], ignore_index=True)
    result.attrs = sample.attrs.copy()
    return result
