import pandas as pd
import numpy as np
from collections import defaultdict
from importlib.resources import files
from lsms_library.local_tools import get_dataframe, DVCFS

# Formatting  Functions for Ghana 2016-17
import pandas as pd
import numpy as np
import lsms_library.local_tools as tools
from collections import defaultdict


def interview_date(df):
    """Expose reported dates with calendar-visit assignments.

    Existing intake sources and parsers are retained. GLSS4/GLSS5 also use
    the registered, fixed anchored-chronology construction: only the visit
    assignment is derived, and those rows carry its Derivation key.
    Undated slots are omitted; all raw inference inputs remain retrievable
    through Country.derivation_inputs, including unresolved/invalid records.
    Early food visit=1 denotes a consumption occasion at the second contact,
    so its visit number is not a date-table join key (task ledger, sections 3/4).
    """
    waves = df.index.get_level_values('t').unique()
    if len(waves) == 1 and str(waves[0]) in ('1998-99', '2005-06'):
        from lsms_library.derivations import resolve_callable
        build = resolve_callable(
            'lsms_library.countries.GhanaLSS._.visit_dates:build_visit_dates')
        # The builder attaches row provenance after reshaping; the generic
        # melt intentionally retains date columns only.
        return build(str(waves[0]))
    return tools.melt_visit_intervals(df, start_base='Int_t', out_start='Int_t')


def i(value):
    '''
    Formatting household id as "clust/nh".

    Returns pd.NA when either component is missing (e.g. blank/trailing
    rows in some source files such as g7sec9c), so such rows drop out of
    the index rather than raising.
    '''
    if type(value) == pd.Series:
        clust = tools.format_id(value.iloc[0])
        nh = tools.format_id(value.iloc[1], zeropadding=2)
        if clust is None or nh is None:
            return pd.NA
        return clust + '/' + nh
    else:
        return tools.format_id(value)


def Sex(value):
    '''
    Formatting sex veriable
    '''
    if pd.isna(value):
        return pd.NA
    else:
        return str(value).upper()[0]

def Age(value):
    '''
    Formatting age variable
    '''
    if pd.isna(value):
        return np.nan
    else:
        return int(value)
    
def Birthplace(value):
    '''
    Formatting birthplace variable
    '''
    if pd.isna(value):
        return pd.NA
    else:
        return value.title() if isinstance(value,str) else pd.NA

def Relationship(value):
    '''
    Formatting relationship variable
    '''
    if pd.isna(value):
        return pd.NA
    else:
        return value.title()



# Data to link household ids across waves
# PANELC.DAT in 1988-89 maps HID1 (GLSS1) -> HID2 (GLSS2) at person level;
# panel_ids() deduplicates to household level.  714 panel households.
#
# Waves 1991-92 through 2016-17: cluster numbering changes between rounds
# (3xxx, 4xxx, 5xxx, 6xxxx, 7xxxx) and no explicit prior-wave HH ID column
# exists in the available data files, so cross-wave linkage cannot be
# established.  The 2005-06 and 2012-13 hints ('rhhno') referred to
# within-wave replacement households, not cross-wave panel linkage.
Waves = {'1987-88':(),
         '1988-89':('PANELC.DAT', 'HID2', 'HID1'),
         '1991-92':(),  # No linkage file; cluster scheme changed (2xxxx -> 3xxx)
         '1998-99':(),  # No linkage file; cluster scheme changed (3xxx -> 4xxx)
         '2005-06':(),  # No linkage file; cluster scheme changed (4xxx -> 5xxx)
         '2012-13':(),  # reint marks 1476 panel HHs but no prior-wave ID column
         '2016-17':()   # No linkage fields
         }

def yearly_expenditure(row, cost = 'CFOODB', freq = 'TFOODB', freq_unit = 'UTFOODB', months = 'MFOODBLY'):
    row = row.replace({'.':0})
    val = float(row[cost]) * float(row[freq]) #cost each time * freq per time unit
    if row[freq_unit] == '3': #if bought daily
        val *= 30 * float(row[months]) # * days in a month * num of months item bought
    elif row[freq_unit] == '4': #if bought weekly
        val *= 4 * float(row[months]) # * weeks in a month * num of months item bought
    elif row[freq_unit] == '5': #if bought monthly
        val *= float(row[months]) # * num of months item bought
    elif row[freq_unit] == '6': #if bought quarterly
        val *= 4 # * quarters in a year 
    elif row[freq_unit] == '7': #if bought semiannually
        val *= 2 # * half years in a year
    elif row[freq_unit] == '8': #if bought yearly
        val *= 1
    else:
        val = 0
    return val

def load_large_dta(fn, convert_categoricals = False):
    import sys

    reader = pd.read_stata(fn, iterator=True, convert_categoricals = convert_categoricals)
    df = pd.DataFrame()

    try:
        chunk = reader.get_chunk(100*1000)
        while len(chunk) > 0:
            df = pd.concat([df, chunk], ignore_index=True)
            chunk = reader.get_chunk(100*1000)
            sys.stdout.flush()
    except (StopIteration, KeyboardInterrupt):
        pass
    print('\nloaded {} rows'.format(len(df)))
    return df

def split_by_visit(df, first_visit, last_visit, t, ind = ('j','t','i'), unit_col = None, aggregate_amount = False):
    ind = list(ind)
    df = df.set_index([ind[0]] + ind[2:])
    df_by_visit = []
    for i in range(first_visit, last_visit+1):
        tem = df[df.columns[df.columns.str.contains(str(i))]]
        temp = tem.dropna(how='all').copy()
        temp['t']= t + ', ' + str(i)
        temp = temp.reset_index().set_index(ind)
        temp.columns = ['_'.join(c.split('_')[:-1]) for c in temp.columns]
        #temp = temp.set_index('t', append = True)
        df_by_visit.append(temp)
    result = pd.concat(df_by_visit)
    result = result.rename(columns={unit_col: 'u'})
    if aggregate_amount:
        try:
            return result.groupby(ind + ['u']).agg("sum")
        except KeyError:
            return result.groupby(ind).agg("sum")
    else:
        try:
            return result.reset_index().set_index(ind + ['u'])
        except KeyError:
            return result.reset_index().set_index(ind)

# GH #783: harmonized_food_labels() / harmonized_food_labels2() were
# REMOVED here.  They read the retired standalone ../../_/food_items.org
# with pd.read_csv(delimiter="|") -- a parse that no longer matches any
# file we ship -- and had ZERO callers in the repo (measured with
# `git grep harmonized_food_labels`), so they would have raised if
# called.  The vocabulary now lives in _/categorical_mapping.org as
# `harmonize_food`; read it with
#     df_from_orgfile(fn, name="harmonize_food")
# (cf. tanzania.harmonized_food_labels, ethiopia.harmonized_food_labels).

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


def food_expenditures(fn='',purchased=None,away=None,produced=None,given=None,item='item',HHID='HHID'):

    expenditures = _sum_expenditures_from_file(fn, purchased, away, produced, given,
                                                itmcd=item, HHID=HHID)
    return expenditures

def food_quantities(fn='',item='item',HHID='HHID',
                    purchased=None,away=None,produced=None,given=None,units=None):

    quantities = _sum_expenditures_from_file(fn, purchased, away, produced, given,
                                              itmcd=item, HHID=HHID, units=units,
                                              convert_categoricals=True)
    return quantities

def age_sex_composition(fn,sex='sex',sex_converter=None,
                        age='age',months_spent='months_spent',HHID='HHID',months_converter=None, convert_categoricals=True,Age_ints=None,fn_type='stata'):

    df = _household_roster_from_file(fn, sex=sex, age=age, HHID=HHID,
                                      months_spent=months_spent,
                                      sex_converter=sex_converter,
                                      months_converter=months_converter,
                                      convert_categoricals=convert_categoricals)
    df.index.name = 'j'
    df.columns.name = 'k'

    return df

def household_characteristics(fn='',sex='',age='',HHID='HHID',months_spent='months_spent', fn_type = 'stata'):

    if type(sex) in [list,tuple]:
        sex,sex_converter = sex
    else:
        sex_converter = None

    df = _household_roster_from_file(fn, sex=sex, age=age, HHID=HHID,
                                      months_spent=months_spent,
                                      sex_converter=sex_converter)
    df.index.name = 'j'
    df.columns.name = 'k'
    df['log HSize'] = np.log(df[['girls', 'boys', 'men', 'women']].sum(axis=1))

    return df


# GH #808: the `_%d` (0-first) suffix convention below is RETIRED for
# food_acquired -- the framework's updated_ids (panel_ids.py, bare-first) is
# the single source of panel ids there.  Still used by _/household_roster.py.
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
    #generalize to ids being a list of columns needing to be joined        
    if type(id0) == list:
        id['id0'] = concate_id(id, id0[0], id0[1],True, 2)
        id0 = 'id0'
    if type(id1) == list:
        id['id1'] = concate_id(id, id1[0], id1[1],True, 2)
        id1 = 'id1'

    id = id[[id0,id1]]
    id[id1] = id[id1].replace('', pd.NA).fillna(id[id0])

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

    try:
        d.pop(pd.NA)  # Get rid of nan key, if any
    except KeyError: pass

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

def concate_id(df, parta, partb, leading_zero = False, digit = None):
    df = df.replace('', pd.NA)
    df.loc[df[parta].isna(), partb] = pd.NA
    df.loc[df[partb].isna(), parta] = pd.NA
    if leading_zero and digit != None:
        df['newid'] = df[parta].astype('Int64').astype(str) + df[partb].astype('Int64').astype(str).str.zfill(digit)
    else:
        df['newid'] = df[parta].astype('Int64').astype(str) + df[partb].astype('Int64').astype(str)
    na_id = df.loc[df[parta].isna(), 'newid'].iloc[0]
    df['newid'] = df['newid'].replace(na_id, pd.NA)
    return df['newid']


# ---------------------------------------------------------------------------
# BID Appendix I -- the authoritative GLSS1/GLSS2 cluster attribute table.
# ---------------------------------------------------------------------------

def appendix_i_cluster_attributes(year_column, offset):
    """Cluster attributes for a GLSS1/GLSS2 wave, from BID Appendix I.

    GLSS1 and GLSS2 ship NO cluster-location variable -- a sweep of all 170
    dictionaries finds none.  `cluster_features.Region` used to be INFERRED as
    the modal birth region of a cluster's under-12s, which was ~98% right and
    wrong for five clusters.  Appendix I of the joint Basic Information
    Document is the survey's own cluster list and is authoritative for these
    waves (decision, 2026-08-21); see `_/appendix_i_clusters.org`.

    Parameters
    ----------
    year_column : {'yr1', 'yr2'}
        Appendix column holding this wave's cluster number.
    offset : int
        Added to that number to reach the microdata's ``CLUST``
        (1000 for 1987-88, 2000 for 1988-89).  Verified: 176/176 and 170/170.

    Returns
    -------
    DataFrame indexed by ``v`` (zero-free string ``CLUST``) with columns
    ``Region``, ``Rural`` and ``Ecological_zone``.

    ``Rural`` IS returned, folded to the canonical binary {Urban, Rural} by
    the ``urbrur_abbrev`` table in the same org file.  The Appendix classifies
    clusters THREE ways -- U / R / SU (semi-urban, 52 of 263 clusters, 20%) --
    and ``SU`` is delivered as ``Rural`` **by decision** (@ligon, 2026-08-21).

    That is a judgement call and **the survey offers no evidence either way**.
    The GLSS2 7-way ``rural`` table's ``Classification`` column was cited on
    GH #690 as precedent for folding a middle tier to Rural; it is *editorial,
    not on the questionnaire* (GH #692), and it decodes ``Y01C:NRCPL`` -- a
    *non-resident child's* place of residence, not the household's settlement
    class.  Do not cite it.

    The U/R/SU distinction IS lost in the delivered column.  The raw three-way
    survives in the ``UrbRur`` column of ``_/appendix_i_clusters.org`` for
    anyone who needs it.
    """
    # countries_root() honours LSMS_COUNTRIES_ROOT; a hardcoded
    # files("lsms_library")/"countries" would silently read the installed
    # package's config tree instead of a worktree under development (GH #436).
    from lsms_library.paths import countries_root
    path = countries_root()/'GhanaLSS'/'_'/'appendix_i_clusters.org'
    tbl = tools.df_from_orgfile(path, name='appendix_i_clusters', to_numeric=False)
    tbl.columns = [str(c).strip() for c in tbl.columns]
    tbl = tbl.map(lambda x: str(x).strip() if pd.notna(x) else x)

    regions = tools.df_from_orgfile(path, name='region_abbrev', to_numeric=False)
    regions.columns = [str(c).strip() for c in regions.columns]
    region_map = dict(zip(regions['Reg'].str.strip(), regions['Region'].str.strip()))

    urbrur = tools.df_from_orgfile(path, name='urbrur_abbrev', to_numeric=False)
    urbrur.columns = [str(c).strip() for c in urbrur.columns]
    urbrur_map = dict(zip(urbrur['UrbRur'].str.strip(), urbrur['Rural'].str.strip()))

    zones = tools.df_from_orgfile(path, name='ecozone_abbrev', to_numeric=False)
    zones.columns = [str(c).strip() for c in zones.columns]
    zone_map = dict(zip(zones['EcoZone'].str.strip(), zones['Ecological_zone'].str.strip()))

    # A decode that silently yields {} is this country's most expensive
    # recurring defect (GH #372/#377, #348, and the 2026-08-19 revival).
    # Assert rather than discover it as a 100%-null column downstream.
    assert region_map, 'region_abbrev decoded to an EMPTY dict'
    assert zone_map, 'ecozone_abbrev decoded to an EMPTY dict'
    assert urbrur_map, 'urbrur_abbrev decoded to an EMPTY dict'

    tbl = tbl[tbl[year_column].astype(str).str.strip().ne('.')].copy()
    tbl['v'] = (tbl[year_column].astype(int) + offset).astype(str)

    out = pd.DataFrame({
        'Region': tbl['Reg'].map(region_map).values,
        'Rural': tbl['UrbRur'].map(urbrur_map).values,
        'Ecological_zone': tbl['EcoZone'].map(zone_map).values,
    }, index=pd.Index(tbl['v'].values, name='v'))

    unmapped = tbl.loc[out['Region'].isna().values, 'Reg'].unique()
    assert len(unmapped) == 0, f'unmapped region abbreviations: {list(unmapped)}'
    bad_ur = tbl.loc[out['Rural'].isna().values, 'UrbRur'].unique()
    assert len(bad_ur) == 0, f'unmapped urb/rur abbreviations: {list(bad_ur)}'
    return out


# ---------------------------------------------------------------------------
# GLSS1 / GLSS2 section 12B -- own-production value, DERIVED (2026-09-11)
#
# Registry: _/derivations.yml, key GhanaLSS::food_acquired::12b-fortnight.
# Design: SkunkWorks/derived_values.org, "First instance".
# ---------------------------------------------------------------------------

#: Days per 12B time-unit code (question 4's legend: DAY 3, WEEK 4, MONTH 5,
#: QUARTER 6, HALF YEAR 7, YEAR 8).  30.4 / 91.3 / 182.6 are GSS's own month,
#: quarter and half-year lengths -- their annual EXPEND.HPFOOD reproduces to
#: within 2% only with them (30 days per month gives 1.03-1.04).
DAYS_PER_UNIT = {3: 1.0, 4: 7.0, 5: 30.4, 6: 91.3, 7: 182.6, 8: 365.0}

#: The purchase side's nominal window: section 12A is "since my last visit",
#: and the 1988-89 Interviewer Manual (printed p.70) says of that interval
#: "in theory this period is two weeks".  A module constant, NOT an argument:
#: the cached parquet must be ONE identifiable construction.
WINDOW_DAYS = 14


def _as_float(x):
    return pd.to_numeric(pd.Series(np.ravel(x)).replace({'.': np.nan}),
                         errors='coerce').to_numpy(dtype=float)


def derive_12b_fortnight_value(months, times, unit_code, value_each_time):
    """Value of own-produced food eaten in a FORTNIGHT drawn at random from the year.

    Section 12B of GLSS1/GLSS2 never asks a "since my last visit" question.
    For each home-produced food it asks:

      q2  MFOODCLY  -- in how many of the last 12 months was it eaten;
      q3  TFOODC    -- how many times per (q4 unit) it was eaten;
      q4  UTFOODC   -- the unit of q3 (DAY 3 .. YEAR 8, see DAYS_PER_UNIT);
      q5  VFOODCPD  -- "How much would it cost to buy the amount they ate
                       each time?" -- the value of ONE EATING OCCASION.

    The served ``Expenditure`` for a produced row is therefore a CONSTRUCTION,
    not an answer.  This is the one construction the library serves::

        value_each_time * times * (WINDOW_DAYS / DAYS_PER_UNIT[unit_code])
                        * months / 12

    i.e. the year-average fortnight: GSS's own annual construction
    ``EXPEND.HPFOOD`` (= value x times x (30.4 / days) x months) divided by
    26.  Worked example (agreed with @ligon, 2026-09-11): eaten in 6 months
    of the 12, 12 times a month, 10 cedis each time -> 120 a month in season,
    720 a year (``HPFOOD``), 55.3 for an in-season fortnight, and **27.6** for
    a fortnight drawn at random from the year -- the 6/12 being the chance
    the interview fortnight lands in season.

    Why the year average and not the in-season figure: the purchase side
    (12A) is a REALISED fortnight, but 12B does not record WHICH months were
    cited, so the in-season number is right for some households and zero is
    right for the rest, unknowably.  The year average is unbiased over the
    sample and defers to the construction the people who collected the data
    used.  The alternatives are computable from
    ``Country('GhanaLSS').derivation_inputs(key)``:  the in-season fortnight
    drops the ``months / 12`` factor; GSS's annual ``HPFOOD`` is this x 26
    (up to 30.4 x 12 = 364.8 vs 365 days).

    No options, by design: a cached parquet is one identifiable construction.
    Vectorised; accepts scalars, arrays or Series (elementwise, positional).
    Returns a float for scalar inputs, else a float ndarray.  An unknown unit
    code yields NaN.  Where ``months`` is 0 (three 1987-88 rows) the value is
    0 -- the row is served, labelled, and contributes nothing.
    """
    months_f = _as_float(months)
    times_f = _as_float(times)
    value_f = _as_float(value_each_time)
    codes = pd.to_numeric(pd.Series(np.ravel(unit_code)).replace({'.': np.nan}),
                          errors='coerce').astype('Int64')
    days = codes.map(DAYS_PER_UNIT).astype(float).to_numpy()
    out = value_f * times_f * (WINDOW_DAYS / days) * months_f / 12.0
    scalar = all(np.ndim(x) == 0 for x in (months, times, unit_code, value_each_time))
    return float(out[0]) if scalar else out


def _load_module_by_path(path, name):
    import importlib.util as _ilu
    spec = _ilu.spec_from_file_location(name, path)
    mod = _ilu.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def inputs_12b(wave):
    """The raw section-12B answers behind the derived produced rows of one wave.

    Re-reads ``Y12B.DAT`` through ``get_dataframe`` and returns a frame indexed
    ``(t, i, j)`` -- ``i`` via the wave's own ``mapping.i()``, ``j`` via the
    same ``harmonize_food`` decode the wave script uses -- whose columns are
    the ORIGINAL variable names: ``FOODCD``, ``MFOODCLY``, ``TFOODC``,
    ``UTFOODC``, ``VFOODCPD``.  Every source row is returned, unfiltered
    (the wave script drops zero / missing ``VFOODCPD``), at the INPUT grain:
    several ``FOODCD`` harmonise to one ``j``, so ``(t, i, j)`` is not unique
    here and ``FOODCD`` is kept so the row can be read against the
    questionnaire.  Nothing is cached.
    """
    from lsms_library.paths import countries_root
    from lsms_library.local_tools import df_from_orgfile, format_id
    if wave not in ('1987-88', '1988-89'):
        raise ValueError(f'section 12B exists only in 1987-88 and 1988-89, not {wave!r}')
    root = countries_root() / 'GhanaLSS' / wave
    df = get_dataframe(str(root / 'Data' / 'Y12B.DAT'))
    mapping = _load_module_by_path(root / '_' / 'mapping.py', f'_ghanalss_mapping_{wave}')
    labels = df_from_orgfile(str(root / '_' / 'categorical_mapping.org'),
                             name='harmonize_food', encoding='ISO-8859-1')
    codes = labels['Code_12B'].astype('Int64').astype('string')
    lab = labels[['Preferred Label']].set_index(codes)['Preferred Label'].to_dict()
    out = pd.DataFrame({
        't': wave,
        'i': df['HID'].apply(mapping.i),
        'j': df['FOODCD'].apply(format_id).astype('string').replace(lab),
        'FOODCD': df['FOODCD'],
        'MFOODCLY': df['MFOODCLY'], 'TFOODC': df['TFOODC'],
        'UTFOODC': df['UTFOODC'], 'VFOODCPD': df['VFOODCPD'],
    })
    return out.set_index(['t', 'i', 'j'])


# Hectares per native plot-area unit (GH #879).  The canonical schema
# (lsms_library/data_info.yml) declares plot_features.Area in HECTARES,
# with AreaUnit the provenance label of the original unit.  GLSS Section
# 8B reports farm size (s8bq4a/s8bq4) with a unit code decoded to
# Acres/Poles/Ropes/Hectare (older waves) or the GLSS7 labels (Acres /
# Poles / Ropes / Plot / Hectare / Other).
#
# The factors are the Ghana STATISTICAL SERVICE's own: GhanaSPS 2009-10
# ships a producer-computed area_ha alongside the native size, and
# dividing the two recovers these factors to float precision (measured
# there; see GhanaSPS/_/ghanasps.py::_PLOT_HECTARES_PER_UNIT, from which
# they are copied verbatim).  The acre factor is the GSS's 0.404694, not
# the standard 0.404686 -- applying the producer's own number keeps
# GhanaLSS consistent with the same service's published hectares.
# 'Other' names nothing -> NaN Area with the native unit still recorded
# in AreaUnit (honest, not fabricated); a null unit likewise.
_PLOT_HECTARES_PER_UNIT = {
    'Acres': 0.404694,
    'Poles': 0.409551,
    'Ropes': 0.236342,
    'Plot': 0.102388,
    'Hectare': 1.0,
}


def plot_features(df):
    """df_edit hook: convert ``Area`` to hectares per-row on ``AreaUnit``.

    Rows whose unit has no factor in :data:`_PLOT_HECTARES_PER_UNIT`
    ('Other', missing) get a NaN Area -- the schema's required column is
    in hectares and a guessed factor is worse than an honest gap
    (GH #879).  ``AreaUnit`` is left untouched: it is the provenance
    label of the unit the SURVEY recorded, not of the unit served.
    """
    df = df.copy()
    area = pd.to_numeric(df['Area'], errors='coerce')
    factor = df['AreaUnit'].astype(object).map(_PLOT_HECTARES_PER_UNIT)
    df['Area'] = area * pd.to_numeric(factor, errors='coerce')
    return df


# ---------------------------------------------------------------------------
# GLSS4 / GLSS5 / GLSS6 / GLSS7 section 8H -- own-production value, DERIVED
# (2026-09-13)
#
# Registry: _/derivations.yml, key GhanaLSS::food_acquired::8h-farmgate.
# Ledger:   .coder/ledger/ghanalss-produced-qp.md
# ---------------------------------------------------------------------------

#: Waves whose section-8H produced rows carry BOTH a native-unit quantity and a
#: reported farmgate price.  1991-92 is deliberately absent: only 80,282 of its
#: 286,922 produced rows (28%) carry both, and its dominant unit is ``All``
#: (93,349 rows), which reads as "the whole harvest" rather than a countable
#: quantity.  See the ledger, and `_/CONTENTS.org`.
FARMGATE_WAVES = ('1998-99', '2005-06', '2012-13', '2016-17')

#: The section-8H price variable, per wave.  2016-17 asks it once per VISIT
#: (``s8hq{v}p``), the others once per (household, item, unit).
FARMGATE_PRICE_VARIABLE = {
    '1998-99': 's8hq10',
    '2005-06': 's8hq14',
    '2012-13': 's8hq10',
    '2016-17': 's8hq{v}p',
}


def derive_produced_farmgate_value(quantity, price):
    """Value of own-produced food at the household's own reported farmgate price.

    Section 8H of GLSS4-GLSS7 asks, for each home-produced food the household
    consumed, *how much* was consumed in the recall window (a real quantity in
    a native unit ``u``) and *what it would fetch* -- the farmgate price of one
    such unit.  It never asks what the food was worth in total, so the served
    ``Expenditure`` on a produced row is a CONSTRUCTION, not an answer::

        Expenditure = Quantity * Price

    **This reverses a prior decision, deliberately.** Each wave script used to
    say "Expenditure is left NaN -- no produced value is recorded", and that
    sentence is true about the *survey*; it was never a statement that the
    value could not be constructed.  The 2005-06 script already multiplies the
    same two columns internally (``y['_qp']``) to resolve households that
    report two farmgate prices for one commodity.  What changed is that the
    library now has somewhere honest to put a construction: it is served with
    the registry key on the row, so a reader can tell it from an answer and can
    recover the factors through ``Country.derivation_inputs``.

    The valuation is at the **producer** price, which is what section 8H asks.
    It is therefore NOT comparable with the GLSS1/GLSS2 ``12b-fortnight``
    figure, which values own consumption at what it would **cost to buy**
    (``VFOODCPD``); a farmgate valuation should sit below a consumer-price one,
    and does.  An analyst who wants own production at consumer prices should
    re-value it from ``food_prices()``; the factors are in the table.

    No options, by design: a cached parquet must be one identifiable
    construction.  Vectorised; accepts scalars, arrays or Series (elementwise,
    positional).  Returns a float ndarray, NaN wherever either factor is
    missing -- such a row is served with ``Expenditure`` NaN and carries **no**
    registry key, so the coverage this derivation claims is exactly the set of
    rows it actually computed.
    """
    q = _as_float(quantity)
    p = _as_float(price)
    return q * p


def _farmgate_hhid(wave, df):
    """Rebuild a wave's household id EXACTLY as its own ``food_acquired.py`` does.

    Each of the four waves composes ``i`` differently, and a generic guess at
    the id column does not join (``CLAUDE.md`` §"Derived Values", step 4:
    reusing the YAML's ``idxvars`` is not enough where ``mapping.py``
    post-processes the index).  Verified against the served rows by
    ``tests/test_ghanalss_8h_farmgate.py``.
    """
    from lsms_library.local_tools import format_id

    if wave == '1998-99':          # format_id(clust) + format_id(nh, pad 2), no sep
        return df.apply(
            lambda r: (format_id(r['clust'], zeropadding=0) or '')
            + (format_id(r['nh'], zeropadding=2) or ''), axis=1)
    if wave == '2005-06':          # mapping.i() over the pre-composed 'hhid'
        from lsms_library.paths import countries_root
        mapping = _load_module_by_path(
            countries_root() / 'GhanaLSS' / wave / '_' / 'mapping.py',
            f'_ghanalss_mapping_{wave}')
        return df['hhid'].apply(mapping.i)
    if wave == '2012-13':          # pre-composed 'hid', carried through as-is
        return df['hid']
    if wave == '2016-17':          # format_id(clust) + '/' + format_id(nh, pad 2)
        def _one(c, n):
            c, n = format_id(c), format_id(n, zeropadding=2)
            return pd.NA if (c is None or n is None) else f'{c}/{n}'
        return pd.Series([_one(c, n) for c, n in zip(df['clust'], df['nh'])],
                         index=df.index)
    raise ValueError(f'no household-id construction recorded for {wave!r}')


def inputs_produced_farmgate(wave):
    """The raw section-8H answers behind the derived produced rows of one wave.

    Return one wide record per item passing the wave's ``s8hq1`` screener,
    indexed by ``(t, i)`` with the wave's household key and original answers.
    This is before the visit melt, unit decoding and valuation. A record
    can pass the screener without supplying both factors at any visit.
    """
    from lsms_library.paths import countries_root

    if wave not in FARMGATE_WAVES:
        raise ValueError(
            f'section 8H farmgate valuation covers {FARMGATE_WAVES}, not {wave!r} '
            f'(1991-92 is excluded by coverage -- see _/CONTENTS.org)')

    sources = {
        '1998-99': 'Data/SEC8H.DTA',
        '2005-06': 'Data/partb/sec8h.dta',
        '2012-13': 'Data/PARTB/sec8h.dta',
        '2016-17': 'Data/g7sec8h.dta',
    }
    root = countries_root() / 'GhanaLSS' / wave
    path = str(root / sources[wave])
    df = get_dataframe(path, convert_categoricals=False)

    # Match the food_acquired scripts at the household-item grain (#1141).
    # Only GLSS7 drops just "No" (#1140). Extending that to GLSS4–6 is #1145.
    if wave == '2016-17':
        eligible = df['s8hq1'].ne(2).fillna(True)
    elif wave == '1998-99':
        # GLSS4's SEC*.DTA have no Stata value labels (CONTENTS.org).
        eligible = df['s8hq1'].eq(1)
    else:
        # GLSS5 and GLSS6 compare the Stata label. Use it only for selection
        # so the returned screener and units retain their original codes.
        screen = get_dataframe(path, convert_categoricals=True, columns=['s8hq1'])
        if not screen.index.equals(df.index):
            raise ValueError(f'GhanaLSS {wave}: s8hq1 and raw 8H rows are misaligned')
        eligible = screen['s8hq1'].eq('yes')
    df = df.loc[eligible]

    price_var = FARMGATE_PRICE_VARIABLE[wave]
    keep = [c for c in df.columns
            if c.lower().startswith('s8hq') or c.lower() in {'homagrcd', 'itemcd'}]
    out = df[keep].copy()
    out.insert(0, 't', wave)
    out.insert(1, 'i', _farmgate_hhid(wave, df))
    out.attrs['price_variable'] = price_var
    return out.set_index(['t', 'i'])


def to_country_food_labels(df, wave, level='j'):
    """Map a wave's own ``harmonize_food`` label onto the COUNTRY one (Lcp).

    Each GLSS round names foods in its own vocabulary; the country-level
    ``_/categorical_mapping.org`` ``harmonize_food`` table records exactly that
    round's spelling in its ``<wave>`` column, against the canonical
    ``Preferred Label``.  That crosswalk is what makes ``j`` comparable across
    rounds -- and until 2026-09-16 *nothing applied it*, so the served ``j`` was
    the wave vocabulary and 45 of 225 labels never reached the country axis
    (``slurm_logs/ghanalss_aggregate_labels/FINDINGS.org``).  This function is
    that step.

    It is a **pure rename**: nothing is summed, dropped or reindexed.  The
    country table is a bijection onto each wave's column (0 ambiguous cells in
    all seven waves, asserted here), so two wave labels cannot collide on one
    country label within a wave, and the index stays as unique as it was.

    An unmapped label is a **hard error**, not a pass-through: a silent
    pass-through is exactly the defect this replaces, and ``pandas.rename``
    would do it by default.
    """
    from lsms_library.paths import countries_root
    from lsms_library.local_tools import df_from_orgfile

    tbl = df_from_orgfile(
        str(countries_root() / 'GhanaLSS' / '_' / 'categorical_mapping.org'),
        name='harmonize_food')
    tbl.columns = [str(c).strip() for c in tbl.columns]
    if wave not in tbl.columns:
        raise KeyError(f'harmonize_food has no column for wave {wave!r}')
    native = tbl[wave].astype(str).str.strip()
    canon = tbl['Preferred Label'].astype(str).str.strip()
    pairs = [(n, c) for n, c in zip(native, canon) if n and n != 'nan']
    dup = {n for n, _ in pairs if sum(1 for m, _ in pairs if m == n) > 1}
    if dup:
        raise ValueError(
            f'harmonize_food column {wave!r} is not injective -- {sorted(dup)} '
            f'each name more than one Preferred Label; the crosswalk is ambiguous')
    m = dict(pairs)

    if level in (df.index.names or []):
        seen = set(df.index.get_level_values(level).dropna().astype(str))
    else:
        seen = set(df[level].dropna().astype(str))
    missing = sorted(seen - set(m))
    if missing:
        raise KeyError(
            f'GhanaLSS {wave}: {len(missing)} label(s) on {level!r} are absent from the '
            f'{wave!r} column of the country harmonize_food, so they cannot be mapped '
            f'onto the country axis: {missing[:12]}.  Add them to '
            f'countries/GhanaLSS/_/categorical_mapping.org rather than letting them '
            f'pass through -- a pass-through is GH #782/#925 all over again.')

    if level in (df.index.names or []):
        return df.rename(index=m, level=level)
    out = df.copy()
    out[level] = out[level].map(lambda v: m.get(str(v), v))
    return out


# GH #1042 follow-up (@ligon, 2026-10-18): count units.  Section 8H's unit
# code 0 ('None') is served as the missing-unit sentinel (``unit_labels.org``:
# None -> Unknown).  For the (wave, item) cells below, and ONLY those, the
# 'None' rows price like one counted item -- the median farmgate price of the
# 'None' rows is within 0.8x-1.2x of the same wave's 'Single' rows and >= 94%
# of them sit within [0.5x, 2x] of it.  So they are served on the count unit,
# spelled as the corpus already spells it ('Single'; GLSS6 prints 'Single 37',
# GLSS5 has it only as data value label 37), and pool with the genuine count
# rows:
#   * Chicken -- the (Chicken, Single) factor is then ~1.07 kg, a plausible
#     dressed bird;
#   * Egg (ruling 1a) -- served WITHOUT kilograms: every egg count unit is
#     declared in ``_/no_kg_factor.yml``, because the (t, Egg) per-kg baseline
#     is built from counts mislabelled as kilograms (0.50 kg per egg);
#   * Coconut (fresh) (ruling 3) -- (Coconut (fresh), Single) infers ~1.0 kg.
#
# Deliberately NOT here, on measurement (see CONTENTS.org, GH #1042 entries):
#   * 1998-99 -- GLSS4 serves no 'Single' for chicken, egg or coconut, so a
#     relabel has nothing to pool with (8 chicken, 4 egg rows).
#   * Goat / Other Domestic Poultry -- pass the price test in 2012-13, but the
#     (item, Single) kg the ladder would serve is implausible (Goat 4.54 kg,
#     a goat is ~20-30 kg; poultry 0.79 kg, below a live bird).
COUNT_UNIT = 'Single'
UNRECORDED_UNIT_IS_COUNT = {
    '2005-06': ('Chicken', 'Egg', 'Coconut (fresh)'),
    '2012-13': ('Chicken', 'Egg', 'Coconut (fresh)'),
}


def unrecorded_unit_to_count(df, wave):
    """Serve 8H own-produce rows whose unit is the missing-unit sentinel on the
    count unit, for the items :data:`UNRECORDED_UNIT_IS_COUNT` names for *wave*.

    Runs on the COUNTRY ``j`` axis (after :func:`to_country_food_labels`) and
    on the canonical ``u`` (after ``unit_labels.org``).  Pure relabel of the
    ``u`` level; nothing is summed or dropped, and the index must stay unique
    (CONTENTS.org Trap 9: a duplicate makes core SUM and blank that row's
    ``Price``; table-wide re-derivation until ruling Q-2104 (c), 2026-12-20),
    which is asserted rather than trusted.
    """
    from lsms_library.transformations import U_UNKNOWN

    items = UNRECORDED_UNIT_IS_COUNT.get(wave, ())
    if not items:
        return df
    idx = df.index.to_frame(index=False)
    hit = (idx['u'].eq(U_UNKNOWN) & idx['s'].eq('produced')
           & idx['j'].isin(items)).to_numpy()
    if not hit.any():
        return df
    idx.loc[hit, 'u'] = COUNT_UNIT
    out = df.copy()
    out.index = pd.MultiIndex.from_frame(idx)
    if out.index.duplicated().any():
        raise AssertionError(
            f'GhanaLSS {wave}: relabelling {int(hit.sum())} unrecorded-unit rows '
            f'of {items} to {COUNT_UNIT!r} collided with an existing row on '
            f'{list(out.index.names)} -- resolve it in the wave script, not in core '
            f'(CONTENTS.org Trap 9)')
    return out


# GH #2793 (ruling @ligon, 2026-12-31): a Gallon is a stated VOLUME, not a
# weight inferred from prices.  No Gallon is ever purchased, so its kilograms
# came from own-production rows alone: 0.676 kg for nine items, set by
# home-produced alcohol valued by the gallon at less than a litre.
#
# The volume is stated the way the library reads any stated size: in the
# label.  ``Gallon (4.54609 litres)`` is read by the kilogram ladder and by
# ``units='iu'`` exactly as a litre is (1 kg per litre by default, dropped
# under ``volume_as_mass=False``, litres in ``iu``), with no weight declared
# and no shared code.  The size is the imperial gallon.  It is the library's
# statement, NOT the questionnaire's: every GSS form prints the bare word.
# Evidence and its limits: CONTENTS.org, "A Gallon is a stated volume".
#
# Only for liquids: drinks, and oils that pour.  A "gallon" of eggs, coconuts,
# palm nuts, oil seeds or shea butter keeps the bare label and whatever the
# ladder infers for it; a gallon measure of a solid is not 4.5 kg.  Food only:
# the crop and input tables do not pass through here.
GALLON = 'Gallon'
GALLON_LITRES = 4.54609
GALLON_OF_LIQUID = f'{GALLON} ({GALLON_LITRES} litres)'
#: Country ``j`` labels.  The first five are every liquid served by the
#: gallon today (1,050 rows); the rest are listed so that a gallon of pito
#: in a later build is not left behind.
LIQUID_ITEMS = (
    'Other Alcoholic Beverages', 'Oil (palm)', 'Milk (fresh)',
    'Other Beverages', 'Other Oils',
    'Akpeteshie', 'Beer', 'Bitters', 'Gin', 'Juice', 'Malt Drinks (bottle)',
    'Malt Drinks (canned)', 'Milk (evaporated)', 'Oil (coconut)',
    'Oil (groundnut)', 'Oil (palm kernel)', 'Oil (vegetable)', 'Other Drinks',
    'Other Spirits', 'Pito', 'Soft Drinks', 'Vinegar', 'Water', 'Wine',
)


#: Registry key of the stated size (``_/derivations.yml``).  The number in
#: the label is the library's, not the survey's, so the relabelled rows carry
#: the key as well as the label.
GALLON_DERIVATION = 'GhanaLSS::food_acquired::gallon-stated-litres'
#: Waves that serve a liquid by the gallon today; 2016-17 records none.
GALLON_WAVES = ('1991-92', '1998-99', '2005-06', '2012-13')


def gallon_of_liquid_states_litres(df, wave):
    """Serve a liquid's ``Gallon`` rows as :data:`GALLON_OF_LIQUID`.

    Runs on the COUNTRY ``j`` axis (after :func:`to_country_food_labels`) and
    on the canonical ``u``.  Relabels the ``u`` level and adds
    :data:`GALLON_DERIVATION` to ``Derivation`` on the same rows (joined to a
    key already there): no value moves, nothing is summed or dropped, and the
    index must stay unique (CONTENTS.org Trap 9), which is asserted.
    """
    from lsms_library.derivations import union_keys

    idx = df.index.to_frame(index=False)
    hit = (idx['u'].astype('string').eq(GALLON)
           & idx['j'].isin(LIQUID_ITEMS)).fillna(False).to_numpy()
    if not hit.any():
        return df
    idx['u'] = idx['u'].astype(object)
    idx.loc[hit, 'u'] = GALLON_OF_LIQUID
    out = df.copy()
    out.index = pd.MultiIndex.from_frame(idx)
    if out.index.duplicated().any():
        raise AssertionError(
            f'GhanaLSS {wave}: relabelling {int(hit.sum())} liquid Gallon rows '
            f'to {GALLON_OF_LIQUID!r} collided with an existing row on '
            f'{list(out.index.names)} (CONTENTS.org Trap 9)')
    had = (out['Derivation'].astype(object).to_numpy(copy=True) if 'Derivation' in out.columns
           else np.full(len(out), None, dtype=object))
    had[hit] = [union_keys([v, GALLON_DERIVATION]) for v in had[hit]]
    out['Derivation'] = pd.Series(
        [None if (v is None or v is pd.NA or (isinstance(v, float) and np.isnan(v)))
         else v for v in had], index=out.index, dtype='string')
    return out


def inputs_gallon_of_liquid(wave):
    """The rows behind :data:`GALLON_DERIVATION` as the survey records them.

    The wave's relabelled ``food_acquired`` rows with ``u`` put back to the
    recorded ``Gallon`` and the key taken off ``Derivation``: quantity, price
    and value are the survey's and were never changed.  Same index as the
    served rows except for ``u``.
    """
    import lsms_library as ll
    from lsms_library.derivations import MULTI_SEP

    if wave not in GALLON_WAVES:
        raise ValueError(
            f'no liquid is served by the gallon in GhanaLSS {wave!r}; the '
            f'waves that have one are {GALLON_WAVES}')
    fa = ll.Country('GhanaLSS').food_acquired(waves=[wave])
    rows = fa[fa.index.get_level_values('u') == GALLON_OF_LIQUID]
    idx = rows.index.to_frame(index=False)
    idx['u'] = GALLON
    out = pd.DataFrame(rows.to_numpy(), columns=rows.columns,
                       index=pd.MultiIndex.from_frame(idx)).astype(rows.dtypes.to_dict())

    def without(value):
        if pd.isna(value):
            return pd.NA
        rest = [k for k in str(value).split(MULTI_SEP) if k != GALLON_DERIVATION]
        return MULTI_SEP.join(rest) if rest else pd.NA

    if 'Derivation' in out.columns:
        out['Derivation'] = out['Derivation'].map(without).astype('string')
    return out


_ADDITIVE_MEASURES = ('Expenditure',)


def decode_food_codes(codes, labels, where):
    """Survey food codes -> the wave's food labels; an unlabelled code raises.

    ``labels`` is ``{code: Preferred Label}``.  Same rule as 2005-06's
    ``_assert_decoded``: a code the table lacks is a gap in the table, so it
    stops the build and is named, rather than being dropped (GH #2376: 1998-99
    lost every purchase of meat and vegetables that way).  For a section whose
    codes are all food; do not use it where non-food codes are to be dropped.
    """
    known = {float(k): v for k, v in labels.items()}
    j = pd.to_numeric(codes, errors='coerce').astype(float).map(known)
    lost = codes[j.isna()]
    if len(lost):
        n = lost.value_counts(dropna=False)
        raise ValueError(
            f'GhanaLSS {where}: {len(lost):,} rows carry {len(n)} food code(s) '
            f'with no label in harmonize_food: {dict(n.head(20))}. Add the '
            f'code, with its source, to the wave\'s categorical_mapping.org.')
    return j


def reduce_duplicate_food_rows(df, keys, quantity='Quantity', price='Price'):
    """Collapse rows sharing ``keys``: ``quantity`` SUMS, ``price`` becomes the
    QUANTITY-WEIGHTED MEAN.

    The named reducer this country's CONTENTS.org requires wherever several
    survey lines harmonise onto one ``j``.  It exists because the alternatives
    are both wrong:

    * leaving the duplicate for the framework -- ``food_acquired`` is in
      ``_ADDITIVE_MEASURE_COLUMNS``, so core SUMs Quantity/Expenditure and then
      blanks the summed row's ``Price`` (ruling Q-2104 (c), 2026-12-20; until
      then it re-derived ``Price = Expenditure / Quantity`` across the WHOLE
      frame), so the merged commodity is served no price (CONTENTS.org Trap 9);
    * ``groupby().first()`` -- keeps one price and silently discards the other,
      which is GH #323's hazard.

    The weighted mean is the price OF THE HARMONISED COMMODITY, and it is the
    choice that makes ``Quantity * Price`` add up across the merge: with
    ``Q = sum(q)`` and ``P = sum(q*p)/sum(q)``, ``Q*P == sum(q*p)``, so a wave
    that derives Expenditure from Quantity x Price (1998-99) conserves it
    exactly.  Where the summed quantity is 0 or missing the first price is kept
    rather than dividing by zero.

    Same rule as the inline reduction in ``2005-06/_/food_acquired.py`` (the
    mutton+goat merge); that one predates this helper and is left as it is.
    """
    d = df.copy()
    d['_qp'] = (pd.to_numeric(d[quantity], errors='coerce')
                * pd.to_numeric(d[price], errors='coerce'))
    # Every OTHER column is carried, not dropped: the additive measures SUM
    # (they are `_ADDITIVE_MEASURE_COLUMNS` and a sum of all-NA stays NA), and
    # anything else -- `s`, a wave tag -- is constant within a key by
    # construction, so `first` is exact rather than a choice.
    key_cols = [keys] if isinstance(keys, str) else list(keys)
    carried = [c for c in d.columns
               if c not in key_cols and c not in (quantity, price, '_qp')]
    sum_cols = [quantity, '_qp'] + [c for c in carried if c in _ADDITIVE_MEASURES]
    first_cols = [c for c in carried if c not in _ADDITIVE_MEASURES]
    # Coerce object-typed additive columns to numeric so Cython sum(min_count=1)
    # matches legacy Series.sum(min_count=1) float inference for numeric/NA rows.
    # Text that is not a number raises: a coerced NaN would drop a recorded value.
    for c in sum_cols:
        if d[c].dtype == object:
            d[c] = pd.to_numeric(d[c])
    # Vectorized Cython GroupBy reductions (GH #905): min_count=1 keeps an
    # ALL-NA group as NA rather than 0.0 (which would turn "this visit recorded
    # nothing" into a recorded zero and smuggle the row past the caller's
    # dropna(how='all'); measured +32,040 phantom rows when wrong), while a
    # group with a recorded 0.0 sums to 0.0 and triggers the _pf fallback.
    grouped = d.groupby(keys, sort=False, dropna=False)
    out = grouped[sum_cols].sum(min_count=1).reset_index()
    firsts = grouped[[price] + first_cols].first().reset_index(drop=True)
    for c in first_cols:
        out[c] = firsts[c]
    out = out[key_cols + [quantity, '_qp'] + carried]
    q = pd.to_numeric(out[quantity], errors='coerce')
    out[price] = (out['_qp'] / q).where(q.notna() & (q != 0), firsts[price])
    out = out.drop(columns=['_qp'])
    if df.attrs:
        out.attrs = d.attrs
    return out


def reconcile_after_crosswalk(df):
    """Reduce the duplicates that ``to_country_food_labels`` can create.

    The crosswalk is many-to-one by design: 1991-92 and 1998-99 field guinea
    corn and sorghum as two separate own-production lines (``Code_8h`` 4 and 7)
    and they are the same crop, so both map to ``Guinea Corn/Sorghum``.  A
    household that filed both then holds two rows on one
    ``(t, i, j, u, s, visit)``.

    Reducing HERE -- after Lcp, on the canonical grain -- is the point.  Doing
    it earlier would mean rewriting the wave's own vocabulary, which is not
    ours to rewrite: those really are two lines on that questionnaire, and the
    per-wave columns exist precisely so the harmonisation can happen at the
    country level instead.  Doing it later means core does it, and core SUMs
    the additive measures and then blanks the summed row's ``Price`` (ruling
    Q-2104 (c); table-wide re-derivation before it; CONTENTS.org Trap 9).

    No-op where the crosswalk introduced no duplicate, and asserts it left the
    index unique.
    """
    names = list(df.index.names)
    cols = list(df.columns)
    if not df.index.duplicated().any():
        return df
    out = reduce_duplicate_food_rows(df.reset_index(), names)
    out = out.set_index(names)[cols]
    assert not out.index.duplicated().any(), (
        'reconcile_after_crosswalk left duplicates on ' + repr(names))
    return out
# ---------------------------------------------------------------------------
# GLSS1 / GLSS2 Section 9 Part B -- crop sale value, DERIVED (2026-09-16)
#
# Registry: _/derivations.yml, key GhanaLSS::crop_production::9b-sale-amount-per-unit.
# Design:   slurm_logs/2026-09-16_panel_estimation/GHANALSS_CANONICAL_MAPPING.org
# ---------------------------------------------------------------------------

#: Acres -> hectares.  The Ghana Statistical Service's own factor, not the
#: standard 0.404686; see `_PLOT_HECTARES_PER_UNIT` above for the provenance.
ACRES_TO_HECTARES = _PLOT_HECTARES_PER_UNIT['Acres']

#: The Section 9 unit legend's code 22, decoded by `agric_unit` to 'All'.
#: Against the Q6 AMOUNT box it does not name a container -- it means the
#: amount is for the whole lot.
AGRIC_UNIT_ALL = 'All'

#: Registry key stamped on every row `derive_9b_sale_value` served.
CROP_SALE_DERIVATION = 'GhanaLSS::crop_production::9b-sale-amount-per-unit'

#: See the wave scripts' FARM_LEVEL docstring: surveys resolve farm inputs at
#: farm / crop / plot / plot-x-crop grain, and the unresolved axis is marked
#: rather than dropped.  GLSS Part B resolves the CROP axis and not the plot.
CROP_PLOT_LEVEL = 'Farm-level'


def derive_9b_sale_value(sold_quantity, amount, amount_unit, sold_unit):
    """Total value of the crop sold, from Section 9B's PER-UNIT sale amount.

    Part B column 6 asks "How much was the harvest of [...] sold for?" over
    *two* boxes, ``AMOUNT`` (``CROPSP``) and ``UNIT`` (``CROPSPU``).  The
    amount is therefore denominated by its own unit box and is **not**, in
    general, a total -- which is why the served ``Value_sold`` is a
    CONSTRUCTION here and a recorded answer in every other country that
    declares the column.

    The unit box is essentially bimodal.  Measured over sale rows:

    =========================================  =========  =========
    relation of ``CROPSPU`` to ``CROPSU``        1987-88    1988-89
    =========================================  =========  =========
    equal -- the amount is per that unit           91.3%      85.8%
    ``All`` -- the amount is the whole lot           9.6%      15.9%
    neither                                         2.0%      0.95%
    =========================================  =========  =========

    So::

        rung 1  amount_unit == 'All'      -> amount                (tested FIRST)
        rung 2  amount_unit == sold_unit  -> amount * sold_quantity
        rung 3  otherwise                 -> NaN

    **Rung 1 must be tested before rung 2.**  ``CROPSU`` is *itself* ``All``
    on many rows, so the two masks overlap; testing same-unit first misroutes
    those rows and multiplies a whole-lot total by a quantity.  That error is
    what produced a spurious 12x "overshoot" for yam during design, and it is
    the one way to get this function subtly and silently wrong.

    Rung 3 is left NaN rather than converted: the row prices a container the
    survey did not relate to the container the quantity is in, and no
    per-row factor bridges them.  It is 130 rows in 1987-88 and 69 in
    1988-89 (0.5% of the table).  The sanctioned extension, if a user ever
    needs them, is ``transformations.median_price_valuation`` -- taking its
    geography from ``Y09B.CLUST``, because this runs in the wave build
    before ``_join_v_from_sample`` puts ``v`` on the frame.

    NOT a valuation of the whole harvest.  Section 9B never asks a harvest
    quantity, only the quantity *sold*; the parts kept for seed, given away
    and lost are recorded as their own market-replacement VALUES
    (``Value_seed`` / ``Value_given`` / ``Value_lost``), and the part eaten
    is not in Section 9 at all.  Summing them mixes a received price with
    replacement prices; that is the analyst's call, not this function's.

    Vectorised and elementwise; ``amount_unit`` and ``sold_unit`` are the
    DECODED labels (via ``categorical_mapping.org#agric_unit``), not codes.
    Returns a float ndarray.
    """
    qty = _as_float(sold_quantity)
    amt = _as_float(amount)
    au = pd.Series(np.ravel(amount_unit)).astype('string')
    su = pd.Series(np.ravel(sold_unit)).astype('string')

    # Comparisons on a `string` dtype yield pd.NA, not False, wherever either
    # side is missing; fill before going to numpy or the `&` raises on NAType.
    out = np.full(amt.shape, np.nan, dtype=float)
    is_all = au.eq(AGRIC_UNIT_ALL).fillna(False).to_numpy(dtype=bool)
    same = (~is_all) & au.eq(su).fillna(False).to_numpy(dtype=bool)
    out[is_all] = amt[is_all]                      # rung 1, FIRST
    out[same] = amt[same] * qty[same]              # rung 2
    return out                                     # rung 3: left NaN


def crop_production_from_9b(df):
    """Shared ``df_edit`` body for the GLSS1/GLSS2 ``crop_production`` table.

    Both waves' ``_/mapping.py`` delegate here; the wave-level function is a
    thin wrapper so the hook is discoverable where the framework looks for it.

    Turns the three helper columns the YAML extracts for the derivation
    (``SaleAmount``, ``SaleAmountUnit``, ``SoldUnitRaw``) into ``Value_sold``,
    stamps the registry key on the rows the derivation produced, converts
    acres to hectares, and drops the helpers.  ``Derivation`` is NA on a row
    the derivation did not serve -- which, per the field contract, is what
    distinguishes a constructed number from a reported one.
    """
    df = df.copy()
    # Unit code 0 means "sold nothing" and is absent from `agric_unit`, so it
    # survives the decode as the STRING '0.0'.  Every real label is alphabetic,
    # so anything still numeric is an unmapped code -> NA.  Done before the
    # derivation, or two unmapped '0.0's would compare equal and route a
    # non-sale row down rung 2.
    for _c in ('Unit_sold', 'SaleAmountUnit', 'SoldUnitRaw'):
        _s = df[_c].astype('string')
        df[_c] = _s.mask(pd.to_numeric(_s, errors='coerce').notna(), pd.NA)

    value = derive_9b_sale_value(df['Quantity_sold'], df['SaleAmount'],
                                 df['SaleAmountUnit'], df['SoldUnitRaw'])
    df['Value_sold'] = value
    df['Derivation'] = pd.Series(
        np.where(pd.notna(value), CROP_SALE_DERIVATION, pd.NA),
        index=df.index, dtype='string')
    # Q2 is acres harvested; the canonical column is hectares.
    df['Area_ha'] = pd.to_numeric(df['Area_ha'], errors='coerce') * ACRES_TO_HECTARES
    # Q13 is the form's 1=YES / 2=NO; the schema declares a bool.  Anything
    # else (including the screener never being reached) stays NA.
    _ic = pd.to_numeric(df['intercropped'], errors='coerce')
    df['intercropped'] = _ic.map({1.0: True, 2.0: False}).astype('boolean')
    # `Quantity` -- the HARVEST quantity every other country declares -- is
    # materialised all-NaN, by decision (@ligon, 2026-09-16), so the
    # cross-country shape stays recognisable.  Section 9 Part B asks only the
    # quantity SOLD (Q4); it never asks how much was harvested, and the other
    # three dispositions are recorded as values, not quantities, so nothing
    # reconstructs it.  Declared `optional: true`, which is what exempts it
    # from Site B of the null-read guard.  NOTHING is imputed into it.
    df['Quantity'] = pd.Series(pd.NA, index=df.index, dtype='Float64')
    # Section 9 Part B asks a CROP but no plot -- there is no farm or plot
    # roster anywhere in the section.  `plot_id` is therefore 'Farm-level',
    # the corpus convention for an axis a survey does not resolve; keeping the
    # level present and marked makes the grain readable off the data instead
    # of inferrable from which levels exist.  `_normalize_dataframe_index`
    # promotes it from a column because `data_scheme.yml` declares it.
    df['plot_id'] = CROP_PLOT_LEVEL
    return df.drop(columns=['SaleAmount', 'SaleAmountUnit', 'SoldUnitRaw'])


def inputs_9b(wave):
    """The raw Section 9B answers behind the derived ``Value_sold`` rows.

    Re-reads ``Y09B.DAT`` through ``get_dataframe`` and returns a frame
    indexed ``(t, i, j)`` -- ``i`` via the wave's own ``mapping.i()``, ``j``
    via the same ``agric_crop`` decode the YAML uses -- whose columns are the
    ORIGINAL variable names.  ``(HID, CROP)`` is unique in both waves
    (16,938 and 20,342 rows, zero duplicates), so this index is unique and
    joins one-to-one to the served rows.  Every source row is returned,
    unfiltered.  Nothing is cached.
    """
    from lsms_library.paths import countries_root
    from lsms_library.local_tools import df_from_orgfile, format_id
    if wave not in ('1987-88', '1988-89'):
        raise ValueError(
            f'Section 9 agro-pastoral exists only in 1987-88 and 1988-89, not {wave!r}')
    root = countries_root() / 'GhanaLSS' / wave
    df = get_dataframe(str(root / 'Data' / 'Y09B.DAT'))
    mapping = _load_module_by_path(root / '_' / 'mapping.py', f'_ghanalss_mapping_9b_{wave}')
    labels = df_from_orgfile(str(countries_root() / 'GhanaLSS' / '_' / 'categorical_mapping.org'),
                             name='agric_crop', encoding='ISO-8859-1')
    lab = (labels.assign(Code=labels['Code'].astype('Int64').astype('string'))
                 .set_index('Code')['Label'].to_dict())
    out = pd.DataFrame({
        't': wave,
        'i': df['HID'].apply(mapping.i),
        'j': df['CROP'].apply(format_id).astype('string').replace(lab),
        'CROP': df['CROP'],
        'CROPS': df['CROPS'], 'CROPSU': df['CROPSU'],
        'CROPSP': df['CROPSP'], 'CROPSPU': df['CROPSPU'],
    })
    return out.set_index(['t', 'i', 'j'])


# ---------------------------------------------------------------------------
# GLSS1 / GLSS2 Section 9 Part F -- herd value, DERIVED (2026-09-16)
#
# Registry: _/derivations.yml, key GhanaLSS::livestock::9f-herd-value-from-unit-price.
# ---------------------------------------------------------------------------

#: Registry key stamped on every row `derive_9f_herd_value` served.
HERD_VALUE_DERIVATION = 'GhanaLSS::livestock::9f-herd-value-from-unit-price'


def derive_9f_herd_value(head_count, value_per_animal):
    """Total value of the household's herd of one animal, ``HeadCount x ValuePerAnimal``.

    Section 9 Part F Q5 asks "If they wanted to sell one of these [...] today,
    how much money would they receive altogether?".  The wording is ambiguous
    between a price per head and a value for the whole herd, so which one it
    is was MEASURED rather than read:

    * ``corr(log HeadCount, log LIVSTNV)`` is -0.16..+0.08 across every animal
      type -- no relation at all between herd size and the reported value;
    * chickens report a median 400 at both 4 head and 20 head, cattle 20,000
      at both 2 head and 15;
    * Q8's SALE value, by contrast, does move with the number sold
      (corr 0.65-0.80), and ``SalesValue / HeadSold`` recovers this same
      number almost exactly -- chickens 400, cattle 20,000.

    It is therefore a PRICE PER HEAD, and the additive herd value the
    canonical schema documents (``HerdValue``: "ADDITIVE ... at (t, i,
    animal)") has to be constructed.  That is the reverse of most countries,
    where the herd value is recorded and the unit price is not.

    NaN where either factor is missing -- a household not currently raising
    the animal answers neither (Q3 routes past both), so the product is
    correctly absent rather than zero.

    Vectorised and elementwise; returns a float ndarray.
    """
    return _as_float(head_count) * _as_float(value_per_animal)


def livestock_from_9f(df):
    """Shared ``df_edit`` body for the GLSS1/GLSS2 ``livestock`` table.

    Adds the derived ``HerdValue`` and stamps the registry key on the rows it
    served.  Everything else in the table is a recorded answer and carries NA
    in ``Derivation``.
    """
    df = df.copy()
    value = derive_9f_herd_value(df['HeadCount'], df['ValuePerAnimal'])
    df['HerdValue'] = value
    df['Derivation'] = pd.Series(
        np.where(pd.notna(value), HERD_VALUE_DERIVATION, pd.NA),
        index=df.index, dtype='string')
    return df


def inputs_9f(wave):
    """The raw Section 9F answers behind the derived ``HerdValue`` rows.

    Indexed ``(t, i, animal)`` -- ``i`` via the wave's own ``mapping.i()``,
    ``animal`` via the same ``agric_animal`` decode the YAML uses.
    ``(HID, LIVSTCD)`` is unique in both waves (3,060 and 3,347 rows, zero
    duplicates), so this joins one-to-one to the served rows.  Nothing is
    cached.
    """
    from lsms_library.paths import countries_root
    from lsms_library.local_tools import df_from_orgfile, format_id
    if wave not in ('1987-88', '1988-89'):
        raise ValueError(
            f'Section 9 agro-pastoral exists only in 1987-88 and 1988-89, not {wave!r}')
    root = countries_root() / 'GhanaLSS' / wave
    df = get_dataframe(str(root / 'Data' / 'Y09F.DAT'))
    mapping = _load_module_by_path(root / '_' / 'mapping.py', f'_ghanalss_mapping_9f_{wave}')
    labels = df_from_orgfile(str(countries_root() / 'GhanaLSS' / '_' / 'categorical_mapping.org'),
                             name='agric_animal', encoding='ISO-8859-1')
    lab = (labels.assign(Code=labels['Code'].astype('Int64').astype('string'))
                 .set_index('Code')['Label'].to_dict())
    out = pd.DataFrame({
        't': wave,
        'i': df['HID'].apply(mapping.i),
        'animal': df['LIVSTCD'].apply(format_id).astype('string').replace(lab),
        'LIVSTCD': df['LIVSTCD'],
        'LIVSTN': df['LIVSTN'], 'LIVSTNV': df['LIVSTNV'],
    })
    return out.set_index(['t', 'i', 'animal'])


# ---------------------------------------------------------------------------
# GLSS1 / GLSS2 Section 5 Parts E and G -- usual hours per week, DERIVED
# (2026-09-16).  Registry: _/derivations.yml.
# ---------------------------------------------------------------------------

#: Registry key stamped on every row `derive_5eg_hours_per_week` served.
HOURS_PER_WEEK_DERIVATION = 'GhanaLSS::labor::5eg-hours-per-week-from-days-and-hours'


def derive_5eg_hours_per_week(days_per_week, hours_per_day):
    """Usual hours per week on a 12-month job, ``DaysPerWeek x HoursPerDay``.

    Section 5's two module families ask the same annual quantity in different
    shapes.  Parts B and C (PDF p.19, block 5B1) ask it directly --

        Q6  "For how many WEEKS during the past 12 MONTHS did you do this work?"
        Q7  "For how many HOURS PER WEEK did you usually do this work DURING
             THE PAST 12 MONTHS?"

    -- while Parts E and G (p.26, block 5E1) decompose it:

        Q5  weeks during the past 12 months
        Q6  "During these weeks, how many DAYS A WEEK did you work?"
        Q7  "How many HOURS A DAY did you work?"

    So ``HoursPerWeek`` is REPORTED on a B/C row and CONSTRUCTED here on an
    E/G row, which makes the single expression ``WeeksPerYear x HoursPerWeek``
    valid on every row of ``labor``.  Both factors are served raw beside it.

    This is a product of two answers about the SAME weeks -- Q6 is explicitly
    "during these weeks" -- so it carries no averaging assumption beyond the
    respondent's own "did you work" and "how many hours a day".  NaN where
    either factor is missing, which on these parts means the grid was skipped
    (Q3 routes a 12-month job that repeats the 7-day job straight to Part F).

    Vectorised and elementwise; returns a float ndarray.
    """
    return _as_float(days_per_week) * _as_float(hours_per_day)


def inputs_5eg(wave):
    """The raw Section 5 Part E / Part G answers behind the derived hours.

    Indexed ``(t, i, pid, job)`` to match the served rows, with ``job`` the
    same ``main_12m`` / ``secondary_12m`` labels the wave script writes.
    Columns are the ORIGINAL variable names.  Nothing is cached.
    """
    from lsms_library.paths import countries_root
    from lsms_library.local_tools import format_id
    if wave not in ('1987-88', '1988-89'):
        raise ValueError(
            f'Section 5 exists only in 1987-88 and 1988-89 here, not {wave!r}')
    root = countries_root() / 'GhanaLSS' / wave
    mapping = _load_module_by_path(root / '_' / 'mapping.py', f'_ghanalss_mapping_5eg_{wave}')
    out = []
    for fn, job, d_col, h_col in (('Y05E1.DAT', 'main_12m', 'OCCMYD', 'OCCMYH'),
                                  ('Y05G1.DAT', 'secondary_12m', 'OCCSYD', 'OCCSYH')):
        df = get_dataframe(str(root / 'Data' / fn))
        out.append(pd.DataFrame({
            't': wave,
            'i': df['HID'].apply(mapping.i),
            'pid': df['PID'].apply(format_id),
            'job': job,
            d_col: df[d_col],
            h_col: df[h_col],
        }))
    return pd.concat(out, ignore_index=True).set_index(['t', 'i', 'pid', 'job'])
