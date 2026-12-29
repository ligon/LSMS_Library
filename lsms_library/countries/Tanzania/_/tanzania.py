import pandas as pd
import numpy as np
import warnings
import json
import re
import sys
from datetime import date
sys.path.append('../../_')
sys.path.append('../../../_')
from lsms_library.local_tools import format_id, id_walk, RecursiveDict, get_dataframe, update_id, DVCFS
from lsms_library.datetime_parse import _record_empty_tanzania_crop_month, parse_datetime
from lsms_library.transformations import U_UNKNOWN
from lsms_library.labor_days import derivation_keys, gate_days
from lsms_library.derivations import union_keys
from collections import defaultdict

country = 'Tanzania'

def _is_primary_hhid(rid):
    """Check whether an r_hhid represents a primary (non-split-off) household.

    Round 2 (16-digit): suffix '01' is primary, '02'+ is split-off.
    Rounds 3-4 (NNNN-NNN): suffix '001' is primary, others are split-offs.
    Round 1 (14-digit): all primary (no splits yet).
    """
    rid = str(rid)
    if len(rid) == 16:           # round 2
        return rid.endswith('01')
    elif '-' in rid:             # rounds 3-4
        return rid.split('-')[1] == '001'
    return True                  # round 1 (all primary)


def map_08_15(df, col):
    """Build panel linkage for the 2008-15 multi-round file.

    Uses UPHI (Universal Panel Household Identifier) to link households
    across the 4 rounds.  Multiple UPHIs can share the same r_hhid in
    early rounds and diverge later (household splits).

    To avoid many-to-one collisions (GitHub #114), this function builds
    composite R1-based IDs.  When multiple primary r_hhid values in rounds
    3-4 trace back to the same R1 r_hhid (because the original household
    split), the continuation household (lowest UPHI) keeps the bare R1
    r_hhid; split-offs get a suffix (e.g., ``01010140020171-s02``).

    Returns a DataFrame indexed by ``(t, i)`` with column ``previous_i``
    mapping each round's r_hhid to its R1-based composite ID.
    """
    hhid = df[col].copy()
    map_round = {1: '2008-09', 2: '2010-11', 3: '2012-13', 4: '2014-15'}

    # --- Step 1: canonical UPHI per (r_hhid, round) -----------------------
    # Food data is at (r_hhid, round) level, not UPHI level.  Pick the
    # minimum UPHI per (r_hhid, round) as the representative for lineage
    # tracing.
    canonical = hhid.groupby(['round', 'r_hhid'])['UPHI'].min().reset_index()
    canonical.columns = ['round', 'r_hhid', 'min_UPHI']

    # --- Step 2: map each canonical UPHI to its R1 r_hhid -----------------
    r1_hhid_map = hhid[hhid['round'] == 1].drop_duplicates('UPHI').set_index('UPHI')['r_hhid'].to_dict()
    canonical['r1_hhid'] = canonical['min_UPHI'].map(r1_hhid_map)

    # Entries without R1 mapping (e.g., households first appearing in R4
    # refresh panel) cannot be chained; they keep their own r_hhid.
    has_r1 = canonical.dropna(subset=['r1_hhid']).copy()

    # --- Step 3: assign composite IDs within each (round, r1_hhid) group --
    # Sort by min_UPHI so the lowest UPHI (continuation household) gets
    # rank 0 and keeps the bare R1 r_hhid; higher ranks are split-offs.
    has_r1 = has_r1.sort_values(['round', 'r1_hhid', 'min_UPHI'])
    has_r1['rank'] = has_r1.groupby(['round', 'r1_hhid']).cumcount()

    def _make_composite(row):
        r1 = str(row['r1_hhid'])
        if row['rank'] == 0:
            return r1
        return f'{r1}-s{int(row["rank"]) + 1:02d}'

    has_r1['composite_id'] = has_r1.apply(_make_composite, axis=1)

    # --- Step 4: filter to primary households only -------------------------
    has_r1 = has_r1[has_r1['r_hhid'].apply(_is_primary_hhid)]

    # --- Step 5: build (t, i) -> previous_i linkage -----------------------
    # For rounds > 1, map r_hhid -> composite_id (R1-based).
    rows = []
    for rnd in [2, 3, 4]:
        sub = has_r1[has_r1['round'] == rnd]
        for _, row in sub.iterrows():
            rows.append({
                't': map_round[rnd],
                'i': str(row['r_hhid']),
                'previous_i': row['composite_id'],
            })

    result = pd.DataFrame(rows)
    result = result.set_index(['t', 'i'])[['previous_i']]
    # Safety: drop any residual duplicate linkage entries
    result = result.loc[~result.index.duplicated(keep='first')]
    return result


def _map_with_head_tracking(cover_df, roster_df, current_id, previous_id,
                            head_var='hh_b05', prev_member_var='hh_b06'):
    """Map current-wave IDs to previous-wave IDs, using head-tracking for splits.

    When multiple current-wave households link to the same previous-wave
    household (a split), the household whose head was the head in the
    previous round (prev_member_var == 1) inherits the canonical ID.
    Split-offs get their own new IDs.

    Returns a DataFrame indexed by (t=None, i=current_id) with column
    'previous_i' = previous_id for the continuation household only.
    Split-offs map to themselves (new canonical IDs, no backward link).
    """
    # Identify which current HH contains the previous-round head
    heads = roster_df[roster_df[head_var] == 'HEAD'][[current_id, prev_member_var]].copy()
    heads = heads.dropna(subset=[prev_member_var])

    # Merge cover with head info
    merged = pd.merge(cover_df[[current_id, previous_id]].dropna(),
                      heads, on=current_id, how='left')

    # For splits: previous_id appears multiple times
    dup_mask = merged.duplicated(subset=[previous_id], keep=False)
    non_splits = merged[~dup_mask]
    splits = merged[dup_mask]

    result_rows = []

    # Non-split households: simple linkage
    for _, row in non_splits.iterrows():
        result_rows.append({'i': format_id(row[current_id]),
                           'previous_i': format_id(row[previous_id])})

    # Split households: head with prev_member_var == 1 inherits canonical ID
    if not splits.empty:
        for prev_val, group in splits.groupby(previous_id):
            # The continuation household: head was member #1 in prev round
            continuation = group[group[prev_member_var] == 1.0]
            if continuation.empty:
                # Fallback: if no member #1, pick the first one
                continuation = group.head(1)

            # Continuation inherits the backward link
            for _, row in continuation.iterrows():
                result_rows.append({'i': format_id(row[current_id]),
                                   'previous_i': format_id(prev_val)})

            # Split-offs are deliberately excluded from the linkage —
            # they will appear as new households starting from this wave.

    return pd.DataFrame(result_rows)


Waves = {'2008-15': ('upd4_hh_a.dta', ['r_hhid', 'round', 'UPHI'], map_08_15),
         '2019-20': ('HH_SEC_A.dta', 'sdd_hhid', 'y4_hhid'),
         '2020-21': ('hh_sec_a.dta', 'y5_hhid', 'y4_hhid')}

waves = ['2008-09', '2010-11', '2012-13', '2014-15', '2019-20', '2020-21']
wave_folder_map = {'2008-09':'2008-15', '2010-11':'2008-15', '2012-13':'2008-15', '2014-15':'2008-15', '2019-20':'2019-20', '2020-21':'2020-21'}


# ---------------------------------------------------------------------------
# GH #323 -- the NPS cluster geocode, and who is RESIDENT in a cluster.
#
# THE DEFECT.  `cluster_features` is declared at `(t, v)`, but every Tanzania
# wave extracts it from the household COVER PAGE -- one row per household,
# carrying the address where that household was INTERVIEWED.  The NPS is a
# TRACKING panel: when a household moves, or a member splits off to form a new
# household, the survey follows it and records its NEW address while carrying
# its ORIGINAL sampling cluster `v` forward unchanged.  So the geo columns are
# HOUSEHOLD attributes and the cluster is a CLUSTER attribute, and projecting
# the former onto the latter with `.first()` hands the analyst one mover's
# doormat as the cluster's location.  Measured cold, 2,104 of 7,167
# cluster-attribute cells (29.4%) were contested this way -- 65.4% in 2012-13.
#
# WHY THIS IS AN IDENTIFIER FIX AND NOT A REDUCER.  The NPS cluster id is not an
# opaque serial: it is a HIERARCHICAL GEOCODE whose leading fields ARE the
# cluster's region and district.  Verified on the 2008-09 frame -- round 1, the
# only pollution-free round, because nobody has moved yet:
#
#   * every one of the 26 region codes present maps to EXACTLY ONE region name
#     (0 violations, 409 clusters); and
#   * the district digit of the geocode equals the separately reported district
#     code `ha_02_1` for 100.0% of rows.
#
# The cluster's own geography is therefore recoverable from `v` itself.  What
# these helpers do is USE it -- to decide which households are actually
# RESIDENT in the cluster they are being asked to describe.  A household whose
# reported region is not the region in its own cluster's code has moved out; it
# is evidence about where it went, not about the cluster.
#
# The codes below are the Tanzania NBS standard region codes, MINED from the
# 2008-09 frame and cross-checked against 2019-20 (`t0_region`) and 2020-21
# (`hh_a01_1`) -- the modal name agrees across all three sources for every code.
# 22 NJOMBE / 23 KATAVI / 24 SIMIYU / 25 GEITA are the regions created in 2012
# and appear only from 2012-13 on.  (SONGWE, split from MBEYA in 2016, has no
# cluster code of its own: its clusters keep the 12 = MBEYA prefix they were
# drawn under.)
# ---------------------------------------------------------------------------

TZ_REGION_BY_CODE = {
    '01': 'DODOMA',        '02': 'ARUSHA',      '03': 'KILIMANJARO',
    '04': 'TANGA',         '05': 'MOROGORO',    '06': 'PWANI',
    '07': 'DAR ES SALAAM', '08': 'LINDI',       '09': 'MTWARA',
    '10': 'RUVUMA',        '11': 'IRINGA',      '12': 'MBEYA',
    '13': 'SINGIDA',       '14': 'TABORA',      '15': 'RUKWA',
    '16': 'KIGOMA',        '17': 'SHINYANGA',   '18': 'KAGERA',
    '19': 'MWANZA',        '20': 'MARA',        '21': 'MANYARA',
    '22': 'NJOMBE',        '23': 'KATAVI',      '24': 'SIMIYU',
    '25': 'GEITA',
    '51': 'KASKAZINI UNGUJA', '52': 'KUSINI UNGUJA',
    '53': 'MJINI MAGHARIBI UNGUJA',
    '54': 'KASKAZINI PEMBA',  '55': 'KUSINI PEMBA',
}

# Field widths of the geocode, by the scheme the wave was coded under.  The
# scheme is a property of the WAVE, never of the string's length -- 2019-20's
# 8-character '11014002' is the 9-digit '011014002' (= DODOMA), NOT the 8-digit
# '11014002' (= IRINGA).  Getting this wrong silently relabels a whole region,
# which is why the caller must name the scheme.
#
#   'nps' : RR D WW EEE       (9 digits) -- NPS rounds 1-3 and the 2014-15
#           RR DD WWW EE CCC (12 digits)    EXTENDED panel keep the 8-digit
#                                           form; the 2014-15 REFRESH sample is
#                                           drawn under the 12-digit form, so
#                                           this scheme picks by length.
#   'sdd' : RR D WWW EEE      (9 digits) -- NPS-SDD, 2019-20.
#   'y5'  : RR-DD-WWW-EE-CCC             -- NPS Y5, 2020-21 (`y5_cluster`,
#                                           already hyphen-delimited).
_GEOCODE_SCHEMES = {
    'nps': ((8, 2, 1), (12, 2, 2)),   # (width, region width, district width)
    'sdd': ((9, 2, 1),),
}


def _geocode_fields(v, scheme='nps'):
    """(region_code, district_code) from an NPS cluster id.  ``(pd.NA, pd.NA)``
    if ``v`` is missing or does not fit the scheme."""
    if v is None or (not isinstance(v, str) and pd.isna(v)):
        return pd.NA, pd.NA
    c = str(v).strip()
    if c in ('', 'nan', '<NA>', 'None'):
        return pd.NA, pd.NA
    if c.endswith('.0'):
        c = c[:-2]
    if scheme == 'y5' or '-' in c:
        bits = c.split('-')
        if len(bits) < 2:
            return pd.NA, pd.NA
        return bits[0].zfill(2), bits[1].lstrip('0') or '0'
    for width, rw, dw in _GEOCODE_SCHEMES.get(scheme, _GEOCODE_SCHEMES['nps']):
        if len(c) <= width:
            p = c.zfill(width)
            return p[:rw], p[rw:rw + dw].lstrip('0') or '0'
    return pd.NA, pd.NA


def cluster_region_code(v, scheme='nps'):
    """The region code carried by the cluster id itself."""
    return _geocode_fields(v, scheme)[0]


def cluster_district_code(v, scheme='nps'):
    """The district code carried by the cluster id itself (leading zeros stripped)."""
    return _geocode_fields(v, scheme)[1]


def cluster_region(v, scheme='nps'):
    """The cluster's OWN region name, decoded from its id.  ``pd.NA`` if the id
    is missing or carries a region code we have no name for."""
    rc = cluster_region_code(v, scheme)
    if pd.isna(rc):
        return pd.NA
    return TZ_REGION_BY_CODE.get(rc, pd.NA)


def normalize_place(x):
    """Case- and punctuation-insensitive form of a place name, for COMPARISON
    only -- never stored.  The same region is written 'MJINI/MAGHARIBI UNGUJA'
    in 2008-15, 'MJINI MAGHARIBI UNGUJA' in 2019-20 and 'arusha' in 2020-21."""
    if x is None or (not isinstance(x, str) and pd.isna(x)):
        return pd.NA
    s = re.sub(r'[^A-Z0-9]+', ' ', str(x).upper()).strip()
    return s if s else pd.NA


def _norm_series(s):
    return s.map(normalize_place)


def keep_cluster_residents(df, region='Region', district_code=None,
                           scheme='nps', v='v', extra_mask=None, label=''):
    """Keep only the households RESIDENT in the cluster they describe.

    ``cluster_features`` asks what a CLUSTER looks like.  Only a household that
    still lives in the cluster can answer; a tracked mover answers about
    somewhere else.  Residency is decided against the cluster's OWN geocode (see
    the module comment): a household is resident when its reported region is the
    region in its cluster's id, and -- where the source also reports a district
    CODE comparable with the geocode's -- when its district matches too.

    Applied in TIERS, finest first, so that tightening the test can never empty
    a cluster-WAVE and drop it from the table:

      1. region AND district code agree with the geocode;
      2. else region alone agrees;
      3. else keep that cluster-wave's households unfiltered (nothing in the
         wave places anyone in it -- the residual disagreement is then reported
         by the framework's grain audit rather than papered over).

    The tiers are evaluated per ``(t, v)``, not per ``v``: the declared grain is
    ``(t, v)``, and a cluster can have residents in one round and none in the
    next.  Grouping on ``v`` alone silently dropped 12 cluster-waves.

    Args:
        df: household-grain frame with ``v`` in the index (or columns).
        region: name of the reported-region column.
        district_code: name of a reported district-CODE column comparable with
            the geocode's district field, or None if the wave has none.
        scheme: geocode scheme -- 'nps', 'sdd' or 'y5'.
        v: name of the cluster-id level/column.
        extra_mask: optional boolean Series, ANDed into tier 1 and tier 2 --
            for waves whose instrument states residency directly (NPS-SDD's
            `sdd_cluster`, NPS Y5's `hh_tracking_status`).
        label: wave label, for the diagnostic warning only.

    Returns:
        The subset of ``df`` describing each cluster from inside it.
    """
    flat = df.reset_index() if v not in df.columns else df.copy()
    vs = flat[v]
    if 't' in flat.columns:
        grain = flat['t'].astype(str).str.cat(vs.astype(str), sep='|')
    else:
        grain = vs
    geo_region = vs.map(lambda x: cluster_region(x, scheme))
    ok_region = _norm_series(geo_region) == _norm_series(flat[region])
    if district_code is not None and district_code in flat.columns:
        geo_dist = vs.map(lambda x: cluster_district_code(x, scheme))
        rep = flat[district_code].map(
            lambda x: pd.NA if pd.isna(x) else str(x).split('.')[0].lstrip('0') or '0')
        ok_fine = ok_region & (geo_dist == rep)
    else:
        ok_fine = ok_region
    if extra_mask is not None:
        extra = pd.Series(np.asarray(extra_mask), index=flat.index).fillna(False)
        ok_fine = ok_fine & extra
        ok_region = ok_region & extra
    ok_fine = ok_fine.fillna(False).astype(bool)
    ok_region = ok_region.fillna(False).astype(bool)

    n_clusters = int(grain.nunique(dropna=False))
    has_fine = ok_fine.groupby(grain, dropna=False).transform('max')
    has_coarse = ok_region.groupby(grain, dropna=False).transform('max')
    keep = ok_fine | (~has_fine & ok_region) | (~has_fine & ~has_coarse)

    n_drop = int((~keep).sum())
    n_unresolved = int((~has_fine & ~has_coarse).groupby(grain, dropna=False).max().sum())
    if n_drop or n_unresolved:
        warnings.warn(
            f'cluster_features{" " + label if label else ""}: {n_drop} of '
            f'{len(flat)} household rows describe a cluster they no longer live '
            f'in (the NPS tracks movers and split-offs but carries their '
            f'ORIGINAL cluster forward) and are excluded from the cluster grain; '
            f'{n_unresolved} of {n_clusters} clusters have no resident '
            f'household at all and are left unfiltered.  GH #323.',
            RuntimeWarning, stacklevel=2)
    return df[keep.to_numpy()]


def harmonized_food_labels(fn='../../_/categorical_mapping.org', name='harmonize_food'):
    # Harmonized food labels.  Reads the canonical harmonize_food table
    # (migrated from the retired food_items.org -- Unit #0 shared label
    # foundation).  Returns a {raw per-wave survey label -> Preferred Label}
    # dict by stacking every per-wave code column, so a raw food_acquired
    # (j) label resolves to its canonical Preferred Label regardless of wave.
    from lsms_library.local_tools import df_from_orgfile
    hf = df_from_orgfile(fn, name=name)
    # Aggregate buckets can intentionally repeat across distinct survey items.
    # They are outputs, so never use one as a survey spelling (#2654).
    wave_cols = [c for c in hf.columns
                 if c not in ('Code', 'Preferred Label', 'FTC Label', 'Aggregate Label')]
    out = {}
    for col in wave_cols:
        for raw, pref in zip(hf[col], hf['Preferred Label']):
            if isinstance(raw, str) and raw.strip():
                out[raw.strip()] = pref
    return out
    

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
                                         convert_categoricals=True, wave=None, **kwargs):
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
    columns = ['urban', 'region']
    if wave is not None:
        columns += ['wave']
        df['wave'] = df[wave]
    columns += list(kwargs.keys())
    df = df.loc[:, ['HHID'] + columns]
    df = df.set_index('HHID')
    return df.loc[:, columns]


def _household_roster_from_file(fn, sex='sex', age='age', HHID='HHID',
                                  months_spent='months_spent', sex_converter=None,
                                  months_converter=None, Age_ints=None, wave=None,
                                  convert_categoricals=True):
    """Inline replacement for lsms.tools.get_household_roster (file-opening path)."""
    df = get_dataframe(fn, convert_categoricals=convert_categoricals)
    cols = [c for c in [HHID, sex, age, months_spent, wave] if c is not None and c in df.columns]
    df = df.loc[:, cols].rename(columns={HHID: 'HHID', sex: 'sex', age: 'age',
                                          months_spent: 'months_spent'})
    if wave is not None and wave in df.columns:
        df = df.rename(columns={wave: 'wave'})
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
    idxs = ['HHID']
    if wave is not None:
        idxs += ['wave']
    valvars = list({'HHID','girls','boys','men','women'}.intersection(df.columns))
    if 'wave' in df.columns:
        valvars += ['wave']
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
        g = df.loc[df['months_spent'] > 0, valvars].groupby(idxs)
    else:
        g = df[valvars].groupby(idxs)
    return g.sum()


def food_expenditures(fn='',purchased=None,away=None,produced=None,given=None,item='item',HHID='HHID'):
    food_items = harmonized_food_labels()

    expenditures = _sum_expenditures_from_file(fn, purchased, away, produced, given,
                                                itmcd=item, HHID=HHID, itemlabels=food_items)

    expenditures.index.name = 'j'
    expenditures.columns.name = 'i'

    return expenditures

def food_quantities(fn='',item='item',HHID='HHID',
                    purchased=None,away=None,produced=None,given=None,units=None):
    food_items = harmonized_food_labels()

    quantities = _sum_expenditures_from_file(fn, purchased, away, produced, given,
                                              itmcd=item, HHID=HHID, units=units,
                                              itemlabels=food_items)

    quantities.index.name = 'j'
    quantities.columns.name = 'i'

    return quantities

def age_sex_composition(fn,sex='sex',sex_converter=None,age='age',
                        months_spent='months_spent',HHID='HHID',months_converter=None,
                        wave=None,convert_categoricals=True,Age_ints=None,fn_type='stata'):

    if Age_ints is None:
        # Match Uganda FCT categories
        Age_ints = ((0,4),(4,9),(9,14),(14,19),(19,31),(31,51),(51,100))

    df = _household_roster_from_file(fn, sex=sex, age=age, HHID=HHID,
                                      months_spent=months_spent,
                                      sex_converter=sex_converter,
                                      months_converter=months_converter,
                                      Age_ints=Age_ints, wave=wave,
                                      convert_categoricals=convert_categoricals)
    df.index.name = 'j'
    df.columns.name = 'k'

    return df

def food_acquired(fn,myvars):
    df = get_dataframe(fn)
    df = df.loc[:,list(myvars.values())].rename(columns={v:k for k,v in myvars.items()})

    if 'year' in myvars:
        #map round code to actual years
        dict = {1:'2008-09', 2:'2010-11', 3:'2012-13', 4:'2014-15'}
        df = df.replace({"year": dict})
        df = df.set_index(['HHID','item','year']).dropna(how='all')
        df.index.names = ['j','i','t']
        if not df.index.is_unique:
            # Same HH recorded multiple times due to tracking of complete HH
            # lineage in the UPHI system.  If dedup-by-index and dedup-by-row
            # produce the same row count, the duplicates are harmless
            # exact-duplicate rows; drop them by index.  Otherwise fail loud.
            #
            # NB: an earlier version ran ``pd.testing.assert_frame_equal`` as
            # a paranoia check between the two dedupes, but under pandas 2.x
            # a StringDtype(na_value=nan) index level vs. plain ``object``
            # dtype on the same string values trips ``assert_index_equal`` on
            # dtype.  The trailing ``is_unique`` check already provides the
            # safety net.
            if df[~df.index.duplicated()].shape[0] == df.reset_index().drop_duplicates().shape[0]:
                df = df[~df.index.duplicated()]
                if not df.index.is_unique:
                    raise ValueError("Non-unique index! Even after attempted fix.")
            else:
                raise AssertionError("Non-unique index with non-trivial duplicates!  Fix me!")
    else:
        df = df.set_index(['HHID','item']).dropna(how='all')
        df.index.names = ['j','i']

    # Fix type of hhids if need be
    if df.index.get_level_values('j').dtype ==float:
        fix = {k: v for k, v in zip(df.index.levels[0],df.index.levels[0].astype(int).astype(str))}
        df = df.rename(index=fix,level=0)

    #harmonize food labels 
    #df = df.rename(index=harmonized_food_labels(),level='i')
    unitlabels = {0: float("nan"), 'KILOGRAMS':'Kg', 'GRAMS':'Gram', 'LITRE':'Litre', 'MILLILITRE':'Millilitre', 'PIECES':'Piece'}
    unitcolumn = {'unit_ttl_consume': unitlabels, 'unit_purchase': unitlabels, 'unit_own': unitlabels, 'unit_inkind': unitlabels}
    df = df.replace(unitcolumn)

    #fix quantities that are read as categorical vars
    df = df.replace(['none', 'NONE', 'hakuna'], 0)
    df = df.astype({"quant_purchase": 'float64',
                    "quant_own" : 'float64',
                    "quant_inkind" : 'float64'})

    df['unitvalue_purchase'] = df['value_purchase']/df['quant_purchase']
    df['unitvalue_purchase'] = df['unitvalue_purchase'].where(np.isfinite(df['unitvalue_purchase']))


    #with open('../../_/conversion_to_kgs.json','r') as f:
        #conversion_to_kgs = pd.Series(json.load(f))
    #conversion_to_kgs.name='unit_ttl_consume_Kgs'
    #conversion_to_kgs.index.name='unit_ttl_consume'
    #df = df.join(conversion_to_kgs,on='unit_ttl_consume')
    #df = df.astype(float)
    return df

def other_features(fn,urban=None,region=None,HHID='HHID',urban_converter=None,wave=None,**kwargs):
    """
    Pass a dictionary othervars to grab other variables.
    """
    df = _household_identification_from_file(fn, HHID=HHID, urban=urban, region=region,
                                              urban_converter=urban_converter,
                                              wave=wave, **kwargs)
    # Fix any floats in j
    df.index.name = 'j'
    k = df.index.get_level_values('j')
    f2s = {i:str(i).split('.')[0] for i in k}

    df.columns.name = 'k'

    df = df.rename(index=f2s,level='j')

    return df


def id_match(df, wave, waves_dict):
    df = df.reset_index()
    if len(waves_dict[wave]) == 3:
        if 'y4_hhid' and 'UPHI' not in df.columns:
            h = get_dataframe('../%s/Data/%s' % (wave,waves_dict[wave][0]))
            h = h[[waves_dict[wave][1], waves_dict[wave][2]]]
            m = df.merge(h, how = 'left', left_on ='j', right_on =waves_dict[wave][2])

            uphi = get_dataframe('../2008-15/Data/upd4_hh_a.dta')[['UPHI','r_hhid','round']]
            uphi['UPHI'] = uphi['UPHI'].astype(int).astype(str)
            y4 = uphi.loc[uphi['round']==4, 'r_hhid'].to_frame().rename(columns ={'r_hhid':'y4_hhid'})
            uphi = uphi.join(y4)    
            uphi = uphi[['UPHI', 'y4_hhid']].dropna()
            m = m.merge(uphi, how= 'left', on = 'y4_hhid')

            m['UPHI'] = m['UPHI'].replace('', pd.NA)
            m['UPHI'] = m['UPHI'].fillna(m.pop(waves_dict[wave][2]))
            m.j = m.UPHI
            m = m.drop(columns=['UPHI', 'y4_hhid'])
            if 't' not in m.columns:
                m.insert(1, 't', wave) 

    if len(waves_dict[wave]) == 4:
        if 'UPHI'  in df.columns: 
            m = df.rename(columns={'UPHI': 'j'})
        else:
            h = get_dataframe('../%s/Data/%s' % (wave,waves_dict[wave][0]))
            h = h[[waves_dict[wave][1], waves_dict[wave][2], waves_dict[wave][3]]]
            h[waves_dict[wave][1]] = h[waves_dict[wave][1]].astype(int).astype(str)
            dict = {1:'2008-09', 2:'2010-11', 3:'2012-13', 4:'2014-15'}
            h = h.replace({"round": dict})
            m = df.merge(h.drop_duplicates(), how = 'left', left_on =['j','t'], right_on =[waves_dict[wave][2], waves_dict[wave][3]])
            m['UPHI'] = m['UPHI'].fillna(m.pop('j'))
            m = m.rename(columns={'UPHI': 'j'})
            m = m.drop(columns=[waves_dict[wave][2], waves_dict[wave][3]])
    return m

def food_acquired_to_canonical(df):
    '''
    Reshape Tanzania wide-form food_acquired output to the canonical
    (t, i, j, u, s) long form.  Phase 3 of GH #169 / DESIGN_food_acquired_
    canonical_2026-05-05.org.

    Input
    -----
    DataFrame produced by ``food_acquired()`` then ``new_harmonize_units()``,
    indexed by ``(j, t, i)`` where (per the legacy Tanzania convention)
    ``j`` is the HHID and ``i`` is the food item code.  Required columns:
    ``quant_purchase, unit_purchase, value_purchase, quant_own, unit_own,
    quant_inkind, unit_inkind`` plus the redundant ``quant_ttl_consume,
    unit_ttl_consume`` (dropped here — they are the sum of the per-source
    quants).

    Output
    ------
    DataFrame indexed by ``(t, i, j, u, s)`` with columns
    ``[Quantity, Expenditure]``, where the canonical convention is
    ``i`` = household, ``j`` = item, ``u`` = unit, ``s`` ∈
    ``{'purchased', 'produced', 'inkind'}``.  The wave-level legacy
    ``j ↔ i`` swap is handled here so downstream code sees canonical names.

    Reshape rules
    -------------
    Each input row becomes up to 3 long-form rows:

    * ``s = 'purchased'`` -- ``Quantity = quant_purchase``,
      ``u = unit_purchase``, ``Expenditure = value_purchase``
    * ``s = 'produced'``  -- ``Quantity = quant_own``,
      ``u = unit_own``, ``Expenditure = NaN``
    * ``s = 'inkind'``    -- ``Quantity = quant_inkind``,
      ``u = unit_inkind``, ``Expenditure = NaN``

    Rows are kept where EITHER ``Quantity > 0`` OR ``Expenditure > 0``
    (matches the shared
    :func:`lsms_library.transformations.food_acquired_to_canonical` rule).
    A purchased row with a recorded value but no quantity is legitimate
    data and is carried through with NaN ``Quantity``.  The redundant
    ``quant_ttl_consume`` / ``unit_ttl_consume`` columns are discarded.
    '''
    work = df.reset_index()
    # Legacy Tanzania: j=HHID, i=item.  Canonical: i=HHID, j=item.
    work = work.rename(columns={'j': 'i_canon', 'i': 'j_canon'})
    work = work.rename(columns={'i_canon': 'i', 'j_canon': 'j'})

    # Route the canonical item axis (j) through harmonize_food so it carries
    # the shared Preferred Label rather than the raw UPPERCASE survey label
    # (GH #443).  This is the SAME {raw label -> Preferred Label} resolver
    # used by food_expenditures / food_quantities and by
    # crop_production, so food_acquired.j now joins crop_production.j.  Items
    # with no harmonize_food entry keep their raw label (no fabrication); the
    # row count is unchanged -- only the j *labels* change.
    _food_labels = harmonized_food_labels()
    _jcol = work['j'].astype('object')
    work['j'] = _jcol.map(lambda s: _food_labels.get(s.strip(), s)
                          if isinstance(s, str) else s)

    def _make(source_label, quant_col, unit_col, value_col=None):
        out = pd.DataFrame({
            't': work['t'].values,
            'i': work['i'].values,
            'j': work['j'].values,
            'u': work[unit_col].values,
            's': source_label,
            'Quantity': pd.to_numeric(work[quant_col], errors='coerce').values,
        })
        if value_col is not None:
            out['Expenditure'] = pd.to_numeric(work[value_col], errors='coerce').values
        else:
            out['Expenditure'] = pd.NA
        return out

    purchased = _make('purchased', 'quant_purchase', 'unit_purchase',
                      value_col='value_purchase')
    produced  = _make('produced',  'quant_own',      'unit_own')
    inkind    = _make('inkind',    'quant_inkind',   'unit_inkind')

    from lsms_library.transformations import _finalize_canonical_food_acquired

    out = pd.concat([purchased, produced, inkind], ignore_index=True)
    # Filter (qty>0 | exp>0; expenditure-only rows kept with NaN Quantity)
    # via the shared tail (GH #251).  dedupe=False: Tanzania's per-source
    # _make already yields unique canonical keys, so no groupby is needed.
    out = _finalize_canonical_food_acquired(out, dedupe=False)
    return out


def new_harmonize_units(df, unit_conversion):
    pair = {'quant': ['quant_ttl_consume', 'quant_purchase', 'quant_own', 'quant_inkind'] ,
        'unit': ['unit_ttl_consume', 'unit_purchase', 'unit_own', 'unit_inkind']}
    
    #convert categorical columns to object columns for fillna to work
    df[pair['unit']] = df[pair['unit']].astype('object') 

    df = df.fillna(0).replace(unit_conversion).replace(['none', 'NONE', 'hakuna'], 0)
    pattern = r"[p+]"
    for i in range(4):
        qcol = pair['quant'][i]
        ucol = pair['unit'][i]
        # GH #835: do NOT astype(np.int64) the quantity -- that floors every
        # reported quantity (sub-1 quantities become 0 and are dropped below;
        # N.5 becomes N, inflating the unit value).  The 'p' repetition trick
        # needs an int only because int * str repeats the string, so floor
        # ONLY the piece-sentinel rows, where the quantity is a piece COUNT
        # and is integer-valued by construction.
        u = df[ucol]
        is_piece = u == 'p'
        if is_piece.any():
            combined = pd.Series(pd.NA, index=df.index, dtype='object')
            combined.loc[is_piece] = df.loc[is_piece, qcol].astype(np.int64) * u[is_piece]
            combined.loc[~is_piece] = df.loc[~is_piece, qcol] * u[~is_piece]
            df[qcol] = combined
        else:
            df[qcol] = df[qcol] * u
        df[pair['quant'][i]] = df[pair['quant'][i]].replace('', 0)
        if df[pair['quant'][i]].dtype != 'O' or not is_piece.any():
            # No piece-sentinel rows in this column -- nothing left to detect.
            df[pair['unit'][i]] = 'kg'
        else:
            # NB: dropped a vestigial ``.to_frame()`` here — under pandas 2.x
            # it produced a 2-D mask that ``np.where`` returned as a 2-D
            # ndarray, which then failed to assign back into a 1-D column
            # (``ArrowInvalid: only handle 1-dimensional arrays``).  Series
            # comparison stays 1-D, so the rest of the expression is fine.
            df[pair['unit'][i]] = np.where(df[pair['quant'][i]].astype(str).str.contains(pattern) == True, 'piece', 'kg')
            df[pair['quant'][i]] = df[pair['quant'][i]].apply(lambda x: x if str(x).count('p') == 0 else str(x).count('p'))

    df['agg_u'] = df[pair['unit']].apply(lambda x: max(x) if min(x) == max(x) else min(x) + '+' + max(x), axis = 1)

    df['unitvalue_purchase'] = df['value_purchase']/df['quant_purchase']
    df = df.replace([np.inf, -np.inf, 0], np.nan)
    return df


def id_walk(df, updated_ids, hh_index='j'):
    '''
    Updates household IDs in panel data across different waves separately.

    Parameters:
        df (DataFrame): Panel data with a MultiIndex, including 't' for wave and 'i' (default) for household ID.
        updated_ids (dict): A dictionary mapping each wave to another dictionary that maps original household IDs to updated IDs.
            Format:
                {wave_1: {original_id: new_id, ...},
                 wave_2: {original_id: new_id, ...}, ...}
        hh_index (str): Index name for the household ID level (default is 'i').

    Example:
        updated_ids = {
            '2013-14': {'0001-001': '101012150028', '0009-001': '101015620053', '0005-001': '101012150022'},
            '2016-17': {'0001-002': '0001-001', '0003-001': '0005-001', '0005-001': '0009-001'}
        }

        In this example, IDs are updated independently for each wave.
        Because the same original household ID across different waves may not represent the same household.
        Specifically, household '0005-001' in wave '2016-17' corresponds to household '0009-001' from wave '2013-14', not '0005-001' from '2013-14'.

    The function handles these wave-specific mappings separately, ensuring accurate household identification over time.
    '''
    #seperate df into different waves:
    dfs = {}
    waves = df.index.get_level_values('t').unique()
    for wave in waves:
        dfs[wave] = df[df.index.get_level_values('t') == wave].copy()
    #update ids for each wave
    for wave, df_wave in dfs.items():
        #update ids
        if wave in updated_ids:
            df_wave = df_wave.rename(index=updated_ids[wave], level=hh_index)
            #update the dataframe with the new ids
            dfs[wave] = df_wave
        else:
            continue
    #combine the updated dataframes
    df = pd.concat(dfs.values(), axis=0)

    # df= df.rename(index=updated_ids,level=['t', hh_index])
    df.attrs['id_converted'] = True
    return df


def harmonize_education_labels(series):
    '''Map raw NPS "highest grade completed" text codes onto the canonical
    ordinal Educational-Attainment vocabulary (GH #171).

    The mapping lives in ``_/categorical_mapping.org`` under
    ``#+name: harmonize_education`` (Tanzania-specific NPS grade ladder:
    PP, ADULT, D1..D8, F1..F6, 'O'+COURSE, DIPLOMA, U1..U5&+, plus the
    2020-21 lowercase / spaced variants).  Any label not in the table folds
    to 'Unknown' (none expected -- the table covers every value label across
    all six NPS waves).  Called from each wave-level individual_education.py
    so the framework's per-wave concatenation already carries canonical
    labels (the country-level _/individual_education.py aggregator is the
    no-per-wave-parquet fallback, so harmonization cannot live only there).
    '''
    from lsms_library.local_tools import all_dfs_from_orgfile
    edu_map = all_dfs_from_orgfile('../../_/categorical_mapping.org')['harmonize_education']
    rdict = (edu_map.assign(**{'Original Label': edu_map['Original Label'].str.strip()})
             .set_index('Original Label')['Preferred Label'].to_dict())
    raw = series.astype(str).str.strip()
    mapped = raw.map(rdict)
    return mapped.fillna('Unknown')


def panel_ids(Waves):
    '''
    Input: DataFrame with a MultiIndex that includes a level named 't' representing the wave and 'i' current househod ID'
            And single 'previous_i' column as the previous household ID.
    Output: Wave-specific panel id mapping dictionaires and a recursive dictionary of tuple of (wave, household identifiers)
    '''
    if isinstance(Waves, dict):
        dfs = []
        for wave_year, wave_info in Waves.items():
            if not wave_info:
                continue  # skip empty entries

            file_path = f"../{wave_year}/Data/{wave_info[0]}"
            if isinstance(wave_info[1], list):
                columns = wave_info[1]
            else:
                columns = [wave_info[1], wave_info[2]]

            df = get_dataframe(file_path)[columns]

            # Process mapping when recent_id is a list (list-based mapping)
            if isinstance(wave_info[1], list): #tanzania
                df = wave_info[2](df, wave_info[1])
            else:
                df[wave_info[1]] = df[wave_info[1]].apply(format_id)
                df[wave_info[2]] = df[wave_info[2]].apply(format_id)
                # If a transformation function is provided (tuple length 4), apply it to the old_id column
                if len(wave_info) == 4:
                    df[wave_info[2]] = df[wave_info[2]].apply(wave_info[3])
                df['t'] = wave_year
                df = df.rename(columns={wave_info[1]: 'i', wave_info[2]: 'previous_i'})
                df = df.set_index(['t', 'i'])[['previous_i']]
            dfs.append(df)
        panel_ids_df = pd.concat(dfs, axis=0)
    else:
        # If Waves is not a dictionary, assume it's a DataFrame
        panel_ids_df = Waves.copy()

    updated_wave = {}
    check_id_split = {}
    sorted_waves = sorted(panel_ids_df.index.get_level_values('t').unique())
    recursive_D = RecursiveDict()
    for wave_year in sorted_waves:
        df = panel_ids_df[panel_ids_df.index.get_level_values('t') == wave_year].copy().reset_index()
        wave_matches = df[['i', 'previous_i']].dropna().set_index('i')['previous_i'].to_dict()
        previous_wave = sorted_waves[sorted_waves.index(wave_year) - 1] if sorted_waves.index(wave_year) > 0 else None
        if wave_year == '2020-21':
            previous_wave = '2014-15'
        if previous_wave:
            previous_wave_matches = updated_wave[previous_wave]
            # update the current wave matches dictionary values to the previous wave matches
            wave_matches = {k: previous_wave_matches.get(v, v)for k, v in wave_matches.items()}
            recursive_D.update({(wave_year, k): (previous_wave, v) for k, v in wave_matches.items()})
        wave_matches, check_id_split = update_id(wave_matches,  check_id_split)
        updated_wave[wave_year] = wave_matches
    return recursive_D, updated_wave


# ---------------------------------------------------------------------
# plot_features (GH #167)
# ---------------------------------------------------------------------

ACRES_PER_HECTARE = 2.471053814671653  # 1 ha = 2.471... acres
HECTARES_PER_ACRE = 1.0 / ACRES_PER_HECTARE  # 0.404686 ha / acre


def _plot_harmonized_codes(tablename, key='Code', value='Preferred Label'):
    """Load a {int code -> Preferred Label} dict from
    Tanzania/_/categorical_mapping.org.  Codes whose Preferred Label is
    blank / '---' map to pd.NA (so the column is left NaN)."""
    from lsms_library.local_tools import get_categorical_mapping

    raw = get_categorical_mapping(tablename=tablename, idxvars=key,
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


def _map_plot_codes(series, code_map):
    """Map a numeric (raw Stata) Series through ``code_map`` ({int: str}).
    Returns a nullable string Series, NaN where the code is unmapped."""
    if series is None:
        return None
    out = pd.to_numeric(series, errors='coerce').astype('Int64').map(code_map)
    return out.astype('string').where(out.notna(), pd.NA)


def plot_features_for_wave(t, sec02, sec3a, colmap):
    """Build canonical ``plot_features`` for one Tanzania NPS wave.

    The two source modules are merged on (hhid, plot):
      AG_SEC_02 — plot area: farmer estimate (acres) + GPS-measured (acres).
      AG_SEC_3A — plot detail: use status, soil type, irrigation, how
                  acquired, and certificate of occupancy.

    Parameters
    ----------
    t : str
        Wave id ('2019-20' or '2020-21'); used as the ``t`` index value.
    sec02, sec3a : pd.DataFrame
        Raw AG_SEC_02 / AG_SEC_3A frames, loaded via
        ``get_dataframe(..., convert_categoricals=False)`` so categorical
        columns carry integer codes.
    colmap : dict with keys
        hhid       — household id column (sdd_hhid / y5_hhid)
        plot       — within-HH plot column (plotnum / plot_id)
        area_est   — farmer-estimated area, acres (ag2a_04)
        area_gps   — GPS-measured area, acres   (ag2a_09)
        use        — plot use status            (ag3a_03)
        soil_type  — soil type                  (ag3a_10)
        irrigated  — irrigated y/n              (ag3a_18)
        erosion    — erosion-protection y/n     (ag3a_15)  [optional]
        acquire    — how acquired               (ag3a_25)
        legal_cert — certificate of occupancy   (ag3a_28a)
        cert_other — other ownership document   (ag3a_28d) [optional]

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id)`` with columns
        Area (hectares, float), AreaUnit (str, 'acres'),
        SelfReportedArea (hectares, float — farmer estimate before the
        GPS-preference merge), Tenure (str), TenureSystem (str),
        SoilType (str), Irrigated (bool nullable), Owned (bool nullable),
        Certificate (bool nullable), ErosionProtection (bool nullable),
        Fallow (bool nullable).

    The five reported item attributes beyond the original area/tenure/soil
    set (SelfReportedArea, Owned, Certificate, ErosionProtection, Fallow)
    mirror the WB LSMS-ISA Plot_dataset item fields (TZA_NPS*.do plot
    block); each is a value the questionnaire records PER PLOT.  Per-HH
    rollups (farm_size, nb_plots, nb_fallow_plots, soil_fertility_index)
    are transformations over these item columns, NOT stored here.

    GPS coordinates (ag2a_07__Latitude/Longitude) are CONFIDENTIAL /
    redacted in the source and are deliberately NOT emitted.  plot_slope /
    plot_elevation are ABSENT from the NPS instrument (the WB cleaning code
    notes "plot slope (absent)" / "plot elevation (absent)"; they come from
    external geospatial layers, not the survey) and are likewise omitted.
    """
    c = colmap
    tenure_map = _plot_harmonized_codes('harmonize_tenure')
    tenure_system_map = _plot_harmonized_codes('harmonize_tenure_system')
    soil_map = _plot_harmonized_codes('harmonize_soil')

    # --- AG_SEC_02: area ------------------------------------------------
    a = sec02[[c['hhid'], c['plot']]].copy()
    a['_hh'] = sec02[c['hhid']].apply(format_id)
    a['_plot'] = sec02[c['plot']].apply(format_id)
    area_gps = pd.to_numeric(sec02[c['area_gps']], errors='coerce').astype('Float64')
    area_est = pd.to_numeric(sec02[c['area_est']], errors='coerce').astype('Float64')
    # Plausibility clamp: parcels > 2500 acres (~1000 ha) are data-entry
    # errors for smallholder plots (the 2020-21 GPS column has a 28710-acre
    # outlier); drop to NaN so AreaUnit follows rather than poisoning
    # area-weighted aggregates downstream (GH #167).
    area_gps = area_gps.where((area_gps <= 2500) & (area_gps > 0) | area_gps.isna(), pd.NA)
    area_est = area_est.where((area_est <= 2500) & (area_est > 0) | area_est.isna(), pd.NA)
    # Prefer GPS-measured, fall back to farmer estimate.
    area_acres = area_gps.where(area_gps.notna(), area_est)
    a['Area'] = (area_acres * HECTARES_PER_ACRE).values
    area_unit = pd.Series(['acres'] * len(sec02), index=sec02.index, dtype='string')
    a['AreaUnit'] = area_unit.where(area_acres.notna(), pd.NA).values
    # SelfReportedArea: the farmer estimate alone (ha), kept distinct from
    # the GPS-preferred Area (WB Plot_dataset carries area_self_reported as
    # its own item field).  Same plausibility clamp already applied above.
    a['SelfReportedArea'] = (area_est * HECTARES_PER_ACRE).values
    area = a[['_hh', '_plot', 'Area', 'AreaUnit', 'SelfReportedArea']]

    # --- AG_SEC_3A: detail ---------------------------------------------
    d = pd.DataFrame(index=sec3a.index)
    d['_hh'] = sec3a[c['hhid']].apply(format_id)
    d['_plot'] = sec3a[c['plot']].apply(format_id)

    # Tenure from how-acquired, with a use-status override.
    acq = pd.to_numeric(sec3a[c['acquire']], errors='coerce').astype('Int64')
    tenure = acq.map(tenure_map).astype('string')
    use = pd.to_numeric(sec3a[c['use']], errors='coerce').astype('Int64')
    # ag3a_03 code 2 = RENTED OUT, 3 = GIVEN OUT -> Tenure rented_out.
    tenure = tenure.where(~use.isin([2, 3]), 'rented_out')
    d['Tenure'] = tenure.values

    d['TenureSystem'] = _map_plot_codes(sec3a[c['legal_cert']], tenure_system_map).values
    d['SoilType'] = _map_plot_codes(sec3a[c['soil_type']], soil_map).values

    # Irrigated: ag3a_18 1=YES->True, 2=NO->False, else NaN.
    irr = pd.to_numeric(sec3a[c['irrigated']], errors='coerce').astype('Int64')
    irrigated = irr.map({1: True, 2: False}).astype('boolean')
    d['Irrigated'] = irrigated.values

    # --- reported item attributes (WB Plot_dataset parity, GAP 6) -------
    # Owned: WB plot_owned recode of how-acquired ag3a_25 -- codes
    # {1,2,5,9} (purchased / granted-titled / inherited / allocated as
    # owner) -> True, 11 (other) -> NaN, any other acquisition mode ->
    # False.  NaN where acquisition is unrecorded.  (TZA_NPS*.do plot
    # block; code 11 is NaN in every round, GH #2097 ruling 2026-12-21.)
    owned = acq.map(lambda v: pd.NA if pd.isna(v) or v == 11
                    else (True if v in (1, 2, 5, 9) else False)).astype('boolean')
    d['Owned'] = owned.values

    # Certificate: WB plot_certificate.  Base from ag3a_28a (1,2 -> Yes;
    # 3 -> No), promoted to True when any other ownership document
    # ag3a_28d is in 1..5, and forced False when the plot is not Owned.
    # A plot acquired under code 11 keeps its answers, as in the WB code.
    # A plot with no acquisition answer is still forced False (behaviour
    # kept from before GH #2097; the WB code leaves it missing).
    cert_a = pd.to_numeric(sec3a[c['legal_cert']], errors='coerce').astype('Int64')
    cert = cert_a.map({1: True, 2: True, 3: False}).astype('boolean')
    if c.get('cert_other') is not None and c['cert_other'] in sec3a.columns:
        cert_d = pd.to_numeric(sec3a[c['cert_other']], errors='coerce').astype('Int64')
        cert = cert.where(~cert_d.isin([1, 2, 3, 4, 5]), True)
    cert = cert.mask((owned == False).fillna(False) | acq.isna(), False)
    d['Certificate'] = cert.values

    # ErosionProtection: ag3a_15 1=YES->True, 2=NO->False, else NaN.
    if c.get('erosion') is not None and c['erosion'] in sec3a.columns:
        ero = pd.to_numeric(sec3a[c['erosion']], errors='coerce').astype('Int64')
        d['ErosionProtection'] = ero.map({1: True, 2: False}).astype('boolean').values
    else:
        d['ErosionProtection'] = pd.array([pd.NA] * len(sec3a), dtype='boolean')

    # Fallow: WB fallow_plot from use status ag3a_03 == 4 (left fallow);
    # any other recorded use -> False; NaN where use is unrecorded.
    fallow = use.map(lambda v: pd.NA if pd.isna(v)
                     else (True if v == 4 else False)).astype('boolean')
    d['Fallow'] = fallow.values

    # --- merge (1:1 on hhid, plot) -------------------------------------
    df = area.merge(d, on=['_hh', '_plot'], how='outer', indicator=True)
    n_unmatched = int((df['_merge'] != 'both').sum())
    if n_unmatched:
        warnings.warn(
            f"plot_features {t}: {n_unmatched} of {len(df)} (hhid, plot) "
            f"rows did not match across AG_SEC_02 and AG_SEC_3A.")
    df = df.drop(columns='_merge')

    df['t'] = t
    df = df.rename(columns={'_hh': 'i', '_plot': 'plot_id'})
    df = df.set_index(['t', 'i', 'plot_id'])
    df = df[['Area', 'AreaUnit', 'SelfReportedArea', 'Tenure', 'TenureSystem',
             'SoilType', 'Irrigated', 'Owned', 'Certificate',
             'ErosionProtection', 'Fallow']]
    return df


# Crop-production feature (parity-loop GAP 1).  Item-level harvest at the
# native grain (t, i, plot_id, j, production_obs) -- one row per crop CODE
# recorded on a plot in one harvest module -- carrying ONLY reported survey
# fields.  No harvest_kg sum, no yield, no main_crop, no value-share: those
# are transformations over these rows.
CROP_PRODUCTION_INDEX = ['t', 'i', 'plot_id', 'j', 'production_obs']
CROP_PRODUCTION_COLUMNS = [
    'Quantity', 'u', 'Quantity_sold', 'Value_sold',
    'harvest_month', 'intercropped', 'perennial',
]
# NB: planting_month is part of the GAP-1 schema but is NOT recorded by the
# Tanzania NPS instrument (the WB cleaning code notes "planting month
# (absent)").  Both buildable waves lack it, so the column is omitted here
# rather than carried all-null (which fails the no_all_null_columns sanity
# check); it would be added back for a wave/country that records it.


def _crop_labels(tablename='harmonize_crop'):
    """{int crop code -> canonical Preferred Label} from
    Tanzania/_/categorical_mapping.org.  Reuses ``_plot_harmonized_codes``
    (codes with a blank Preferred Label collapse to pd.NA)."""
    return _plot_harmonized_codes(tablename)


# The three NPS harvest modules, by questionnaire section, and the sale module
# that asks about each one's crops (5A seasonal sales, 7A fruit sales, 7B
# other-permanent-crop sales).  The section id qualifies ``production_obs``
# (GH #637, rulings of 2026-10-23), so one crop code recorded in two modules
# on one plot -- two recall windows -- stays two rows.
_CROP_MODULES = {'seasonal': '4A', 'fruit': '6A', 'perennial': '6B'}


def _months_to_int(series, *, wave, module, column):
    """Audit the numeric end month without adding a calendar date."""
    # Retain the builder's numeric operand contract: names are not answers
    # and a fractional code still fails the lossless Int64 cast.
    m = pd.to_numeric(series, errors='coerce').astype('Int64')
    if module == '4A' and column == 'ag4a_24_2':
        # 4A alone records an unfinished harvest as 0, not a malformed month.
        m = m.mask(m.eq(0))
    return parse_datetime(
        m, calendar='gregorian', kind='month', country='Tanzania',
        table='crop_production', wave=wave, column=column,
    ).values


def crop_production_for_wave(t, seas, fruit, peren, sales, colmaps):
    """Build canonical ``crop_production`` for one Tanzania NPS wave.

    Three harvest modules are stacked at grain (hhid, plot, crop):
      seas  -- AG_SEC_4A  seasonal/annual crops (harvest qty ``ag4a_27``,
               zeroed where ``ag4a_19`` == 2 "did not harvest"; intercrop
               ``ag4a_04``; harvest-end month ``ag4a_24_2``).
      fruit -- AG_SEC_6A  perennial FRUIT trees (``ag6a_09``, zeroed where
               ``ag6a_06a`` == 2 "not harvested in the past 12 months";
               intercrop ``ag6a_05``; end month ``ag6a_07_4``).
               perennial=True.
      peren -- AG_SEC_6B  perennial NON-fruit/cash trees (``ag6b_09``, zeroed
               where ``ag6b_06a`` == 2 ...).  perennial=True.
    The ``harvested`` slot of each colmap names that YES/NO question; a
    quantity is NA only where it was not recorded and no "did not harvest"
    answer stands in for it (GH #637).

    GRAIN (GH #637, maintainer rulings 2026-10-23).  One row per NATIVE
    harvest record, ``(t, i, plot_id, j, production_obs)``.  ``j`` is the
    ``harmonize_crop`` label, which LUMPS distinct crop codes (Other Fruits,
    Citrus Fruits, Pulses, ...); ``production_obs`` is the canonical native
    observation coordinate (``lsms_library/data_info.yml``, GH #1198), here
    ``reported:<module>:<crop code>`` -- e.g. ``reported:4A:34`` -- for the
    module's section id (``_CROP_MODULES``) and the instrument's own crop
    code.  So each lumped code keeps its own row, harvest and sale, and one
    code recorded in the seasonal AND a perennial module on one plot is two
    rows, never one sum over two recall windows.  The source is unique on
    (hhid, plot, crop code) within a module, so the index is unique by
    construction; a repeat is raised, never reduced.

    Reported harvest quantity is recorded in KILOGRAMS by the questionnaire
    ((KG) on every harvest variable), so ``u`` = 'kg' and the native
    ``Quantity`` is the reported kg -- NO unit conversion is performed here.

    Sales are recorded at the (hhid, crop code) grain (no plot), each in the
    sale module that asks about one harvest module: AG_SEC_5A (``ag5a_02``
    qty kg, ``ag5a_03`` value) for 4A, 7A for 6A, 7B for 6B.  A sale is
    attached to a harvest row ONLY when its (hhid, crop code) is recorded on
    exactly ONE plot in the harvest module its own sale module asks about --
    so a reported household-crop sale is carried without being split or
    duplicated across plots or modules (splitting would fabricate an
    allocation, which is a transformation, not a reported value).  Where a
    code spans >1 plot of that module the sold columns stay NaN.

    planting_month is ABSENT in NPS (the WB cleaning code notes
    "planting month (absent)") -> NaN.

    Parameters
    ----------
    t : str            wave id ('2019-20' or '2020-21'); the ``t`` value.
    seas, fruit, peren : pd.DataFrame
        raw AG_SEC_4A / 6A / 6B frames (convert_categoricals=False).
    sales : dict with optional keys 'seasonal' (5A), 'fruit' (7A),
        'perennial' (7B), each a raw DataFrame or None.
    colmaps : dict 'seasonal'/'fruit'/'perennial'/'sales_*' -> column-name
        dicts (so 2019-20 'plotnum'/'sdd_hhid' vs 2020-21 'plot_id'/'y5_hhid'
        differences live in the wave script, not here).

    Returns
    -------
    pd.DataFrame indexed by CROP_PRODUCTION_INDEX = (t, i, plot_id, j,
    production_obs) with columns CROP_PRODUCTION_COLUMNS.

    Raises
    ------
    ValueError
        If a kept harvest row has no crop code (its native coordinate cannot
        be named) or two rows share one native coordinate.
    """
    crop_map = _crop_labels()

    def _block(df, cm, perennial, module):
        """One harvest module -> tidy (i, plot_id, code, fields) frame."""
        if df is None:
            return None
        month_column = cm['harvest_month']
        if len(df) == 0:
            if month_column in df:
                _record_empty_tanzania_crop_month(df[month_column], t, month_column)
            return None
        out = pd.DataFrame(index=df.index)
        out['i'] = df[cm['hhid']].apply(format_id)
        out['plot_id'] = df[cm['plot']].apply(format_id)
        code = pd.to_numeric(df[cm['crop']], errors='coerce').astype('Int64')
        out['_code'] = code
        out['_module'] = module
        out['j'] = code.map(crop_map).astype('string')
        qty = pd.to_numeric(df[cm['qty']], errors='coerce').astype('Float64')
        # Harvest is 0 where the respondent said it did NOT harvest (== 2):
        # ag4a_19 (seasonal), ag6a_06a / ag6b_06a (perennial, past 12 months).
        # Only an explicit 2 zeroes; an unanswered question leaves the
        # quantity as recorded (NA if none) whatever the column's dtype.
        if cm.get('harvested') is not None:
            harvested = pd.to_numeric(df[cm['harvested']], errors='coerce')
            qty = qty.mask(harvested.eq(2).fillna(False).astype(bool).values, 0.0)
        out['Quantity'] = qty
        out['u'] = pd.Series(['kg'] * len(df), index=df.index, dtype='string')
        out['u'] = out['u'].where(qty.notna(), pd.NA)
        out['harvest_month'] = _months_to_int(
            df[month_column], wave=t, module=module, column=month_column,
        ).values
        ic = pd.to_numeric(df[cm['intercrop']], errors='coerce').astype('Int64')
        out['intercropped'] = ic.map({1: True, 2: False}).astype('boolean').values
        out['perennial'] = perennial
        return out

    pieces = [
        _block(seas, colmaps['seasonal'], False, _CROP_MODULES['seasonal']),
        _block(fruit, colmaps['fruit'], True, _CROP_MODULES['fruit']),
        _block(peren, colmaps['perennial'], True, _CROP_MODULES['perennial']),
    ]
    pieces = [p for p in pieces if p is not None]
    if not pieces:
        raise ValueError(f"crop_production {t}: no harvest source rows")
    df = pd.concat(pieces, ignore_index=True)

    # Drop rows with no resolvable crop label AND no quantity (pure noise).
    df = df[~(df['j'].isna() & df['Quantity'].isna())].copy()
    if df['_code'].isna().any():
        raise ValueError(
            f"crop_production {t}: {int(df['_code'].isna().sum())} harvest "
            "row(s) carry a quantity but no crop code, so their native "
            "production_obs coordinate cannot be named")

    # --- reported sales, attached at the unambiguous single-plot grain ----
    # Each sale module asks about ONE harvest module's crops, so a sale is
    # matched to that module's rows only (GH #637 ruling on decision 5: the
    # seasonal and perennial records of one code are separate rows, and a
    # sale must not be stamped on both).
    def _sales_block(raw, cm, module):
        if raw is None or len(raw) == 0:
            return None
        s = pd.DataFrame(index=raw.index)
        s['i'] = raw[cm['hhid']].apply(format_id)
        s['_code'] = pd.to_numeric(raw[cm['crop']], errors='coerce').astype('Int64')
        s['Quantity_sold'] = pd.to_numeric(raw[cm['qty']], errors='coerce').astype('Float64')
        s['Value_sold'] = pd.to_numeric(raw[cm['value']], errors='coerce').astype('Float64')
        s = s.dropna(subset=['_code'])
        # A repeated (i, crop) within one sale module -> sum its reported
        # quantities/values (none in the held sources; defensive).
        s = (s.groupby(['i', '_code'], dropna=False)[['Quantity_sold', 'Value_sold']]
               .sum(min_count=1).reset_index())
        s['_module'] = module
        return s

    sales_pieces = [
        _sales_block(sales.get(k), colmaps[f'sales_{k}'], _CROP_MODULES[k])
        for k in ('seasonal', 'fruit', 'perennial')
    ]
    sales_pieces = [s for s in sales_pieces if s is not None]
    sale_key = ['i', '_code', '_module']
    if sales_pieces:
        all_sales = pd.concat(sales_pieces, ignore_index=True)
        # Attach only where (i, crop, module) lives on exactly one plot (no
        # fabricated split across plots).
        plot_count = df.groupby(sale_key)['plot_id'].transform('nunique')
        single = (plot_count == 1).values
        df = df.merge(all_sales, on=sale_key, how='left', validate='many_to_one')
        df.loc[~single, ['Quantity_sold', 'Value_sold']] = pd.NA
    else:
        df['Quantity_sold'] = pd.Series([pd.NA] * len(df), dtype='Float64')
        df['Value_sold'] = pd.Series([pd.NA] * len(df), dtype='Float64')

    # j unresolved (rare 'Other' / unmapped) -> keep raw code as a string so
    # the row is not silently dropped, but flag via the sentinel label.
    df['j'] = df['j'].where(df['j'].notna(),
                            df['_code'].astype('string').radd('crop_'))
    # The native observation coordinate: section id + the instrument's crop
    # code, on EVERY row, so a token never depends on its siblings.
    df['production_obs'] = ('reported:' + df['_module'] + ':'
                            + df['_code'].astype('string')).astype('string')

    df['t'] = t
    df = df.drop(columns=['_code', '_module'])
    df = df.set_index(CROP_PRODUCTION_INDEX)
    # No collapse (GH #637).  Before the maintainer's 2026-10-23 rulings this
    # helper collapsed (t, i, plot_id, j), which fired on 260 groups (652
    # rows) in 2019-20 and 958 (2,509) in 2020-21: distinct crop codes that
    # ``harmonize_crop`` lumps under one label, plus 3 codes recorded in both
    # 4A and 6B on one plot.  It summed their quantities across codes and
    # recall windows and kept the 'first' code's sale (dropping 14 / 52
    # sales: 1,813 kg / 2,136,000 TSh and 10,062 kg / 10,762,200 TSh), the
    # 'max' harvest_month and intercropped flag.  ``production_obs`` now keeps
    # each record, so a repeat here is a source defect: raise, never reduce.
    if not df.index.is_unique:
        dups = df.index[df.index.duplicated()].unique()
        raise ValueError(
            f"crop_production {t}: {len(dups)} native coordinate(s) repeated "
            f"on {CROP_PRODUCTION_INDEX}; one source record per (module, "
            f"hhid, plot, crop code) is assumed, e.g. {list(dups[:3])}")
    df = df[CROP_PRODUCTION_COLUMNS]
    return df


# Plot-inputs feature (parity-loop GAP 2).  Item-level inputs applied to a
# plot at the natural grain (t, i, plot_id, input, crop, u) -- one row per
# input applied to a plot, per recorded unit -- carrying ONLY reported survey
# fields.  No seed_kg sum, no nitrogen_kg, no any-use flags, no fertilizer
# totals: those are transformations over these rows.
#   * input  : the input identity, on the shared harmonize_input labels --
#              seed / organic fertilizer / a named inorganic-fertilizer product
#              (Urea / DAP / NPK / CAN / SA / TSP / MRP / Other Fertilizer,
#              from ag3a_48 / ag3a_55 codes) / herbicide / pesticide.
#   * crop   : ONLY for seed rows -- the canonical harmonize_food/harmonize_crop
#              Preferred Label of the crop the seed was sown for (NPS seed is
#              reported per plot-crop in AG_SEC_4A).  pd.NA for plot-level
#              inputs (fertilizer / herbicide / pesticide), which are recorded
#              once per plot with no crop split.
#   * Quantity + u : reported native quantity and its native unit (``u`` is an
#              index level).  Fertilizer quantities are in KG; seed/herbicide/
#              pesticide units are the reported native unit code resolved to a
#              tidy label (kg / litre / millilitre / 20 liter bucket /
#              small/large cup), harmonized at API time by the country u table;
#              an absent or OTHER (SPECIFY) unit is ``Unknown`` (#1041).
#   * Purchased (bool) + Quantity_purchased : whether any of the input was
#              purchased and (where the survey records it as a SEPARATE
#              quantity) how much.  Organic fertilizer and seed record a
#              purchased quantity (ag3a_44 / ag4a_10c_1); inorganic fert /
#              herbicide / pesticide record only a purchased VALUE, so Purchased
#              there is value>0 and Quantity_purchased is NaN (not fabricated).
#   * Unit_purchased (str) : the unit Quantity_purchased is recorded in (GH #637
#              ruling 2026-10-23, the Burkina #1188 precedent), canonicalised at
#              BUILD time to the u Preferred Label the API serves on ``u``
#              (``_unit_preferred_labels``) -- the API's name-matched mapping
#              reaches ``u`` only, never this column.  Seed: its OWN unit,
#              ag4a_10c_2, which differs from the total-quantity unit ag4a_10_2
#              on 1 (2019-20) and 11 (2020-21) held records; OTHER (SPECIFY) is
#              ``Unknown``, as on ``u``; NA where no unit was recorded (the
#              question is skipped when nothing was purchased).  Organic
#              fertilizer: ``Kg``, which the question itself fixes ("How much
#              was purchased? (KG)", ag3a_44).  NA where no purchased quantity
#              is recorded.
#   * Improved (bool) : seed rows only -- ag4a_08 improved/recycled-improved.
#   ``u`` is an INDEX level, not a column (GH #637): a plot-input record in one
#   unit and another in a different unit are different rows.
PLOT_INPUTS_INDEX = ['t', 'i', 'plot_id', 'input', 'crop', 'u']
PLOT_INPUTS_COLUMNS = ['Quantity', 'Purchased', 'Quantity_purchased',
                       'Unit_purchased', 'Improved']

# Native seed-unit code (ag4a_10_2 / ag4a_10c_2) -> tidy label.  kg/litre/etc.
# are harmonized to the canonical u Preferred Label at API time by the country
# u table; the bucket/cup rows were added to that table by this feature.
_SEED_UNIT_LABELS = {
    1: 'kg', 2: '20 liter bucket', 3: 'small cup', 4: 'large cup',
    5: pd.NA,  # OTHER (SPECIFY) -- unit unknown
}
# Native herbicide/pesticide-unit code (ag3a_62_2 / ag3a_65b_2) -> tidy label.
_LIQUID_UNIT_LABELS = {1: 'kg', 2: 'litre', 3: 'millilitre', 4: pd.NA}


def _unit_preferred_labels():
    """{tidy unit label -> the ``u`` Preferred Label the API serves}.

    The country ``u`` table (``Tanzania/_/categorical_mapping.org``) over the
    cross-country one (``lsms_library/categorical_mapping/u.org``), country
    rows winning -- the same composition the read-time additive merge gives
    ``u`` (``'kg'`` is mapped to ``'Kg'`` only by the cross-country table).
    Used to canonicalise ``Unit_purchased`` at BUILD time: the API maps a
    column only when its name matches a table, so ``Unit_purchased`` would
    otherwise keep the raw tidy spelling while ``u`` is served canonical.
    Both files are build inputs of every Tanzania wave hash (GH #757).
    """
    from pathlib import Path
    from lsms_library.local_tools import get_categorical_mapping

    kw = {'Preferred Label': 'Preferred Label'}
    out = dict(get_categorical_mapping(tablename='u', idxvars='Original Label',
                                       dirs=[], **kw))
    out.update(get_categorical_mapping(tablename='u', idxvars='Original Label',
                                       dirs=[str(Path(__file__).parent) + '/'],
                                       **kw))
    return out


def _yn_true(series):
    """Coerce a Stata 1=YES/2=NO column to a nullable boolean (1->True,
    2->False, else NaN)."""
    v = pd.to_numeric(series, errors='coerce').astype('Int64')
    return v.map({1: True, 2: False}).astype('boolean')


def plot_inputs_for_wave(t, sec3a, sec4a, colmap):
    """Build canonical ``plot_inputs`` for one Tanzania NPS wave.

    Item-level inputs at grain (t, i, plot_id, input, crop, u) from two
    modules:
      sec3a -- AG_SEC_3A plot detail: organic fertilizer (ag3a_41/42/43/44),
               inorganic fertilizer type 1 (ag3a_47/48/49/51) and type 2
               (ag3a_54/55/56/58), herbicide (ag3a_60/62_1/62_2/63), pesticide
               (ag3a_65a/65b_1/65b_2/65c).  One row per (plot, input).
      sec4a -- AG_SEC_4A seasonal-crop seed: ag4a_08 improved flag, ag4a_10_1/2
               total seed qty+unit, ag4a_10c_1/2 purchased seed qty+unit,
               ag4a_12 amount paid.  One SEED row per native record
               (household, plot, cropid) -- see ``input_obs`` below.

    STORES REPORTED VALUES ONLY.  seed_kg / nitrogen_kg / inorganic_fertilizer
    any-use flags are transformations over these rows, NOT columns here.

    Parameters
    ----------
    t : str            wave id ('2019-20' or '2020-21'); the ``t`` value.
    sec3a, sec4a : pd.DataFrame
        raw AG_SEC_3A / AG_SEC_4A frames (convert_categoricals=False).
    colmap : dict with keys hhid, plot, crop (the id columns, which differ
        across waves: sdd_hhid/plotnum/cropid vs y5_hhid/plot_id/cropid).

    Returns
    -------
    pd.DataFrame indexed by PLOT_INPUTS_INDEX + ['input_obs'] = (t, i,
    plot_id, input, crop, u, input_obs) with columns PLOT_INPUTS_COLUMNS.
    ``u`` is a key (GH #637): a seed crop label recorded in two units is two
    rows, never one summed quantity.
    ``input_obs`` is the canonical native-observation level (GH #637 ruling,
    @ligon 2026-11-03).  A seed row is ``reported:4A:<cropid>``, the
    instrument's own crop code in AG_SEC_4A.  The token follows Tanzania's
    ``crop_production.production_obs`` grammar, not Malawi / Niger / Uganda,
    which share the level but serve release-qualified ``row:`` / ``slot:``
    values.  A native code needs no release qualifier: unlike a constructed
    row number it cannot shift between source releases.  So two codes that
    ``harmonize_crop`` lumps under one label (Beans + Cowpeas -> Pulses) are
    two rows, each with its own quantity, unit, purchase and ``Improved``
    answer, and are never summed or OR'd.  A repeated native record raises.
    A seed record without an integer crop code, and every AG_SEC_3A
    plot-level input, is ``unresolved_observation`` and keeps the existing
    reduction (Malawi Module D precedent).  The signed type-1 / type-2
    fertilizer sum is one such reduction.
    Crop markers follow GH #1119: plot-level inputs are ``(not crop-specific)``;
    retained seeds with an unrecorded crop are ``unknown_crop``. Recorded
    unmapped identities pass through. Legacy keys govern eligibility and
    reduction before relabelling (ledger 1119-tanzania-crop-markers §§3–4).
    """
    c = colmap
    unresolved = 'unresolved_observation'
    index = PLOT_INPUTS_INDEX + ['input_obs']
    fert_type_map = _plot_harmonized_codes('harmonize_input')
    crop_map = _crop_labels()
    preferred = _unit_preferred_labels()

    def canonical_unit(label, recorded):
        """A tidy unit label -> its served ``u`` Preferred Label.  A unit
        code that was recorded but is OTHER (SPECIFY) is ``U_UNKNOWN``, as on
        ``u``; an unrecorded one stays NA ("not asked" is not a unit)."""
        if pd.isna(label):
            return U_UNKNOWN if recorded else pd.NA
        return preferred.get(label, label)

    na_unit = pd.array([pd.NA] * len(sec3a), dtype='string')

    def _ids(df):
        return (df[c['hhid']].apply(format_id), df[c['plot']].apply(format_id))

    rows = []

    # --- AG_SEC_4A: SEED (one row per plot-crop) ------------------------
    if sec4a is not None and len(sec4a):
        hh, plot = _ids(sec4a)
        code = pd.to_numeric(sec4a[c['crop']], errors='coerce').astype('Int64')
        qty = pd.to_numeric(sec4a['ag4a_10_1'], errors='coerce').astype('Float64')
        unit = pd.to_numeric(sec4a['ag4a_10_2'], errors='coerce').astype('Int64')
        pqty = pd.to_numeric(sec4a['ag4a_10c_1'], errors='coerce').astype('Float64')
        # The purchased quantity's OWN unit (GH #637 ruling on decision 3).
        # Its Stata dictionary is the total unit's (KG / 20 LITER BUCKET /
        # SMALL CUP / LARGE CUP / OTHER (SPECIFY)) in both held extracts, but
        # the recorded code is read from ag4a_10c_2 itself: equal codes on
        # two variables do not make one unit (#1188).
        punit = (pd.to_numeric(sec4a['ag4a_10c_2'], errors='coerce').astype('Int64')
                 .map(lambda x: pd.NA if pd.isna(x)
                      else canonical_unit(_SEED_UNIT_LABELS.get(int(x), pd.NA),
                                          recorded=True))
                 .astype('string'))
        paid = pd.to_numeric(sec4a['ag4a_12'], errors='coerce').astype('Float64')
        seedtype = pd.to_numeric(sec4a['ag4a_08'], errors='coerce').astype('Int64')
        seed = pd.DataFrame({
            'i': hh.values, 'plot_id': plot.values,
            'input': 'Seed',
            'crop': code.map(crop_map).astype('string').values,
            'Quantity': qty.values,
            'u': unit.map(_SEED_UNIT_LABELS).astype('string').values,
            # Purchased if a purchased quantity OR an amount paid is recorded.
            'Purchased': ((pqty.fillna(0) > 0) | (paid.fillna(0) > 0)).values,
            'Quantity_purchased': pqty.values,
            'Unit_purchased': punit.values,
            'Improved': seedtype.map({1: True, 2: False, 3: True})
                        .astype('boolean').values,
        })
        # A seed row is real only if a quantity OR a crop label is present.
        seed = seed[seed['Quantity'].notna() | seed['crop'].notna()]
        # Classify only retained records, independently of the LEGACY crop key.
        # Keep the existing Int64 conversion/refusals above; unlike Uganda's
        # 2011-12 ruling, Tanzania has no authority treating zero as missing.
        native = sec4a[c['crop']].reset_index(drop=True).reindex(seed.index)
        numeric = code.reset_index(drop=True).reindex(seed.index)
        passthrough = numeric.map(lambda x: str(int(x)) if pd.notna(x) else pd.NA)
        literal = native.astype('string').str.strip().replace('', pd.NA)
        seed['_crop_label'] = (seed['crop'].fillna(passthrough.astype('string'))
                               .fillna(literal).fillna('unknown_crop'))
        # crop unresolved -> keep raw code as crop_<code> (do not drop).
        seed['crop'] = seed['crop'].where(
            seed['crop'].notna(),
            code.map(lambda x: f'crop_{int(x)}' if pd.notna(x) else pd.NA)
                .astype('string').reindex(seed.index).values)
        # GH #637 ruling (@ligon 2026-11-03): each native AG_SEC_4A report
        # keeps its own row.  The native crop code names it.  ``numeric`` is
        # aligned by position, as the passthrough labels are.
        seed['input_obs'] = numeric.map(
            lambda x: (f"reported:{_CROP_MODULES['seasonal']}:{int(x)}"
                       if pd.notna(x) else unresolved)).astype('string')
        named = seed['input_obs'].ne(unresolved)
        repeated = seed[named].duplicated(['i', 'plot_id', 'input_obs'], keep=False)
        if repeated.any():
            first = seed[named][repeated].iloc[0]
            raise ValueError(
                f"plot_inputs {t}: {int(repeated.sum())} AG_SEC_4A rows repeat a "
                f"native (household, plot, cropid) seed record, e.g. "
                f"{first['plot_id']!r} / {first['input_obs']!r}; a repeat is "
                "raised, never reduced (GH #637)")
        rows.append(seed)

    # --- AG_SEC_3A: plot-level inputs (LEGACY crop = NA) ----------------
    hh3, plot3 = _ids(sec3a)

    def _liquid_unit(col):
        return (pd.to_numeric(sec3a[col], errors='coerce').astype('Int64')
                .map(_LIQUID_UNIT_LABELS).astype('string'))

    # organic fertilizer
    used = _yn_true(sec3a['ag3a_41'])
    org = pd.DataFrame({
        'i': hh3.values, 'plot_id': plot3.values, 'input': 'Organic Fertilizer',
        'crop': pd.array([pd.NA] * len(sec3a), dtype='string'),
        '_crop_label': '(not crop-specific)',
        'Quantity': pd.to_numeric(sec3a['ag3a_42'], errors='coerce').astype('Float64').values,
        'u': 'kg',
        'Purchased': _yn_true(sec3a['ag3a_43']).values,
        'Quantity_purchased': pd.to_numeric(sec3a['ag3a_44'], errors='coerce').astype('Float64').values,
        'Improved': pd.array([pd.NA] * len(sec3a), dtype='boolean'),
    })
    # ag3a_44 is asked in KG by the question itself ("How much was
    # purchased? (KG)"), as ag3a_42 is, hence u = 'kg' above.
    org['Unit_purchased'] = (
        pd.Series(canonical_unit('kg', recorded=True), index=org.index, dtype='string')
        .where(org['Quantity_purchased'].notna(), pd.NA))
    org = org[used.fillna(False).values]

    # inorganic fertilizer, first and second type
    def _inorg(used_col, type_col, qty_col, val_col):
        u = _yn_true(sec3a[used_col])
        typ = pd.to_numeric(sec3a[type_col], errors='coerce').astype('Int64')
        label = typ.map(fert_type_map).astype('string')
        val = pd.to_numeric(sec3a[val_col], errors='coerce').astype('Float64')
        d = pd.DataFrame({
            'i': hh3.values, 'plot_id': plot3.values,
            'input': label.where(label.notna(), 'Other Fertilizer').values,
            'crop': pd.array([pd.NA] * len(sec3a), dtype='string'),
            '_crop_label': '(not crop-specific)',
            'Quantity': pd.to_numeric(sec3a[qty_col], errors='coerce').astype('Float64').values,
            'u': 'kg',
            # Inorganic fert records a purchased VALUE (TSH), not a separate
            # purchased qty -> Purchased = value>0; Quantity_purchased NaN.
            'Purchased': (val.fillna(0) > 0).astype('boolean').values,
            'Quantity_purchased': pd.array([pd.NA] * len(sec3a), dtype='Float64'),
            'Unit_purchased': na_unit,
            'Improved': pd.array([pd.NA] * len(sec3a), dtype='boolean'),
        })
        return d[u.fillna(False).values]

    inorg1 = _inorg('ag3a_47', 'ag3a_48', 'ag3a_49', 'ag3a_51')
    inorg2 = _inorg('ag3a_54', 'ag3a_55', 'ag3a_56', 'ag3a_58')

    # herbicide
    uh = _yn_true(sec3a['ag3a_60'])
    valh = pd.to_numeric(sec3a['ag3a_63'], errors='coerce').astype('Float64')
    herb = pd.DataFrame({
        'i': hh3.values, 'plot_id': plot3.values, 'input': 'Herbicide',
        'crop': pd.array([pd.NA] * len(sec3a), dtype='string'),
        '_crop_label': '(not crop-specific)',
        'Quantity': pd.to_numeric(sec3a['ag3a_62_1'], errors='coerce').astype('Float64').values,
        'u': _liquid_unit('ag3a_62_2').values,
        'Purchased': (valh.fillna(0) > 0).astype('boolean').values,
        'Quantity_purchased': pd.array([pd.NA] * len(sec3a), dtype='Float64'),
        'Unit_purchased': na_unit,
        'Improved': pd.array([pd.NA] * len(sec3a), dtype='boolean'),
    })
    herb = herb[uh.fillna(False).values]

    # pesticide
    up = _yn_true(sec3a['ag3a_65a'])
    valp = pd.to_numeric(sec3a['ag3a_65c'], errors='coerce').astype('Float64')
    pest = pd.DataFrame({
        'i': hh3.values, 'plot_id': plot3.values, 'input': 'Pesticide',
        'crop': pd.array([pd.NA] * len(sec3a), dtype='string'),
        '_crop_label': '(not crop-specific)',
        'Quantity': pd.to_numeric(sec3a['ag3a_65b_1'], errors='coerce').astype('Float64').values,
        'u': _liquid_unit('ag3a_65b_2').values,
        'Purchased': (valp.fillna(0) > 0).astype('boolean').values,
        'Quantity_purchased': pd.array([pd.NA] * len(sec3a), dtype='Float64'),
        'Unit_purchased': na_unit,
        'Improved': pd.array([pd.NA] * len(sec3a), dtype='boolean'),
    })
    pest = pest[up.fillna(False).values]

    rows += [org, inorg1, inorg2, herb, pest]
    df = pd.concat([r for r in rows if r is not None and len(r)], ignore_index=True)

    # An absent or whitespace-only unit is U_UNKNOWN, with or without a
    # quantity (#1041 / #1118); a recorded unit is kept verbatim even where no
    # quantity is recorded.  This runs BEFORE the index is set because ``u`` is
    # an index level (GH #637, below): a NaN key would be deleted by the first
    # ``groupby(dropna=True)`` downstream (CLAUDE.md, Site I).
    missing_u = (df['u'].isna()
                 | df['u'].astype('string').str.strip().eq('').fillna(False))
    df.loc[missing_u, 'u'] = U_UNKNOWN
    df['u'] = df['u'].astype('string')
    # AG_SEC_3A plot-level inputs carry no native observation coordinate.
    if 'input_obs' not in df.columns:
        df['input_obs'] = unresolved
    df['input_obs'] = df['input_obs'].astype('string').fillna(unresolved)

    df['t'] = t
    labels = df.pop('_crop_label')
    df = df.set_index(index)
    labels.index = df.index
    if not labels.index.is_unique:
        groups = labels.groupby(level=index, dropna=False, sort=False)
        conflicts = groups.nunique(dropna=False).gt(1)
        if conflicts.any():
            raise ValueError(
                f'plot_inputs {t}: legacy crop aggregation conflates distinct '
                f'desired crop identities at {conflicts[conflicts].index[0]!r}; '
                'cannot relabel losslessly (GH #1119)')
        labels = groups.first()
    # ``u`` and ``input_obs`` are part of the GRAIN (GH #637).  Rows recorded
    # in different units, and seed rows of different native crop codes, stay
    # separate rows.  Since the 2026-11-03 ruling a coded seed row is unique
    # by construction (repeats raise above), so it never reaches this reducer.
    # Before the ruling the 6-level key summed lumped codes in one unit and
    # OR'd their flags: 11 / 86 Seed groups in the held 2019-20 / 2020-21
    # sources, 2 + 2 of them two OTHER (SPECIFY) quantities served as one
    # ``Unknown`` row.  What is still summed here (reported quantities; OR the
    # purchased / improved flags) are the ``unresolved_observation`` rows:
    #   * a plot naming the same inorganic-fertilizer product as type 1 and
    #     type 2 (kg + kg), summed by ruling (@ligon, 2026-10-23: the form
    #     asks two slots, read as two applications).  The identical-quantity
    #     pairs are recorded in CONTENTS.org as possible double entry;
    #   * seed records with no integer crop code (none in the held sources).
    # ``min_count=1`` so an all-NA group stays NA (a plain ``sum`` would zero
    # the all-NA Quantity_purchased of fertilizer rows, which record only a
    # purchased VALUE, not a purchased quantity).  ``dropna=False`` keeps the
    # NA-crop (plot-level input) rows.
    #   Unit_purchased -- Quantity_purchased is summed only where every
    # purchased quantity in the group is in ONE recorded purchase unit; a
    # group whose purchase units disagree would be an incommensurable sum,
    # so it is raised, never reduced.  Rows without a recorded purchase unit
    # carry no purchased quantity to add (the unit is asked only when one is
    # recorded), so they do not disagree.
    if not df.index.is_unique:
        def _sum1(s):
            return s.sum(min_count=1)

        def _agreed_unit(s):
            units = s.dropna().unique()
            if len(units) > 1:
                raise ValueError(
                    f"plot_inputs {t}: purchased quantities in different "
                    f"units {sorted(map(str, units))} share one key "
                    f"{s.index[0]!r}; Quantity_purchased cannot be summed")
            return units[0] if len(units) else pd.NA

        # Ledger tanzania-queue-refill-20261109-v2 §5: a repeated key sends
        # every singleton through this branch too. Only singletons can use
        # the grouped numeric result without changing a summation sequence.
        # Restore EVERY multirow group's scalar sum, including all-NA groups;
        # signed cancellation can exceed #905's four-ULP bound otherwise.
        grouped = df.groupby(level=index, dropna=False)
        numeric_columns = ['Quantity', 'Quantity_purchased']
        numeric = grouped[numeric_columns].sum(min_count=1)
        duplicate_rows = df.index.duplicated(keep=False)
        duplicate_sums = (df.loc[duplicate_rows]
                          .groupby(level=index, dropna=False)[numeric_columns]
                          .agg(_sum1))
        numeric.loc[duplicate_sums.index, numeric_columns] = duplicate_sums
        df = grouped.agg({
            'Purchased': 'max',
            'Unit_purchased': _agreed_unit,
            'Improved': 'max',
        })
        df[numeric_columns] = numeric
        df['Unit_purchased'] = df['Unit_purchased'].astype('string')
    df = df[PLOT_INPUTS_COLUMNS]
    # Replace only the crop axis AFTER the unchanged conditional reducer. Do
    # not re-sort or rebuild other level dictionaries (including unused values).
    levels, codes = list(df.index.levels), list(df.index.codes)
    pos = df.index.names.index('crop')
    codes[pos], levels[pos] = pd.factorize(labels.reindex(df.index), sort=True)
    relabelled = pd.MultiIndex(levels=levels, codes=codes, names=df.index.names)
    if not relabelled.is_unique:
        key = relabelled[relabelled.duplicated(keep=False)][0]
        raise ValueError(
            f'plot_inputs {t}: crop relabelling creates colliding output '
            f'identities at {key!r}; cannot reduce again (GH #1119)')
    df.index = relabelled
    return df


# Livestock feature (parity-loop GAP 4).  Item-level herd at the natural grain
# (t, i, animal) -- one row per species/animal-type the household OWNS --
# carrying ONLY reported survey fields.  No TLU, no herd-value total, no
# engaged-in-livestock binary: those are transformations over these rows (the
# WB binary = our ``groupby(['t','i']).size() > 0``).
#
# 'livestock' is in the framework ``_no_v_join`` set, so the grain is (t, i,
# animal) with NO ``v`` cluster level joined.
LIVESTOCK_COLUMNS = ['HeadCount', 'HeadAcquired', 'HeadSold']
# NB: a herd VALUE column is part of the GAP-4 schema "where the source reports
# it", but the Tanzania NPS livestock module (LF_SEC_02) records no current-
# herd valuation -- only purchase value (lf02_08), sale value (lf02_26) and
# loss values, each a transaction value, not a stock value.  So Value is
# omitted here rather than carried all-null (which fails the
# no_all_null_columns sanity check) -- the same discipline crop_production uses
# for the absent planting_month.  A purchase/sale value is recoverable as a
# transformation over HeadAcquired / HeadSold should a valuation be wanted.


# Plausibility ceiling for a 12-month head-count FLOW (bought / sold).  The
# largest legitimate flow observed is ~2500 head (a poultry operation); two
# rows carry an obvious data-entry error where the TSH value was typed into the
# count field (2019-20: HH 0525-001-001 "bought 324000" == its 324000-TSH
# purchase value; 2020-21: HH 3722-001-01 "sold 100000" of its 10 owned
# chickens for 10 TSH).  Clamp flows above 50000 to NaN -- well above any
# plausible smallholder flow, so only the corrupt entries are dropped.  This is
# the same plausibility-clamp discipline plot_features uses for >2500-acre
# parcels (GH #167).
_LIVESTOCK_FLOW_CEILING = 50000


def _livestock_count(series, ceiling=None):
    """Coerce a reported head-count column to nullable Float64 (>=0; negatives
    -> NaN).  When ``ceiling`` is given, values above it (data-entry errors
    where a TSH value landed in the count field) are also set to NaN."""
    v = pd.to_numeric(series, errors='coerce').astype('Float64')
    v = v.where(v >= 0, pd.NA)
    if ceiling is not None:
        v = v.where(v <= ceiling, pd.NA)
    return v


def livestock_for_wave(t, lf, colmap):
    """Build canonical ``livestock`` for one Tanzania NPS wave.

    The livestock roster (LF_SEC_02 in 2019-20 / 2020-21) is at the
    (household, lvstckid) grain -- one row per animal TYPE the household was
    asked about.  We keep ONLY the rows the household actually OWNS
    (``lf02_01`` == 1), so the emitted grain is one row per (household, owned
    species).  Each raw ``lvstckid`` is resolved to a canonical species
    Preferred Label via this wave's column of the ``harmonize_species``
    categorical table; pets (Dogs / Cats / Other -> blank label -> NaN) are
    dropped, mirroring the WB ``drop if inlist(animal, 15, 16)``.

    Reported item-level fields carried (NO aggregation):
      HeadCount    -- currently owned = lf02_04_1 (indigenous) + lf02_04_2
                      (improved/exotic).  Reported current stock.
      HeadAcquired -- bought alive in the past 12 months (lf02_07).  The
                      directly-reported acquisition flow that parallels
                      HeadSold; births (lf02_05) and gifts received (lf02_10)
                      are separate reported flows, NOT summed in here.
      HeadSold     -- sold alive in the past 12 months (lf02_25).

    Parameters
    ----------
    t : str          wave id ('2019-20' or '2020-21'); the ``t`` value.
    lf : pd.DataFrame
        raw LF_SEC_02 frame (convert_categoricals=False, so lvstckid carries
        the integer code).
    colmap : dict with keys
        hhid    -- household id column (sdd_hhid / y5_hhid)
        animal  -- animal-type code column (lvstckid)
        own     -- own-y/n flag           (lf02_01; 1=yes, 2=no)
        owned   -- [indigenous, improved] current-stock columns
                   (['lf02_04_1', 'lf02_04_2'])
        bought  -- head bought alive      (lf02_07)
        sold    -- head sold alive        (lf02_25)
        species_col -- this wave's column name in harmonize_species
                       ('2019-20' / '2020-21')

    Returns
    -------
    pd.DataFrame indexed by (t, i, animal) with columns LIVESTOCK_COLUMNS.
    Emits raw hhid as ``i``; the country-level concatenator applies id_walk.
    """
    c = colmap
    species_map = _plot_harmonized_codes('harmonize_species',
                                         value='Preferred Label')
    # _plot_harmonized_codes keys on the canonical 'Code' column, but the raw
    # lvstckid uses this wave's own code column; for Tanzania the two coincide
    # for every species we keep (1..14) and the divergent pet/other tail maps
    # to NA either way -- but resolve through the wave column to be exact.
    from lsms_library.local_tools import get_categorical_mapping
    raw = get_categorical_mapping(tablename='harmonize_species',
                                  idxvars=c['species_col'],
                                  **{'Preferred Label': 'Preferred Label'})
    species_map = {}
    for k, v in raw.items():
        try:
            k = int(k)
        except (TypeError, ValueError):
            pass
        species_map[k] = (pd.NA if (pd.isna(v) or str(v).strip() in ('', '---'))
                          else str(v).strip())

    out = pd.DataFrame(index=lf.index)
    out['i'] = lf[c['hhid']].apply(format_id)
    out['animal'] = _map_plot_codes(lf[c['animal']], species_map)

    owned = lf[c['owned']].apply(pd.to_numeric, errors='coerce')
    head = owned.sum(axis=1, min_count=1).astype('Float64')
    out['HeadCount'] = head.where((head >= 0) & (head <= _LIVESTOCK_FLOW_CEILING),
                                  pd.NA)
    out['HeadAcquired'] = _livestock_count(lf[c['bought']],
                                           ceiling=_LIVESTOCK_FLOW_CEILING)
    out['HeadSold'] = _livestock_count(lf[c['sold']],
                                       ceiling=_LIVESTOCK_FLOW_CEILING)

    own = pd.to_numeric(lf[c['own']], errors='coerce')

    # Keep only OWNED rows (own-flag == yes) with a resolvable species label.
    out = out[(own == 1) & out['animal'].notna()].copy()

    out['t'] = t
    out = out.set_index(['t', 'i', 'animal'])
    # Guard against a duplicated (t,i,animal): sum reported head counts.
    if not out.index.is_unique:
        out = (out.groupby(level=['t', 'i', 'animal'])[LIVESTOCK_COLUMNS]
               .sum(min_count=1))
    out = out[LIVESTOCK_COLUMNS]
    return out


# ---------------------------------------------------------------------------
# Labor features (parity-loop GAP 3).  TWO distinct natural grains:
#
#   plot_labor        (t, i, plot_id, source)  -- plot-level person-days of
#                     labor by source {family, hired}, from AG_SEC_3A, joins
#                     crop_production / plot_inputs on (t, i, plot_id).
#   people_last7days  (t, i, pid)              -- per-INDIVIDUAL 7-day activity
#                     dummies / hours / wage-work industry, from HH_SEC_E1.
#
# Both store REPORTED person-level/plot-level fields ONLY.  The WB aggregate
# constructs (total_labor_days / total_family_labor_days /
# total_hired_labor_days = sums over plot_labor by source; hired_labor_value =
# median-wage valuation over the hired rows) are TRANSFORMATIONS over these
# rows, NEVER stored here.
# ---------------------------------------------------------------------------

# plot_labor at the natural grain (t, i, plot_id, source) -- one row per
# (plot, source) -- carrying REPORTED person-days and (hired only) reported
# cash wage.  source in {family, hired}; the GAP-3 schema also allows
# {other/exchange} cross-country, but the NPS-SDD / Y5 AG_SEC_3A instrument
# records no free / exchange labor block, so no 'other' rows arise for Tanzania
# (we do not fabricate them).
PLOT_LABOR_COLUMNS = ['PersonDays', 'Wage']

# Plausibility ceiling for a per-(plot, gender, task) person-day cell.  A
# single farm task in one season cannot legitimately absorb hundreds of
# person-days from one gender group; values this large are data-entry errors
# where a TSH wage amount was typed into a day field (2020-21 ag3a_74_1c reaches
# 450000, ~0.7% of hired-labor plots carry such a corrupt cell).  Clamp cells
# above 730 (two person-years) to NaN -- well above any plausible single-task
# smallholder figure, so only the corrupt entries drop.  Same plausibility-clamp
# discipline livestock / plot_features already use (GH #167).
_PLOT_LABOR_DAY_CEILING = 730


def _clamp_days(series):
    """Coerce a reported person-day column to nullable Float64 (>=0; negatives
    and values above the plausibility ceiling -> NaN)."""
    v = pd.to_numeric(series, errors='coerce').astype('Float64')
    return v.where((v >= 0) & (v <= _PLOT_LABOR_DAY_CEILING), pd.NA)


def plot_labor_for_wave(t, sec3a, colmap):
    """Build canonical ``plot_labor`` for one Tanzania NPS wave from AG_SEC_3A.

    Item-level plot labor at grain (t, i, plot_id, source), source in
    {family, hired}:

      HIRED -- gated by ag3a_73 (did you hire labor? 1=yes/2=no).  PersonDays =
        Sum over the three farm tasks (Land Prep / Weeding / Harvest, blocks
        1/2/3) of the per-gender day cells ag3a_74_{1,2,3}{a,b,c} (woman / man /
        child).  Wage = Sum over tasks of the cash paid ag3a_74_{1,2,3}d [TSH].
        Reported days win over the gate (GH #2115, ruling A1 (c),
        ``labor_days.gate_days``): ag3a_73==2 fills PersonDays 0, keyed
        ``::plot_labor::gate-zero``, only where every day cell is blank
        (before the clamp), and fills a blank Wage 0 on those rows; a No
        followed by a positive day count is served at the reported sum, keyed
        ``::plot_labor::gate-overruled``, with its Wage as reported.

      FAMILY -- the household members' own reported days on the plot.  The
        questionnaire records per-member DAYS for each of the three tasks
        (ag3a_72c_* prep / ag3a_72g_* weeding / ag3a_72k_* harvest);
        PersonDays = the rowtotal over all member slots and tasks.  2020-21
        (Y5) carries the day slots in ag_sec_3a itself; in 2019-20 (NPS-SDD)
        AG_SEC_3A holds only the WORKER ROSTER IDs per task (ag3a_72b/f/j_*),
        and the wave script merges the day slots from AG_SEC_3A_time (GH
        #2003).  The roster IDs are never summed as days (the WB NPS5.do
        rowtotals them, which we deliberately do NOT reproduce).  Wage is NaN
        for family rows.  Each task has a gate (ag3a_72a prep / ag3a_72e
        weeding / ag3a_72i harvest: did any household member work on it?
        1 Yes / 2 No).  A plot whose three gates all say No and whose day
        slots are all blank is a family 0, keyed ``::plot_labor::gate-zero``
        (GH #2115, ruling Q5, 2026-12-20); all three No beside a positive
        slot would be served the reported days, keyed
        ``::plot_labor::gate-overruled`` (none held).  Any other plot with
        every slot blank has no family row.  A frame with family day slots
        must carry all three gates: one without any of them, or with some but
        not all, is refused, as is a gate answer (family or hire) that does
        not read as a code -- either would otherwise drop the gate zeros
        without a word (review of PR 2200, F1).

      ``Derivation`` carries the registry key of each construction (GH #2115,
      #2142; ``lsms_library/derivations.yml``): every served hired and family
      ``PersonDays`` is a sum over day cells (``::plot_labor::member-day-sum``,
      ruling U3), and a hired or family row may also carry a gate key.

    Parameters
    ----------
    t : str            wave id ('2019-20' or '2020-21').
    sec3a : pd.DataFrame   raw AG_SEC_3A (convert_categoricals=False).
    colmap : dict with keys hhid, plot (the id columns: sdd_hhid/plotnum for
        2019-20, y5_hhid/plot_id for 2020-21).

    Returns
    -------
    pd.DataFrame indexed by (t, i, plot_id, source) with columns
    PLOT_LABOR_COLUMNS (PersonDays, Wage) and Derivation.
    """
    def _gate_codes(col):
        # A yes / no gate as its codes (1 Yes / 2 No), blank as NA.  A
        # non-blank answer that is not a number (a frame read with its value
        # labels) is refused: coerced to NA it would read as unanswered and
        # the rows the gate decides would change or vanish silently (review
        # of PR 2200, F1).  Every held answer to the four gates is 1, 2 or
        # blank.
        answers = sec3a[col]
        codes = pd.to_numeric(answers, errors='coerce')
        unreadable = answers.notna() & codes.isna()
        if unreadable.any():
            raise ValueError(
                f'plot_labor {t}: {int(unreadable.sum())} answer(s) to {col} '
                f'are not codes (e.g. {answers[unreadable].iloc[0]!r}); read '
                f'the file with convert_categoricals=False')
        return codes

    c = colmap
    hh = sec3a[c['hhid']].apply(format_id)
    plot = sec3a[c['plot']].apply(format_id)

    rows = []

    # --- HIRED labor (ag3a_73 / ag3a_74_*) ------------------------------
    hire_yn = _gate_codes('ag3a_73')
    day_cols = [f'ag3a_74_{task}{g}'
                for task in (1, 2, 3) for g in ('a', 'b', 'c')]
    wage_cols = [f'ag3a_74_{task}d' for task in (1, 2, 3)]
    hired_days, gate_zero, overruled = gate_days(
        pd.concat([_clamp_days(sec3a[col]) for col in day_cols], axis=1),
        hire_yn == 2, raw=sec3a[day_cols])
    hired_wage = pd.concat(
        [pd.to_numeric(sec3a[col], errors='coerce').astype('Float64')
         for col in wage_cols],
        axis=1).sum(axis=1, min_count=1)
    # A No over blank day cells: the household hired no labor, 0 days and,
    # where no wage is recorded, 0 wage.  Reported days and wages win.
    hired_wage = hired_wage.mask(gate_zero & hired_wage.isna(), 0)
    hired = pd.DataFrame({
        'i': hh.values, 'plot_id': plot.values, 'source': 'hired',
        'PersonDays': hired_days.values, 'Wage': hired_wage.values,
        # Nine day cells (3 tasks x woman / man / child): a member-day sum
        # (GH #2142, ruling U3) wherever a day count is served.
        'Derivation': derivation_keys(hired_days.notna(), summed=True,
                                      gate_zero=gate_zero,
                                      overruled=overruled).values,
    })
    # Keep a hired row only where the hire question was answered.
    hired = hired[hire_yn.notna().values]
    rows.append(hired)

    # --- FAMILY labor -- DAYS only where the wave records them -----------
    # 2020-21: ag3a_72c_* (prep) + ag3a_72g_* (weeding) + ag3a_72k_* (harvest).
    fam_day_prefixes = ['ag3a_72c_', 'ag3a_72g_', 'ag3a_72k_']
    fam_day_cols = [col for col in sec3a.columns
                    if any(col.startswith(p) and col[len(p):].isdigit()
                           for p in fam_day_prefixes)]
    if fam_day_cols:
        task_gates = ['ag3a_72a', 'ag3a_72e', 'ag3a_72i']
        missing = [g for g in task_gates if g not in sec3a.columns]
        if missing:
            # Review of PR 2200, F1: a frame with none of the three used to
            # apply no gate, and ruling Q5's zeros vanished without a word.
            raise KeyError(f'plot_labor {t}: family day slots without the '
                           f'family task gates {missing}')
        # Ruling Q5 (GH #2115, 2026-12-20): the family gate is all three
        # tasks answered No; a missing answer is not No.
        all_no = np.ones(len(sec3a), dtype=bool)
        for gate in task_gates:
            all_no &= _gate_codes(gate).eq(2) \
                .fillna(False).to_numpy(dtype=bool)
        fam_days, fam_gate_zero, fam_overruled = gate_days(
            pd.concat([_clamp_days(sec3a[col]) for col in fam_day_cols], axis=1),
            all_no, raw=sec3a[fam_day_cols])
        family = pd.DataFrame({
            'i': hh.values, 'plot_id': plot.values, 'source': 'family',
            'PersonDays': fam_days.values,
            'Wage': pd.array([pd.NA] * len(sec3a), dtype='Float64'),
            'Derivation': derivation_keys(fam_days.notna(), summed=True,
                                          gate_zero=fam_gate_zero,
                                          overruled=fam_overruled).values,
        })
        # Keep a family row only where a day total is reported (>=0) or the
        # three task gates imply 0.
        family = family[fam_days.notna().values]
        rows.append(family)
    # else: a frame without family day slots yields no family rows (2019-20's
    # AG_SEC_3A alone; its wave script merges them from the time file).

    df = pd.concat([r for r in rows if r is not None and len(r)],
                   ignore_index=True)
    df['t'] = t
    df = df.set_index(['t', 'i', 'plot_id', 'source'])
    # Collapse the rare duplicate (t,i,plot_id,source): sum reported days,
    # sum reported wage (min_count=1 keeps an all-NA group NA).
    if not df.index.is_unique:
        def _sum1(s):
            return s.sum(min_count=1)
        # Ledger 905-tanzania-labor-singletons-20261109 §5: only singleton
        # keys may use grouped numeric sums. Restore EVERY multirow group's
        # original scalar sequence, including all-NA and signed wage groups.
        # A full substitution can exceed #905's unchanged four-ULP bound.
        grouped = df.groupby(level=['t', 'i', 'plot_id', 'source'])
        numeric = grouped[PLOT_LABOR_COLUMNS].sum(min_count=1)
        duplicate_rows = df.index.duplicated(keep=False)
        duplicate_sums = df.loc[duplicate_rows].groupby(
            level=['t', 'i', 'plot_id', 'source']).agg({
            'PersonDays': _sum1, 'Wage': _sum1,
        })
        numeric.loc[duplicate_sums.index, PLOT_LABOR_COLUMNS] = duplicate_sums
        # A summed row's provenance is the union of its rows' keys.
        numeric['Derivation'] = grouped['Derivation'].agg(union_keys).astype('string')
        df = numeric
    df = df[PLOT_LABOR_COLUMNS + ['Derivation']]
    return df


# The files each built wave's plot_labor reads: (files, hhid, plot).
_PLOT_LABOR_INPUT_FILES = {
    '2019-20': (('AG_SEC_3A.dta', 'AG_SEC_3A_time.dta'), 'sdd_hhid', 'plotnum'),
    '2020-21': (('ag_sec_3a.dta',), 'y5_hhid', 'plot_id'),
}


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Tanzania (GH #2115, #2142).

    One row per AG_SEC_3A plot row of each built wave (or of *wave*), indexed
    ``(t, i, plot_id)`` with the raw household id (``derivation_inputs`` walks
    it through ``updated_ids``) and the within-household plot number, as the
    served rows are keyed.  Columns, by their original names: the hire gate
    ``ag3a_73``, the hired day and wage cells ``ag3a_74_{1,2,3}{a,b,c,d}``,
    the family task gates ``ag3a_72a`` / ``ag3a_72e`` / ``ag3a_72i`` (ruling
    Q5), and the family day slots ``ag3a_72{c,g,k}_*`` (2019-20's from
    AG_SEC_3A_time, merged one-to-one on the plot as the wave script does).
    Values are as read, before the 730-day clamp.

    Then each day cell again as it is summed, ``<name>_clamped``: blank below
    0 or above 730 (:func:`_clamp_days`).  ``member_day_sum`` of a source's
    ``_clamped`` cells, and ``gate_days`` of them with the as-read cells as
    ``raw``, give the served ``PersonDays`` (review of PR 2200, F2: 2020-21
    holds 10 hired cells above 730, on 9 plots).  The as-read columns stay
    under the original names, so a user can re-derive under another ceiling.
    """
    from lsms_library.paths import countries_root
    named = (['ag3a_73'] + [f'ag3a_74_{task}{g}' for task in (1, 2, 3) for g in 'abcd']
             + ['ag3a_72a', 'ag3a_72e', 'ag3a_72i'])
    family_slot = re.compile(r'ag3a_72[cgk]_\d+')
    frames = []
    for t, (files, hhid, plot) in _PLOT_LABOR_INPUT_FILES.items():
        if wave is not None and str(wave) != t:
            continue
        data = countries_root() / 'Tanzania' / t / 'Data'
        sec = get_dataframe(str(data / files[0]), convert_categoricals=False)
        sec = sec.assign(_hh=sec[hhid].apply(format_id), _plot=sec[plot].apply(format_id))
        if len(files) > 1:
            time = get_dataframe(str(data / files[1]), convert_categoricals=False)
            slots = [c for c in time.columns if family_slot.fullmatch(c)]
            time = time.assign(_hh=time[hhid].apply(format_id), _plot=time[plot].apply(format_id))
            sec = sec.merge(time[['_hh', '_plot'] + slots], on=['_hh', '_plot'],
                            how='left', validate='one_to_one')
        slots = [c for c in sec.columns if family_slot.fullmatch(c)]
        cells = [c for c in named if re.fullmatch(r'ag3a_74_[123][abc]', c)] + slots
        out = pd.concat([sec[named + slots],
                         pd.DataFrame({f'{c}_clamped': _clamp_days(sec[c]) for c in cells},
                                      index=sec.index)], axis=1)
        out.insert(0, 'plot_id', sec['_plot'].to_numpy())
        out.insert(0, 'i', sec['_hh'].to_numpy())
        out.insert(0, 't', t)
        frames.append(out.set_index(['t', 'i', 'plot_id']))
    if not frames:
        raise KeyError(f'Tanzania plot_labor is built for {sorted(_PLOT_LABOR_INPUT_FILES)}, not {wave!r}')
    return pd.concat(frames)


# people_last7days at the natural grain (t, i, pid) -- one row per INDIVIDUAL,
# carrying the REPORTED 7-day activity dummies / hours / wage-work industry,
# mirroring Uganda's (the one country that already has this feature) construct.
# Source HH_SEC_E1, following the NPS5.do labor block (lines 1026-1058) but
# using the LABEL-CORRECT dummy<->hours pairing (the .do swaps farm_hrs/wage_hrs
# relative to its own dummies; we pair each hours item with the activity it
# actually times, per the questionnaire labels).
PEOPLE_LAST7DAYS_COLUMNS = [
    'farm_work', 'SOB_work', 'wage_work',
    'farm_hrs', 'SB_hrs', 'wage_hrs',
    'industry', 'working_age',
]


def _industry_from_isic(sec, isic_col, in_wage_emp):
    """Classify the ISIC-division sector code (hh_e31b_2) into the canonical
    coarse industry label, following the NPS .do ranges.  Only meaningful for
    individuals in wage employment (``in_wage_emp`` True); others -> NA."""
    s = pd.to_numeric(sec[isic_col], errors='coerce')
    ind = pd.Series(pd.NA, index=sec.index, dtype='object')
    ind = ind.mask((s == 1) | (s == 2), 'Agriculture')
    ind = ind.mask(s == 3, 'Fishing')
    ind = ind.mask((s >= 5) & (s <= 9), 'Mining')
    ind = ind.mask((s >= 10) & (s <= 37), 'Manufacturing')
    ind = ind.mask((s >= 41) & (s <= 43), 'Construction')
    ind = ind.mask((s >= 45) & (s <= 4000), 'Services')
    ind = ind.where(in_wage_emp.fillna(False), pd.NA)
    return ind.astype('string')


def people_last7days_for_wave(t, sec, colmap):
    """Build canonical ``people_last7days`` for one Tanzania NPS wave.

    Per-individual 7-day activity at grain (t, i, pid) from HH_SEC_E1:
      farm_work  = hh_e07 (worked in HH agriculture, last 7 days)  1->1 / 2->0
      SOB_work   = hh_e05 (ran an own non-farm business, last 7 days)
      wage_work  = hh_e03 (worked as a wage employee, last 7 days)
      farm_hrs   = hh_e08 (hours in HH ag),  0 if farm_work==0
      SB_hrs     = hh_e06 (hours in own business), 0 if SOB_work==0
      wage_hrs   = hh_e04 (hours in wage work), 0 if wage_work==0
      industry   = coarse ISIC class of the wage job (hh_e31b_2), wage workers
                   only (gated by hh_e28, "is the answer to wage-work Q yes?")
      working_age= hh_e01_1==1 (member is 5 years or above)
    All dummies / hours are set to 0 for members below working age, mirroring
    the WB .do (every activity is zeroed when working_age==0).

    Parameters
    ----------
    t : str            wave id ('2019-20' or '2020-21').
    sec : pd.DataFrame    raw HH_SEC_E1 (convert_categoricals=False).
    colmap : dict with keys hhid, pid (sdd_hhid/sdd_indid for 2019-20,
        y5_hhid/indidy5 for 2020-21).

    Returns
    -------
    pd.DataFrame indexed by (t, i, pid) with columns PEOPLE_LAST7DAYS_COLUMNS.
    """
    c = colmap
    working_age = (pd.to_numeric(sec['hh_e01_1'], errors='coerce') == 1)

    def _dummy(col):
        v = pd.to_numeric(sec[col], errors='coerce').astype('Int64')
        return v.map({1: True, 2: False}).astype('boolean')

    def _hrs(col, work_dummy):
        v = pd.to_numeric(sec[col], errors='coerce').astype('Float64')
        # hours are meaningful only for those who did the activity; set 0 where
        # the activity dummy is False (matching the .do gating).
        return v.where(work_dummy.fillna(False), 0)

    farm_work = _dummy('hh_e07')
    sob_work = _dummy('hh_e05')
    wage_work = _dummy('hh_e03')
    in_wage_emp = (pd.to_numeric(sec['hh_e28'], errors='coerce') == 1)

    out = pd.DataFrame({
        'i': sec[c['hhid']].apply(format_id).values,
        'pid': sec[c['pid']].apply(format_id).values,
        'farm_work': farm_work.values,
        'SOB_work': sob_work.values,
        'wage_work': wage_work.values,
        'farm_hrs': _hrs('hh_e08', farm_work).values,
        'SB_hrs': _hrs('hh_e06', sob_work).values,
        'wage_hrs': _hrs('hh_e04', wage_work).values,
        'industry': _industry_from_isic(sec, 'hh_e31b_2', in_wage_emp).values,
        'working_age': working_age.values,
    })

    # Below working age: zero every activity dummy / hours (the .do convention),
    # but keep the row -- working_age itself stays the truthful flag.
    not_wa = ~out['working_age']
    for col in ('farm_work', 'SOB_work', 'wage_work'):
        out.loc[not_wa, col] = False
    for col in ('farm_hrs', 'SB_hrs', 'wage_hrs'):
        out.loc[not_wa, col] = 0
    out.loc[not_wa, 'industry'] = pd.NA

    out['working_age'] = out['working_age'].astype('boolean')
    out['t'] = t
    out = out.set_index(['t', 'i', 'pid'])
    # GH #637 key-soundness review -- key SOUND, collapse is dead code.  Both
    # callers' HH_SEC_E1 is (hhid, pid)-unique -- 2019-20 (sdd_hhid,
    # sdd_indid): 5,587 rows / 5,587 groups / 0 duplicates; 2020-21 (y5_hhid,
    # indidy5): 23,592 / 23,592 / 0 -- and format_id is injective over each
    # wave's households (1,184 -> 1,184; 4,709 -> 4,709), so .first() is never
    # reached on a cold build of either wave.
    if not out.index.is_unique:
        out = out.groupby(level=['t', 'i', 'pid']).first()
    out = out[PEOPLE_LAST7DAYS_COLUMNS]
    return out


# ===========================================================================
# community_prices (parity-loop GAP C -- OURS-ONLY; maintainer priority)
# ===========================================================================
#
# Item-level community/market prices at the natural grain (t, v, j, u) -- one
# row per (community cluster v, harmonized food item j, native unit u) -- from
# the COMMUNITY price questionnaire (CM_SEC_F / CM_SEC_F_ID), carrying ONLY the
# REPORTED surveyed price.  This is the community-price arm of label
# unification: j is the canonical Preferred Label from harmonize_community_price
# (which REUSES harmonize_food / harmonize_crop Preferred Labels for every
# priced food), so a community_prices row for "Maize (grain)" lines up with the
# food_acquired (consumption) and crop_production (harvest) "Maize (grain)"
# rows.  NO median/mean across clusters, NO community->household imputation:
# those are transformations over these rows, never stored here.
#
# The price observation in CM_SEC_F_ID is "price cm_f063 for a quantity cm_f062
# of native unit cm_f061" at the VILLAGE market (the cluster's local market);
# the district-capital triple (cm_f064/65/66) is a DIFFERENT geographic level
# (the district town), so it is NOT folded into the cluster grain -- the
# village price is the cluster price the feature is about.  Price is normalized
# to the REPORTED unit price = cm_f063 / cm_f062 (currency per ONE native unit
# u): this is the reported price divided through by its own reported quantity
# basis -- NOT a cross-row aggregation.  Rows with Price <= 0 or Quantity <= 0
# are the questionnaire's "item not available / not priced" sentinels (price
# and quantity both 0) and are dropped as non-observations.
#
# v == the community questionnaire's own cluster id (interview__key).  IMPORTANT
# DATA LIMITATION (issue #113; full diagnosis + match rates in CONTENTS.org,
# "Why the community-price <-> household link cannot be made cleanly"): the NPS
# community instrument and the household instrument use INCOMPATIBLE cluster
# coding -- v == interview__key is a per-INTERVIEW token (NOT a cluster id) with
# ZERO overlap with sample().v (clusterid / y5_cluster).  The only shared
# geography is the national admin tuple (community id_01..id_05 vs household
# t0_region/district/ward); but it is many-to-many with the survey cluster even
# within the household file (tracking design), so the best-case match is 38/99
# communities -> a unique cluster in 2019-20, and for 2020-21 the district
# numbering is irreconcilable (region+district+ward match == 0/488).  So
# community_prices.v is the community cluster's NATIVE id and does NOT intersect
# sample().v; a community->household price join is at best a REGION-level
# fallback TRANSFORMATION (the documented #113 use), deliberately NOT baked into
# this item-level feature.  Because the grain carries no
# household i, the framework's _join_v_from_sample never fires (it requires an
# i level), so v is left exactly as emitted -- no _no_v_join entry is needed.

# Native community-price unit CODE (cm_f061, raw Stata integer; the decoded
# label is KILOGRAMS/GRAMS/LITRES/MILLILITRES/PIECES, upper- or lower-cased by
# wave) -> canonical Preferred Label, matching the country `u` categorical table
# (Kg / Gram / Litre / Millilitre / Piece).  The 1..5 code space is identical
# across both buildable waves.  Resolved in-script so the emitted u is already
# canonical; the `u` table additionally carries the decoded-text variants so
# the label axis is documented and the framework auto-map is an idempotent
# no-op.
_COMMUNITY_PRICE_UNIT_LABELS = {
    1: 'Kg', 2: 'Gram', 3: 'Litre', 4: 'Millilitre', 5: 'Piece',
}

COMMUNITY_PRICES_COLUMNS = ['Price', 'Description']


def _community_price_codes(tablename='harmonize_community_price'):
    """{int community-price item code -> canonical Preferred Label} from
    Tanzania/_/categorical_mapping.org (Code -> Preferred Label).  Reuses the
    harmonize_food Preferred Labels for every priced food so community_prices.j
    joins food_acquired.j / crop_production.j; codes with a blank Preferred
    Label collapse to pd.NA (none today -- all 52 codes carry a label)."""
    return _plot_harmonized_codes(tablename)


def community_prices_for_wave(t, idf, colmap, item_labels=None):
    """Build canonical ``community_prices`` for one Tanzania NPS wave.

    Parameters
    ----------
    t : str          wave id ('2019-20' or '2020-21'); the ``t`` value.
    idf : pd.DataFrame
        raw CM_SEC_F_ID frame (convert_categoricals=False, so item_id carries
        the integer community-price item code 1..52).
    colmap : dict with keys
        cluster -- community cluster id column (interview__key) -> v
        item    -- community-price item code column (item_id)
        unit    -- native unit column          (cm_f061)
        qty     -- reported quantity basis      (cm_f062)
        price   -- reported price for that qty  (cm_f063)
    item_labels : pd.Series, optional
        the same file's ``item_id`` VALUE LABELS (convert_categoricals=True),
        row-aligned with ``idf``; served as ``Description``.

    Returns
    -------
    pd.DataFrame indexed by (t, v, j, u, variety) with columns
    COMMUNITY_PRICES_COLUMNS (``Price`` -- reported unit price, currency per
    one native unit u; ``Description`` -- the questionnaire's own item label).
    ``variety`` is the SOURCE community-price item code (GH #840).
    """
    c = colmap
    code_map = _community_price_codes()

    price = pd.to_numeric(idf[c['price']], errors='coerce').astype('Float64')
    qty = pd.to_numeric(idf[c['qty']], errors='coerce').astype('Float64')
    code = pd.to_numeric(idf[c['item']], errors='coerce').astype('Int64')

    unit_code = pd.to_numeric(idf[c['unit']], errors='coerce').astype('Int64')

    if item_labels is None:
        description = pd.Series(pd.NA, index=idf.index, dtype='string')
    else:
        if len(item_labels) != len(idf):
            raise ValueError("community_prices_for_wave: item_labels is not "
                             "row-aligned with idf")
        description = pd.Series(item_labels.values, index=idf.index).astype('string').str.strip()

    out = pd.DataFrame({
        'v': idf[c['cluster']].astype('string').str.strip(),
        'j': code.map(code_map).astype('string'),
        # Native unit CODE -> canonical Preferred Label.
        'u': unit_code.map(_COMMUNITY_PRICE_UNIT_LABELS).astype('string'),
        # The SOURCE item code, as a string (GH #840): finer than j, which
        # deliberately lumps codes (6 MILLET + 7 SORGHUM -> "Millet & Sorghum
        # (grain)").
        'variety': code.astype('string'),
        'Description': description,
        'Price': price,
        '_qty': qty,
    })

    # Keep only genuine reported prices: a positive price for a positive
    # quantity basis with a resolved item and unit.  Price<=0 & qty<=0 are the
    # "item not available / not priced" questionnaire sentinels.
    out = out[(out['Price'] > 0) & (out['_qty'] > 0)
              & out['v'].notna() & out['j'].notna() & out['u'].notna()].copy()

    # REPORTED unit price = price / quantity basis (currency per one native
    # unit u).  This divides the reported price through by its own reported
    # quantity -- not a cross-row aggregation.
    out['Price'] = (out['Price'] / out['_qty']).astype('Float64')
    out = out.drop(columns=['_qty'])

    out['t'] = t

    # GH #840 -- NO ROW IS SELECTED.  ~10% of (t, v, j, u) tuples carry more
    # than one SOURCE ITEM CODE that the shared label deliberately MERGES (e.g.
    # MILLET (GRAIN) + SORGHUM (GRAIN) -> the one harmonize_food label "Millet &
    # Sorghum (grain)", exactly as food_acquired lumps them).  The GH #637
    # key-soundness review measured it: of 261 colliding (t, v, j, u) groups in
    # 2019-20 and 1,281 in 2020-21, every one spans more than one source code
    # and ZERO repeat a code -- the survey never prices the same item twice in
    # a cluster -- while 243 / 1,149 of them hold more than one distinct price
    # (cluster 01-06-47-85, 2020-21, "Millet & Sorghum (grain)" per Kg at both
    # 2,000 and 16,000 TSh).  Until #840 a groupby-first collapse kept one
    # and dropped the other.  That review concluded "no additional index level
    # is available that would not break the shared `j` vocabulary"; the
    # `variety` level is that level, and it leaves `j` untouched -- the code is
    # finer than j, so (t, v, j, u, variety) is unique and j still joins
    # food_acquired / crop_production.  Ruling: @ligon, 2026-10-18 (#840).
    dup = out.duplicated(['t', 'v', 'j', 'u', 'variety'], keep=False)
    assert not dup.any(), (
        f"community_prices {t}: {int(dup.sum())} rows share a "
        "(t, v, j, u, variety) key -- the survey prices an item once per "
        "cluster, so this is a broken key, not a cell to select from (GH #840)")

    # community_prices is a CLUSTER table -- there is no household i.  But the
    # framework's local_tools.map_index() (run on EVERY read path) swaps
    # j -> i whenever a `j` index level is present and an `i` level is NOT.
    # Carry a redundant `i` level (set equal to the cluster v) positioned
    # BEFORE `j`: map_index then does NOT swap, and the framework's
    # _normalize_dataframe_index drops the undeclared `i` level, leaving the
    # declared grain.  v already in the index means _join_v_from_sample is
    # skipped; the spurious i==v never reaches the API.  (Same
    # framework-compatibility shim Malawi/Ethiopia/Mali community_prices use --
    # see Malawi assemble_community_prices.)
    out['i'] = out['v']
    out = out.set_index(['t', 'v', 'i', 'j', 'u', 'variety']).sort_index()

    out = out[COMMUNITY_PRICES_COLUMNS]
    return out


COMMUNITY_CLUSTER_XWALK_COLUMNS = ['cluster', 'region', 'match', 'n_candidates']

# Date half-window (days) for disambiguating match keys that hold >1 survey
# cluster.  2019-20 leans on this (its key is only (region, ward)): the sparse
# Extended Panel tolerates a wider window (positive control 59%->82%).  2020-21
# resolves mostly deterministically from the baked-in (region, ward, EA, seq)
# codes, so the window only breaks the rare residual collision -- kept narrow
# since the dense Refresh Panel re-ambiguates if widened.  See the window sweep
# in Tanzania/_/CONTENTS.org (#113).
_XWALK_WINDOW_DAYS = {'2019-20': 14, '2020-21': 7}

_XWALK_START_FORMAT = '%Y-%m-%dT%H:%M:%S'
# Formatted pandas parsing can carry a second of 60 into the next minute.
# Require an ordinary civil clock before supplying date evidence.
_XWALK_COMMUNITY_START_TEXT = re.compile(
    r'[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]')


def _int_code(series):
    """Admin code as a NaN-safe integer (drops the leading-zero / float-string
    ambiguity that makes ``id_01==2`` fail to match ``y5_cluster`` RR ``'02'``)."""
    return pd.to_numeric(series, errors='coerce').astype('Int64')


def _parse_xwalk_start(series):
    return pd.to_datetime(series, format=_XWALK_START_FORMAT, errors='coerce')


def _xwalk_household_dates(series):
    """Admit the own hh_a18 clock without inferring a format from row order."""
    if pd.api.types.is_datetime64_any_dtype(series.dtype):
        return series
    # Same trim and explicit format as both public interview_date YAML specs.
    # This is optional matching evidence, not a public date parse/report.
    normalized = series.map(
        lambda x: x if isinstance(x, (date, np.datetime64)) else str(x).strip(),
        na_action='ignore',
    )
    return _parse_xwalk_start(normalized)


def _xwalk_community_dates(series):
    """Admit the held cm_start text or an already decoded clock."""
    if pd.api.types.is_datetime64_any_dtype(series.dtype):
        return series

    def admit(value):
        if isinstance(value, (date, np.datetime64)):
            return value
        if isinstance(value, str) and _XWALK_COMMUNITY_START_TEXT.fullmatch(value):
            return value
        return pd.NaT

    return _parse_xwalk_start(series.map(admit, na_action='ignore'))


def link_community_to_cluster(t, cm_a, hh_a, window_days=None):
    """Crosswalk a Tanzania NPS community-price cluster to the household survey
    cluster (== ``sample().v``), issue #113.

    The community price instrument carries no survey-cluster id, its GPS is
    redacted, and the Survey-Solutions interviewer/team id is stripped, so the
    only geography shared with the household frame is the national admin tuple.
    The match is wave-specific:

    * **2020-21** -- the survey cluster id is BAKED INTO the community admin
      codes.  With ``y5_cluster = RR-DD-WWW-EE-CCC``, the tuple
      ``(RR, WWW, EE, CCC)`` equals the community ``(id_01, id_03, id_04,
      id_05)`` (region, ward, EA, cluster-seq) on 99-100% of the geo-unique
      wards, so we reconstruct the cluster *deterministically* from those four
      codes (455/488 unique, all real ``sample().v``), dropping only the
      within-region district ``DD`` -- the one field whose community (national
      code) and household (within-region index) encodings are incompatible
      (``(region, district, ward)`` matches 0/488).

    * **2019-20** -- ``clusterid`` uses an internal numbering that does not line
      up with the national admin codes below the ward, so the finest reliable
      key is ``(region, ward)``; wards holding >1 cluster are split by
      interview-date overlap (the community ``cm_start`` falls inside the
      candidate cluster's household ``hh_a18`` window, because one field team
      runs the community interview and that cluster's households in one visit
      -- validated 99% (2020-21) / 79% (2019-20) on geo-unique wards).

    The date lever is also the residual disambiguator for any wave whose match
    key still leaves >1 candidate.

    Parameters
    ----------
    t : str
        Wave id, ``'2019-20'`` or ``'2020-21'`` (the only waves with a
        community questionnaire).  Selects the household cluster encoding:
        2019-20 = ``clusterid`` + ``t0_region`` / ``t0_ward_code``; 2020-21 =
        ``y5_cluster`` (``RR-DD-WWW-EE-CCC``, admin embedded).
    cm_a, hh_a : pd.DataFrame
        Raw ``CM_SEC_A`` (community cover) and ``HH_SEC_A`` (household cover),
        loaded with ``convert_categoricals=False``.
    window_days : int, optional
        Date half-window in days; defaults to ``_XWALK_WINDOW_DAYS[t]``.

    Returns
    -------
    pd.DataFrame indexed by ``(t, v)`` (``v`` = community ``interview__key``,
    matching ``community_prices.v``) with columns
    ``COMMUNITY_CLUSTER_XWALK_COLUMNS``:
      ``cluster``      -- resolved survey cluster id (== ``sample().v``) where a
                          unique match exists, else <NA>;
      ``region``       -- region code (always present; the region-level
                          fallback key for the #113 quantity/price fallback);
      ``match``        -- ``'cluster'`` (unique) or ``'region'`` (ambiguous or
                          no surviving household in the ward -> region fallback);
      ``n_candidates`` -- # survey clusters sharing the community's match key
                          (2020-21: region/ward/EA/seq; 2019-20: region/ward).
                          0 = no household at that key, 1 = uniquely resolved,
                          >1 = date-disambiguated or fell back to region.

    This is a deliberately lossy, confidence-tagged crosswalk, NOT a clean key
    join (see Tanzania/_/CONTENTS.org #113); it is materialised separately so
    ``community_prices.v`` stays the native ``interview__key`` and the residual
    falls back to region.
    """
    if t not in ('2019-20', '2020-21'):
        raise ValueError(f"community_cluster_xwalk: unsupported wave {t!r}")
    if window_days is None:
        window_days = _XWALK_WINDOW_DAYS.get(t, 10)

    # --- household side: survey cluster id + match key + interview date ---
    if t == '2019-20':
        # 2019-20's clusterid uses an internal numbering that does NOT line up
        # with the national admin codes below the ward, so the finest reliable
        # key is (region, ward); wards holding >1 cluster fall to the date lever.
        h = hh_a[hh_a['clusterid'].notna()].copy()
        h['k_region'] = _int_code(h['t0_region'])
        h['k_ward'] = _int_code(h['t0_ward_code'])
        h['clu'] = h['clusterid'].apply(format_id)           # int -> '11014002'
        keycols = ['k_region', 'k_ward']
        cm_src = {'k_region': 'id_01', 'k_ward': 'id_03'}
    else:  # 2020-21
        # The survey cluster id is BAKED INTO the community admin codes: with
        # y5_cluster = RR-DD-WWW-EE-CCC, the tuple (RR, WWW, EE, CCC) equals the
        # community (id_01, id_03, id_04, id_05) on 99-100% of the geo-unique
        # wards (verified, issue #113).  So we reconstruct the cluster directly
        # from (region, ward, EA, cluster-seq) -- deterministic, no date needed
        # -- dropping only the within-region district DD, the one field whose
        # community (national code) and household (within-region index)
        # encodings are incompatible.  Date only breaks the rare residual
        # (RR, WWW, EE, CCC) collision across DD.
        y5 = hh_a['y5_cluster'].astype('string').str.strip()
        keep = y5.str.match(r'^\d\d-\d\d-\d\d\d-\d\d-\d\d\d$').fillna(False)
        h = hh_a[keep].copy()
        parts = y5[keep].str.split('-', expand=True)
        h['k_region'] = _int_code(parts[0])
        h['k_ward'] = _int_code(parts[2])
        h['k_ea'] = _int_code(parts[3])
        h['k_seq'] = _int_code(parts[4])
        h['clu'] = y5[keep]                                  # full y5_cluster == sample().v
        keycols = ['k_region', 'k_ward', 'k_ea', 'k_seq']
        cm_src = {'k_region': 'id_01', 'k_ward': 'id_03',
                  'k_ea': 'id_04', 'k_seq': 'id_05'}
    h['date'] = _xwalk_household_dates(h['hh_a18'])

    hk = h.dropna(subset=keycols + ['clu']).copy()
    for k in keycols:
        hk[k] = hk[k].astype('int64')                        # plain-int keys
    cand = hk.groupby(keycols)['clu'].agg(lambda s: sorted(set(s))).to_dict()
    win = h.dropna(subset=['date', 'clu']).groupby('clu')['date'].agg(['min', 'max'])

    # --- community side ---
    cm = cm_a.copy()
    for k, src in cm_src.items():
        cm[k] = _int_code(cm[src])
    cm['date'] = _xwalk_community_dates(cm['cm_start'])
    cm['v'] = cm['interview__key'].astype('string').str.strip()

    span = pd.Timedelta(days=window_days)
    cols = keycols + ['v', 'date']
    rows = []
    for vals in zip(*[cm[c] for c in cols]):
        rec = dict(zip(cols, vals))
        v = rec['v']
        if pd.isna(v):
            continue
        key = tuple(rec[k] for k in keycols)
        clusters = (cand.get(tuple(int(x) for x in key), [])
                    if all(pd.notna(x) for x in key) else [])
        d = rec['date']
        resolved = pd.NA
        if len(clusters) == 1:
            resolved = clusters[0]
        elif len(clusters) > 1 and pd.notna(d):
            hits = [c for c in clusters
                    if c in win.index
                    and win.loc[c, 'min'] - span <= d <= win.loc[c, 'max'] + span]
            if len(hits) == 1:
                resolved = hits[0]
        r = rec['k_region']
        rows.append({
            't': t,
            'v': v,
            'cluster': resolved,
            'region': str(int(r)) if pd.notna(r) else pd.NA,
            'match': 'cluster' if pd.notna(resolved) else 'region',
            'n_candidates': len(clusters),
        })

    out = pd.DataFrame(rows)
    out['cluster'] = out['cluster'].astype('string')
    out['region'] = out['region'].astype('string')
    out['match'] = out['match'].astype('string')
    out['n_candidates'] = out['n_candidates'].astype('Int64')
    out = out.drop_duplicates(['t', 'v']).set_index(['t', 'v'])
    return out[COMMUNITY_CLUSTER_XWALK_COLUMNS]
