
import os
import re
import pandas as pd
import numpy as np
from lsms_library.labor_days import (MEMBER_DAY_SUM, WEEKS_TIMES_DAYS, WORKERS_TIMES_DAYS,
                                     line_keys, nobody_worked)

if __name__ == '__main__':
    import sys
    sys.path.append('../../_')
    sys.path.append('../../../_')
    from local_tools import format_id
else:
    from lsms_library.local_tools import format_id

Waves = {'2010-11': (),
         '2012-13': (),
         '2015-16': (),
         '2018-19': (),
         '2023-24': ()}

waves = ['2010Q3', '2011Q1', '2012Q3', '2013Q1', '2015Q3', '2016Q1', '2018Q3', '2019Q1', '2023Q3', '2024Q1']

wave_folder_map = {
    '2010Q3': '2010-11',
    '2011Q1': '2010-11',
    '2012Q3': '2012-13',
    '2013Q1': '2012-13',
    '2015Q3': '2015-16',
    '2016Q1': '2015-16',
    '2018Q3': '2018-19',
    '2019Q1': '2018-19',
    '2023Q3': '2023-24',
    '2024Q1': '2023-24',
}


# =====================================================================
# Cluster identity `v`  (GH #323)
# =====================================================================
# `ea` ALONE IS NOT A CLUSTER ID.  In the GHS-Panel it is a serial number
# unique only *within* an LGA, so the same `ea` value recurs in different
# LGAs and states.  Wave 1 is the proof: the design is 500 EAs x 10
# households = 5,000 households, but
#
#     nunique(ea)                = 411      <- 89 real EAs conflated away
#     nunique(state, lga, ea)    = 500      <- the design, recovered
#
# and the household geovariables confirm it independently: lat/lon is
# constant within all 500 (state, lga, ea) groups (0 groups span >1
# coordinate) but VARIES inside 76 of the 411 bare `ea` codes.  Keying on
# `ea` therefore MERGES DISTINCT CLUSTERS, and the household->cluster
# collapse in cluster_features then stamps one arbitrary EA's
# Region/District/Rural onto every household in the merged group:
# 890/5000 households got the wrong District in W1 alone (17.8%), rising
# to 1283/5263 (24.4%) by W4.  That is a class-1 SILENTLY-WRONG defect,
# and it leaks everywhere, because sample() publishes the same broken key
# and _join_v_from_sample() stamps it onto every household table.
#
# THE KEYSPACE IS BUILT FROM CODES, NOT LABELS.  The community
# questionnaire (community_prices) must land in the SAME keyspace as the
# household files so a cluster's prices join its households.  In W2 the
# community file's state/lga carry no Stata value labels while the
# household file's do, so a LABEL-built key gives 0% overlap between the
# two sides; a CODE-built key gives 100%.  Hence every consumer of these
# helpers reads its geography with convert_categoricals=False (the YAML
# path does this with `converted_categoricals:` on the sub-df) and the
# composite is assembled from the raw numeric codes.
#
# The PH same-location refinement below is an explicit exception: ea=0
# alone is not proof of physical relocation. Nonzero EAs may also accompany
# recorded dwelling moves; this helper formats keys, not movement events.
#
# THE `Moved` SENTINEL.  From W2 on, a tracked household that left its
# original EA is recorded with ea == 0 -- surfacing as the label 'Moved'
# (W2), '0. Moved' (W3), or a bare 0 (W4).  It is a MISSING-VALUE
# SENTINEL, not a cluster: pooling those households would weld unrelated
# households from across the country into fake clusters like
# (Lagos, ETI-OSA, 'Moved').  They have no sampling cluster, so each is
# given its own singleton id.  A NaN `v` was rejected deliberately: the
# downstream groupby() in roster_to_characteristics / the food-derivation
# pipeline DROPS NaN keys, which would silently delete these households
# (152 / 306 / 166 in W2 / W3 / W4) from every derived table -- trading
# one silent-data-loss bug for another.  An explicit singleton keeps them
# present, keeps their true Region/District/Rural, and can never merge
# them with anyone else.
_MOVED_EA_CODE = 0


def _geo_code(x):
    """Normalize one geographic component to its numeric CODE as a string.

    Handles every rendering the GHS files use for the same underlying code:
    a raw numeric (``1690`` / ``1690.0``), a Stata code-prefixed label
    (``'102. ABA SOUTH'`` -> ``'102'``), and the bare ``'Moved'`` label,
    which is code 0.  Returns ``None`` when the value is missing.
    """
    if pd.isna(x):
        return None
    s = str(x).strip()
    if not s:
        return None
    m = re.match(r'^(\d+)\s*\.\s*\D', s)   # '102. ABA SOUTH' -> '102'
    if m:
        return m.group(1)
    if re.fullmatch(r'-?\d+(\.0*)?', s):   # 1690 / '1690' / '1690.0'
        return str(int(float(s)))
    if s.lower().lstrip('0. ').startswith('moved'):
        return str(_MOVED_EA_CODE)
    return ' '.join(s.upper().split())     # last-resort: a bare label


def cluster_id(state, lga, ea, hhid=None):
    """The composite EA identity for one household.  See the note above.

    Real EA        -> ``'{state}/{lga}/{ea}'`` (codes)
    'Moved' (ea=0) -> ``'moved-{hhid}'``: no sampling cluster; a singleton
                      that can never be pooled with another household.
    """
    ea_c = _geo_code(ea)
    if ea_c is None:
        return None
    if ea_c == str(_MOVED_EA_CODE):
        hh = format_id(hhid)
        return f'moved-{hh}' if hh is not None else None
    state_c, lga_c = _geo_code(state), _geo_code(lga)
    if state_c is None or lga_c is None:
        return None
    return f'{state_c}/{lga_c}/{ea_c}'


def v(row):
    """`v` formatting function, auto-bound by df_data_grabber.

    Declared in the wave YAML as ``v: [state, lga, ea, hhid]`` (idxvars for
    cluster_features, myvars for sample), so BOTH tables -- and
    community_prices, via cluster_id() -- share one keyspace by
    construction.  They must: sample.v is what _join_v_from_sample() stamps
    onto every household table, and community_prices.v has to join it.
    """
    return cluster_id(row.get('state'), row.get('lga'), row.get('ea'),
                      row.get('hhid'))


# ---------------------------------------------------------------------
# sample / cluster_features -- ONE COVER PAGE PER ROUND (GH #1120 D1)
# ---------------------------------------------------------------------
#
# Every wave folder holds two rounds, and each round ships its OWN household
# cover page: secta_planting{wN} (post-planting, t = PP_QUARTER) and
# secta_harvest{wN} (post-harvest, t = PH_QUARTER).  Until 2026-10-23 the
# wave YAML read the PP cover for BOTH rounds (one data_info.yml per folder,
# so both Wave(t)s ran the same block), which tagged a PH round with the PP
# round's households and clusters.  Measured on the raw covers:
#
#   wave     PP hh  PH hh  PP-only  PH-only  v differs (common hh)
#   2010-11  5,000  4,939      61        0       0
#   2012-13  4,859  4,854      49       44      17
#   2015-16  4,696  4,592     104        0      41
#   2018-19  5,263  5,025     238        0      66
#   2023-24  5,067  4,771     296        0      64
#
# Weights are identical on every common household (weight and panel_weight,
# all five waves).  These are historical pre-refinement counts: ea == 0
# alone does not establish relocation. Owner comment6380186741 rules that
# W4/W5's labelled same-location answer reuses the complete own PP identity
# (registered below); W3 stays sentinel. W2 also has 2 the other way:
# moved at PP, a real EA at PH. The
# 44 W2 PH-only households carry state/lga/ea and NULL weights; served under
# the PP cover they had no 2013Q1 `v` at all, which is the 108 NaN-`v`
# plot_labor rows of GH #1120 and the 39 geo-only households of GH #1261.
#
# RULING (@ligon, 2026-10-23, GH #1120 D1): per round, sample() takes
# households from THAT ROUND's own cover, with that cover's weight -- the PP
# cover for Q3 rows, the PH cover for Q1 rows.  A household's cluster is a
# per-ROUND fact (Tanzania 2008-15/_/sample.py says the same of its four
# rounds).  cluster_features follows the same covers so that sample.v and
# cluster_features.v stay one keyspace in every round.
#
# The ruling's general form ("households the survey recorded in another
# cover come from that cover, with that cover's weight"; Ethiopia: the
# agriculture cover) also reaches one more W2 file: the PP AGRICULTURE cover
# (Post Planting Wave 2/Agriculture/secta_plantingw2.dta) lists 21 of the 44
# PH-only households -- the post-planting agriculture module was fielded for
# them although the PP household cover does not list them.  plot_inputs
# (t = PP_QUARTER) serves 63 rows for 20 of them, which no PH cover can give a
# 2012Q3 `v`.  They are added to 2012Q3 from that cover (`pp_supplement`),
# households already on the PP household cover winning; it has no weight
# columns, so their weight / panel_weight are NA.  Its state/lga/ea agree
# with the PH cover's on all 21.
#
# A household the ROUND'S OWN ROSTER (sect1_{planting,harvest}{wN}, the file
# household_roster reads) records but no cover lists is located by that
# roster: every member row carries the household's zone/state/lga/sector/ea.
# Measured: the roster's location is constant within every household and
# agrees with the round's cover on every shared household (one W1 PH household
# excepted, 4,916 of 4,917; the cover wins), and only one round has roster
# households absent from its covers -- 2016Q1, two households, 39 served rows
# (roster, education, anthropometry, non-food) that had no `v`.  One is on the
# 2015-16 PP cover (refused at PP) and the PH roster records it with ea == 0,
# so it is `moved-{hhid}` there; the other is on neither cover and its PH
# roster gives a real EA.  Both come from the roster (D1), with NA weights.
#
# GH #1120 D2 (@ligon, 2026-10-23): a household that no file locates gets a
# SINGLETON `v` per household, never a shared sentinel.  It is spelled
# `unlocated-{hhid}`, NOT `moved-{hhid}`: `moved-` is the survey's own
# ea == 0 Moved sentinel (see the note above cluster_id), a recorded fact
# that the sampling.yml / CONTENTS.org mover counts rely on; a D2 household
# has no recorded location at all, so reusing `moved-` would assert a move
# nobody recorded.  Both spellings are singletons and can never be pooled.
# In these data D2 fires on NO household: every roster household is located
# by a cover or by its own roster.  (The 2015Q3 individual_education row
# with no `v` is not a D2 case -- see CONTENTS.org: it is a post-harvest
# record that the individual_education YAML stamps onto the PP quarter too.)
#
# #1261: the geovariables join is a LEFT join onto the round's cover.  Under
# the old outer YAML merge, 39 geo-only W2 households arrived with a null `v`
# and the cluster-grain collapse deleted them; all 39 are on the PH cover, so
# 2013Q1 now serves them with a real `v`, and leaving them out of 2012Q3 (the
# 18 that no PP cover lists) hides nothing.  The one W3 geo-only household is
# on neither cover and has no `ea`.

# `sector` label -> Rural, the union of the per-wave YAML mappings it
# replaces (W1/W2 spell rural/RURAL, W3-W5 '1. URBAN' / '2. Rural').
_COVER_RURAL = {
    '1. URBAN': 'Urban', '2. RURAL': 'Rural',
    '1. Urban': 'Urban', '2. Rural': 'Rural',
    'rural': 'Rural', 'Rural': 'Rural', 'RURAL': 'Rural',
    'urban': 'Urban', 'Urban': 'Urban', 'URBAN': 'Urban',
}

# W5's `strata` is an unlabelled 1-6 code: the zone it names.
_W5_STRATA = {1: 'North Central', 2: 'North East', 3: 'North West',
              4: 'South East', 5: 'South South', 6: 'South West'}

# Per wave folder: each round's cover (relative to the folder's Data/), each
# round's household roster (the D1 locator of last resort), the weight
# variables (identical names on both covers), the strata source, each round's
# result field (GH #1444), an optional PP supplement cover, and the household
# geovariables file (file,
# latitude, longitude). W5's acquired v02 file lives at the Data/ root and
# supplies anonymized household reference fixes, not an EA centroid (#978).
# The coordinate
# columns' CASING differs by wave (W1/W4 lowercase, W2/W3 uppercase); a wrong
# name raises a KeyError here.  Under the old YAML it was the GH #515 soft drop
# of the whole geo sub-frame, which is how W2-W4 once lost their coordinates.
ROUND_COVERS = {
    '2010-11': dict(
        pp='Post Planting Wave 1/Household/secta_plantingw1.dta',
        ph='Post Harvest Wave 1/Household/secta_harvestw1.dta',
        pp_roster='Post Planting Wave 1/Household/sect1_plantingw1.dta',
        ph_roster='Post Harvest Wave 1/Household/sect1_harvestw1.dta',
        pp_result='saq22a', ph_result='sq1',
        weight='wt_wave1', panel_weight='wt_wave1', strata='zone',
        geo=('nga_householdgeovariables_y1.csv', 'lat_dd_mod', 'lon_dd_mod')),
    '2012-13': dict(
        pp='Post Planting Wave 2/Household/secta_plantingw2.dta',
        ph='Post Harvest Wave 2/Household/secta_harvestw2.dta',
        pp_supplement='Post Planting Wave 2/Agriculture/secta_plantingw2.dta',
        pp_roster='Post Planting Wave 2/Household/sect1_plantingw2.dta',
        ph_roster='Post Harvest Wave 2/Household/sect1_harvestw2.dta',
        pp_result='saq22a', ph_result='saq1',
        weight='wt_wave2', panel_weight='wt_combined', strata='zone',
        geo=('nga_householdgeovars_y2.csv', 'LAT_DD_MOD', 'LON_DD_MOD')),
    '2015-16': dict(
        pp='secta_plantingw3.dta', ph='secta_harvestw3.dta',
        pp_roster='sect1_plantingw3.dta', ph_roster='sect1_harvestw3.dta',
        pp_result='saq22a', ph_result='saq22a',
        weight='wt_wave3', panel_weight='wt_w1_w2_w3', strata='zone',
        geo=('NGA_HouseholdGeovars_Y3.dta', 'LAT_DD_MOD', 'LON_DD_MOD')),
    '2018-19': dict(
        pp='secta_plantingw4.dta', ph='secta_harvestw4.dta',
        pp_roster='sect1_plantingw4.dta', ph_roster='sect1_harvestw4.dta',
        pp_result='interview_result', ph_result='interview_result',
        weight='wt_wave4', panel_weight='wt_longpanel', strata='strata',
        geo=('nga_householdgeovars_y4.dta', 'lat_dd_mod', 'lon_dd_mod')),
    '2023-24': dict(
        pp='Post Planting Wave 5/Household/secta_plantingw5.dta',
        ph='Post Harvest Wave 5/Household/secta_harvestw5.dta',
        pp_roster='Post Planting Wave 5/Household/sect1_plantingw5.dta',
        ph_roster='Post Harvest Wave 5/Household/sect1_harvestw5.dta',
        pp_result='interview_result', ph_result='interview_result',
        weight='wt_cross_wave5', panel_weight='wt_longpanel_wave5',
        strata=('strata', _W5_STRATA),
        geo=('nga_householdgeovariables_y5.dta', 'lat_mod', 'lon_mod')),
}


def _data_path(folder, fn):
    from lsms_library.paths import countries_root
    return str(countries_root() / 'Nigeria' / folder / 'Data' / fn)


def _cover_frame(fn, spec, *, weights=True):
    """One cover page at household grain (index ``i``).

    Read exactly as the pre-#1120 YAML blocks read it: ``v`` from the raw
    CODES (``convert_categoricals=False``; see the keyspace note above), the
    rest from the decoded labels.  Columns: v, weight, panel_weight, strata,
    Rural, Region (= zone), District (= state).  ``weights=False`` (a cover
    with no weight columns) serves weight / panel_weight as NA.  A round's
    household cover also yields InterviewResult (GH #1444); the W2 agriculture
    supplement records no such round status here, and is not asked.
    """
    from lsms_library.local_tools import df_data_grabber
    key = df_data_grabber(fn, {'i': 'hhid'}, convert_categoricals=False,
                          v=(['state', 'lga', 'ea', 'hhid'], v))
    strata = spec['strata']
    strata = (strata if isinstance(strata, str)
              else ([strata[0]], strata[1]))
    myvars = dict(strata=strata, Rural=('sector', _COVER_RURAL),
                  Region='zone', District='state')
    if weights:
        myvars.update(weight=spec['weight'], panel_weight=spec['panel_weight'])
    for visit in ('pp', 'ph'):
        result = spec.get(visit + '_result')
        if result and str(fn).endswith('/' + spec[visit]):
            myvars['InterviewResult'] = (result, interview_result_label)
    main = df_data_grabber(fn, {'i': 'hhid'}, **myvars)
    if not weights:
        main['weight'] = np.nan
        main['panel_weight'] = np.nan
    assert key.index.is_unique and main.index.is_unique, \
        f'{fn}: a cover page lists a household twice'
    out = key.join(main, how='outer')
    assert out['v'].notna().all(), f'{fn}: a cover row with no cluster'
    return out


_PH_SAME_LOCATION = {
    '2018-19': ('hhsmlc', '1', {'YES', '1. YES'}),
    '2023-24': ('hh_moved', '2', {'NO, IN ORIGINAL DWELLING',
                                 '2. NO, IN ORIGINAL DWELLING'}),
}
_PH_SAME_LOCATION_KEY = 'Nigeria::sample::ph-same-location'


def derive_ph_same_location_v(inputs):
    """Ruled PH identity from original named PP/PH answers (ledger sections 3-4).

    Only PH ea=0 plus the approved *labelled* movement answer reuses a known
    own-PP composite. Raw numeric answers, wrong labels/codes and unknown PP
    remain sentinels. PH state/lga never supply components of the PP identity.
    """
    if inputs.empty:
        return pd.Series(index=inputs.index, name='v', dtype=object)
    fields = [f for f in ('hhsmlc', 'hh_moved') if f in inputs]
    assert len(fields) == 1, 'PH derivation needs one named movement answer'
    field = fields[0]
    code, labels = next((code, labels) for name, code, labels in
                        _PH_SAME_LOCATION.values() if name == field)
    out = inputs.apply(lambda r: cluster_id(r['state'], r['lga'], r['ea'],
                                           r['hhid']), axis=1).rename('v')
    pp = inputs.apply(lambda r: cluster_id(r['pp_state'], r['pp_lga'],
                                          r['pp_ea'], r['pp_hhid']), axis=1)
    label = inputs[field + '_label'].map(
        lambda x: ' '.join(str(x).upper().split()) if pd.notna(x) else '')
    take = (inputs['ea'].map(_geo_code).eq('0')
            & inputs[field].map(_geo_code).eq(code) & label.isin(labels)
            & pp.notna() & ~pp.str.startswith(('moved-', UNLOCATED_PREFIX), na=False))
    out.loc[take] = pp.loc[take]
    return out


def _ph_same_location_answers(folder):
    """Exact PH fields plus namespaced PP operands; never read another wave.

    PP names retain their original suffix (pp_state is PP's state). Boxing PP
    scalars before a missing-match join avoids float rounding of integer IDs;
    source storage dtypes are recorded separately, not claimed as output dtypes.
    """
    from lsms_library.local_tools import get_dataframe
    spec = ROUND_COVERS[folder]
    field = _PH_SAME_LOCATION[folder][0]
    pp = get_dataframe(_data_path(folder, spec['pp']), convert_categoricals=False)
    ph = get_dataframe(_data_path(folder, spec['ph']), convert_categoricals=False)
    labelled = get_dataframe(_data_path(folder, spec['ph']), convert_categoricals=True)
    assert ph.index.equals(labelled.index) and ph['hhid'].equals(labelled['hhid']), \
        'PH numeric/labelled household order differs'
    cols = ['hhid', 'state', 'lga', 'ea']
    left = ph[cols + [field]].copy()
    left[field + '_label'] = labelled[field].astype(object)
    left.index = pd.Index(ph['hhid'].map(format_id), name='i')
    right = pp[cols].astype(object).copy()
    right.index = pd.Index(pp['hhid'].map(format_id), name='i')
    assert left.index.is_unique and right.index.is_unique, \
        'PH derivation cover lists a household twice'
    out = left.join(right.rename(columns=lambda c: 'pp_' + c), how='left')
    out.attrs['source_dtypes'] = {
        'PP': {c: str(pp[c].dtype) for c in cols},
        'PH': {c: str(ph[c].dtype) for c in cols + [field]},
    }
    return out


def inputs_ph_same_location(wave):
    """Original named operands for repaired cover rows, at (t,i) input grain.

    This is finer than cluster_features' selected cluster grain; existing Site
    2 keeps only the selected household's provenance. No builder/API is called.
    """
    folder = wave_folder_map.get(wave, wave)
    inputs = _ph_same_location_answers(folder)
    repaired = derive_ph_same_location_v(inputs)
    take = inputs['ea'].map(_geo_code).eq('0') & repaired.notna() \
        & ~repaired.str.startswith(('moved-', UNLOCATED_PREFIX), na=False)
    out = inputs.loc[take].copy()
    out = out.assign(t=PH_QUARTER[folder]).set_index('t', append=True)
    return out.reorder_levels(['t', 'i'])


UNLOCATED_PREFIX = 'unlocated-'   # GH #1120 D2 singleton -- see the note above


def unlocated_id(hhid):
    """The D2 singleton `v` of a household no file locates."""
    hh = format_id(hhid)
    return f'{UNLOCATED_PREFIX}{hh}' if hh is not None else None


def _roster_locator(fn, spec, cover_fn):
    """Household-grain location of every household a ROSTER records.

    Same columns as ``_cover_frame``: ``v`` from the raw codes through
    ``cluster_id`` (so ea == 0 is ``moved-{hhid}``) and NA weights (a roster
    carries none).  Region / District / strata / Rural are the round's COVER
    labels for the roster's codes (*cover_fn*): the two files spell the same
    code differently (W3 roster '32. Rivers' / '5. SOUTH SOUTH', cover
    'rivers' / 'south south'), and a cluster must not hold two spellings.  A
    code the cover never uses keeps the roster's own label.  A roster that
    lacks a required real-EA component (2015Q3's has no ``state``), or a
    household whose location is blank, gets ``unlocated-{hhid}``; recorded
    ea=0 still uses cluster_id's mover branch even without state/lga. Every
    column must be constant within a household; a roster that disagrees with
    itself raises rather than picking a row.
    """
    from lsms_library.local_tools import get_dataframe
    raw = get_dataframe(fn, convert_categoricals=False)
    dec = get_dataframe(fn, convert_categoricals=True)
    craw = get_dataframe(cover_fn, convert_categoricals=False)
    cdec = get_dataframe(cover_fn, convert_categoricals=True)

    def cover_label(col):
        """The roster's `col` as the cover spells it (NA if absent)."""
        if col not in raw.columns:
            return pd.Series(pd.NA, index=raw.index, dtype='object')
        own = dec[col].astype(object)
        if col not in craw.columns:
            return own
        pairs = pd.DataFrame({'c': craw[col].map(_geo_code),
                              'l': cdec[col].astype(object)}).dropna()
        assert (pairs.groupby('c')['l'].nunique() <= 1).all(), \
            f'{cover_fn}: {col} code with two labels'
        cmap = pairs.drop_duplicates('c').set_index('c')['l']
        mapped = raw[col].map(_geo_code).map(cmap)
        return mapped.where(mapped.notna(), own).astype(object)

    i = raw['hhid'].map(format_id)
    # Reuse cluster_id's ea=0-first semantics, even if another component is
    # absent. A real EA still needs state and lga (ledger sections 2-4).
    vv = [cluster_id(st, lg, e, h) for st, lg, e, h in zip(
        raw.get('state', [None] * len(raw)),
        raw.get('lga', [None] * len(raw)),
        raw.get('ea', [None] * len(raw)), raw['hhid'])]
    strata = spec['strata']
    if isinstance(strata, str):
        strata_s = cover_label(strata)
    else:
        strata_s = cover_label(strata[0]).map(lambda x: strata[1].get(x, x))
    df = pd.DataFrame({
        'i': i.values, 'v': vv,
        'strata': strata_s.astype(object).values,
        'Rural': cover_label('sector').map(
            lambda x: _COVER_RURAL.get(x, x)).astype(object).values,
        'Region': cover_label('zone').values,
        'District': cover_label('state').values,
    })
    df = df[df['i'].notna()]
    # Every column is the household's, stamped on each member row: require
    # it constant (NA included), so the selection below picks identical rows
    # rather than composing one (GH #871).
    n_val = df.groupby('i').nunique(dropna=False)
    n_bad = int((n_val > 1).any(axis=1).sum())
    assert n_bad == 0, f'{fn}: {n_bad} household(s) with two locations'
    out = df.groupby('i', sort=True).head(1).set_index('i').sort_index()
    blank = out['v'].isna()
    out.loc[blank, 'v'] = [unlocated_id(h) for h in out.index[blank]]
    out['weight'] = np.nan
    out['panel_weight'] = np.nan
    return out


def round_covers(folder):
    """``{t: household-grain cover frame}`` for the two rounds of *folder*.

    The PP round reads the PP household cover (plus ``pp_supplement``'s
    households that cover does not list); the PH round reads the PH
    household cover.  Then, for either round, a household the round's own
    roster records and no cover lists is located by that roster (D1, NA
    weights), or gets the D2 singleton ``unlocated-{hhid}`` where the roster
    records no location.  Precedence: cover, supplement cover, roster.
    GH #1120 D1 / D2 -- see the section note above. The labelled W4/W5
    same-location refinement changes only qualifying PH household-cover v.
    """
    spec = ROUND_COVERS[folder]
    out = {}
    for rnd, t in (('pp', PP_QUARTER[folder]), ('ph', PH_QUARTER[folder])):
        df = _cover_frame(_data_path(folder, spec[rnd]), spec)
        if rnd == 'ph' and folder in _PH_SAME_LOCATION:
            answers = _ph_same_location_answers(folder)
            repaired = derive_ph_same_location_v(answers).reindex(df.index)
            take = (answers['ea'].map(_geo_code).eq('0').reindex(df.index)
                    & df['v'].ne(repaired) & repaired.notna())
            if take.any():
                df.loc[take, 'v'] = repaired.loc[take]
                df['Derivation'] = pd.Series(pd.NA, index=df.index, dtype='string')
                df.loc[take, 'Derivation'] = _PH_SAME_LOCATION_KEY
        sup = spec.get(rnd + '_supplement')
        if sup:
            extra = _cover_frame(_data_path(folder, sup), spec, weights=False)
            extra = extra[~extra.index.isin(df.index)]
            if not extra.empty:
                df = pd.concat([df, extra])
        ros = spec.get(rnd + '_roster')
        if ros:
            loc = _roster_locator(_data_path(folder, ros), spec,
                                  _data_path(folder, spec[rnd]))
            loc = loc[~loc.index.isin(df.index)]
            # Zero rows must not widen the cover's native dtypes (ledger 4).
            if not loc.empty:
                df = pd.concat([df, loc.reindex(columns=df.columns)])
        out[t] = df
    return out


def sample_for_wave(folder):
    """``sample`` for one wave folder: both rounds, each from its own cover.

    Index ``(t, i)``; columns v, weight, panel_weight, strata, Rural,
    InterviewResult (what the round's own household cover records, NA for a
    household only a supplement cover or a roster lists; it gates nothing, GH
    #1444) and a sparse Derivation column only where the labelled PH rule repairs
    rows.
    """
    cols = ['v', 'weight', 'panel_weight', 'strata', 'Rural']
    parts = []
    for t, df in round_covers(folder).items():
        keep = cols + [c for c in ('InterviewResult', 'Derivation') if c in df]
        parts.append(df[keep].assign(t=t).set_index('t', append=True))
    out = pd.concat(parts).reorder_levels(['t', 'i']).sort_index()
    assert out.index.is_unique, f'sample {folder}: (t, i) not unique'
    return out


def cluster_features_for_wave(folder):
    """``cluster_features`` for one wave folder at HOUSEHOLD grain.

    Index ``(t, i, v)``; columns Region, District, Rural, Latitude,
    Longitude.  ``Wave.cluster_features`` projects it onto ``(t, v)``
    through the audited Site 2 collapse.  The geovariables are household
    level, so they join on ``i`` -- LEFT, onto the round's cover (#1261:
    the cover says which households the round holds; see above). W5's v02
    anonymized reference coordinates use this same household join (#978).
    Site 2 retains an observed household row; no coordinate averaging occurs.
    """
    from lsms_library.local_tools import df_data_grabber
    spec = ROUND_COVERS[folder]
    geo = None
    if spec['geo'] is not None:
        fn, lat, lon = spec['geo']
        geo = df_data_grabber(_data_path(folder, fn), {'i': 'hhid'},
                              Latitude=lat, Longitude=lon)
        assert geo.index.is_unique, f'{fn}: a household has two fixes'
    cols = ['v', 'Region', 'District', 'Rural']
    parts = []
    for t, df in round_covers(folder).items():
        keep = cols + (['Derivation'] if 'Derivation' in df else [])
        df = df[keep].copy()
        if 'Derivation' in df:
            df['Derivation'] = df['Derivation'].replace({
                _PH_SAME_LOCATION_KEY: 'Nigeria::cluster_features::ph-same-location'})
        if geo is not None:
            df = df.join(geo, how='left')
        else:
            df = df.assign(Latitude=np.nan, Longitude=np.nan)
        parts.append(df.assign(t=t).set_index(['t', 'v'], append=True))
    out = pd.concat(parts).reorder_levels(['t', 'i', 'v']).sort_index()
    assert out.index.is_unique, f'cluster_features {folder}: (t, i) not unique'
    return out


# ---------------------------------------------------------------------
# plot_features (GH #167)
# ---------------------------------------------------------------------

# Quarter of each wave's post-planting block of plot_features. W1–W4
# separately append own post-harvest A1 records (#587, #1899).
PP_QUARTER = {
    '2010-11': '2010Q3',
    '2012-13': '2012Q3',
    '2015-16': '2015Q3',
    '2018-19': '2018Q3',
    '2023-24': '2023Q3',
}

# Post-harvest quarter assigned as the single `t` for each wave's
# crop_production.  Crop-level harvest is recorded only in the
# post-harvest round (the secta3* files), so each wave contributes
# exactly one t value -- the PH quarter -- distinct from the PP quarter
# used by plot_features (same survey wave, different round).  plot_id
# values still align across the two rounds (both format_id(plotid)).
PH_QUARTER = {
    '2010-11': '2011Q1',
    '2012-13': '2013Q1',
    '2015-16': '2016Q1',
    '2018-19': '2019Q1',
    '2023-24': '2024Q1',
}


# ---------------------------------------------------------------------
# crop_production (GAP 1) -- item-level reported crop harvest
# ---------------------------------------------------------------------
#
# Natural grain (t, i, plot_id, crop, production_obs): one row per harvest
# line of the post-harvest crop module (secta3*).  Stores REPORTED item-level
# fields only -- Quantity (native harvest qty) + u (native unit),
# Quantity_sold + Value_sold (reported), planting_month, harvest_start_month
# and harvest_month (item dates, as 'YYYY-MM' text; GH #1045), intercropped +
# perennial flags, and W4/W5's reported percent of the plot planted to a field
# crop (percent_planted, GH #2179; as reported, never renormalised).  No yield,
# no main_crop, no computed shares -- those are transformations.  The one kg construction is W3's
# Quantity_kg from the shipped ag_conv_w3 table (GH #1518,
# `crop_conversion_table`).
#
# crop labels (j): cropcode -> Preferred Label via harmonize_food
# (extended with the crop codes; reused food labels where a crop is a
# consumed food so crop_production.j joins food_acquired.j).
# units (u): native production-unit label normalized to a base
# Preferred Label registered in the `u` table.


def harmonized_food_labels(t=None, *, observed_codes=None, dirs=None):
    """{int itemcode: Preferred Label} from the Code-keyed harmonize_food
    table.  This is the SAME resolver crop_production uses (see
    ``_crop_labels``), exposed for food_acquired so its ``j`` resolves to
    the shared Preferred Label and joins crop_production.crop (GH #443).

    The food itemcodes in the GHS consumption modules are read as integers
    (``item_cd`` is int64 in the source CSVs), while harmonize_food's Code
    column is string-keyed; this returns an INT-keyed dict so a numeric
    ``j`` matches.  Codes with a blank / '---' Preferred Label are dropped
    (they legitimately stay raw).

    With ``t``, decode the food module's own quarter instead (GH #1144).
    The no-argument branch remains the crop/community Code contract.  The table
    resolves relative to cwd, where the country scripts run, unless ``dirs``
    names where to look.
    """
    if t is not None:
        return _food_item_labels(t, observed_codes=observed_codes)
    from lsms_library.local_tools import get_categorical_mapping
    where = {} if dirs is None else {'dirs': dirs}
    raw = get_categorical_mapping(tablename='harmonize_food', idxvars='Code',
                                  **where, **{'Preferred Label': 'Preferred Label'})
    out = {}
    for k, v in raw.items():
        try:
            ik = int(k)
        except (TypeError, ValueError):
            continue
        if pd.isna(v) or str(v).strip() in ('', '---'):
            continue
        out[ik] = str(v).strip()
    return out


class FoodItemDecodeWarning(UserWarning):
    """Known food codes whose quarter curation cannot place them safely."""


def _food_item_labels(t, *, observed_codes=None):
    """Food-only quarter codebook, preserving the detail actually recorded.

    Exact Preferred names beat historical aliases: colliding codes polluted
    several aliases (Leaves -> Dry Pepper, for example). Only the reviewed
    example-only Other Spices alias is used; the recorded unqualified foods
    stay unqualified. See ledger #1144 sections 3-5 and CONTENTS.org.
    """
    from collections import Counter, defaultdict
    from lsms_library.local_tools import df_from_orgfile
    import warnings

    here = os.path.dirname(os.path.abspath(__file__))
    tab = df_from_orgfile(os.path.join(here, 'categorical_mapping.org'),
                          name='harmonize_food')
    quarter_columns = [c for c in tab.columns if re.fullmatch(r'\d{4}Q[1-4]', str(c))]
    if t not in quarter_columns:
        raise KeyError(f"Nigeria food items have no quarter codebook for {t!r}")

    def present(value):
        return pd.notna(value) and str(value).strip() not in ('', '---')

    def normalized(value):
        return ' '.join(str(value).split()).casefold()

    def code_key(value):
        try:
            return int(format_id(value))
        except (TypeError, ValueError, OverflowError):
            return None

    exact = defaultdict(set)
    aliases = defaultdict(set)
    for _, row in tab.iterrows():
        preferred = row['Preferred Label']
        if not present(preferred):
            continue
        preferred = str(preferred).strip()
        exact[normalized(preferred)].add(preferred)
        for quarter in quarter_columns:
            if present(row[quarter]):
                aliases[normalized(row[quarter])].add(preferred)

    native_names = {normalized(v): v for v in
                    ('Groundnuts', 'Pepper', 'Maize (shelled)')}
    reviewed_aliases = {normalized('Other Spices (e.g. Maggi)'): 'Other Spices'}
    out, unresolved = {}, {}
    for code, native in zip(tab['Code'], tab[t]):
        code = code_key(code)
        if code is None:
            continue
        if not present(native):
            unresolved[code] = 'missing quarter label; raw code kept'
            continue
        native = str(native).strip()
        key = normalized(native)
        if len(exact[key]) == 1:
            label = next(iter(exact[key]))
        elif key in native_names:
            label = native_names[key]
        elif (key in reviewed_aliases
              and aliases[key] == {reviewed_aliases[key]}):
            label = reviewed_aliases[key]
        else:
            label = native
            unresolved[code] = (
                f"native label {native!r} kept; Preferred alias is "
                f"ambiguous or unreviewed ({sorted(aliases[key])})")
        out.update({code: label, str(code): label, f'{code}.0': label})

    observed = Counter(code_key(v) for v in
                       (() if observed_codes is None else observed_codes))
    reports = {code: {'raw_rows': observed[code], 'reason': reason}
               for code, reason in unresolved.items() if observed[code]}
    if reports:
        warnings.warn(
            f"Nigeria food_acquired {t}: known item codes need quarter "
            f"curation: {reports}. Native labels/raw codes are preserved; "
            "no other round's global meaning was substituted.",
            FoodItemDecodeWarning, stacklevel=2)
    return out


def _crop_labels(dirs=None):
    """{int cropcode: Preferred Label} from harmonize_food (shared with
    food_acquired)."""
    return harmonized_food_labels(dirs=dirs)


def _crop_labels_from_anywhere():
    """`_crop_labels()` for a caller whose cwd is not a Nigeria `_/`, such as a
    registered `inputs` callable reached through `Country.derivation_inputs`."""
    from lsms_library.paths import countries_root
    return _crop_labels(dirs=[f"{countries_root() / 'Nigeria' / '_'}/"])


def _strip_code_prefix(s):
    """'1080. MAIZE' -> 'MAIZE'; '130. SACK/BAG' -> 'SACK/BAG'."""
    import re
    s = str(s).strip()
    m = re.match(r'^\s*\d+\.\s*(.*)$', s)
    return (m.group(1) if m else s).strip()


# A coded C8 SIZE entry that states an explicit metric quantity:
# '30. 20 GRAMS', '25. 1 LITRE', '11. 50 KG', '50. 100 GRAMS (25 CUBES)'.
# W4 (c8q2c) and W5 (c8aq2_c) share this codebook.  NOT matched: the ordinal
# sizes ('0. SMALL', '2. LARGE', '99. ONE SIZE ONLY') -- they carry no metric
# content and stay under the base unit.
_C8_SIZE_METRIC = re.compile(
    r'^\s*(?:\d+\.\s*)?(\d+(?:\.\d+)?)\s*(GRAMS?|KG|CL|LITRES?)\b')

# The '99. ONE SIZE ONLY' W4/W5 size code: the questionnaire's own statement
# that the item is priced in one size only -- i.e. the price IS of one unit.
_C8_SIZE_ONE_SIZE_ONLY = re.compile(r'^\s*99\.')


def _c8_size_metric_grams(label):
    """Decode a coded C8 size label to a quantity in grams or centilitres.

    Returns the quantity as a float in the base metric unit (g or cl), or
    None for a non-metric size (SMALL/MEDIUM/LARGE, ONE SIZE ONLY, junk).
    """
    m = _C8_SIZE_METRIC.match(str(label))
    if not m:
        return None
    val, unit = float(m.group(1)), m.group(2).upper()
    if unit == 'KG':
        return val * 1000.
    if unit.startswith('LITRE'):
        return val * 100.
    return val                              # GRAMS / CL


def _c8_w3_size_text(text, unit_label):
    """Parse W3's free-text size column (c8q2b) -- 'one 75cl bottle',
    '300gram', 'one 450g tin' -- for the rows whose UNIT is already metric
    (Grams(g) / Centilitres(cl)).  Returns the quantity in that unit, or None.
    Rows whose size text is blank ('', '.') -- measured blank on 9,427 of
    9,427 g rows, 4,340 of 4,341 cl rows -- return None and are DROPPED
    downstream: their Price is the price of an unrecorded package size, not
    of one unit.  The base Kilograms(Kg) / Litres(l) rows, blank on all 3,433,
    are served per kilogram / per litre since GH #587 (2026-11-13)."""
    if text is None:
        return None
    s = str(text).strip().lower()
    m = re.search(r'(\d+(?:\.\d+)?)\s*(gram|grams|g|gr)\b', s)
    if m:
        return float(m.group(1))
    m = re.search(r'(\d+(?:\.\d+)?)\s*(cl|centilitres?)\b', s)
    if m:
        return float(m.group(1))
    return None


def _canon_unit(s):
    """Normalize a native harvest production-unit label to a size-agnostic
    base Preferred Label registered in the `u` table.  Returns pd.NA for
    blanks / pure-numeric junk."""
    import re
    if s is None or (isinstance(s, float) and pd.isna(s)):
        return pd.NA
    t = _strip_code_prefix(s)
    if t == '' or re.fullmatch(r'[\d.]+', t):
        return pd.NA
    tl = t.lower()
    if 'kilogram' in tl or tl == 'kg' or tl == 'kilograms':
        return 'Kg'
    if 'gram' in tl or tl == 'grams':
        return 'g'
    if 'centilitre' in tl or tl == 'cl':
        return 'cl'
    if 'litre' in tl or tl == 'litres' or tl == 'l':
        return 'l'
    if 'bag' in tl or 'sack' in tl:
        return 'Sack/Bag'
    if 'basket' in tl or 'bin/basket' in tl:
        return 'Basket'
    if 'basin' in tl:
        return 'Basin'
    if 'bowl' in tl:
        return 'Bowl'
    if 'bunch' in tl:
        return 'Bunch'
    if 'bundle' in tl:
        return 'Bundle'
    if 'tuber' in tl:
        return 'Tuber'
    if 'heap' in tl:
        return 'Heap'
    if 'stalk' in tl:
        return 'Stalk'
    if 'wheel' in tl:
        return 'Wheelbarrow'
    if 'pick' in tl:
        return 'Pick-up'
    if 'jerry' in tl or 'keg' in tl:
        return 'Jerry Can'
    if 'derica' in tl or tl == 'tin':
        return 'Derica'
    if 'tiya' in tl:
        return 'Tiya'
    if 'kobiowu' in tl:
        return 'Kobiowu'
    if 'congo' in tl:
        return 'Congo'
    if 'mudu' in tl:
        return 'Mudu'
    if 'packet' in tl or 'sachet' in tl:
        return 'Packet/Sachet'
    if 'piece' in tl:
        return 'Piece'
    if 'paint rubber' in tl:
        return 'Paint rubber'
    if 'milk cup' in tl:
        return 'Milk cup'
    if 'cigarette' in tl:
        return 'Cigarette cup'
    if 'olodo' in tl:
        return 'Olodo'
    if 'other' in tl or 'specify' in tl:
        return 'other specify'
    return pd.NA


# Units only the plot_inputs modules record (GH #1047), which `_canon_unit`
# (built for HARVEST units) does not know.  Measured 2026-10-19, served
# rows: W4/W5 seed '210. STEMS' (415 + 470), W4 seed '280. METRIC CUP' (94)
# and '260. SEEDLING/PLANT' (23), W5 organic fertilizer '21. TRACTORS' (16)
# -- 1,018 rows with a quantity, all served u = NaN before.  280 is the W4
# codebook's own 'Metric Cup' (the `u` table's code 280).  Kept OUT of
# `_canon_unit` so crop_production / community_prices cannot move.
_INPUT_UNIT_LABELS = (
    ('stem', 'Stem'),
    ('seedling', 'Seedling/Plant'),
    ('metric cup', 'Metric Cup'),
    ('tractor', 'Tractor'),
)


def _canon_input_unit(s):
    """`_canon_unit`, extended with the units only the input modules use."""
    u = _canon_unit(s)
    if pd.isna(u) and not (s is None or (isinstance(s, float) and pd.isna(s))):
        tl = _strip_code_prefix(s).lower()
        for needle, label in _INPUT_UNIT_LABELS:
            if needle in tl:
                return label
    return u


class UnplacedUnitLabelWarning(UserWarning):
    """A recorded unit LABEL the canonicaliser cannot place (GH #1047).

    Name the label and the caller's disposition rather than silently losing
    a unit the survey recorded."""


def _recorded_label(labels):
    """True where a unit cell holds a label: not blank, and not a bare numeric
    code with no value label, either of which means no unit was recorded."""
    text = labels.astype('string').str.strip()
    body = text.map(lambda s: s if pd.isna(s) else _strip_code_prefix(s))
    return (body.notna() & (body != '')
            & ~body.str.fullmatch(r'[\d.]+').fillna(False)).astype(bool)


def _canon_units(labels, canon=_canon_unit, where='',
                 disposition='served as Unknown'):
    """Map a decoded unit-label Series through `canon`, REPORTING what it
    cannot place.  A blank, or a bare numeric code with no value label, is
    NA silently (a missing unit).  A
    non-numeric label that `canon` returns NA for is NA too, but raises an
    `UnplacedUnitLabelWarning` naming each label, its row count and the
    caller's disposition.  The crop/input default remains ``U_UNKNOWN``."""
    import warnings
    out = labels.map(canon).astype('string')
    unplaced = _recorded_label(labels) & out.isna()
    if unplaced.any():
        counts = labels.astype('string').str.strip()[unplaced].value_counts().to_dict()
        warnings.warn(
            f"Nigeria {where}: {int(unplaced.sum())} row(s) carry a unit label "
            f"that cannot be placed and are {disposition}: {counts}. "
            "Teach the canonicaliser in nigeria.py (GH #1047).",
            UnplacedUnitLabelWarning, stacklevel=2)
    return out


# C8 labels already registered in categorical_mapping.org's `u` table.
# Keep this extension local to community prices (ledger #1095, sections 2-5):
# `_canon_unit` also serves harvest and sold units, with a different codebook.
_COMMUNITY_UNIT_LABELS = {
    'loaf': 'Loaf',
    'bottle/can': 'Bottle/Can',
    'cube': 'Cube',
    'metric cup': 'Metric Cup',
    'wrap': 'Wrap',
    'tea spoon': 'Tea Spoon',
    'table spoon': 'Table Spoon',
    'crate': 'Crate',
    'slice': 'Slice',
    'whole animal': 'Whole Animal',
    # GH #587 (2026-11-12): two W4/W5 labels the substring decoder below
    # places WRONGLY, not unplaced.  '251. BAG OF 20 SACHETS' hits 'bag' and
    # was served 'Sack/Bag' (PH 2019Q1 148 rows, 2024Q1 261); W5's typo
    # '4. CENTLITRES (CL)' misses 'centilitre', hits 'litre' and was served
    # 'l' (2024Q1 49 rows, all with a blank size -- as 'cl' they fall under
    # the existing c8-unrecorded-size-drop).  Both are the `u` table's own
    # Preferred Labels (codes 251 and 4).
    'bag of 20 sachets': 'Bag of 20 Sachets',
    'centlitres (cl)': 'cl',
    # GH #2176 (ruling @ligon 2026-12-24): a tin is not a derica.  `tin` is
    # food_acquired's label for the same number 14 (2015Q3, 2016Q1, 2018Q3).
    # W4 PH's joint '40. DERICA/TIN' stays Derica.
    'tin': 'tin',
}


def _canon_community_unit(s):
    """Place exact C8 label bodies, then use the existing base-unit decoder."""
    if not pd.isna(s):
        label = _COMMUNITY_UNIT_LABELS.get(_strip_code_prefix(s).lower())
        if label is not None:
            return label
    return _canon_unit(s)


def _month_str(month_series, year_series):
    """Build a 'YYYY-MM' month string from numeric month + year columns;
    pd.NA where month is missing/invalid."""
    m = pd.to_numeric(month_series, errors='coerce')
    y = pd.to_numeric(year_series, errors='coerce') if year_series is not None else None
    out = pd.Series(pd.NA, index=m.index, dtype='string')
    valid = m.between(1, 12)
    if y is not None:
        valid = valid & y.notna()
        out.loc[valid] = (y[valid].astype('Int64').astype(str) + '-'
                          + m[valid].astype('Int64').astype(str).str.zfill(2))
    else:
        out.loc[valid] = m[valid].astype('Int64').astype(str).str.zfill(2)
    return out


# ---------------------------------------------------------------------
# crop_production: the native harvest line (GH #1433)
# ---------------------------------------------------------------------
#
# (t, i, plot_id, crop) is not a harvest line.  `harmonize_food` folds several
# codes onto one label (Yam--roots is 1120-1124, which is 1,449 of the 1,616 lines
# concerned; also Fresh Pepper 2141/2142, Orange/tangerine 3150/3170), and the W1-W3
# rosters can repeat one code on a plot (37 / 13 / 5 keys).  A keep-first dedup used
# to discard the lines past the first, and they were distinct answers: only 70 of
# the 794 keys agree across quantity, unit, value and sale.  The canonical
# `production_obs` level names the line (lsms_library/data_info.yml, GH #1198):
#   W1-W3  `reported:crop_id:<n>` -- the roster's `cropid`.  No recorded id repeats
#          within a plot.  W1's has values -1 and 0, carried as recorded, and is
#          blank on 6 labelled lines:
#          `missing-id:row:<source_fingerprint>:<n>`, the zero-based row of the held
#          release, bound to its sidecar.  CONSTRUCTED, not a survey id.
#   W4/W5  `reported:crop_code:<n>` -- these files ship no `cropid`, and the code is
#          unique within a plot across the annual and tree files together.
#   a Farm-level sale row  CROP_OBS_NA: it answers no harvest line.
# Not a persistent id: the spelling differs across waves, as it does in Ethiopia.
CROP_OBS_NA = 'unresolved_observation'


def _crop_line_observations(df, crop, line=None, source_ref=None):
    """`production_obs` tokens for one plot-crop file, aligned to its rows.

    `df` is the file as read, before any filter, so a constructed ordinal names
    one physical line of the held release.  A line with no id and no `source_ref`
    comes back NA, which `crop_production_for_wave` refuses if the line is served.
    """
    if line is None:
        code = pd.to_numeric(df[crop], errors='coerce').astype('Int64')
        return 'reported:crop_code:' + code.astype('string')
    native = pd.to_numeric(df[line], errors='coerce').astype('Int64')
    token = 'reported:crop_id:' + native.astype('string')
    if source_ref is None:
        return token
    if not source_ref.startswith('dvc:'):
        raise ValueError(f'constructed crop observations need a sidecar: {source_ref}')
    row = pd.Series(np.arange(len(df)), index=df.index).astype('string')
    return token.fillna('missing-id:row:' + source_ref + ':' + row)


def _crop_line_keys(fr, crop_labels):
    """Producer and inverse-input witness use the same native line identity."""
    df = fr['df']
    i = df[fr['hhid']].apply(format_id)
    crop_code = pd.to_numeric(df[fr['crop']], errors='coerce').astype('Int64')
    crop = crop_code.map(crop_labels).astype('string')
    if fr.get('plot') is not None:
        plot = df[fr['plot']].apply(format_id)
    else:
        plot = pd.Series(pd.NA, index=df.index, dtype='string')
    return pd.DataFrame({
        'i': i.values,
        'plot_id': plot.values,
        'crop': crop.values,
        'production_obs': _crop_line_observations(
            df, fr['crop'], line=fr.get('line'),
            source_ref=fr.get('source_ref')).values,
    }, index=df.index)


def crop_production_for_wave(t, frames, crop_labels, hh_sales=None):
    """Assemble item-level crop_production for one Nigeria GHS-Panel wave.

    Parameters
    ----------
    t : str
        PH-quarter wave id (e.g. '2011Q1'), used as the `t` index.
    frames : list of dict
        Each dict describes one plot-crop source frame (annual harvest or
        perennial) with keys:
            df        : raw DataFrame (convert_categoricals as noted below)
            dec       : decoded-label DataFrame (for crop/unit label decode)
            hhid, plot, crop                 column names (plot may be None)
            line                             the roster's own line id (W1-W3
                                             `cropid`); absent where the file
                                             has none and the crop code names
                                             the line (W4/W5).  See
                                             `_crop_line_observations`
            source_ref                       `source_fingerprint` of the file,
                                             for a line whose id is missing (W1)
            qty, unit                        harvest qty / unit columns
            kg_factor                        SURVEY-REPORTED "Kg/L conversion
                                             factor" column asked BESIDE
                                             `qty`/`unit` (optional; GH #859)
            conversion, zone                 the wave's SHIPPED crop conversion
                                             table as read (W3 ag_conv_w3.dta)
                                             and the zone column; gives the
                                             row's Quantity_kg on its native
                                             (crop, sized unit, zone) key, never
                                             a KgFactor (GH #1518; see
                                             `crop_conversion_table`)
            unit_override                    ``{raw harvest unit code: served
                                             u}``, applied after
                                             `_canon_unit` to those codes only
                                             (W3: `W3_HARVEST_UNIT_OVERRIDE`)
            qty_sold, unit_sold, value_sold  reported sale columns (optional);
                                             `unit_sold` is the sale's OWN
                                             unit code (W1/W2 sa3q11b, GH
                                             #824), decoded via `dec` and
                                             canonicalised with _canon_unit
                                             exactly as `unit` is. W1/W2
                                             retain both raw codes as well
                                             (GH #2218).
            value_harvested                  the respondent's own Naira
                                             VALUATION of the harvest `qty`
                                             measures, asked on the same
                                             plot-crop row (GH #844; W1/W2
                                             sa3q18, W3/W4 sa3iq6a, W4
                                             sa3iiiq14, W5 sa3iq10 /
                                             sa3iiiq24).  Not a transaction.
            planting                         a PLANTING month Series aligned to
                                             df, read in ANOTHER round: W4/W5's
                                             post-planting sect11f, attached by
                                             `_align_pp_planting_month` (GH #1045,
                                             ruling 2026-12-11, A5 "+").  Optional
            plant_m, plant_y                 PLANTING month/yr columns of df
                                             (optional).  No post-harvest frame
                                             asks one; W4/W5's "When did household
                                             START THE HARVEST" pairs were served
                                             here until GH #1045 (A5) and are
                                             harv_start_m/y now
            harv_start_m, harv_start_y       harvest-START month/yr (optional):
                                             W3 sa3iq4a1/a2; W4 sa3iq4a1/a2,
                                             sa3iiiq8a/b; W5 sa3iq5a/b,
                                             sa3iiiq18a/b
            harv_m, harv_y                   harvest-end month/yr (optional)
            intercropped                     bool Series aligned to df (opt)
            percent_planted                  float Series aligned to df (opt):
                                             the post-planting roster's
                                             reported percent of the plot
                                             planted to the field crop, W4
                                             s11fq1 / W5 s11fq3 (GH #2179)
            perennial                        bool flag for the whole frame
            sold_on                          'plot' where the frame carries
                                             the sale on the plot-crop row
                                             (W1/W2); absent otherwise
    crop_labels : dict
        {int cropcode: Preferred Label}.
    hh_sales : DataFrame, optional
        The wave's household-crop sale records (`hh_crop_sale_records`, the
        W3-W5 A3.ii block), which name NO plot.  Each household and served crop
        is placed on the one served line that states a harvest, or else on a
        Farm-level row (GH #843; `_attach_hh_crop_sales`).

    Returns
    -------
    DataFrame indexed by (t, i, plot_id, crop, production_obs), one row per
    harvest line with a labelled crop (GH #1433), with reported columns.
    W1/W2 read the sale off the plot-crop row.  W3-W5 place each household-crop
    sale on the household's one row for that crop that states a harvest, or else
    on ONE `plot_id='Farm-level'` row with no harvest Quantity (GH #843) and
    `production_obs` the canonical sentinel, so a sale is never on two rows and
    never split.

    `Unit_sold` (GH #824) is the unit the SALE was reported in, a second
    unit distinct from the row's `u` (the HARVEST unit).  It is a plain
    NA-bearing `string` column, never an index level and never
    sentinel-filled: NA means the row records no sale, the sale's unit was
    blank or unlisted (44 positive-sale rows in 2011Q1, 6 in 2013Q1;
    measured 2026-11-04), or the household sold the crop in two units and no
    single quantity can be served (GH #843).
    W1/W2 carry the card answers in `harvest_unit_code` and `sold_unit_code`
    even where a code has no label or the corresponding amount is blank.
    Where it disagrees with `u` the row is a
    data-quality FLAG, not an identification of the price denominator
    (canonical note, lsms_library/data_info.yml `crop_production.
    Unit_sold`).
    """
    from lsms_library.transformations import U_UNKNOWN
    pieces = []
    for fr in frames:
        df = fr['df']
        dec = fr['dec']
        piece = _crop_line_keys(fr, crop_labels)

        piece['Quantity'] = (pd.to_numeric(df[fr['qty']], errors='coerce')
                             if fr.get('qty') in df.columns else pd.NA)
        # `u` is never NaN (GH #1047, the crop side of #1041): a unit
        # `_canon_unit` cannot place is the missing-unit sentinel U_UNKNOWN.
        # That is a blank raw code (13,126 rows, nearly all with no harvest
        # quantity), a frame naming no unit column, and the 12 W1-PH rows
        # whose code (5, 0) has no value label. Those 12 keep the code
        # separately in harvest_unit_code (GH #2218). Crop `u` is a LABEL
        # space, and the API-time `u` table is keyed on food codes, so a raw
        # '5' would be served as the W2 food unit 'mudu'.  NaN used to be
        # served on 13,138 rows and fell out of every groupby on `u`.  A
        # non-numeric label it cannot place is NAMED (`_canon_units`), not
        # folded into U_UNKNOWN silently; none occurs today.
        if fr.get('unit') in dec.columns:
            u = _canon_units(dec[fr['unit']],
                             where=f"crop_production {t} {fr['unit']}")
            piece['u'] = u.fillna(U_UNKNOWN).values
        else:
            piece['u'] = pd.Series(U_UNKNOWN, index=df.index, dtype='string').values
        # A frame may name raw harvest unit codes whose served `u` is set
        # outright (W3's jerry cans, `W3_HARVEST_UNIT_OVERRIDE`).
        if fr.get('unit_override') and fr.get('unit') in df.columns:
            code = pd.to_numeric(df[fr['unit']], errors='coerce')
            hit = code.isin(list(fr['unit_override'])).to_numpy(dtype=bool)
            piece.loc[hit, 'u'] = code[hit].map(fr['unit_override']).to_numpy()

        # SURVEY-REPORTED kilograms per ONE unit of THIS row's `u` -- the
        # GHS-Panel "Kg/L conversion factor" column (`*_conv`), asked beside
        # the harvest quantity and its unit.  A RATE, never a weight; it is
        # taken positionally off the SAME row as `qty`/`unit`, so no join and
        # no averaging can enter.  REPORTED, NEVER CONSTRUCTED -- see the
        # canonical note at lsms_library/data_info.yml `crop_production.
        # KgFactor`.  Only a `*_conv` asked beside THIS frame's own
        # quantity/unit pair may be named here (GH #859): the expected-future
        # harvest blocks carry their own unit columns and their own factor,
        # and secta3ii's factor rates the household total, not this row's
        # quantity, so it is the SALE's `KgFactor_sold` -- see _/CONTENTS.org.
        # A non-positive value is read as "not recorded" (0 kg per unit is
        # not a weight); measured no-op on every Nigeria wave -- all four
        # wired columns report positive-or-null only.
        if fr.get('kg_factor') in df.columns:
            kgf = pd.to_numeric(df[fr['kg_factor']], errors='coerce')
            piece['KgFactor'] = kgf.where(kgf > 0, np.nan).astype('float64').values
        else:
            piece['KgFactor'] = np.nan

        # GH #1518 (ruling @ligon 2026-11-12): a SHIPPED table (W3
        # ag_conv_w3) gives the line's kilograms, as Quantity_kg (the
        # survey_kg rung) -- never KgFactor, which stays the factor the
        # enumerator wrote beside this quantity.  Looked up on the row's
        # NATIVE crop code and sized unit code, before `_canon_unit` folds the
        # size away, in its own zone's column.
        if fr.get('conversion') is not None:
            f = crop_conversion_kg_per_unit(
                fr['conversion'], dec[fr['unit']], df[fr['crop']], df[fr['unit']],
                df[fr['zone']])
            piece['Quantity_kg'] = derive_food_conversion_kg(
                pd.to_numeric(df[fr['qty']], errors='coerce').values, f)
        else:
            piece['Quantity_kg'] = np.nan

        # The household's own Naira VALUATION of the harvest this row's `qty`
        # measures (GH #844), read positionally off the SAME plot-crop row --
        # no join, no allocation.  W1/W2 ask it in the sale block ("If you had
        # sold all [CROP] harvested since the last visit, what would be the
        # total value?", sa3q18); W3-W5 ask it beside the harvest quantity
        # ("What is the estimated value of the [CROP] harvested ...?").  Both
        # are a hypothetical valuation of the whole harvest, never a
        # transaction, so it is a column distinct from `Value_sold`.
        # REPORTED, stored as recorded: no clip, no sentinel strip (none
        # measured; see _/CONTENTS.org for the one W5 outlier).
        if fr.get('value_harvested') in df.columns:
            piece['Value_harvested'] = pd.to_numeric(
                df[fr['value_harvested']], errors='coerce').astype('float64').values
        else:
            piece['Value_harvested'] = np.nan

        # Reported sale at plot-crop grain (W1/W2); hh-crop sales merged
        # separately below.
        if fr.get('sold_on') == 'plot':
            # GH #2218. Both A3 questions use this wave's production-unit
            # card. Keep each answer on its own line, including an unlisted
            # code or a unit stated without a quantity. The display labels
            # alone cannot distinguish small and large containers.
            if t in ('2011Q1', '2013Q1'):
                for field, column in (('unit', 'harvest_unit_code'),
                                      ('unit_sold', 'sold_unit_code')):
                    if fr.get(field) in df.columns:
                        piece[column] = pd.array(df[fr[field]], dtype='Int64')
            piece['Quantity_sold'] = (pd.to_numeric(df[fr['qty_sold']], errors='coerce')
                                      if fr.get('qty_sold') in df.columns else pd.NA)
            piece['Value_sold'] = (pd.to_numeric(df[fr['value_sold']], errors='coerce')
                                   if fr.get('value_sold') in df.columns else pd.NA)
            # The sale's OWN unit code (GH #824), taken positionally off the
            # same row as `qty_sold` and canonicalised through the SAME
            # `_canon_unit` the harvest unit uses, so the two are comparable
            # label-for-label.  Identified by the survey's VALUE-LABEL
            # vocabulary: W1 sa3q11b / W2 sa3q11b carry the identical
            # code->label set as the harvest unit column (36 / 48 labels),
            # never by a variable label (W1's reads "(11a)...(unit)", a
            # Stata varlabel slip) and never by a condition column that
            # merges cleanly.  `_canon_unit` is size-agnostic, so a sale
            # from a big sack of a harvest kept in a medium one agrees here
            # (see _/CONTENTS.org for both agreement rates).
            if fr.get('unit_sold') in dec.columns:
                piece['Unit_sold'] = (dec[fr['unit_sold']].map(_canon_unit)
                                      .astype('string').values)

        if fr.get('planting') is not None:
            # Asked in the post-planting round and aligned to df's rows by the
            # caller (GH #1045 A5 "+"; `_align_pp_planting_month`).
            piece['planting_month'] = (pd.Series(fr['planting']).reindex(df.index)
                                       .astype('string').values)
        else:
            piece['planting_month'] = (
                _month_str(df[fr['plant_m']], df.get(fr.get('plant_y'))).values
                if fr.get('plant_m') in df.columns
                else pd.Series(pd.NA, index=df.index, dtype='string').values)
        # "When did household START THE HARVEST of [CROP]" (GH #1045): the month
        # the harvest began, never a planting month.  Same 'YYYY-MM' text.
        piece['harvest_start_month'] = (
            _month_str(df[fr['harv_start_m']], df.get(fr.get('harv_start_y'))).values
            if fr.get('harv_start_m') in df.columns
            else pd.Series(pd.NA, index=df.index, dtype='string').values)
        piece['harvest_month'] = (
            _month_str(df[fr['harv_m']], df.get(fr.get('harv_y'))).values
            if fr.get('harv_m') in df.columns
            else pd.Series(pd.NA, index=df.index, dtype='string').values)

        if fr.get('intercropped') is not None:
            piece['intercropped'] = fr['intercropped'].reindex(df.index).values
        if fr.get('percent_planted') is not None:
            piece['percent_planted'] = fr['percent_planted'].reindex(df.index).values
        piece['perennial'] = bool(fr.get('perennial', False))

        pieces.append(piece)

    out = pd.concat(pieces, ignore_index=True)
    out['t'] = t

    # Ensure all canonical columns exist.
    for col in ['Quantity', 'u', 'Quantity_sold', 'Value_sold', 'planting_month',
                'harvest_start_month', 'harvest_month', 'intercropped', 'perennial']:
        if col not in out.columns:
            out[col] = pd.NA
    # Unit_sold is a `string` column, not object: a wave whose frames name
    # no sold-unit column (W3-W5 harvest frames, whose sales arrive separately
    # as `hh_sales`) must still deliver a STRING column, for the same
    # concat-dtype reason KgFactor is pinned to float below.
    if 'Unit_sold' not in out.columns:
        out['Unit_sold'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out['Unit_sold'] = out['Unit_sold'].astype('string')
    # KgFactor is float, not object: a wave with no `*_conv` column anywhere
    # must still deliver a FLOAT all-NaN column, or the country-level concat
    # of (all-NaN waves + float waves) degrades the dtype to object.
    if 'KgFactor' not in out.columns:
        out['KgFactor'] = np.nan
    out['KgFactor'] = pd.to_numeric(out['KgFactor'], errors='coerce').astype('float64')
    # Same float pin for Value_harvested (GH #844): a frame naming no
    # valuation column delivers all-NaN FLOAT, not object.
    if 'Value_harvested' not in out.columns:
        out['Value_harvested'] = np.nan
    out['Value_harvested'] = pd.to_numeric(
        out['Value_harvested'], errors='coerce').astype('float64')
    # Reported percent of the plot planted to the crop (GH #2179): only the
    # W4/W5 annual frames carry it; float NaN elsewhere, never renormalised.
    if 'percent_planted' not in out.columns:
        out['percent_planted'] = np.nan
    out['percent_planted'] = pd.to_numeric(
        out['percent_planted'], errors='coerce').astype('float64')
    # Reported kg per ONE sold unit (GH #843).  Only W4/W5's hh_sales carry it;
    # W1-W3 ship no such factor, so the column is float NaN there.
    out['KgFactor_sold'] = pd.Series(np.nan, index=out.index, dtype='float64')

    # Drop rows with no crop label resolved (free-text junk codes) and no
    # household.  Keep rows with a crop even if Quantity is NaN (the
    # survey recorded the crop on the plot but no harvest qty).
    out = out[out['i'].notna() & out['crop'].notna()]

    # production_obs names every line, so a repeat is a source defect: raise,
    # never select one (GH #1433; the Ethiopia GH #1461 / Niger GH #1360 rule).
    # This used to be a keep-first dedup at (t, i, plot_id, crop), which threw
    # away 822 harvest lines, 163 of them positive sales.
    if out['production_obs'].isna().any():
        raise ValueError(f'crop_production {t}: a served harvest line has no line id')
    out = out.set_index(['t', 'i', 'plot_id', 'crop', 'production_obs']).sort_index()
    if not out.index.is_unique:
        raise ValueError(
            f'crop_production {t}: production_obs does not identify every harvest '
            f'line ({int(out.index.duplicated().sum())} repeated)')
    # Float like KgFactor, so a wave with no shipped table concatenates clean.
    out['Quantity_kg'] = pd.to_numeric(out['Quantity_kg'], errors='coerce').astype('float64')
    codes = [c for c in ('harvest_unit_code', 'sold_unit_code') if c in out]
    out = out[['Quantity', 'u', 'Quantity_sold', 'Value_sold', 'Unit_sold',
               'planting_month', 'harvest_start_month', 'harvest_month',
               'intercropped', 'percent_planted', 'perennial',
               'KgFactor', 'Value_harvested', 'KgFactor_sold', 'Quantity_kg', *codes]]
    # The registry key of a constructed sale (GH #843), NA on a reported row.
    # The canonical schema declares it; a data_scheme.yml may not.
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    if hh_sales is not None:
        out = _attach_hh_crop_sales(t, out, hh_sales)
    # GH #1518: the shipped-table kilograms carry their own key, beside a
    # sale-attachment key the row may already hold (GH #843).
    tabled = out['Quantity_kg'].notna().to_numpy()
    if tabled.any():
        from lsms_library.derivations import MULTI_SEP
        prior = out['Derivation'].astype('string')
        out['Derivation'] = prior.where(
            ~tabled, prior.fillna('').str.cat(
                pd.Series(CROP_CONVERSION_KEY, index=out.index, dtype='string'),
                sep=MULTI_SEP).str.lstrip(MULTI_SEP))
    return out


# ---------------------------------------------------------------------
# crop_production: the PLANTING month, from the post-planting round
# (GH #1045, ruling @ligon 2026-12-11, A5 "+")
# ---------------------------------------------------------------------
#
# No post-harvest crop file asks when the crop was planted.  The post-planting
# crop roster (sect11f) does, for field crops: W4 `s11fq3_1` "When was most of
# the [CROP] seeds palnted [sic] on [PLOT] this agricultural season?" with the
# year in `s11fq3_2`; W5 `s11fq11_month` / `s11fq11_year`, same wording.  A tree
# crop is asked only a planting YEAR (W4 `s11fq6`, W5 `s11fq16`), which is not
# served.  The answer is attached to the post-harvest ANNUAL line of the same
# household, plot and crop code -- the wave's raw `(hhid, plotid, cropcode)`,
# which both rounds share, read before any `id_walk`; the key
# `_align_intercropped` (crop_production.py) uses.  Nothing is selected: a key on
# several post-planting lines is served only where every line records the same
# month, and a line with no post-planting partner stays NA.

#: How a post-harvest line stands against the post-planting roster.  They
#: partition the lines: every line is exactly one.
_PLANTING_MATCH = ('matched_with_month', 'matched_month_missing', 'ambiguous', 'unmatched')


def _pp_planting_months(pp, *, month, year, hhid='hhid', plot='plotid', crop='cropcode'):
    """One 'YYYY-MM' planting month per `(i, plot_id, crop_code)` of a
    post-planting crop roster `pp` (as read, `convert_categoricals=False`).

    Returns a frame indexed by that key with `planting_month` (string),
    `pp_lines` and `ambiguous`.  A key on one line serves its month (NA where
    the month or year is missing, as `_month_str` reads them).  A key on several
    lines serves the month only where EVERY line records that same month; lines
    that disagree, or a month beside a line that records none, are `ambiguous`
    and serve NA -- a missing answer is not completed from another line.  A row
    with a missing key component cannot be matched and is left out.
    """
    key = pd.DataFrame({
        'i': pp[hhid].apply(format_id).astype('string').values,
        'plot_id': pp[plot].apply(format_id).astype('string').values,
        'crop_code': pd.to_numeric(pp[crop], errors='coerce').astype('Int64').values,
        'planting_month': _month_str(pp[month], pp[year]).values,
    }).dropna(subset=['i', 'plot_id', 'crop_code'])
    g = key.groupby(['i', 'plot_id', 'crop_code'], sort=True)
    out = pd.DataFrame({
        'pp_lines': g.size(),
        'months': g['planting_month'].count(),
        'distinct': g['planting_month'].nunique(),
        'planting_month': g['planting_month'].first().astype('string'),
    })
    out['ambiguous'] = ((out['pp_lines'] > 1) & (out['months'] > 0)
                        & ((out['distinct'] > 1) | (out['months'] < out['pp_lines'])))
    out['planting_month'] = out['planting_month'].mask(out['ambiguous'])
    return out[['planting_month', 'pp_lines', 'ambiguous']]


def _align_pp_planting_month(ph, pp_months, *, hhid='hhid', plot='plotid', crop='cropcode'):
    """`(planting_month, match)`, two string Series aligned to `ph`'s rows.

    `ph` is a post-harvest crop file as read; `pp_months` is
    `_pp_planting_months` of the same wave's post-planting roster.  `match` is
    one of `_PLANTING_MATCH` on every row; `planting_month` is NA unless it is
    'matched_with_month'.
    """
    key = pd.DataFrame({
        'i': ph[hhid].apply(format_id).astype('string').values,
        'plot_id': ph[plot].apply(format_id).astype('string').values,
        'crop_code': pd.to_numeric(ph[crop], errors='coerce').astype('Int64').values,
    })
    merged = key.merge(pp_months.reset_index(), on=['i', 'plot_id', 'crop_code'],
                       how='left', validate='m:1', indicator=True)
    found = (merged['_merge'] == 'both').to_numpy()
    ambiguous = merged['ambiguous'].fillna(False).astype(bool).to_numpy()
    month = merged['planting_month'].astype('string')
    match = np.select([~found, ambiguous, month.isna().to_numpy()],
                      list(_PLANTING_MATCH[3:0:-1]), _PLANTING_MATCH[0])
    month = month.where(match == _PLANTING_MATCH[0])
    return (pd.Series(month.to_numpy(), index=ph.index, dtype='string'),
            pd.Series(match, index=ph.index, dtype='string'))


# ---------------------------------------------------------------------
# crop_production: W3-W5 household-crop sales (GH #843)
# ---------------------------------------------------------------------
#
# From W3 the sale block is A3.ii (secta3ii): one record per crop the
# household harvested, with no plot.  W5's form says so outright: "CAPI WILL
# MAKE A LIST OF ALL HARVESTED CROPS FROM FLAP D ... IF THE RESPONDENTS
# HARVESTED MAIZE FROM 2 DIFFERENT PLOTS, CAPI WILL LIST MAIZE ONCE."  Rulings
# (@ligon, 2026-11-03 and 2026-11-04): the one row of that household and crop
# that states a harvest -> the sale goes on it, even beside explicit "did not
# harvest" rows; zero such rows, or two or more -> ONE plot_id='Farm-level' row,
# no harvest Quantity.  No split, no double count, nothing dropped.
# _/CONTENTS.org has the measured partition; _/derivations.yml has the keys.

#: `plot_id` of a sale the survey does not resolve to a plot.  STRUCTURAL, the
#: canonical sentinel (lsms_library/data_info.yml, `plot_id:`).
FARM_LEVEL = 'Farm-level'

_HH_SALE_SINGLE_ROW = 'Nigeria::crop_production::hh-crop-sale-single-row'
_HH_SALE_SUMMED = 'Nigeria::crop_production::hh-crop-sale-records-summed'
_HH_SALE_TWO_UNITS = 'Nigeria::crop_production::hh-crop-sale-two-units'

# The sale block per wave folder, and the plot-crop files (with their harvest
# quantity) it is placed against.
# W3 asks the sale's own unit (Q5 QUANTITY + PROD. UNIT CODE; the code embeds
# the size).  W4/W5 ask only a QUANTITY -- "Of the [QTY] [UNIT] [CONDITION] of
# [CROP] harvested, how much of it did your household sell?" -- so the form
# itself states the sale in the unit of the household's total harvest, which
# is therefore the unit, size and condition named here.  The W5 interviewer
# manual (p. 99) says so: "the respondent MUST provide the quantity ... sold in
# the SAME UNIT AS THE QUANTITY HARVESTED".  So `sa3iiq1_conv`, the form's Kg/L
# factor for that unit, rates the SALE, which is why it is `conv` here.  It
# never rates a plot row's harvest: that is `KgFactor`, from the plot's own
# `*_conv`.  W3 ships no factor.
_HH_SALE_SOURCE = {
    '2015-16': dict(
        fn='Data/secta3ii_harvestw3.dta',
        harvest=[('Data/secta3i_harvestw3.dta', 'sa3iq6i')], line='cropid',
        sold='sa3iiq3', qty='sa3iiq5a', unit='sa3iiq5b', value='sa3iiq6'),
    '2018-19': dict(
        fn='Data/secta3ii_harvestw4.dta',
        harvest=[('Data/secta3i_harvestw4.dta', 'sa3iq6i'),
                 ('Data/secta3iii_harvestw4.dta', 'sa3iiiq13a')],
        sold='sa3iiq3', qty='sa3iiq5a', unit='sa3iiq1c', size='sa3iiq1d',
        condition='sa3iiq1b', conv='sa3iiq1_conv', value='sa3iiq6'),
    '2023-24': dict(
        fn='Data/Post Harvest Wave 5/Agriculture/secta3ii_harvestw5.dta',
        harvest=[('Data/Post Harvest Wave 5/Agriculture/secta3i_harvestw5.dta', 'sa3iq9a'),
                 ('Data/Post Harvest Wave 5/Agriculture/secta3iii_harvestw5.dta', 'sa3iiiq23a')],
        sold='sa3iiq4', qty='sa3iiq6', unit='sa3iiq3b', size='sa3iiq3c',
        condition='sa3iiq3d', conv='sa3iiq1_conv', value='sa3iiq7'),
}


def _hh_sale_answer_columns(spec):
    """The ORIGINAL variable names of one wave's sale answers."""
    return [spec[k] for k in ('sold', 'qty', 'unit', 'size', 'condition', 'conv', 'value')
            if spec.get(k) is not None]


def _hh_crop_sale_frame(raw, dec, spec, crop_labels, *, unit_override=None):
    """The records of one A3.ii file that record a SALE, one row per record.

    A sale is a record with a positive sold quantity or a positive sale value.
    "Did not sell", an empty answer and a zero quantity with a zero value are
    not sales and return no row: a table that has no sale leaves the columns
    NA, it does not state a zero.  A recorded zero VALUE beside a positive
    quantity (W3, 14 records) is the survey's answer and stays 0.

    A crop code `harmonize_food` does not map keeps its own label, as an
    unmapped crop does elsewhere in the corpus (none is left since GH #2374).  Unlike a
    harvest row, a sale with such a code is not dropped: the ruling drops
    nothing, and no table extends the crop vocabulary to serve it.
    """
    q = pd.to_numeric(raw[spec['qty']], errors='coerce').astype('float64')
    v = pd.to_numeric(raw[spec['value']], errors='coerce').astype('float64')
    is_sale = ((q > 0) | (v > 0)).values
    source_row = pd.Series(range(len(raw)), index=raw.index)[is_sale]
    raw, dec, q, v = raw[is_sale], dec[is_sale], q[is_sale], v[is_sale]

    code = pd.to_numeric(raw['cropcode'], errors='coerce').astype('Int64')
    crop = code.map(crop_labels).astype('string')
    named = dec['cropcode'].astype('string')
    named = named.map(_strip_code_prefix, na_action='ignore').astype('string')
    crop = crop.fillna(named).fillna('unknown_crop')
    # What makes two records' quantities commensurable: the raw unit code,
    # plus the separately-asked size and condition where the form has them.
    # `_canon_unit` is size-agnostic, so its label is not enough to sum on.
    unit_key = pd.Series('', index=raw.index, dtype='string')
    for col in ('unit', 'size', 'condition'):
        if spec.get(col) is not None:
            unit_key = unit_key + '/' + raw[spec[col]].astype('string').fillna('')
    # Reported kg per one sold unit.  A non-positive value is read as "not
    # recorded", as for the harvest KgFactor (0 kg per unit is not a weight).
    if spec.get('conv') is not None:
        factor = pd.to_numeric(raw[spec['conv']], errors='coerce').astype('float64')
        factor = factor.where(factor > 0)
    else:
        factor = pd.Series(np.nan, index=raw.index, dtype='float64')
    sold_unit = _canon_units(
        dec[spec['unit']],
        where=f"crop_production {spec['fn']} {spec['unit']}",
        disposition='served with Unit_sold NA')
    if unit_override:
        # #1721 (ledger section 2): the W3 sale has its own raw unit code.
        # Change only the label, never the raw grouping key or factor.
        raw_unit = pd.to_numeric(raw[spec['unit']], errors='coerce')
        override_labels = raw_unit.map(unit_override)
        sold_unit = sold_unit.mask(override_labels.notna(), override_labels)
    out = pd.DataFrame({
        'i': raw['hhid'].apply(format_id).astype('string').values,
        'crop': crop.values,
        'source_row': source_row.values,
        'Quantity_sold': q.values,
        'Value_sold': v.values,
        'Unit_sold': sold_unit.values,
        'KgFactor_sold': factor.values,
        '_unit_key': unit_key.values,
    }, index=raw.index)
    answers = ['cropcode'] + _hh_sale_answer_columns(spec)
    if 'crop_number' in raw.columns:   # W3's roster line
        answers = ['crop_number'] + answers
    return out.join(raw[answers])


def hh_crop_sale_records(folder, crop_labels=None):
    """The sale records of one wave folder's A3.ii file (`_HH_SALE_SOURCE`)."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    spec = _HH_SALE_SOURCE[folder]
    fn = str(countries_root() / 'Nigeria' / folder / spec['fn'])
    raw = get_dataframe(fn, convert_categoricals=False)
    dec = get_dataframe(fn, convert_categoricals=True)
    return _hh_crop_sale_frame(
        raw, dec, spec,
        _crop_labels_from_anywhere() if crop_labels is None else crop_labels,
        unit_override=W3_HARVEST_UNIT_OVERRIDE if folder == '2015-16' else None)


def derive_hh_crop_sale_attachment(records, served):
    """Where each household-crop sale lands, and what it says there.

    Parameters
    ----------
    records : DataFrame
        `hh_crop_sale_records`: one row per A3.ii sale record.
    served : DataFrame
        Columns `i`, `plot_id`, `crop`, `production_obs`, `Quantity`, one row per
        SERVED harvest line of the wave.

    Returns
    -------
    DataFrame indexed by `(i, crop)`, one row per household and served crop:
    `plot_id`, `production_obs`, `Quantity_sold`, `Value_sold`, `Unit_sold`,
    `KgFactor_sold`, `Derivation`, `cause` ('one-states-harvest' /
    'several-state-harvest' / 'none-states-harvest' / 'no-served-row'),
    `n_records`.

    The rule, from the rulings on GH #843 (@ligon, 2026-11-03, 2026-11-04):

    * exactly one served row of that household and crop STATES A HARVEST -> that
      row's `plot_id` and `production_obs`, even where its other rows are explicit
      "did not harvest";
    * otherwise (two or more state one, or none does, or there is no row) ->
      `FARM_LEVEL` and `CROP_OBS_NA`.  Two lines of one plot are two rows here
      (GH #1433): the plot is known and the line is not, and the rule does not
      pick one.  CONTENTS.org has the count.

    A row states a harvest when its harvest `Quantity` is POSITIVE.  So:

    * a blank does not: no harvest quantity was recorded on the row;
    * a zero does not: a recorded zero is not a harvest, even under a YES;
    * an explicit "did not harvest" does not.  The screener (W3-W5 sa3iq3, W4
      sa3iiiq7, W5 sa3iiiq17) needs no separate read: every NO line in the files
      has a blank quantity, and every positive quantity sits under a YES.

    One household and crop can hold several records, because `harmonize_food`
    gives several codes one label (Yam--roots is 1120-1124) and W3's roster can
    repeat a code.  The sale is placed once per household and crop, so:

    * every record's quantity in one unit -> quantity and value are summed;
    * two units (raw code, size or condition differ) -> `Value_sold` is
      summed, since Naira add, and `Quantity_sold` / `Unit_sold` are NA: no sum
      across units is served.  The answers stay in `derivation_inputs`.

    `KgFactor_sold` is never summed or chosen between.  A one-record row carries
    its record's factor.  Agreement policy for a summed row, the canonical
    note's, as Mali's: every record must report the same factor, missingness
    included, or the row's is NA and its quantity stays.  A two-unit row's is NA.
    """
    keys = ['i', 'crop']
    grouped = records.groupby(keys, sort=True)
    out = pd.DataFrame({'n_records': grouped.size()})
    out['Value_sold'] = grouped['Value_sold'].sum(min_count=1)
    quantity = grouped['Quantity_sold'].sum(min_count=1)

    # Only a record that states a quantity has a unit to disagree about.
    stated = records[records['Quantity_sold'] > 0].groupby(keys)
    n_units = stated['_unit_key'].nunique().reindex(out.index, fill_value=0)
    out['Quantity_sold'] = quantity.where(n_units <= 1)
    out['Unit_sold'] = (stated['Unit_sold'].first().reindex(out.index)
                        .astype('string').where(n_units <= 1))
    factors = grouped['KgFactor_sold']
    out['KgFactor_sold'] = factors.first().where(
        (factors.nunique(dropna=False) == 1) & (n_units <= 1)).astype('float64')

    n_rows = served.groupby(keys).size().reindex(out.index, fill_value=0)
    stating = served[pd.to_numeric(served['Quantity'], errors='coerce') > 0]
    stating = stating.groupby(keys)
    n_stating = stating.size().reindex(out.index, fill_value=0)
    for level, otherwise in (('plot_id', FARM_LEVEL), ('production_obs', CROP_OBS_NA)):
        only = stating[level].first().reindex(out.index).astype('string')
        out[level] = only.where(n_stating == 1, otherwise)
    out['cause'] = 'none-states-harvest'
    out.loc[n_stating == 1, 'cause'] = 'one-states-harvest'
    out.loc[n_stating >= 2, 'cause'] = 'several-state-harvest'
    out.loc[n_rows == 0, 'cause'] = 'no-served-row'

    # A key per path.  A Farm-level row holding ONE record is a survey answer
    # at its own grain and the index discloses it, so it carries none.
    # Two keys on one row are '+'-joined in sorted order (derivations.py).
    picks = zip(n_stating == 1,
                (out['n_records'] > 1) & (n_units <= 1),
                n_units > 1)
    out['Derivation'] = pd.array(
        ['+'.join(sorted(k for k, on in zip(
            (_HH_SALE_SINGLE_ROW, _HH_SALE_SUMMED, _HH_SALE_TWO_UNITS), pick)
            if on)) or pd.NA for pick in picks], dtype='string')
    return out


def _attach_hh_crop_sales(t, out, records):
    """Place a wave's household-crop sales on `out`, the served frame.

    Each `(i, crop)` lands on exactly one row, by construction, so no sale is on
    two rows.
    """
    from lsms_library.transformations import U_UNKNOWN
    served = out.index.to_frame(index=False)[['i', 'plot_id', 'crop', 'production_obs']]
    # The new rows' index levels take the served frame's dtypes, so adding them
    # moves no pre-existing level's dtype.
    levels = {level: served[level].dtype for level in served.columns}
    served['Quantity'] = out['Quantity'].to_numpy()
    placed = derive_hh_crop_sale_attachment(records, served).reset_index()
    placed['t'] = t
    placed = placed.astype(levels)
    placed = placed.set_index(['t', 'i', 'plot_id', 'crop', 'production_obs'])

    out = out.copy()
    for col in ('Quantity_sold', 'Value_sold'):
        out[col] = pd.to_numeric(out[col], errors='coerce').astype('float64')
    sale_cols = ['Quantity_sold', 'Value_sold', 'Unit_sold', 'KgFactor_sold',
                 'Derivation']

    on_row = placed[placed['cause'] == 'one-states-harvest']
    for col in sale_cols:
        out.loc[on_row.index, col] = on_row[col]

    # No harvest, no month, no valuation and no annual/perennial answer: a
    # Farm-level row states the sale and nothing else.  `u` describes the
    # harvest Quantity, which the row does not have, so it is the missing-unit
    # sentinel; the sale's unit is in Unit_sold.
    farm = placed.loc[placed['cause'] != 'one-states-harvest', sale_cols].copy()
    for col in out.columns.difference(sale_cols):
        farm[col] = pd.Series(pd.NA, index=farm.index, dtype='object')
    farm['u'] = U_UNKNOWN
    for col in ('Quantity', 'KgFactor', 'Value_harvested', 'Quantity_kg',
                'percent_planted'):
        farm[col] = pd.Series(np.nan, index=farm.index, dtype='float64')
    for col in ('planting_month', 'harvest_start_month', 'harvest_month'):
        farm[col] = farm[col].astype('string')
    out['perennial'] = out['perennial'].astype('boolean')
    farm['perennial'] = farm['perennial'].astype('boolean')
    out = pd.concat([out, farm[out.columns]]).sort_index()
    assert out.index.is_unique, f'crop_production {t}: a sale reached two rows'
    return out


def _served_plot_crop_keys(folder, crop_labels):
    """`(i, plot_id, crop, production_obs, Quantity)` of a wave's served harvest
    lines, from source: the lines `crop_production_for_wave` keeps, a labelled crop
    and a household present.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    root = countries_root() / 'Nigeria' / folder
    spec = _HH_SALE_SOURCE[folder]
    pieces = []
    for fn, qty in spec['harvest']:
        raw = get_dataframe(str(root / fn), convert_categoricals=False)
        code = pd.to_numeric(raw['cropcode'], errors='coerce').astype('Int64')
        pieces.append(pd.DataFrame({
            'i': raw['hhid'].apply(format_id).astype('string').values,
            'plot_id': raw['plotid'].apply(format_id).astype('string').values,
            'crop': code.map(crop_labels).astype('string').values,
            'production_obs': _crop_line_observations(
                raw, 'cropcode', line=spec.get('line')).values,
            'Quantity': pd.to_numeric(raw[qty], errors='coerce').values,
        }))
    return pd.concat(pieces, ignore_index=True).dropna(subset=['i', 'crop'])


def _inputs_hh_crop_sale(wave, key):
    """The raw A3.ii answers behind the rows carrying `key`.

    One row per source record, at `(t, i, plot_id, crop, production_obs,
    source_row)`, so the frame joins to the served row on its first five levels.
    `source_row` is
    the zero-based row of the held release.  Several records can sit behind one
    served row, which is what a summed row is.  Original variable names.
    Re-reads the sources; nothing is cached.
    """
    folder = wave_folder_map.get(wave, wave)
    labels = _crop_labels_from_anywhere()
    records = hh_crop_sale_records(folder, labels)
    placed = derive_hh_crop_sale_attachment(
        records, _served_plot_crop_keys(folder, labels))
    carrying = placed[placed['Derivation'].str.contains(key, regex=False, na=False)]
    spec = _HH_SALE_SOURCE[folder]
    answers = ['cropcode'] + _hh_sale_answer_columns(spec)
    if 'crop_number' in records.columns:
        answers = ['crop_number'] + answers
    frame = records.merge(carrying[['plot_id', 'production_obs']].reset_index(),
                          on=['i', 'crop'])
    frame['t'] = PH_QUARTER[folder]
    return frame.set_index(['t', 'i', 'plot_id', 'crop', 'production_obs',
                            'source_row'])[answers]


def inputs_hh_crop_sale_single_row(wave):
    return _inputs_hh_crop_sale(wave, _HH_SALE_SINGLE_ROW)


def inputs_hh_crop_sale_records_summed(wave):
    return _inputs_hh_crop_sale(wave, _HH_SALE_SUMMED)


def inputs_hh_crop_sale_two_units(wave):
    return _inputs_hh_crop_sale(wave, _HH_SALE_TWO_UNITS)


# ---------------------------------------------------------------------
# plot_inputs (GAP 2) -- item-level reported agricultural inputs
# ---------------------------------------------------------------------
#
# Natural grain (t, i, plot_id, input, crop, input_obs): one row per seed line
# of the planting roster, and one per other input applied to a plot, in the
# post-planting / post-harvest input modules.  `input` is a
# harmonized input-type label (Seed / NPK / Urea / Organic Fertilizer /
# Other Inorganic Fertilizer / Pesticide / Herbicide / Animal Traction /
# Tractor-Machinery) carried on the harmonize_input categorical table.
# A `crop` index level (harmonize_food labels) disambiguates the multiple
# seed rows a plot can carry (one per crop); non-seed inputs are not
# crop-specific and carry crop = '(not crop-specific)' (GH #1119).
# `input_obs` (GH #2351) names the seed line, because harmonize_food folds several
# codes onto one label (the yams, 1120-1124) and the W1-W3 roster can repeat one
# code on a plot.  Same tokens, same helper as crop_production's `production_obs`
# (`_crop_line_observations`): `reported:crop_id:<cropid>` in W1-W3, where no
# `cropid` is blank or repeats within a plot, and `reported:crop_code:<code>` in
# W4/W5, where the code is unique within a plot.  Every other input has one row
# per plot, reduced over its channels, and carries CROP_OBS_NA.
# A private legacy crop key keeps the index free of nulls until assembly relabels.
#
# Stores REPORTED item-level fields ONLY:
#   input               harmonized input-type label (index)
#   crop                seed's crop (index; structural marker for non-seed inputs)
#   Quantity, u         reported quantity + native unit
#   Purchased           bool: any of this input acquired by purchase
#   Quantity_purchased  reported purchased quantity (where recorded)
#   Improved            bool (seed rows): improved / certified seed variety
# NO kg conversion, NO seed_kg / nitrogen_kg / any-use flags, NO fertilizer
# totals -- those are transformations.
#
# The Nigeria GHS input modules organise each input by ACQUISITION CHANNEL
# (left-over / free / commercial-1 / commercial-2), each channel its own
# quantity+unit triplet.  We keep ONE row per source line and input and sum
# the reported native-unit quantities across channels ONLY when they share
# a unit; otherwise we keep the channel with the largest reported quantity
# and carry its unit (mixed-unit channels can't be summed without a kg
# conversion, which is a transformation).  Purchased quantity is the sum of
# the commercial channels.  This keeps the row item-level and reported.

# Harmonized input-type labels (the `input` index axis).  Codes are an
# arbitrary stable enumeration registered in harmonize_input.
INPUT_SEED = 'Seed'
INPUT_NPK = 'NPK'
INPUT_UREA = 'Urea'
INPUT_FERT_OTHER = 'Other Inorganic Fertilizer'
INPUT_ORGANIC = 'Organic Fertilizer'
INPUT_PESTICIDE = 'Pesticide'
INPUT_HERBICIDE = 'Herbicide'
INPUT_ANIMAL = 'Animal Traction'
INPUT_TRACTOR = 'Tractor/Machinery'

NO_CROP = '(not crop-specific)'
_LEGACY_NO_CROP = 'n/a'  # old sort/dedup key, never the new structural label


def _seed_unit_label(unit_series, unit_dec, where=''):
    """Canonical unit label for a seed-quantity unit column.  `unit_dec`
    is the decoded-label Series (convert_categoricals=True); fall back to
    pd.NA where the unit is blank/junk (served U_UNKNOWN by
    `assemble_plot_inputs` where the row records an amount, NA where it
    records none).  An unplaceable LABEL is named, not folded
    silently (`_canon_units`)."""
    if unit_dec is not None:
        return _canon_units(unit_dec, canon=_canon_input_unit, where=where)
    return pd.Series(pd.NA, index=unit_series.index, dtype='string')


def _pick_channel(channels):
    """Collapse a list of (qty Series, unit Series) acquisition channels
    into ONE (Quantity, u) pair per row, reported-only:

    - If every non-null channel for a row shares the same unit label, sum
      the quantities (legitimate -- same native unit).
    - Otherwise keep the channel with the largest reported quantity and
      its unit (cannot sum across units without a kg conversion factor,
      which is a transformation).

    `channels` is a list of dicts {qty: Series(float), u: Series(string)},
    all aligned to a common index.  Returns (qty Series, u Series)."""
    if not channels:
        return None, None
    idx = channels[0]['qty'].index
    qty_out = pd.Series(pd.NA, index=idx, dtype='Float64')
    u_out = pd.Series(pd.NA, index=idx, dtype='string')

    qmat = pd.concat([c['qty'] for c in channels], axis=1)
    umat = pd.concat([c['u'] for c in channels], axis=1)
    qmat.columns = range(len(channels))
    umat.columns = range(len(channels))

    for ix in idx:
        qrow = qmat.loc[ix]
        urow = umat.loc[ix]
        mask = qrow.notna() & (qrow > 0)
        if not mask.any():
            # No positive quantity; keep first reported unit (if any) so a
            # recorded-but-zero / recorded-without-qty input still surfaces.
            present = urow[urow.notna()]
            if len(present):
                u_out.loc[ix] = present.iloc[0]
            # leave a single reported qty (possibly NaN) so the row exists
            present_q = qrow[qrow.notna()]
            if len(present_q):
                qty_out.loc[ix] = present_q.iloc[0]
            continue
        units = urow[mask].dropna().unique()
        if len(units) == 1:
            qty_out.loc[ix] = qrow[mask].sum()
            u_out.loc[ix] = units[0]
        else:
            # mixed units -> keep the single largest reported channel
            j = qrow[mask].astype(float).idxmax()
            qty_out.loc[ix] = qrow[j]
            u_out.loc[ix] = urow[j]
    return qty_out, u_out


#: The crop list's "OTHER (SPECIFY)" in 2010-11.
OTHER_CROP_CODE = 9999
SEED_NAMED_CROP_KEY = 'Nigeria::plot_inputs::seed-named-crop-blank-code'


def derive_seed_named_crop(label, code, name, seed_used, other):
    """(crop label, mask) with ``other`` where a used seed line names its crop but has no code.

    A blank code whose name (``s11eq1``) is filled in and whose seed-use answer
    (``s11eq3``) is yes is read as "other (specify)" left uncoded (GH #2374).
    A blank code without a name, or on a line that used no seed, stays unlabelled.
    """
    named = name.astype('string').str.strip().fillna('').ne('')
    used = pd.to_numeric(seed_used, errors='coerce').eq(1).fillna(False)
    take = (code.isna() & named & used).astype(bool)
    return label.mask(take, other), take


def inputs_seed_named_crop(wave='2010-11'):
    """The 2010-11 seed lines ``SEED_NAMED_CROP_KEY`` serves, as recorded, on their served key."""
    from lsms_library.local_tools import get_dataframe
    if wave not in ('2010-11', '2010Q3'):
        raise ValueError(f'{SEED_NAMED_CROP_KEY} applies only to 2010-11, not {wave!r}')
    raw = get_dataframe(_data_path('2010-11', 'Post Planting Wave 1/Agriculture/'
                                   'sect11e_plantingw1.dta'), convert_categoricals=False)
    labels = _crop_labels_from_anywhere()
    code = pd.to_numeric(raw['s11eq2'], errors='coerce').astype('Int64')
    crop, take = derive_seed_named_crop(code.map(labels).astype('string'), code, raw['s11eq1'],
                                        raw['s11eq3'], labels[OTHER_CROP_CODE])
    out = raw.loc[take, ['hhid', 'plotid', 'cropid', 's11eq1', 's11eq2', 's11eq3', 's11eq6a',
                         's11eq6b', 's11eq10a', 's11eq10b', 's11eq14']].copy()
    out.index = pd.MultiIndex.from_arrays(
        [[PP_QUARTER['2010-11']] * len(out), out['hhid'].map(format_id),
         out['plotid'].map(format_id), [INPUT_SEED] * len(out), crop[take],
         _crop_line_observations(raw, 's11eq2', line='cropid')[take]],
        names=['t', 'i', 'plot_id', 'input', 'crop', 'input_obs'])
    return out


def seed_rows_for_wave(df, dec, hhid, plot, crop, channels, crop_labels,
                       purchased_idx=None, improved=None, purchase_screen=None,
                       seed_used=None, line=None, crop_name=None):
    """Build item-level seed rows (input='Seed') for one wave.

    Parameters
    ----------
    df, dec : raw / decoded seed-module DataFrames (same row order).
    hhid, plot, crop : column names for household, plot, cropcode.
    channels : list of dicts describing each acquisition channel:
        {qty: 'col', unit: 'col', purchased: bool}
        `unit` is decoded via `dec` -> _canon_unit.
    crop_labels : {int cropcode: Preferred Label}.
    purchased_idx : list[int] | None
        Indices into `channels` that are purchase (commercial) channels;
        their summed quantity is Quantity_purchased and Purchased=True when
        positive.  None -> infer from channel['purchased'].
    improved : Series aligned to df (nullable boolean) | None.
    purchase_screen : Series aligned to df | None
        The plot's purchase question (W1-W3 ``s11eq14``, 1 yes / 2 no).
        Purchased is True on yes or a positive purchased quantity, False on
        an explicit no, NA on a blank (GH #2273, ruled 2026-12-22, the
        #1183 rule).  None (W4/W5, no purchase question at this grain):
        True on a positive purchased quantity, False on a recorded zero, NA
        where none is recorded.
    seed_used : Series aligned to df | None
        The line's seed-use question (W1-W3 ``s11eq3``, 1 yes / 2 no).  A
        line answered yes is kept by ``assemble_plot_inputs`` even when it
        records nothing else: "seed used, amount unknown" (maintainer ruling
        2026-12-23, after the GH #2273 review). The private ``_seed_used``
        carries the answer until assembly decides which lines to keep.
        Retained lines expose it as ``Applied`` (GH #2252). W4/W5 have no
        such question at this grain.
    line : str | None
        The roster's own line id (W1-W3 ``cropid``), which names the row in
        ``input_obs`` (GH #2351).  None (W4/W5): the file ships none, and the
        crop code names the line.  See ``_crop_line_observations``.
    crop_name : str | None
        The column that holds the crop's name (2010-11 ``s11eq1``).  A used
        line with a name and no code is served as "other (specify)" and carries
        ``SEED_NAMED_CROP_KEY``.  See ``derive_seed_named_crop``.

    Returns a DataFrame with columns
        [i, plot, input, crop, input_obs, Quantity, u, Purchased,
         Quantity_purchased, Improved], plus the private ``_crop_label`` (and
         ``_seed_used``).
    """
    i = df[hhid].apply(format_id)
    plot_id = df[plot].apply(format_id)
    crop_code = pd.to_numeric(df[crop], errors='coerce').astype('Int64')
    crop_lab = crop_code.map(crop_labels).astype('string')
    named = None
    if crop_name is not None:
        crop_lab, named = derive_seed_named_crop(
            crop_lab, crop_code, df[crop_name], seed_used, crop_labels[OTHER_CROP_CODE])

    chan_pairs = []
    purch_qtys = []
    for k, ch in enumerate(channels):
        q = (pd.to_numeric(df[ch['qty']], errors='coerce').astype('Float64')
             if ch['qty'] in df.columns
             else pd.Series(pd.NA, index=df.index, dtype='Float64'))
        u = (_seed_unit_label(df[ch['unit']],
                              dec[ch['unit']] if ch['unit'] in dec.columns else None,
                              where=f"plot_inputs Seed {ch['unit']}")
             if ch.get('unit') else pd.Series(pd.NA, index=df.index, dtype='string'))
        q.index = df.index
        u.index = df.index
        chan_pairs.append({'qty': q, 'u': u})
        is_purch = ch.get('purchased', False) if purchased_idx is None else (k in purchased_idx)
        if is_purch:
            purch_qtys.append(q)

    qty, u = _pick_channel(chan_pairs)

    if purch_qtys:
        pq = pd.concat(purch_qtys, axis=1).sum(axis=1, min_count=1)
        pq = pd.Series(pq.values, index=df.index, dtype='Float64')
    else:
        pq = pd.Series(pd.NA, index=df.index, dtype='Float64')
    # GH #2273: a missing purchased quantity is not an observed "no".  The
    # old where-chain read an NA condition as False and served False there.
    purchased = pd.Series(pd.NA, index=df.index, dtype='boolean')
    if purchase_screen is None:
        purchased = purchased.mask((pq == 0).fillna(False).astype(bool), False)
    else:
        screen = pd.to_numeric(pd.Series(purchase_screen).reindex(df.index),
                               errors='coerce')
        purchased = purchased.mask(screen.eq(2).fillna(False).astype(bool), False)
        purchased = purchased.mask(screen.eq(1).fillna(False).astype(bool), True)
    purchased = purchased.mask((pq > 0).fillna(False).astype(bool), True)

    out = pd.DataFrame({
        'i': i.values,
        'plot_id': plot_id.values,
        'input': INPUT_SEED,
        'crop': crop_lab.values,
        'input_obs': _crop_line_observations(df, crop, line=line).values,
        'Quantity': pd.Series(qty.values, dtype='Float64'),
        'u': pd.Series(u.values, dtype='string'),
        'Purchased': pd.Series(purchased.values, dtype='boolean'),
        'Quantity_purchased': pd.Series(pq.values, dtype='Float64'),
    })
    if improved is not None:
        out['Improved'] = pd.Series(improved.reindex(df.index).values,
                                    dtype='boolean')
    else:
        out['Improved'] = pd.Series(pd.NA, index=out.index, dtype='boolean')
    if seed_used is not None:
        used = pd.to_numeric(pd.Series(seed_used).reindex(df.index), errors='coerce')
        out['_seed_used'] = used.map({1: True, 2: False}).astype('boolean').array
    if named is not None:
        out['Derivation'] = (pd.Series(pd.NA, index=out.index, dtype='string')
                             .mask(named.to_numpy(), SEED_NAMED_CROP_KEY))
    # Keep only rows with a household, a plot, and a resolved crop.
    out = out[out['i'].notna() & out['plot_id'].notna() & out['crop'].notna()]
    # Crop-specific provenance is attached only AFTER the old eligibility gate.
    # Missing/unmapped lookups are not made eligible by a nonmissing marker.
    out['_crop_label'] = out['crop']
    return out


class FertilizerChannelError(Exception):
    """A W1-W3 fertilizer channel whose columns are not, by the file's own
    labels, a fertilizer type and a quantity (GH #2373).  An `Exception`, not a
    `ValueError`: the build stops; it must never read as a failed build."""


class FertilizerChannelWarning(UserWarning):
    """Positive fertilizer amounts with no type answer: not served, counted."""


def _name_lines(frame, mask, cols, limit=5):
    """'household 1; plot 2; crop X | ...' for the first `limit` rows under
    `mask`, so a refusal or a count names the source lines it is about."""
    cols = {c: label for c, label in cols.items() if c in frame.columns}
    rows = frame.loc[mask, list(cols)].head(limit)
    names = ['; '.join(f'{label} {value}' for label, value in zip(cols.values(), r)
                       if not pd.isna(value)) for r in rows.itertuples(index=False)]
    more = int(mask.sum()) - len(names)
    return ' | '.join(names) + (f' | and {more} more' if more > 0 else '')


def _fert_type_label(value):
    """A type value label as `fert_rows_long_typed` matches it: the code prefix
    dropped, case folded, spaces collapsed (W1 'npk', W2 'NPK', W3 '1. NPK')."""
    if pd.isna(value):
        return pd.NA
    text = re.sub(r'^\s*\d+\s*\.\s*', '', str(value))
    return re.sub(r'\s+', ' ', text).strip().casefold()


#: How a refusal names a plot_inputs line (GH #2351 review, note 2).
_LINE_NAMES = {'i': 'household', 'plot_id': 'plot', 'input': 'input',
               'crop': 'crop', 'input_obs': 'line'}


#: Fertilizer TYPE label -> harmonized input (W1-W3, one type per channel).
#: The type columns' own value labels, matched by label, never by code (GH
#: #2373): W1 {1 npk, 2 urea, 3 composite manure, 4 other (specify)}, W2 the
#: same capitalised, W3 with the code prefixed ('1. NPK').  Composite manure is
#: an organic fertilizer; harmonize_input names "other (specify)" Other
#: Inorganic Fertilizer.  A type answer whose label is not here stops the build.
FERT_TYPE_LABELS = {'npk': INPUT_NPK, 'urea': INPUT_UREA,
                    'composite manure': INPUT_ORGANIC,
                    'other (specify)': INPUT_FERT_OTHER}

#: The 2012-13 free fertilizer amount, read as hundredths of a kilogram
#: (ruling 2026-12-23, GH #2373); the registry entry is in _/derivations.yml.
W2_FREE_FERT_KEY = 'Nigeria::plot_inputs::w2-free-fertilizer-hundredths'
#: Positive amounts with no type answer: not served (rows: 0).
FERT_UNTYPED_KEY = 'Nigeria::plot_inputs::fertilizer-untyped-not-served'
FERT_PAYMENT_KEY = 'Nigeria::plot_inputs::fertilizer-payment-sum'

# GH #2390. W3 Q12 and Q24 exclude the e-wallet purchase. Keep its answers
# on their own line, even where the ordinary purchase has the same type.
W3_EWALLET = dict(type='s11dq5b', qty='s11dq5c1', unit='s11dq5c2',
                  value='s11dq5d', purchased=True)

#: W1-W3 fertilizer, one type answer and one amount per acquisition channel
#: (left over, free, first and second purchase): {folder: (file under Data/,
#: channels)}.  _/plot_inputs.py builds from these, and the derivation inputs
#: below read them, so the two cannot read different columns.  W2 asks who paid
#: before each purchase (Q13, Q25), so its purchase questions sit later than
#: W1's: type/kg Q15/Q16 from the first source, Q27/Q28 from the second
#: (questionnaire pp. 20 and 22; GH #2373).  A channel's `derivation` names the
#: registered rule its amount passes through (_CHANNEL_DERIVATIONS).
FERT_LONG_SOURCES = {
    '2010-11': ('Post Planting Wave 1/Agriculture/sect11d_plantingw1.dta', [
        dict(type='s11dq3', qty='s11dq4', unit=None, purchased=False),
        dict(type='s11dq7', qty='s11dq8', unit=None, purchased=False),
        dict(type='s11dq14', qty='s11dq15', unit=None, purchased=True, value='s11dq18'),
        # W1 form pp. 17–18. The Q29 variable label names seed transport in error.
        dict(type='s11dq25', qty='s11dq26', unit=None, purchased=True, value='s11dq29'),
    ]),
    '2012-13': ('Post Planting Wave 2/Agriculture/sect11d_plantingw2.dta', [
        dict(type='s11dq3', qty='s11dq4', unit=None, purchased=False),
        dict(type='s11dq7', qty='s11dq8', unit=None, purchased=False,
             derivation=W2_FREE_FERT_KEY),
        dict(type='s11dq15', qty='s11dq16', unit=None, purchased=True, value='s11dq19'),
        dict(type='s11dq27', qty='s11dq28', unit=None, purchased=True, value='s11dq29'),
    ]),
    '2015-16': ('secta11d_harvestw3.dta', [
        dict(type='s11dq3', qty='s11dq4a', unit='s11dq4b', purchased=False),
        dict(type='sect11dq7', qty='sect11dq8a', unit='sect11dq8b', purchased=False),
        dict(type='s11dq15', qty='s11dq16a', unit='s11dq16b', purchased=True, value='s11dq19'),
        dict(type='s11dq27', qty='s11dq28a', unit='s11dq28b', purchased=True, value='s11dq29'),
    ]),
}


def derive_w2_free_fertilizer_kg(s11dq8):
    """Kilograms of free fertilizer from 2012-13's `s11dq8`: the answer / 100.

    The form asks for kilograms, but every one of the 52 positive answers is a
    multiple of 100, 20 of them 5,000, and per hectare they come to 100 times
    what W1, W3 and W2's own purchases report; divided by 100 the median is one
    50 kg bag.  No document says so: the factor is a modelling choice (ruling
    2026-12-23, GH #2373; evidence in Nigeria/_/CONTENTS.org).  A positive
    answer that is not a multiple of 100 stops the build, because then the file
    is not the one this rule was measured on.
    """
    q = pd.to_numeric(s11dq8, errors='coerce').astype('Float64')
    off = (q.fillna(0) > 0) & (q.fillna(0) % 100 != 0)
    if off.any():
        raise FertilizerChannelError(
            f"plot_inputs fertilizer s11dq8: {int(off.sum())} positive free amounts are "
            f"not multiples of 100 ({sorted(q[off].astype(float).tolist())[:8]}), so "
            f"{W2_FREE_FERT_KEY} no longer describes this file")
    return q / 100


#: The rule behind each channel `derivation` key.
_CHANNEL_DERIVATIONS = {W2_FREE_FERT_KEY: derive_w2_free_fertilizer_kg}


def _fert_answered(raw_type):
    """A type column holds an answer: not missing, not blank."""
    return raw_type.notna() & raw_type.astype('string').str.strip().ne('').fillna(False)


def _fert_untyped(df, ch):
    """A positive amount on this channel with no type answer: the lines
    `fert_rows_long_typed` does not serve and `inputs_fertilizer_untyped_not_served`
    returns."""
    q = pd.to_numeric(df[ch['qty']], errors='coerce')
    return (q.fillna(0) > 0) & ~_fert_answered(df[ch['type']])


def derive_fertilizer_payment_sum(bills):
    """Total in naira only if every purchase of this type has a payment.

    A recorded zero counts. A partial sum would understate the purchase.
    """
    return bills.sum(min_count=max(1, len(bills)))


def _fert_number(df, dec, column):
    """Require an amount rather than the label of a coded answer."""
    if not all(column in frame and pd.api.types.is_numeric_dtype(frame[column])
               for frame in (df, dec)):
        raise FertilizerChannelError(f'plot_inputs fertilizer: expected numeric {column}')
    return df[column].astype('Float64')


def fert_rows_long_typed(df, dec, hhid, plot, channels, type_labels):
    """Build fertilizer rows for waves where each acquisition channel
    records a fertilizer TYPE code + a single quantity/unit (W1/W2/W3).

    For each channel (left-over/free/commercial), the row's type is the
    VALUE LABEL its 'type' column carries in this file, matched through
    `type_labels` ({label: input}, labels as `_fert_type_label` spells
    them), never the bare code (GH #2373); rows are grouped to ONE row per
    (plot, type), summing same-unit quantities across the channels that
    resolved to that type.

    A channel the file does not label as a type and a quantity stops the
    build (`FertilizerChannelError`): a missing column, a type answer whose
    label names no fertilizer type, or a quantity column that is not an
    unlabelled number.  So a channel read one question early cannot pass.
    A plot that appears on two rows of the file stops the build too: rows are
    grouped by (plot, type) below, which would sum the two silently.  A
    positive amount with no type answer is not served and is counted, with
    its lines named, in a `FertilizerChannelWarning`
    (`Nigeria::plot_inputs::fertilizer-untyped-not-served`).  A channel with a
    `derivation` key passes its amount through that registered rule, and every
    row whose Quantity takes such an amount carries the key in `Derivation`.

    df  : raw frame (convert_categoricals=False; numeric type/qty codes).
    dec : decoded frame (convert_categoricals=True; type and unit LABELS).
    channels : list of dicts {qty, unit, type, purchased}, optionally with
    the payment column in `value` on each purchase channel (GH #2390).
    Returns DataFrame [i, plot, input, crop, Quantity, u, Purchased,
    Quantity_purchased, Improved]. When payment fields are specified, also
    return Unit_purchased and Value_purchased. Use may be in another unit.
    """
    i = df[hhid].apply(format_id)
    plot_id = df[plot].apply(format_id)
    base = pd.DataFrame({'i': i.values, 'plot_id': plot_id.values},
                        index=df.index)
    keyed = base.notna().all(axis=1)
    repeated = keyed & base.duplicated(keep=False)
    if repeated.any():
        raise FertilizerChannelError(
            f"plot_inputs fertilizer: {int((keyed & base.duplicated()).sum())} plots appear on "
            "more than one row of the file, and would be summed: "
            + _name_lines(base, repeated, {'i': 'household', 'plot_id': 'plot'}))

    # Build a per-channel long frame, then split by resolved type label.
    bills = any(ch.get('value') for ch in channels)
    chan_frames = []
    for ch in channels:
        where = f"plot_inputs fertilizer {ch['type']}/{ch['qty']}"
        missing = [c for c in (ch['type'], ch['qty']) if c not in df.columns]
        if missing:
            raise FertilizerChannelError(f"{where}: no column {missing} in the file")
        if not (pd.api.types.is_numeric_dtype(df[ch['qty']])
                and pd.api.types.is_numeric_dtype(dec[ch['qty']])):
            raise FertilizerChannelError(
                f"{where}: {ch['qty']} is not an unlabelled number (raw "
                f"{df[ch['qty']].dtype}, decoded {dec[ch['qty']].dtype}), so it "
                "is not a quantity")
        answered = _fert_answered(df[ch['type']])
        typ = dec[ch['type']].map(_fert_type_label).map(type_labels).astype('string')
        unmatched = answered & typ.isna()
        if unmatched.any():
            seen = dec.loc[unmatched, ch['type']].astype('string').value_counts()
            raise FertilizerChannelError(
                f"{where}: {int(unmatched.sum())} type answers name no fertilizer "
                f"type in {sorted(type_labels)}: {dict(seen.head(8))}")
        q = pd.to_numeric(df[ch['qty']], errors='coerce').astype('Float64')
        untyped = _fert_untyped(df, ch)
        if untyped.any():
            import warnings
            named = base.assign(amount=q)
            warnings.warn(FertilizerChannelWarning(
                f"{where}: {int(untyped.sum())} positive amounts have no type answer "
                "and are not served: " + _name_lines(
                    named, untyped, {'i': 'household', 'plot_id': 'plot',
                                     'amount': 'amount'}, limit=10)), stacklevel=2)
        key = ch.get('derivation')
        if key is not None:
            if key not in _CHANNEL_DERIVATIONS:
                raise FertilizerChannelError(f"{where}: no rule registered for {key}")
            q = _CHANNEL_DERIVATIONS[key](q)
        u = (_canon_units(dec[ch['unit']], canon=_canon_input_unit,
                          where=f"plot_inputs fertilizer {ch['unit']}")
             if ch.get('unit') and ch['unit'] in dec.columns
             else pd.Series('Kg', index=df.index, dtype='string'))
        part = pd.DataFrame({
            'i': base['i'].values, 'plot_id': base['plot_id'].values,
            'type': typ.values, 'qty': q.values, 'u': u.values,
            'purchased': bool(ch.get('purchased', False)),
            'derivation': pd.Series(key, index=df.index, dtype='string').values,
        }, index=df.index)
        if bills and ch.get('purchased'):
            if not ch.get('value') or (ch.get('unit') and ch['unit'] not in dec):
                raise FertilizerChannelError(f'{where}: missing payment or unit column')
            part['payment'] = _fert_number(df, dec, ch['value'])
            # W1/W2 specify kg in the question. Do not infer a unit on
            # a blank amount. W3 has its own unit answers.
            part['purchase_unit'] = u if ch.get('unit') else u.where(q.notna())
        chan_frames.append(part)
    if not chan_frames:
        return pd.DataFrame(columns=['i', 'plot_id', 'input', 'crop', 'Quantity',
                                     'u', 'Purchased', 'Quantity_purchased',
                                     'Improved'])
    long = pd.concat(chan_frames, ignore_index=True)
    long = long[long['type'].notna() & long['i'].notna() & long['plot_id'].notna()]

    # One row per (i, plot, type): sum same-unit quantities, purchased = any
    # positive purchased-channel quantity.  A row whose Quantity takes an amount
    # a channel rule produced carries that rule's key (summed with a purchase
    # or not); the column exists only where a channel has a rule.
    stamps = bills or any(ch.get('derivation') for ch in channels)
    recs = []
    for (i_, p_, typ), g in long.groupby(['i', 'plot_id', 'type']):
        gg = g[g['qty'].notna() & (g['qty'] > 0)]
        used = gg
        if len(gg):
            units = gg['u'].dropna().unique()
            if len(units) == 1:
                qty = gg['qty'].sum(); uu = units[0]
            else:
                row = gg.loc[gg['qty'].astype(float).idxmax()]
                qty = row['qty']; uu = row['u']
                used = gg.loc[[row.name]]
        else:
            qty = pd.NA
            uu = g['u'].dropna().iloc[0] if g['u'].notna().any() else pd.NA
        pq = g.loc[g['purchased'] & g['qty'].notna(), 'qty']
        pqsum = pq.sum() if len(pq) else pd.NA
        purchased = (pd.NA if (pqsum is pd.NA or pd.isna(pqsum))
                     else (True if pqsum > 0 else False))
        rec = {'i': i_, 'plot_id': p_, 'input': typ,
               'crop': _LEGACY_NO_CROP, '_crop_label': NO_CROP,
               'Quantity': qty, 'u': uu, 'Purchased': purchased,
               'Quantity_purchased': pqsum, 'Improved': pd.NA}
        if stamps:
            from lsms_library.derivations import union_keys
            rec['Derivation'] = union_keys(used['derivation'])
        if bills:
            purchases = g.loc[g['purchased']]
            units = purchases['purchase_unit'].dropna().unique()
            if len(units) > 1:
                raise FertilizerChannelError(
                    'plot_inputs fertilizer: cannot sum purchases in different units')
            rec['Unit_purchased'] = units[0] if len(units) else pd.NA
            total = derive_fertilizer_payment_sum(purchases['payment'])
            rec['Value_purchased'] = total
            if len(purchases) > 1 and pd.notna(total):
                rec['Derivation'] = union_keys([rec['Derivation'], FERT_PAYMENT_KEY])
        recs.append(rec)
    out = pd.DataFrame.from_records(recs)
    if len(out):
        if stamps:
            out['Derivation'] = out['Derivation'].astype('string')
        if bills:
            out['Value_purchased'] = out['Value_purchased'].astype('Float64')
            out['Unit_purchased'] = out['Unit_purchased'].astype('string')
        out['Quantity'] = out['Quantity'].astype('Float64')
        out['Quantity_purchased'] = out['Quantity_purchased'].astype('Float64')
        out['u'] = out['u'].astype('string')
        out['Purchased'] = out['Purchased'].astype('boolean')
        out['Improved'] = out['Improved'].astype('boolean')
    return out


def w3_ewallet_rows(raw, dec, source_ref):
    """One separately keyed purchase and use per typed W3 e-wallet answer."""
    if not isinstance(source_ref, str) or not re.fullmatch(
            r'dvc:secta11d_harvestw3\.dta:[0-9a-f]{64}', source_ref):
        raise FertilizerChannelError('W3 e-wallet lines require the secta11d release sidecar')
    out = fert_rows_long_typed(raw, dec, 'hhid', 'plotid', [W3_EWALLET], FERT_TYPE_LABELS)
    if out.empty:
        return out
    # Positions in the complete file, before any filter or sorting.
    plots = _fert_line_index(raw, '2015-16').droplevel('t')
    pos = plots.get_indexer(pd.MultiIndex.from_frame(out[['i', 'plot_id']]))
    if (pos < 0).any():
        raise FertilizerChannelError('W3 e-wallet line has no source plot')
    out['input_obs'] = [f'row:{source_ref}:{p}/field:s11dq5c1' for p in pos]
    return out


def _fert_long_lines(wave):
    """The W1-W3 fertilizer file of `wave` (a folder), raw and decoded, with its
    channels, as `_/plot_inputs.py` reads them."""
    from lsms_library.local_tools import get_dataframe
    if wave not in FERT_LONG_SOURCES:
        raise ValueError(f'no W1-W3 fertilizer file for {wave!r}')
    file, channels = FERT_LONG_SOURCES[wave]
    raw = get_dataframe(_data_path(wave, file), convert_categoricals=False)
    dec = get_dataframe(_data_path(wave, file), convert_categoricals=True)
    return raw, dec, channels


def _fert_line_index(raw, wave, extra=None):
    arrays = [[PP_QUARTER[wave]] * len(raw), raw['hhid'].map(format_id).tolist(),
              raw['plotid'].map(format_id).tolist()]
    names = ['t', 'i', 'plot_id']
    if extra is not None:
        arrays.append(list(extra)); names.append(extra.name)
    return pd.MultiIndex.from_arrays(arrays, names=names)


def inputs_w2_free_fertilizer_hundredths(wave):
    """Every 2012-13 line whose free fertilizer amount `s11dq8` the rule divided,
    with the answer as recorded, its type (`s11dq7`, code and label) and the
    line's other three channels, so the served Quantity can be rebuilt: the
    channels whose type matches the row's input, summed, the free one / 100.
    Indexed (t, i, plot_id, input) as the served rows are."""
    raw, dec, channels = _fert_long_lines(wave)
    free = [ch for ch in channels if ch.get('derivation') == W2_FREE_FERT_KEY]
    if len(free) != 1:
        raise ValueError(f'{W2_FREE_FERT_KEY}: {wave!r} has no free channel under the rule')
    free = free[0]
    q = pd.to_numeric(raw[free['qty']], errors='coerce')
    take = (q.fillna(0) > 0) & _fert_answered(raw[free['type']])
    cols = ['hhid', 'plotid'] + [c for ch in channels for c in (ch['type'], ch['qty'])]
    trace = raw.loc[take, cols].copy()
    trace[free['type'] + '_label'] = dec.loc[take, free['type']].astype('string')
    trace['free_kg'] = derive_w2_free_fertilizer_kg(trace[free['qty']])
    served = dec.loc[take, free['type']].map(_fert_type_label).map(FERT_TYPE_LABELS)
    trace.index = _fert_line_index(raw.loc[take], wave,
                                   pd.Series(served.values, name='input'))
    return trace.sort_index()


def inputs_fertilizer_payment_sum(wave):
    """Both commercial purchases of one type, including incomplete pairs."""
    raw, dec, channels = _fert_long_lines(wave)
    purchases = [ch for ch in channels if ch['purchased']]
    left, right = (dec[ch['type']].map(_fert_type_label).map(FERT_TYPE_LABELS)
                   for ch in purchases)
    paired = left.notna() & left.eq(right)
    cols = ['hhid', 'plotid'] + [ch[k] for ch in purchases
                               for k in ('type', 'qty', 'unit', 'value') if ch.get(k)]
    trace = raw.loc[paired, cols].copy()
    trace['complete'] = trace[[ch['value'] for ch in purchases]].notna().all(axis=1)
    trace.index = _fert_line_index(trace, wave, left.loc[paired].rename('input'))
    return trace.sort_index()


def inputs_fertilizer_untyped_not_served(wave):
    """The W1-W3 fertilizer lines with a positive amount and no type answer,
    which `fert_rows_long_typed` does not serve: the whole source line, under
    its own variable names, once per such channel (`channel` names the amount's
    variable).  The predicate is the build's own (`_fert_untyped`)."""
    raw, _, channels = _fert_long_lines(wave)
    if wave == '2015-16':
        channels = [*channels, W3_EWALLET]
    parts = []
    for ch in channels:
        hit = raw.loc[_fert_untyped(raw, ch)].copy()
        hit.index = _fert_line_index(hit, wave, pd.Series([ch['qty']] * len(hit), name='channel'))
        parts.append(hit)
    return pd.concat(parts).sort_index()


def fert_rows_wide_typed(df, dec, hhid, plot, specs):
    """Build fertilizer rows for waves where each TYPE has its own
    quantity/unit columns (W4/W5: NPK / Urea / other / organic).

    df  : raw frame (numeric quantity codes).
    dec : decoded frame (unit LABELS).
    specs : list of dicts {input, qty, unit}.  One output row per (plot,
    input) where the type's quantity is recorded.
    """
    i = df[hhid].apply(format_id)
    plot_id = df[plot].apply(format_id)
    pieces = []
    for sp in specs:
        if sp['qty'] not in df.columns:
            continue
        q = pd.to_numeric(df[sp['qty']], errors='coerce').astype('Float64')
        u = (_canon_units(dec[sp['unit']], canon=_canon_input_unit,
                          where=f"plot_inputs {sp['input']} {sp['unit']}")
             if sp.get('unit') and sp['unit'] in dec.columns
             else pd.Series('Kg', index=df.index, dtype='string'))
        piece = pd.DataFrame({
            'i': i.values, 'plot_id': plot_id.values, 'input': sp['input'],
            'crop': _LEGACY_NO_CROP, '_crop_label': NO_CROP,
            'Quantity': q.values, 'u': u.values,
            'Purchased': pd.Series(pd.NA, index=df.index, dtype='boolean').values,
            'Quantity_purchased': pd.Series(pd.NA, index=df.index, dtype='Float64').values,
            'Improved': pd.Series(pd.NA, index=df.index, dtype='boolean').values,
        }, index=df.index)
        if sp.get('purchase_qty'):
            bought = _fert_number(df, dec, sp['purchase_qty'])
            unit = sp['purchase_unit']
            if unit not in dec:
                raise FertilizerChannelError(f'plot_inputs fertilizer: no column {unit}')
            piece['Purchased'] = bought.gt(0)
            piece['Quantity_purchased'] = bought
            piece['Unit_purchased'] = _canon_units(
                dec[unit], canon=_canon_input_unit, where=f'plot_inputs fertilizer {unit}')
            piece['Value_purchased'] = _fert_number(df, dec, sp['value'])
            if ((bought.notna() | piece['Value_purchased'].notna()) & q.isna()).any():
                raise FertilizerChannelError('W3 organic purchase without its use row')
        # keep rows where the type's quantity was recorded (>0 or non-null)
        piece = piece[piece['Quantity'].notna()]
        pieces.append(piece)
    if not pieces:
        return pd.DataFrame(columns=['i', 'plot_id', 'input', 'crop', 'Quantity',
                                     'u', 'Purchased', 'Quantity_purchased',
                                     'Improved'])
    out = pd.concat(pieces, ignore_index=True)
    out = out[out['i'].notna() & out['plot_id'].notna()]
    return out


def chem_rows(df, dec, hhid, plot, specs):
    """Build pesticide / herbicide / animal-traction rows carrying the
    REPORTED quantity (chemical quantity+unit, or animal-traction days).

    df  : raw frame (numeric used/qty codes).
    dec : decoded frame (unit LABELS).
    specs : list of dicts; each must record a reported quantity so the row
    is an item, NOT a bare any-use flag:
        {input, qty, unit}            -> chemical quantity + decoded unit
        {input, qty_cols, u_label}    -> sum of numeric day/count columns
                                         carried with a fixed unit label
    A row is emitted only where a positive reported quantity exists
    (so rows are genuine reported items, never collapse-max use flags).
    """
    i = df[hhid].apply(format_id)
    plot_id = df[plot].apply(format_id)
    pieces = []
    for sp in specs:
        if sp.get('qty_cols'):
            cols = [c for c in sp['qty_cols'] if c in df.columns]
            if cols:
                q = (pd.concat([pd.to_numeric(df[c], errors='coerce')
                                for c in cols], axis=1)
                     .sum(axis=1, min_count=1).astype('Float64'))
            else:
                q = pd.Series(pd.NA, index=df.index, dtype='Float64')
            u = pd.Series(sp.get('u_label'), index=df.index, dtype='string')
        else:
            q = (pd.to_numeric(df[sp['qty']], errors='coerce').astype('Float64')
                 if sp.get('qty') in df.columns
                 else pd.Series(pd.NA, index=df.index, dtype='Float64'))
            if sp.get('unit') and sp['unit'] in dec.columns:
                u = _canon_units(dec[sp['unit']], canon=_canon_input_unit,
                                 where=f"plot_inputs {sp['input']} {sp['unit']}")
            else:
                u = pd.Series(pd.NA, index=df.index, dtype='string')
        q.index = df.index
        u.index = df.index
        # Emit ONLY where a positive reported quantity exists.
        emit = (q.fillna(0) > 0)
        piece = pd.DataFrame({
            'i': i.values, 'plot_id': plot_id.values, 'input': sp['input'],
            'crop': _LEGACY_NO_CROP, '_crop_label': NO_CROP,
            'Quantity': q.values, 'u': u.values,
            'Purchased': pd.Series(pd.NA, index=df.index, dtype='boolean').values,
            'Quantity_purchased': pd.Series(pd.NA, index=df.index, dtype='Float64').values,
            'Improved': pd.Series(pd.NA, index=df.index, dtype='boolean').values,
        }, index=df.index)
        piece = piece[emit.values]
        pieces.append(piece)
    if not pieces:
        return pd.DataFrame(columns=['i', 'plot_id', 'input', 'crop', 'Quantity',
                                     'u', 'Purchased', 'Quantity_purchased',
                                     'Improved'])
    out = pd.concat(pieces, ignore_index=True)
    out = out[out['i'].notna() & out['plot_id'].notna()]
    return out


W5_INPUT_WINDOW_KEY = 'Nigeria::plot_inputs::w5-inputs-since-last-phone-call'
_W5_SCREENS = [f's11c2q{q}' for q in (1, 3, 5, 11, 14, 19, 20, 21)]
_W5_FERT = [(INPUT_NPK, 7), (INPUT_UREA, 11), (INPUT_FERT_OTHER, 9),
            (INPUT_ORGANIC, 16)]
_W5_CHEM = [(INPUT_HERBICIDE, 2), (INPUT_PESTICIDE, 4)]


class W5InputWindowWarning(UserWarning):
    """Some reported quantities likely cover only the period since a phone call."""


class W5InputWindowError(Exception):
    """An inconsistent A11C2 route must stop the build (GH #1546)."""


def _w5_phone_input_mask(raw):
    """Require one complete, exclusive A11C2 route per plot (GH #2435).

    The eight screens, unlike mm_plot, agree with the dates in the v02
    harvest roster and cover. Two enrolled plots answered the ordinary
    screens. Both have zeros for m spending (Q17m/18m), which is not use.
    """
    measures = [f's11c2q{q}{ab}' for _, q in _W5_FERT + _W5_CHEM for ab in 'ab']
    measures.extend(['s11c2q15', 's11c2q16'])
    both = _W5_SCREENS + measures
    required = ['hhid', 'plotid', 'mm_plot', *both, *(c + 'm' for c in both)]
    missing = [c for c in required if c not in raw]
    if missing:
        raise W5InputWindowError(f'Nigeria W5 A11C2: missing {", ".join(missing)}')
    plots = _fert_line_index(raw, '2023-24')
    if not plots.is_unique or plots.to_frame(index=False).isna().any(axis=None):
        raise W5InputWindowError('Nigeria W5 A11C2 requires unique, complete plot keys')
    ordinary, phone = raw[_W5_SCREENS], raw[[c + 'm' for c in _W5_SCREENS]]
    full = (ordinary.notna().all(axis=1) & phone.isna().all(axis=1)
            & raw[[c + 'm' for c in measures]].isna().all(axis=1))
    short = (phone.notna().all(axis=1) & ordinary.isna().all(axis=1)
             & raw[measures].isna().all(axis=1) & raw['mm_plot'].eq(1))
    invalid = ~(full | short).fillna(False) | ~raw['mm_plot'].isin([1, 2])
    if invalid.any():
        raise W5InputWindowError(f'Nigeria W5 A11C2: {int(invalid.sum())} plots lack a '
                                 'single consistent ordinary or phone route')
    return short


def derive_w5_phone_inputs(raw, dec):
    """Serve m answers as reported. The shorter window is an inference."""
    import warnings
    from lsms_library.derivations import union_keys

    def specs(items):
        return [dict(input=item, qty=f's11c2q{q}am', unit=f's11c2q{q}bm')
                for item, q in items]

    active = _w5_phone_input_mask(raw)
    fert, chem = specs(_W5_FERT), specs(_W5_CHEM)
    # No fallback to Kg if a field disappears from the decoded file.
    units = [sp['unit'] for sp in fert + chem]
    if not raw.index.equals(dec.index) or not set(units).issubset(dec):
        raise W5InputWindowError('Nigeria W5 A11C2 requires matching decoded unit columns')
    labels = dec.loc[active, units]
    chem.append(dict(input=INPUT_ANIMAL, qty_cols=['s11c2q15m', 's11c2q16m'],
                     u_label='days'))
    source = raw.loc[active]
    out = pd.concat([fert_rows_wide_typed(source, labels, 'hhid', 'plotid', fert),
                     chem_rows(source, labels, 'hhid', 'plotid', chem)], ignore_index=True)
    if 'Derivation' in out:
        out['Derivation'] = out['Derivation'].map(lambda k: union_keys([k, W5_INPUT_WINDOW_KEY]))
    else:
        out['Derivation'] = W5_INPUT_WINDOW_KEY
    if active.any():
        warnings.warn(f'Nigeria plot_inputs 2023Q3: {len(out)} rows from '
                      f'{int(active.sum())} phone follow-up plots. The shorter period '
                      'is inferred. Season totals may omit use before the last phone '
                      f'call. See {W5_INPUT_WINDOW_KEY}.', W5InputWindowWarning, stacklevel=2)
    return out


def inputs_w5_inputs_since_last_phone_call(wave='2023-24'):
    """A11C2 screens, quantities, unit codes, spending and prefills on all
    m-route plots, including those without a reported use quantity."""
    from lsms_library.local_tools import get_dataframe
    if wave not in ('2023-24', PP_QUARTER['2023-24']):
        raise KeyError(f'Nigeria plot_inputs: no W5 phone answers for {wave!r}')
    path = _data_path('2023-24', _W5_PH + 'Agriculture/secta11c2_harvestw5.dta')
    raw = get_dataframe(path, convert_categoricals=False)
    cols = ['hhid', 'plotid', 'mm_plot'] + [c for c in raw if c.startswith('s11c2q')]
    trace = raw.loc[_w5_phone_input_mask(raw), cols].copy()
    trace.index = _fert_line_index(trace, '2023-24')
    return trace.sort_index()


def assemble_plot_inputs(t, parts):
    """Concatenate the per-module row frames for one wave, attach `t`, and set
    the (t, i, plot_id, input, crop, input_obs) index.  A repeated key raises.

    `input_obs` names each seed line (GH #2351) and W3 e-wallet answer
    (GH #2390). A part with no such column is given CROP_OBS_NA. A line
    whose token is missing is refused.

    Constructors carry `_crop_label` separately from their legacy crop key.
    Explicit nonnull labels from direct callers remain supported; an untagged
    missing/legacy marker cannot identify structural versus crop-specific data.
    """
    parts = [p for p in parts if p is not None and len(p)]
    payload = ['Quantity', 'u', 'Purchased', 'Quantity_purchased', 'Improved']
    payload += [c for c in ('Unit_purchased', 'Value_purchased') if any(c in p for p in parts)]
    grain = ['i', 'plot_id', 'input', 'crop', 'input_obs']
    cols = grain + payload
    if not parts:
        return pd.DataFrame(columns=cols).set_index(grain)
    classified = []
    for part in parts:
        part = part.copy()
        if '_crop_label' not in part:
            crop = (part['crop'] if 'crop' in part else
                    pd.Series(pd.NA, index=part.index, dtype='string'))
            if (crop.isna() | crop.eq(_LEGACY_NO_CROP)).any():
                raise ValueError(
                    f'Nigeria plot_inputs {t}: missing/legacy crop label needs '
                    'explicit source provenance in _crop_label (GH #1119)')
            part['_crop_label'] = crop
        if part['_crop_label'].isna().any():
            raise ValueError(
                f'Nigeria plot_inputs {t}: _crop_label must identify the '
                'source crop or an explicit crop marker (GH #1119)')
        if 'input_obs' not in part:
            part['input_obs'] = CROP_OBS_NA
        elif part['input_obs'].isna().any():
            raise ValueError(
                f'Nigeria plot_inputs {t}: a source line has no line id (GH #2351): '
                + _name_lines(part, part['input_obs'].isna(), _LINE_NAMES))
        classified.append(part)
    out = pd.concat(classified, ignore_index=True)
    for c in cols:
        if c not in out.columns:
            out[c] = pd.NA
    out['t'] = t
    out['crop'] = out['crop'].fillna(_LEGACY_NO_CROP).astype('string')
    out['_crop_label'] = out['_crop_label'].astype('string')
    out['input'] = out['input'].astype('string')
    out['input_obs'] = out['input_obs'].astype('string')
    if 'Derivation' in out:
        out['Derivation'] = out['Derivation'].astype('string')
    # Preserve the existing finalizer's all-payload-NA boundary: a sentinel
    # must not make an otherwise hollow record eligible (ledger #1118 §8).
    # False/zero and recorded unit strings remain observed payloads.
    retained_payload = out[payload].notna().any(axis=1)
    # The one exception, by ruling (maintainer, 2026-12-23): a W1-W3 seed line
    # whose seed-use question (s11eq3) says yes is kept even when it records
    # nothing else -- "seed used, amount unknown".  Only seed_rows_for_wave's
    # private _seed_used marker does this. The answer must stay off the
    # payload list until eligibility is settled (GH #2252, ledger §4).
    if '_seed_used' in out:
        seed_used = out.pop('_seed_used').astype('boolean').where(out['input'].eq(INPUT_SEED))
        retained_payload = retained_payload | seed_used.fillna(False)
        out['Applied'] = seed_used.where(retained_payload)
        payload.append('Applied')
    # Every RETAINED missing unit is U_UNKNOWN (#1041/#1118), including
    # no-channel/tree-crop rows. This does not decide their eligibility.
    # Fill only after channel collapse: a per-channel sentinel would change
    # "one unit -> sum, mixed -> keep the largest". Keep recorded units even
    # when their channel has no quantity (see CONTENTS.org).
    from lsms_library.transformations import U_UNKNOWN
    out['u'] = out['u'].astype('string')
    missing_u = (out['u'].isna() | out['u'].str.strip().eq('')
                 | out['u'].isin(['nan', '<NA>']))  # map_index's string markers
    out['u'] = out['u'].mask(missing_u & retained_payload, U_UNKNOWN)
    # input_obs names every line, so a repeat is a defect: raise, never select
    # one (GH #2351, the #1433 rule).  This used to be a keep-first dedup at
    # (t, i, plot_id, input, crop), which threw away 788 answered seed lines.
    keys = ['t'] + grain
    identities = out.groupby(keys, dropna=False, sort=False)['_crop_label']
    if identities.nunique(dropna=False).gt(1).any():
        raise ValueError(
            f'Nigeria plot_inputs {t}: legacy crop key conflates distinct '
            'source crop identities; cannot relabel losslessly (GH #1119/#1120)')
    repeated = out.duplicated(keys)
    if repeated.any():
        raise ValueError(
            f'Nigeria plot_inputs {t}: input_obs does not identify every source '
            f'line ({int(repeated.sum())} repeated, GH #2351): '
            + _name_lines(out, out.duplicated(keys, keep=False), _LINE_NAMES))
    out = out.set_index(keys).sort_index()
    # Relabel only AFTER the original ordering settles.
    # Replace only crop's dictionary/codes; preserve every other full axis.
    labels = out.pop('_crop_label')
    position = out.index.names.index('crop')
    codes, levels = pd.factorize(labels, sort=True)
    all_levels = list(out.index.levels)
    all_codes = list(out.index.codes)
    all_levels[position] = pd.Index(levels, name='crop')
    all_codes[position] = codes
    out.index = pd.MultiIndex(levels=all_levels, codes=all_codes,
                             names=out.index.names, verify_integrity=True)
    if not out.index.is_unique:
        raise ValueError(
            f'Nigeria plot_inputs {t}: crop relabel creates duplicate source '
            'identities; cannot merge them (GH #1119/#1120)')
    # A constructor's registry keys ride beside the payload; they never make a
    # hollow record eligible (retained_payload above reads the payload only).
    return out[payload + (['Derivation'] if 'Derivation' in out else [])]


# ---------------------------------------------------------------------
# livestock (GAP 4) -- item-level reported livestock holdings
# ---------------------------------------------------------------------
#
# Natural grain (t, i, animal): one row per species/herd a household
# reports owning, from the GHS-Panel livestock roster sect11i.  This is
# the PRE-collapse roster the WB code reads then throws away down to a
# single household engaged-in-livestock y/n binary (NGA_GHS1.do:992-998
# recodes s11iq1 then `collapse (max) livestock, by(hhid)`).  We keep the
# roster richer: per-animal head counts, acquisitions, sales, and the
# reported per-head reservation value.
#
# `animal` (index) is the harmonize_species Preferred Label, resolved
# in-script from the wave's native animal code (101--123, one stable
# scheme across all five waves), mirroring how crop_production resolves
# crops via harmonize_food.  No `v` level: livestock is in the framework
# `_no_v_join` set, so the grain is exactly (t, i, animal).
#
# Stores REPORTED item-level fields ONLY:
#   HeadCount      head owned/kept now (s11iq2 W1-W3; s11iq2a "kept" W4;
#                  s11iq2 "kept" W5 -- W4/W5 split kept vs owned-subset,
#                  we carry the primary kept/owned-now count)
#   HeadAcquired   head bought to raise this period (s11iq10 W1-W4;
#                  s11iq17 W5)
#   HeadSold       head sold alive this period (s11iq16 W1-W4; s11iq23 W5)
#   ValuePerAnimal reported reservation value of ONE head -- "If you would
#                  sell one of the [ANIMAL] today, how much would you
#                  receive?" (s11iq3 W1-W4; s11iq7 W5).  A per-head reported
#                  price, so NOT additive, and NOT a herd-value total nor the
#                  WB engaged binary; a herd value (HeadCount x
#                  ValuePerAnimal) and TLU are transformations.
# NO TLU, NO herd-value total, NO engaged-in-livestock binary -- those
# are transformations over these rows (their binary = groupby.any()).
#
# Each wave maps to a single t = PP_QUARTER[wave]: sect11i is collected
# in the post-planting round only (matching plot_features / plot_inputs;
# hhid aligns via format_id).


def _species_labels():
    """{int animal_code: Preferred Label} from harmonize_species."""
    from lsms_library.local_tools import get_categorical_mapping
    raw = get_categorical_mapping(tablename='harmonize_species',
                                  idxvars='Code',
                                  **{'Preferred Label': 'Preferred Label'})
    out = {}
    for k, v in raw.items():
        try:
            ik = int(k)
        except (TypeError, ValueError):
            continue
        if pd.isna(v) or str(v).strip() in ('', '---'):
            continue
        out[ik] = str(v).strip()
    return out


def livestock_for_wave(t, df, animal_code, owned, head_now, head_acquired,
                       head_sold, value, species_labels, own_yes=1):
    """Assemble item-level livestock for one Nigeria GHS-Panel wave.

    Parameters
    ----------
    t : str
        PP-quarter wave id (e.g. '2010Q3'), used as the `t` index.
    df : DataFrame
        Raw livestock roster (convert_categoricals=False), one row per
        (household, animal).
    animal_code : str
        Column holding the native animal code (101-123).
    owned : str or None
        Ownership y/n column (s11iq1).  Rows kept only where this == own_yes
        (1).  None keeps every row (W1/W5 files are already filtered to
        owned rows).
    head_now, head_acquired, head_sold, value : str or None
        Reported column names for HeadCount / HeadAcquired / HeadSold /
        ValuePerAnimal.  None -> that column is all-NA for the wave.
    species_labels : dict
        {int animal_code: Preferred Label} from harmonize_species.

    Returns
    -------
    DataFrame indexed by (t, i, animal) with reported numeric columns.
    Keeps a row when the animal label resolves AND the household reports
    something for it (any of HeadCount / HeadAcquired / HeadSold / ValuePerAnimal
    non-missing-and-nonzero) so the roster grid's never-owned all-zero
    rows (W2-W4 enumerate every animal for every HH) do not bloat the
    feature.  A row with own==yes but all-zero quantities is still kept
    (the household engaged with that species).
    """
    n = len(df)
    i = df['hhid'].apply(format_id)
    code = pd.to_numeric(df[animal_code], errors='coerce').astype('Int64')
    animal = code.map(species_labels).astype('string')

    def num(col):
        if col is not None and col in df.columns:
            return pd.to_numeric(df[col], errors='coerce')
        return pd.Series(pd.NA, index=df.index, dtype='Float64')

    piece = pd.DataFrame({
        'i': i.values,
        'animal': animal.values,
        'HeadCount': num(head_now).astype('Float64').values,
        'HeadAcquired': num(head_acquired).astype('Float64').values,
        'HeadSold': num(head_sold).astype('Float64').values,
        'ValuePerAnimal': num(value).astype('Float64').values,
    }, index=df.index)

    if owned is not None and owned in df.columns:
        own = pd.to_numeric(df[owned], errors='coerce')
        piece['_own'] = (own == own_yes).values
    else:
        # File already filtered to owned rows.
        piece['_own'] = True

    piece['t'] = t

    # Keep rows the HH actually engaged with: either flagged owned, or any
    # reported quantity is non-null and nonzero.  Drop the roster-grid
    # not-owned all-zero filler rows (W2-W4) and unresolved animal labels.
    qcols = ['HeadCount', 'HeadAcquired', 'HeadSold', 'ValuePerAnimal']
    has_qty = pd.Series(False, index=piece.index)
    for c in qcols:
        v = piece[c]
        has_qty = has_qty | (v.notna() & (v != 0))
    keep = piece['animal'].notna() & piece['i'].notna() & (piece['_own'] | has_qty)
    out = piece[keep].copy()

    # Dedup on the index grain (defensive: a species code can appear twice
    # for one HH in a malformed roster); keep the first/largest record.
    out = out.sort_values(['i', 'animal', 'HeadCount'],
                          ascending=[True, True, False])
    out = out.drop_duplicates(subset=['t', 'i', 'animal'], keep='first')

    out = out.set_index(['t', 'i', 'animal']).sort_index()
    return out[['HeadCount', 'HeadAcquired', 'HeadSold', 'ValuePerAnimal']]


# ---------------------------------------------------------------------
# food_coping (#332, Family B: coping-strategies / rCSI)
# ---------------------------------------------------------------------
#
# GHS section 9 ("Food Security") is a coping day-count battery, NOT an
# HFIAS occurrence/frequency scale.  Items s9q1a..s9q1i ask "HOW MANY
# DAYS [in the last 7] HAD TO..." for each coping strategy, coded 0-7.
# The existing W1-W3 PP bindings use sect9_plantingwN.dta. The historical
# assertion "the post-harvest round has no equivalent battery" is contradicted
# for W3 by its own PH Section 12 Q1 and released s12q1a..i labels (GH #587).
# W3 now supplies those separate PH answers through an explicit items mapping;
# no other PH round is inferred. sect9b (W4+) is FIES, wired separately.
#
# Canonical rCSI strategy names (LessPreferred, LimitVariety,
# LimitPortion, ReduceMeals, RestrictAdults, BorrowFood) plus the
# survey-specific severe-coping items (NoFood, SleepHungry,
# WholeDayNoFood).  Order follows the questionnaire (s9q1a..s9q1i).
FOOD_COPING_ITEMS = {
    's9q1a': 'LessPreferred',     # rely on less preferred foods
    's9q1b': 'LimitVariety',      # limit variety of foods eaten
    's9q1c': 'LimitPortion',      # limit portion size at meal times
    's9q1d': 'ReduceMeals',       # reduce number of meals eaten
    's9q1e': 'RestrictAdults',    # restrict adult consump for children
    's9q1f': 'BorrowFood',        # borrow food / rely on help
    's9q1g': 'NoFood',            # no food of any kind in household
    's9q1h': 'SleepHungry',       # go to sleep hungry
    's9q1i': 'WholeDayNoFood',    # go a whole day & night without eating
}


def food_coping_for_wave(t, df, id_col='hhid', items=None):
    """Reshape a day-count coping battery into long-form food_coping.

    Parameters
    ----------
    t : str
        The source's logical round (e.g. '2010Q3' or W3 PH '2016Q1').
    df : DataFrame
        Raw source battery (one row per household), read with
        ``convert_categoricals=False`` so the day counts stay numeric.
    id_col : str
        Household id column (Nigeria GHS uses 'hhid').
    items : dict
        Mapping of source column -> Strategy name; defaults to
        ``FOOD_COPING_ITEMS``.

    Returns
    -------
    DataFrame indexed by (t, i, Strategy) with an integer ``Days``
    column (0-7).  Rows where the day count is missing are dropped; a
    household with all-missing items contributes no rows.
    """
    items = items or FOOD_COPING_ITEMS
    present = {src: name for src, name in items.items() if src in df.columns}
    if not present:
        raise ValueError(f"food_coping: none of {list(items)} in source for t={t}")

    sub = df[[id_col] + list(present)].copy()
    sub['i'] = sub[id_col].apply(format_id)
    sub = sub.drop(columns=[id_col]).rename(columns=present)

    long = sub.melt(id_vars='i', var_name='Strategy', value_name='Days')
    long['Days'] = pd.to_numeric(long['Days'], errors='coerce')
    long = long.dropna(subset=['Days'])
    long['Days'] = long['Days'].round().astype('Int64')
    long['t'] = t

    long = long.set_index(['t', 'i', 'Strategy']).sort_index()
    return long[['Days']]


HECTARES_PER_ACRE = 0.404686          # 1 acre  = 0.404686 ha
SQM_PER_HECTARE = 10000.0             # 1 ha    = 10,000 m^2

# Native area-unit codes -> descriptive labels (for AreaUnit) and the
# hectare conversion factor where a standard conversion exists.
# Non-standard local units (heaps/ridges/stands/plots, and W5's
# square-foot / football-field) have NO in-repo conversion factor, so
# Area for those rows comes from the GPS measurement only; where GPS is
# missing, Area is NaN and AreaUnit carries the native label.
_AREA_UNIT_LABEL = {
    1: 'heaps', 2: 'ridges', 3: 'stands', 4: 'plots',
    5: 'acres', 6: 'hectares', 7: 'square metres',
    8: 'square foot (100x100)', 9: 'square foot (100x50)',
    10: 'football field',
}
_AREA_UNIT_TO_HA = {        # convertible estimate units only
    5: HECTARES_PER_ACRE,
    6: 1.0,
    7: 1.0 / SQM_PER_HECTARE,
}

GPS_ESTIMATE_KEY = 'Nigeria::plot_features::gps-floor-estimate'
GPS_WITHHELD_KEY = 'Nigeria::plot_features::gps-floor-withheld'


def derive_plot_area(gps_m2, estimate, unit_code):
    """Nigeria PP and PH plot areas in hectares and the #1518 branch taken.

    The 10 m² tolerance applies only to the device reading, before conversion.
    An absent reading takes the same fallback without a screening key. A
    retained plot with no usable fallback still carries the withholding key.
    """
    gps = pd.to_numeric(gps_m2, errors='coerce').astype('Float64')
    est = pd.to_numeric(estimate, errors='coerce').astype('Float64')
    unit = pd.to_numeric(unit_code, errors='coerce')
    screened = gps.lt(10).fillna(False)
    area = gps.mask(screened) / SQM_PER_HECTARE
    fallback = est * unit.map(_AREA_UNIT_TO_HA).astype('Float64')
    area = area.fillna(fallback)
    # The existing upper cap runs after selection. An oversized GPS reading
    # therefore cannot send the row back to the farmer estimate.
    area = area.mask(area.gt(1000))
    key = pd.Series(pd.NA, index=gps.index, dtype='string')
    key.loc[screened & area.notna()] = GPS_ESTIMATE_KEY
    key.loc[screened & area.isna()] = GPS_WITHHELD_KEY
    return pd.DataFrame({'Area': area, 'Derivation': key})


# The PP wave scripts own the literal source declarations. Keep these
# trace bindings in step with their filenames and colmaps (tested).
# File, GPS m², farmer estimate, estimate unit.
_PP_PLOT_AREA = {
    '2010-11': ('Post Planting Wave 1/Agriculture/sect11a1_plantingw1.dta',
                's11aq4d', 's11aq4a', 's11aq4b'),
    '2012-13': ('Post Planting Wave 2/Agriculture/sect11a1_plantingw2.dta',
                's11aq4c', 's11aq4a', 's11aq4b'),
    '2015-16': ('sect11a1_plantingw3.dta', 's11aq4c', 's11aq4a', 's11aq4b'),
    '2018-19': ('sect11a1_plantingw4.dta', 's11aq4c', 's11aq4aa', 's11aq4b'),
    '2023-24': ('Post Planting Wave 5/Agriculture/sect11a1_plantingw5.dta',
                's11mq3', 's11aq3_number', 's11aq3_unit'),
}


def _plot_area_inputs(wave, key):
    """Native readings and common operand names for replay across rounds."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    from lsms_library.countries.Nigeria._ import nigeria_ph_plot_features as ph

    folder = wave_folder_map.get(wave, wave)
    if folder not in PP_QUARTER:
        raise ValueError(f'{key}: unknown Nigeria wave {wave!r}')
    if wave == folder:
        parts = [_plot_area_inputs(PP_QUARTER[folder], key)]
        if folder in ph._SOURCES:
            parts.append(_plot_area_inputs(PH_QUARTER[folder], key))
        return pd.concat(parts)

    if wave == PP_QUARTER[folder]:
        file, gps, est, unit = _PP_PLOT_AREA[folder]
        raw = get_dataframe(_data_path(folder, file), convert_categoricals=False)
        derived = derive_plot_area(raw[gps], raw[est], raw[unit])
        keep = derived.Derivation.eq(key).fillna(False)
        trace = raw.loc[keep, ['hhid', 'plotid', gps, est, unit]].copy()
        trace.index = pd.MultiIndex.from_arrays(
            [[wave] * len(trace), trace.hhid.map(format_id), trace.plotid.map(format_id)],
            names=['t', 'i', 'plot_id'])
    else:
        if folder not in ph._SOURCES:
            raise ValueError(f'{key}: no direct PH plot area for {wave!r}')
        spec = ph.ph_plot_source(folder)
        file = countries_root() / 'Nigeria' / spec['path']
        ph.admit_ph_plot_source(folder, file)
        raw = get_dataframe(file, convert_categoricals=False)
        # Reuse PH validation and membership, including W4's fresh-only rule.
        frame = ph.ph_plot_features_for_wave(folder, raw)
        if 'fresh' in spec:
            gps, est, unit = spec['fresh']['sqm'], None, None
            names = ['hhid', 'plotid', spec['fresh']['measured'], gps]
        else:
            gps, est, unit = spec['gps'], spec['estimate'], spec['unit']
            names = ['hhid', 'plotid', gps, est, unit]
        prefix = f'NativePH_{spec["role"]}_'
        trace = frame.loc[frame.Derivation.eq(key), [prefix + x for x in names]].copy()
        trace.columns = names

    trace['gps_m2'] = trace[gps]
    # Typed missing operands keep W4 PH from turning the pooled numeric
    # columns into object arrays.
    missing = pd.Series(pd.NA, index=trace.index, dtype='Float64')
    trace['estimate'] = trace[est] if est else missing
    trace['unit_code'] = trace[unit] if unit else missing
    return trace.sort_index()


def inputs_plot_gps_estimate(wave):
    """Exact operands for screened GPS readings replaced by an estimate."""
    return _plot_area_inputs(wave, GPS_ESTIMATE_KEY)


def inputs_plot_gps_withheld(wave):
    """Exact operands for screened GPS readings with no usable estimate."""
    return _plot_area_inputs(wave, GPS_WITHHELD_KEY)


def _harmonize_acquire_table():
    """Return {(Wave, Code): Preferred Label} from harmonize_acquire in
    Nigeria/_/categorical_mapping.org.  Wave-keyed because the acquire
    code scheme evolves across waves (GH #167).  Codes absent from the
    table map to NaN (no silent default)."""
    from lsms_library.local_tools import df_from_orgfile

    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, 'categorical_mapping.org'),
        os.path.abspath(os.path.join('..', '..', '_',
                                     'categorical_mapping.org')),
        'categorical_mapping.org',
    ]
    orgfn = next((c for c in candidates if os.path.exists(c)), candidates[0])

    df = df_from_orgfile(orgfn, name='harmonize_acquire',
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


def _harmonized_codes(tablename, key='Code', value='Preferred Label'):
    """Load a {int Code: Preferred Label} dict from a single-Code-keyed
    table in categorical_mapping.org (harmonize_soil /
    harmonize_tenure_system).  NaN labels -> pd.NA."""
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


def _map_codes(series, code_map):
    """Map a numeric (raw-Stata-code) Series through ``code_map``.
    Returns a nullable string Series with NaN where the code is unmapped.
    Sources are loaded with convert_categoricals=False so the codes are
    integers."""
    if series is None:
        return None
    out = pd.to_numeric(series, errors='coerce').astype('Int64').map(code_map)
    return out.astype('string').where(out.notna(), pd.NA)


def plot_features_for_wave(t, area, detail, colmap, geovar=None):
    """Build canonical ``plot_features`` for one Nigeria GHS-Panel wave.

    This builds the PP quarter. The W1–W4 scripts append the separate
    PH reports after this block. The area question (sect11a1)
    and the plot-detail question (sect11b / sect11b1) are separate
    files joined on (hhid, plotid).

    Parameters
    ----------
    t : str
        PP-quarter wave id (e.g. ``'2010Q3'``), used as the ``t`` index.
    area : pd.DataFrame
        Raw sect11a1 (area) frame, loaded with
        ``get_dataframe(..., convert_categoricals=False)``.
    detail : pd.DataFrame | None
        Raw sect11b / sect11b1 (tenure / soil / irrigation) frame, same
        loading convention.  ``None`` permitted (none of the waves need
        it, but defensive).
    colmap : dict
        Per-wave column-name map.  Keys:
            hhid, plot_id                  (required, in `area`)
            area_est, area_unit, area_gps  (in `area`; area_gps in sqm)
            acquire                        (in `detail`; -> Tenure)
            tenure_system                  (in `detail`; W5 only)
            soil_type                      (in `detail`; W2+ only)
            irrigated                      (in `detail`; W2+ only)
            certificate                    (in `detail`; W2+ -> PlotCertificate)
            erosion                        (in `detail`; W3+ -> ErosionProtection)
            fallow                         (in `detail`; -> Fallow, code 1=fallow)
            fallow_cultivated              (in `detail`; W1 only override:
                                            value 1 forces Fallow=False)
            slope                          (in `geovar`; -> PlotSlope, percent)
        Omitted / absent columns yield NaN for the corresponding output.
    geovar : pd.DataFrame | None
        Raw plot-geovariables frame (``nga_plotgeovariables_y*``), loaded
        with ``get_dataframe(..., convert_categoricals=False)``, joined on
        (hhid, plotid) to attach ``PlotSlope`` (``srtmslp_nga``).  Absent
        in W5 (no plot-geovariables file released) -> PlotSlope NaN.

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id)`` with columns
        ``Area`` (hectares float), ``AreaUnit`` (native unit label),
        ``Derivation`` (GPS screen outcome where applicable),
        ``Tenure``, ``TenureSystem``, ``SoilType`` (str),
        ``Irrigated`` (nullable boolean), ``PlotCertificate`` (nullable
        boolean: holds a land-ownership certificate), ``ErosionProtection``
        (nullable boolean: erosion-control measure present), ``Fallow``
        (nullable boolean: plot left fallow this season) and ``PlotSlope``
        (float, SRTM-derived slope in percent).  Latitude / Longitude are
        deferred (Nigeria has no decimal-degree parcel coordinates;
        only GPS area in m^2).  ``PlotCertificate`` / ``ErosionProtection``
        / ``Fallow`` are the *reported* per-plot item flags; the HH-level
        ``nb_fallow_plots`` count is a downstream transform, never stored.
    """
    c = colmap
    wave_label = wave_folder_map.get(t, t)   # PP quarter -> 'YYYY-YY'

    acquire_map = _harmonize_acquire_table()
    soil_map = _harmonized_codes('harmonize_soil')
    tenure_system_map = _harmonized_codes('harmonize_tenure_system')

    a = area.copy()
    hh = a[c['hhid']].apply(format_id)
    plot_id = a[c['plot_id']].apply(format_id)

    # --- Area (hectares) ---
    unit_code = (pd.to_numeric(a[c['area_unit']], errors='coerce').astype('Int64')
                 if c.get('area_unit') in a.columns
                 else pd.Series(pd.NA, index=a.index, dtype='Int64'))

    missing = pd.Series(pd.NA, index=a.index, dtype='Float64')
    derived = derive_plot_area(a.get(c.get('area_gps'), missing),
                               a.get(c.get('area_est'), missing), unit_code)

    # AreaUnit: native reported unit label (documents the unit even where
    # Area is NaN for non-standard units / missing GPS).
    area_unit = unit_code.map(_AREA_UNIT_LABEL).astype('string')

    pieces = pd.DataFrame({
        'i': hh.values,
        'plot_id': plot_id.values,
        'Area': derived.Area.array,
        'Derivation': derived.Derivation.array,
        'AreaUnit': area_unit.values,
    })

    # --- Detail columns joined on (hhid, plotid) ---
    tenure = pd.Series(pd.NA, index=a.index, dtype='string')
    tenure_system = pd.Series(pd.NA, index=a.index, dtype='string')
    soil_type = pd.Series(pd.NA, index=a.index, dtype='string')
    irrigated = pd.Series(pd.NA, index=a.index, dtype='boolean')

    def _yes_no_bool(series):
        """Map a 1=Yes / 2=No reported flag to nullable boolean.

        Anything else (3 = "don't know", sentinels, missing) -> NA.
        """
        num = pd.to_numeric(series, errors='coerce')
        out = pd.Series(pd.NA, index=series.index, dtype='boolean')
        out = out.where(~(num == 1), True)
        out = out.where(~(num == 2), False)
        return out

    if detail is not None and not detail.empty:
        d = detail.copy()
        d_hh = d[c['hhid']].apply(format_id)
        d_plot = d[c['plot_id']].apply(format_id)
        det = pd.DataFrame({'i': d_hh.values, 'plot_id': d_plot.values})

        if c.get('acquire') in d.columns:
            acq = pd.to_numeric(d[c['acquire']], errors='coerce').astype('Int64')
            det['Tenure'] = acq.map(
                lambda code: acquire_map.get((wave_label, int(code)))
                if pd.notna(code) else pd.NA).astype('string').values
        if c.get('tenure_system') in d.columns:
            det['TenureSystem'] = _map_codes(d[c['tenure_system']],
                                             tenure_system_map).values
        if c.get('soil_type') in d.columns:
            det['SoilType'] = _map_codes(d[c['soil_type']], soil_map).values
        if c.get('irrigated') in d.columns:
            irr = pd.to_numeric(d[c['irrigated']], errors='coerce')
            # 1 = Yes, 2 = No; 11 (.A sentinel) and anything else -> NaN.
            irr_bool = pd.Series(pd.NA, index=d.index, dtype='boolean')
            irr_bool = irr_bool.where(~(irr == 1), True)
            irr_bool = irr_bool.where(~(irr == 2), False)
            det['Irrigated'] = irr_bool.values

        # PlotCertificate: holds a land-ownership certificate (s11b1q7 /
        # s11b1q8).  1 = Yes, 2 = No, 3 ("don't know") -> NA.
        if c.get('certificate') in d.columns:
            det['PlotCertificate'] = _yes_no_bool(d[c['certificate']]).values

        # ErosionProtection: erosion-control measure on the plot (s11b1q49 /
        # s11b1q66).  1 = Yes, 2 = No.
        if c.get('erosion') in d.columns:
            det['ErosionProtection'] = _yes_no_bool(d[c['erosion']]).values

        # Fallow: plot left fallow this season.  Reported as a per-plot
        # item flag with code 1 = fallow (s11bq17 "left fallow" in W1;
        # s11b1q28 / s11b1q44 main-use code 1 in W2-W5).  Anything else
        # observed -> not fallow; missing -> NA.  In W1 a separate
        # "cultivated this plot?" question (s11bq16, value 1 = yes) takes
        # precedence and forces Fallow = False, matching the WB .do logic
        # (`replace fallow_plot = 0 if s11bq16 == 1`).
        if c.get('fallow') in d.columns:
            fal = pd.to_numeric(d[c['fallow']], errors='coerce')
            fal_bool = pd.Series(pd.NA, index=d.index, dtype='boolean')
            fal_bool = fal_bool.where(fal.isna(), False)   # observed -> False
            fal_bool = fal_bool.where(~(fal == 1), True)    # code 1 -> fallow
            if c.get('fallow_cultivated') in d.columns:
                cult = pd.to_numeric(d[c['fallow_cultivated']],
                                     errors='coerce')
                fal_bool = fal_bool.where(~(cult == 1), False)
            det['Fallow'] = fal_bool.values

        # Detail is unique on (i, plot_id); drop dup detail rows defensively.
        det = det.drop_duplicates(subset=['i', 'plot_id'])
        pieces = pieces.merge(det, on=['i', 'plot_id'], how='left')

    # --- PlotSlope from plot-geovariables (joined on (hhid, plotid)) ---
    if (geovar is not None and not geovar.empty
            and c.get('slope') in geovar.columns):
        g = geovar.copy()
        g_hh = g[c['hhid']].apply(format_id)
        g_plot = g[c['plot_id']].apply(format_id)
        slope = pd.to_numeric(g[c['slope']], errors='coerce').astype('Float64')
        gv = pd.DataFrame({'i': g_hh.values, 'plot_id': g_plot.values,
                           'PlotSlope': slope.values})
        gv = gv.drop_duplicates(subset=['i', 'plot_id'])
        pieces = pieces.merge(gv, on=['i', 'plot_id'], how='left')

    # Ensure all canonical columns exist.
    for col, dtype in (('Tenure', 'string'), ('TenureSystem', 'string'),
                       ('SoilType', 'string'), ('Irrigated', 'boolean'),
                       ('PlotCertificate', 'boolean'),
                       ('ErosionProtection', 'boolean'),
                       ('Fallow', 'boolean'), ('PlotSlope', 'Float64')):
        if col not in pieces.columns:
            pieces[col] = pd.Series(pd.NA, index=pieces.index, dtype=dtype)

    pieces['t'] = t
    pieces = pieces[['t', 'i', 'plot_id', 'Area', 'AreaUnit', 'Tenure',
                     'TenureSystem', 'SoilType', 'Irrigated',
                     'PlotCertificate', 'ErosionProtection', 'Fallow',
                     'PlotSlope', 'Derivation']]
    pieces = pieces.set_index(['t', 'i', 'plot_id'])
    return pieces


# ---------------------------------------------------------------------
# anthropometry (GAP 5) -- item-level reported body measures
# ---------------------------------------------------------------------
#
# Natural grain (t, i, pid): one row per measured individual, carrying the
# REPORTED body measures the GHS-Panel anthropometry module collects --
# Weight (kg) and Height (cm) -- plus the individual's Sex and reported Age
# (years) so the row is self-describing for the downstream WHO-2006 z-score
# transform.  Source: the post-harvest anthropometry section
# (sect4a_harvest{wN} W1-W4; sect4b_harvest{w5} W5).  The WB code
# (NGA_GHS1.do:1296-1308) reads these same weight/height vars, merges sex +
# age from the roster, calls `zscore06` to produce haz06/waz06/whz06/bmiz06
# and a `wasting` flag, then keeps only the z-scores.  We keep ONLY the raw
# reported measures: the z-scores are a TRANSFORM (they require the WHO-2006
# reference population and child age-in-months), computed at query time,
# never stored.
#
# `Age_months` is NOT stored: the survey records reported age in YEARS; the
# WB derives age-in-months as (harvest-interview-month - birth-month), a
# transform.  The z-score helper derives months from Age + interview_date.
# MUAC (mid-upper-arm circumference) is NOT recorded in any Nigeria GHS wave
# -> no MUAC column.
#
# Anthropometry is collected in the post-harvest round only, so each wave
# maps to a single t = PH_QUARTER[wave] (2011Q1 / 2013Q1 / 2016Q1 / 2019Q1 /
# 2024Q1), matching the post-harvest slice of household_roster.  The
# individual key aligns exactly with household_roster: i = format_id(hhid),
# pid = str(int(indiv)) (verified 100% (i, pid) overlap on measured rows).
#
# Per-wave weight/height column map (verified against the .dta):
#   W1 2010-11  sect4a_harvestw1  Weight=s4aq52        Height=s4aq53
#   W2 2012-13  sect4a_harvestw2  Weight=s4aq52        Height=s4aq53
#   W3 2015-16  sect4a_harvestw3  Weight=s4aq52        Height=s4aq53
#   W4 2018-19  sect4a_harvestw4  Weight=median(s4aq52_1..3)  Height=median(s4aq53_1..3)
#   W5 2023-24  sect4b_harvestw5  Weight=median(s4bq8a..c)    Height=median(s4bq12a..c)
# W4/W5 took three readings per measure; the WB uses their row median
# (egen rowmedian) -- we mirror that (a measurement-error reduction, not an
# aggregation that crosses the item grain).


def _to_pid(indiv_series):
    """indiv -> canonical pid string ('1'), matching household_roster's pid
    (raw indiv as string).  NA where indiv is missing."""
    num = pd.to_numeric(indiv_series, errors='coerce').astype('Int64')
    return num.astype('string').where(num.notna(), pd.NA)


def _norm_sex(sex_series):
    """Normalize the GHS roster sex variable (s1q2) to canonical 'M' / 'F'.

    Emit the canonical Sex values directly (M / F), matching what
    household_roster surfaces at API time.  The Sex canonical-spelling map
    in data_info.yml is registered under household_roster only, so it is
    NOT applied to anthropometry by _enforce_canonical_spellings; emitting
    M / F here keeps anthropometry's Sex consistent with the roster without
    touching the shared data_info.yml.

    Read with convert_categoricals=False the column is the numeric code
    1 (male) / 2 (female), stable across all five waves; read with labels
    it is 'male' / 'MALE' / '1. MALE' etc.  Handle both: numeric 1/2 ->
    M/F; otherwise strip any 'n. NAME' prefix, titlecase, and map the
    leading letter.  Returns a 'string'-dtype Series, NA where unresolved."""
    num = pd.to_numeric(sex_series, errors='coerce')
    if num.notna().any():
        return num.map({1: 'M', 2: 'F'}).astype('string')
    label = (sex_series.astype('string')
             .str.split('. ').str[-1]
             .str.strip().str.title())
    return label.map({'Male': 'M', 'Female': 'F'}).astype('string')


def anthropometry_for_wave(t, anthro, roster, weight_cols, height_cols,
                           hhid='hhid', indiv='indiv', sex_col='s1q2',
                           age_col='s1q4'):
    """Assemble item-level anthropometry for one Nigeria GHS-Panel PH wave.

    Parameters
    ----------
    t : str
        PH-quarter wave id (e.g. '2011Q1'), used as the `t` index.
    anthro : DataFrame
        Raw post-harvest anthropometry section (convert_categoricals as the
        caller chose), one row per (household, individual).
    roster : DataFrame or None
        Raw post-harvest roster section (sect1_harvest{wN}) supplying Sex +
        reported Age, merged on (hhid, indiv).  None -> Sex/Age all-NA.
    weight_cols, height_cols : list of str
        One or more reported weight / height columns.  A single column is
        used as-is; multiple columns are reduced by their row median (the
        W4/W5 three-reading case, mirroring the WB egen rowmedian).
    hhid, indiv : str
        ID columns in `anthro` (and `roster`).
    sex_col, age_col : str
        Sex / reported-age columns in `roster`.

    Returns
    -------
    DataFrame indexed by (t, i, pid) with columns
    [Weight, Height, Sex, Age].  Keeps a row only where at least one of
    Weight / Height is reported (the module enumerates every household
    member; only measured members carry a body measure).  Stores REPORTED
    fields only -- no z-scores, no wasting/stunting (transforms).
    """
    def _median(df, cols):
        present = [c for c in cols if c in df.columns]
        if not present:
            return pd.Series(np.nan, index=df.index)
        block = df[present].apply(pd.to_numeric, errors='coerce')
        # Row median across the (up to three) readings; NaN where all NaN.
        return block.median(axis=1, skipna=True)

    i = anthro[hhid].apply(format_id)
    pid = _to_pid(anthro[indiv])
    weight = _median(anthro, weight_cols)
    height = _median(anthro, height_cols)

    piece = pd.DataFrame({
        'i': i.values,
        'pid': pid.values,
        'Weight': pd.to_numeric(weight, errors='coerce').astype('Float64').values,
        'Height': pd.to_numeric(height, errors='coerce').astype('Float64').values,
    }, index=anthro.index)

    # Merge Sex + reported Age from the roster on (i, pid).
    if roster is not None and sex_col in roster.columns:
        ri = roster[hhid].apply(format_id)
        rpid = _to_pid(roster[indiv])
        ros = pd.DataFrame({'i': ri.values, 'pid': rpid.values})
        ros['Sex'] = _norm_sex(roster[sex_col]).values
        if age_col in roster.columns:
            ros['Age'] = pd.to_numeric(roster[age_col],
                                       errors='coerce').astype('Float64').values
        else:
            ros['Age'] = pd.Series(pd.NA, index=roster.index, dtype='Float64').values
        ros = ros.dropna(subset=['i', 'pid']).drop_duplicates(subset=['i', 'pid'])
        piece = piece.merge(ros, on=['i', 'pid'], how='left')
    else:
        piece['Sex'] = pd.Series(pd.NA, index=piece.index, dtype='string')
        piece['Age'] = pd.Series(pd.NA, index=piece.index, dtype='Float64')

    piece['t'] = t

    # Keep measured individuals only: at least one of Weight / Height
    # reported, and a resolvable individual key.
    measured = piece['Weight'].notna() | piece['Height'].notna()
    keep = measured & piece['i'].notna() & piece['pid'].notna()
    out = piece[keep].copy()

    # Defensive dedup on the index grain (a member should appear once).
    out = out.drop_duplicates(subset=['t', 'i', 'pid'], keep='first')
    out = out.set_index(['t', 'i', 'pid']).sort_index()
    return out[['Weight', 'Height', 'Sex', 'Age']]


# ---------------------------------------------------------------------
# plot_labor (GAP 3, grain 2) -- item-level reported plot labor by source
# ---------------------------------------------------------------------
#
# Natural grain (t, i, plot, stage, source): one row per labor SOURCE used on
# a plot, source in {family, hired, other}; `stage` says which work the
# question asked about (LABOR_* below).  Source: the post-harvest plot
# labor roster (secta2_harvest{wN}; W4/W5 split it into secta2a family +
# secta2b hired/other).  This is the construct NGA_GHS{1..5}.do reads then
# collapses to the household totals total_labor_days / total_family_labor_
# days / total_hired_labor_days / hired_labor_value.  We keep the
# PRE-collapse per-(plot, source) rows:
#   PersonDays  reported person-days of that source on the plot.
#               family = sum of weeks x days per week per member (W1-W3,
#                        days alone where weeks are missing), or the sum
#                        of members' days (W4).
#               hired  = Sigma over man/woman/child of (#hired * days each).
#               other  = sum of free/exchange days by category (W1-W3),
#                        or the products of worker counts and days (W4).
#   Wage        Hired pay on the plot across men, women and children.
#               W1 asks for cash. W2-W4 leave the treatment of pay in kind
#               unspecified. W5 includes its estimated value except food.
#               W3 asks the daily group rate. Family and other rows have
#               no reported rate.
# NO total_labor_days / total_family_labor_days / total_hired_labor_days /
# hired_labor_value -- those are HH / cross-source SUM / median-wage
# transformations over these rows, NEVER stored here.
#
# `source` (index) carries a harmonize_labor_source Preferred Label
# (family / hired / other).  `v` auto-joins from sample() at API time
# (plot_labor is NOT in the framework `_no_v_join` set).  plot (= plotid,
# format_id) aligns with crop_production / plot_inputs on (t, i, plot)
# (post-harvest round; t = PH_QUARTER[wave], matching crop_production).
#
# PP-round plot labor (sect11c1_planting{wN}, W2-W5) is NOT included: it is
# a SECOND round of the same source on the same plot, and folding it onto
# the same (plot, source) row would require a PP+PH SUM (the forbidden
# total) while a separate round level is outside the GAP-3 grain.  Documented
# partial.  W5: hired rows only, derive_w5_hired_labor below (GH #2005).

LABOR_FAMILY = 'family'
LABOR_HIRED = 'hired'
LABOR_OTHER = 'other'


# `stage`, in GhanaSPS's words (its harmonize_stage table).  2010-11 and 2012-13
# ask about work "for harvesting only".  2015-16 asks twice: "for harvesting and
# threshing", and "between planting and harvesting ... on non-harvest activities
# such as weeding, ridging, fertilizing, etc.".  2018-19 and 2023-24 ask once
# about all work since the last interview, so the stage is not resolved.
LABOR_HARVEST = 'harvesting'
LABOR_FIELD = 'field_management'
LABOR_ALL_STAGES = 'Farm-level'
PLOT_LABOR_INDEX = ['t', 'i', 'plot_id', 'stage', 'source']

#: 2015-16 lists up to eight members per plot (sa2q1{a-h}{1,2,3}); the earlier forms four.
W3_FAMILY_SLOTS = tuple('abcdefgh')


def _num(df, col):
    """pd.to_numeric on df[col] if present, else an all-NaN float Series."""
    if col in df.columns:
        return pd.to_numeric(df[col], errors='coerce')
    return pd.Series(np.nan, index=df.index, dtype='float64')


def _family_days_wide(df, slots=('a', 'b', 'c', 'd'),
                      id_t='sa2q1{let}1', n_t='sa2q1{let}2', d_t='sa2q1{let}3'):
    """Family person-days from the wide W1-W3 secta2 roster: Sigma over member
    slots of (weeks * days per week), using days per week alone where the
    weeks are missing (mirrors NGA_GHS1.do:642-643).  Each slot is one member
    ({let}1 is the member's id), so no head count enters.  NaN where no slot
    names a member; 0 where one does and no slot has its days.
    2015-16 has eight slots, a-h.  A named slot the file lacks is refused."""
    missing = [c for let in slots for c in (id_t.format(let=let), n_t.format(let=let),
                                            d_t.format(let=let)) if c not in df.columns]
    if missing:
        raise KeyError(f'Nigeria plot_labor: the family roster lacks {missing}')
    total = pd.Series(0.0, index=df.index)
    any_slot = pd.Series(False, index=df.index)
    for let in slots:
        present = _num(df, id_t.format(let=let)).notna()
        n = _num(df, n_t.format(let=let))
        d = _num(df, d_t.format(let=let))
        slot = (n * d).where(n.notna(), d)
        total = total.add(slot.where(present, 0.0).fillna(0.0), fill_value=0.0)
        any_slot = any_slot | present
    return total.where(any_slot, np.nan)


def _mwc_days(df, n_cols, d_cols):
    """Sigma over (man, woman, child) of #persons * days.  n_cols / d_cols are
    3-tuples of (count, days) column names.  NaN where no group is reported."""
    total = pd.Series(0.0, index=df.index)
    any_grp = pd.Series(False, index=df.index)
    for nc, dc in zip(n_cols, d_cols):
        n = _num(df, nc)
        d = _num(df, dc)
        total = total.add((n * d).fillna(0.0), fill_value=0.0)
        any_grp = any_grp | n.notna()
    return total.where(any_grp, np.nan)


def _mwc_days_direct(df, d_cols):
    """Sigma over (man, woman, child) of reported person-days (each a single
    column, the W1-W3 `other` block sa2q12a/b/c).  NaN where none reported."""
    total = pd.Series(0.0, index=df.index)
    any_grp = pd.Series(False, index=df.index)
    for dc in d_cols:
        d = _num(df, dc)
        total = total.add(d.fillna(0.0), fill_value=0.0)
        any_grp = any_grp | d.notna()
    return total.where(any_grp, np.nan)


def _family_wide_keys(df, slots=('a', 'b', 'c', 'd'), id_t='sa2q1{let}1',
                      d_t='sa2q1{let}3'):
    """Registry key of each :func:`_family_days_wide` row (GH #2142): a slot
    with a member and days makes it a weeks x days sum.  A 0 served where no
    slot has days is neither a sum nor an answer, and carries no key."""
    recorded = pd.Series(False, index=df.index)
    for let in slots:
        recorded |= (_num(df, id_t.format(let=let)).notna()
                     & _num(df, d_t.format(let=let)).notna())
    return line_keys(recorded, {WEEKS_TIMES_DAYS: True})


def _mwc_keys(df, n_cols, d_cols):
    """Registry key of each :func:`_mwc_days` row (GH #2142): a workers x days
    sum where some category has both cells; a gate zero where every recorded
    worker count is 0 and no days are.  A 0 served beside a positive count with
    no days carries no key."""
    product = pd.Series(False, index=df.index)
    for nc, dc in zip(n_cols, d_cols):
        product |= _num(df, nc).notna() & _num(df, dc).notna()
    # Match _num above when a roster omits a whole category.
    nobody = nobody_worked(df.reindex(columns=n_cols), df.reindex(columns=d_cols))
    return line_keys(product | nobody, {WORKERS_TIMES_DAYS: True}, gate_zero=nobody)


def _hired_cash(df, n_cols, d_cols, w_cols):
    """Pay of hired labor = Sigma over (man, woman, child) of
    (daily wage * hired person-days).  In 2023-24 the wage includes the
    estimated value of pay in kind (manual, A2b Q5).  hired person-days for a group =
    #hired * days.  NaN where no group reports both a wage and days."""
    total = pd.Series(0.0, index=df.index)
    any_pay = pd.Series(False, index=df.index)
    for nc, dc, wc in zip(n_cols, d_cols, w_cols):
        n = _num(df, nc)
        d = _num(df, dc)
        w = _num(df, wc)
        days = n * d
        pay = days * w
        total = total.add(pay.fillna(0.0), fill_value=0.0)
        any_pay = any_pay | (days.notna() & w.notna())
    return total.where(any_pay, np.nan)


def _plot_labor_assemble(t, hhid, plot, family, hired, other, wage, keys):
    """Build the (t, i, plot, source) frame from per-plot day/cash Series.

    family / hired / other : person-days Series aligned to the plot rows.
    wage : hired-labor cash Series (NaN for family/other rows).
    keys : {source: Derivation Series} aligned to the plot rows.
    Returns DataFrame indexed by (t, i, plot, source) with PersonDays, Wage,
    Derivation.
    """
    i = hhid.apply(format_id)
    p = plot.apply(format_id)
    rows = []
    for source, days in ((LABOR_FAMILY, family),
                         (LABOR_HIRED, hired),
                         (LABOR_OTHER, other)):
        piece = pd.DataFrame({
            'i': i.values,
            'plot_id': p.values,
            'source': source,
            'PersonDays': pd.to_numeric(days, errors='coerce').values,
            'Derivation': keys[source].to_numpy(),
        })
        if source == LABOR_HIRED:
            piece['Wage'] = pd.to_numeric(wage, errors='coerce').values
        else:
            piece['Wage'] = np.nan
        rows.append(piece)
    out = pd.concat(rows, ignore_index=True)
    out['t'] = t
    # Drop rows with no household / plot key or no reported person-days
    # (a source not used on the plot -> no item row).
    out = out[out['i'].notna() & out['plot_id'].notna() & out['PersonDays'].notna()]
    out = out.sort_values(['i', 'plot_id', 'source'])
    out = out.drop_duplicates(subset=['t', 'i', 'plot_id', 'source'], keep='first')
    out = out.set_index(['t', 'i', 'plot_id', 'source']).sort_index()
    out['Derivation'] = out['Derivation'].astype('string')
    return out[['PersonDays', 'Wage', 'Derivation']]


def at_labor_stage(frame, stage):
    """`frame`, indexed (t, i, plot_id, source), with `stage` added to the index."""
    return (frame.assign(stage=stage).set_index('stage', append=True)
            .reorder_levels(PLOT_LABOR_INDEX).sort_index())


W3_GROUP_PAY_KEY = 'Nigeria::plot_labor::group-day-pay'


def _hired_cash_whole_group(df, d_cols, w_cols):
    """Sum of days times daily group pay. Missing if no group reports both."""
    total = pd.Series(0.0, index=df.index)
    any_pay = pd.Series(False, index=df.index)
    for dc, wc in zip(d_cols, w_cols):
        pay = _num(df, dc) * _num(df, wc)
        total = total.add(pay.fillna(0.0), fill_value=0.0)
        any_pay = any_pay | pay.notna()
    return total.where(any_pay, np.nan)


def _w3_hired_keys(df, counts, days, wage):
    """Tag each sum independently. A days/pay pair needs no worker count."""
    from lsms_library.derivations import union_keys
    keys = _mwc_keys(df, counts, days)
    paid = wage.notna()
    keys.loc[paid] = keys.loc[paid].map(lambda k: union_keys([k, W3_GROUP_PAY_KEY]))
    return keys


# 2015-16's questions on the work between planting and harvesting: family
# sa2q1b_{a-h}{1,2,3}, hired men / women / children (number, days, pay per day),
# exchange days of men / women / children.
W3_FIELD_SLOT = dict(id_t='sa2q1b_{let}1', n_t='sa2q1b_{let}2', d_t='sa2q1b_{let}3')
W3_FIELD_HIRED = (('sa2q1c', 'sa2q1f', 'sa2q1i'), ('sa2q1d', 'sa2q1g', 'sa2q1j'))
W3_FIELD_PAY = ('sa2q1e', 'sa2q1h', 'sa2q1k')
W3_FIELD_OTHER = ('sa2q1n_a', 'sa2q1n_b', 'sa2q1n_c')


def plot_labor_w3_field(t, df):
    """2015-16's labour between planting and harvesting, one row per plot and
    source, as :func:`plot_labor_wide` builds the harvest questions.

    Wage: the form asks "how much in TOTAL would you pay per day to the hired
    men", so the pay of the group is days * answer.
    """
    other = _mwc_days_direct(df, W3_FIELD_OTHER)
    wage = _hired_cash_whole_group(df, W3_FIELD_HIRED[1], W3_FIELD_PAY)
    return _plot_labor_assemble(
        t, df['hhid'], df['plotid'],
        _family_days_wide(df, W3_FAMILY_SLOTS, **W3_FIELD_SLOT),
        _mwc_days(df, *W3_FIELD_HIRED), other,
        wage,
        {LABOR_FAMILY: _family_wide_keys(df, W3_FAMILY_SLOTS, W3_FIELD_SLOT['id_t'],
                                          W3_FIELD_SLOT['d_t']),
         LABOR_HIRED: _w3_hired_keys(df, *W3_FIELD_HIRED, wage),
         LABOR_OTHER: line_keys(other.notna(), {MEMBER_DAY_SUM: True})})


def plot_labor_wide(t, df, slots=('a', 'b', 'c', 'd'), group_pay=False):
    """Assemble plot_labor for a W1-W3 wide secta2 PH labor roster
    (sa2q* variable scheme; one row per (hhid, plotid)).  `slots` are the
    form's member slots: four in 2010-11 and 2012-13, eight in 2015-16.
    `group_pay`: the form asks the pay per day of all the hired men together
    (2015-16), not "the average daily wage paid to men" (2010-11, 2012-13)."""
    family = _family_days_wide(df, slots)
    counts = ('sa2q2', 'sa2q5', 'sa2q8')
    days = ('sa2q3', 'sa2q6', 'sa2q9')
    rates = ('sa2q4', 'sa2q7', 'sa2q10')
    hired = _mwc_days(df, counts, days)
    other = _mwc_days_direct(df, ('sa2q12a', 'sa2q12b', 'sa2q12c'))
    wage = (_hired_cash_whole_group(df, days, rates) if group_pay
            else _hired_cash(df, counts, days, rates))
    keys = {LABOR_FAMILY: _family_wide_keys(df, slots),
            LABOR_HIRED: (_w3_hired_keys(df, counts, days, wage) if group_pay
                          else _mwc_keys(df, counts, days)),
            LABOR_OTHER: line_keys(other.notna(), {MEMBER_DAY_SUM: True})}
    return _plot_labor_assemble(t, df['hhid'], df['plotid'],
                                family, hired, other, wage, keys)


def plot_labor_split(t, fam_df, hired_df, fam_days_col='sa2aq1b',
                     n_cols=('sa2bq2', 'sa2bq5', 'sa2bq8'),
                     d_cols=('sa2bq3', 'sa2bq6', 'sa2bq9'),
                     w_cols=('sa2bq4', 'sa2bq7', 'sa2bq10'),
                     other_n=('sa2bq14a', 'sa2bq14b', 'sa2bq14c'),
                     other_d=('sa2bq15a', 'sa2bq15b', 'sa2bq15c')):
    """Assemble plot_labor for the W4 split PH roster: a long family roster
    (secta2a, one row per family worker, days in `fam_days_col`) summed to
    plot level, joined to the plot-level hired/other roster (secta2b).
    Mirrors NGA_GHS4.do:788-838 (sa2aq*/sa2bq* scheme)."""
    fam = fam_df.copy()
    fam['_i'] = fam['hhid'].apply(format_id)
    fam['_plot'] = fam['plotid'].apply(format_id)
    fam['_days'] = pd.to_numeric(fam.get(fam_days_col), errors='coerce')
    fam_plot = (fam.groupby(['_i', '_plot'])['_days']
                .sum(min_count=1).rename('family').reset_index())

    h = hired_df.copy()
    h['_i'] = h['hhid'].apply(format_id)
    h['_plot'] = h['plotid'].apply(format_id)
    h['hired'] = _mwc_days(h, n_cols, d_cols).values
    h['other'] = _mwc_days(h, other_n, other_d).values
    h['wage'] = _hired_cash(h, n_cols, d_cols, w_cols).values
    h['hired_key'] = _mwc_keys(h, n_cols, d_cols)
    h['other_key'] = _mwc_keys(h, other_n, other_d)
    h_plot = h[['_i', '_plot', 'hired', 'other', 'wage', 'hired_key', 'other_key']].drop_duplicates(
        ['_i', '_plot'])

    merged = fam_plot.merge(h_plot, on=['_i', '_plot'], how='outer')
    hhid = merged['_i']
    plot = merged['_plot']
    # _i / _plot are already format_id-applied; pass through identity so
    # _plot_labor_assemble's format_id is a no-op on the canonical strings.
    family = merged['family']
    hired = merged.get('hired')
    other = merged.get('other')
    wage = merged.get('wage')
    # GH #2142: a family row sums its members' day cells (one row per member)
    keys = {LABOR_FAMILY: line_keys(family.notna(), {MEMBER_DAY_SUM: True}),
            LABOR_HIRED: merged['hired_key'], LABOR_OTHER: merged['other_key']}
    rows = []
    for source, days in ((LABOR_FAMILY, family),
                         (LABOR_HIRED, hired),
                         (LABOR_OTHER, other)):
        piece = pd.DataFrame({
            'i': hhid.values,
            'plot_id': plot.values,
            'source': source,
            'PersonDays': pd.to_numeric(days, errors='coerce').values
            if days is not None else np.nan,
            'Derivation': keys[source].to_numpy(),
        })
        piece['Wage'] = (pd.to_numeric(wage, errors='coerce').values
                         if source == LABOR_HIRED and wage is not None else np.nan)
        rows.append(piece)
    out = pd.concat(rows, ignore_index=True)
    out['t'] = t
    out = out[out['i'].notna() & out['plot_id'].notna() & out['PersonDays'].notna()]
    out = out.sort_values(['i', 'plot_id', 'source'])
    out = out.drop_duplicates(subset=['t', 'i', 'plot_id', 'source'], keep='first')
    out = out.set_index(['t', 'i', 'plot_id', 'source']).sort_index()
    out['Derivation'] = out['Derivation'].astype('string')
    return out[['PersonDays', 'Wage', 'Derivation']]


#: plot_labor's files, W1-W4: {wave: (family file, hired / other file)}; the
#: W1-W3 roster holds both.  The country script reads the same ones.
_PLOT_LABOR_FILES = {
    '2010-11': ('Data/Post Harvest Wave 1/Agriculture/secta2_harvestw1.dta',),
    '2012-13': ('Data/Post Harvest Wave 2/Agriculture/secta2_harvestw2.dta',),
    '2015-16': ('Data/secta2_harvestw3.dta',),
    '2018-19': ('Data/secta2a_harvestw4.dta', 'Data/secta2b_harvestw4.dta'),
}


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Nigeria (GH #2142).

    One row per file row, with the original cell names.  W1-W3 have one row
    per plot.  W4 has a row per member and a hired/other row per plot.  W5
    has one hired row per plot including the dates of the last interview
    and the planting visit (GH #2005).  The combined index is ``(t, i, plot_id)``.
    Asking for W5 alone retains ``stage`` (Farm-level) and ``source`` (hired).
    W1-W3 carry each family slot's weeks again as the builder uses them,
    ``<weeks>_summed``, covering both sets of eight slots in 2015-16.
    The value is 1 where weeks are blank beside recorded days
    per week, blank where the slot names no member.
    In 2015-16 ``<slot>_over_180_days`` flags a single member reporting
    more than 180 days on this plot in one stage. A missing contribution
    has a missing flag. This is a review threshold and never caps the sum.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    waves = [*_PLOT_LABOR_FILES, '2023-24']
    rounds = {k: w for w in waves for k in (w, PH_QUARTER[w])}
    selected = rounds.get(str(wave))
    if wave is not None and selected is None:
        raise KeyError(f'Nigeria plot_labor_inputs has no wave {wave!r}. Waves: {waves}')
    slots = [f'sa2q1{let}' for let in W3_FAMILY_SLOTS]          # harvest
    slots += [f'sa2q1b_{let}' for let in W3_FAMILY_SLOTS]      # 2015-16, before it
    wide = [f'{slot}{n}' for slot in slots for n in (1, 2, 3)]
    wide += [c for cols in (*W3_FIELD_HIRED, W3_FIELD_PAY, W3_FIELD_OTHER) for c in cols]
    wide += [f'sa2q{n}' for n in range(2, 11)] + [f'sa2q12{g}' for g in 'abc']
    split = ['indiv', 'sa2aq1b'] + [f'sa2bq{n}' for n in range(2, 11)]
    split += [f'sa2bq{n}{g}' for n in (14, 15) for g in 'abc']
    frames = []
    for w, files in _PLOT_LABOR_FILES.items():
        if selected is not None and selected != w:
            continue
        for fn in files:
            raw = get_dataframe(str(countries_root() / 'Nigeria' / w / fn),
                                convert_categoricals=False)
            out = raw[[c for c in wide + split if c in raw.columns]].copy()
            for slot in [s for s in slots if f'{s}1' in out]:
                weeks, days = _num(out, f'{slot}2'), _num(out, f'{slot}3')
                used = weeks.where(weeks.notna() | days.isna(), 1.0)
                out[f'{slot}2_summed'] = used.where(_num(out, f'{slot}1').notna())
                if w == '2015-16':
                    contribution = out[f'{slot}2_summed'].astype('Float64') * days
                    out[f'{slot}_over_180_days'] = contribution.gt(180)
            out.index = pd.MultiIndex.from_arrays(
                [[PH_QUARTER[w]] * len(raw), raw['hhid'].apply(format_id),
                 raw['plotid'].apply(format_id)], names=['t', 'i', 'plot_id'])
            frames.append(out)
    if selected in (None, '2023-24'):
        hired = _w5_hired_answers('2023-24').drop(columns='since_call')
        if selected == '2023-24':
            return hired
        frames.append(hired.droplevel(['stage', 'source']))
    return pd.concat(frames)


def inputs_w3_group_pay(wave=None):
    """Both stages' days and daily group pay on the same plot record."""
    if wave not in (None, '2015-16', '2016Q1'):
        raise KeyError(f'Group pay applies only to 2015-16, got {wave!r}')
    fields = [*W3_FIELD_HIRED[1], *W3_FIELD_PAY,
              'sa2q3', 'sa2q6', 'sa2q9', 'sa2q4', 'sa2q7', 'sa2q10']
    return plot_labor_inputs('2015-16')[fields]


# W5 (2023-24) post-harvest labour, GH #2005.  Only the HIRED block is served.
# A person type is 1 men, 2 women, 3 children under 15.
W5_HIRED_WINDOW_KEY = 'Nigeria::plot_labor::w5-hired-since-last-phone-call'
WORKERS_TIMES_DAYS_KEY = WORKERS_TIMES_DAYS
_W5_PH = 'Post Harvest Wave 5/'
_W5_HIRED = [f'sa2bq{q}_{k}' for q in (1, 2, 3, 5) for k in (1, 2, 3)]
_W5_WINDOW = ['mm_plot', 'last_interview_plot', 'ppVisitDate', 'ppVisitDate2']
_W5_RELEASE = 'NGA_2023_GHSP-W5_v02_M'


def _w5_date(col):
    """'August 21, 2023', 'December 12 2023' and '2023-08-21' as dates."""
    text = col.astype('string').str.replace(',', '')
    named = pd.to_datetime(text, format='%B %d %Y', errors='coerce')
    return named.fillna(pd.to_datetime(text, format='%Y-%m-%d', errors='coerce'))


def _w5_with_window(hired_df, roster_df, cover_df):
    """The hired answers, with the facts that say what their days count from.

    ``since_call`` is True where that is a phone interview: a plot of the
    phone study (``mm_plot`` = 1) whose date (``last_interview_plot``) is not
    the household's planting visit (``ppVisitDate`` / ``ppVisitDate2`` of
    secta_harvestw5).  Household 189131 is in the study and its two plots show
    the planting visit.

    Refused: a plot of the study with no ``last_interview_plot`` or no planting
    visit, and a plot whose ``mm_plot`` is neither 1 nor 2.  ``mm_plot`` = 2 is
    read as "since the planting visit" and its dates are not checked here (all
    2,722 such plots in the release agree).
    """
    for name, frame, wanted in (('Agriculture/secta1_harvestw5', roster_df, _W5_WINDOW[:2]),
                                ('Household/secta_harvestw5', cover_df, _W5_WINDOW[2:])):
        lacking = [c for c in wanted if c not in frame]
        if lacking:
            absent_in_v03 = [c for c in lacking if c in ('last_interview_plot', 'ppVisitDate')]
            note = f" Release v03 omits {', '.join(absent_in_v03)}." if absent_in_v03 else ""
            raise KeyError(f'Nigeria plot_labor 2023-24: {name} has no {", ".join(lacking)}. '
                           f'The build needs release {_W5_RELEASE}.{note}')
    repeated = int(cover_df['hhid'].duplicated().sum())
    if repeated:
        raise ValueError(f'Nigeria plot_labor 2023-24: Household/secta_harvestw5 (release '
                         f'{_W5_RELEASE}) repeats a household on {repeated} rows')
    plots = ['hhid', 'plotid']
    raw = hired_df.merge(roster_df[plots + _W5_WINDOW[:2]], on=plots, how='left',
                         validate='one_to_one')
    raw = raw.merge(cover_df[['hhid'] + _W5_WINDOW[2:]], on='hhid', how='left',
                    validate='many_to_one')
    start, *visits = (_w5_date(raw[c]) for c in _W5_WINDOW[1:])
    study = raw['mm_plot'] == 1
    undated = start.isna() | (visits[0].isna() & visits[1].isna())
    unknown = ~raw['mm_plot'].isin([1, 2]) | (study & undated)
    if unknown.any():
        raise ValueError(f'Nigeria plot_labor 2023-24: {int(unknown.sum())} hired plots '
                         'have no start date for their days (secta1_harvestw5 mm_plot, '
                         'last_interview_plot; secta_harvestw5 ppVisitDate)')
    return raw.assign(since_call=study & (start != visits[0]) & (start != visits[1]))


def derive_w5_hired_labor(hired_df, roster_df, cover_df):
    """W5's hired days and pay per plot, and the key of the short windows.

    The post-harvest form asks, since the date shown on the screen, how many
    [person type] were hired on the plot (sa2bq2), how many days ONE typical
    person worked (sa2bq3) and the pay per person per day (sa2bq5; the manual
    has the interviewer add the value of pay in kind, without food).  So
    PersonDays = sum of workers x days, and Wage = sum of workers x days x
    rate, as in W4.

    The date shown is the planting visit, or, for most plots of the mixed-mode
    phone study, the last phone call (:func:`_w5_with_window`).  The numbers
    are served as recorded either way.  Every row carries :data:`WORKERS_TIMES_DAYS_KEY`; a
    row counted from the last call carries :data:`W5_HIRED_WINDOW_KEY` too.
    Its earlier hired days are in no held file.

    Returns PersonDays, Wage and Derivation at (t, i, plot_id, stage, source).
    Refuses a phone-study plot whose window is unknown, and a plot not marked
    in or out of the study (:func:`_w5_with_window`).  The files are release v02:
    v03 has neither ``last_interview_plot`` nor ``ppVisitDate``, so the build
    stops there.
    """
    from lsms_library.derivations import union_keys
    t = PH_QUARTER['2023-24']
    raw = _w5_with_window(hired_df, roster_df, cover_df)
    n, d, w = ([f'sa2bq{q}_{k}' for k in (1, 2, 3)] for q in (2, 3, 5))
    out = pd.DataFrame({
        't': t,
        'i': raw['hhid'].apply(format_id),
        'plot_id': raw['plotid'].apply(format_id),
        'stage': LABOR_ALL_STAGES,
        'source': LABOR_HIRED,
        'PersonDays': _mwc_days(raw, n, d),
        'Wage': _hired_cash(raw, n, d, w),
        'Derivation': pd.Series(WORKERS_TIMES_DAYS_KEY, index=raw.index, dtype='string'),
    })
    out.loc[raw['since_call'], 'Derivation'] = union_keys(
        [WORKERS_TIMES_DAYS_KEY, W5_HIRED_WINDOW_KEY])
    out = out[out['PersonDays'].notna()]
    return out.set_index(PLOT_LABOR_INDEX).sort_index()


def _w5_labor_source(wave, stem):
    """One W5 post-harvest file (``stem`` with its folder), codes as numbers."""
    from lsms_library.local_tools import get_dataframe
    if wave not in ('2023-24', PH_QUARTER['2023-24']):
        raise KeyError(f'Nigeria plot_labor: no W5 labour answers for {wave!r}')
    return get_dataframe(_data_path('2023-24', _W5_PH + stem + '.dta'),
                         convert_categoricals=False)


def _w5_labor_index(raw, source):
    return pd.MultiIndex.from_arrays(
        [[PH_QUARTER['2023-24']] * len(raw), raw['hhid'].map(format_id),
         raw['plotid'].map(format_id), [LABOR_ALL_STAGES] * len(raw), [source] * len(raw)],
        names=PLOT_LABOR_INDEX)


def _w5_hired_answers(wave):
    raw = _w5_with_window(*(_w5_labor_source(wave, stem) for stem in (
        'Agriculture/secta2b_harvestw5', 'Agriculture/secta1_harvestw5',
        'Household/secta_harvestw5')))
    out = raw[['hhid', 'plotid', *_W5_HIRED, *_W5_WINDOW, 'since_call']]
    return out.set_index(_w5_labor_index(raw, LABOR_HIRED)).sort_index()


def inputs_w5_hired_since_last_phone_call(wave='2023-24'):
    """The hired answers of the plots whose window starts at the last call."""
    out = _w5_hired_answers(wave)
    return out[out['since_call']].drop(columns='since_call')


def inputs_w5_family_days_per_week(wave='2023-24'):
    """The W5 family answers that ``plot_labor`` leaves out.

    One row per member and plot with a Yes (sa2aq1 = 1).  sa2aq2 is days PER
    WEEK and sa2aq3 hours per day; no file gives the number of weeks, so
    neither is a total and their product is not one either.
    """
    raw = _w5_labor_source(wave, 'Agriculture/secta2a_harvestw5')
    raw = raw[raw['sa2aq1'] == 1]
    out = raw[['hhid', 'plotid', 'indiv', 'sa2aq1', 'sa2aq2', 'sa2aq3']]
    return out.set_index(_w5_labor_index(raw, LABOR_FAMILY)).sort_index()


# ---------------------------------------------------------------------
# people_last7days (GAP 3, grain 1) -- individual 7-day activity
# ---------------------------------------------------------------------
#
# Natural grain (t, i, pid): one row per household member, with the
# reported last-7-days labor-activity items the WB code (NGA_GHS{1..5}.do
# labor section) builds:
#   farm_work / SOB_work / wage_work  0/1 did the member do farm work /
#                                     own-business work / wage work in the
#                                     last 7 days
#   farm_hrs / SB_hrs / wage_hrs      hours spent on each (last 7 days)
#   Industry                          harmonized industry of the member's
#                                     wage/main work (harmonize_industry
#                                     Preferred Label; <NA> for non-workers)
#   working_age                       0/1 member is of working age (the WB
#                                     `s3q1==1` / `s4aq1==1` filter)
# Reported per-individual ONLY -- no household rollups.  `v` auto-joins
# from sample() at API time (people_last7days is NOT in `_no_v_join`).
# `pid` matches household_roster's pid (raw indiv as string).
#
# Per-wave source (the labor module):
#   W1 2010-11  sect3_plantingw1   s3q* ; hours via job-type logic (s3q18/30)
#   W2 2012-13  sect3a_plantingw2  s3aq*; hours via s3aq18/31
#   W3 2015-16  sect3_plantingw3   s3q* ; hours direct s3q5b/6b/4b
#   W4 2018-19  sect3_plantingw4   s3q* ; hours direct s3q5b/6b/4b
#   W5 2023-24  sect4a_harvestw5   s4aq*; own scheme (post-harvest module)

# WB industry grouping over the section-3 industry code (s3q14, 1-14):
#   1 -> Agriculture; 2 -> Mining; 3-5 -> Manufacturing; 6 -> Construction;
#   7-14 -> Services.  (No Fishing branch in this code list.)  Registered in
#   harmonize_industry.  W5 uses ISIC-style s4aq41_code ranges instead.
def _industry_from_s3q14(code):
    c = pd.to_numeric(code, errors='coerce')
    out = pd.Series(pd.NA, index=c.index, dtype='string')
    out = out.mask(c == 1, 'Agriculture')
    out = out.mask(c == 2, 'Mining')
    out = out.mask(c.between(3, 5), 'Manufacturing')
    out = out.mask(c == 6, 'Construction')
    out = out.mask(c.between(7, 14), 'Services')
    return out


def _industry_from_isic(code):
    """W5 ISIC-style code (s4aq41_code) -> harmonized industry label,
    mirroring NGA_GHS5.do:1315-1320 ranges."""
    c = pd.to_numeric(code, errors='coerce')
    out = pd.Series(pd.NA, index=c.index, dtype='string')
    out = out.mask((c > 100) & (c < 300), 'Agriculture')
    out = out.mask((c > 300) & (c < 400), 'Fishing')
    out = out.mask((c > 500) & (c < 1000), 'Mining')
    out = out.mask((c >= 1010) & (c <= 4000), 'Manufacturing')
    out = out.mask((c >= 4100) & (c <= 4500), 'Construction')
    out = out.mask((c >= 4501) & (c <= 10000), 'Services')
    return out


def _dummy01(series, yes=1, no=2):
    """Recode a yes/no item to 1.0/0.0 (yes->1, no->0); NaN otherwise."""
    c = pd.to_numeric(series, errors='coerce')
    out = pd.Series(np.nan, index=c.index, dtype='float64')
    out = out.where(~(c == yes), 1.0)
    out = out.where(~(c == no), 0.0)
    return out


def people_last7days_from_s3q(t, df, hhid='hhid', indiv='indiv',
                              farm='s3q5', sob='s3q6', wage='s3q4',
                              working='s3q1', industry='s3q14',
                              hrs_mode='direct',
                              farm_hrs='s3q5b', sb_hrs='s3q6b', wage_hrs='s3q4b',
                              hour_job1='s3q18', hour_job2='s3q30'):
    """Build people_last7days for a section-3 (s3q*/s3aq*) labor module.

    hrs_mode='direct'  hours read straight from per-activity columns
                       (W3/W4 s3q5b/6b/4b).
    hrs_mode='joblogic' hours derived from job-1/job-2 totals (W1/W2):
                       a coarse fallback -- assign the reported job hours to
                       farm if the member did farm work, else to wage work,
                       so per-activity hours are at least non-degenerate.
    """
    farm_work = _dummy01(df[farm]) if farm in df.columns else pd.Series(np.nan, index=df.index)
    sob_work = _dummy01(df[sob]) if sob in df.columns else pd.Series(np.nan, index=df.index)
    wage_work = _dummy01(df[wage]) if wage in df.columns else pd.Series(np.nan, index=df.index)
    working_age = (pd.to_numeric(df[working], errors='coerce') == 1).astype('float64') \
        if working in df.columns else pd.Series(np.nan, index=df.index)

    if hrs_mode == 'direct':
        fh = _num(df, farm_hrs)
        sh = _num(df, sb_hrs)
        wh = _num(df, wage_hrs)
        # WB zeros the activity hours where the activity dummy is 'no'.
        fh = fh.where(~(farm_work == 0), 0.0)
        sh = sh.where(~(sob_work == 0), 0.0)
        wh = wh.where(~(wage_work == 0), 0.0)
    else:  # joblogic (W1/W2): coarse split of reported job hours
        h1 = _num(df, hour_job1)
        h2 = _num(df, hour_job2)
        tot = h1.add(h2, fill_value=0).where(h1.notna() | h2.notna(), np.nan)
        fh = tot.where(farm_work == 1, 0.0)
        wh = tot.where((wage_work == 1) & ~(farm_work == 1), 0.0)
        sh = tot.where((sob_work == 1) & ~(farm_work == 1) & ~(wage_work == 1), 0.0)

    ind = (_industry_from_s3q14(df[industry])
           if industry in df.columns
           else pd.Series(pd.NA, index=df.index, dtype='string'))
    # WB zeros activity items for non-working-age members; mirror by
    # blanking work dummies / hours / industry where working_age==0.
    notwa = (working_age == 0)
    for s in (farm_work, sob_work, wage_work):
        s.loc[notwa] = 0.0
    for s in (fh, sh, wh):
        s.loc[notwa] = 0.0
    ind = ind.mask(notwa, pd.NA)
    # Industry only meaningful for wage workers.
    ind = ind.where(wage_work == 1, pd.NA)

    out = pd.DataFrame({
        'i': df[hhid].apply(format_id).values,
        'pid': _to_pid(df[indiv]).values,
        'farm_work': farm_work.values,
        'SOB_work': sob_work.values,
        'wage_work': wage_work.values,
        'farm_hrs': fh.values,
        'SB_hrs': sh.values,
        'wage_hrs': wh.values,
        'Industry': ind.values,
        'working_age': working_age.values,
    })
    out['t'] = t
    out = out[out['i'].notna() & out['pid'].notna()]
    out = out.drop_duplicates(subset=['t', 'i', 'pid'], keep='first')
    out = out.set_index(['t', 'i', 'pid']).sort_index()
    return _work_flags_boolean(out[['farm_work', 'SOB_work', 'wage_work',
                                    'farm_hrs', 'SB_hrs', 'wage_hrs', 'Industry',
                                    'working_age']])


def _either01(a, b, yes=1, no=2):
    """Two yes/no items, either of which reports the activity: 1.0 where
    either answer is Yes, 0.0 where BOTH answers are No, NaN otherwise
    (GH #2188, ruling @ligon 2026-12-21: "Any Yes is Yes. A No needs both
    answers No. Anything else is NA")."""
    a = pd.to_numeric(a, errors='coerce')
    b = pd.to_numeric(b, errors='coerce')
    out = pd.Series(np.nan, index=a.index, dtype='float64')
    out = out.where(~((a == no) & (b == no)), 0.0)
    out = out.where(~((a == yes) | (b == yes)), 1.0)
    return out


# The four 0/1 work flags, served nullable Boolean in every wave (GH #2184,
# the #2031 ruling "type at the source"; GH #2188).  Built as float 1.0 /
# 0.0 / NaN and cast last: True / False / NA, values unchanged.
PEOPLE_LAST7DAYS_FLAGS = ('farm_work', 'SOB_work', 'wage_work', 'working_age')


def _work_flags_boolean(out):
    out = out.copy()
    for col in PEOPLE_LAST7DAYS_FLAGS:
        out[col] = pd.to_numeric(out[col], errors='coerce').astype('boolean')
    return out


def people_last7days_from_s4aq(t, df, hhid='hhid', indiv='indiv'):
    """Build people_last7days for the W5 post-harvest labor module
    (sect4a_harvestw5, s4aq* scheme).

    The three work flags read the direct seven-day questions, as W1-W4 do
    (GH #2188, ruling @ligon 2026-12-21):

      wage_work  s4aq4   "Did [NAME] do any work for someone else who is not
                         a member of this HH?"
      farm_work  s4aq10 OR s4aq11  (work on / help on HH farming)
      SOB_work   s4aq6 OR s4aq8    (operate / help in a non-farm business)

    Any Yes is Yes, a No needs both answers No, anything else is NA
    (`_either01`).  Until that ruling W5 mirrored NGA_GHS5.do:1299-1337:
    wage_work was a main-occupation code (s4aq40_code > 0, zeroed where
    s4aq32 == 2), farm_work let a No in s4aq10 overwrite a Yes in s4aq11, and
    SOB_work read s4aq6 alone.  The do-file indicator is no longer served.
    The hours are s4aq12 / s4aq7 / s4aq5, zeroed where s4aq11 / s4aq6 / s4aq4
    is No, except that a business helper (s4aq8 Yes, s4aq6 No) is served the
    hours of the help, s4aq9 (GH #2188, ruling @ligon 2026-12-21: "read
    s4aq9").  A member who answers Yes to both s4aq6 and s4aq8 keeps s4aq7:
    the two hours are not summed.  Industry is served only where wage_work
    is True, so its coverage moves with wage_work."""
    def col(name):
        return df[name] if name in df.columns else pd.Series(np.nan, index=df.index)

    wage_work = _dummy01(col('s4aq4'))
    farm_work = _either01(col('s4aq10'), col('s4aq11'))
    sob_work = _either01(col('s4aq6'), col('s4aq8'))
    working_age = (pd.to_numeric(df['s4aq1'], errors='coerce') == 1).astype('float64') \
        if 's4aq1' in df.columns else pd.Series(np.nan, index=df.index)

    farm_hrs = _num(df, 's4aq12')
    sb_hrs = _num(df, 's4aq7')
    wage_hrs = _num(df, 's4aq5')
    if 's4aq11' in df.columns:
        farm_hrs = farm_hrs.where(~(pd.to_numeric(df['s4aq11'], errors='coerce') == 2), 0.0)
    if 's4aq6' in df.columns:
        sb_hrs = sb_hrs.where(~(pd.to_numeric(df['s4aq6'], errors='coerce') == 2), 0.0)
        if 's4aq8' in df.columns:
            # A business helper's own hours (GH #2188): s4aq9, never summed
            # with s4aq7 (a helper has no s4aq7).
            helper = ((pd.to_numeric(df['s4aq6'], errors='coerce') == 2)
                      & (pd.to_numeric(df['s4aq8'], errors='coerce') == 1))
            sb_hrs = sb_hrs.where(~helper, _num(df, 's4aq9'))
    if 's4aq4' in df.columns:
        wage_hrs = wage_hrs.where(~(pd.to_numeric(df['s4aq4'], errors='coerce') == 2), 0.0)

    ind = (_industry_from_isic(df['s4aq41_code'])
           if 's4aq41_code' in df.columns
           else pd.Series(pd.NA, index=df.index, dtype='string'))
    notwa = (working_age == 0)
    for s in (farm_work, sob_work, wage_work, farm_hrs, sb_hrs, wage_hrs):
        s.loc[notwa] = 0.0
    ind = ind.mask(notwa, pd.NA).where(wage_work == 1, pd.NA)

    out = pd.DataFrame({
        'i': df[hhid].apply(format_id).values,
        'pid': _to_pid(df[indiv]).values,
        'farm_work': farm_work.values,
        'SOB_work': sob_work.values,
        'wage_work': wage_work.values,
        'farm_hrs': farm_hrs.values,
        'SB_hrs': sb_hrs.values,
        'wage_hrs': wage_hrs.values,
        'Industry': ind.values,
        'working_age': working_age.values,
    })
    out['t'] = t
    out = out[out['i'].notna() & out['pid'].notna()]
    out = out.drop_duplicates(subset=['t', 'i', 'pid'], keep='first')
    out = out.set_index(['t', 'i', 'pid']).sort_index()
    return _work_flags_boolean(out[['farm_work', 'SOB_work', 'wage_work',
                                    'farm_hrs', 'SB_hrs', 'wage_hrs', 'Industry',
                                    'working_age']])


# ---------------------------------------------------------------------
# community_prices (GAP C) -- item-level reported community food prices
# ---------------------------------------------------------------------
#
# Natural grain (t, v, j, u, variety, obs): native item/size identities
# in W1/W2; existing unknown_variety in W3-W5, plus physical reading slot
# from the post-harvest COMMUNITY questionnaire's food-price module
# (Section C8 "Food Prices", file sectc8_harvest{wN}; W3 splits it across
# sectc8a / sectc8b; W5 lives under Post Harvest Wave 5/Community/).  This
# is a CLUSTER-level table: there is no household i.  `v` is the native
# community-questionnaire EA id (`ea`), which maps to the SAME keyspace as
# sample().v (sample publishes the same composite cluster_id; GH #323), so community_prices.v
# joins households via their cluster.  Item-level REPORTED prices only --
# NOT an index, NOT a median/mean across clusters, NOT an HH-median
# imputation (those are transformations over these rows).
#
# Stores the REPORTED field only:
#   Price   the surveyed prevailing price of one unit `u` of item `j` in
#           cluster `v` at the present time (Naira).  W1/W2 sc8q2/c8q2;
#           W3-W5 c8q3 / c8aq3.
#
# Labels (the community-price arm of label unification):
#   j  -> the SHARED harmonize_food Preferred Label, so community_prices.j
#         joins food_acquired.j and crop_production.crop.  W3-W5 carry the
#         consumption-module item_cd scheme already registered in
#         harmonize_food (resolved via Code, exactly like food_acquired).
#         W1/W2 use the community questionnaire's OWN (disjoint) item-code
#         scheme -- mapped here by NAME to the canonical Preferred Label via
#         _W1W2_PRICE_ITEM, reusing existing food labels where the priced
#         good is a consumption-module food and adding only genuinely new
#         price-questionnaire prepared-food/drink items (Moi moi, Akara,
#         soups, Kunu, juices, ...).  Tobacco/cigarettes (non-food) dropped.
#   u  -> the SHARED `u` table base Preferred Label via _canon_unit.  W3-W5
#         record the unit per row (sc8q2/c8q2/c8aq2); W1/W2 do NOT carry a
#         unit column -- the questionnaire fixes one unit per item, so the
#         unit printed beside the item in that round is supplied from
#         _W1W2_PRICE_UNIT / _W2_PRICE_UNIT (GH #2367).
#
# t = PH_QUARTER[wave] for the post-harvest C8 rows built here.  The
# post-planting round prices food too (Section C2, not C8; GH #587): its rows
# are built by pp_community_prices.py at PP_QUARTER[wave] and appended by
# each wave script (combine_rounds).  Everything below describes C8 / PH.


# W1/W2 community-price questionnaire (Section C8) item codes -> canonical
# harmonize_food Preferred Label.  The 4-digit data codes encode a size
# variant as `base*10 + size` (e.g. 1511 = item 151 size 1), so the build
# resolves a data code by trying the code itself, then `code // 10`.
# On W2's list the last digit of eight codes is NOT a size but another good:
# 611 / 612 (61 / 61b on the form), 1061 / 1062, 1921 / 1922 (ground, unground
# ogbono) and 1931 / 1932 (shelled, unshelled melon).  Each has an entry of its
# own; never enter 192 or 193 (GH #2360).  Salt (1911 wrap, 1912 container) is
# one good, entered code by code because no base code 191 is printed.
_W1W2_PRICE_ITEM = {
    1: 'Guinea corn/sorghum', 2: 'Millet', 3: 'Maize', 4: 'Maize',
    5: 'Rice--local', 6: 'Rice--local', 7: 'Rice--imported', 8: 'Bread',
    9: 'Buns/Pofpof/Donuts', 10: 'Biscuits', 11: 'Maize flour',
    20: 'Millet flour', 21: 'Wheat flour', 22: 'Yam flour',
    23: 'Cassava flour', 24: 'Plantain flour', 30: 'Cassava--roots',
    31: 'Yam--roots', 32: 'Gari--white', 33: 'Gari--yellow', 34: 'Cocoyam',
    35: 'Plantains', 36: 'Sweet potatoes', 37: 'Potatoes',
    38: 'Fufu/Cassava dough (akpu)', 50: 'Cowpeas (brown or white)', 51: 'Soya beans',
    52: 'Moi moi', 53: 'Akara (bean cake)', 54: 'Kulikuli (groundnut cake)',
    55: 'Locust bean', 60: 'Bambara nut', 61: 'Groundnuts',
    62: 'Kola nut', 63: 'Palm nuts', 64: 'Cashew nut', 65: 'Coconut',
    70: 'Palm oil', 71: 'Coconut oil', 72: 'Sheabutter',
    73: 'Butter/Margarine', 74: 'Cheese (wara)', 75: 'Animal fat',
    76: 'Groundnut oil', 78: 'Butter/Margarine', 80: 'Bananas',
    81: 'Watermelon', 82: 'Orange/tangerine', 83: 'Mangoes', 84: 'Pawpaw',
    85: 'Avocado pear', 86: 'Pineapples', 87: 'Pineapple juice',
    88: 'Orange juice', 90: 'Fruit canned', 91: 'Fruit juice canned/Pack',
    101: 'Tomatoes', 102: 'Onions', 103: 'Garden eggs/egg plant',
    104: 'Okra--fresh', 105: 'Okra--dried', 106: 'Pepper',
    107: 'Cabbage', 108: 'Cucumber',
    109: 'Leaves (Cocoyam, Spinach, etc.)', 111: 'Tomato puree (canned)',
    120: 'Chicken', 121: 'Duck', 122: 'Other domestic poultry',
    123: 'Wild game meat', 125: 'Agricultural eggs', 126: 'Local eggs',
    130: 'Beef', 131: 'Mutton', 132: 'Pork', 133: 'Goat',
    134: 'Wild game meat', 136: 'Canned beef/corned beef',
    140: 'Fish--fresh', 141: 'Fish--frozen', 142: 'Fish--smoked',
    143: 'Fish--dried', 144: 'Fish--fried', 145: 'Snails',
    146: 'Seafood (lobster, crab, prawns, etc)', 147: 'Canned fish/seafood',
    150: 'Fresh milk', 151: 'Milk powder', 152: 'Baby milk powder',
    153: 'Milk tinned (unsweetened)', 154: 'Soya milk',
    155: 'Other milk products', 160: 'Coffee',
    161: 'Chocolate drinks (including Milo)', 162: 'Tea',
    170: 'Cooked rice and stew', 171: 'Fufu and soup', 172: 'Tuo and soup',
    173: 'Amala and soup', 174: 'Gari and soup',
    175: 'Pounded yam and soup', 180: 'Sugar', 181: 'Jams', 182: 'Honey',
    183: 'Other sweets and confectionary', 184: 'Ice cream',
    190: 'Condiments (salt, spices, pepper, etc)', 200: 'Bottled water',
    201: 'Sachet water', 202: 'Malt drinks',
    203: 'Soft drinks (Coca Cola, spirit, etc)', 204: 'Kunu',
    611: 'Groundnuts (shelled)', 612: 'Groundnuts (unshelled)',
    1061: 'Fresh Pepper', 1062: 'Dry Pepper',
    1911: 'Salt', 1912: 'Salt', 1921: 'Ground Ogbono', 1922: 'Unground Ogbono',
    1931: 'Melon (shelled)', 1932: 'Melon (unshelled)',
    900: 'Beer (local and imported)', 901: 'Beer (local and imported)',
    903: 'Palm wine', 904: 'Pito', 905: 'Other alcoholic beverages',
    906: 'Gin',
}

# W1/W2 Section C8 unit, as printed beside each item (GH #2367).  The released
# files carry no unit or size column, so the form is the main source; some value
# labels also state a size or container and agree, except W2's sachet water
# ("CL" there, "50 CL" on the form, which is served).  A code
# whose last digit changes the unit (1602 coffee TIN, 2033 soft drink CAN) has
# its own entry; other sized codes take the entry of `code // 10`.  Labels are
# the `u` table's: BOTTLE and CAN are its Bottle/Can, SATCHET its Sachet.
# TRAY is headed "1 SMALL TRAY".  'Small tray', 'Container', 'Plate' and the
# stated volumes are codes 1023-1029 there and carry no weight.
_W1W2_PRICE_UNIT = {
    1: 'Kg', 2: 'Kg', 3: 'Kg', 4: 'Kg', 5: 'Kg', 6: 'Kg', 7: 'Kg',
    8: 'Piece', 9: 'Piece', 10: 'Piece', 11: 'Kg', 20: 'Kg', 21: 'Kg',
    22: 'Kg', 23: 'Kg', 24: 'Kg', 30: 'Piece', 31: 'Piece', 32: 'Kg',
    33: 'Kg', 34: 'Piece', 35: 'Piece', 36: 'Piece', 37: 'Piece', 38: 'Kg',
    50: 'Kg', 51: 'Kg', 52: 'Piece', 53: 'Piece', 54: 'Kg', 55: 'Kg',
    60: 'Kg', 61: 'Kg', 62: 'Kg', 63: 'Kg', 64: 'Kg', 65: 'Piece',
    70: 'l', 71: 'l', 72: 'Container', 73: 'Container', 74: 'Container',
    75: 'Container', 76: 'l', 78: 'Container', 80: 'Bunch', 81: 'Piece',
    82: 'Piece', 83: 'Piece', 84: 'Piece', 85: 'Piece', 86: 'Piece',
    87: 'Piece', 88: 'l', 90: 'Bottle/Can', 91: 'Bottle/Can',
    101: 'Small tray', 102: 'Piece', 103: 'Piece', 104: 'Small tray',
    105: 'Small tray', 106: 'Small tray', 107: 'Bundle', 108: 'Piece',
    109: 'Bundle', 111: 'Bottle/Can', 120: 'Kg', 121: 'Kg', 122: 'Kg',
    123: 'Kg', 125: 'Crate', 126: 'Piece', 130: 'Kg', 131: 'Kg', 132: 'Kg',
    133: 'Kg', 134: 'Kg', 136: 'Bottle/Can', 140: 'Kg', 141: 'Kg',
    142: 'Kg', 143: 'Kg', 144: 'Kg', 145: 'Kg', 146: 'Kg',
    147: 'Bottle/Can', 150: 'Container', 151: 'tin', 152: 'tin', 153: 'tin',
    154: 'Bottle/Can', 155: 'Bottle/Can', 1601: 'Sachet', 1602: 'tin',
    161: 'tin', 1621: 'Piece', 1622: 'Packet', 170: 'Plate', 171: 'Plate',
    172: 'Plate', 173: 'Plate', 174: 'Plate', 175: 'Plate', 1801: 'Wrap',
    1802: 'Packet', 181: 'Bottle/Can', 182: 'Bottle/Can', 183: 'Bowl',
    184: 'l', 1901: 'Wrap', 1902: 'Container', 200: 'Bottle/Can',
    # W1 prints a bare "CL" for sachet water: no volume, so not a price per cl.
    201: 'cl (size not printed)', 202: '75 cl', 2031: '35 cl', 2032: '50 cl',
    2033: 'Bottle/Can', 204: 'Bottle/Can',
    611: 'Kg', 612: 'Kg', 1061: 'Small tray', 1062: 'Small tray',
    1911: 'Wrap', 1912: 'Container', 1921: 'Wrap', 1922: 'Milk cup',
    1931: 'Milk cup', 1932: 'Milk cup',
    900: 'Bottle/Can', 901: 'Bottle/Can', 903: 'Bottle/Can',
    904: 'Bottle/Can', 905: 'Bottle/Can', 906: 'Bottle/Can',
}

# The seven items whose printed unit differs in W2.
_W2_PRICE_UNIT = {34: 'Kg', 35: 'Kg', 36: 'Kg', 37: 'Kg', 64: 'Bottle/Can',
                  87: 'l', 201: '50 cl'}


def _resolve_w1w2_price_item(code, t='2011Q1'):
    """W1/W2 community item code -> (Preferred Label, unit printed in round t).
    Item and unit are each looked up by the code itself, then by ``code // 10``
    (most 4-digit codes are ``base*10+size``).  Eight 2013Q1 codes are different
    goods instead (611 / 612, 1061 / 1062, 1921 / 1922, 1931 / 1932) and are
    found by the code itself; see the comment above ``_W1W2_PRICE_ITEM``.
    Returns (None, None) for unmapped / non-food codes."""
    code = int(code)
    units = {**_W1W2_PRICE_UNIT, **(_W2_PRICE_UNIT if t == '2013Q1' else {})}
    item, unit = (next((table[c] for c in (code, code // 10) if c in table), None)
                  for table in (_W1W2_PRICE_ITEM, units))
    return (item, unit) if item is not None else (None, None)


# W3-W5 have no finer variety than their priced item; preserve the canonical
# sentinel already supplied by Feature (Niger S05_VARIETY precedent).
C8_NO_VARIETY = 'unknown_variety'


#: The HOUSEHOLD unit numbers of the W3 post-harvest round: the printed card
#: (PH_W3_Household_Quest.pdf, PDF p.53) and the value labels of sect10b_harvestw3's
#: s10bq3b, which add 15, 22, 32 and 33.  C8 of the same round prints its own card,
#: which gives most of the numbers 11-112 to other containers; C8's `u` is read off
#: this numbering (GH #2176).
W3_PH_HOUSEHOLD_UNIT_CARD = {
    1: 'Kilogram (kg)', 2: 'Gram (g)', 3: 'Litre (l)', 4: 'Centilitre (cl)',
    10: 'Bin/basket', 11: 'Paint Rubber', 12: 'Milk cup', 13: 'Cigarette cup', 14: 'Tin',
    15: 'Tin', 20: 'Congo Small', 21: 'Congo Large', 22: 'Mudu Large',
    30: 'Mudu Small', 31: 'Mudu Large', 32: 'Derica Large', 33: 'Derica Very Large',
    40: 'Derica Small', 41: 'Derica Medium', 42: 'Derica Large', 43: 'Derica Very Large',
    50: 'Tiya Small', 51: 'Tiya Medium', 52: 'Tiya Large',
    60: 'Kobiowu Small', 61: 'Kobiowu Medium', 62: 'Kobiowu Large',
    70: 'Bowl Small', 71: 'Bowl Medium', 72: 'Bowl Large',
    80: 'Piece Small', 81: 'Piece Medium', 82: 'Piece Large',
    90: 'Heap Small', 91: 'Heap Medium', 92: 'Heap Large',
    100: 'Bunch Small', 101: 'Bunch Medium', 102: 'Bunch Large',
    110: 'Stalk Small', 111: 'Stalk Medium', 112: 'Stalk Large',
    120: 'Packet/Sachet Small', 121: 'Packet/Sachet Medium', 122: 'Packet/Sachet Large',
    900: 'Other (specify)',
}


C8_HOUSEHOLD_NUMBERING_KEY = 'Nigeria::community_prices::w3-c8-household-numbering'


def derive_c8_household_unit(code, card=None):
    """The container that the household numbering gives a recorded C8 unit number
    (GH #2176; ruling @ligon 2026-12-24).

    ``card`` is ``{number: label}``, by default :data:`W3_PH_HOUSEHOLD_UNIT_CARD`.
    Decoded as every C8 unit is, without its size.  NA where ``card`` has no such
    number.
    """
    card = W3_PH_HOUSEHOLD_UNIT_CARD if card is None else card
    units = {k: _canon_community_unit(v) for k, v in card.items()}
    return pd.to_numeric(code, errors='coerce').map(units).astype('string')


def community_prices_for_wave(t, frames, mode, crop_labels=None):
    """Assemble item-level community_prices for one Nigeria GHS-Panel wave.

    Parameters
    ----------
    t : str
        PH-quarter wave id (e.g. '2011Q1'), used as the `t` index.
    frames : list of dict
        Each dict describes one source price frame:
            df     raw DataFrame (convert_categoricals=False)
            dec    decoded-label DataFrame (for unit / item decode)
            ea     EA id column name (-> v = cluster_id(state, lga, ea))
            state  state column name (default 'state')
            lga    LGA column name   (default 'lga')
            item   item_cd column name
            price  reported-price column name
            unit   unit column name (W3-W5; None for W1/W2)
            household_card  the same round's household unit numbers, {code: label},
                   where the two cards number the containers differently (W3).
                   `u` is then the household container, `u_native` the label the
                   price file gives the number, and a row whose `u` the change moved
                   carries C8_HOUSEHOLD_NUMBERING_KEY (GH #2176)
            size   coded size column (W4 c8q2c, W5 c8aq2_c; None otherwise)
            size_text  free-text size column (W3 c8q2b; None otherwise)
            obs    the form's reading slot this frame records (default 1).
                   W3 is the one wave whose C8 has TWO slots: sectc8a is
                   "C8a: FOOD PRICES - 1ST LOCATION" (obs 1) and sectc8b
                   "C8b: FOOD PRICES - 2ND LOCATION" (obs 2) --
                   PH_W3_Community_Quest.pdf, SECTIONS list "8 Food Prices /
                   a. First location 18 / b. Second location 24"; each
                   section opens with its own location type, name,
                   description, collection date and GPS over the same item
                   list (GH #637 defect C; the GH #840 `obs` contract,
                   lsms_library/data_info.yml Index Info).
    mode : {'codes', 'names'}
        'codes' -> item_cd is the consumption-module scheme already in
                   harmonize_food (W3-W5): resolve via crop_labels (Code).
        'names' -> item_cd is the community questionnaire's own scheme
                   (W1/W2): resolve via _resolve_w1w2_price_item.
    crop_labels : dict, required for mode='codes'
        {int code: Preferred Label} from harmonize_food.

    The C8 form prices "a quantity of ONE (1) [ITEM]" in a stated UNIT and
    SIZE (GH #834): for a coded size carrying a metric quantity (W4/W5 '34.
    250 GRAMS', '24. 75 CL'; W5 also has the c8aq2_a number + c8aq2_cvn kg/l
    factor agreeing with the code), the reported Naira figure is the price
    of THAT PACKAGE, so Price is divided by the decoded quantity and the
    row's unit becomes the metric base unit -- 'g' or 'cl' -- making the
    served number the per-unit price data_scheme.yml documents.  Such rows
    carry the `Derivation` key `Nigeria::community_prices::c8-metric-size`.
    A row whose recorded unit label is still unplaced after that step keeps the
    label as `u` and warns (GH #1095; no such label today).  A metric-unit row
    whose package size is UNRECORDED -- all of W3's
    13,768 g/cl rows bar one (c8q2b is free text, blank on the rest) and
    W5's 133 rows on '2. GRAMS
    (G)' and 49 on '4. CENTLITRES (CL)' (c8aq2_c blank; the second set was
    served as 'l' until GH #587 corrected the decoder) -- is DROPPED (W3's
    3,433 blank-size Kg/l rows were too until GH #587's "Measure PH, then
    align", 2026-11-13: they price per kilogram / per litre and are served,
    as a blank size beside KILOGRAMS is in W4): its price is of an unrecorded
    package and per-unit normalization is impossible; serving it under the
    base unit would misprice by the package size (~189x/~42x measured).
    The drop is registered as the deletion entry
    `Nigeria::community_prices::c8-unrecorded-size-drop` (rows: 0 -- a
    dropped row has nowhere to carry a key; `derivation_inputs` returns the
    dropped source rows).  W4 drops NOTHING under this rule: the 1,191 rows
    on raw unit code 1 ('KILOGRAMS (KG)') carry a blank c8q2c, but a blank
    size beside KILOGRAMS is the unremarkable "one kilogram" reading --
    pre-#834 prose that described those rows as a dropped 'Grams(g)' unit
    does not match this read of sectc8_harvestw4.dta.  Ordinal sizes
    (SMALL/MEDIUM/LARGE, '99.
    ONE SIZE ONLY') carry no metric content: those rows stay under the base
    unit (the size axis remains lost there -- the reported size-specific
    frame is the fix sketched in CONTENTS.org, not adopted).  W1/W2 print
    one unit per item and carry no size columns: unchanged.

    Returns
    -------
    DataFrame indexed by (t, v, j, u, variety, obs) with the `Price` column and,
    where any row was derived, a `Derivation` column (registry key on
    derived rows, NA elsewhere).  `obs` is each frame's reading slot, so
    W3's two locations are two rows, never one selected from the pair
    (GH #637 defect C: until 2026-10-23 the collapse below kept location 1
    in all 2,591 W3 cells both locations priced -- 983 of them at a
    different price -- and served the 3,218 location-2-only rows
    indistinguishable from location 1).

    In 'codes' mode (W3-W5) the key is asserted UNIQUE before the collapse:
    each C8 file is (ea, item_cd)-unique, so a collision would be a broken
    key, not a cell to select from (GH #840).  The Niger duplicate-entry
    drop (a SECOND source record of the same slot that repeats a served
    row) has nothing to act on here -- no W3-W5 file carries a second
    record -- and a W3 location-2 price equal to location 1's is a second
    slot, not a repeat: it is served (Niger's content key includes the
    slot; GhanaLSS serves equal vendor prices).

    In 'names' mode (W1/W2), `variety` is the FULL source item code,
    including the size digit (GH #637, @ligon 2026-10-23). Distinct items
    sharing j/u and size variants such as 1511/1512 remain separate even
    when prices agree. No row is selected. W3-W5 retain their existing
    canonical `unknown_variety` identity and physical location `obs`;
    adding the constant variety axis changes no source answer there.
    A duplicate complete source key is an error in either mode.
    """
    DERIVATION_KEY = 'Nigeria::community_prices::c8-metric-size'
    pieces = []
    for fr in frames:
        df = fr['df']
        dec = fr['dec']
        # v must land in the SAME keyspace as sample().v, or a cluster's prices
        # join no households at all.  That means the COMPOSITE (state/lga/ea)
        # id, not the bare `ea` serial (GH #323), and it means building it from
        # raw CODES: `df` here is read with convert_categoricals=False, and the
        # community questionnaire carries no value labels on state/lga anyway,
        # so a label-built key would not match the household side (measured: 0%
        # overlap in W2, 100% on codes).  A community record with no usable EA
        # yields v = None and is dropped by the notna() filter below.
        state_col = fr.get('state', 'state')
        lga_col = fr.get('lga', 'lga')
        v = df.apply(
            lambda r: cluster_id(r.get(state_col), r.get(lga_col), r[fr['ea']]),
            axis=1)
        code = pd.to_numeric(df[fr['item']], errors='coerce')
        price = pd.to_numeric(df[fr['price']], errors='coerce')
        unit_labels = None

        if mode == 'codes':
            j = code.astype('Int64').map(crop_labels).astype('string')
            if fr.get('unit') and fr['unit'] in dec.columns:
                unit_labels = dec[fr['unit']]
                u = unit_labels.map(_canon_community_unit).astype('string')
                initially_unplaced = u.isna()
            else:
                u = pd.Series(pd.NA, index=df.index, dtype='string')
        else:  # names (W1/W2)
            labs, units = [], []
            for c in code:
                if pd.isna(c):
                    labs.append(pd.NA)
                    units.append(pd.NA)
                    continue
                lab, un = _resolve_w1w2_price_item(c, t)
                labs.append(lab if lab is not None else pd.NA)
                units.append(un if un is not None else pd.NA)
            j = pd.Series(labs, index=df.index, dtype='string')
            u = pd.Series(units, index=df.index, dtype='string')

        piece = pd.DataFrame({
            'v': v.values,
            'j': j.values,
            'u': u.values,
            'obs': int(fr.get('obs', 1)),
            # Retain the original code, not code//10 used to resolve j/u.
            # Validate only after the unchanged eligibility filter below.
            'variety': code.values if mode == 'names' else C8_NO_VARIETY,
            # float64 up-front: the size division below writes non-integer
            # per-unit prices, and a raw int16 price column would refuse
            # them (pandas 3 raises on the silent downcast).
            'Price': price.astype('float64').values,
            'Derivation': pd.Series(pd.NA, index=df.index,
                                    dtype='string').values,
        }, index=df.index)

        if fr.get('household_card'):
            household = derive_c8_household_unit(df[fr['unit']], fr['household_card'])
            moved = (piece['u'].notna() & household.notna()
                     & household.ne(piece['u'])).fillna(False)
            piece['u_native'] = unit_labels.astype('string').str.strip()
            piece.loc[moved, 'u'] = household[moved]
            piece.loc[moved, 'Derivation'] = C8_HOUSEHOLD_NUMBERING_KEY

        # GH #834 -- the C8 SIZE field.  A coded size carrying a metric
        # quantity means the row's Price is of that PACKAGE, not of one
        # unit: divide through and re-unit to the metric base unit.  A
        # metric-UNIT row whose package size is unrecorded is dropped
        # below (u set to NA here).
        size_col = fr.get('size')
        if size_col and size_col in dec.columns:
            size_lab = dec[size_col].astype('string')
            qty = size_lab.map(_c8_size_metric_grams).astype('Float64')
            is_metric_size = qty.notna()
            # u -> 'g' for gram-coded sizes, 'cl' for cl/litre-coded ones
            is_litre = size_lab.str.contains(r'(?i)\bCL\b|LITRE', na=False)
            metric_u = pd.Series(pd.NA, index=df.index, dtype='string')
            metric_u[is_metric_size & ~is_litre] = 'g'
            metric_u[is_metric_size & is_litre] = 'cl'
            take = is_metric_size & piece['Price'].notna() & (qty > 0)
            piece.loc[take, 'Price'] = piece.loc[take, 'Price'] / qty[take]
            piece.loc[take, 'u'] = metric_u[take]
            piece.loc[take, 'Derivation'] = DERIVATION_KEY
            # A row whose coded unit is metric AND whose size code states a
            # metric quantity has just been re-united to g/cl and divided;
            # it never matches here (its size is recorded).  What remains
            # on g/cl with no size: nothing in W4 (its g/cl unit labels
            # carry a coded size on every row or none -- see
            # _/derivations.yml, c8-unrecorded-size-drop), and in W5 the
            # 133 rows on '2. GRAMS (G)' and 49 on '4. CENTLITRES (CL)'
            # with a BLANK c8aq2_c (GH #587).  Exempt the
            # questionnaire's own '99. ONE SIZE ONLY' code.
            one_size = size_lab.str.match(_C8_SIZE_ONE_SIZE_ONLY,
                                          na=False)
            unrecorded = (piece['u'].isin(['g', 'cl'])
                          & size_lab.isna() & ~one_size)
            piece.loc[unrecorded, 'u'] = pd.NA

        size_text_col = fr.get('size_text')
        if size_text_col and size_text_col in df.columns:
            # W3: c8q2b is free text and blank on the whole metric-unit
            # block -- 11,170 of the 11,171 g/cl rows (the 11,171st parses
            # '50cl'; the older "13,767 of 13,768" is not reproducible on the
            # held files, 2026-11-13) and every Kg/l row (2,597 + 836; 20 hold
            # a lone '.').
            # Parse the handful that state a quantity ('300gram', 'one 75cl
            # bottle'); the blank g/cl remainder is dropped just below.
            txt = df[size_text_col]
            qty = pd.Series(
                [_c8_w3_size_text(x, uu) for x, uu in zip(txt, piece['u'])],
                index=df.index, dtype='Float64')
            take = (piece['u'].isin(['g', 'cl']) & qty.notna()
                    & piece['Price'].notna() & (qty > 0))
            piece.loc[take, 'Price'] = piece.loc[take, 'Price'] / qty[take]
            piece.loc[take, 'Derivation'] = DERIVATION_KEY
            # GH #587 (ruling @ligon 2026-11-12, "Measure PH, then align"):
            # the blank-size Kg / l rows are SERVED as recorded, per kilogram
            # / per litre, as PP W3's are.  Measured 2026-11-13 against the
            # same round's household unit value on matched (v, j) cells:
            # Kg median 1.000 (640 cells, 91.6% within 2x), l 1.14 (213,
            # 85.0%), beside served controls PP W3 1.07 / 1.00 and PH W4 1.00
            # / 1.00.  Only g / cl with no stated size stay dropped.
            unrecorded = (piece['u'].isin(['g', 'cl'])
                          & qty.isna())
            piece.loc[unrecorded, 'u'] = pd.NA

        if unit_labels is not None:
            # Report only labels still unplaced AFTER the existing metric
            # rescue.  Reporting up-front falsely counts rescued g/cl rows;
            # known metric units dropped for unrecorded sizes are separate.
            report = (initially_unplaced & piece['u'].isna()
                      & piece['v'].notna() & piece['j'].notna()
                      & piece['Price'].notna() & (piece['Price'] > 0))
            _canon_units(unit_labels[report], canon=_canon_community_unit,
                         where=f'community_prices {t}',
                         disposition='served under the recorded label, with no '
                                     'factor')
            # GH #1095 (ruling @ligon 2026-11-04): such a row keeps its recorded
            # label as `u`, verbatim.  The code prefix is part of it: two units
            # that differ only there stay two units, where a shared Unknown would
            # merge them on one (v, j).  No factor is inferred from the label or
            # from an ordinal size, and Price stays the native-unit price
            # reported.  A blank or a bare code records no unit and is dropped
            # below, as before.
            keep = report & _recorded_label(unit_labels)
            piece.loc[keep, 'u'] = unit_labels[keep].astype('string').str.strip()
            # GH #587 (ruling @ligon 2026-11-12, "Register tokens, keep
            # Unknown", with PH's alignment its follow-up): a row whose unit
            # field is BLANK recorded no unit and is served u = 'Unknown', the
            # data_info.yml sentinel, as the PP rows are.  Read off the raw
            # field, not a late NA, so a metric row the size steps above
            # dropped for an unrecorded package is not resurrected; a bare
            # unlabelled code is not a blank and stays dropped.  0 PH rows
            # today (W3-W5, measured 2026-11-13).
            from lsms_library.transformations import U_UNKNOWN
            blank = df[fr['unit']].isna() & piece['u'].isna()
            piece.loc[blank, 'u'] = U_UNKNOWN

        pieces.append(piece)

    out = pd.concat(pieces, ignore_index=True)
    out['t'] = t


    # Keep only rows with a resolved cluster, item, unit and a positive
    # price (price 0 / NaN = item not available / not priced; a NA `u`
    # after the size step above is a metric-unit row with an unrecorded
    # package size -- dropped, not served mis-scaled).
    out = out[out['v'].notna() & out['j'].notna() & out['u'].notna()
              & out['Price'].notna() & (out['Price'] > 0)]

    if mode == 'names':
        # Only admitted source rows require a valid native identity. A junk
        # code on an already-excluded row must not create a new failure.
        try:
            out['variety'] = out['variety'].astype('Int64').astype('string')
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(
                f"community_prices {t}: retained W1/W2 item codes must be "
                "finite integers for native variety (GH #637)") from exc
    # Codes-mode scalar construction keeps the same dtype as Feature's
    # existing constant fabrication; do not coerce its missing-value policy.

    # Native item/size code distinguishes W1/W2's lumped j/u; obs keeps W3's
    # two physical locations. Full-key repeats, even equal prices, are a key
    # defect rather than permission to select one (Tanzania #840 precedent).
    key = ['t', 'v', 'j', 'u', 'variety', 'obs']
    dup = out.duplicated(key, keep=False)
    assert not dup.any(), (
        f"community_prices {t}: {int(dup.sum())} rows share a "
        f"{tuple(key)} key -- a broken key, not a cell to select from "
        "(GH #840 / #637)")
    # All groups are singletons after the source-key assertion. Retain the
    # existing grouping's dtype and ordering behavior, with no row selection.
    native = [c for c in ('u_native',) if c in out]
    out = (out.groupby(key, as_index=False)
              .agg({c: 'first' for c in ['Price', 'Derivation', *native]}))
    if out['Derivation'].isna().all():
        out = out.drop(columns='Derivation')

    # community_prices is a CLUSTER table -- there is no household i, the
    # natural grain is (t, v, j, u, obs).  But the framework's
    # local_tools.map_index() (run on EVERY read path) unconditionally swaps
    # j -> i whenever a `j` index level is present and an `i` level is NOT.
    # That swap would rename our item level `j` to `i`, drop `j`, and collapse
    # the table to (t, v, u).  To keep `j` intact WITHOUT touching the
    # framework, carry a redundant `i` level (set equal to the cluster v)
    # positioned BEFORE `j`: map_index then sees i present and j after i, so it
    # does NOT swap, and the framework's _normalize_dataframe_index drops the
    # undeclared `i` level (data_scheme declares variety/obs too), leaving
    # the declared (t, v, j, u, variety, obs) grain.  v already in the index means
    # _join_v_from_sample is skipped; the spurious i==v never reaches the API.
    # (Same framework-compatibility shim Tanzania/Malawi/Ethiopia/Mali
    # community_prices use.)
    out['obs'] = out['obs'].astype('int64')
    out['i'] = out['v']
    out = out.set_index(['t', 'v', 'i', 'j', 'u', 'variety', 'obs']).sort_index()
    value_cols = ['Price'] + (['Derivation'] if 'Derivation' in out else []) + native
    return out[value_cols]


# ---------------------------------------------------------------------
# food_acquired (GH #591) -- acquisition-source split
# ---------------------------------------------------------------------
#
# The GHS-Panel food module records 7-day consumption of each item and
# decomposes it BY ACQUISITION SOURCE.  The questionnaire was RENUMBERED
# after wave 1, and the wave scripts did not follow (GH #591) -- q5a was
# bound to `Produced` in every wave, but from wave 2 on q5a is the
# quantity consumed OUT OF PURCHASES, and own production moved to q6a.
# The Stata variable labels are unambiguous:
#
#   W1 (2010-11)   q2a total consumed | q3a from purchases | q4 spend
#                  | q5a own production | q6a gift
#   W2 (2012-13)   q2a total consumed | q3a QUANTITY PURCHASED | q4 spend
#   W3 (2015-16)   | q5a consumption from purchases | q6a own production
#                  | q7a gift
#   W4 (2018-19)   q2a total consumed (+q2_cvn kg factor)
#                  | q5a from purchases | q6a own production | q7a gift
#                  | q9a QUANTITY PURCHASED (+q9b unit, +q9_cvn kg factor)
#                  | q10 spend on that purchase
#   W5 (2023-24)   q2a total consumed | q3 from purchases | q4 own | q5 gift
#                  | q7a QUANTITY PURCHASED (+q7b unit, q7c size, q7_cvn)
#                  | q8 spend on that purchase
#
# So: `Produced` is q5a in W1 but q6a in W2-W4, and the survey's own
# purchase QUANTITY (the denominator the spend actually paid for) is q3a
# in W1-W3 and q9a in W4 -- never the (total - produced) residual the old
# scripts computed.  Gifts get their own canonical source (`inkind`).
#
# Every unit column (q2b/q3b/q5b/q6b/q7b/q9b) is coded in the SAME unit
# code space (the `u` table in categorical_mapping.org), so each source
# row carries the unit ITS quantity was reported in -- rather than
# inheriting the consumption unit q2b, which differs from the W4 purchase
# unit q9b in ~13% of rows.
#
# Reference-period caveat (W4, also W5 q7a/q8): q9a/q10 describe the household's MOST
# RECENT purchase within the last 30 days, while q6a/q7a are 7-day
# consumption.  Pairing q10 with q9a is what makes the unit value a real
# price (validated against the independent community_prices survey: median
# ratio 0.95 on matched (t, j, u) cells, vs 1.05 and far noisier when q5a
# is used as the denominator).  The alternative -- imputing a 7-day
# purchased VALUE as q5a x price -- would fabricate a number no respondent
# reported, so it is NOT done here.  Consumers aggregating quantity across
# `s` for W4 should be aware the purchased row is a 30-day purchase, not a
# 7-day consumption flow.

def round_wave(t):
    """Wave folder (``'2012-13'``) of a PP/PH round label (``'2012Q3'``).

    Every Nigeria wave directory holds two rounds with distinct ``t``; this
    inverts :data:`PP_QUARTER` / :data:`PH_QUARTER`.  Raises ``KeyError``
    for a label that is neither.
    """
    rounds = {r: w for d in (PP_QUARTER, PH_QUARTER) for w, r in d.items()}
    return rounds[t]


def food_unit_labels(t):
    """``{raw code: label}`` for the food-module unit codes of round ``t``.

    Read from the ``u`` table in ``categorical_mapping.org``: the column named
    ``t`` where the rounds of a wave have their own (W4 and W5). W4's labels
    differ on 14, 40, 120, 250, 300 and 340 (GH #1033). Otherwise use the column named
    by :func:`round_wave`.  NOT from its Preferred Label column, which records
    only the W3 meaning of a colliding code (GH #607).  Keys are registered as
    int, int-string and float-string (``4``, ``'4'``, ``'4.0'``) because the
    CSV sources arrive as floats.  Codes the column marks ``---`` are absent,
    so the caller can keep their raw code.
    """
    from lsms_library.local_tools import df_from_orgfile

    here = os.path.dirname(os.path.abspath(__file__))
    tab = df_from_orgfile(os.path.join(here, 'categorical_mapping.org'),
                          name='u')
    column = t if t in tab.columns else round_wave(t)
    out = {}
    for code, lab in zip(tab['Code'], tab[column]):
        if pd.isna(lab) or str(lab).strip() in ('', '---'):
            continue
        c = int(float(code))
        lab = str(lab).strip()
        out.update({c: lab, float(c): lab, str(c): lab, f'{c}.0': lab})
    return out


# W3 prints the size in the unit code (20 CONGO SMALL, 21 CONGO LARGE); W4 asks
# it separately (20 CONGO, then s7bq2c "CONSUMPTION SIZE" 0. SMALL / 2. LARGE).
# These are the W4 codes the `u` table used to label W3's `small ...`, whatever
# the row's size said.  `food_unit_labels` gives each its size-less label, and
# `sized_food_unit` prefixes the size the row records, in W3's own spelling (GH
# #1033).  Every (code, size) pair W4 records among these lands on a W3 label,
# PH's 40 DERICA/TIN and 120 SACHET included: the survey's own factors treat each
# as W3's unit.  They are not every unit W3 sizes: its card also has 130-132
# Sack/Bag, 140-142 Basket, 150-152 Basin and 160-162 Bundle, and W4's Basin and
# Basket keep a plain label by ruling (CONTENTS.org).
W4_SIZED_UNIT_CODES = frozenset((20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120))
_FOOD_UNIT_SIZES = {0: 'small', 1: 'medium', 2: 'large', 3: 'very large'}


def sized_food_unit(unit, size, unit_codes):
    """Decoded ``u`` for a round that records the size in its own column.

    ``unit`` and ``size`` are raw code columns, ``unit_codes`` the round's
    :func:`food_unit_labels`.  A code in :data:`W4_SIZED_UNIT_CODES` with an
    ordinal size is ``'<size> <label>'``.  A blank size, a metric size
    (``30. 20 GRAMS``) or ``99. ONE SIZE ONLY`` asserts no ordinal size and
    leaves the size-less label.  Any other code keeps its plain decode whatever
    its size says: it was never served a false size.  A code the round's column
    does not list is NA, as for :func:`food_unit_labels`.
    """
    base = unit.map(unit_codes).astype(object)
    prefix = pd.to_numeric(size, errors='coerce').map(_FOOD_UNIT_SIZES)
    take = (pd.to_numeric(unit, errors='coerce').isin(W4_SIZED_UNIT_CODES)
            & prefix.notna() & base.notna())
    out = base.copy()
    out[take] = prefix[take].astype(str) + ' ' + base[take].astype(str)
    return out


# GH #2000. Both W5 visits have the same Q2c and Q7c dictionary. On
# seasoning packs keep the cube count. Codes 50 and 52 say 100 and 200 g,
# but the survey kg factors are 0.12 and 0.22. Never replace those factors
# with a weight parsed from a unit name.
_W5_PACKAGES = {
    4: '10 l', 5: '20 l', 6: '25 l', 7: '50 l',
    10: '25 kg', 11: '50 kg', 12: '100 kg', 13: '75 kg', 14: '125 kg',
    20: '33 cl', 21: '35 cl', 22: '50 cl', 23: '60 cl', 24: '75 cl',
    25: '1 l', 26: '1.5 l', 27: '25 cl',
    30: '20 g', 31: '60 g', 32: '70 g', 33: '200 g', 34: '250 g',
    35: '400 g', 36: '500 g', 37: '800 g', 38: '1 kg',
    50: '25 cubes', 51: '45 cubes', 52: '50 cubes', 53: '60 cubes',
    54: '90 cubes', 55: '100 cubes', 56: '180 cubes',
}


W5_METRIC_CONFLICT_KEY = 'Nigeria::food_acquired::w5-metric-conflict'


def w5_metric_check(quantity, unit, factor):
    """Return checked and conflicting W5 metric answers (GH #2019).

    Both direct metric cards use 1 kg, 2 g, 3 L and 4 cl. Test the
    released multiplier against its own dimension, before unit decoding.
    A container's size code is a different question (GH #2021).
    """
    from lsms_library.transformations import KNOWN_METRIC

    scale = unit.map({k: KNOWN_METRIC[name]
                      for k, name in enumerate(('kg', 'g', 'l', 'cl'), 1)})
    checked = (quantity.gt(0) & factor.gt(0) & scale.notna()).fillna(False)
    agrees = np.isclose(factor, scale, rtol=1e-5, atol=1e-8)
    return checked, checked & ~agrees


def w5_food_unit(unit, size, other, unit_codes):
    """Decode W5 package sizes without changing the W4 size policy.

    0 means small and 99 means one size only. A metric unit (1–4)
    already gives the scale of the quantity. Code 900 carries no unit
    unless the write-in itself names one on the card.
    """
    from lsms_library.transformations import U_UNKNOWN

    code = pd.to_numeric(unit)
    size = pd.to_numeric(size)
    base = code.map(unit_codes).astype('string')
    known = {v.casefold(): v for k, v in unit_codes.items()
             if isinstance(k, int) and k != 900}
    specify = code.eq(900)
    written = other[specify].astype('string').str.strip().str.casefold()
    base.loc[specify] = written.map(known).fillna(U_UNKNOWN)
    base = base.mask(code.isna() | code.eq(0), U_UNKNOWN)
    package = code.gt(4) & base.notna() & base.ne(U_UNKNOWN)
    ordinal = size.map(_FOOD_UNIT_SIZES)
    capacity = size.map(_W5_PACKAGES)
    base = base.mask(package & ordinal.notna(), ordinal + ' ' + base)
    base = base.mask(package & capacity.notna(), base + ' (' + capacity + ')')
    if base.isna().any():
        base = base.where(base.notna(), unit.map(format_id))
    return base


# ---------------------------------------------------------------------
# interview_date -- what the visit produced (GH #1096 / #1444)
# ---------------------------------------------------------------------
#
# Every cover records the visit whether or not anyone was interviewed, so a
# date may date an attempt.  These label the cover's own result field, read by
# each round's interview_date.py and by `sample`: W1-PP / W2-PP / W3 `saq22a`,
# W1-PH `sq1`, W2-PH `saq1`, W4 / W5 `interview_result`.  `saq22b` is the status of
# DATA ENTRY and W3-PH's `saq22` is a yes/no on observations.  Status gates no
# table's rows (GH #1444): the D1 rule in round_covers decides who a round's frame
# admits.

# Recorded label, code prefix stripped and lower-cased -> what is served.  The
# two wordings of one answer share a spelling so a filter works across waves.
# Two answers are not folded: W4's two partials differ, and W2's "not located"
# is not W4's "unable to identify".
_INTERVIEW_RESULT_LABELS = {
    'completed': 'Completed',
    'complete': 'Completed',
    'partially completed': 'Partially completed',
    'partially complete (refused)': 'Partially completed (refused)',
    'partially complete (unavailable)': 'Partially completed (unavailable)',
    'not at home': 'Not at home',
    'refused': 'Refused',
    'household not located': 'Household not located',
    'moved away': 'Moved away',
    'household has moved away': 'Moved away',
    'other (specify)': 'Other',
    'unable to identify household': 'Unable to identify household',
    'long term unavailable': 'Long-term unavailable',
    'unavailable for interview': 'Unavailable for interview',
    'all hh members deceased': 'All household members deceased',
}

# The W1-W3 response-status card.  W3's interview_date reads codes (GH #1037).
# W4's codes differ (its 4 is "unable to identify", its 7 "refused"), and W4
# reads labels, so this card is never applied to it.
_RESPONSE_STATUS_CARD = {1: 'completed', 2: 'partially completed',
                         3: 'not at home', 4: 'refused',
                         5: 'household not located', 6: 'moved away',
                         7: 'other (specify)'}


def interview_result_label(value):
    """The served ``InterviewResult`` for a cover's recorded result label.

    A blank stays missing.  A label outside the table is refused, not guessed.
    """
    if pd.isna(value):
        return pd.NA
    body = _strip_code_prefix(value).lower()
    if body not in _INTERVIEW_RESULT_LABELS:
        raise ValueError(f'Nigeria: unrecognised interview result {value!r}')
    return _INTERVIEW_RESULT_LABELS[body]


def response_status_label(code):
    """:func:`interview_result_label` for a W1-W3 response-status CODE."""
    if pd.isna(code):
        return pd.NA
    if code not in _RESPONSE_STATUS_CARD:
        raise ValueError(f'Nigeria: unrecognised interview result code {code!r}')
    return interview_result_label(_RESPONSE_STATUS_CARD[code])


# ---------------------------------------------------------------------
# food_acquired -- the World Bank's own W2 / W3 food conversion tables
# (GH #1502; ruling @ligon 2026-11-12, "Wire W2 and W3")
# ---------------------------------------------------------------------
#
# W2 ships one table per round (food_conv_w2pp.csv keyed on the PP
# consumption unit code s7bq2b, food_conv_w2ph.csv on nsu_cd), each with
# `conv` and a class flag `g_cl` (the PH dictionary: 1 = grams, 0 =
# centilitres).  W3 ships one food_conv_w3.dta for both rounds: kilograms
# (or litres) per unit, a national column and one per zone, keyed on item,
# unit and -- for code 900 'other specify' -- the Other text.  The tables
# are served as a per-row Quantity_kg (the survey_kg rung, the #1452
# EHCVM precedent), never as a factor column, joined on the round's NATIVE
# codes: the item code and each acquisition source's OWN unit code (and, on
# W3 code 900, that source's own Other text, matched literally).
#
# * Metric codes 1-4 have a separate purchase rule (#2444). The kg ladder
#   still reads the label itself, including the #1035 litre decision.
# * W3 uses the row's OWN-ZONE column.  W4's per-row *_cvn is the World
#   Bank applying this same table, and on the rows where zone and national
#   differ it equals the own-zone value on 16,595 of 16,595 (2018Q3) and
#   13,476 of 13,489 (2019Q1) rows, the national on 83 / 45 (measured
#   2026-11-13).  No national fallback is filled for a row with no zone.
# * W2 PP is read under the PH dictionary.  The PP file's own release
#   documentation does not survive (the catalog describes 385 cases keyed
#   nsu_cd; the held file has 417 keyed s7bq2b), but on every one of the 336
#   (item, unit) keys the two W2 tables share with the same item meaning,
#   `conv` and `g_cl` are identical.
# * A g_cl = 0 row is centilitres; kg = conv / 100 is LITRES read as
#   kilograms (1 l = 1 kg), the Kg/L convention W3's table and W4's *_cvn
#   already follow -- but only for the LIQUID items of
#   W2_CL_CLASS_LIQUID_ITEMS.  The class's solids (tomatoes, groundnuts,
#   eggs, puree, powders, ...) sit ~10x above every reference under conv / 100
#   and are read as GRAMS (conv / 1000) under their own registered key
#   (ruling @ligon 2026-11-13, "Re-read solids as grams").  Conversely the
#   LIQUID cells of W2_GRAMS_FLAG_LIQUID_CELLS are flagged g_cl = 1 but hold
#   the container's volume in centilitres, and are read as conv / 100 litres
#   under the round's own key (ruling @ligon 2026-11-13, "Read as
#   centilitres").
# * A served key two source rows share must have every contributor tabled,
#   or its Quantity_kg is left NA (no partial sum).  W2 / W3 have no such key
#   today (0 duplicate keys).
#
# `Derivation` carries the round's key, stamped after the duplicate-key
# collapse, and the table's own note (167 W3 rows record a conversion
# assumption, e.g. "Used milk cup ratio, garri") is in the inputs.

FOOD_CONVERSION_KEYS = {
    '2012Q3': 'Nigeria::food_acquired::w2-pp-food-conversion',
    '2013Q1': 'Nigeria::food_acquired::w2-ph-food-conversion',
    '2015Q3': 'Nigeria::food_acquired::w3-food-conversion',
    '2016Q1': 'Nigeria::food_acquired::w3-food-conversion',
}

#: Kg (litres for a volume) per unit of the W2 and W3 cards. W1's 4 is ml.
FOOD_METRIC_SCALE = {1: 1.0, 2: 0.001, 3: 1.0, 4: 0.01}
FOOD_CONVERSION_METRIC_CODES = frozenset(FOOD_METRIC_SCALE)
PURCHASE_METRIC_KEYS = {
    '2012-13': 'Nigeria::food_acquired::w2-metric-unit',
    '2015-16': 'Nigeria::food_acquired::w3-metric-unit',
}

#: GH #1502 red team F1 (ruling @ligon 2026-11-13, "Re-read solids as grams").
#: W2's g_cl = 0 ("centilitre") class holds solids at ~10x every reference
#: under conv / 100.  Within it, only the items below are LIQUIDS and keep
#: conv / 100 (litres, at 1 l = 1 kg); every other item's g_cl = 0 cell is read
#: as GRAMS, conv / 1000, under its own key.  An explicit, reviewed item-code
#: list per round (the codes collide between W2's rounds, GH #1144), decided
#: item by item on the evidence in CONTENTS.org ("food_acquired: the World
#: Bank's own W2 / W3 food conversion tables"), never a name pattern.  Every
#: other item carrying a g_cl = 0 cell is listed there with its evidence.
W2_CL_CLASS_LIQUID_ITEMS = {
    '2012Q3': frozenset({50, 52, 53}),  # Palm oil, Groundnut oil, Other oils and fats
    '2013Q1': frozenset({50, 52}),      # Palm oil, Groundnut oil
}
W2_CL_AS_GRAMS_KEY = 'Nigeria::food_acquired::w2-cl-class-read-as-grams'

#: GH #1502 red team delta D1 (ruling @ligon 2026-11-13, "Read as
#: centilitres"): the mirror image.  These W2 cells of LIQUID items are flagged
#: g_cl = 1 ("grams"), but their conv is the container's own volume in
#: centilitres -- measured against the container volumes the tables' oil rows
#: imply (mudu 1.272 l, milk cup 0.159 l, paint rubber 3.657 l, medium / large
#: derica 0.358 / 0.716 l): a milk cup of tinned milk is conv 15, 0.94 of the
#: cup.  So they are conv / 100 litres, at 1 l = 1 kg, under the round's own
#: key.  Explicit (item_cd, unit_cd) cells per round (W2 item codes collide
#: between rounds, GH #1144; unit codes 5 mudu, 8 paint rubber, 9 large derica,
#: 10 medium derica, 12 milk cup), each with its evidence in CONTENTS.org.
#: Beverage powders (tea, Milo, coffee) are not liquids and stay grams.
W2_GRAMS_FLAG_LIQUID_CELLS = {
    '2012Q3': frozenset({(113, 12),                       # Milk tinned (unsweetened)
                         (110, 5), (110, 12),             # Fresh milk
                         (150, 5), (150, 9), (150, 10), (150, 12),  # Bottled water
                         (161, 5), (161, 12),             # Palm wine
                         (162, 8),                        # Pito
                         (132, 8), (132, 12),             # Honey
                         (51, 12)}),                      # Butter/Margarine
    '2013Q1': frozenset({(113, 12),                       # Milk tinned (unsweetened)
                         (110, 5), (110, 12),             # Fresh milk
                         (132, 8), (132, 12),             # Honey
                         (51, 12)}),                      # Butter/Margarine
}

#: The W3 table's zone columns, by the household file's numeric `zone`.
W3_CONVERSION_ZONES = {1: 'conv_NC_1', 2: 'conv_NE_2', 3: 'conv_NW_3',
                       4: 'conv_SE_4', 5: 'conv_SS_5', 6: 'conv_SW_6'}

_OTHER_SPECIFY_UNIT = 900
_NO_OTHER = ''               # the Other key of every row off code 900


def food_metric_match(table, t, item, unit, zone):
    """Exact metric scale and origin for the answer's own unit (#2352, #2444).

    W2's container tables have no metric rows. W3 needs a unique item/unit
    control in the household's zone. Keep the released controls for replay,
    but use the exact scale of the unit rather than its float32 rounding.
    """
    code = pd.to_numeric(unit, errors='coerce')
    scale = code.map(FOOD_METRIC_SCALE)
    if t in ('2012Q3', '2013Q1'):
        match = pd.DataFrame(index=unit.index)
        source = 'metric-unit'
    elif t in ('2015Q3', '2016Q1'):
        keys = ['item_cd', 'unit_cd']
        controls = table.loc[table['unit_cd'].isin(FOOD_CONVERSION_METRIC_CODES)]
        controls = controls.loc[~controls.duplicated(keys, keep=False)]
        asked = pd.MultiIndex.from_arrays([pd.to_numeric(item, errors='coerce'), code])
        match = controls.set_index(keys, drop=False).filter(regex='^(conv_|unit_cd$)').reindex(asked)
        match.index = unit.index
        # The zone columns are float32, the national column float64.
        # No national fallback, even where all the other zones agree.
        z = pd.to_numeric(zone, errors='coerce')
        valid = pd.Series(False, index=unit.index)
        for number, column in W3_CONVERSION_ZONES.items():
            control = pd.to_numeric(match[column], errors='coerce')
            expected = scale.astype('float32') if control.dtype == np.float32 else scale
            valid |= (z == number) & control.eq(expected)
        if 'conv_national' in match:
            valid &= match['conv_national'].eq(scale)
        scale = scale.where(valid)
        source = 'conversion-table'
    else:
        raise KeyError(f'Nigeria: no W2/W3 metric rule for {t!r}')
    match['kg_per_unit'] = scale
    match['KgFactorSource'] = pd.Series(source, index=unit.index, dtype='string').where(
        scale.notna())
    return match


def food_conversion_table(table, t):
    """A round's shipped food conversion table, normalised.

    ``table`` is the file as read (``convert_categoricals=False``).  Returns
    one row per (item_cd, unit_cd, other, zone) with ``kg_per_unit`` (kg, or
    litres on a volume row), ``g_cl`` and the raw ``conv`` (W2), ``as_grams``
    (W2: a g_cl = 0 cell of a non-liquid item, read as grams),
    ``as_centilitres`` (W2: a g_cl = 1 cell of a liquid item listed in
    `W2_GRAMS_FLAG_LIQUID_CELLS`, read as centilitres) and ``note`` (W3).  ``zone`` is 0 on W2, whose tables carry no zone.  Rows with no
    positive finite factor are dropped; metric codes are dropped (see the
    block comment above).
    """
    num = lambda s: pd.to_numeric(s, errors='coerce')  # noqa: E731
    if t in ('2012Q3', '2013Q1'):
        unit = 's7bq2b' if t == '2012Q3' else 'nsu_cd'
        conv, g_cl = num(table['conv']), num(table['g_cl'])
        item = num(table['item_cd'])
        unit_cd = num(table[unit])
        as_grams = ((g_cl == 0) & ~item.isin(W2_CL_CLASS_LIQUID_ITEMS[t])).to_numpy(dtype=bool)
        cells = W2_GRAMS_FLAG_LIQUID_CELLS[t]
        as_cl = ((g_cl == 1).to_numpy(dtype=bool)
                 & np.array([(int(a), int(b)) in cells if pd.notna(a) and pd.notna(b)
                             else False for a, b in zip(item, unit_cd)], dtype=bool))
        kg = np.where(((g_cl == 1).to_numpy(dtype=bool) & ~as_cl) | as_grams, conv / 1000.0,
                      np.where((g_cl == 0).to_numpy(dtype=bool) | as_cl, conv / 100.0, np.nan))
        out = pd.DataFrame({'item_cd': item,
                            'unit_cd': unit_cd,
                            'other': _NO_OTHER, 'zone': 0,
                            'kg_per_unit': kg, 'g_cl': g_cl, 'conv': conv,
                            'as_grams': as_grams, 'as_centilitres': as_cl,
                            'note': pd.NA})
    elif t in ('2015Q3', '2016Q1'):
        unit_cd = num(table['unit_cd'])
        is900 = (unit_cd == _OTHER_SPECIFY_UNIT).to_numpy(dtype=bool)
        text = table['unit_other'].astype('string')
        blank = (text.fillna('').str.strip() == '').to_numpy(dtype=bool)
        # A blank Other on a code-900 row matches nothing: never a wildcard.
        other = pd.Series(np.where(is900, text.fillna('').to_numpy(dtype=object),
                                   _NO_OTHER), index=table.index, dtype='string')
        other[is900 & blank] = pd.NA
        note = table['note'].astype('string').str.strip()
        note = note.mask(note.fillna('') == '', pd.NA)
        out = pd.concat([pd.DataFrame({
            'item_cd': num(table['item_cd']), 'unit_cd': unit_cd,
            'other': other, 'zone': z,
            'kg_per_unit': num(table[col]).astype('float64'),
            'g_cl': np.nan, 'conv': np.nan, 'as_grams': False,
            'as_centilitres': False, 'note': note})
            for z, col in W3_CONVERSION_ZONES.items()], ignore_index=True)
    else:
        raise KeyError(f'Nigeria: no shipped food conversion table for {t!r}')
    out = out[out['other'].notna() & np.isfinite(out['kg_per_unit'])
              & (out['kg_per_unit'] > 0)
              & ~out['unit_cd'].isin(FOOD_CONVERSION_METRIC_CODES)]
    key = ['item_cd', 'unit_cd', 'other', 'zone']
    if out.duplicated(key).any():
        raise ValueError(f'Nigeria {t}: the food conversion table repeats a key; '
                         'no row is selected from a duplicate')
    return out.reset_index(drop=True)


def food_conversion_match(table, t, item, unit, other=None, zone=None):
    """Per source row: the table row its native key reaches, if any.

    ``item`` / ``unit`` are the row's raw codes, ``other`` its own Other text
    (W3, read only on code 900, literally; a blank is no key), ``zone`` its
    numeric zone (W3; a missing zone is no key -- no national fill).
    Returns a frame aligned to the input rows with ``kg_per_unit`` (NaN
    where the table has none), ``g_cl`` and ``note``.
    """
    num = lambda s: pd.to_numeric(s, errors='coerce')  # noqa: E731
    tab = food_conversion_table(table, t)
    u = num(unit)
    is900 = (u == _OTHER_SPECIFY_UNIT).to_numpy(dtype=bool)
    if other is None:
        oth = pd.Series(_NO_OTHER, index=u.index, dtype='string')
        oth[is900] = pd.NA           # code 900 with no Other text: no key
    else:
        text = pd.Series(other, index=u.index).astype('string')
        oth = pd.Series(np.where(is900, text.to_numpy(dtype=object), _NO_OTHER),
                        index=u.index, dtype='string')
        blank = (oth.fillna('').str.strip() == '').to_numpy(dtype=bool)
        oth[is900 & blank] = pd.NA
    z = (pd.Series(0, index=u.index) if t in ('2012Q3', '2013Q1')
         else num(zone))
    rows = pd.DataFrame({'item_cd': num(item).values, 'unit_cd': u.values,
                         'other': oth.values, 'zone': z.values})
    rows['other'] = rows['other'].astype('string')
    tab['other'] = tab['other'].astype('string')
    m = rows.merge(tab[['item_cd', 'unit_cd', 'other', 'zone', 'kg_per_unit',
                        'g_cl', 'conv', 'as_grams', 'as_centilitres', 'note']],
                   how='left', on=['item_cd', 'unit_cd', 'other', 'zone'],
                   validate='m:1')
    m.index = u.index
    for c in ('as_grams', 'as_centilitres'):
        m[c] = m[c].fillna(False).astype(bool)
    return m[['kg_per_unit', 'g_cl', 'conv', 'as_grams', 'as_centilitres', 'note']]


def food_conversion_kg_per_unit(table, t, item, unit, other=None, zone=None):
    """Per source row: the table's kg per ONE unit, NaN where it has none."""
    return food_conversion_match(table, t, item, unit, other, zone)[
        'kg_per_unit'].to_numpy(dtype='float64')


def derive_food_conversion_kg(quantity, kg_per_unit):
    """Multiply a positive amount by its supported factor (#1502, #2444)."""
    q = pd.to_numeric(pd.Series(quantity), errors='coerce').to_numpy(dtype='float64')
    f = pd.to_numeric(pd.Series(kg_per_unit), errors='coerce').to_numpy(dtype='float64')
    return np.where((q > 0) & (f > 0), q * f, np.nan)


# ---------------------------------------------------------------------
# crop_production -- the W1 / W2 release lookups (GH #1518)
# ---------------------------------------------------------------------
#
# One rule, two waves, each with its own registry key: on a RETAINED A3 line
# with Q3 Yes, a positive finite Q6 amount in a NAMED unit of the wave's own
# eligible codes, Quantity_kg = Q6 x the lookup's unique positive rate at the
# exact native (crop code, unit code) key -- the harvest ladder's survey_kg
# rung.  Never a KgFactor ("A factor belongs to the quantity block it was
# asked beside"; W1/W2 ask none).  Rulings (@ligon): W2 2026-11-27, "Serve the
# labeled W2 estimate"; W1 2026-12-12, R32 (b), "We want (b)" -- the W2 rule on
# W1's own lookup, disclosed, not tuned.
#
# The two lookups are not the same shape, and W1's does not carry its own
# exclusion:
#   W2 w2agnsconversion.csv  (cropname, cropcode, nscode, conversion, kg);
#                            only kg == 1 is identified as kilograms.
#   W1 w1agnsconversion.csv  (cropname, agcropid, nscode, conversion); NO basis
#                            column.  Its 33 nscodes are the card's sized codes,
#                            the jerry cans 91-95 among them at a positive rate
#                            (10 / 20 / 25 / 50 / 200), and the card labels those
#                            in LITRES ('small(10 lt.)').  So W1's volume
#                            exclusion is the eligible CODE set below, never a
#                            property of the lookup.  On every row whose card
#                            label states a weight the rate IS that weight
#                            (1,775 of 1,775); the bundle weights (15 / 25 / 40)
#                            are legible only here, the labels being cut at 60
#                            characters.  See _/CONTENTS.org (R32 entries).

# W2 A3/F99 V2941, its own named nonstandard unit codes. The other named
# codes (1–4) are kg, g, litre and centilitre and keep their existing rungs.
_W2_A3_NONSTANDARD = frozenset((
    *range(5, 16), *range(21, 29), *range(31, 35), *range(41, 44), *range(51, 54),
    *range(61, 64), *range(71, 75), *range(81, 84), *range(91, 96),
))
W2_CROP_CONVERSION_KEY = 'Nigeria::crop_production::w2-release-kg'

#: W1 A3 `sa3q6b`, the harvest card's 33 sized codes: 11-14 sack/bag, 21-24
#: basket, 31-34 basin, 41-43 bunch, 51-53 yam tuber, 61-63 bundle, 71-74
#: wheelbarrow, 81-83 pick-up van, 91-95 jerry can / keg.  The standard codes
#: 1 kg, 2 g, 3 litres keep their metric rung; raw 0 and 5 carry no label.
_W1_A3_SIZED = frozenset((
    *range(11, 15), *range(21, 25), *range(31, 35), *range(41, 44), *range(51, 54),
    *range(61, 64), *range(71, 75), *range(81, 84), *range(91, 96),
))
#: ...of which these state a VOLUME ('jerry can, keg, rubber of palm oil:
#: small(10 lt.)' ... 'drum (200 lt.)'), and are not converted: as on the food
#: side (GH #1035), a kilogram built from litres would assert 1 l = 1 kg as a
#: survey figure.  41 W1 lines, 38 of them palm oil.
_W1_A3_VOLUME = frozenset(range(91, 96))
W1_CROP_CONVERSION_KEY = 'Nigeria::crop_production::w1-release-kg'


def _release_numbers(series):
    """Numeric view, retaining nonfinite or missing inputs for explicit checks."""
    if pd.api.types.is_bool_dtype(series):
        return np.full(len(series), np.nan)
    return pd.to_numeric(series, errors='coerce').to_numpy(dtype='float64', na_value=np.nan)


def _crop_release_table(table, spec, t):
    """Validate a declared release CSV without selecting among duplicates.

    Returns the rows a key may be matched to, indexed by the native
    (crop code, nscode): W2's kg == 1 rows; every W1 row (W1 has no basis
    column, and its volume codes are excluded by the eligible code set)."""
    src = f"Nigeria {t}: {spec['lookup']}"
    crop, basis = spec['crop'], spec['basis']
    fields = {'cropname', crop, 'nscode', 'conversion'} | ({basis} if basis else set())
    if (not isinstance(table, pd.DataFrame) or table.empty
            or len(table.columns) != len(fields) or set(table.columns) != fields):
        raise ValueError(f'{src}: expected a nonempty table with columns {sorted(fields)}')
    numbers = {c: _release_numbers(table[c]) for c in (crop, 'nscode', 'conversion')}
    for c in (crop, 'nscode'):
        key = numbers[c]
        if not (np.isfinite(key) & (key > 0) & (key == np.floor(key))).all():
            raise ValueError(f'{src}: invalid native {c} key')
    rate = numbers['conversion']
    if not (np.isfinite(rate) & (rate > 0)).all():
        raise ValueError(f'{src}: conversion rates must be finite and strictly positive')
    if basis is not None:
        flag = _release_numbers(table[basis])
        has_basis = table[basis].astype('string').str.strip().fillna('').ne('').to_numpy()
        if (has_basis
                & ~(np.isfinite(flag) & (flag == np.floor(flag)))).any():
            raise ValueError(f'{src}: invalid {basis} basis code')
    keys = pd.MultiIndex.from_arrays([numbers[crop], numbers['nscode']])
    if not keys.is_unique:
        raise ValueError(f'{src}: repeated native ({crop}, nscode) key')
    if basis is None:
        return table.set_axis(keys)
    # Only 1 is documented as kilograms. Code 0 and absent/other integer
    # flags identify no output basis, even when their rate is positive.
    return table.set_axis(keys).iloc[flag == 1]


def derive_w2_crop_release_kg(quantity, conversion):
    """Multiply routed Q6 by its kg-marked release rate, not a weighed mass."""
    with np.errstate(over='ignore', under='ignore', invalid='ignore'):
        total = derive_food_conversion_kg(quantity, conversion)
    return np.where(np.isfinite(total) & (total > 0), total, np.nan)


def derive_w1_crop_release_kg(quantity, conversion):
    """W1: routed Q6 x its w1agnsconversion.csv rate (the card weight), W2's
    product rule.  On a container line Q6 is a COUNT (3,138 of 3,148 lines are
    one or more), so this is a count times a stated container weight, not a
    weighed mass."""
    return derive_w2_crop_release_kg(quantity, conversion)


#: Per wave: the registry key and product, the release lookup (file, crop-key
#: column, basis column), the eligible native unit codes, the A3 columns
#: (raw names) and the lookup columns carried into `derivation_inputs`.
_CROP_RELEASE = {
    '2010-11': dict(
        key=W1_CROP_CONVERSION_KEY, derive=derive_w1_crop_release_kg,
        harvest='Post Harvest Wave 1/Agriculture/secta3_harvestw1.dta',
        lookup='w1agnsconversion.csv', crop='agcropid', basis=None,
        units=_W1_A3_SIZED - _W1_A3_VOLUME,
        a3=dict(hhid='hhid', plot='plotid', line='cropid', crop='sa3q2',
                q3='sa3q3', qty='sa3q6a', unit='sa3q6b'),
        carry=('agcropid', 'nscode', 'conversion', 'cropname'),
        # W1's cropid is blank on 6 labelled lines, named by row (GH #1433).
        source_ref=True),
    '2012-13': dict(
        key=W2_CROP_CONVERSION_KEY, derive=derive_w2_crop_release_kg,
        harvest='Post Harvest Wave 2/Agriculture/secta3_harvestw2.dta',
        lookup='w2agnsconversion.csv', crop='cropcode', basis='kg',
        units=_W2_A3_NONSTANDARD,
        a3=dict(hhid='hhid', plot='plotid', line='cropid', crop='cropcode',
                q3='sa3q3', qty='sa3q6a1', unit='sa3q6a2'),
        carry=('nscode', 'conversion', 'kg', 'cropname'),
        source_ref=False),
}


def _crop_release_trace(wave, fr, crop_labels, lookup):
    """Common native match and served-grain trace for a release producer and its API."""
    spec = _CROP_RELEASE[wave]
    t = PH_QUARTER[wave]
    table = _crop_release_table(lookup, spec, t)
    raw, dec = fr['df'], fr['dec']
    if not raw.index.equals(dec.index):
        raise ValueError(f'Nigeria {t}: raw and decoded A3 rows are not aligned')
    a3 = spec['a3']
    for k in ('hhid', 'plot', 'crop', 'line', 'qty', 'unit'):
        if k in fr and fr[k] != a3[k]:
            raise ValueError(f'Nigeria {t}: the A3 frame names {k}={fr[k]!r}, '
                             f'the release rule reads {a3[k]!r}')
    fields = [a3[k] for k in ('hhid', 'plot', 'line', 'crop', 'q3', 'qty', 'unit')]
    witness = raw.reindex(columns=fields)
    label = dec.get(a3['unit'], pd.Series(pd.NA, index=raw.index, dtype='string'))
    unit = _release_numbers(witness[a3['unit']])
    crop = _release_numbers(witness[a3['crop']])
    q = _release_numbers(witness[a3['qty']])
    q3 = _release_numbers(witness[a3['q3']])
    # Require the A3 reader's own named label, not a bare code. Some Stata
    # label spellings include their code, which must agree when present.
    label = label.astype('string')
    text = label.str.strip()
    prefix = _release_numbers(text.str.extract(r'^(\d+)\.\s*', expand=False))
    named = (_recorded_label(label).to_numpy()
             & ~text.map(_strip_code_prefix, na_action='ignore').str.lower()
             .isin(['unknown', 'unnamed', 'sysmiss']).to_numpy()
             & (np.isnan(prefix) | (prefix == unit)))
    native = pd.MultiIndex.from_arrays([crop, unit])
    matched = table.reindex(native)
    total = spec['derive'](q, matched['conversion'])
    keys = _crop_line_keys(fr, crop_labels)
    keep = ((q3 == 1) & np.isfinite(q) & (q > 0)
            & np.isin(unit, tuple(spec['units'])) & named & np.isfinite(total)
            & keys['i'].notna().to_numpy() & keys['crop'].notna().to_numpy())
    inputs = witness.iloc[keep].copy()
    inputs['unit_label'] = label.iloc[keep].array
    for col in spec['carry']:
        inputs[col] = matched[col].iloc[keep].array
    picked = keys.iloc[keep].assign(t=t)
    inputs.index = pd.MultiIndex.from_frame(
        picked[['t', 'i', 'plot_id', 'crop', 'production_obs']])
    return inputs, total[keep]


def _crop_production_release(wave, fr, crop_labels, lookup):
    """Build A3 as before, adding only the release estimate on retained lines."""
    out = crop_production_for_wave(PH_QUARTER[wave], [fr], crop_labels)
    inputs, kg = _crop_release_trace(wave, fr, crop_labels, lookup)
    out.loc[inputs.index, 'Quantity_kg'] = kg
    out.loc[inputs.index, 'Derivation'] = _CROP_RELEASE[wave]['key']
    return out


def crop_production_w1(fr, crop_labels, lookup):
    """W1 (2011Q1) A3 with the R32 (b) release estimate (GH #1518)."""
    return _crop_production_release('2010-11', fr, crop_labels, lookup)


def crop_production_w2(fr, crop_labels, lookup):
    """W2 (2013Q1) A3 with the labelled release estimate (GH #1518)."""
    return _crop_production_release('2012-13', fr, crop_labels, lookup)


def _inputs_crop_release_kg(wave):
    """Exact native A3 answers and release rate for each estimate of `wave`."""
    from lsms_library.local_tools import get_dataframe, source_fingerprint
    from lsms_library.paths import countries_root
    spec = _CROP_RELEASE[wave]
    root = countries_root() / 'Nigeria' / wave / 'Data'
    harvest = root / spec['harvest']
    raw = get_dataframe(harvest, convert_categoricals=False)
    dec = get_dataframe(harvest, convert_categoricals=True)
    lookup = get_dataframe(root / spec['lookup'], convert_categoricals=False)
    a3 = spec['a3']
    fr = dict(df=raw, dec=dec, hhid=a3['hhid'], plot=a3['plot'], crop=a3['crop'],
              line=a3['line'])
    if spec['source_ref']:
        fr['source_ref'] = source_fingerprint(harvest)
    inputs, _ = _crop_release_trace(wave, fr, _crop_labels_from_anywhere(), lookup)
    return inputs.sort_index()


def inputs_w1_crop_release_kg(wave='2010-11'):
    """Exact native W1 A3 answers and release rate for each W1 estimate."""
    if wave not in ('2010-11', '2011Q1'):
        raise ValueError(f'{W1_CROP_CONVERSION_KEY} applies only to W1 post-harvest, not {wave!r}')
    return _inputs_crop_release_kg('2010-11')


def inputs_w2_crop_release_kg(wave='2012-13'):
    """Exact native A3 answers and release rate for each W2 estimate."""
    if wave not in ('2012-13', '2013Q1'):
        raise ValueError(f'{W2_CROP_CONVERSION_KEY} applies only to W2 post-harvest, not {wave!r}')
    return _inputs_crop_release_kg('2012-13')


# ---------------------------------------------------------------------
# crop_production -- the World Bank's own W3 crop conversion table
# (GH #1518; ruling @ligon 2026-11-12, decided with #1502)
# ---------------------------------------------------------------------
#
# ag_conv_w3.dta: kilograms (or litres) per unit by crop code, the harvest
# card's SIZED unit code (130 SACK/BAG SMALL ... 132 LARGE) and zone.  Served
# as the line's Quantity_kg, the harvest ladder's survey_kg rung, on the
# row's own zone column (as for food: W4's reported crop *_conv reproduces the
# own-zone value on 319 of the 366 W4 rows where zone and national differ,
# the national on 40).  Held, as the opt-in GH #1518 helper
# (lsms_library.nigeria_harvest) holds them: the 9 table rows whose unit_name
# contradicts the harvest file's own card for that code (codes 160-162 of
# pumpkin, pumpkin leave, green vegetable: the table says BUNDLE LARGE / BUNCH
# MEDIUM / BUNCH LARGE, the card BUNDLE SMALL / MEDIUM / LARGE).  The jerry
# cans that state litres (190-192, 10 / 20 / 25 l) are SERVED at density 1,
# as the food side serves the tables' litre containers (ruling @ligon
# 2026-11-13, "Serve tabled litres both sides"); the helper holds them.
# Metric codes (KILOGRAM, GRAMS, LITRE) keep their label rung.

CROP_CONVERSION_KEY = 'Nigeria::crop_production::w3-ag-conversion'

#: GH #1518 red team D2: W3's harvest card labels its cans "190. JERRY
#: CAN/RUBBER 10 LITRES" (191: 20, 192: 25).  `_canon_unit` tests 'litre'
#: before 'jerry' and folds them to 'l', so `Quantity` (a count of cans) was
#: served as litres.  These three W3 harvest codes are served 'Jerry Can', the
#: label W1 / W2's cans already decode to.  Deliberately NOT a change to
#: `_canon_unit`, which also canonicalises sold units, plot_inputs and
#: community prices.
W3_HARVEST_UNIT_OVERRIDE = {190: 'Jerry Can', 191: 'Jerry Can', 192: 'Jerry Can'}


def _card_bodies(dec_unit, raw_unit):
    """``{code: label body}`` of a harvest unit card, from the file's own labels."""
    out = {}
    for code, lab in zip(pd.to_numeric(raw_unit, errors='coerce'), dec_unit):
        if pd.isna(code) or pd.isna(lab):
            continue
        m = re.fullmatch(r'(\d+)\.\s+(.+)', str(lab).strip())
        if m and int(m.group(1)) == int(code):
            out[int(code)] = m.group(2).strip()
    return out


def crop_conversion_table(table, card):
    """ag_conv_w3 normalised: one row per (crop_cd, unit_cd, zone), holds out.

    ``table`` is the file as read (``convert_categoricals=False``); ``card`` the
    harvest file's own ``{unit code: label body}``.  Returns ``crop_cd``,
    ``unit_cd``, ``zone``, ``kg_per_unit``, ``note`` for the rows served, and
    raises on a repeated key (no row is selected from a duplicate).
    """
    num = lambda s: pd.to_numeric(s, errors='coerce')  # noqa: E731
    unit = num(table['unit_cd'])
    body = unit.map(lambda c: card.get(int(c)) if pd.notna(c) else None)
    named = table['unit_name'].astype('string').str.strip()
    conflict = body.notna() & (named != body.astype('string')).fillna(True)
    metric = body.fillna(named).astype('string').str.upper().isin(
        ['KILOGRAM (KG)', 'KILOGRAMS (KG)', 'GRAMS (G)', 'LITRE (L)'])
    # A fluid container (the jerry cans) is NOT held: served at 1 l = 1 kg.
    keep = ~(conflict | metric).to_numpy(dtype=bool)
    note = table['note'].astype('string').str.strip()
    note = note.mask(note.fillna('') == '', pd.NA)
    out = pd.concat([pd.DataFrame({
        'crop_cd': num(table['crop_cd']), 'unit_cd': unit, 'zone': z,
        'kg_per_unit': num(table[col]).astype('float64'), 'note': note})[keep]
        for z, col in W3_CONVERSION_ZONES.items()], ignore_index=True)
    out = out[np.isfinite(out['kg_per_unit']) & (out['kg_per_unit'] > 0)]
    if out.duplicated(['crop_cd', 'unit_cd', 'zone']).any():
        raise ValueError('Nigeria W3: ag_conv_w3 repeats a (crop, unit) key')
    return out.reset_index(drop=True)


def crop_conversion_kg_per_unit(table, dec_unit, crop, unit, zone):
    """Per harvest row: ag_conv_w3's kg per ONE unit, NaN where none is served."""
    num = lambda s: pd.to_numeric(s, errors='coerce')  # noqa: E731
    tab = crop_conversion_table(table, _card_bodies(dec_unit, unit))
    rows = pd.DataFrame({'crop_cd': num(crop).values, 'unit_cd': num(unit).values,
                         'zone': num(zone).values})
    m = rows.merge(tab[['crop_cd', 'unit_cd', 'zone', 'kg_per_unit']], how='left',
                   on=['crop_cd', 'unit_cd', 'zone'], validate='m:1')
    return m['kg_per_unit'].to_numpy(dtype='float64')


def derive_crop_conversion_kg(quantity, kg_per_unit):
    """``Quantity_kg = Quantity x kg_per_unit`` from ag_conv_w3 (GH #1518)."""
    return derive_food_conversion_kg(quantity, kg_per_unit)


def inputs_crop_production_conversion(wave='2015-16'):
    """The registry `inputs` callable of the GH #1518 W3 crop conversion.

    One row per served 2016Q1 line the table converts, on the served
    ``(t, i, plot_id, crop, production_obs)`` key, with the harvest row's
    ``hhid``, ``plotid``, ``cropcode``, ``cropid``, ``zone``, ``sa3iq6i``,
    ``sa3iq6ii`` (its unit code) and ``unit_label`` (its own card label), and
    the table's ``kg_per_unit`` and ``note``.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    folder = wave if wave in Waves else wave_folder_map[wave]
    if folder != '2015-16':
        raise ValueError(f'{CROP_CONVERSION_KEY} is a 2015-16 derivation, not {wave!r}')
    root = countries_root() / 'Nigeria' / folder / 'Data'
    raw = get_dataframe(str(root / 'secta3i_harvestw3.dta'), convert_categoricals=False)
    dec = get_dataframe(str(root / 'secta3i_harvestw3.dta'), convert_categoricals=True)
    table = get_dataframe(str(root / 'ag_conv_w3.dta'), convert_categoricals=False)
    f = crop_conversion_kg_per_unit(table, dec['sa3iq6ii'], raw['cropcode'],
                                    raw['sa3iq6ii'], raw['zone'])
    tab = crop_conversion_table(table, _card_bodies(dec['sa3iq6ii'], raw['sa3iq6ii']))
    labels = _crop_labels_from_anywhere()
    out = raw[['hhid', 'plotid', 'cropcode', 'cropid', 'zone', 'sa3iq6i',
               'sa3iq6ii']].copy()
    out['unit_label'] = dec['sa3iq6ii'].astype('string').values
    out['kg_per_unit'] = f
    note = pd.DataFrame({'crop_cd': pd.to_numeric(raw['cropcode'], errors='coerce'),
                         'unit_cd': pd.to_numeric(raw['sa3iq6ii'], errors='coerce'),
                         'zone': pd.to_numeric(raw['zone'], errors='coerce')}).merge(
        tab[['crop_cd', 'unit_cd', 'zone', 'note']], how='left',
        on=['crop_cd', 'unit_cd', 'zone'])
    out['note'] = note['note'].astype('string').values
    keep = (pd.to_numeric(raw['sa3iq6i'], errors='coerce') > 0) & np.isfinite(f)
    crop = pd.to_numeric(raw['cropcode'], errors='coerce').astype('Int64').map(labels)
    out = out[keep.to_numpy() & crop.notna().to_numpy()]
    idx = pd.MultiIndex.from_arrays(
        [[PH_QUARTER[folder]] * len(out), out['hhid'].apply(format_id).values,
         out['plotid'].apply(format_id).values,
         crop[out.index].astype('string').values,
         _crop_line_observations(raw.loc[out.index], 'cropcode', line='cropid').values],
        names=['t', 'i', 'plot_id', 'crop', 'production_obs'])
    out.index = idx
    return out.sort_index()


#: The food module of each tabled round, as its wave script reads it, for the
#: registry's inputs callable.  The wave scripts keep their own literal paths
#: (the content hash fingerprints string-literal sources);
#: tests/test_gh1502_nigeria_food_conversion.py holds the two equal.
FOOD_CONVERSION_SOURCES = {
    '2012Q3': dict(fn='../Data/sect7b_plantingw2.csv', expenditure='s7bq4',
                   conversion='../Data/food_conv_w2pp.csv',
                   sources={'purchased': {'quantity': 's7bq3a', 'unit': 's7bq3b'},
                            'produced': {'quantity': 's7bq6a', 'unit': 's7bq6b'},
                            'inkind': {'quantity': 's7bq7a', 'unit': 's7bq7b'}}),
    '2013Q1': dict(fn='../Data/sect10b_harvestw2.csv', expenditure='s10bq4',
                   conversion='../Data/food_conv_w2ph.csv',
                   sources={'purchased': {'quantity': 's10bq3a', 'unit': 's10bq3b'},
                            'produced': {'quantity': 's10bq6a', 'unit': 's10bq6b'},
                            'inkind': {'quantity': 's10bq7a', 'unit': 's10bq7b'}}),
    '2015Q3': dict(fn='../Data/sect7b_plantingw3.csv', expenditure='s7bq4',
                   conversion='../Data/food_conv_w3.dta',
                   sources={'purchased': {'quantity': 's7bq3a', 'unit': 's7bq3b',
                                          'other': 's7bq3b_os'},
                            'produced': {'quantity': 's7bq6a', 'unit': 's7bq6b',
                                         'other': 's7bq6b_os'},
                            'inkind': {'quantity': 's7bq7a', 'unit': 's7bq7b',
                                       'other': 's7bq7b_os'}}),
    '2016Q1': dict(fn='../Data/sect10b_harvestw3.csv', expenditure='s10bq4',
                   conversion='../Data/food_conv_w3.dta',
                   sources={'purchased': {'quantity': 's10bq3a', 'unit': 's10bq3b',
                                          'other': 's10bq3b_os'},
                            'produced': {'quantity': 's10bq6a', 'unit': 's10bq6b',
                                         'other': 's10bq6b_os'},
                            'inkind': {'quantity': 's10bq7a', 'unit': 's10bq7b',
                                       'other': 's10bq7b_os'}}),
}


def _read_conversion_table(path):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(path, convert_categoricals=False)


def _carries_key(derivation, key=None):
    """Rows whose ``Derivation`` carries ``key`` (any key when None), reading a
    compound value (``a+b``, `derivations.MULTI_SEP`) as its parts -- so a row
    whose key is later joined with another's still reaches each one's inputs
    (GH #1502 red team D6)."""
    from lsms_library.derivations import MULTI_SEP
    der = pd.Series(derivation).astype('string')
    if key is None:
        return der.notna().to_numpy(dtype=bool)
    parts = der.fillna('').str.split(MULTI_SEP, regex=False)
    return parts.map(lambda p: key in p).to_numpy(dtype=bool)


def inputs_food_acquired_conversion(wave, rounds=None, key=None):
    """The registry `inputs` callable of the #1502 and #2444 conversions.

    One row per DERIVED served row of the wave's rounds (both, or those in
    ``rounds``; only the rows carrying ``key`` when one is named), indexed
    ``(t, i, j, u, s)`` as the served table is (``i``, ``j``, ``u`` decoded as
    the build decodes them), with the source row's original variables --
    ``hhid``, ``item_cd``, ``zone`` and the source's own quantity, unit (and
    Other) variables -- plus ``quantity`` (that source's quantity), and the
    table's ``kg_per_unit``, raw ``conv`` and ``g_cl`` (W2), ``as_grams``
    (W2: a centilitre-class solid read as grams) and ``note`` (W3).
    Metric purchases carry Q4, the factor source and W3's control columns.
    `derive_food_conversion_kg` on ``quantity`` and ``kg_per_unit``
    reproduces the served ``Quantity_kg``.
    """
    import contextlib
    from lsms_library.local_tools import get_dataframe
    from lsms_library.missing_codes import decode
    from lsms_library.paths import countries_root
    from lsms_library.transformations import U_UNKNOWN
    folder = wave if wave in Waves else wave_folder_map[wave]
    metric = key in PURCHASE_METRIC_KEYS.values()
    if metric:
        if key != PURCHASE_METRIC_KEYS.get(folder):
            raise KeyError(f'{key} does not apply to {wave!r}')
        if wave in wave_folder_map:
            rounds = (wave,)
    here = countries_root() / 'Nigeria' / folder / '_'
    frames = []
    for t in (PP_QUARTER[folder], PH_QUARTER[folder]):
        if t not in FOOD_CONVERSION_SOURCES or (rounds and t not in rounds):
            continue
        sp = FOOD_CONVERSION_SOURCES[t]
        with contextlib.chdir(here):
            df = get_dataframe(sp['fn'])
            table = _read_conversion_table(sp['conversion'])
        answers, sources = df, sp['sources']
        if metric:
            # Registry reads return stored answers (#1983). Apply the same
            # missing codes as the build to select rows, including W2's
            # Q3a = 999. Retain the original columns in the result.
            file = os.path.normpath(os.path.join(folder, '_', sp['fn']))
            answers, _, _ = decode(df, 'Nigeria', file)
            sources = {'purchased': sources['purchased']}
        served = _food_acquired_rows(answers, t, sources, sp['expenditure'], table)
        # The W3 container entry calls this reader directly, without a key.
        selected = _carries_key(served['Derivation'], key)
        if key is None:
            # pandas can expose the not-null mask as a read-only array.
            selected = selected & ~_carries_key(served['Derivation'], PURCHASE_METRIC_KEYS[folder])
        derived = served.index[selected]
        food_labels = harmonized_food_labels(t)
        unit_codes = food_unit_labels(t)
        i = df['hhid'].astype(int).astype(str)
        j = df['item_cd'].replace(food_labels)
        for s, spec in sources.items():
            u = df[spec['unit']].map(unit_codes)
            u = u.where(u.notna(), df[spec['unit']].map(format_id)).fillna(U_UNKNOWN)
            cols = [c for c in ('hhid', 'item_cd', 'zone', spec['quantity'],
                                spec['unit'], spec.get('other')) if c]
            if metric:
                cols.append(sp['expenditure'])
                match = food_metric_match(table, t, answers['item_cd'], answers[spec['unit']],
                                          answers.get('zone'))
            else:
                match = food_conversion_match(
                    table, t, df['item_cd'], df[spec['unit']],
                    df[spec['other']] if spec.get('other') else None, df.get('zone'))
            piece = df[cols].copy()
            piece['quantity'] = pd.to_numeric(answers[spec['quantity']], errors='coerce')
            # Existing registry inputs publish conv before g_cl (#1502).
            fields = match.columns if metric else (
                'kg_per_unit', 'conv', 'g_cl', 'as_grams', 'as_centilitres', 'note')
            for c in fields:
                piece[c] = match[c].to_numpy()
            piece.index = pd.MultiIndex.from_arrays(
                [[t] * len(df), i.values, j.values, u.values, [s] * len(df)],
                names=['t', 'i', 'j', 'u', 's'])
            keep = piece.index.isin(derived)
            if metric:
                keep = keep & piece['quantity'].gt(0).to_numpy(dtype=bool)
            frames.append(piece[keep])
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames).sort_index()


def inputs_food_acquired_w2_pp_conversion(wave='2012-13'):
    """`inputs` of `Nigeria::food_acquired::w2-pp-food-conversion`: 2012Q3 only."""
    return inputs_food_acquired_conversion(
        wave, rounds=('2012Q3',), key=FOOD_CONVERSION_KEYS['2012Q3'])


def inputs_food_acquired_w2_ph_conversion(wave='2012-13'):
    """`inputs` of `Nigeria::food_acquired::w2-ph-food-conversion`: 2013Q1 only."""
    return inputs_food_acquired_conversion(
        wave, rounds=('2013Q1',), key=FOOD_CONVERSION_KEYS['2013Q1'])


def inputs_food_acquired_w2_cl_as_grams(wave='2012-13'):
    """`inputs` of `Nigeria::food_acquired::w2-cl-class-read-as-grams`: the W2
    centilitre-class solids of both rounds, with the raw ``conv`` and ``g_cl``."""
    return inputs_food_acquired_conversion(wave, key=W2_CL_AS_GRAMS_KEY)


def inputs_w2_metric_purchases(wave='2012-13'):
    """W2 purchase answers with the scale of their reported metric unit."""
    return inputs_food_acquired_conversion(wave, key=PURCHASE_METRIC_KEYS['2012-13'])


def inputs_w3_metric_purchases(wave='2015-16'):
    """W3 purchase answers with the matching released metric controls."""
    return inputs_food_acquired_conversion(wave, key=PURCHASE_METRIC_KEYS['2015-16'])


def food_acquired_for_wave(fn, t, sources, expenditure,
                           item='item_cd', hhid='hhid', conversion=None):
    """Canonical (t, i, j, u, s) food_acquired rows for one Nigeria round.

    Parameters
    ----------
    fn : str
        Path to the round's food module (CSV in W1–4 or Stata in W5),
        read via ``get_dataframe``.
    t : str
        The round's period label (e.g. ``'2013Q1'``).
    sources : dict
        ``{s: {'quantity': var, 'unit': var, 'kg_factor': var|None}}`` for
        each acquisition source ``s`` in ``purchased`` / ``produced`` /
        ``inkind``.  ``kg_factor`` (optional) names a per-row survey-supplied
        Kg/L conversion factor (W4 and W5's ``*_cvn``); when given, the row's exact
        ``Quantity_kg`` is carried (GH #378).  ``size`` (optional) names the
        column recording the unit's size (W4's ``*c``), read by
        :func:`sized_food_unit` (GH #1033).  ``other`` (optional) names the
        source's own Other-unit text (W3's ``*b_os``), read only to key a
        code-900 row in a ``conversion`` table. W5 decodes ``size`` and
        ``other`` together via :func:`w5_food_unit`.
    expenditure : str
        The variable holding the cash outlay.  Attached to the
        ``s='purchased'`` row ONLY -- produced / in-kind rows carry no cash
        expenditure (the framework's cross-country convention; see
        ``food_expenditures_from_acquired`` basis='purchased', GH #575).
    conversion : str, optional
        Path to the round's shipped food conversion table (W2
        ``food_conv_w2pp.csv`` / ``food_conv_w2ph.csv``, W3
        ``food_conv_w3.dta``; GH #1502).  When given, a row whose native
        (item, own unit[, Other]) key the table covers carries
        ``Quantity_kg = Quantity x kg_per_unit`` and ``Derivation`` the
        round's :data:`FOOD_CONVERSION_KEYS` key; see
        :func:`food_conversion_table`. Metric purchases use
        :func:`food_metric_match` (#2444). Not combined with ``kg_factor``.

    Returns
    -------
    pd.DataFrame
        Indexed on ``(t, i, j, u, s)`` with columns ``Quantity``,
        ``Expenditure`` (+ ``Quantity_kg`` where a kg factor was supplied).
        ``v`` is intentionally absent -- joined from ``sample()`` at API
        time.  Rows are kept where ``Quantity > 0`` OR ``Expenditure > 0``
        and genuine duplicate keys are aggregated, via the shared
        :func:`lsms_library.transformations._finalize_canonical_food_acquired`
        tail (GH #251).
    """
    from lsms_library.local_tools import get_dataframe

    # W1–4 build from numeric CSVs. W5 uses the two native Stata files.
    # Retain codes so size 0, unit 900 and the quarter-specific item labels
    # are interpreted by the same codebook in the build and its inputs.
    w5 = t in ('2023Q3', '2024Q1')
    df = get_dataframe(fn, convert_categoricals=False) if w5 else get_dataframe(fn)
    table = None
    if conversion is not None:
        if any(spec.get('kg_factor') for spec in sources.values()):
            raise ValueError('a conversion table and a per-row kg factor are '
                             'two sources of the same Quantity_kg')
        table = get_dataframe(conversion, convert_categoricals=False)
    return _food_acquired_rows(df, t, sources, expenditure, table, item, hhid)


def _food_acquired_rows(df, t, sources, expenditure, table, item='item_cd', hhid='hhid'):
    """Select, convert and collapse the same contributors in the build and replay."""
    from lsms_library.transformations import U_UNKNOWN, _finalize_canonical_food_acquired

    w5 = t in ('2023Q3', '2024Q1')
    E = pd.to_numeric(df[expenditure], errors='coerce')
    active = E.gt(0)
    for spec in sources.values():
        active |= pd.to_numeric(df[spec['quantity']], errors='coerce').gt(0)
    food_labels = harmonized_food_labels(t, observed_codes=df.loc[active, item])
    unit_codes = food_unit_labels(t)

    i = df[hhid].astype(int).astype(str)
    j = df[item].replace(food_labels)

    pieces = []
    held_keys = []
    for s, spec in sources.items():
        q = pd.to_numeric(df[spec['quantity']], errors='coerce')
        # `u` is DECODED HERE, per round, from the `u` table's column for
        # this round's wave (GH #607).  Unit codes collide ACROSS waves --
        # 4 is ml in W1 but cl from W2 on, 5/6 are piece/other in W1-PP
        # but mudu/olodo in W2, 10/11/14 are W2's medium/small derica and
        # tiya but bin/basket, paint rubber and tin from W3 on, and W1-PH's
        # 11..95 are sized sacks/basins/bunches -- while the framework's
        # automatic mapping keys on `Code` alone and applies the single
        # Preferred Label column to every wave.  A code the wave's column
        # does not list keeps its raw code (it is never folded into the
        # missing-unit sentinel, which means "no unit recorded").  The raw
        # code is read through `format_id`: the CSV columns are float, so
        # an unlisted 65 would otherwise be served as '65.0' (GH #1047).
        size = spec.get('size')
        if w5:
            u = w5_food_unit(df[spec['unit']], df[size], df[spec['other']],
                             unit_codes)
            # A missing Quantity_kg alone would allow the label itself
            # to price and convert a disputed measurement. Keep its count
            # and payment. The registry supplies the original operands.
            _, held = w5_metric_check(q, df[spec['unit']], df[spec['kg_factor']])
            u = u.mask(held, U_UNKNOWN)
        else:
            u = (df[spec['unit']].map(unit_codes) if size is None
                 else sized_food_unit(df[spec['unit']], df[size], unit_codes))
            u = u.where(u.notna(), df[spec['unit']].map(format_id))
        piece = pd.DataFrame({
            't': t,
            'i': i.values,
            'j': j.values,
            'u': u.values,
            's': s,
            'Quantity': q.values,
            'Expenditure': (E.values if s == 'purchased'
                            else np.full(len(df), np.nan)),
        })
        kg_factor = spec.get('kg_factor')
        if kg_factor is not None:
            piece['Quantity_kg'] = (
                q.values * pd.to_numeric(df[kg_factor], errors='coerce').values)
            if w5 and held.any():
                keys = ['t', 'i', 'j', 'u', 's']
                held_keys.append(piece.loc[held.to_numpy(), keys])
        if table is not None:
            # GH #1502: the round's own table, on the row's native key.
            match = food_conversion_match(
                table, t, df[item], df[spec['unit']],
                df[spec['other']] if spec.get('other') else None,
                df['zone'] if 'zone' in df.columns else None)
            # The W2 centilitre-class solids read as grams carry their own key.
            key = np.where(match['as_grams'].to_numpy(dtype=bool),
                           W2_CL_AS_GRAMS_KEY, FOOD_CONVERSION_KEYS[t])
            factor = match['kg_per_unit']
            if s == 'purchased':
                metric = food_metric_match(table, t, df[item], df[spec['unit']],
                                           df.get('zone'))['kg_per_unit']
                factor = factor.fillna(metric)
                key = np.where(metric.notna(), PURCHASE_METRIC_KEYS[wave_folder_map[t]], key)
            piece['Quantity_kg'] = derive_food_conversion_kg(q, factor)
            tabled = np.isfinite(piece['Quantity_kg'].to_numpy())
            piece['_tabled'] = tabled
            piece['_key'] = pd.Series(np.where(tabled, key, None),
                                      dtype='string').values
        pieces.append(piece)

    out = pd.concat(pieces, ignore_index=True)
    # A blank raw unit code means NO UNIT WAS RECORDED.  Write the library's
    # missing-unit sentinel, not a made-up label: ``food_kg_factors``
    # recognises U_UNKNOWN (``_U_SENTINELS``) and serves those rows
    # ``KgFactorSource == 'none'``, whereas the old literal 'None' was
    # treated as a real unit and given pooled price-ratio kilograms
    # (847 rows, 1,133 kg; GH #1041).  The value is assigned AFTER the
    # per-round decode above, and the `u` table has no 'Unknown' Code, so
    # the API-time categorical mapping passes it through unchanged.
    out['u'] = out['u'].fillna(U_UNKNOWN)

    if table is None:
        res = _finalize_canonical_food_acquired(out)
        if held_keys:
            # Refuse the whole served key even if it also had an
            # unflagged contributor. A partial sum is not a conversion.
            held = res.index.isin(pd.MultiIndex.from_frame(pd.concat(held_keys)))
            res.loc[held, 'Quantity_kg'] = np.nan
            res['Derivation'] = pd.Series(pd.NA, index=res.index, dtype='string')
            res.loc[held, 'Derivation'] = W5_METRIC_CONFLICT_KEY
        return res

    # GH #1502: a served key every active contributor of which is tabled
    # carries the summed Quantity_kg; a key some contributor is not tabled
    # on gets none (no partial sum is served as the survey's kilograms).
    keys = ['t', 'i', 'j', 'u', 's']
    active = out[(out['Quantity'] > 0) | (out['Expenditure'] > 0)]
    g = active.groupby(keys, dropna=False, sort=False)['_tabled']
    n_rows, n_tabled = g.size(), g.sum()
    partial = n_rows.index[(n_tabled > 0) & (n_tabled < n_rows)]
    res = _finalize_canonical_food_acquired(out.drop(columns=['_tabled', '_key']))
    if len(partial):
        res.loc[res.index.isin(partial), 'Quantity_kg'] = np.nan
        import warnings
        warnings.warn(f'Nigeria food_acquired {t}: {len(partial)} served key(s) '
                      'share contributors the conversion table does not all '
                      'cover; their Quantity_kg is NA (GH #1502).', stacklevel=2)
    from lsms_library.derivations import union_keys_by_group
    keyed = active.set_index(keys)['_key']
    derivation = union_keys_by_group(keyed, keys, res.index).astype('string')
    derivation[res['Quantity_kg'].isna().to_numpy()] = pd.NA
    res['Derivation'] = derivation
    return res


# ---------------------------------------------------------------------
# community_prices derivations (GH #834) -- C8 metric package size
# ---------------------------------------------------------------------
#
# NOTE: this block sits after food_acquired only because that is where the
# fix landed; the registry keys, functions and inputs callables all belong
# to community_prices (the block immediately above food_acquired_for_wave's
# header documents the same fix from the wave-script side).
#
# Registered as `Nigeria::community_prices::c8-metric-size` and
# `Nigeria::community_prices::c8-unrecorded-size-drop` in _/derivations.yml.
# community_prices_for_wave applies the division and stamps the first key on
# the rows it produces (after the (t,v,j,u) collapse, so the stamp cannot
# ride a row the collapse discards -- it is set pre-collapse but survives
# only on the KEPT first row; the derived rows are a subset the collapse
# never mixes with reported rows of a different provenance, because the
# re-unit to `g`/`cl` happens BEFORE the groupby).  The second key names a
# DELETION (rows: 0 in the registry): a dropped row has nowhere to carry a
# key, so it is reported at 0 by the attrs summary and its dropped rows are
# retrievable through derivation_inputs.
#
# The registry's `function` / `inputs` entries resolve to thin wrappers in
# each wave's `_/mapping.py` (`lsms_library.countries.Nigeria.<wave>._.mapping`),
# NOT to names here: this module is in EVERY Nigeria table's cache hash, so
# a registered derivation living here would re-warm all 24 Nigeria tables
# when the derivation is edited; a wave mapping.py is hashed only into the
# tables that wave builds (for `community_prices` only, here).  The wave
# scripts themselves import this module regardless, so the shared logic
# below stays here and the wrappers only bind the wave.

_C8_DERIVATION_KEY = 'Nigeria::community_prices::c8-metric-size'
_C8_DROP_DERIVATION_KEY = 'Nigeria::community_prices::c8-unrecorded-size-drop'

# The C8 source per wave folder, exactly as the wave's `community_prices.py`
# reads it.  Shared by the derivation and deletion `inputs` callables.
# `obs` is the frame's reading slot, as the wave script passes it to
# community_prices_for_wave (W3: sectc8a = 1st location, sectc8b = 2nd), so
# the inputs frames join the served (t, v, j, u, obs) grain (GH #637).
_C8_SOURCE = {
    '2015-16': [dict(fn=f'Data/sectc8{ab}_harvestw3.dta', item='item_cd',
                     unit='c8q2', size=None, size_text='c8q2b', price='c8q3',
                     obs=obs)
                for obs, ab in ((1, 'a'), (2, 'b'))],
    '2018-19': [dict(fn='Data/sectc8_harvestw4.dta', item='item_cd',
                     unit='c8q2', size='c8q2c', size_text=None,
                     price='c8q3')],
    '2023-24': [dict(fn='Data/Post Harvest Wave 5/Community/sectc8_harvestw5.dta',
                     item='item_cd', unit='c8aq2_b', size='c8aq2_c',
                     size_text=None, price='c8aq3')],
}
# Round-label spellings -> their wave folder (callers reasoning in rounds
# pass the PH quarter; the registry stores folders).
_C8_FOLDER = {'2016Q1': '2015-16', '2019Q1': '2018-19', '2024Q1': '2023-24'}


def _c8_raw_inputs(folder, keep):
    """Raw surveyed C8 fields for one wave folder, at the source-row grain.

    ``keep`` selects the rows returned: ``'derived'`` keeps the records
    whose size codes a metric quantity (exactly the rows whose served Price
    the c8-metric-size derivation divides); ``'dropped'`` keeps the
    metric-unit records with an UNRECORDED size (exactly the rows the build
    drops, named by the c8-unrecorded-size-drop deletion entry).  Columns:
    t, v, obs, item_cd, unit_label, size_label, size_quantity_g_or_cl,
    reported_price (`obs` is the C8 reading slot -- W3 location 1 / 2 --
    so a row joins the served (t, v, j, u, obs) grain; GH #637).
    """
    from lsms_library.paths import countries_root
    from lsms_library.local_tools import get_dataframe
    root = countries_root() / 'Nigeria'
    cols = ['t', 'v', 'obs', 'item_cd', 'unit_label', 'size_label',
            'size_quantity_g_or_cl', 'reported_price']
    frames = []
    for sp in _C8_SOURCE.get(folder, []):
        fn = str(root / folder / sp['fn'])
        raw = get_dataframe(fn, convert_categoricals=False)
        dec = get_dataframe(fn, convert_categoricals=True)
        v = raw.apply(lambda r: cluster_id(r.get('state'), r.get('lga'),
                                           r['ea']), axis=1)
        unit_lab = dec[sp['unit']].astype('string')
        if sp['size'] is not None:
            size_lab = dec[sp['size']].astype('string')
            qty = size_lab.map(_c8_size_metric_grams).astype('Float64')
        else:
            size_lab = raw[sp['size_text']].astype('string')
            qty = pd.Series([_c8_w3_size_text(x, None) for x in size_lab],
                            index=raw.index, dtype='Float64')
        if keep == 'derived':
            mask = qty.notna()
        else:
            # dropped: a metric-unit row with no recoverable size, matching
            # the build's drop predicate branch-for-branch.  The coded-size
            # waves (W4 c8q2c / W5 c8aq2_c) drop only a g/cl row with a
            # blank, non-'99. ONE SIZE ONLY' size -- a blank size beside
            # KILOGRAMS / LITRES there reads as one kilogram / one litre
            # and is SERVED, not dropped (W4 drops 0; W5 drops the 133
            # 'GRAMS (G)' and, since GH #587, 49 'CENTLITRES (CL)' rows).  The free-text wave (W3) drops its
            # g / cl rows with no parsed size (c8q2b is blank on all but one
            # of them).  Its base Kg / l rows, blank too, were dropped until
            # GH #587's "Measure PH, then align" (2026-11-13): they price
            # per kilogram / per litre, so they are served, as PP W3's are.
            # The build decodes C8 units with `_canon_community_unit`, so
            # the deletion mask must too (GH #587: W5 '4. CENTLITRES (CL)'
            # is 'cl' there and 'l' under the shared `_canon_unit`).
            if sp['size'] is not None:
                one_size = size_lab.str.match(_C8_SIZE_ONE_SIZE_ONLY,
                                              na=False)
                mask = (unit_lab.map(_canon_community_unit).isin(['g', 'cl'])
                        & qty.isna() & ~one_size)
            else:
                mask = (unit_lab.map(_canon_community_unit)
                        .isin(['g', 'cl']) & qty.isna())
        frames.append(pd.DataFrame({
            't': PH_QUARTER[folder], 'v': v[mask].values,
            'obs': int(sp.get('obs', 1)),
            'item_cd': pd.to_numeric(raw[sp['item']], errors='coerce')[mask].values,
            'unit_label': unit_lab[mask].values,
            'size_label': size_lab[mask].values,
            'size_quantity_g_or_cl': qty[mask].values,
            'reported_price': pd.to_numeric(raw[sp['price']],
                                            errors='coerce')[mask].values,
        }))
    if not frames:
        return pd.DataFrame(columns=cols)
    return pd.concat(frames, ignore_index=True)
