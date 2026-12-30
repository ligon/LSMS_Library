"""GH #2279 design prototype and 8-wave empirical audit for Uganda people_last7days
hours and industry (2005-06 GSEC7/GSEC7B and 2009-10..2019-20 GSEC8).

Read-only, opt-in diagnostic and prototype mapper. Unimported by any Country,
Wave, or Uganda builder so zero Uganda cache hashes move prior to maintainer
Tier-C sign-off.

Design model: Malawi (``Malawi/_/malawi.py:_people_last7days_block``) and
Tanzania (``Tanzania/_/tanzania.py:people_last7days_for_wave``). Reuses
``uganda.PEOPLE_LAST7DAYS_SOURCES`` and ``uganda.people_last7days_for_wave``
for the GH #2183 person-level flags and ``working_age``.
"""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

WAVES: tuple[str, ...] = (
    '2005-06', '2009-10', '2010-11', '2011-12',
    '2013-14', '2015-16', '2018-19', '2019-20',
)

#: 2009-10..2019-20 GSEC8 Q22 (main) and Q41 (secondary) employment status
#: codes -> people_last7days activity-hour bucket.
#:   1: Working for someone else for pay -> wage
#:   2: An employer                      -> SB
#:   3: An own-account worker            -> SB
#:   4: Helping without pay in HH bus.   -> SB
#:   5: An apprentice                    -> None (outside wage/SB/farm flags)
#:   6: Working on HH farm / livestock   -> farm
#:  96: Other (2010-11 / 2011-12)        -> None
STATUS_TO_BUCKET: dict[int, str] = {
    1: 'wage',
    2: 'SB',
    3: 'SB',
    4: 'SB',
    6: 'farm',
}

#: 2005-06 GSEC7B h7bq2 wage employment status codes (4..7).
#: Codes 1 (employer), 2 (own account), 3 (unpaid family worker) do not
#: separate household farm from non-farm self-employment in 2005-06.
WAGE_STATUS_2005: frozenset[int] = frozenset({4, 5, 6, 7})

#: Valid coarse industry labels aligned with Malawi and Tanzania
#: (plus optional 'Utilities' / 'Other' depending on Tier-C ruling).
CANONICAL_INDUSTRIES: tuple[str, ...] = (
    'Agriculture', 'Fishing', 'Mining', 'Manufacturing', 'Construction', 'Services',
)

#: Complete 8-wave variable crosswalk for Uganda GSEC7/GSEC7B and GSEC8.
UGANDA_GSEC8_HOURS_INDUSTRY_SOURCES: dict[str, dict[str, Any]] = {
    '2005-06': {
        'activity_file': 'GSEC7.dta',
        'roster_file': 'GSEC2.dta',
        'gsec7b_file': 'GSEC7B.dta',
        'hhid': 'HHID',
        'pid': 'PID',
        'main_status': 'h7bq2',
        'sec_status': None,
        'main_hours_cols': tuple(f'hh7q{d}a' for d in range(10, 17)),
        'main_hours_kind': 'daily_all_activities_sum',
        'sec_hours_cols': (),
        'sec_hours_kind': None,
        'main_industry_col': 'h7bq4b',
        'main_industry_alt_col': None,
        'sec_industry_col': None,
        'sec_industry_alt_col': None,
        'isic_regime': 'rev31_3digit',
        'temp_absent_col': 'hh7q6',
    },
    '2009-10': {
        'activity_file': 'GSEC8.dta',
        'roster_file': 'GSEC2.dta',
        'gsec7b_file': None,
        'hhid': 'HHID',
        'pid': 'PID',
        'main_status': 'h8q22',
        'sec_status': 'h8q41',
        'main_hours_cols': tuple(f'h8q36{c}' for c in 'abcdefg'),
        'main_hours_kind': 'daily_main_sum',
        'sec_hours_cols': ('h8q43',),
        'sec_hours_kind': 'weekly_second_scalar',
        'main_industry_col': 'h8q20b',
        'main_industry_alt_col': None,
        'sec_industry_col': 'h8q39b',
        'sec_industry_alt_col': None,
        'isic_regime': 'rev31_3digit',
        'temp_absent_col': 'h8q15',
    },
    '2010-11': {
        'activity_file': 'GSEC8.dta',
        'roster_file': 'GSEC2.dta',
        'gsec7b_file': None,
        'hhid': 'HHID',
        'pid': 'PID',
        'main_status': 'h8q22',
        'sec_status': 'h8q41',
        'main_hours_cols': tuple(f'h8q36{c}' for c in 'abcdefg'),
        'main_hours_kind': 'daily_main_sum',
        'sec_hours_cols': ('h8q43',),
        'sec_hours_kind': 'weekly_second_scalar',
        'main_industry_col': 'h8q20b',
        'main_industry_alt_col': 'h8q20a',
        'sec_industry_col': 'h8q39b',
        'sec_industry_alt_col': 'h8q39a',
        'isic_regime': 'rev31_section',
        'isic_alt_regime': 'rev31_3digit',
        'temp_absent_col': 'h8q15',
    },
    '2011-12': {
        'activity_file': 'GSEC8.dta',
        'roster_file': 'GSEC2.dta',
        'gsec7b_file': None,
        'hhid': 'HHID',
        'pid': 'PID',
        'main_status': 'h8q22',
        'sec_status': 'h8q41',
        'main_hours_cols': tuple(f'h8q36{c}' for c in 'abcdefg'),
        'main_hours_kind': 'daily_main_sum',
        'sec_hours_cols': ('h8q43',),
        'sec_hours_kind': 'weekly_second_scalar',
        'main_industry_col': 'h8q20b',
        'main_industry_alt_col': 'h8q20a',
        'sec_industry_col': 'h8q39b',
        'sec_industry_alt_col': 'h8q39a',
        'isic_regime': 'rev31_section',
        'isic_alt_regime': 'rev31_3digit',
        'temp_absent_col': 'h8q15',
    },
    '2013-14': {
        'activity_file': 'GSEC8_1.dta',
        'roster_file': 'GSEC2.dta',
        'gsec7b_file': None,
        'hhid': 'HHID',
        'pid': 'PID',
        'main_status': 'h8q22',
        'sec_status': 'h8q41',
        'main_hours_cols': tuple(f'h8q36{c}' for c in 'abcdefg'),
        'main_hours_kind': 'daily_main_sum',
        'sec_hours_cols': ('h8q43',),
        'sec_hours_kind': 'weekly_second_scalar',
        'main_industry_col': 'h8q20B',
        'main_industry_alt_col': None,
        'sec_industry_col': 'h8q39B',
        'sec_industry_alt_col': None,
        'isic_regime': 'rev4_4digit',
        'temp_absent_col': 'h8q15',
    },
    '2015-16': {
        'activity_file': 'gsec8.dta',
        'roster_file': 'gsec2.dta',
        'gsec7b_file': None,
        'hhid': 'hhid',
        'pid': 'pid',
        'main_status': 'h8q22',
        'sec_status': 'h8q41',
        'main_hours_cols': tuple(f'h8q36{c}' for c in 'abcdefg'),
        'main_hours_kind': 'daily_main_sum',
        'sec_hours_cols': ('h8q43',),
        'sec_hours_kind': 'weekly_second_scalar',
        'main_industry_col': 'h8q20B',
        'main_industry_alt_col': None,
        'sec_industry_col': 'h8q39B',
        'sec_industry_alt_col': None,
        'isic_regime': 'rev4_4digit',
        'temp_absent_col': 'h8q15',
    },
    '2018-19': {
        'activity_file': 'GSEC8.dta',
        'roster_file': 'GSEC2.dta',
        'gsec7b_file': None,
        'hhid': 'hhid',
        'pid': 'PID',
        'main_status': 's8q22',
        'sec_status': 's8q41',
        'main_hours_cols': tuple(f's8q36{c}' for c in 'abcdefg'),
        'main_hours_kind': 'daily_main_sum',
        'sec_hours_cols': tuple(f's8q43{c}' for c in 'abcdefg'),
        'sec_hours_kind': 'daily_other_jobs_sum',
        'main_industry_col': 'h8q20b_twoDigit',
        'main_industry_alt_col': None,
        'sec_industry_col': 'h8q39b_twoDigit',
        'sec_industry_alt_col': None,
        'isic_regime': 'rev4_2digit',
        'temp_absent_col': 's8q15',
    },
    '2019-20': {
        'activity_file': 'HH/gsec8.dta',
        'roster_file': 'HH/gsec2.dta',
        'gsec7b_file': None,
        'hhid': 'hhid',
        'pid': 'pid',
        'main_status': 's8q22',
        'sec_status': 's8q41',
        'main_hours_cols': tuple(f's8q36{c}' for c in 'abcdefg'),
        'main_hours_kind': 'daily_main_sum',
        'sec_hours_cols': tuple(f's8q43{c}' for c in 'abcdefg'),
        'sec_hours_kind': 'daily_other_jobs_sum',
        'main_industry_col': 'h8q20b_twoDigit',
        'main_industry_alt_col': None,
        'sec_industry_col': 'h8q39b_twoDigit',
        'sec_industry_alt_col': None,
        'isic_regime': 'rev4_2digit',
        'temp_absent_col': 's8q15',
    },
}


def harmonize_uganda_isic(
    series: pd.Series,
    *,
    regime: str,
    utilities: str = 'Manufacturing',
    unknown: str = 'na',
) -> pd.Series:
    """Map numeric Uganda ISIC codes onto the Malawi/Tanzania coarse taxonomy.

    Parameters
    ----------
    series : pd.Series
        Numeric industry code column.
    regime : {'rev31_3digit', 'rev31_section', 'rev4_4digit', 'rev4_2digit'}
        Wave coding scheme:
        - ``rev31_3digit`` (2005-06 h7bq4b, 2009-10 h8q20b/39b, 2010-12 h8q20a/39a):
          3-digit ISIC Rev 3.1 integer with leading zero dropped (``11``=011,
          ``50``=050, ``401``=401, ``451``=451, ``990``=990). Division = ``code // 10``.
        - ``rev31_section`` (2010-11, 2011-12 h8q20b/39b, ``df_HHANNEXA``):
          1..17 ISIC Rev 3.1 section ordinal (1 Ag, 2 Fishing, 3 Mining,
          4 Manufacturing, 5 Utilities, 6 Construction, 7..17 Services).
        - ``rev4_4digit`` (2013-14, 2015-16 h8q20B/39B):
          4-digit ISIC Rev 4 integer with leading zero dropped (``111``=0111,
          ``311``=0311, ``3510``=3510, ``4100``=4100, ``9900``=9900). Division = ``code // 100``.
        - ``rev4_2digit`` (2018-19, 2019-20 h8q20b_twoDigit / h8q39b_twoDigit):
          2-digit ISIC Rev 4 division (1..99).
    utilities : {'Manufacturing', 'Services', 'Utilities'}, default 'Manufacturing'
        Destination for Electricity/Gas/Water/Waste (Rev 3.1 div 40-41 / sec 5;
        Rev 4 div 35-39). ``'Manufacturing'`` matches Malawi (31-42) and
        Tanzania (10-37) without Tanzania's 38-39 gap.
    unknown : {'na', 'Other'}, default 'na'
        Output for non-missing codes outside valid ISIC ranges (e.g. truncated
        codes 1, 2, 45, 71, 93, 433, 442 in 2005-06 / 2009-10).
    """
    if utilities not in ('Manufacturing', 'Services', 'Utilities'):
        raise ValueError(f'Unsupported utilities target: {utilities!r}')
    if unknown not in ('na', 'Other'):
        raise ValueError(f'Unsupported unknown target: {unknown!r}')
    if regime not in ('rev31_3digit', 'rev31_section', 'rev4_4digit', 'rev4_2digit'):
        raise ValueError(f'Unsupported ISIC regime: {regime!r}')

    fallback = pd.NA if unknown == 'na' else 'Other'

    def _classify_one(raw: Any) -> Any:
        if pd.isna(raw):
            return pd.NA
        if isinstance(raw, str):
            stripped = raw.strip()
            if not stripped:
                return pd.NA
            try:
                val = float(stripped)
            except ValueError:
                # Non-numeric sentinel codes such as 2013-14/2015-16 Y9998 / Z9999.
                return fallback
        else:
            try:
                val = float(raw)
            except (TypeError, ValueError):
                return fallback
        if np.isnan(val) or val != int(val):
            return fallback
        c = int(val)
        if regime == 'rev31_section':
            if c == 1:
                return 'Agriculture'
            if c == 2:
                return 'Fishing'
            if c == 3:
                return 'Mining'
            if c == 4:
                return 'Manufacturing'
            if c == 5:
                return utilities
            if c == 6:
                return 'Construction'
            if 7 <= c <= 17:
                return 'Services'
            return fallback

        if regime == 'rev31_3digit':
            if c < 10 or c > 998:
                return fallback
            div = c // 10
            if div in (1, 2):
                return 'Agriculture'
            if div == 5:
                return 'Fishing'
            if 10 <= div <= 14:
                return 'Mining'
            if 15 <= div <= 37:
                return 'Manufacturing'
            if div in (40, 41):
                return utilities
            if div == 45:
                return 'Construction'
            if 50 <= div <= 99:
                return 'Services'
            return fallback

        # ISIC Rev 4 (4-digit or 2-digit)
        if regime == 'rev4_4digit':
            if c < 100 or c > 9998:
                return fallback
            div = c // 100
        else:
            if c < 1 or c > 99:
                return fallback
            div = c

        if div in (1, 2):
            return 'Agriculture'
        if div == 3:
            return 'Fishing'
        if 5 <= div <= 9:
            return 'Mining'
        if 10 <= div <= 33:
            return 'Manufacturing'
        if 35 <= div <= 39:
            return utilities
        if 41 <= div <= 43:
            return 'Construction'
        if 45 <= div <= 99:
            return 'Services'
        return fallback

    return pd.Series([_classify_one(v) for v in series], index=series.index, dtype='string')


def _sum_hours(frame: pd.DataFrame, cols: tuple[str, ...]) -> pd.Series:
    """Sum numeric hour columns with ``min_count=1`` (all-blank -> NA)."""
    if not cols:
        return pd.Series(pd.NA, index=frame.index, dtype='Float64')
    sub = frame.loc[:, list(cols)].apply(pd.to_numeric, errors='coerce')
    return sub.sum(axis=1, min_count=1).astype('Float64')


def _prepare_gsec7b_2005(gsec7b: pd.DataFrame) -> pd.DataFrame:
    """Deduplicate 2005-06 GSEC7B on formatted ``(HHID, PID)``.

    The released 2005-06 GSEC7B holds one repeated ``(HHID, PID)`` where one
    copy is blank and the other holds valid ``h7bq2``/``h7bq4b``. Blank copies
    are dropped; genuinely conflicting non-null duplicates raise ``ValueError``.
    """
    d = gsec7b.copy()
    d['_i'] = d['HHID'].map(format_id)
    d['_pid'] = d['PID'].map(format_id)
    d['_status'] = pd.to_numeric(d['h7bq2'], errors='coerce')
    d['_ind'] = pd.to_numeric(d['h7bq4b'], errors='coerce')
    d['_has_data'] = d['_status'].notna() | d['_ind'].notna()

    dup_mask = d.duplicated(['_i', '_pid'], keep=False)
    if dup_mask.any():
        for key, grp in d.loc[dup_mask].groupby(['_i', '_pid']):
            non_blank = grp.loc[grp['_has_data']]
            if len(non_blank) > 1:
                st_u = non_blank['_status'].dropna().unique()
                ind_u = non_blank['_ind'].dropna().unique()
                if len(st_u) > 1 or len(ind_u) > 1:
                    raise ValueError(
                        f'2005-06 GSEC7B has conflicting duplicate person key {key}'
                    )
    d = d.sort_values('_has_data', ascending=False).drop_duplicates(['_i', '_pid'], keep='first')
    return d.loc[:, ['_i', '_pid', '_status', '_ind']]


def _resolve_industry_column(
    frame: pd.DataFrame,
    *,
    primary_col: str,
    primary_regime: str,
    alt_col: str | None,
    alt_regime: str | None,
    combine_2010_12: str,
    utilities: str,
    unknown: str,
) -> pd.Series:
    prim = harmonize_uganda_isic(
        frame[primary_col], regime=primary_regime, utilities=utilities, unknown=unknown
    )
    if alt_col is None or alt_col not in frame.columns or alt_regime is None:
        return prim
    if combine_2010_12 == 'section_only':
        return prim
    alt = harmonize_uganda_isic(
        frame[alt_col], regime=alt_regime, utilities=utilities, unknown=unknown
    )
    if combine_2010_12 == '3digit_only':
        return alt
    if combine_2010_12 == 'section_with_3digit_fallback':
        return prim.where(prim.notna(), alt)
    raise ValueError(f'Unsupported combine_2010_12 mode: {combine_2010_12!r}')


def map_uganda_hours_and_industry(
    wave: str,
    activity: pd.DataFrame,
    roster: pd.DataFrame,
    *,
    gsec7b: pd.DataFrame | None = None,
    routing: str = 'status',
    nonworker_hours: str = 'na',
    mode_2005: str = 'na',
    utilities: str = 'Manufacturing',
    unknown_industry: str = 'na',
    combine_2010_12_industry: str = 'section_with_3digit_fallback',
) -> pd.DataFrame:
    """Prototype mapper adding hours and industry onto GH #2183 flags.

    Parameters
    ----------
    wave : str
        One of ``WAVES`` (``'2005-06'`` .. ``'2019-20'``).
    activity, roster : pd.DataFrame
        Raw activity module (GSEC7 / GSEC8 / GSEC8_1 / gsec8) and GSEC2 read
        with ``convert_categoricals=False``.
    gsec7b : pd.DataFrame, optional
        Raw 2005-06 GSEC7B (supplies main employment status ``h7bq2`` and
        industry ``h7bq4b`` for 2005-06). Ignored for 2009-10..2019-20.
    routing : {'status', 'status_ag_disambig'}, default 'status'
        How 2009-10..2019-20 main/secondary job statuses map to buckets:
        - ``'status'``: pure ``STATUS_TO_BUCKET`` (1->wage, 2/3/4->SB, 6->farm,
          5/96->unbucketed).
        - ``'status_ag_disambig'``: additionally routes ``q22/q41 in {2,3,4}``
          with Agriculture/Fishing industry AND ``farm_work==True & SOB_work==False``
          to ``farm`` (corrects paper-wave own-account farmer mis-coding).
    nonworker_hours : {'na', 'gate_zero'}, default 'na'
        - ``'na'``: serve recorded job hours only; unrouted buckets stay ``NA``.
        - ``'gate_zero'``: fill ``0.0`` where the matching ``*_work`` flag is
          explicitly ``False`` and no recorded hours landed in that bucket
          (Tanzania gate-zero style, would require a registered derivation).
    mode_2005 : {'na', 'single_activity'}, default 'na'
        - ``'na'`` (Option 1, conservative): leave ``farm_hrs``, ``SB_hrs``,
          ``wage_hrs`` all ``NA`` in 2005-06.
        - ``'single_activity'`` (Option 2): attribute ``sum(hh7q10a..hh7q16a)``
          ONLY when exactly one of ``{farm_work, SOB_work, wage_work}`` is True;
          multi-activity workers stay ``NA``.
    """
    if wave not in UGANDA_GSEC8_HOURS_INDUSTRY_SOURCES:
        raise ValueError(f'Unknown Uganda wave: {wave!r}')
    if routing not in ('status', 'status_ag_disambig'):
        raise ValueError(f'Unsupported routing: {routing!r}')
    if nonworker_hours not in ('na', 'gate_zero'):
        raise ValueError(f'Unsupported nonworker_hours: {nonworker_hours!r}')
    if mode_2005 not in ('na', 'single_activity'):
        raise ValueError(f'Unsupported mode_2005: {mode_2005!r}')

    spec = UGANDA_GSEC8_HOURS_INDUSTRY_SOURCES[wave]
    act = activity.reset_index(drop=True)
    base = ug.people_last7days_for_wave(wave, act, roster)
    idx = base.index

    farm_hrs = pd.Series(pd.NA, index=act.index, dtype='Float64')
    sb_hrs = pd.Series(pd.NA, index=act.index, dtype='Float64')
    wage_hrs = pd.Series(pd.NA, index=act.index, dtype='Float64')
    industry = pd.Series(pd.NA, index=act.index, dtype='string')
    wage_industry = pd.Series(pd.NA, index=act.index, dtype='string')

    wf = base['wage_work'].reset_index(drop=True)
    sf = base['SOB_work'].reset_index(drop=True)
    ff = base['farm_work'].reset_index(drop=True)

    if wave == '2005-06':
        total_7d = _sum_hours(act, spec['main_hours_cols'])
        n_true = (
            wf.fillna(False).astype(int)
            + sf.fillna(False).astype(int)
            + ff.fillna(False).astype(int)
        )
        if mode_2005 == 'single_activity':
            farm_hrs = total_7d.where((n_true == 1) & ff.eq(True).fillna(False))
            sb_hrs = total_7d.where((n_true == 1) & sf.eq(True).fillna(False))
            wage_hrs = total_7d.where((n_true == 1) & wf.eq(True).fillna(False))

        if gsec7b is not None:
            g7b = _prepare_gsec7b_2005(gsec7b)
            keys = pd.DataFrame({
                '_i': act[spec['hhid']].map(format_id),
                '_pid': act[spec['pid']].map(format_id),
            })
            merged = keys.merge(g7b, on=['_i', '_pid'], how='left')
            industry = harmonize_uganda_isic(
                merged['_ind'],
                regime=spec['isic_regime'],
                utilities=utilities,
                unknown=unknown_industry,
            )
            is_wage_main = merged['_status'].isin(WAGE_STATUS_2005)
            wage_industry = industry.where(is_wage_main, pd.NA)
    else:
        main_h = _sum_hours(act, spec['main_hours_cols'])
        sec_h = _sum_hours(act, spec['sec_hours_cols'])

        q22 = pd.to_numeric(act[spec['main_status']], errors='coerce')
        q41 = pd.to_numeric(act[spec['sec_status']], errors='coerce')

        main_ind = _resolve_industry_column(
            act,
            primary_col=spec['main_industry_col'],
            primary_regime=spec['isic_regime'],
            alt_col=spec.get('main_industry_alt_col'),
            alt_regime=spec.get('isic_alt_regime'),
            combine_2010_12=combine_2010_12_industry,
            utilities=utilities,
            unknown=unknown_industry,
        )
        sec_ind = _resolve_industry_column(
            act,
            primary_col=spec['sec_industry_col'],
            primary_regime=spec['isic_regime'],
            alt_col=spec.get('sec_industry_alt_col'),
            alt_regime=spec.get('isic_alt_regime'),
            combine_2010_12=combine_2010_12_industry,
            utilities=utilities,
            unknown=unknown_industry,
        )

        b1 = q22.map(STATUS_TO_BUCKET)
        b2 = q41.map(STATUS_TO_BUCKET)

        if routing == 'status_ag_disambig':
            ag_farm_only = ff.eq(True).fillna(False) & sf.eq(False).fillna(False)
            re1 = q22.isin([2, 3, 4]) & main_ind.isin(['Agriculture', 'Fishing']) & ag_farm_only
            re2 = q41.isin([2, 3, 4]) & sec_ind.isin(['Agriculture', 'Fishing']) & ag_farm_only
            b1 = b1.mask(re1, 'farm')
            b2 = b2.mask(re2, 'farm')

        def _combine_bucket(bucket: str) -> pd.Series:
            h1 = main_h.where(b1.eq(bucket))
            h2 = sec_h.where(b2.eq(bucket))
            both_na = h1.isna() & h2.isna()
            total = h1.fillna(0.0) + h2.fillna(0.0)
            return total.mask(both_na, pd.NA).astype('Float64')

        farm_hrs = _combine_bucket('farm')
        sb_hrs = _combine_bucket('SB')
        wage_hrs = _combine_bucket('wage')

        industry = main_ind
        # Malawi/Tanzania wage_industry parity with secondary-job fallback:
        # main job if main status is paid employee (q22 == 1), else secondary
        # job if secondary status is paid employee (q41 == 1).
        main_wage_ind = main_ind.where(q22.eq(1), pd.NA)
        sec_wage_ind = sec_ind.where(q41.eq(1), pd.NA)
        wage_industry = main_wage_ind.where(main_wage_ind.notna(), sec_wage_ind)

    if nonworker_hours == 'gate_zero':
        farm_hrs = farm_hrs.mask(farm_hrs.isna() & ff.eq(False).fillna(False), 0.0)
        sb_hrs = sb_hrs.mask(sb_hrs.isna() & sf.eq(False).fillna(False), 0.0)
        wage_hrs = wage_hrs.mask(wage_hrs.isna() & wf.eq(False).fillna(False), 0.0)

    out = base.copy()
    out['farm_hrs'] = farm_hrs.array
    out['SB_hrs'] = sb_hrs.array
    out['wage_hrs'] = wage_hrs.array
    out['industry'] = industry.array
    out['wage_industry'] = wage_industry.array
    out.index = idx
    return out


def _hours_outlier_counts(series: pd.Series, daily_df: pd.DataFrame | None = None) -> dict[str, Any]:
    v = pd.to_numeric(series, errors='coerce')
    out: dict[str, Any] = {
        'nn': int(v.notna().sum()),
        'pos': int((v > 0).sum()),
        'zero': int((v == 0).sum()),
        'gt_112': int((v > 112).sum()),
        'gt_168': int((v > 168).sum()),
        'eq_99': int((v == 99).sum()),
        'eq_999': int((v == 999).sum()),
        'max': float(v.max()) if v.notna().any() else None,
        'median_pos': float(v[v > 0].median()) if (v > 0).any() else None,
    }
    if daily_df is not None:
        nd = daily_df.notna().sum(axis=1)
        out['days_all7'] = int((nd == 7).sum())
        out['days_partial'] = int(((nd > 0) & (nd < 7)).sum())
        out['any_day_gt24'] = int((daily_df > 24).any(axis=1).sum())
        out['any_day_99'] = int((daily_df == 99).any(axis=1).sum())
        out['any_day_999'] = int((daily_df == 999).any(axis=1).sum())
    return out


def audit_wave(
    wave: str,
    activity: pd.DataFrame,
    roster: pd.DataFrame,
    *,
    gsec7b: pd.DataFrame | None = None,
    routing: str = 'status',
    utilities: str = 'Manufacturing',
) -> dict[str, Any]:
    """Compute complete empirical diagnostic summary for one Uganda wave."""
    spec = UGANDA_GSEC8_HOURS_INDUSTRY_SOURCES[wave]
    act = activity.reset_index(drop=True)
    mapped = map_uganda_hours_and_industry(
        wave,
        act,
        roster,
        gsec7b=gsec7b,
        routing=routing,
        nonworker_hours='na',
        mode_2005='single_activity' if wave == '2005-06' else 'na',
        utilities=utilities,
        unknown_industry='na',
    ).reset_index(drop=True)

    wf = mapped['wage_work']
    sf = mapped['SOB_work']
    ff = mapped['farm_work']
    n_true = (
        wf.fillna(False).astype(int)
        + sf.fillna(False).astype(int)
        + ff.fillna(False).astype(int)
    )

    main_daily = act.loc[:, list(spec['main_hours_cols'])].apply(pd.to_numeric, errors='coerce')
    main_tot = main_daily.sum(axis=1, min_count=1)

    res: dict[str, Any] = {
        'wave': wave,
        'rows': len(act),
        'flag_counts': {int(k): int(v) for k, v in n_true.value_counts().sort_index().items()},
        'three_activity_workers': int((n_true == 3).sum()),
        'main_hours': _hours_outlier_counts(main_tot, main_daily),
        'industry_nn': int(mapped['industry'].notna().sum()),
        'wage_industry_nn': int(mapped['wage_industry'].notna().sum()),
        'industry_dist': {
            str(k): int(v) for k, v in mapped['industry'].value_counts(dropna=True).items()
        },
        'wage_industry_dist': {
            str(k): int(v) for k, v in mapped['wage_industry'].value_counts(dropna=True).items()
        },
    }

    if wave == '2005-06':
        opt2: dict[str, dict[str, Any]] = {}
        for label, mask in (
            ('0_flags', n_true == 0),
            ('1_only_farm', (n_true == 1) & ff.eq(True).fillna(False)),
            ('1_only_SB', (n_true == 1) & sf.eq(True).fillna(False)),
            ('1_only_wage', (n_true == 1) & wf.eq(True).fillna(False)),
            ('2_farm_SB', (n_true == 2) & ff.eq(True).fillna(False) & sf.eq(True).fillna(False)),
            ('2_farm_wage', (n_true == 2) & ff.eq(True).fillna(False) & wf.eq(True).fillna(False)),
            ('2_SB_wage', (n_true == 2) & sf.eq(True).fillna(False) & wf.eq(True).fillna(False)),
            ('3_all', n_true == 3),
        ):
            sub_h = main_tot.loc[mask]
            opt2[label] = {
                'n': int(mask.sum()),
                'hrs_nn': int(sub_h.notna().sum()),
                'hrs_pos': int((sub_h > 0).sum()),
                'median_pos': float(sub_h[sub_h > 0].median()) if (sub_h > 0).any() else None,
            }
        res['single_vs_multi_2005'] = opt2
        res['single_activity_total'] = int((n_true == 1).sum())
        res['multi_activity_total'] = int((n_true >= 2).sum())
    else:
        sec_cols = spec['sec_hours_cols']
        sec_daily = (
            act.loc[:, list(sec_cols)].apply(pd.to_numeric, errors='coerce')
            if len(sec_cols) > 1
            else None
        )
        sec_tot = _sum_hours(act, sec_cols)
        comb = (main_tot.fillna(0.0) + sec_tot.fillna(0.0)).where(
            main_tot.notna() | sec_tot.notna()
        )
        res['sec_hours'] = _hours_outlier_counts(sec_tot, sec_daily)
        res['combined_hours'] = _hours_outlier_counts(comb)

        q22 = pd.to_numeric(act[spec['main_status']], errors='coerce')
        q41 = pd.to_numeric(act[spec['sec_status']], errors='coerce')
        b1 = q22.map(STATUS_TO_BUCKET)
        b2 = q41.map(STATUS_TO_BUCKET)
        res['same_bucket_secondary'] = int((b1.notna() & b2.notna() & (b1 == b2)).sum())
        res['diff_bucket_secondary'] = int((b1.notna() & b2.notna() & (b1 != b2)).sum())
        res['apprentice_main'] = int(q22.eq(5).sum())
        res['apprentice_sec'] = int(q41.eq(5).sum())
        res['other_status_main'] = int(q22.eq(96).sum())
        res['other_status_sec'] = int(q41.eq(96).sum())

        main_ind = _resolve_industry_column(
            act,
            primary_col=spec['main_industry_col'],
            primary_regime=spec['isic_regime'],
            alt_col=spec.get('main_industry_alt_col'),
            alt_regime=spec.get('isic_alt_regime'),
            combine_2010_12='section_with_3digit_fallback',
            utilities=utilities,
            unknown='na',
        )
        sec_ind = _resolve_industry_column(
            act,
            primary_col=spec['sec_industry_col'],
            primary_regime=spec['isic_regime'],
            alt_col=spec.get('sec_industry_alt_col'),
            alt_regime=spec.get('isic_alt_regime'),
            combine_2010_12='section_with_3digit_fallback',
            utilities=utilities,
            unknown='na',
        )
        res['wage_industry_from_main'] = int((q22.eq(1) & main_ind.notna()).sum())
        res['wage_industry_from_sec_fallback'] = int(
            (~q22.eq(1) & q41.eq(1) & sec_ind.notna()).sum()
        )

        reconcile: dict[str, dict[str, Any]] = {}
        for bk, fl, hcol in (
            ('farm', ff, 'farm_hrs'),
            ('SB', sf, 'SB_hrs'),
            ('wage', wf, 'wage_hrs'),
        ):
            f_true = fl.eq(True).fillna(False)
            f_false = fl.eq(False).fillna(False)
            hb = mapped[hcol]
            reconcile[bk] = {
                'flag_true': int(f_true.sum()),
                'flag_true_hrs_pos': int((f_true & (hb > 0).fillna(False)).sum()),
                'flag_true_hrs_zero': int((f_true & (hb == 0).fillna(False)).sum()),
                'flag_true_hrs_na': int((f_true & hb.isna()).sum()),
                'flag_false_hrs_pos': int((f_false & (hb > 0).fillna(False)).sum()),
                'flag_false_hrs_zero': int((f_false & (hb == 0).fillna(False)).sum()),
                'bucket_hrs_gt_112': int((hb > 112).fillna(False).sum()),
                'bucket_hrs_gt_168': int((hb > 168).fillna(False).sum()),
                'median_pos_hrs': float(hb[hb > 0].median()) if (hb > 0).any() else None,
            }
        res['flag_reconciliation'] = reconcile

    return res


def load_held_wave_inputs(wave: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame | None]:
    """Load raw activity, roster, and (for 2005-06) GSEC7B via sanctioned IO."""
    spec = UGANDA_GSEC8_HOURS_INDUSTRY_SOURCES[wave]
    root = countries_root() / 'Uganda' / wave / 'Data'
    act = get_dataframe(str(root / spec['activity_file']), convert_categoricals=False)
    ros = get_dataframe(str(root / spec['roster_file']), convert_categoricals=False)
    g7b = (
        get_dataframe(str(root / spec['gsec7b_file']), convert_categoricals=False)
        if spec['gsec7b_file']
        else None
    )
    return act, ros, g7b


def audit_all_waves(
    *,
    waves: tuple[str, ...] = WAVES,
    routing: str = 'status',
    utilities: str = 'Manufacturing',
) -> dict[str, dict[str, Any]]:
    """Run ``audit_wave`` across all held Uganda waves."""
    results: dict[str, dict[str, Any]] = {}
    for wave in waves:
        act, ros, g7b = load_held_wave_inputs(wave)
        results[wave] = audit_wave(
            wave, act, ros, gsec7b=g7b, routing=routing, utilities=utilities
        )
    return results
