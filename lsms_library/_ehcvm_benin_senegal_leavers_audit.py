"""GH #1565 audit and #1908 ``Departed`` simulation for Benin & Senegal 2021-22.

No library module or country script imports this file.  It was written before the
2026-12-31 ruling on #1565, which adopts the #1908 form in both countries; the
simulation does not implement that ruling.

Measured on the held files:
- **Benin 2021-22** (``s01_me_ben2021.dta``, 48,798 rows across 8,032 HHs):
  6,138 explicit panel leavers (``s01q00aa == 'non'``, 2,860 HHs), 0 blank
  preload ghosts, 0 live demographics or ``s01q12`` answers on leavers, and
  6,137 / 6,138 (99.98%) coded departure reasons in ``s01q00b`` across 14
  labels (1 leaver has ``s01q00b`` NA).
- **Senegal 2021-22** (``s01_me_sen2021.dta``, 78,732 rows across 7,120 HHs):
  Contrary to the GH #813 / ``Senegal/_/CONTENTS.org`` "CAPI preload ghost
  rows" diagnosis, **0 of the 15,202 non-``ehcvm_individu`` rows are blank
  preload ghost slots**.  All 15,202 (4,610 HHs) are explicitly answered panel
  leavers (``s01q00aa == 'non'``) carrying a coded ``s01q00b`` departure reason
  on **15,202 / 15,202 (100.00%)** across 15 labels (Burkina/Benin's 14 plus
  code 15 ``Déménagement``) and ``s01q00c`` on 15,202 / 15,202.  Moreover, 1
  of the 15,202 leavers carries a live ``s01q02`` (``Autres Parents du
  CM/Conjoint``) and currently leaks past Senegal's ``dropna(subset=['Sex',
  'Age', 'Relationship'], how='all')`` filter into the served 63,531-row
  2021-22 roster (vs 63,530 in ``ehcvm_individu_sen2021.dta``).
- **#1908 adoption simulation**: serving ``Departed`` (canonical optional
  ``boolean``), ``DepartureReason`` (country optional ``string``), and
  ``MonthsSpent = NA`` on departed rows leaves ``household_characteristics()``
  (``roster_to_characteristics``) exactly equal in both countries.

Ledger: ``.coder/ledger/1565-ehcvm-benin-senegal-leavers.md``.
"""
from __future__ import annotations

import functools
import json
import warnings
from collections.abc import Callable

import numpy as np
import pandas as pd

from . import country as _country_mod
from . import local_tools as tools
from .country import Country
from .paths import countries_root
from .transformations import roster_to_characteristics


#: Valid lowercase answers to ``s01q00aa`` ("is [NAME] still a member of this household?").
STILL_MEMBER_MAP: dict[str, bool] = {'oui': True, 'non': False}

#: Live Section-1 demographic columns checked for non-null values.
LIVE_DEMOGRAPHIC_COLS: tuple[str, ...] = (
    's01q01', 's01q02', 's01q03a', 's01q03b', 's01q03c', 's01q04a',
)

#: Live Section-1 columns audited on departed rows.
LEAVER_AUDIT_COLS: tuple[str, ...] = (
    's01q01', 's01q02', 's01q03a', 's01q03b', 's01q03c', 's01q04a',
    's01q07', 's01q12', 's01q13', 's01q00b', 's01q00c', 's01q00b_autre',
)

#: Preload columns shipped by Senegal 2021-22 ``s01`` (absent in Benin 2021-22).
PRELOAD_COLS: tuple[str, ...] = (
    's01qpreload_pid', 's01qpreload_sex', 's01qpreload_age', 's01qpreload_relation',
)

#: Held 2021-22 source file specification per country.
COUNTRY_SPECS: dict[str, dict[str, str]] = {
    'Benin': {
        'wave': '2021-22',
        'prior_wave': '2018-19',
        's01': 's01_me_ben2021.dta',
        's00': 's00_me_ben2021.dta',
        'individu': 'ehcvm_individu_ben2021.dta',
        's04a': 's04a_me_ben2021.dta',
    },
    'Senegal': {
        'wave': '2021-22',
        'prior_wave': '2018-19',
        's01': 's01_me_sen2021.dta',
        's00': 's00_me_sen2021.dta',
        'individu': 'ehcvm_individu_sen2021.dta',
        's04a': 's04a_me_sen2021.dta',
    },
}


def _non_empty_mask(series: pd.Series) -> pd.Series:
    """Boolean mask that is True for non-NA, non-whitespace-only entries."""
    if pd.api.types.is_string_dtype(series) or series.dtype == object or isinstance(series.dtype, pd.CategoricalDtype):
        s = series.astype('string').str.strip()
        return s.notna() & s.ne('')
    return series.notna()


def _format_benin_2021_raw_id(grappe, menage) -> str:
    """Native Benin 2021-22 household id before ``id_walk`` (``E2_<grappe><menage:03d>``)."""
    return 'E2_' + tools.format_id(grappe) + tools.format_id(menage, zeropadding=3)


def _format_senegal_2021_raw_id(grappe, menage) -> str:
    """Native Senegal 2021-22 household id before ``id_walk`` (``<grappe>0<menage:02d>``)."""
    return tools.format_id(grappe) + '0' + tools.format_id(menage, zeropadding=2)


def _raw_id_formatter(country: str) -> Callable:
    if country == 'Benin':
        return _format_benin_2021_raw_id
    if country == 'Senegal':
        return _format_senegal_2021_raw_id
    raise ValueError(f'Unsupported country for EHCVM 2021-22 leaver audit: {country!r}')


def _senegal_relationship_formatter(value):
    """Mirror ``Senegal/2021-22/_/mapping.py:Relationship`` without importing it."""
    if pd.isna(value):
        return pd.NA
    return str(value).title()


def departed_members_1908(
    still_member: pd.Series,
    reason: pd.Series,
    months: pd.Series,
    *,
    country: str = '<synthetic>',
) -> tuple[pd.Series, pd.Series]:
    """Apply the GH #1565 / #1908 ``Departed`` + ``DepartureReason`` contract.

    Mirrors ``Burkina_Faso/2021-22/_/mapping.py:departed_members``:

    * ``Departed`` (nullable ``boolean``) is ``True`` where ``s01q00aa`` is
      ``'non'`` (case/whitespace-insensitive) and ``False`` on every other row
      of the wave, including unasked rows (new members).
    * ``DepartureReason`` (nullable ``string``) is the stripped ``s01q00b``
      label on departed rows (``pd.NA`` if blank/missing, e.g. Benin's 1
      unanswered reason) and ``pd.NA`` on non-departed rows.
    * Refuses (``ValueError``):
      1. any unknown non-NA ``s01q00aa`` answer;
      2. any non-empty ``s01q00b`` departure reason on a non-departed row;
      3. any non-NA ``MonthsSpent`` / ``s01q12`` answer on a departed row
         (withholding a recorded answer requires a registered derivation key).
    """
    still = pd.Series(still_member).astype('string').str.strip().str.lower()
    still = still.mask(still.eq(''))
    unknown = sorted(set(still.dropna()) - set(STILL_MEMBER_MAP))
    if unknown:
        raise ValueError(f'{country} 2021-22 s01q00aa: unknown answers {unknown}')

    gone = ~still.map(STILL_MEMBER_MAP).fillna(True).astype(bool).to_numpy()

    reason_s = pd.Series(
        np.asarray(reason, dtype=object),
        index=still.index,
        dtype='string',
    ).str.strip()
    reason_s = reason_s.mask(reason_s.eq(''))

    stray = int((reason_s.notna().to_numpy() & ~gone).sum())
    if stray:
        raise ValueError(
            f'{country} 2021-22 s01q00b: departure reason on {stray} '
            'row(s) that s01q00aa does not record as having left'
        )

    months_arr = np.asarray(months, dtype=object)
    answered = int((pd.notna(months_arr) & gone).sum())
    if answered:
        raise ValueError(
            f'{country} 2021-22: {answered} leaver(s) carry an s01q12 / '
            'MonthsSpent answer; withholding it requires a registered derivation key'
        )

    return (
        pd.Series(gone, index=still.index, dtype='boolean', name='Departed'),
        reason_s.where(gone).rename('DepartureReason'),
    )


def classify_s01_rows(
    s01_labelled: pd.DataFrame,
    *,
    s00_labelled: pd.DataFrame | None = None,
    ind_labelled: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Classify every row of an EHCVM-2 ``s01`` roster frame into mutually exclusive strata.

    Separates:
    - ``uninterviewed_household_row``: household absent from ``s00`` (when provided)
    - ``explicit_leaver_coded_reason``: ``s01q00aa == 'non'`` with non-empty ``s01q00b``
    - ``explicit_leaver_missing_reason``: ``s01q00aa == 'non'`` with missing/blank ``s01q00b``
    - ``blank_preload_ghost``: not marked ``non``, and every live demographic + ``s01q12`` blank
    - ``current_member_preloaded``: ``s01q00aa == 'oui'`` with live demographics
    - ``current_member_new``: ``s01q00aa`` missing (unasked) with live demographics

    Also emits boolean diagnostic flags including ``all_blank_sar`` (rows dropped by
    ``dropna(subset=['Sex', 'Age', 'Relationship'], how='all')``) and
    ``leaver_leaks_past_sar_dropna`` (explicit leavers with non-null live Sex/Age/Relationship).
    """
    n = len(s01_labelled)
    idx = s01_labelled.index

    if 's01q00aa' in s01_labelled.columns:
        aa = s01_labelled['s01q00aa'].astype('string').str.strip().str.lower()
        aa = aa.mask(aa.eq(''))
    else:
        aa = pd.Series(pd.NA, index=idx, dtype='string')

    is_non = aa.eq('non').fillna(False).to_numpy(dtype=bool)
    is_oui = aa.eq('oui').fillna(False).to_numpy(dtype=bool)

    if 's01q00b' in s01_labelled.columns:
        has_reason = _non_empty_mask(s01_labelled['s01q00b']).to_numpy(dtype=bool)
    else:
        has_reason = np.zeros(n, dtype=bool)

    present_demog = [c for c in LIVE_DEMOGRAPHIC_COLS if c in s01_labelled.columns]
    if present_demog:
        has_any_demog = pd.concat(
            [_non_empty_mask(s01_labelled[c]) for c in present_demog], axis=1
        ).any(axis=1).to_numpy(dtype=bool)
    else:
        has_any_demog = np.zeros(n, dtype=bool)

    if 's01q12' in s01_labelled.columns:
        has_months = _non_empty_mask(s01_labelled['s01q12']).to_numpy(dtype=bool)
    else:
        has_months = np.zeros(n, dtype=bool)

    all_blank_sar = ~has_any_demog
    all_blank_live = ~has_any_demog & ~has_months

    present_preload = [c for c in PRELOAD_COLS if c in s01_labelled.columns]
    if present_preload:
        has_preload = pd.concat(
            [_non_empty_mask(s01_labelled[c]) for c in present_preload], axis=1
        ).any(axis=1).to_numpy(dtype=bool)
    else:
        has_preload = np.zeros(n, dtype=bool)

    if s00_labelled is not None:
        s00_keys = set(zip(
            pd.to_numeric(s00_labelled['grappe'], errors='coerce'),
            pd.to_numeric(s00_labelled['menage'], errors='coerce'),
        ))
        in_s00 = np.array([
            k in s00_keys for k in zip(
                pd.to_numeric(s01_labelled['grappe'], errors='coerce'),
                pd.to_numeric(s01_labelled['menage'], errors='coerce'),
            )
        ], dtype=bool)
    else:
        in_s00 = np.ones(n, dtype=bool)

    if ind_labelled is not None:
        pid_col = 'numind' if 'numind' in ind_labelled.columns else 'membres__id'
        ind_keys = set(zip(
            pd.to_numeric(ind_labelled['grappe'], errors='coerce'),
            pd.to_numeric(ind_labelled['menage'], errors='coerce'),
            pd.to_numeric(ind_labelled[pid_col], errors='coerce'),
        ))
        in_ind = np.array([
            k in ind_keys for k in zip(
                pd.to_numeric(s01_labelled['grappe'], errors='coerce'),
                pd.to_numeric(s01_labelled['menage'], errors='coerce'),
                pd.to_numeric(s01_labelled['membres__id'], errors='coerce'),
            )
        ], dtype=bool)
    else:
        in_ind = ~is_non & ~all_blank_live & in_s00

    row_class = np.full(n, 'current_member_new', dtype=object)
    row_class[is_oui] = 'current_member_preloaded'
    row_class[~is_non & all_blank_live] = 'blank_preload_ghost'
    row_class[is_non & ~has_reason] = 'explicit_leaver_missing_reason'
    row_class[is_non & has_reason] = 'explicit_leaver_coded_reason'
    row_class[~in_s00] = 'uninterviewed_household_row'

    return pd.DataFrame({
        'row_class': pd.Series(row_class, index=idx, dtype='string'),
        'is_leaver': is_non,
        'is_preloaded_stayer': is_oui,
        'is_unasked': ~is_non & ~is_oui,
        'has_coded_reason': has_reason,
        'has_any_live_demog': has_any_demog,
        'has_months': has_months,
        'all_blank_sar': all_blank_sar,
        'all_blank_live': all_blank_live,
        'leaver_leaks_past_sar_dropna': is_non & ~all_blank_sar,
        'has_any_preload': has_preload,
        'in_s00': in_s00,
        'in_individu': in_ind,
    }, index=idx)


def _person_keys(df: pd.DataFrame, pid_col: str, name: str) -> pd.MultiIndex:
    """``(grappe, menage, person)``, refused unless complete and unique."""
    keys = df[['grappe', 'menage', pid_col]].apply(pd.to_numeric, errors='coerce')
    if keys.isna().any().any():
        raise ValueError(f'{name}: a person key has a missing part')
    out = pd.MultiIndex.from_frame(keys.astype('int64'), names=['grappe', 'menage', 'pid'])
    if not out.is_unique:
        raise ValueError(f'{name}: {int(out.duplicated().sum())} repeated person keys')
    return out


def analyze_s01_anatomy(
    country: str,
    s01_labelled: pd.DataFrame,
    s01_codes: pd.DataFrame | None,
    s00_labelled: pd.DataFrame,
    ind_labelled: pd.DataFrame,
    *,
    raw_hh_ids: pd.Series | None = None,
    linked_raw_ids: set[str] | frozenset[str] | None = None,
    s04a_labelled: pd.DataFrame | None = None,
) -> dict:
    """Count leavers and blank rows in raw ``s01``/``s00``/``individu``.

    Returns aggregate counts, column completeness tables, departure-reason code/label
    distributions, household attrition composition, and panel-link breakdowns.
    """
    classified = classify_s01_rows(
        s01_labelled, s00_labelled=s00_labelled, ind_labelled=ind_labelled,
    )
    is_leaver = classified['is_leaver'].to_numpy(dtype=bool)
    leavers = s01_labelled.loc[is_leaver]
    n_leavers = int(is_leaver.sum())

    # Validate #1908 rule invariants on this frame (never mutates inputs)
    departed_s, reason_s = departed_members_1908(
        s01_labelled['s01q00aa'],
        s01_labelled['s01q00b'] if 's01q00b' in s01_labelled.columns else pd.Series(pd.NA, index=s01_labelled.index),
        s01_labelled['s01q12'] if 's01q12' in s01_labelled.columns else pd.Series(pd.NA, index=s01_labelled.index),
        country=country,
    )
    assert int(departed_s.sum()) == n_leavers

    # Class counts
    cls_counts = classified['row_class'].value_counts().to_dict()

    # Live column completeness on leavers
    live_completeness: dict[str, int] = {}
    for col in LEAVER_AUDIT_COLS:
        if col in leavers.columns:
            live_completeness[col] = int(_non_empty_mask(leavers[col]).sum())

    # Preload column completeness by s01q00aa status (Senegal has 4 preload cols; Benin has 0)
    preload_present = [c for c in PRELOAD_COLS if c in s01_labelled.columns]
    preload_by_status: dict[str, dict[str, int]] = {}
    if preload_present:
        status_masks = {
            'oui': classified['is_preloaded_stayer'].to_numpy(dtype=bool),
            'non': is_leaver,
            'unasked': classified['is_unasked'].to_numpy(dtype=bool),
            'dropped_by_sar_dropna': classified['all_blank_sar'].to_numpy(dtype=bool),
        }
        for label, mask in status_masks.items():
            sub = s01_labelled.loc[mask]
            preload_by_status[label] = {
                col: int(_non_empty_mask(sub[col]).sum()) for col in preload_present
            }

    # DepartureReason distribution (with numeric codes if s01_codes supplied)
    if 's01q00b' in leavers.columns:
        lbl_col = reason_s.loc[is_leaver]
        if s01_codes is not None and 's01q00b' in s01_codes.columns:
            code_col = pd.to_numeric(s01_codes.loc[is_leaver, 's01q00b'], errors='coerce').astype('Int64')
        else:
            code_col = pd.Series(pd.NA, index=leavers.index, dtype='Int64')
        reason_df = (
            pd.DataFrame({'code': code_col, 'label': lbl_col})
            .groupby(['code', 'label'], dropna=False)
            .size()
            .reset_index(name='count')
            .sort_values(['count', 'code'], ascending=[False, True], na_position='last')
            .reset_index(drop=True)
        )
        reason_df['share_of_leavers'] = (
            reason_df['count'] / n_leavers if n_leavers else 0.0
        )
    else:
        reason_df = pd.DataFrame(columns=['code', 'label', 'count', 'share_of_leavers'])

    n_coded_reasons = int(cls_counts.get('explicit_leaver_coded_reason', 0))
    n_missing_reasons = int(cls_counts.get('explicit_leaver_missing_reason', 0))
    coded_rate = (n_coded_reasons / n_leavers) if n_leavers else 0.0

    # Household attrition composition
    hh_df = pd.DataFrame({
        'grappe': pd.to_numeric(s01_labelled['grappe'], errors='coerce'),
        'menage': pd.to_numeric(s01_labelled['menage'], errors='coerce'),
        'is_oui': classified['is_preloaded_stayer'].to_numpy(dtype=int),
        'is_non': is_leaver.astype(int),
        'is_unasked': classified['is_unasked'].to_numpy(dtype=int),
    })
    hh_agg = hh_df.groupby(['grappe', 'menage'], as_index=False).sum()
    n_hh_total = int(len(hh_agg))
    n_hh_with_leaver = int((hh_agg['is_non'] > 0).sum())
    n_hh_partial = int(((hh_agg['is_non'] > 0) & (hh_agg['is_oui'] > 0)).sum())
    n_hh_all_preloaded_left = int(((hh_agg['is_non'] > 0) & (hh_agg['is_oui'] == 0)).sum())
    n_hh_zero_active = int(
        ((hh_agg['is_non'] > 0) & (hh_agg['is_oui'] == 0) & (hh_agg['is_unasked'] == 0)).sum()
    )

    # PanelHH x s00q07d crosstab on leavers
    panel_crosstab: dict[tuple[str, str], int] = {}
    if 'PanelHH' in s00_labelled.columns:
        cover_cols = ['grappe', 'menage', 'PanelHH']
        if 's00q07d' in s00_labelled.columns:
            cover_cols.append('s00q07d')
        s00_sub = s00_labelled[cover_cols].copy()
        s00_sub['grappe'] = pd.to_numeric(s00_sub['grappe'], errors='coerce')
        s00_sub['menage'] = pd.to_numeric(s00_sub['menage'], errors='coerce')
        l_keys = pd.DataFrame({
            'grappe': pd.to_numeric(leavers['grappe'], errors='coerce'),
            'menage': pd.to_numeric(leavers['menage'], errors='coerce'),
        }).merge(s00_sub, on=['grappe', 'menage'], how='left')
        p_col = l_keys['PanelHH'].astype('string').fillna('<NA>')
        q7d_col = (
            l_keys['s00q07d'].astype('string').fillna('<NA>')
            if 's00q07d' in l_keys.columns
            else pd.Series('<NA>', index=l_keys.index, dtype='string')
        )
        for (p_val, q_val), cnt in pd.DataFrame({'p': p_col, 'q': q7d_col}).groupby(['p', 'q']).size().items():
            panel_crosstab[(str(p_val), str(q_val))] = int(cnt)

    # Linked vs unlinked household breakdown (when raw_hh_ids & linked_raw_ids supplied)
    linked_leaver_rows = None
    unlinked_leaver_rows = None
    linked_leaver_hhs = None
    unlinked_leaver_hhs = None
    all_preloaded_left_by_link: dict[tuple[str, bool], int] = {}
    if raw_hh_ids is not None and linked_raw_ids is not None:
        raw_i = pd.Series(raw_hh_ids, index=s01_labelled.index, dtype='string')
        is_linked = raw_i.isin(linked_raw_ids).to_numpy(dtype=bool)
        linked_leaver_rows = int((is_leaver & is_linked).sum())
        unlinked_leaver_rows = int((is_leaver & ~is_linked).sum())
        linked_leaver_hhs = int(raw_i[is_leaver & is_linked].nunique())
        unlinked_leaver_hhs = int(raw_i[is_leaver & ~is_linked].nunique())

        if 'PanelHH' in s00_labelled.columns:
            # Map raw_i -> PanelHH via grappe/menage
            s00_map = pd.DataFrame({
                'grappe': pd.to_numeric(s00_labelled['grappe'], errors='coerce'),
                'menage': pd.to_numeric(s00_labelled['menage'], errors='coerce'),
                'PanelHH': s00_labelled['PanelHH'].astype('string').fillna('<NA>'),
            })
            hh_with_id = pd.DataFrame({
                'grappe': pd.to_numeric(s01_labelled['grappe'], errors='coerce'),
                'menage': pd.to_numeric(s01_labelled['menage'], errors='coerce'),
                'raw_i': raw_i,
            }).drop_duplicates(subset=['grappe', 'menage'])
            hh_joined = hh_agg.merge(hh_with_id, on=['grappe', 'menage'], how='left').merge(
                s00_map, on=['grappe', 'menage'], how='left'
            )
            hh_joined['linked'] = hh_joined['raw_i'].isin(linked_raw_ids)
            all_left = hh_joined[(hh_joined['is_non'] > 0) & (hh_joined['is_oui'] == 0)]
            for (p_val, lnk), cnt in all_left.groupby(['PanelHH', 'linked']).size().items():
                all_preloaded_left_by_link[(str(p_val), bool(lnk))] = int(cnt)

    # s01q00c departure-months summary on leavers
    s01q00c_summary: dict[str, int | float | None] = {}
    if 's01q00c' in leavers.columns:
        c_src = s01_codes.loc[is_leaver, 's01q00c'] if (s01_codes is not None and 's01q00c' in s01_codes.columns) else leavers['s01q00c']
        c_num = pd.to_numeric(c_src, errors='coerce')
        s01q00c_summary = {
            'non_null': int(c_num.notna().sum()),
            'missing': int(c_num.isna().sum()),
            'negative': int((c_num < 0).sum()),
            'gt_60': int((c_num > 60).sum()),
            'sentinel_9999': int((c_num == 9999).sum()),
            'calendar_year_like': int(((c_num >= 1990) & (c_num <= 2025)).sum()),
            'median': float(c_num.median()) if c_num.notna().any() else None,
        }

    # s04a overlap on leavers (if provided)
    s04a_leaver_rows = None
    s04a_leaver_nonempty_answers = None
    if s04a_labelled is not None:
        key = ['grappe', 'menage', 'membres__id']
        m = s04a_labelled.merge(s01_labelled[key + ['s01q00aa']], on=key, how='left')
        m_non = m[m['s01q00aa'].astype('string').str.strip().str.lower().eq('non').fillna(False)]
        s04a_leaver_rows = int(len(m_non))
        ans_cols = [c for c in s04a_labelled.columns if c not in ('grappe', 'menage', 'vague', 'membres__id')]
        if len(m_non) and ans_cols:
            s04a_leaver_nonempty_answers = int(
                pd.concat([_non_empty_mask(m_non[c]) for c in ans_cols], axis=1).any(axis=1).sum()
            )
        else:
            s04a_leaver_nonempty_answers = 0

    # Are the people absent from ``individu`` the people recorded as departed?  Equal
    # totals do not say so: compare person by person, on keys that name one person.
    pid_col = 'numind' if 'numind' in ind_labelled.columns else 'membres__id'
    s01_keys = _person_keys(s01_labelled, 'membres__id', 's01')
    ind_keys = _person_keys(ind_labelled, pid_col, 'individu')
    absent = ~s01_keys.isin(ind_keys)
    membership = {
        'individu_keys_not_in_s01': int((~ind_keys.isin(s01_keys)).sum()),
        'absent_not_departed': int((absent & ~is_leaver).sum()),
        'departed_not_absent': int((~absent & is_leaver).sum()),
    }

    counts = {
        **membership,
        's01_total_rows': int(len(s01_labelled)),
        's01_unique_hh': n_hh_total,
        's00_unique_hh': int(s00_labelled[['grappe', 'menage']].drop_duplicates().shape[0]),
        'individu_total_rows': int(len(ind_labelled)),
        'in_s00_rows': int(classified['in_s00'].sum()),
        'not_in_s00_rows': int((~classified['in_s00']).sum()),
        'in_individu_rows': int(classified['in_individu'].sum()),
        'not_in_individu_rows': int((~classified['in_individu']).sum()),
        's01q00aa_oui': int(classified['is_preloaded_stayer'].sum()),
        's01q00aa_non': n_leavers,
        's01q00aa_na': int(classified['is_unasked'].sum()),
        'explicit_leaver_coded_reason': n_coded_reasons,
        'explicit_leaver_missing_reason': n_missing_reasons,
        'blank_preload_ghost': int(cls_counts.get('blank_preload_ghost', 0)),
        'uninterviewed_household_row': int(cls_counts.get('uninterviewed_household_row', 0)),
        'current_member_preloaded': int(cls_counts.get('current_member_preloaded', 0)),
        'current_member_new': int(cls_counts.get('current_member_new', 0)),
        'all_blank_sar_rows': int(classified['all_blank_sar'].sum()),
        'leaver_leaks_past_sar_dropna': int(classified['leaver_leaks_past_sar_dropna'].sum()),
        'non_leaver_all_blank_live': int((~is_leaver & classified['all_blank_live']).sum()),
        'coded_reason_rate': coded_rate,
        'n_distinct_coded_reasons': int(reason_df['label'].dropna().nunique()),
        'leaver_hh_total': n_hh_with_leaver,
        'leaver_hh_partial_attrition': n_hh_partial,
        'leaver_hh_all_preloaded_left': n_hh_all_preloaded_left,
        'leaver_hh_zero_active_members': n_hh_zero_active,
        'linked_leaver_rows': linked_leaver_rows,
        'unlinked_leaver_rows': unlinked_leaver_rows,
        'linked_leaver_hhs': linked_leaver_hhs,
        'unlinked_leaver_hhs': unlinked_leaver_hhs,
        's04a_leaver_rows': s04a_leaver_rows,
        's04a_leaver_nonempty_answers': s04a_leaver_nonempty_answers,
    }

    return {
        'country': country,
        'counts': counts,
        'live_completeness_on_leavers': live_completeness,
        'preload_completeness_by_status': preload_by_status,
        'reason_distribution': reason_df,
        'panel_hh_crosstab': panel_crosstab,
        'all_preloaded_left_by_link': all_preloaded_left_by_link,
        's01q00c_summary': s01q00c_summary,
    }


def simulate_1908_adoption(
    country: str,
    served_roster: pd.DataFrame,
    s01_labelled: pd.DataFrame,
    *,
    wave: str = '2021-22',
    raw_id_fn: Callable | None = None,
    updated_ids_map: dict[str, str] | None = None,
    relationship_formatter: Callable | None = None,
    blank_leaver_live_relationship: bool = False,
) -> dict:
    """Simulate adopting the GH #1908 ``Departed`` / ``DepartureReason`` schema in memory.

    Never mutates ``served_roster`` or ``s01_labelled``.  Builds the simulated
    multi-wave ``household_roster`` frame with:
    - ``Departed`` (``boolean``): ``True`` on ``s01q00aa == 'non'``, ``False`` on
      all other ``wave`` rows, ``pd.NA`` on other waves (e.g. ``2018-19``);
    - ``DepartureReason`` (``string``): stripped ``s01q00b`` label on departed rows
      only, ``pd.NA`` elsewhere;
    - ``MonthsSpent``: ``pd.NA`` on departed rows (``Float64`` canonical dtype);
    - Kinship expansion via :func:`lsms_library.country._expand_kinship` checked
      on every departed row carrying a non-null ``Relationship`` (e.g. Senegal's 1
      leaked leaver when ``blank_leaver_live_relationship=False``).

    Verifies:
    1. All-null finalizer ``dropna(how='all')`` removes 0 rows (every departed row
       survives via ``Departed = True``).
    2. Index uniqueness is preserved.
    3. ``roster_to_characteristics(simulated_roster)`` equals
       ``roster_to_characteristics(served_roster)`` and
       ``roster_to_characteristics`` of the current members.
    4. The current members, ``df[df['Departed'].ne(True).fillna(True)]``, are the rows
       of ``served_roster`` that ``s01`` does not record as departed.  Both sides use
       the same departure mask, so this checks that no other row or value moved.  Who
       departed is checked against ``individu`` in :func:`analyze_s01_anatomy`.

    ``served_roster`` may already hold the departed rows; they are then reclassified,
    not added again.
    """
    if raw_id_fn is None:
        raw_id_fn = _raw_id_formatter(country)
    uid_map = updated_ids_map or {}

    departed_s, reason_s = departed_members_1908(
        s01_labelled['s01q00aa'],
        s01_labelled['s01q00b'] if 's01q00b' in s01_labelled.columns else pd.Series(pd.NA, index=s01_labelled.index),
        s01_labelled['s01q12'] if 's01q12' in s01_labelled.columns else pd.Series(pd.NA, index=s01_labelled.index),
        country=country,
    )

    # Build served index keys (t, v, i, pid) for every raw s01 row (matching id_walk)
    v_arr = [tools.format_id(g) for g in s01_labelled['grappe']]
    raw_i_arr = [raw_id_fn(g, m) for g, m in zip(s01_labelled['grappe'], s01_labelled['menage'])]
    served_i_arr = [uid_map.get(rid, rid) for rid in raw_i_arr]
    pid_arr = [tools.format_id(p) for p in s01_labelled['membres__id']]
    idx_names = list(served_roster.index.names)

    key_cols = {'t': [wave] * len(s01_labelled), 'v': v_arr, 'i': served_i_arr, 'pid': pid_arr}
    s01_index = pd.MultiIndex.from_arrays([key_cols[name] for name in idx_names], names=idx_names)

    gone_mask = departed_s.to_numpy(dtype=bool)
    leaver_index = s01_index[gone_mask]
    leaver_reason = pd.Series(reason_s.to_numpy(dtype=object)[gone_mask], index=leaver_index, dtype='string')

    # Start from a deep copy of served_roster so caller frame is never mutated
    base = served_roster.copy(deep=True)
    is_wave = base.index.get_level_values('t').to_numpy() == wave
    served_wave_idx = base.index[is_wave]

    # Identify any departed rows that leaked into the currently served roster (Senegal's 1 row!)
    leaked_in_served_mask = is_wave & base.index.isin(leaver_index)
    n_leaked_in_served = int(leaked_in_served_mask.sum())

    # Attach Departed & DepartureReason onto existing served rows
    departed_col = pd.Series(pd.NA, index=base.index, dtype='boolean')
    departed_col.loc[is_wave] = False
    if n_leaked_in_served:
        departed_col.loc[leaked_in_served_mask] = True

    reason_col = pd.Series(pd.NA, index=base.index, dtype='string')
    if n_leaked_in_served:
        leaked_keys = base.index[leaked_in_served_mask]
        reason_col.loc[leaked_in_served_mask] = leaver_reason.reindex(leaked_keys).to_numpy()
        if blank_leaver_live_relationship:
            for col in ('Relationship', 'Generation', 'Distance', 'Affinity'):
                if col in base.columns:
                    base.loc[leaked_in_served_mask, col] = pd.NA

    base['Departed'] = departed_col
    base['DepartureReason'] = reason_col

    # Construct rows for leavers that were previously dropped (not in served_wave_idx)
    dropped_mask = ~leaver_index.isin(served_wave_idx)
    dropped_idx = leaver_index[dropped_mask]
    dropped_reasons = leaver_reason.iloc[dropped_mask]
    n_added_leavers = int(len(dropped_idx))

    added_data: dict[str, pd.Series] = {}
    for col in served_roster.columns:
        added_data[col] = pd.Series(pd.NA, index=dropped_idx, dtype=served_roster[col].dtype)

    # Preserve live s01q02 if any dropped leaver carried it (0 in Benin/Senegal; exercised in synthetic tests)
    if (not blank_leaver_live_relationship) and 's01q02' in s01_labelled.columns and 'Relationship' in served_roster.columns:
        raw_rel = s01_labelled.loc[gone_mask, 's01q02'].to_numpy(dtype=object)[dropped_mask]
        if relationship_formatter is not None:
            raw_rel = [relationship_formatter(v) for v in raw_rel]
        added_data['Relationship'] = pd.Series(raw_rel, index=dropped_idx, dtype=served_roster['Relationship'].dtype)

    added_data['Departed'] = pd.Series(True, index=dropped_idx, dtype='boolean')
    added_data['DepartureReason'] = pd.Series(dropped_reasons.to_numpy(dtype=object), index=dropped_idx, dtype='string')
    added_df = pd.DataFrame(added_data, index=dropped_idx)

    # Verify _expand_kinship on any departed row carrying a live Relationship
    kinship_cols = [c for c in ('Generation', 'Distance', 'Affinity') if c in served_roster.columns]
    if len(added_df) and 'Relationship' in added_df.columns and added_df['Relationship'].notna().any():
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            expanded = _country_mod._expand_kinship(
                added_df[['Relationship']].copy(), roster_country=country,
            )
        for col in kinship_cols:
            if col in expanded.columns:
                added_df[col] = expanded[col].astype(served_roster[col].dtype)

    # Stack, preserve canonical dtypes, and run the framework's dropna(how='all') finalizer
    simulated = pd.concat([base, added_df], axis=0)
    simulated['Departed'] = simulated['Departed'].astype('boolean')
    simulated['DepartureReason'] = simulated['DepartureReason'].astype('string')
    if 'MonthsSpent' in simulated.columns:
        simulated['MonthsSpent'] = simulated['MonthsSpent'].astype('Float64')

    # Verify kinship on all departed rows (both added and previously leaked)
    dep_rows = simulated[simulated['Departed'].eq(True).fillna(False)]
    if len(dep_rows) and 'Relationship' in dep_rows.columns and dep_rows['Relationship'].notna().any():
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            kin_check = _country_mod._expand_kinship(
                dep_rows[['Relationship']].copy(), roster_country=country,
            )
        leaver_kinship_nonnull = {
            col: int(kin_check[col].notna().sum()) for col in kinship_cols if col in kin_check.columns
        }
        leaver_live_relationship_count = int(dep_rows['Relationship'].notna().sum())
    else:
        leaver_kinship_nonnull = {col: 0 for col in kinship_cols}
        leaver_live_relationship_count = 0

    n_before_dropna = len(simulated)
    simulated = simulated.dropna(how='all')
    n_dropped_by_finalizer = n_before_dropna - len(simulated)

    # Compare household_characteristics via roster_to_characteristics.
    # Note: on pandas nullable `boolean` dtype, `pd.NA != True` evaluates to `<NA>`,
    # so across waves (where 2018-19 has Departed = NA) the NA-safe filter is
    # `df['Departed'].ne(True).fillna(True)` (equivalently `~df['Departed'].fillna(False)`),
    # whereas within the 2021-22 wave (no NA in Departed) bare `df['Departed'].ne(True)`
    # is exact.  We verify both explicitly.
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        hc_served = roster_to_characteristics(served_roster)
        hc_sim = roster_to_characteristics(simulated)
        sim_current = simulated[simulated['Departed'].ne(True).fillna(True)]
        hc_sim_current = roster_to_characteristics(sim_current)

    hc_bit_identical = True
    try:
        pd.testing.assert_frame_equal(hc_sim, hc_served, check_exact=True)
        pd.testing.assert_frame_equal(hc_sim_current, hc_served, check_exact=True)
    except AssertionError:
        hc_bit_identical = False

    # The current members should be the served rows not recorded as departed
    orig_cols = list(served_roster.columns)
    sim_current_orig = sim_current[orig_cols]
    expected_current = served_roster.loc[~leaked_in_served_mask]

    current_matches_true_members = True
    try:
        pd.testing.assert_frame_equal(sim_current_orig, expected_current, check_exact=True)
    except AssertionError:
        current_matches_true_members = False

    current_matches_full_served = (n_leaked_in_served == 0) and current_matches_true_members

    # Also verify bare `df[df['Departed'].ne(True)]` within the 2021-22 wave
    sim_wave = simulated.xs(wave, level='t')
    wave_bare_ne_true = sim_wave[sim_wave['Departed'].ne(True)][orig_cols]
    wave_expected_current = expected_current.xs(wave, level='t')
    wave_bare_ne_true_matches = True
    try:
        pd.testing.assert_frame_equal(wave_bare_ne_true, wave_expected_current, check_exact=True)
    except AssertionError:
        wave_bare_ne_true_matches = False

    # Check prior-wave invariance (Departed and DepartureReason all NA on non-target waves)
    other_waves = simulated[simulated.index.get_level_values('t').to_numpy() != wave]
    prior_wave_all_na = bool(
        other_waves['Departed'].isna().all() and other_waves['DepartureReason'].isna().all()
    )

    dep_wave = sim_wave[sim_wave['Departed'].eq(True).fillna(False)]

    return {
        'country': country,
        'wave': wave,
        'simulated_roster': simulated,
        'hc_served': hc_served,
        'hc_simulated': hc_sim,
        'summary': {
            'served_total_rows': int(len(served_roster)),
            'served_wave_rows': int(is_wave.sum()),
            'simulated_total_rows': int(len(simulated)),
            'simulated_wave_rows': int(len(sim_wave)),
            'simulated_departed_rows': int(len(dep_wave)),
            'simulated_current_wave_rows': int(len(sim_wave) - len(dep_wave)),
            'added_leaver_rows': n_added_leavers,
            'leaked_leaver_rows_reclassified': n_leaked_in_served,
            'dropped_by_all_null_finalizer': int(n_dropped_by_finalizer),
            'index_is_unique': bool(simulated.index.is_unique),
            'departed_months_all_na': bool(dep_wave['MonthsSpent'].isna().all()) if 'MonthsSpent' in dep_wave.columns else True,
            'departed_sex_all_na': bool(dep_wave['Sex'].isna().all()) if 'Sex' in dep_wave.columns else True,
            'departed_age_all_na': bool(dep_wave['Age'].isna().all()) if 'Age' in dep_wave.columns else True,
            'departed_live_relationship_count': leaver_live_relationship_count,
            'departed_kinship_nonnull': leaver_kinship_nonnull,
            'departed_coded_reason_count': int(dep_wave['DepartureReason'].notna().sum()),
            'departed_missing_reason_count': int(dep_wave['DepartureReason'].isna().sum()),
            'current_reason_all_na': bool(sim_current['DepartureReason'].isna().all()),
            'prior_wave_departed_and_reason_all_na': prior_wave_all_na,
            'hc_rows_total': int(len(hc_served)),
            'hc_rows_wave': int(len(hc_served.xs(wave, level='t'))),
            'hc_bit_identical': hc_bit_identical,
            'current_filter_matches_true_members': current_matches_true_members,
            'current_filter_matches_full_served': current_matches_full_served,
            'wave_bare_ne_true_matches_true_members': wave_bare_ne_true_matches,
        },
    }


@functools.lru_cache(maxsize=None)
def _load_country_inputs(country: str) -> dict:
    """Load raw 2021-22 ``s01``/``s00``/``individu``/``s04a`` and served Country tables ONCE."""
    spec = COUNTRY_SPECS[country]
    root = countries_root() / country
    wave_data = root / spec['wave'] / 'Data'

    s01_labelled = tools.get_dataframe(wave_data / spec['s01'], convert_categoricals=True)
    s01_codes = tools.get_dataframe(wave_data / spec['s01'], convert_categoricals=False)
    s00_labelled = tools.get_dataframe(wave_data / spec['s00'], convert_categoricals=True)
    ind_labelled = tools.get_dataframe(wave_data / spec['individu'], convert_categoricals=True)

    s04a_path = wave_data / spec['s04a']
    s04a_labelled = (
        tools.get_dataframe(s04a_path, convert_categoricals=True)
        if (s04a_path.exists() or s04a_path.with_name(s04a_path.name + '.dvc').exists())
        else None
    )

    panel_ids_path = root / '_' / 'panel_ids.json'
    updated_ids_path = root / '_' / 'updated_ids.json'
    linked_raw_ids: frozenset[str] = frozenset()
    if panel_ids_path.exists():
        pids = json.loads(panel_ids_path.read_text(encoding='utf-8'))
        prefix = f"{spec['wave']},"
        linked_raw_ids = frozenset(k[len(prefix):] for k in pids if k.startswith(prefix))
    updated_ids_map: dict[str, str] = {}
    if updated_ids_path.exists():
        uids = json.loads(updated_ids_path.read_text(encoding='utf-8'))
        updated_ids_map = dict(uids.get(spec['wave'], {}))

    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        c = Country(country)
        served_roster = c.household_roster()
        served_hc = c.household_characteristics()
        served_p7 = c.people_last7days()
        served_sample = c.sample()

    return {
        'spec': spec,
        's01_labelled': s01_labelled,
        's01_codes': s01_codes,
        's00_labelled': s00_labelled,
        'ind_labelled': ind_labelled,
        's04a_labelled': s04a_labelled,
        'linked_raw_ids': linked_raw_ids,
        'updated_ids_map': updated_ids_map,
        'served_roster': served_roster,
        'served_hc': served_hc,
        'served_p7': served_p7,
        'served_sample': served_sample,
    }


@functools.lru_cache(maxsize=None)
def audit_country_2021(country: str) -> dict:
    """Run the anatomy and the #1908 simulation for ``Benin`` or ``Senegal``."""
    data = _load_country_inputs(country)
    spec = data['spec']
    s01 = data['s01_labelled']
    raw_id_fn = _raw_id_formatter(country)
    raw_hh_ids = pd.Series(
        [raw_id_fn(g, m) for g, m in zip(s01['grappe'], s01['menage'])],
        index=s01.index,
        dtype='string',
    )

    anatomy = analyze_s01_anatomy(
        country,
        s01,
        data['s01_codes'],
        data['s00_labelled'],
        data['ind_labelled'],
        raw_hh_ids=raw_hh_ids,
        linked_raw_ids=data['linked_raw_ids'],
        s04a_labelled=data['s04a_labelled'],
    )

    rel_fmt = _senegal_relationship_formatter if country == 'Senegal' else None
    sim = simulate_1908_adoption(
        country,
        data['served_roster'],
        s01,
        wave=spec['wave'],
        raw_id_fn=raw_id_fn,
        updated_ids_map=data['updated_ids_map'],
        relationship_formatter=rel_fmt,
        blank_leaver_live_relationship=False,
    )

    # Confirm simulated household_characteristics also matches Country.household_characteristics() directly
    served_hc_api = data['served_hc']
    api_hc_bit_identical = True
    try:
        pd.testing.assert_frame_equal(sim['hc_simulated'], served_hc_api, check_exact=True)
    except AssertionError:
        api_hc_bit_identical = False
    sim['summary']['api_hc_bit_identical'] = api_hc_bit_identical

    # Also test blank_leaver_live_relationship=True variant for Senegal (maintainer option)
    sim_blank_rel = None
    if country == 'Senegal':
        sim_blank_rel = simulate_1908_adoption(
            country,
            data['served_roster'],
            s01,
            wave=spec['wave'],
            raw_id_fn=raw_id_fn,
            updated_ids_map=data['updated_ids_map'],
            relationship_formatter=rel_fmt,
            blank_leaver_live_relationship=True,
        )['summary']

    p7 = data['served_p7']
    p7_by_wave = {str(k): int(v) for k, v in p7.groupby(level='t').size().items()}

    return {
        'country': country,
        'wave': spec['wave'],
        'anatomy': anatomy,
        'simulation': sim['summary'],
        'simulation_blank_leaver_rel': sim_blank_rel,
        'served_people_last7days_by_wave': p7_by_wave,
        'served_sample_by_wave': {
            str(k): int(v) for k, v in data['served_sample'].groupby(level='t').size().items()
        },
    }


def audit_benin_2021() -> dict:
    """Run the cached GH #1565 audit and #1908 simulation for Benin 2021-22."""
    return audit_country_2021('Benin')


def audit_senegal_2021() -> dict:
    """Run the cached GH #1565 audit and #1908 simulation for Senegal 2021-22."""
    return audit_country_2021('Senegal')


def run_gh1565_benin_senegal_audit() -> dict[str, dict]:
    """Run the complete GH #1565 diagnostic audit for both Benin and Senegal 2021-22."""
    return {
        'Benin': audit_benin_2021(),
        'Senegal': audit_senegal_2021(),
    }
