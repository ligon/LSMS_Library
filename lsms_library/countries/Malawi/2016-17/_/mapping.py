#!/usr/bin/env python
import calendar
import importlib.util
from pathlib import Path
import numbers
import re
import pandas as pd
import numpy as np
import lsms_library.local_tools as _tools
from lsms_library.local_tools import format_id
import os
import sys

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             '..', '..', '_'))
# GH #1260: bind both IHPS functions to the same country source the Wave
# key names. Keep the configured path when the Wave mapping is a symlink.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'malawi.py'
_spec = importlib.util.spec_from_file_location('_malawi_ihps_country', _COUNTRY_SOURCE)
_ihps_country = importlib.util.module_from_spec(_spec)
_tools._exec_declared_source_module(_spec, _ihps_country)
ihps_baseline_status = _ihps_country.ihps_baseline_status
_ihps_panel_cluster_features = _ihps_country.ihps_panel_cluster_features
_carry_ihps_stratum = _ihps_country.carry_ihps_stratum

from malawi_sample_component import ihs_component, ihps_component

def cs_i(value):
    return 'cs-17-'+format_id(value.iloc[0])


def sample(df):
    """GH #1577: the IHPS rows take 2013-14's design stratum of their draw EA.

    The panel cover ships no stratum, so each IHPS household's ``strata`` is
    the 2013-14 ``stratum`` of its draw EA (the first 8 digits of
    ``case_id``, read through the Panel override's ``_ihps_case_id`` helper),
    stamped ``Malawi::sample::ihps-stratum-by-baseline-ea`` in
    ``Derivation``; the IHS4 rows keep the recorded district.  Where the
    released ``ea_id`` (the bare ``v``) is not the draw EA -- none of this
    wave's rows (asserted) -- ``v``
    becomes the draw EA, also stamped
    ``Malawi::sample::ihps-v-draw-ea`` (ruling "Fix v and stratum").  A thin
    caller of ``malawi.carry_ihps_stratum``, which reads the 2013-14 cover
    this wave's ``sample`` block declares and refuses (no fallback) a draw
    EA with no single 2013-14 stratum or an unexpected corrected household.
    """
    return _carry_ihps_stratum(df, country_dir=_COUNTRY_SOURCE.parents[1])

# --- FAO FIES (food_security) -------------------------------------------
# Cross_Sectional/hh_mod_t.dta carries the FAO Food Insecurity Experience Scale
# 8-item battery in vars hh_t13..hh_t20 (FAO order).  Recall period: last 12
# months.  Binarize yes->True, no->False; DON'T KNOW / refused / NaN -> NA.
#
# The IHS4 codebook (GH #2078).  The released file's value labels are
# {1: no, 2: yes, 3: DON'T KNOW, 4: refused}
# on all eight items (md5 0382d918e9783960580006e9d6cc38b6, read 2026-12-20).  The
# Wave path reads the labels, so the helper normally sees words.  An
# UNLABELLED code (1, '1', 1.0, '1.0') is decoded by this codebook, and 1 is
# NO here.  IHPS 2013 (2013-14/_/mapping.py) codes the same items 1 YES, 2 NO,
# the reverse, so a digit is never read through the label words.  A real
# number the codebook does not list raises FiesCodeError instead of reading as
# a missing answer, and so does text spelling one in decimal digits
# (_FIES_NUMERIC: '9', '-1', '0.5'; any Unicode digit).  Other numeric
# spellings ('5e0', '.5', 'inf', '1,0') and a complex number read as missing.
# No served path delivers text digits: the Wave path reads the labels.
_FIES_CODES = {1: False, 2: True, 3: pd.NA, 4: pd.NA}
_FIES_NUMERIC = re.compile(r'[+-]?\d+(?:\.\d*)?')


class FiesCodeError(Exception):
    """A numeric FIES answer that the IHS4 codebook does not list (GH #2078)."""


def _fies_code(code, raw=None):
    """Decode one unlabelled IHS4 code: 1 no, 2 yes, 3 / 4 missing.

    ``raw`` is the value as read, quoted in the error ('9', not 9.0).
    """
    if float(code).is_integer() and int(code) in _FIES_CODES:
        return _FIES_CODES[int(code)]
    shown = code if raw is None else raw
    raise FiesCodeError(
        f"FIES answer {shown!r} is not an IHS4 code (1 no, 2 yes, 3 DON'T KNOW, "
        f"4 refused); see Malawi/_/CONTENTS.org (GH #2077, #2078)")


def _fies_yesno(x):
    """Map a single FIES item (label or IHS4 code) to a nullable boolean."""
    if isinstance(x, (bool, np.bool_)):
        return bool(x)
    if pd.isna(x):
        return pd.NA
    if isinstance(x, numbers.Real):
        return _fies_code(x)
    s = str(x).strip().lower()
    if s in ('yes', 'true', 'oui'):
        return True
    if s in ('no', 'false', 'non'):
        return False
    if _FIES_NUMERIC.fullmatch(s):
        return _fies_code(float(s), x)
    # "DON'T KNOW", "refused", and any other text -> missing
    return pd.NA

def fies_yesno(row):
    """Row-wise wrapper: data_info passes a single-column row (Series)."""
    return _fies_yesno(row.iloc[0])

def fies_score(row):
    """Count of True across the 8 FIES items in a row.

    NA only when every one of the 8 items is missing; otherwise NA items
    are treated as not-affirmed (count of True), matching the brief's
    'count of True across the 8 items' definition.
    """
    vals = [_fies_yesno(v) for v in row]
    if all(pd.isna(v) for v in vals):
        return pd.NA
    return int(sum(1 for v in vals if v is True))


def food_security(df):
    """Keep the mapped answers and score nullable through the Wave cache."""
    return df.astype({
        'Worried': 'boolean', 'HealthyDiet': 'boolean', 'FewFoods': 'boolean',
        'SkippedMeal': 'boolean', 'AteLess': 'boolean', 'RanOut': 'boolean',
        'Hungry': 'boolean', 'WholeDay': 'boolean', 'FIES_score': 'Int64',
    })


# --- cluster_features: IHPS panel coordinates (GH #1260) -------------------
# The rule (one implementation: malawi.ihps_panel_cluster_features, shared
# with 2013-14 and the other long-term panel wave).  The IHPS household
# geovariables give each panel household its CURRENT, displaced location, and
# IHPS tracks movers -- so a panel EA's households can sit hundreds of km
# apart.  The households still at their baseline location
# (Panel/hh_mod_a_filt_16.dta `dist_to_IHS3location` <= 1 km: 1,442 households,
# at least one in each of the 102 panel EAs) share EXACTLY ONE coordinate per
# EA: the EA's displaced fix.  It is the same coordinate in every IHPS round
# (2013-14, 2016-17, 2019-20: within 1 m for all 102 EAs) and equals the EA's
# 2010-11 coordinate.  It is the IHPS fix only: an independent cross-section's
# households in the same EA carry that survey's own displaced fix (IHS4 / IHS5
# displace separately; CONTENTS.org, GH #1260).
#
# The hook keeps every panel coordinate that IS that fix (1,861 households,
# movers who sit on it included) and blanks the rest.  Before it, the cluster
# row served whichever panel household the grain collapse selected -- a
# mover's location in 13 EAs, up to 608 km from the EA's fix.  1 km is the
# threshold the 2013-14 measurement uses on the same variable
# (tests/test_gh323_malawi_cluster_key.py, Malawi/_/CONTENTS.org "the GPS is
# the proof"); any threshold that picks only households on the fix gives the
# same result.  Coordinates are blanked, never rows dropped: Region / District
# / Rural of every household still reach the cluster.
#
# Fails closed (see malawi.py).  Here the status is a file override on the
# panel cover only, and two cover files make get_data pass missing_ok, so a
# misspelled distance variable arrives as an all-NaN status and the hook
# raises on it.

_STATUS_SOURCE = ("df_main's Panel/hh_mod_a_filt_16.dta file override "
                  "(panel rows only; cross-sectional rows carry NaN)")


def cluster_features(df):
    """GH #1260 hook for 2016-17: keep each panel EA's stayers' fix, blank the rest.

    A thin caller of ``malawi.ihps_panel_cluster_features``.  The status
    column comes from the panel cover's file override in df_main
    (``Panel/hh_mod_a_filt_16.dta``); cross-sectional rows carry NaN.
    """
    return _ihps_panel_cluster_features(df, status_source=_STATUS_SOURCE)


from _malawi_interview_dates import panel_date_source  # noqa: E402,F401


def interview_date(df):
    from _malawi_interview_dates import parsed_interview_dates

    return parsed_interview_dates(df, '2016-17', panel_visit=True, sentinels=('##N/A##',))


# --- household_roster: an age for the people with no Visit 1 age ------------

_MONTHS = {name.upper(): number for number, name in enumerate(calendar.month_name) if name}


def _month_number(value):
    """Month of birth, 1 to 12, from its label or code; None if not recorded."""
    if pd.isna(value):
        return None
    if isinstance(value, str):
        try:
            return _MONTHS[value.strip().upper()]
        except KeyError:
            raise ValueError(f'Malawi 2016-17 roster: unknown month label {value!r}') from None
    return int(value) if value in range(1, 13) else None


def _age_at_visit(month, year, visit):
    """Completed years on the visit date, or NaN.

    ``age_handler`` puts the unrecorded day of birth on the 15th.  A baby born in
    the month of the visit is 0, also when the visit was before the 15th.  Without
    a usable month, year and visit date there is no age: there is no nominal year.
    """
    month = _month_number(month)
    if month is None or pd.isna(year) or pd.isna(visit):
        return np.nan
    return np.floor(_tools.age_handler(m=month, y=year, interview_date=visit,
                                       interview_year=visit.year))


def household_roster(df):
    """Fill a blank age from the birth date at Visit 2; never touch a stated one.

    ``hh_b05a`` is the panel's Visit 1 age.  The people without one are mostly in
    households with a single, combined visit, or new at Visit 2.  They have a Visit 2
    age (``hh_b06_3a``), which this wave does not serve; CONTENTS.org, 2026-12-23,
    compares the two.
    """
    helpers = ['_birth_month', '_birth_year', '_visit2']
    # A misspelled variable in a two-file block arrives as a column of NaN.
    empty = [c for c in helpers if c not in df or df[c].isna().all()]
    if empty:
        raise ValueError(f'Malawi 2016-17 roster: no values read for {empty}')
    text = df['_visit2'].astype('string').str.strip()
    visit = pd.to_datetime(text.mask(text.isin(['', '##N/A##'])), format='%Y-%m-%d')
    blank = df['Age'].isna().to_numpy()
    df.loc[blank, 'Age'] = [
        _age_at_visit(*person) for person in zip(
            df.loc[blank, '_birth_month'], df.loc[blank, '_birth_year'], visit[blank])]
    return df.drop(columns=helpers)
