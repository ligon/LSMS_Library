"""farm_participation, NPS rounds 1-4 (GH #2211): one folder, four values of t.

Round 1 (2008-09)  SEC_A_T, the household form's section T-2, asked of all.
Round 2 (2010-11)  HH_SEC_V2 and AG_FILTERS (ag2a_01, ag10a_01).
Round 3 (2012-13)  HH_SEC_U2 and FILTERS (ag2a_01, lf08_09).
Round 4 (2014-15)  hh_sec_u2 and ag_filters in each of the disjoint Refresh
                   (WB 2862) and Extended (WB 3455) samples.

Household and agriculture forms give separate answers. In rounds 2, 3
and Refresh, blank agriculture and fishery gates remain unobserved even
where the household form gives routing instructions (ruling 2026-12-28).
Only in Extended does Q5 certify a skipped gate. See CONTENTS.org.

The script excludes ag2a_12 in every round.  The round-2 agriculture
form asks about additional plots, a qualification missing from the file
label.  Its 33 Yes are exactly the 33 households of roster 2B, and 655 of
its 2,735 No hold short-rains crops in AG_SEC4B.

Each round is built on its own: rounds 3 and 4 share 1,857 household ids.
"""
from pathlib import Path

import pandas as pd

from lsms_library.countries.Tanzania._.tanzania_nps_plots import Y3_HHID_CORRECTIONS
from lsms_library.countries.Tanzania._.tanzania_participation import (
    HHID_CORRECTION, R3_FILTERS, R3_HOUSEHOLD, U2_FIELDS, check_household_screen,
    raw, round_3_ids, round_3_questions, u2_questions, with_form_codes)
from lsms_library.farm_participation import (Question, Source, build, check_spine,
                                             load_spine, read_screen, route)
from lsms_library.local_tools import to_parquet

R1 = 'NPS-R1/SEC_A_T'
R2, V2 = 'NPS-R2/AG_FILTERS', 'NPS-R2/HH_SEC_V2'
R4, U2 = 'NPS-R4/ag_filters', 'NPS-R4/hh_sec_u2'
EXT, EXT_U2 = '2014-15-EXT/ag_filters', '2014-15-EXT/hh_sec_u2'
SPINE = load_spine(Path(__file__).resolve().parents[2])


def roster_gate(*sources):
    """ag2a_01, "own or cultivate any plots in the long rainy season"."""
    return Question('crops_or_land', 'long_rainy', 'plot-roster', sources)


def finish(t, spine, screens, questions):
    df, counts = build(t, spine, screens, questions)
    # The UPD releases no interview result, so no non-interview is counted.
    check_spine(t, counts, 0, SPINE)
    return df


def round_1(spine):
    path = '../Data/NPS-R1/SEC_A_T.dta'
    frame = raw(path)
    variables = {'cultivate': 'st2q1', 'not_cultivated': 'st2q2', 'long_rains': 'st2q3',
                 'short_rains': 'st2q4', 'livestock': 'st2q5', 'fishing': 'st2q6'}
    screen = with_form_codes(read_screen(R1, path, frame=frame, ids=frame['hhid'],
                                         columns=variables.values()))
    return finish('2008-09', spine, {R1: screen}, u2_questions(
        R1, variables, long_rains='long rainy season 2008',
        short_rains='short rainy season 2008'))


def round_2(spine):
    # V-2 Q7 includes operating a fish farm as well as fishing and trading.
    variables = {'cultivate': 'hh_v201', 'not_cultivated': 'hh_v202',
                 'long_rains': 'hh_v203', 'short_rains': 'hh_v204',
                 'livestock': 'hh_v205', 'fishing_or_fish_trading': 'hh_v207'}
    v2_path = '../Data/NPS-R2/HH_SEC_V2.dta'
    v2 = raw(v2_path)
    household = read_screen(V2, v2_path, frame=v2, ids=v2['y2_hhid'], columns=variables.values())
    check_household_screen(household, spine, variables.values())
    path = '../Data/NPS-R2/AG_FILTERS.dta'
    frame = raw(path)
    screen = read_screen(R2, path, frame=frame, ids=frame['y2_hhid'],
                         columns=['ag2a_01', 'ag10a_01'])
    if not screen.frame.index.is_unique or set(screen.frame.index) != set(spine):
        raise ValueError('farm_participation 2010-11: AG_FILTERS differs from the UPD cover')
    season = 'long rainy season 2010'
    return finish('2010-11', spine, {V2: household, R2: screen}, [
        *u2_questions(V2, variables, long_rains=season),
        roster_gate(Source(R2, 'ag2a_01', season=season, blank='unobserved')),
        Question('livestock', '12_months', 'agriculture-module',
                 (Source(R2, 'ag10a_01', blank='unobserved'),)),
    ])


def round_3(spine):
    u2_path = '../Data/NPS-R3/HH_SEC_U2.dta'
    u2 = raw(u2_path)
    household = read_screen(R3_HOUSEHOLD, u2_path, frame=u2, ids=round_3_ids(u2, R3_HOUSEHOLD),
                            columns=U2_FIELDS.values())
    check_household_screen(household, spine, U2_FIELDS.values())
    path = '../Data/NPS-R3/FILTERS.dta'
    frame = raw(path)
    screen = read_screen(R3_FILTERS, path, frame=frame, ids=round_3_ids(frame, R3_FILTERS),
                         columns=['ag2a_01', 'lf08_09'])
    if len(screen.frame) != 4845:
        raise ValueError('farm_participation 2012-13: review FILTERS coverage')
    df = finish('2012-13', spine, {R3_HOUSEHOLD: household, R3_FILTERS: screen},
                round_3_questions())
    moved = df.index.get_level_values('i').isin(list(Y3_HHID_CORRECTIONS.values()))
    df.loc[moved, 'Derivation'] = HHID_CORRECTION
    return df


def round_4(spine):
    refresh_path = '../Data/NPS-R4/ag_filters.dta'
    u2_path = '../Data/NPS-R4/hh_sec_u2.dta'
    ext_u2_path = '../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_u2.DTA'
    ext_path = '../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_filters.DTA'
    refresh, ext = raw(refresh_path), raw(ext_path)
    u2, ext_u2 = raw(u2_path), raw(ext_u2_path)
    if (len(refresh) != 3352 or len(ext) != 989 or
            set(refresh['y4_hhid']) | set(ext['y4_hhid']) != set(spine)):
        raise ValueError('farm_participation 2014-15: the two samples are not as reviewed')
    screens = {
        R4: read_screen(R4, refresh_path, frame=refresh, ids=refresh['y4_hhid'],
                        columns=['ag2a_01']),
        EXT: read_screen(EXT, ext_path, frame=ext, ids=ext['y4_hhid'],
                         columns=['ag2a_01']),
        U2: read_screen(U2, u2_path, frame=u2, ids=u2['y4_hhid'], columns=U2_FIELDS.values()),
        EXT_U2: read_screen(EXT_U2, ext_u2_path, frame=ext_u2, ids=ext_u2['y4_hhid'],
                            columns=[*U2_FIELDS.values(), 'hh_u205']),
    }
    check_household_screen(screens[U2], refresh['y4_hhid'], U2_FIELDS.values())
    check_household_screen(screens[EXT_U2], ext['y4_hhid'], U2_FIELDS.values())
    season = 'long rainy season 2014'
    # Only the Extended sample's Q5 certifies skips in this release.
    gate = (EXT_U2, 'hh_u205')
    return finish('2014-15', spine, screens, [
        *u2_questions(U2, U2_FIELDS, long_rains=season, other_samples=(EXT_U2,)),
        roster_gate(Source(R4, 'ag2a_01', season=season, blank='unobserved'),
                    Source(EXT, 'ag2a_01', season=season, skip=route((gate, [2])),
                           ask=route((gate, [1])))),
    ])


def build_folder():
    cover = raw('../Data/upd4_hh_a.dta')
    # One line per tracked person's household; (round, r_hhid) is the household.
    spine = {r: pd.unique(cover.loc[cover['round'].eq(r), 'r_hhid']) for r in (1, 2, 3, 4)}
    df = pd.concat([f(spine[r]) for r, f in enumerate((round_1, round_2, round_3, round_4), 1)])
    df['Derivation'] = df['Derivation'].astype('string')
    return df


if __name__ == '__main__':
    to_parquet(build_folder(), 'farm_participation.parquet')
