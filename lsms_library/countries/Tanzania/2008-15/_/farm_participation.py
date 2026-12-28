"""farm_participation, NPS rounds 1-4 (GH #2211): one folder, four values of t.

Round 1 (2008-09)  SEC_A_T, the household form's section T-2, asked of all.
Round 2 (2010-11)  AG_FILTERS: the agriculture form's ag2a_01 and ag10a_01.
Round 3 (2012-13)  FILTERS: ag2a_01, and lf08_09 of the livestock/fishery form.
Round 4 (2014-15)  ag_filters (Refresh, WB 2862) and, for the Extended sample
                   (WB 3455), hh_sec_u2 (section U-2) and ag_filters.

Round 2 publishes V-2.  Round 3 and both round-4 samples publish U-2.
The Uniform Panel Dataset omits these files.  Of the four, this script
reads only Extended's U-2.  Its Q5 confirms that the blank plot
gates there were skipped (`not-asked`).  Without the other household routes,
the script leaves blank gates in rounds 2, 3 and Refresh `unobserved`
(ruling 14).  Refresh has seven `unobserved` U-2 placeholders per household
(ruling 2).  See CONTENTS.org for the original releases and the limits of
the current table.

The script excludes ag2a_12 in every round.  The round-2 agriculture
form asks about additional plots, a qualification missing from the file
label.  Its 33 Yes are exactly the 33 households of roster 2B, and 655 of
its 2,735 No hold short-rains crops in AG_SEC4B.

Each round is built on its own: rounds 3 and 4 share 1,857 household ids.
"""
from pathlib import Path

import pandas as pd

from lsms_library.countries.Tanzania._.tanzania_nps_plots import (
    Y3_HHID_CORRECTIONS, derive_corrected_y3_hhid)
from lsms_library.countries.Tanzania._.tanzania_participation import (
    HHID_CORRECTION, R3_FILTERS, pad, raw, u2_questions, with_form_codes)
from lsms_library.farm_participation import (Question, Source, build, check_spine,
                                             load_spine, read_screen, route)
from lsms_library.local_tools import to_parquet

R1, R2, R3 = 'NPS-R1/SEC_A_T', 'NPS-R2/AG_FILTERS', R3_FILTERS
R4, U2, EXT = 'NPS-R4/ag_filters', '2014-15-EXT/hh_sec_u2', '2014-15-EXT/ag_filters'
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
    path = '../Data/NPS-R2/AG_FILTERS.dta'
    frame = raw(path)
    screen = read_screen(R2, path, frame=frame, ids=frame['y2_hhid'],
                         columns=['ag2a_01', 'ag10a_01'])
    return finish('2010-11', spine, {R2: screen}, [
        roster_gate(Source(R2, 'ag2a_01', season='long rainy season 2010', blank='unobserved')),
        Question('livestock', '12_months', 'agriculture-module',
                 (Source(R2, 'ag10a_01', blank='unobserved'),)),
    ])


def round_3(spine):
    path = '../Data/NPS-R3/FILTERS.dta'
    frame = raw(path)
    # Two households carry keys the UPD later corrected.
    ids = frame['y3_hhid'].map(derive_corrected_y3_hhid)
    if not ids.is_unique:
        raise ValueError('farm_participation 2012-13: a corrected key is already in FILTERS')
    screen = read_screen(R3, path, frame=frame, ids=ids, columns=['ag2a_01', 'lf08_09'])
    df = finish('2012-13', spine, {R3: screen}, [
        roster_gate(Source(R3, 'ag2a_01', season='long rainy season 2012', blank='unobserved')),
        # Section 8 Q9 refers to p. 2 Q23.  Both include fishing, trading
        # and processing over 12 months.  The current index follows the
        # truncated label, which ends before the period (see CONTENTS.org).
        Question('fishing_or_fish_trading', 'unstated', 'agriculture-module',
                 (Source(R3, 'lf08_09', blank='unobserved'),)),
    ])
    moved = df.index.get_level_values('i').isin(list(Y3_HHID_CORRECTIONS.values()))
    df.loc[moved, 'Derivation'] = HHID_CORRECTION
    return df


def round_4(spine):
    refresh_path = '../Data/NPS-R4/ag_filters.dta'
    u2_path = '../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_u2.DTA'
    ext_path = '../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/ag_filters.DTA'
    refresh, u2, ext = raw(refresh_path), raw(u2_path), raw(ext_path)
    if set(refresh['y4_hhid']) & set(ext['y4_hhid']) or set(u2['y4_hhid']) != set(ext['y4_hhid']):
        raise ValueError('farm_participation 2014-15: the two samples are not as reviewed')
    variables = {'cultivate': 'hh_u201', 'not_cultivated': 'hh_u202', 'long_rains': 'hh_u203',
                 'short_rains': 'hh_u204', 'livestock': 'hh_u206', 'fishing': 'hh_u207',
                 'fish_trading': 'hh_u208'}
    if u2[list(variables.values())].isna().any(axis=None):
        raise ValueError('farm_participation 2014-15: hh_sec_u2 has a blank answer, which '
                         'means asked and unanswered; the padding below would hide it')
    # Q5 on the household form decides who opened the agriculture form.
    ext['hh_u205'] = ext['y4_hhid'].map(u2.set_index('y4_hhid')['hh_u205'])
    screens = {
        R4: read_screen(R4, refresh_path, frame=refresh, ids=refresh['y4_hhid'],
                        columns=['ag2a_01']),
        EXT: read_screen(EXT, ext_path, frame=ext, ids=ext['y4_hhid'],
                         columns=['ag2a_01', 'hh_u205']),
        U2: pad(read_screen(U2, u2_path, frame=u2, ids=u2['y4_hhid'],
                            columns=variables.values()), refresh['y4_hhid']),
    }
    season = 'long rainy season 2014'
    df = finish('2014-15', spine, screens, [
        *u2_questions(U2, variables, long_rains=season, blank='unobserved'),
        roster_gate(Source(R4, 'ag2a_01', season=season, blank='unobserved'),
                    Source(EXT, 'ag2a_01', season=season, skip=route(('hh_u205', [2])),
                           ask=route(('hh_u205', [1])))),
    ])
    # The routing variable is the household form's, merged onto ag_filters above.
    df['Routing'] = df['Routing'].str.replace(f'{EXT}.hh_u205', f'{U2}.hh_u205', regex=False)
    return df


def build_folder():
    cover = raw('../Data/upd4_hh_a.dta')
    # One line per tracked person's household; (round, r_hhid) is the household.
    spine = {r: pd.unique(cover.loc[cover['round'].eq(r), 'r_hhid']) for r in (1, 2, 3, 4)}
    df = pd.concat([f(spine[r]) for r, f in enumerate((round_1, round_2, round_3, round_4), 1)])
    df['Derivation'] = df['Derivation'].astype('string')
    return df


if __name__ == '__main__':
    to_parquet(build_folder(), 'farm_participation.parquet')
