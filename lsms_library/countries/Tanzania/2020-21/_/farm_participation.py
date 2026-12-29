"""farm_participation, NPS round 5 (GH #2211): the household form's section U-2.

hh_sec_u2 holds every cover household (4,709; one is blank throughout).
Q7 (fishing) and Q8 (fish trading) are printed and not released.  The form
prints "long rainy season 2014" at Q3, copied from the Year 4 form, so the
long-rains rows have no Season; the short-rains Season is the household's own
answer to ag2a_11, "What year was the last completed short rainy season?".

ag_filters' hh_b1b14 (230 households) asks about parcels "in addition to any
listed above" and is not a screen.  See CONTENTS.org, "farm_participation".
"""
from pathlib import Path

from lsms_library.countries.Tanzania._.tanzania_participation import raw, u2_questions
from lsms_library.farm_participation import build, check_spine, load_spine, read_screen
from lsms_library.local_tools import to_parquet

T, U2 = '2020-21', 'hh_sec_u2'


def build_wave():
    cover = raw('../Data/hh_sec_a.dta')
    path = '../Data/hh_sec_u2.dta'
    frame = raw(path)
    if not cover['int_result'].eq(1).all():
        raise ValueError(f'farm_participation {T}: a cover household is not COMPLETE')
    variables = {'cultivate': 'hh_u201', 'not_cultivated': 'hh_u202', 'long_rains': 'hh_u203',
                 'short_rains': 'hh_u204', 'livestock': 'hh_u206'}
    screen = read_screen(U2, path, frame=frame, ids=frame['y5_hhid'],
                         columns=[*variables.values(), 'ag2a_11'])
    df, counts = build(T, cover['y5_hhid'], {U2: screen},
                       u2_questions(U2, variables, short_rains_var='ag2a_11'))
    check_spine(T, counts, 0, load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
