"""farm_participation, Malawi 2013-14 (IHPS; GH #2211).

Module X of the household questionnaire, ``HH_MOD_X_13`` (one row per panel
household, the cover's 4,000).  The form prints two columns, VISIT 1 (X10
rainy 2012/13, X11 livestock, X16 fishing for Panel A) and VISIT 2 (X18 dimba
2013, X19 permanent crops, X22 fishing for Panel B).  ``qx_type`` (1 Panel A,
2 Panel B) routes the two fishing items: X16 is never answered by Panel B nor
X22 by Panel A, so a blank one there is ``not-asked``.  Every other item is
asked of every household that had a visit 2.

``interview_status`` (the cover's) takes 1 and 2 (Panel A / B, two visits), 3
and 4 (combined visit), and 5, "Panel A - Only Visit 1", on 17 households; no
refusal (7 or 8), so no cover household is out of the spine.  No visit 2 took
place for code 5 (its visit-2 time ``hh_a37a_1`` is blank on all 17), so the
visit-2 answers the release fills for them (14 No and 3 blank X18, 17 No X19)
are not evidence: they are blanked here and served ``unobserved`` (ruling F1
on PR #2267, 2026-12-22).  Their X22 stays ``not-asked``: they are Panel A.

Module R of the agriculture questionnaire asks the livestock question again
(``AG_MOD_R1_13.ag_r00``, constant within a household).  All 781 households
its file does not hold answered No to X11, so they are ``not-asked``; a blank
is ``no-answer``.

Mapping and rulings: SkunkWorks/farm_participation.org.
"""
from pathlib import Path

from lsms_library.farm_participation import (Question, Source, build, check_spine,
                                             load_spine, read_screen, route)
from lsms_library.local_tools import format_id, get_dataframe, to_parquet

T = '2013-14'
X, R = 'HH_MOD_X_13', 'AG_MOD_R1_13'
ONLY_VISIT_1 = 5
VISITED = route(('interview_status', [1, 2, 3, 4]))
VISIT_2 = ['hh_x18', 'hh_x19', 'hh_x22']


def build_wave():
    cover = get_dataframe('../Data/HH_MOD_A_FILT_13.dta', convert_categoricals=False,
                          missing_codes=False)
    raw = get_dataframe('../Data/HH_MOD_X_13.dta', convert_categoricals=False,
                        missing_codes=False)
    refused = int(cover['interview_status'].isin([7, 8]).sum())
    spine = cover.loc[~cover['interview_status'].isin([7, 8]), 'y2_hhid'].map(format_id)
    status = raw['y2_hhid'].map(format_id).map(
        dict(zip(cover['y2_hhid'].map(format_id), cover['interview_status'])))
    if not status.isin([1, 2, 3, 4, ONLY_VISIT_1]).all():
        raise ValueError(f'Malawi {T} farm_participation: a Module X household whose cover '
                         f'interview_status is not 1-5')
    unvisited = status.eq(ONLY_VISIT_1)
    raw = raw.assign(interview_status=status, **{v: raw[v].where(~unvisited) for v in VISIT_2})
    x = read_screen(X, '../Data/HH_MOD_X_13.dta', ids=raw['y2_hhid'].map(format_id), frame=raw,
                    columns=['qx_type', 'interview_status', 'hh_x10', 'hh_x11', 'hh_x16', 'hh_x18',
                             'hh_x19', 'hh_x22'])
    raw_r = get_dataframe('../Data/AG_MOD_R1_13.dta', convert_categoricals=False,
                          missing_codes=False)
    r = read_screen(R, '../Data/AG_MOD_R1_13.dta', ids=raw_r['y2_hhid'].map(format_id),
                    frame=raw_r, columns=['ag_r00'])
    panel_a, panel_b = route(('qx_type', [2])), route(('qx_type', [1]))
    questions = [
        Question('crops_or_land', 'rainy', 'cover', (Source(X, 'hh_x10', season='2012/13'),)),
        Question('livestock', '12_months', 'cover', (Source(X, 'hh_x11'),)),
        Question('livestock', '12_months', 'agriculture-module',
                 (Source(R, 'ag_r00', absent=route(((X, 'hh_x11'), [2]))),)),
        Question('fishing_or_fish_trading', '12_months', 'cover',
                 (Source(X, 'hh_x16', skip=panel_a, ask=route(('qx_type', [1]))),)),
        Question('crops', 'dimba', 'cover', (Source(X, 'hh_x18', season='2013', ask=VISITED),),
                 visit=2),
        Question('permanent_crops', '12_months', 'cover', (Source(X, 'hh_x19', ask=VISITED),),
                 visit=2),
        Question('fishing_or_fish_trading', '12_months', 'cover',
                 (Source(X, 'hh_x22', skip=panel_b, ask=route(('qx_type', [2])) + VISITED),),
                 visit=2),
    ]
    df, counts = build(T, spine, {X: x, R: r}, questions)
    check_spine(T, counts, refused, load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
