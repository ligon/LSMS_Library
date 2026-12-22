"""farm_participation, Malawi 2016-17 (IHS4 and IHPS; GH #2211).

Module X ships as two files, one per form: ``Cross_Sectional/hh_mod_x``
(12,447 IHS4 households: X03 rainy, X05 dimba, X06 permanent crops, X07
livestock, X09 fishing; X02 / X04 record the household's last completed rainy
and dimba seasons) and ``Panel/hh_mod_x_16`` (2,508 IHPS households).  The
form prints the cross-section column and two panel columns: VISIT 1 (X10
rainy 2015/16, X11 livestock, X16 fishing) and VISIT 2 (X18 dimba 2016, X19
permanent crops, X22 fishing), the page IHPS 2013 used.  A household answers
the form of its file; the other form's questions are ``not-asked``, with
``Routing`` naming the file it answered (the release carries no ``hh_x01``).

Against the form, the file answers X16 for 1,198 of the 1,204 Panel B
households and X22 for all 2,508; both rows are served (ruling 3) and the 66
households whose two answers differ are counted in attrs (ruling 6).  The 6
blank Panel B X16 are ``unobserved`` (ruling Q1 (b), 2026-12-22): the form
routes Panel B past X16, but 1,198 of its 1,204 households answer it, so a
blank there is not evidence the question was skipped.  A blank Panel A X16 is
``no-answer``.

``interview_status`` (the panel cover's) takes 1 and 2 (Panel A / B, two
visits), 3 and 4 (combined visit), and 5, "Panel A - Only Visit 1", on 22
households.  No visit 2 took place for code 5 (``interviewdate_v2`` is blank
on all 22), so the visit-2 answers the release fills for them (22 No to each
of X18, X19 and X22) are not evidence: they are blanked here and served
``unobserved`` (ruling F1 on PR #2267, 2026-12-22).  That leaves 65 of the 66
fishing disagreements.  The Module X copy of ``interview_status`` differs from
the cover's on 2 households (1 and 3 against 2 and 4, where ``qx_type`` says
Panel B), never on code 5; the cover's is read.

Mapping and rulings: SkunkWorks/farm_participation.org.
"""
from pathlib import Path

from lsms_library.farm_participation import (Question, Source, build, check_spine,
                                             load_spine, read_screen, route)
from lsms_library.local_tools import format_id, get_dataframe, to_parquet

T = '2016-17'
XS, PN = 'Cross_Sectional/hh_mod_x', 'Panel/hh_mod_x_16'
ONLY_VISIT_1 = 5
VISITED = route(('interview_status', [1, 2, 3, 4]))
VISIT_2 = ['hh_x18', 'hh_x19', 'hh_x22']


def _raw(path):
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def build_wave():
    xs_cover = _raw('../Data/Cross_Sectional/hh_mod_a_filt.dta')
    pn_cover = _raw('../Data/Panel/hh_mod_a_filt_16.dta')
    xs_raw = _raw('../Data/Cross_Sectional/hh_mod_x.dta')
    pn_raw = _raw('../Data/Panel/hh_mod_x_16.dta')
    refused = int(pn_cover['interview_status'].isin([7, 8]).sum())
    pn_cover = pn_cover.loc[~pn_cover['interview_status'].isin([7, 8])]
    spine = list('cs-17-' + xs_cover['case_id'].map(format_id)) + list(pn_cover['y3_hhid'].map(format_id))
    status = pn_raw['y3_hhid'].map(format_id).map(
        dict(zip(pn_cover['y3_hhid'].map(format_id), pn_cover['interview_status'])))
    if not status.isin([1, 2, 3, 4, ONLY_VISIT_1]).all():
        raise ValueError(f'Malawi {T} farm_participation: a panel Module X household whose '
                         f'cover interview_status is not 1-5')
    unvisited = status.eq(ONLY_VISIT_1)
    pn_raw = pn_raw.assign(interview_status=status,
                           **{v: pn_raw[v].where(~unvisited) for v in VISIT_2})
    screens = {
        XS: read_screen(XS, '../Data/Cross_Sectional/hh_mod_x.dta', frame=xs_raw,
                        ids='cs-17-' + xs_raw['case_id'].map(format_id),
                        columns=['hh_x02', 'hh_x03', 'hh_x04', 'hh_x05', 'hh_x06', 'hh_x07', 'hh_x09']),
        PN: read_screen(PN, '../Data/Panel/hh_mod_x_16.dta', frame=pn_raw,
                        ids=pn_raw['y3_hhid'].map(format_id),
                        columns=['qx_type', 'interview_status', 'hh_x10', 'hh_x11', 'hh_x16',
                                 'hh_x18', 'hh_x19', 'hh_x22']),
    }
    questions = [
        Question('crops_or_land', 'rainy', 'cover',
                 (Source(XS, 'hh_x03', season_var='hh_x02'), Source(PN, 'hh_x10', season='2015/16'))),
        Question('crops_or_land', 'dimba', 'cover', (Source(XS, 'hh_x05', season_var='hh_x04'),)),
        Question('permanent_crops', '12_months', 'cover', (Source(XS, 'hh_x06'),)),
        Question('livestock', '12_months', 'cover', (Source(XS, 'hh_x07'), Source(PN, 'hh_x11'))),
        Question('fishing_or_fish_trading', '12_months', 'cover',
                 (Source(XS, 'hh_x09'),
                  Source(PN, 'hh_x16', ask=route(('qx_type', [1]))))),
        Question('crops', 'dimba', 'cover', (Source(PN, 'hh_x18', season='2016', ask=VISITED),),
                 visit=2),
        Question('permanent_crops', '12_months', 'cover', (Source(PN, 'hh_x19', ask=VISITED),),
                 visit=2),
        Question('fishing_or_fish_trading', '12_months', 'cover',
                 (Source(PN, 'hh_x22', ask=VISITED),), visit=2),
    ]
    df, counts = build(T, spine, screens, questions)
    check_spine(T, counts, refused, load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
