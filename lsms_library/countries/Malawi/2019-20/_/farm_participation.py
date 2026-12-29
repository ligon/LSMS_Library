"""farm_participation, Malawi 2019-20 (IHS5 and IHPS; GH #2211).

Module X ships as two files, one per form: ``Cross_Sectional/HH_MOD_X``
(11,434 IHS5 households: X03 rainy, X05 dimba, X06 permanent crops, X07
livestock, X09 "fishing, fish processing or fish trading"; X02 / X04 the
household's last completed rainy and dimba seasons) and ``Panel/hh_mod_x_19``
(3,178 IHPS households).  The panel variable numbers are not the printed
ones: dimba is ``hh_x14`` (printed X14, "[REFERENCE] dry (dimba) season",
the reference being the household's own ``hh_x04``, blank on 500), permanent
crops ``hh_x15`` and fishing ``hh_x16`` (printed X16 is an enumerator item).
The form's PANEL VISIT 2 column holds X13-X16 (X16 "should the visit 2
agriculture questionnaire be administered? ... X13, X14 or X15"), so dimba
and permanent crops are visit 2; rainy, livestock and fishing visit 1.
A household answers the form of its file; the other form's questions are
``not-asked``, with ``Routing`` naming that file.

``interview_status`` (the panel cover's) takes 1 and 2 (Panel A / B, two
visits), 3 and 4 (combined visit), and 5, "Panel A - Only Visit 1", on 22
households.  No visit 2 took place for code 5 (``interviewdate_v2`` is blank
on all 22), so the visit-2 answers the release fills for them (22 No to X15;
X14 is blank on all 22) are not evidence: they are blanked here and served
``unobserved`` (ruling F1 on PR #2267, 2026-12-22).

Mapping and rulings: SkunkWorks/farm_participation.org.
"""
from pathlib import Path

from lsms_library.farm_participation import (Question, Source, build, check_spine,
                                             load_spine, read_screen, route)
from lsms_library.local_tools import format_id, get_dataframe, to_parquet

T = '2019-20'
XS, PN = 'Cross_Sectional/HH_MOD_X', 'Panel/hh_mod_x_19'
ONLY_VISIT_1 = 5
VISITED = route(('interview_status', [1, 2, 3, 4]))
VISIT_2 = ['hh_x14', 'hh_x15']


def _raw(path):
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def build_wave():
    xs_cover = _raw('../Data/Cross_Sectional/hh_mod_a_filt.dta')
    pn_cover = _raw('../Data/Panel/hh_mod_a_filt_19.dta')
    xs_raw = _raw('../Data/Cross_Sectional/HH_MOD_X.dta')
    pn_raw = _raw('../Data/Panel/hh_mod_x_19.dta')
    refused = int(pn_cover['interview_status'].isin([7, 8]).sum())
    pn_cover = pn_cover.loc[~pn_cover['interview_status'].isin([7, 8])]
    spine = list('cs-19-' + xs_cover['case_id'].map(format_id)) + list(pn_cover['y4_hhid'].map(format_id))
    status = pn_raw['y4_hhid'].map(format_id).map(
        dict(zip(pn_cover['y4_hhid'].map(format_id), pn_cover['interview_status'])))
    if not status.isin([1, 2, 3, 4, ONLY_VISIT_1]).all():
        raise ValueError(f'Malawi {T} farm_participation: a panel Module X household whose '
                         f'cover interview_status is not 1-5')
    unvisited = status.eq(ONLY_VISIT_1)
    pn_raw = pn_raw.assign(interview_status=status,
                           **{v: pn_raw[v].where(~unvisited) for v in VISIT_2})
    screens = {
        XS: read_screen(XS, '../Data/Cross_Sectional/HH_MOD_X.dta', frame=xs_raw,
                        ids='cs-19-' + xs_raw['case_id'].map(format_id),
                        columns=['hh_x02', 'hh_x03', 'hh_x04', 'hh_x05', 'hh_x06', 'hh_x07', 'hh_x09']),
        PN: read_screen(PN, '../Data/Panel/hh_mod_x_19.dta', frame=pn_raw,
                        ids=pn_raw['y4_hhid'].map(format_id),
                        columns=['interview_status', 'hh_x04', 'hh_x10', 'hh_x11', 'hh_x14',
                                 'hh_x15', 'hh_x16']),
    }
    questions = [
        Question('crops_or_land', 'rainy', 'cover',
                 (Source(XS, 'hh_x03', season_var='hh_x02'), Source(PN, 'hh_x10', season='2018/19'))),
        Question('crops_or_land', 'dimba', 'cover', (Source(XS, 'hh_x05', season_var='hh_x04'),)),
        Question('permanent_crops', '12_months', 'cover', (Source(XS, 'hh_x06'),)),
        Question('livestock', '12_months', 'cover', (Source(XS, 'hh_x07'), Source(PN, 'hh_x11'))),
        Question('fishing_or_fish_trading', '12_months', 'cover', (Source(XS, 'hh_x09'), Source(PN, 'hh_x16'))),
        Question('crops', 'dimba', 'cover',
                 (Source(PN, 'hh_x14', season_var='hh_x04', ask=VISITED),), visit=2),
        Question('permanent_crops', '12_months', 'cover', (Source(PN, 'hh_x15', ask=VISITED),),
                 visit=2),
    ]
    df, counts = build(T, spine, screens, questions)
    check_spine(T, counts, refused, load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
