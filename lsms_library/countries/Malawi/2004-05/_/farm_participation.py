"""farm_participation, Malawi 2004-05 (IHS2; GH #2211).

IHS2 has no Module X.  Its screens head the agriculture modules of the one
household questionnaire and are released together in ``Filters`` (11,252
households): O01 rainfed crops in the last completed rainy season, R02 a dimba
garden in the last completed dry season, T01 tree crops in the last completed
harvest season, U01 livestock in the last 12 months.  The seasons are the
household's own: Module N's N02 (rainy) and R01 (dry).

The cover (``sec_a``) holds 11,280 households.  The 28 ``Filters`` lacks are
``unobserved``: nothing released says why.  O01's one code 0 has no label and
is ``no-answer`` with its ``Code``.

Not served: N01 ("agricultural activity or do you own agricultural land"),
whose No includes households that then say Yes to O01, R02, T01 and U01; and
``ihs2_ag``, whose flags are computed from the rosters.  See CONTENTS.org.
"""
from pathlib import Path

from lsms_library.farm_participation import (Question, Source, build, check_spine,
                                             load_spine, read_screen)
from lsms_library.local_tools import format_id, get_dataframe, to_parquet

T = '2004-05'
F, N = 'Filters', 'sec_n'


def _raw(path):
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def build_wave():
    cover = _raw('../Data/sec_a.dta')
    filters, module_n = _raw('../Data/Filters.dta'), _raw('../Data/sec_n.dta')
    screens = {
        F: read_screen(F, '../Data/Filters.dta', frame=filters,
                       ids=filters['case_id'].map(format_id),
                       columns=['o01', 'r01', 'r02', 't01', 'u01']),
        N: read_screen(N, '../Data/sec_n.dta', frame=module_n,
                       ids=module_n['case_id'].map(format_id), columns=['n02'])}

    def ask(activity, reference, var, **season):
        return Question(activity, reference, 'agriculture-module',
                        (Source(F, var, absent=(), **season),))

    questions = [
        ask('crops', 'rainy', 'o01', season_var=(N, 'n02')),
        ask('crops', 'dimba', 'r02', season_var='r01'),
        ask('permanent_crops', 'unstated', 't01'),
        ask('livestock', '12_months', 'u01'),
    ]
    df, counts = build(T, cover['case_id'].map(format_id), screens, questions)
    check_spine(T, counts, 0, load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
