"""farm_participation, Malawi 2010-11 (IHS3 and its IHPS panel subsample; GH #2211).

Module X, ``Full_Sample/Household/hh_mod_x`` (one row per IHS3 household, the
cover's 12,271).  X01 ("is this a panel household?") routes the form: panel
households (X01 Yes, 3,246) answer the panel block (X10 rainy 2009/10, X11
livestock, X13 permanent crops in the last 6 months, X16 fishing) and leave the
cross-section block blank (X03 rainy, X05 dimba, X06 permanent crops, X07
livestock, X09 fishing, with X02 / X04 the household's last completed rainy
and dimba seasons); X01 No households the reverse, with no exception.  So a
blank item is ``not-asked`` where X01 routes past it, ``no-answer`` where X01
routes to it and ``unobserved`` where X01 is blank (4 households, each of which
answered one block).  X14 (a plan to harvest) is out of scope.

``Panel/Household/hh_mod_x`` releases the panel block again for 3,246 of those
households: one answer released twice, asserted equal (ruling 4).  The Full
Sample holds one panel household (X01 Yes) the Panel file lacks.

The agriculture questionnaire asks the livestock question again (Module R,
``ag_r00``, repeated on every animal line and constant within a household).
Its file holds the households that said Yes to a Module X item; every one of
the 1,870 it does not hold answered No to Module X's livestock item, so they
are ``not-asked``.  The Panel copy repeats it for the panel households and is
asserted equal.  From 2016-17 only households answering Yes to X have R
records.  One such household has R No in 2016-17.  The release leaves open
whether the question was asked again.  These later waves serve only X for
livestock (see the 2026-12-27 correction in CONTENTS.org).

Mapping and rulings: SkunkWorks/farm_participation.org.
"""
from pathlib import Path

from lsms_library.farm_participation import (Question, Source, assert_copies_equal, build,
                                             check_spine, load_spine, read_screen, route)
from lsms_library.local_tools import format_id, get_dataframe, to_parquet

T = '2010-11'
X, COPY = 'Full_Sample/Household/hh_mod_x', 'Panel/Household/hh_mod_x'
R, R_COPY = 'Full_Sample/Agriculture/ag_mod_r1', 'Panel/Agriculture/ag_mod_r1'
PANEL_BLOCK = ['hh_x10', 'hh_x11', 'hh_x13', 'hh_x16']


def _raw(path):
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def _one_row(path):
    """Module R's animal lines as one row per household: ``ag_r00`` repeats on
    each line, and a household with two answers would fail the copy check."""
    return _raw(path)[['case_id', 'ag_r00']].drop_duplicates()


def build_wave():
    cover = _raw('../Data/Full_Sample/Household/hh_mod_a_filt.dta')
    raw = _raw('../Data/Full_Sample/Household/hh_mod_x.dta')
    copy = _raw('../Data/Panel/Household/hh_mod_x.dta')
    x = read_screen(X, '../Data/Full_Sample/Household/hh_mod_x.dta', frame=raw,
                    ids=raw['case_id'].map(format_id),
                    columns=['hh_x01', 'hh_x02', 'hh_x03', 'hh_x04', 'hh_x05', 'hh_x06',
                             'hh_x07', 'hh_x09'] + PANEL_BLOCK)
    panel_copy = read_screen(COPY, '../Data/Panel/Household/hh_mod_x.dta', frame=copy,
                             ids=copy['case_id'].map(format_id), columns=PANEL_BLOCK)
    assert_copies_equal(x, panel_copy, [(v, v) for v in PANEL_BLOCK],
                        households=panel_copy.frame.index)
    raw_r = _one_row('../Data/Full_Sample/Agriculture/ag_mod_r1.dta')
    copy_r = _one_row('../Data/Panel/Agriculture/ag_mod_r1.dta')
    r = read_screen(R, '../Data/Full_Sample/Agriculture/ag_mod_r1.dta', frame=raw_r,
                    ids=raw_r['case_id'].map(format_id), columns=['ag_r00'])
    r_copy = read_screen(R_COPY, '../Data/Panel/Agriculture/ag_mod_r1.dta', frame=copy_r,
                         ids=copy_r['case_id'].map(format_id), columns=['ag_r00'])
    assert_copies_equal(r, r_copy, [('ag_r00', 'ag_r00')], households=r_copy.frame.index)
    cross, panel = dict(skip=route(('hh_x01', [1])), ask=route(('hh_x01', [2]))), \
        dict(skip=route(('hh_x01', [2])), ask=route(('hh_x01', [1])))
    questions = [
        Question('crops_or_land', 'rainy', 'cover',
                 (Source(X, 'hh_x03', season_var='hh_x02', **cross),
                  Source(X, 'hh_x10', season='2009/10', **panel))),
        Question('crops_or_land', 'dimba', 'cover', (Source(X, 'hh_x05', season_var='hh_x04', **cross),)),
        Question('permanent_crops', '12_months', 'cover', (Source(X, 'hh_x06', **cross),)),
        Question('permanent_crops', '6_months', 'cover', (Source(X, 'hh_x13', **panel),)),
        Question('livestock', '12_months', 'cover',
                 (Source(X, 'hh_x07', **cross), Source(X, 'hh_x11', **panel))),
        Question('fishing_or_fish_trading', '12_months', 'cover',
                 (Source(X, 'hh_x09', **cross), Source(X, 'hh_x16', **panel))),
        Question('livestock', '12_months', 'agriculture-module',
                 (Source(R, 'ag_r00', absent=route(((X, 'hh_x07'), [2]), ((X, 'hh_x11'), [2]))),)),
    ]
    df, counts = build(T, cover['case_id'].map(format_id), {X: x, R: r}, questions)
    check_spine(T, counts, 0, load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
