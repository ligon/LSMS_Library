"""farm_participation, Malawi 2024-25 (IHS6 and IHPS; GH #2211).

Module X ships as two files, one per form: ``Cross_Sectional/hh_mod_x``
(12,888 rows: X03 rainy, X05 dimba, X06 permanent crops, X07 livestock, X09
fishing, X09b own or cultivate in the past 5 rainy or dimba seasons, asked if
No to X03 and X05; X02 / X04 the household's last completed seasons) and
``Panel/hh_mod_x_24`` (2,763 IHPS households: X10 rainy 2023/24, X11
livestock, X14 dimba 2024, X15 permanent crops, X16 fish capture or farming,
X19b past 5 seasons, asked if No to X10 and X14).  The form still prints a
PANEL VISIT 2 column (X13-X19b), but the 2024 IHPS made one visit ("in 2024,
households were each visited once", ``ihps_bid.pdf`` p. 35, quoted in
``_/recall.yml``), so every question is served at ``visit`` 1 (ruling G1 on PR
#2267, 2026-12-22).  X15 and X19b then ask what X06 and X09b ask, so each pair
is one question with two sources, as rainy, livestock and fishing already are;
a household answers in its own file only, so no answer is lost.  X14
("cultivate", dimba 2024) stays its own question beside X05 ("own or
cultivate").

Two idiosyncrasies (SkunkWorks/farm_participation.org section 1.3):

- GH #2185 / ruling 5: 3,296 cross-section rows have a blank ``case_id``; the
  cover ``hh_mod_a_filt`` bridges ``HHID`` to ``case_id`` one-to-one, and
  agrees with every keyed row.  Every one is bridged before ``cs-24-``.
- Ruling 4: the 815 households IHPS 2024 refreshed from IHS6 (blank
  ``y4_hhid``) are released twice, in both files.  ``sample()`` serves them
  under their IHS6 ``i``; they take the PANEL copy's questions and seasons
  under that ``i``.  The five shared answers are asserted equal; the
  cross-section copy's X02, X04 and X09b are asserted blank (the panel copy
  carries their X19b), so dropping that copy loses no answer.

X09c / X19c (which of the past 5 seasons) are withheld (ruling 10).
A household answers the form of its file; the other form's questions are
``not-asked``, with ``Routing`` naming that file.
"""
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[2] / '_'))
from malawi import CS_24, _crop_2024_covers  # noqa: E402

import pandas as pd  # noqa: E402

from lsms_library.farm_participation import (Question, Screen, Source,  # noqa: E402
                                             assert_copies_equal, bridge_ids, build,
                                             check_spine, load_spine, read_screen, route)
from lsms_library.local_tools import format_id, get_dataframe, to_parquet  # noqa: E402

T = '2024-25'
XS, PN = 'Cross_Sectional/hh_mod_x', 'Panel/hh_mod_x_24'
SHARED = [('hh_x03', 'hh_x10'), ('hh_x05', 'hh_x14'), ('hh_x06', 'hh_x15'),
          ('hh_x07', 'hh_x11'), ('hh_x09', 'hh_x16')]


def _raw(path):
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def build_wave():
    xs_cover = _raw('../Data/Cross_Sectional/hh_mod_a_filt.dta')
    pn_cover = _raw('../Data/Panel/hh_mod_a_filt_24.dta')
    xs_ids, pn_ids, refresh = _crop_2024_covers(xs_cover, pn_cover, table='farm_participation')
    xs_raw = _raw('../Data/Cross_Sectional/hh_mod_x.dta')
    pn_raw = _raw('../Data/Panel/hh_mod_x_24.dta')

    bridge = dict(zip(xs_cover['HHID'].map(format_id).tolist(), list(xs_ids)))
    if len(bridge) != len(xs_cover):
        raise ValueError('Malawi 2024-25 farm_participation: the cover repeats an HHID')
    bridged = bridge_ids(pd.Series([format_id(v) for v in xs_raw['case_id']], index=xs_raw.index),
                         pd.Series([format_id(v) for v in xs_raw['HHID']], index=xs_raw.index),
                         bridge)
    xs = read_screen(XS, '../Data/Cross_Sectional/hh_mod_x.dta', frame=xs_raw, ids=CS_24 + bridged,
                     columns=['hh_x02', 'hh_x03', 'hh_x04', 'hh_x05', 'hh_x06', 'hh_x07', 'hh_x09',
                              'hh_x09b'])
    served_pn = pn_raw['y5_hhid'].map(format_id).map(lambda h: CS_24 + refresh[h] if h in refresh else h)
    pn = read_screen(PN, '../Data/Panel/hh_mod_x_24.dta', frame=pn_raw, ids=served_pn,
                     columns=['hh_x04', 'hh_x10', 'hh_x11', 'hh_x14', 'hh_x15', 'hh_x16', 'hh_x19b'])

    twice = [CS_24 + case_id for case_id in refresh.values()]
    assert_copies_equal(xs, pn, SHARED, households=twice)
    if xs.frame.loc[twice, ['hh_x02', 'hh_x04', 'hh_x09b']].notna().any().any():
        raise ValueError('Malawi 2024-25 farm_participation: the cross-section copy of a '
                         'refreshed household carries X02, X04 or X09b (ruling 4 assumed none)')
    if pn.frame['hh_x04'].notna().any():
        raise ValueError('Malawi 2024-25 farm_participation: panel X04 is recorded; the panel '
                         'dimba season can no longer be read from X14\'s wording')
    xs = Screen(xs.name, xs.frame.drop(index=twice), xs.labels)

    questions = [
        Question('crops_or_land', 'rainy', 'cover',
                 (Source(XS, 'hh_x03', season_var='hh_x02'), Source(PN, 'hh_x10', season='2023/24'))),
        Question('crops_or_land', 'dimba', 'cover', (Source(XS, 'hh_x05', season_var='hh_x04'),)),
        Question('permanent_crops', '12_months', 'cover', (Source(XS, 'hh_x06'), Source(PN, 'hh_x15'))),
        Question('livestock', '12_months', 'cover', (Source(XS, 'hh_x07'), Source(PN, 'hh_x11'))),
        Question('fishing', '12_months', 'cover', (Source(XS, 'hh_x09'), Source(PN, 'hh_x16'))),
        Question('crops_or_land', 'past_5_seasons', 'cover',
                 (Source(XS, 'hh_x09b', skip=route(('hh_x03', [1]), ('hh_x05', [1])),
                         ask=route(('hh_x03', [2]), ('hh_x05', [2]))),
                  Source(PN, 'hh_x19b', skip=route(('hh_x10', [1]), ('hh_x14', [1])),
                         ask=route(('hh_x10', [2]), ('hh_x14', [2])))), retrospective=True),
        Question('crops', 'dimba', 'cover', (Source(PN, 'hh_x14', season='2024'),)),
    ]
    spine = list(CS_24 + xs_ids) + list(pn_ids[~pn_ids.isin(list(refresh))])
    df, counts = build(T, spine, {XS: xs, PN: pn}, questions)
    check_spine(T, counts, 0, load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
