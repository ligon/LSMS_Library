"""farm_participation, Burkina Faso 2021-22 (EHCVM; GH #2211).

Stage 1 serves one question, 16A.00 ("Au moins 1 mbr MEN cultive terres, au
cours campagne hivernale 2021/22?", 1 Oui / 2 Non): crops / campaign /
plot-roster.  It heads the parcel roster ``s16a``, so it repeats on every
parcel row; no household gives two codes (a second code would be served
``conflict``).  The wave ships two samples in two folders, the panel
(``Data/Panel``, 3,227 households, ``i`` the country ``i``) and the
cross-section (``Data/Cross_Section``, WB 6277, 7,176 households, ``CS_``
ids); each asks 16A.00 of every household and every interviewed cover
household (``s00q08`` 1 or 2; none is 3) has an ``s16a`` row (GH #2186's
clean release; CONTENTS.org).

Not served (SkunkWorks/farm_participation.org, ruling 11): 17.00 (livestock)
is not released in 2021-22 (``s17`` holds per-species rows only), and 18.01
(fishing) has no ``s18q01`` in the cross-section and is blank on every panel
household.
"""
import sys
from pathlib import Path

import pandas as pd

sys.path.append('../../_/')
from burkina_faso import cross_section_i, i  # noqa: E402

from lsms_library.farm_participation import (Question, Source, build, check_spine,  # noqa: E402
                                             load_spine, read_screen)
from lsms_library.local_tools import get_dataframe, to_parquet  # noqa: E402

T = '2021-22'
PN, XS = 'Panel/s16a_me_bfa2021', 'Cross_Section/s16a_me_bfa2021'


def _raw(path):
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def _panel_i(frame):
    return frame[['grappe', 'menage']].apply(i, axis=1)


def _cross_section_i(frame):
    return pd.Series([cross_section_i(g, m) for g, m in zip(frame['grappe'], frame['menage'])],
                     index=frame.index, dtype='string')


def build_wave():
    pn_cover = _raw('../Data/Panel/s00_me_bfa2021.dta')
    xs_cover = _raw('../Data/Cross_Section/s00_me_bfa2021.dta')
    pn_raw = _raw('../Data/Panel/s16a_me_bfa2021.dta')
    xs_raw = _raw('../Data/Cross_Section/s16a_me_bfa2021.dta')
    done = {1, 2}                                  # s00q08: Rempli (selected / replacement)
    not_interviewed = int((~pn_cover['s00q08'].isin(done)).sum() + (~xs_cover['s00q08'].isin(done)).sum())
    spine = (list(_panel_i(pn_cover[pn_cover['s00q08'].isin(done)]))
             + list(_cross_section_i(xs_cover[xs_cover['s00q08'].isin(done)])))
    screens = {
        PN: read_screen(PN, '../Data/Panel/s16a_me_bfa2021.dta', frame=pn_raw,
                        ids=_panel_i(pn_raw), columns=['s16aq00']),
        XS: read_screen(XS, '../Data/Cross_Section/s16a_me_bfa2021.dta', frame=xs_raw,
                        ids=_cross_section_i(xs_raw), columns=['s16aq00']),
    }
    questions = [Question('crops', 'campaign', 'plot-roster',
                          (Source(PN, 's16aq00', season='2021/22'),
                           Source(XS, 's16aq00', season='2021/22')))]
    df, counts = build(T, spine, screens, questions)
    check_spine(T, counts, not_interviewed, load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
