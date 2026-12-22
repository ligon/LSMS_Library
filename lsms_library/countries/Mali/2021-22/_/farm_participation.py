"""farm_participation, Mali 2021-22 (EHCVM; GH #2211).

Stage 1 serves one question, 16A.00 ("Au moins 1 mbr MEN cultive terres, au
cours campagne hivernale 2021/22?", 1 Oui / 2 Non): crops / campaign /
plot-roster.  It heads the parcel roster ``s16a``, so it repeats on every
parcel row; no household gives two codes (a second code would be served
``conflict``).  Every interviewed cover household (``s00q08`` 1 or 2; none
is 3) has an ``s16a`` row (GH #2186's clean release; CONTENTS.org).  ``i``
is the raw ``EHCVM21_`` id (GH #1494); the framework walks the approved
panel links to their 2018-19 ids.

Not served (SkunkWorks/farm_participation.org, ruling 11): 17.00 (livestock)
is not released in 2021-22 (``s17`` holds per-species rows only), and the
wave holds no ``s18_1`` (fishing).
"""
import sys
from pathlib import Path

sys.path.append('../../_/')
from mali import ehcvm21_i  # noqa: E402

from lsms_library.farm_participation import (Question, Source, build, check_spine,  # noqa: E402
                                             load_spine, read_screen)
from lsms_library.local_tools import get_dataframe, to_parquet  # noqa: E402

T = '2021-22'
X = 's16a_me_mli2021'


def _raw(path):
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def _i(frame):
    return frame[['grappe', 'menage']].apply(ehcvm21_i, axis=1)


def build_wave():
    cover = _raw('../Data/s00_me_mli2021.dta')
    raw = _raw('../Data/s16a_me_mli2021.dta')
    done = cover['s00q08'].isin({1, 2})            # Rempli (selected / replacement)
    screens = {X: read_screen(X, '../Data/s16a_me_mli2021.dta', frame=raw, ids=_i(raw),
                              columns=['s16aq00'])}
    questions = [Question('crops', 'campaign', 'plot-roster', (Source(X, 's16aq00', season='2021/22'),))]
    df, counts = build(T, _i(cover[done]), screens, questions)
    check_spine(T, counts, int((~done).sum()), load_spine(Path(__file__).resolve().parents[2]))
    return df


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
