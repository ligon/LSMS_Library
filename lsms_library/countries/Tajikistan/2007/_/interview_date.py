#!/usr/bin/env python
"""Tajikistan 2007 interview dates.

Sources: ../Data/r1m0.dta (4,644 regular Round-1 households, Sep-Nov 2007;
1 unparseable Sept 31 record dropped -> 4,643 rows) and ../Data/sm0.dta (216
disjoint re-collected Sughd households, all valid Nov 2007 dates -> 216 rows).
Together these cover 4,859 of the 4,860 sampled households with zero overlap
(GH #2048).

Neither cover file carries a year column; both Round 1 (Sep-Oct 2007) and the
Sughd re-collection (Nov 2007) were fielded in 2007 (confirmed in
2007/Documentation/ddi-documentation-english_microdata-72.pdf p. 5 and
Tajikistan/_/CONTENTS.org), so year=2007 is hardcoded.  Household id is `hhid`
(matches sample()'s `i`).  timehour/timemin ignored.
"""
import sys
sys.path.append('../../../_')
import pandas as pd
from lsms_library.local_tools import df_data_grabber, to_parquet

SOURCES = (
    '../Data/r1m0.dta',
    '../Data/sm0.dta',
)

idxvars = dict(t=('hhid', lambda x: '2007'),
               i='hhid')
myvars = dict(day='dateday',
              month='datemont')


def build_interview_date(frames, *, year=2007):
    """Combine disjoint cover-sheet frames into canonical (t, i) Int_t output."""
    seen_keys = set()
    for frame in frames:
        keys = set(frame.index)
        overlap = seen_keys & keys
        if overlap:
            raise ValueError(
                f"Overlapping (t, i) keys across interview_date sources: {len(overlap)}"
            )
        seen_keys |= keys

    df = pd.concat(frames, axis=0)
    # No year column in the sources: both Round 1 and Sughd re-collection ran in 2007.
    df['Int_t'] = pd.to_datetime(
        dict(year=year, month=df['month'], day=df['day']),
        errors='coerce',
    )
    df = df.drop(columns=['day', 'month']).dropna().sort_index()
    assert df.index.is_unique, "Non-unique (t, i) in interview_date 2007"
    return df


if __name__ == '__main__':
    frames = [df_data_grabber(src, idxvars, **myvars) for src in SOURCES]
    df = build_interview_date(frames, year=2007)
    to_parquet(df, 'interview_date.parquet')
