#!/usr/bin/env python
"""Tajikistan 2007 life_satisfaction.

Sources: ../Data/r1m9.dta (4,644 regular Round-1 households) and
../Data/sm9.dta (216 disjoint Sughd Oblast households whose Round-1 interviews
were excluded during monitoring and re-collected with the complete Sughd
questionnaire TLSS07HHQSE.pdf in November 2007).  Together these cover all
4,860 positively weighted households in weights.dta / Pov_final.dta with zero
household overlap (GH #2048).

Round-2 revisits (r2m9.dta, 4,490 households -- all a subset of r1m9 with zero
in sm9) do not carry the satisfaction items and remain excluded.

Genuine satisfaction-rating items kept (verified in TLSS07HHQE.pdf pp. 57-58
and TLSS07HHQSE.pdf pp. 57-58 -- identical current-state wording and response
labels across r1m9 and sm9):
  m9aq10 "Overall how satisfied are you with your life?"          -> Domain 'Overall'
  m9aq2  "How satisfied are you with your current financial       -> Domain 'Finances'
          situation?"

Deliberately EXCLUDED (per the #331 brief):
  - m9aq9a/m9aq9b are the 6-step subjective-poverty (Cantril-style) ladder ->
    that is the separate subjective_well_being construct, not a satisfaction rating.
  - m9aq1/m9aq5 (meals/income), m9aq3/m9aq4 (direction/expectation of financial
    situation), m9aq6/m9aq7 (adequacy of food consumption/expenditure), m9aq8/m9aq11
    (concern), m9aq12*-m9aq33* (HFIAS / dietary-diversity / food-security battery),
    and the Module 9b intra-household decision-making block.

Native ordinal labels are preserved verbatim. Non-substantive responses and
missing are dropped. Output is LONG-form, index (t, i, Domain).
"""
import pandas as pd
from lsms_library.local_tools import get_dataframe, format_id, to_parquet

SOURCES = (
    '../Data/r1m9.dta',
    '../Data/sm9.dta',
)

ITEMS = {
    'm9aq10': 'Overall',
    'm9aq2': 'Finances',
}

NON_SUBSTANTIVE = {"don't know", 'refuse to answer'}


def build_life_satisfaction(frames, *, wave='2007'):
    """Combine disjoint Module 9a frames into canonical (t, i, Domain) output."""
    cols = ['hhid'] + list(ITEMS)
    parts = []
    seen_ids = set()
    for frame in frames:
        sub = frame[cols].copy()
        sub['i'] = sub['hhid'].apply(format_id)
        frame_ids = set(sub['i'])
        overlap = seen_ids & frame_ids
        if overlap:
            raise ValueError(
                f"Overlapping household IDs across life_satisfaction sources: {len(overlap)}"
            )
        seen_ids |= frame_ids
        parts.append(sub)

    df = pd.concat(parts, axis=0, ignore_index=True)

    long = df.melt(id_vars='i', value_vars=list(ITEMS),
                   var_name='item', value_name='Satisfaction')
    long['Domain'] = long['item'].map(ITEMS)
    long['Satisfaction'] = long['Satisfaction'].astype(str).str.strip()

    long = long[~long['Satisfaction'].str.lower().isin(NON_SUBSTANTIVE)]
    long = long[~long['Satisfaction'].isin(['nan', 'None', ''])]

    long['t'] = wave

    out = (long[['t', 'i', 'Domain', 'Satisfaction']]
           .drop_duplicates(subset=['t', 'i', 'Domain'])
           .set_index(['t', 'i', 'Domain'])
           .sort_index())
    assert out.index.is_unique, "Non-unique (t, i, Domain) in life_satisfaction 2007"
    return out


if __name__ == '__main__':
    frames = [get_dataframe(src) for src in SOURCES]
    out = build_life_satisfaction(frames, wave='2007')
    to_parquet(df=out, fn='life_satisfaction.parquet')
