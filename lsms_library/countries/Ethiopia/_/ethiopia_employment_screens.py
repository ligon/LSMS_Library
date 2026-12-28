"""Link the two ESS household sections for employment_screens (GH #2275).

Section 1 also includes people omitted from the public roster. Section 4
can have a row on which every answer is blank. Neither the roster nor the
job table alone supplies the required population. See the employment
screens ledger §§2–4 and the country notes.
"""

import pandas as pd


# Give a single-wave request the same nullable columns as a slice of
# the full table. Keep each panel's questions under its own field names.
_EARLY = ['ET_hh_s4q' + q for q in '01 04 05 06 07 08 09 20 31 34 37'.split()]
_LATE = ['ET_s4q' + q for q in (
    '00 01 05 07 08 10 12 14 16 17 18 19 20 21 22 23 24 '
    '27 28 29 30 31 32 33 33b 45 48 51 53'
).split()]
_FIRST_PANEL = ['ET_hh_s1q04c', *_EARLY]
_SECOND_PANEL = ['ET_s1q04', 'ET_s1q05', *_LATE]
_QUESTIONS = _FIRST_PANEL + _SECOND_PANEL
_BY_WAVE = {
    '2011-12': _EARLY, '2013-14': _FIRST_PANEL, '2015-16': _FIRST_PANEL,
    '2018-19': _SECOND_PANEL, '2021-22': _SECOND_PANEL,
}
_MARK = 'ET_hh_s4q01'


class EthiopiaScreenError(Exception):
    """An incomplete input must propagate past the missing-wave fallback."""


def employment_screens(df):
    """Retain the union of the served roster and native section 4."""
    # An absent secondary file (the dfs fallback) cannot establish that
    # everyone lacks an interview. Fail before writing an all-absent wave.
    if '_work_line' not in df or df['_work_line'].isna().all():
        raise EthiopiaScreenError('Ethiopia employment_screens requires household section 4')
    if list(df.index.names) != ['t', 'i', 'pid']:
        raise EthiopiaScreenError('Expected Ethiopia interview, household and person keys')
    keys = df.index.to_frame(index=False)
    if not df.index.is_unique or any(
        key.isna().any() or key.astype('string').str.strip().eq('').any()
        for _, key in keys.items()
    ):
        raise EthiopiaScreenError('Ethiopia employment_screens requires one row per person')
    if df['_roster_line'].isna().any():
        raise EthiopiaScreenError('Ethiopia section 4 has a person outside section 1')
    fields = {k for k in df if k.startswith('ET_')}
    waves = keys.t.unique()
    if len(waves) != 1 or waves[0] not in _BY_WAVE or fields != set(_BY_WAVE[waves[0]]):
        raise EthiopiaScreenError('Unexpected Ethiopia employment questions for this wave')

    # These are the same fields as household_roster, including the result
    # of each wave's own Age formatter. A membership answer by itself does
    # not keep a person in the public roster.
    roster = ['Sex', 'Age', 'Relationship']
    roster.append('MonthsAway' if 'MonthsAway' in df else 'WeeksAway')
    on_roster = df[roster].notna().any(axis=1)
    present = df['_work_line'].notna()
    keep = on_roster | present

    out = df.loc[keep].reindex(columns=_QUESTIONS)
    mark = out[_MARK].astype('string').replace('', pd.NA)
    if not mark.dropna().eq('X').all():
        raise EthiopiaScreenError('Unexpected Ethiopia section 4 age marker')
    out[_MARK] = mark
    out = out.astype({q: 'Int16' for q in _QUESTIONS if q != _MARK})
    out.insert(0, 'SectionPresent', present.loc[keep])
    out.insert(0, 'OnRoster', on_roster.loc[keep])
    return out
