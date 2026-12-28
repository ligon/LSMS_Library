"""Nigeria GHS-Panel hooks shared by the paired visit forms."""


def employment_screens(df):
    """Keep the served roster and all work records linked to a native member.

    The two YAML subframes are outer-joined at (t, i, pid), before the
    household ID walk and sample join. Member line numbers show whether
    each source has a row even when every selected answer is blank.
    """
    if not {'_native_member', '_section_member'} <= set(df):
        raise RuntimeError('Nigeria employment screens require both source sections')
    if not df.index.is_unique or df.index.to_frame(index=False).isna().any().any():
        raise RuntimeError('Nigeria employment screens need unique, complete member keys')
    if df['_native_member'].isna().any():
        raise RuntimeError('Nigeria work record without a native roster member')

    # Mirror household_roster.py's all-blank cut before age handling.
    # W2 includes housing. Its one empty planting record still has a job.
    roster = df.filter(regex='^_roster_')
    on_roster = roster.notna().any(axis=1)
    present = df['_section_member'].notna()
    keep = on_roster | present
    # All recorded codes, including years of last work, fit signed Int16.
    # Retain blanks at this grain before pooling the ten questionnaires.
    answers = df.loc[keep, df.columns.str.startswith('NG_')].astype('Int16')
    answers.insert(0, 'SectionPresent', present.loc[keep].astype('boolean'))
    answers.insert(0, 'OnRoster', on_roster.loc[keep].astype('boolean'))
    return answers
