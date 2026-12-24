# Formatting functions for CotedIvoire 1987-88.  See _/CONTENTS.org, "Ages of babies, 1985-89".
from pathlib import Path

import pandas as pd

import lsms_library._formatting_leaf as _formatting_leaf
import lsms_library.local_tools as tools

# Relationship codes 7 and 10 (../../_/cotedivoire_roster.py), loaded by path.
_serve_relationship = _formatting_leaf.load_callable(
    Path(__file__).absolute().parents[2] / '_' / 'cotedivoire_roster.py', 'serve')

#: The survey's first year, for a person whose age only the birth year gives.
INTERVIEW_YEAR = 1987


def Age(value):
    '''[AGEY, AGEM, YB]: age in completed years.

    AGEY as recorded.  Only a person without it takes the age in months (question 6
    asks "ans et mois" under five, and a baby can have the months alone) or, with
    neither, the birth year (YB, two digits).
    '''
    years, months, born = value
    if pd.notna(years):
        return years
    return tools.age_handler(age=months / 12, y=1900 + born, interview_year=INTERVIEW_YEAR)


def household_roster(df):
    '''Serve codes 7 and 10 by the person's parents and spouse, with their keys.'''
    return _serve_relationship(df, '1987-88')
