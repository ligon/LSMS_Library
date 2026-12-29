"""Cote d'Ivoire 1985-89: a baby with an age in months alone is 0 (issue 2342).

Question 6 of the roster asks for "ans et mois" under five.  A baby can have the months
and a blank year.  Such a person, or one with neither whose birth year settles it, takes
the age ``age_handler`` gives; an age in years is served as filed.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.local_tools import get_formatting_functions
from lsms_library.paths import countries_root

NONE = float('nan')
ROOT = countries_root() / 'CotedIvoire'

#: wave: (roster file, survey's first year, ages filled, served without one, blank records)
WAVES = {
    '1985-86': ('F01A.DAT', 1985, 92, 1, 0),
    '1986-87': ('F01A.DAT', 1986, 53, 0, 0),
    '1987-88': ('F01A.DAT', 1987, 59, 0, 0),
    '1988-89': ('SEC01A.DAT', 1988, 34, 0, 1),
}


@pytest.mark.parametrize('wave', WAVES)
def test_the_age_rule(wave):
    year = WAVES[wave][1] - 1900
    age = get_formatting_functions(ROOT / wave / '_' / 'mapping.py', 'mapping')['Age']
    people = [  # AGEY, AGEM, YB, served
        (NONE, 0.0, NONE, 0), (NONE, 11.0, NONE, 0), (NONE, 11.0, year - 1, 0),
        (NONE, 12.0, NONE, 1), (NONE, 30.0, NONE, 2),   # in no file so far
        (NONE, NONE, year, 0),                  # the birth year alone
        (NONE, NONE, year - 3, 3),
        (NONE, NONE, year + 1, None),           # born after the survey's first year
        (NONE, NONE, NONE, None),
        (0.0, 7.0, year, 0), (3.0, 11.0, year - 40, 3), (4.0, NONE, NONE, 4),
        (40.0, 6.0, year - 41, 40), (99.0, NONE, 10.0, 99), (130.0, NONE, 10.0, 130),
    ]
    served = [age(pd.Series(p[:3], index=['AGEY', 'AGEM', 'YB'])) for p in people]
    assert [None if pd.isna(a) else a for a in served] == [p[3] for p in people]


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', WAVES)
def test_only_people_without_an_age_in_years_change(wave):
    file, year, filled, missing, blank = WAVES[wave]
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            raw = local_tools.get_dataframe(str(ROOT / wave / 'Data' / file))
            served = Country('CotedIvoire', preload_panel_ids=False).household_roster(
                waves=[wave]).reset_index()[['i', 'pid', 'Age']]
    except Exception as error:
        problem = type(error).__name__
    else:
        problem = None
    if problem:
        pytest.fail(f'{wave}: could not build the roster: {problem}', pytrace=False)
    # A record with no answer at all is not served.
    empty = raw[['SEX', 'REL', 'AGEY', 'AGEM', 'YB']].isna().all(axis=1)
    blanks, raw = int(empty.sum()), raw[~empty]
    assert blanks == blank
    raw = pd.DataFrame({
        'i': [local_tools.format_id(c) + local_tools.format_id(h, zeropadding=3)
              for c, h in zip(raw['CLUST'], raw['NH'])],
        'pid': [local_tools.format_id(p) for p in raw['PID']],
        'AGEY': raw['AGEY'].to_numpy(dtype=float), 'AGEM': raw['AGEM'].to_numpy(dtype=float),
        'YB': raw['YB'].to_numpy(dtype=float)})
    # Anyone listed twice (1988-89) has an age in years on both lines.
    twice = raw.duplicated(['i', 'pid'], keep=False)
    twice_without = int((twice & raw['AGEY'].isna()).sum())
    assert twice_without == 0
    both = raw[~twice].merge(served, on=['i', 'pid'], how='left', indicator=True)
    absent = int(both['_merge'].ne('both').sum())
    extra = len(served) - raw[['i', 'pid']].drop_duplicates().shape[0]
    assert (absent, extra) == (0, 0)

    age = both['Age'].astype('Float64').to_numpy(dtype=float, na_value=NONE)
    known = both['AGEY'].notna().to_numpy()
    moved = int((age[known] != both.loc[known, 'AGEY'].to_numpy()).sum())
    assert moved == 0
    rest = both[~known].assign(Age=age[~known])
    zero, unknown = int(rest['Age'].eq(0).sum()), int(rest['Age'].isna().sum())
    assert (zero, unknown, len(rest)) == (filled, missing, filled + missing)
    # In months, always under twelve; the others need the birth year.
    in_months = int(rest['AGEM'].between(0, 11).sum())
    by_birth_year = int((rest['AGEM'].isna() & rest['YB'].add(1900).eq(year)).sum())
    assert in_months + by_birth_year == filled
