"""Wave-level formatting helpers for Uganda 2011-12.

Reconstructs ``Age`` from h2q9a/b/c via the shared ``age_handler``
glue in ``../../_/_age_helpers.py``.  GH #177.

Serves ``Age`` NA where the stated age is 99 and the birth year is blank or
9999 (GH #2068, ruling U14, 2026-12-19): the registered derivation
``Uganda::household_roster::age-99-unknown``, this wave only.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

from lsms_library.local_tools import format_id

import lsms_library.local_tools as _tools

_HELPERS = Path(__file__).resolve().parent.parent.parent / "_" / "_age_helpers.py"
_spec = importlib.util.spec_from_file_location("_uganda_age_helpers", _HELPERS)
_mod = importlib.util.module_from_spec(_spec)
_tools._exec_declared_source_module(_spec, _mod)

_EDU_HELPERS = Path(__file__).resolve().parent.parent.parent / "_" / "_education_helpers.py"
_edu_spec = importlib.util.spec_from_file_location("_uganda_education_helpers", _EDU_HELPERS)
_edu_mod = importlib.util.module_from_spec(_edu_spec)
_tools._exec_declared_source_module(_edu_spec, _edu_mod)

INTERVIEW_YEAR = 2011


def District(x):
    """``h1aq1`` with its case folded; a blank stays missing (GH #1441).

    Overrides the country-level ``uganda.District``.  This wave types the district
    name in mixed case, 125 spellings of 106 names (``KAMPALA`` / ``kampala``), so
    ``reduce_to_agreed`` blanked ``District`` for 9 clusters whose households
    disagree about nothing else, and one district split into several market labels.
    Upper case is the wave's majority form and what 2010-11 writes.
    """
    x = format_id(x)
    return None if x is None else x.upper()


#: The registry key of the unknown-age decode (Uganda/_/derivations.yml).
KEY_AGE_99_UNKNOWN = 'Uganda::household_roster::age-99-unknown'

#: The stated age (h2q8) this wave's interviewers wrote for an unknown age.
#: GSEC2.dta labels neither h2q8 nor h2q9c and no document names 99; the
#: evidence is the distribution (CONTENTS.org, "2011-12 ages of 99").
UNKNOWN_AGE = 99


def Age(value):
    return _mod.age_components(value)


def unknown_age_rows(stated_age, birth_year):
    """True where the stated age is 99 and no birth year is usable.

    The year is read as ``_age_helpers.clean_year`` reads it, raw or already
    cleaned: blank, 9999, non-numeric or outside 1900-2100 is no year.  The
    ruling says "blank or 9999"; in 2011-12 no age of 99 has a year of the
    other two kinds (pinned by the held test), so the two sets are equal.  The
    four-component ``Age`` contract (GH #1045) is kept: the hook reads the
    cleaned year it already has.
    """
    age = pd.to_numeric(pd.Series(list(stated_age)), errors='coerce')
    no_year = pd.Series([_mod.clean_year(y) is None for y in birth_year], dtype=bool)
    return (age.eq(UNKNOWN_AGE).fillna(False) & no_year).to_numpy(dtype=bool)


def withhold_unknown_age(age, stated_age, birth_year):
    """The registered function of KEY_AGE_99_UNKNOWN: ``Age`` NA on those rows.

    ``age`` is the served age (``age_handler``'s, which is the stated 99 on
    every such row, since no birth year is recorded).  No options, by design.
    """
    age = pd.Series(age)
    return age.mask(unknown_age_rows(stated_age, birth_year))


def household_roster(df):
    comps = df['Age']
    stated = [c[0] for c in comps]
    year = [c[3] for c in comps]
    df = _mod.run_household_roster(df, interview_year=INTERVIEW_YEAR)
    # A baby with no age, born in the year of the household's visit, is 0 (ruling 31(a),
    # @ligon 2026-12-22): one here.  Nobody else's age uses the visit year.
    df['Age'] = [_tools.infant_age(*person) for person in zip(df['Age'], year, df['VisitYear'])]
    df = df.drop(columns='VisitYear')
    hit = unknown_age_rows(stated, year)
    df['Age'] = withhold_unknown_age(pd.to_numeric(df['Age'], errors='coerce'), stated, year).to_numpy()
    df['Derivation'] = pd.Series(np.where(hit, KEY_AGE_99_UNKNOWN, None),
                                 index=df.index, dtype='string')
    return df


def inputs_age_99_unknown(wave):
    """Registry ``inputs`` of KEY_AGE_99_UNKNOWN: the GSEC2 rows decoded, at
    ``(t, i, pid)``, with the stated age and the birth date as recorded."""
    from lsms_library.paths import countries_root
    raw = _tools.get_dataframe(str(Path(countries_root()) / 'Uganda' / wave / 'Data' / 'GSEC2.dta'),
                               convert_categoricals=False)
    rows = raw[unknown_age_rows(raw['h2q8'], raw['h2q9c'])]
    index = pd.MultiIndex.from_arrays(
        [[wave] * len(rows), [format_id(x) for x in rows['HHID']],
         [format_id(x) for x in rows['PID']]], names=['t', 'i', 'pid'])
    return rows[['h2q8', 'h2q9a', 'h2q9b', 'h2q9c']].set_axis(index)


def individual_education(df):
    # GH #171 df_edit hook: fold unlabeled float junk codes -> Unknown.
    return _edu_mod.coerce_unmapped_to_unknown(df)
