"""Wave-level formatting helpers for Uganda 2013-14.

Reconstructs ``Age`` from h2q9a/b/c (day/month/year of birth) when the
direct h2q8 is missing.  All sentinel handling and the ``age_handler``
call live in the shared module ``../../_/_age_helpers.py``; this file
just supplies the wave-specific ``INTERVIEW_YEAR``.

GH #177.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import lsms_library.local_tools as _tools

_HELPERS = Path(__file__).resolve().parent.parent.parent / "_" / "_age_helpers.py"
_spec = importlib.util.spec_from_file_location("_uganda_age_helpers", _HELPERS)
_mod = importlib.util.module_from_spec(_spec)
_tools._exec_declared_source_module(_spec, _mod)

INTERVIEW_YEAR = 2013


def Age(value):
    """Pre-process the YAML ``Age:`` list per row (sentinel cleanup)."""
    return _mod.age_components(value)


def household_roster(df):
    """Reduce list-valued ``Age`` to a scalar via age_handler.

    A baby it leaves without an age is 0 if born in the year of the household's visit
    (ruling 31(a), @ligon 2026-12-22).  Seven in ten households were visited in 2014,
    not in ``INTERVIEW_YEAR``; everyone else's age still uses that nominal year.
    """
    birth_years = [parts[3] for parts in df['Age']]
    df = _mod.run_household_roster(df, interview_year=INTERVIEW_YEAR)
    df['Age'] = [_tools.infant_age(*person)
                 for person in zip(df['Age'], birth_years, df['VisitYear'])]
    return df.drop(columns='VisitYear')
