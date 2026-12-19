"""Wave-level formatting helpers for Ethiopia 2011-12.

Falls back to ``age_in_months // 12`` when ``hh_s1q04_a`` (years) is
missing.  All cleanup logic lives in ``../../_/_age_helpers.py``;
see there for why this isn't a wrapper around ``age_handler``.

GH #178.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import lsms_library.local_tools as _tools

_HELPERS = Path(__file__).resolve().parent.parent.parent / "_" / "_age_helpers.py"
_spec = importlib.util.spec_from_file_location("_ethiopia_age_helpers", _HELPERS)
_mod = importlib.util.module_from_spec(_spec)
_tools._exec_declared_source_module(_spec, _mod)


def Age(value):
    return _mod.age_components(value)


def household_roster(df):
    return _mod.run_household_roster(df)
