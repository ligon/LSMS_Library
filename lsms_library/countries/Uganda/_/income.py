#!/usr/bin/env python3
"""
Combine income from different sources to make 'total' household income.
"""

from lsms_library.local_tools import IdWalkError, get_dataframe, id_walk, to_parquet
import lsms_library as ll
import os
import pandas as pd
import numpy as np

# The complete paths also declare the raw siblings to the private Make builder.
income_sources = [
    ('earnings', '../var/earnings.parquet', ['Earnings']),
    ('enterprise_income', '../var/enterprise_income.parquet', ['profits']),
]

uga = ll.Country('Uganda')
income = None
for source, path, cols in income_sources:
    # GH #1062: materialize through the authoritative builder, then retain
    # the raw pre-finalize operands (ledger sections 2/4).
    # Existing Make targets may be valid subset caches; only the ordinary
    # cache path checks and expands their wave coverage.
    original_backend = os.environ.get('LSMS_BUILD_BACKEND')
    try:
        os.environ['LSMS_BUILD_BACKEND'] = 'dvc'
        getattr(uga, source)()
    finally:
        if original_backend is None:
            os.environ.pop('LSMS_BUILD_BACKEND', None)
        else:
            os.environ['LSMS_BUILD_BACKEND'] = original_backend
    per_source = get_dataframe(path)[cols]
    # GH #2095: the legacy wave reader could set id_converted before adding
    # t. Check each country operand separately while a raw wave can still
    # be distinguished from an already walked one (#1245).
    if 'updated_ids' in dir(uga) and uga.updated_ids:
        if any(per_source.index.names.count(key) != 1
               or per_source.index.get_level_values(key).hasnans for key in ('t', 'i')):
            raise IdWalkError(f"Uganda income: incomplete household or wave index in {source}")
        try:
            per_source = id_walk(per_source, uga.updated_ids)
        except IdWalkError:
            raise IdWalkError(
                f"Uganda income: cannot resolve household keys in {source}") from None
    per_source = per_source.sum(axis=1)
    # Collapse duplicate (t, i) rows: source tables carry per-activity rows
    # (multiple enterprises or labor activities per household).  Income is
    # the HH-level total, so sum across activities before combining sources.
    # Without this collapse, `income + income` does a pandas-cartesian on
    # duplicate indices and multiplies duplicates.
    per_source = per_source.groupby(level=list(per_source.index.names)).sum()
    # A household absent from one source earned nothing FROM THAT SOURCE; it
    # does not have undefined total income.  A plain `+` aligns on the
    # intersection and yields NaN -- dropped below -- for every household that
    # is not in every source.  That defect was invisible until GH #772: the
    # earnings table used to carry a row for every (household, wave) pair in
    # the panel, NaN outside the wave the household was actually surveyed in,
    # which `.sum(axis=1)` turned into 0.0 -- so the intersection was very
    # nearly the union.  With those 106,713 phantom rows gone, a plain `+`
    # would silently drop the enterprise-only households they had been
    # standing in for.  All-zero totals are still dropped, below.
    income = per_source if income is None else income.add(per_source, fill_value=0)

income = income.replace(0,np.nan).dropna()

to_parquet(pd.DataFrame({'income':income}), '../var/income.parquet')
