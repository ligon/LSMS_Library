#!/usr/bin/env python
from pathlib import Path

import numpy as np
import pandas as pd
from lsms_library.local_tools import df_from_orgfile, get_dataframe, to_parquet


def _aggregate_label_map() -> dict[str, str]:
    cm = df_from_orgfile(
        str(Path(__file__).resolve().with_name('categorical_mapping.org')),
        name='harmonize_food',
    )
    return {
        str(k).strip(): str(v).strip()
        for k, v in zip(cm['Preferred Label'], cm['Aggregate Label'])
        if pd.notna(k)
        and pd.notna(v)
        and str(k).strip()
        and str(v).strip() not in {'', '---', 'x'}
    }


P = []
for t in ['2010-11', '2012-13', '2015-16']:  # ,'2018-19']:
    P.append(get_dataframe('../%s/_/unitvalues.parquet' % t))

p = pd.concat(P, axis=0)

# Eliminate infinities
p = p.replace(np.inf, np.nan)

p = p.rename(columns=_aggregate_label_map())

p.columns.name = 'i'
p = p.T.groupby('i').sum().T

p = p.replace(0, np.nan)

to_parquet(p, '../var/unitvalues.parquet')
