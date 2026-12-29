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


C = []
for t in ['2010-11', '2012-13', '2015-16', '2018-19']:
    C.append(get_dataframe('../%s/_/food_quantities.parquet' % t))

c = pd.concat(C, axis=0)

# Eliminate infinities
c = c.replace(np.inf, np.nan)

c = c.rename(columns=_aggregate_label_map())

c.columns.name = 'i'
c = c.T.groupby('i').sum().T

to_parquet(c, '../var/food_quantities.parquet')
