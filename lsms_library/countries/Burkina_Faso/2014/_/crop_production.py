"""Build crop_production for Burkina Faso 2014 (EMC): the source-only crop table.

GH #824 (a), ruling @ligon 2026-12-01: "Approve the proposed source-only crop table for
Burkina Faso 2014 (EMC), as measured on 2026-11-26."  One served row per recorded crop
line of emc2014_agri_caracteristiques_cultures.dta, every value as recorded; the
cover-only rows of households with no crop line are not served.  The adapter, and what
each column is, is ``mapping.adapt_emc_crops`` (see the block comment above it); this
driver only reads, checks and writes.

Index (t, i, plot_id, crop, u, condition, production_obs), as in 2018-19 and 2021-22:
i = 'EMC_' + zd + menage.zfill(3) (GH #1244); plot_id = 'Y02=<n>', the crop file's own
parcel ordinal, joined to no parcel file (the plot-area join is held); condition is
'unknown_condition' (neither block asks a state); production_obs is the constructed
'row:<source_fingerprint>:<n>'.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.ehcvm import served_unit_labels
from lsms_library.local_tools import get_categorical_mapping, get_dataframe, to_parquet
from mapping import EMC_CROP_SOURCE, adapt_emc_crops, emc_crop_lines, emc_crop_observations

SOURCE = '../Data/emc2014_agri_caracteristiques_cultures.dta'
assert SOURCE.endswith(EMC_CROP_SOURCE)

# Default utf-8 read: the crop and unit labels keep their accents (as harmonize_food keys).
labelled = get_dataframe(SOURCE, convert_categoricals=True)
codes = get_dataframe(SOURCE, convert_categoricals=False)
observations = emc_crop_observations(len(codes), SOURCE, script_path=__file__)
crop_map = get_categorical_mapping(tablename='harmonize_food', idxvars='Original Label',
                                   **{'Preferred Label': 'Preferred Label'})

df = adapt_emc_crops(labelled, codes, observations, crop_map=crop_map,
                     served_units=lambda labels: served_unit_labels('Burkina_Faso', labels))

# Conservation against the held file: every line once, every amount as recorded.
line = emc_crop_lines(codes)
raw = codes.loc[line]
assert len(df) == int(line.sum()), 'crop_production 2014: a crop line was lost'
for col, field in (('Quantity', 'Y09A'), ('KgFactor', 'Y09C'), ('Quantity_sold', 'Y22A'),
                   ('KgFactor_sold', 'Y22C'), ('Value_sold', 'Y23')):
    served = df[col].astype('float64').to_numpy()
    source = pd.to_numeric(raw[field], errors='coerce').astype('float64').to_numpy()
    assert ((served == source) | (pd.isna(served) & pd.isna(source))).all(), \
        f'crop_production 2014: {col} is not {field} line for line'
to_parquet(df, 'crop_production.parquet')
