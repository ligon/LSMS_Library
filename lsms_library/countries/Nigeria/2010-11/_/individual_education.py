"""Legacy Nigeria W1 post-harvest individual_education producer.

This script reads sect2a_harvestw1.dta for t=2011Q1 at (hhid, indiv)
grain. The normal Wave getter uses data_info.yml instead, which serves
both PH and PP under distinct visits.

s2aq9 is highest educational level completed. The separate s2aq10
question is highest qualification attained. The PH export has 643
attainment answers, including 274 rows labelled YES to presently being
in school and 158 labelled NO to new household membership. These counts
describe the export, not the questionnaire's printed skip rules (#1281).
"""
import sys
import pandas as pd

sys.path.append('../../../_/')
from lsms_library.local_tools import df_data_grabber, to_parquet


def extract_string(x):
    try:
        return x.split('. ')[-1].title()
    except AttributeError:
        return ''


idxvars = dict(
    i='hhid',
    t=('hhid', lambda x: '2011Q1'),
    pid='indiv',
)

myvars = dict(
    Attainment=('s2aq9', lambda s: extract_string(s)),
)

df = df_data_grabber(
    '../Data/Post Harvest Wave 1/Household/sect2a_harvestw1.dta',
    idxvars, **myvars,
)
df = df.rename(columns={'Attainment': 'Educational Attainment'})
df = df.replace('', pd.NA).sort_index().dropna(how='all')

to_parquet(df, 'individual_education.parquet')
