"""W5 household visit clocks, from each round's own household cover."""

import sys

import pandas as pd

sys.path.append('../../_/')
from lsms_library.datetime_parse import assign_datetime, wave_datetime_audit
from lsms_library.local_tools import df_data_grabber, to_parquet
from nigeria import interview_result_label


def cover(path, quarter):
    return df_data_grabber(
        path, dict(i='hhid', t=('hhid', lambda _: quarter)),
        int_t='InterviewStart',
        InterviewResult=('interview_result', interview_result_label),
    )


pp = cover('../Data/Post Planting Wave 5/Household/secta_plantingw5.dta', '2023Q3')
ph = cover('../Data/Post Harvest Wave 5/Household/secta_harvestw5.dta', '2024Q1')
df = pd.concat([pp, ph], axis=0)
# Both exact v02 covers export naive Gregorian text, with recorded seconds.
# The file's visit, not the clock or the outcome, determines its logical round.
df = assign_datetime(df, 'int_t', df['int_t'], calendar='gregorian',
                     format='%Y-%m-%dT%H:%M:%S', country='Nigeria',
                     table='interview_date', wave_folder='2023-24')
df = df.dropna(subset=['int_t'])[['int_t', 'InterviewResult']]
to_parquet(df, 'interview_date.parquet',
           datetime_audit=wave_datetime_audit('Nigeria', 'interview_date', '2023-24'))
