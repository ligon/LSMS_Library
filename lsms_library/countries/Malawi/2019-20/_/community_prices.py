"""Build community_prices for Malawi IHS5 2019-20 (GAP C).

Item-level (t, v, j, u) reference-price feature from the Community
questionnaire Module CK ("Reference prices of selected items", codes
1-51).  IHS5 ships a Cross_Sectional half and a Panel half, each keyed by
its raw ea_id and concatenated into the single 2019-20 wave -- the two
halves carry DISJOINT raw EA ids (the panel EAs are a subset visited in
both rounds).

Source columns are renamed in IHS5: com_ck00a item code (1-51), cka
availability (1=Yes/2=No), ckb surveyed price (MK), ckc number of units
(a free-text string -- coerced to numeric, junk -> NaN), ckd unit code
(1-21).  The served v is ea_id, with the Cross_Sectional half's prefixed
`cs-19-` (below), which is sample().v's keyspace.

v, j, u and column conventions match the IHS3/IHPS waves; v carries no
household i.  See lsms_library/countries/Malawi/_/malawi.py.

The Cross_Sectional half is IHS5's community questionnaire, so its EAs are
IHS5 cross-section EAs and carry their households' `cs-19-` prefix, as
`sample().v` and `cluster_features` do; the Panel half's IHPS EAs stay bare
(GH #1136, ruling 2026-12-11; malawi._CK_PRICE_SOURCES agrees).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet
from malawi import _price_block, assemble_community_prices


WAVE = '2019-20'

pieces = []
for fn, v_prefix in (('../Data/Cross_Sectional/com_ck.dta', 'cs-19-'),
                     ('../Data/Panel/com_ck_19.dta', '')):
    ck = get_dataframe(fn, convert_categoricals=False)
    pieces.append(
        _price_block(ck, ea_col='ea_id', item_col='com_ck00a',
                     price_col='ckb', nunits_col='ckc',
                     unit_col='ckd', avail_col='cka', t=WAVE,
                     v_prefix=v_prefix))

df = assemble_community_prices(WAVE, pieces)

to_parquet(df, 'community_prices.parquet')
