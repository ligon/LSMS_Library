"""Build community_prices for Niger ECVMA 2014-15 (GAP C, item-level).

Sources: comprixcs07.dta (passage 1) and COMPRIXC07P2.dta (passage 2),
community prices, section CS07. Each questionnaire has one row per variety
with up to THREE surveyed
(price, quantity) observations sharing ONE unit column:
  grappe     -> v (the EA/cluster, into the sample() v keyspace via format_id)
  cs07q01    -> j (item, via the shared harmonize_food Preferred Labels)
  cs07q02    -> variety (the variety CODE; its label is Description)
  cs07q03    -> u (the single unit for all three observations, via the u table)
  (cs07q04, cs07q05) (cs07q06, cs07q07) (cs07q08, cs07q09)
             -> the three (Price, Quantity) observation pairs, obs 1 / 2 / 3

In passage 1 (visit = 1), one community carries two questionnaires
identified as duplicate entries. They agree on the obs-1
Price of all 67 varieties both price.  A slot of the second that repeats a served
row is dropped (117 rows, lossless); the 15 that repeat nothing are not served
either, and the first entry's rows of those records carry
`second_entry_disagrees` (GH #1087, niger.py::derive_cs07_first_entry).

In passage 2 (visit = 2), the two questionnaires in a different community
agree on only three of 17 shared slots. Keep both, numbering the second
form's slots from 4. All 64 readings there carry an unknown disagreement
flag. Both visits drop unusable prices and missing-marker units.

For 20 reviewed weights in visit 1 and 43 in visit 2, infer Gramme on the
individual slot. Keep the shared source unit in derivation_inputs (#2335).
Apply the separate full-tiya decision (#2636) across both visits, retaining
the recorded basis for every revised quantity and unit.

This is a CLUSTER-level feature (no household i): `v` is declared in the index
and is NOT framework-joined.  Index = (t, v, j, u, variety, visit, obs).
"""
import sys

import pandas as pd

sys.path.append('../../_/')

from lsms_library.local_tools import get_dataframe, to_parquet
from niger import (CS07_TRIPLES, _community_prices_maps,
                   _community_price_triples, _cs07_2014_visit2, _finish_community_prices,
                   derive_cs07_inferred_grams, derive_cs07_tiya_weights)


item_map, unit_map = _community_prices_maps()

first_path = '../Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta'
src = get_dataframe(first_path, convert_categoricals=True)
# Same file, raw codes: the cs07q02 variety CODE (GH #840).
codes = get_dataframe(first_path, convert_categoricals=False)

# 2014-15: one shared unit column (cs07q03) across the three (price, qty) pairs.
triples = CS07_TRIPLES['2014-15']
df = _community_price_triples(src, item_map, unit_map, triples, codes=codes)
df = derive_cs07_inferred_grams(df, '2014-15')

second_path = '../Data/NER_2014_ECVMA-II_v02_M_STATA8/COMPRIXC07P2.dta'
second = _cs07_2014_visit2(get_dataframe(second_path, convert_categoricals=True),
                           get_dataframe(second_path, convert_categoricals=False),
                           item_map, unit_map)
second = derive_cs07_inferred_grams(second, '2014-15')
df = pd.concat([df, second.drop(columns='source_row')], ignore_index=True)
df = derive_cs07_tiya_weights(df, '2014-15')
df = _finish_community_prices(df, '2014-15')

assert len(df) > 0, 'community_prices 2014-15 produced no rows'
to_parquet(df, 'community_prices.parquet')
