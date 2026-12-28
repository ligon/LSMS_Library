"""Build community_prices for Niger ECVMA 2014-15 (GAP C, item-level).

Source: comprixcs07.dta — the community price questionnaire, section CS07
(food/market prices).  One row per (grappe, variety) with up to THREE surveyed
(price, quantity) observations sharing ONE unit column:
  grappe     -> v (the EA/cluster, into the sample() v keyspace via format_id)
  cs07q01    -> j (item, via the shared harmonize_food Preferred Labels)
  cs07q02    -> variety (the variety CODE; its label is Description)
  cs07q03    -> u (the single unit for all three observations, via the u table)
  (cs07q04, cs07q05) (cs07q06, cs07q07) (cs07q08, cs07q09)
             -> the three (Price, Quantity) observation pairs, obs 1 / 2 / 3

Every recorded price of a record's first entry is served (GH #840) — none
averaged.  This script serves passage 1 (visit = 1).  Grappe 212 carries two
questionnaires (numquest 1 and 2) -- a duplicate ENTRY: they agree on the obs-1
Price of all 67 varieties both price.  A slot of the second that repeats a served
row is dropped (117 rows, lossless); the 15 that repeat nothing are not served
either, and the first entry's rows of those records carry
`second_entry_disagrees` (GH #1087; niger.py::derive_cs07_first_entry).  Rows with
no usable price, or a missing-marker unit ('produit absent'/'manquant' ->
'Unknown' since GH #842), are dropped.  This wave has NO price-bearing
observation with a missing unit (measured: 0 of 13,840); the 795 that do are
all in 2011-12.

For 20 reviewed weights reported in Kg we infer Gramme on the individual
slot, leaving the shared source unit intact. Derivation identifies those
slots (GH #2335).

This is a CLUSTER-level feature (no household i): `v` is declared in the index
and is NOT framework-joined.  Index = (t, v, j, u, variety, visit, obs).
"""
import sys

sys.path.append('../../_/')

from lsms_library.local_tools import get_dataframe, to_parquet
from niger import (CS07_TRIPLES, _community_prices_maps,
                   _community_price_triples, _finish_community_prices,
                   derive_cs07_inferred_grams)


item_map, unit_map = _community_prices_maps()

src = get_dataframe('../Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta', convert_categoricals=True)
# Same file, raw codes: the cs07q02 variety CODE (GH #840).
codes = get_dataframe('../Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta', convert_categoricals=False)

# 2014-15: one shared unit column (cs07q03) across the three (price, qty) pairs.
triples = CS07_TRIPLES['2014-15']
df = _community_price_triples(src, item_map, unit_map, triples, codes=codes)
df = derive_cs07_inferred_grams(df, '2014-15')
df = _finish_community_prices(df, '2014-15')

assert len(df) > 0, 'community_prices 2014-15 produced no rows'
to_parquet(df, 'community_prices.parquet')
