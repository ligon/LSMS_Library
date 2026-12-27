"""Build community_prices for Niger ECVMA 2011-12 (GAP C, item-level).

Sources: ecvmacoms07_p1.dta (passage 1) + ecvmacoms07_p2.dta (passage 2) — the
community price questionnaire section CS07 (food/market prices), collected in
both field passages.  Layout differs from 2014-15: each of the THREE surveyed
observations is a (price, quantity, UNIT) triple with its OWN unit column:
  grappe                    -> v (EA/cluster, into the sample() v keyspace)
  cs07q01                   -> j (item, via the shared harmonize_food labels)
  (cs07q03, cs07q04, cs07q05)  observation 1 (Price, Quantity, unit)
  (cs07q06, cs07q07, cs07q08)  observation 2
  (cs07q09, cs07q10, cs07q11)  observation 3

Both passages are read, and every recorded price of a record's first entry is
served (GH #840) — none averaged: `variety` is the cs07q02 variety code, `visit`
the passage (p1 = 1, p2 = 2), `obs` the observation slot 1 / 2 / 3.
Passage 2 re-ships 150 of its 232 grappes as a second block -- a duplicate
ENTRY, not a second reading: 13,478 of its 13,500 rows are byte-identical and
dropped, and of the 22 that differ, every melted slot that repeats a served
row is dropped too (17 rows; both drops lossless).  The 15 slots that repeat
nothing are not served either, and the first entry's rows of those records carry
`second_entry_disagrees` (GH #1087; niger.py::derive_cs07_first_entry).  Rows with no usable price, or a missing-marker unit ('produit
absent' / 'manquant' -> 'Unknown' since GH #842), are dropped.  Measured: 795 price-bearing
observations in this wave (218 passage 1, 577 passage 2) carry no unit value
at all, and none of them carries a usable Quantity either -- neither a unit
nor a weight, so no basis to be a price OF anything.  See
niger.py::_finish_community_prices.

For 20 reviewed weights reported in Kg we infer Gramme after comparing
the entries. Derivation identifies those slots (GH #2335).

CLUSTER-level feature (no household i): `v` is declared in the index, NOT
framework-joined.  Index = (t, v, j, u, variety, visit, obs).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet
from niger import (CS07_TRIPLES, _community_prices_maps,
                   _community_price_triples, _finish_community_prices,
                   derive_cs07_inferred_grams)


item_map, unit_map = _community_prices_maps()


# 2011-12: each observation carries its own unit column.
triples = CS07_TRIPLES['2011-12']

pieces = []
for fn, passage in [('../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta', 1), ('../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta', 2)]:
    src = get_dataframe(fn, convert_categoricals=True)
    # Same file, raw codes: the cs07q02 variety CODE (GH #840).
    codes = get_dataframe(fn, convert_categoricals=False)
    pieces.append(_community_price_triples(src, item_map, unit_map, triples,
                                           passage=passage, codes=codes))

df = pd.concat(pieces, ignore_index=True)
df = derive_cs07_inferred_grams(df, '2011-12')
df = _finish_community_prices(df, '2011-12')

assert len(df) > 0, 'community_prices 2011-12 produced no rows'
to_parquet(df, 'community_prices.parquet')
