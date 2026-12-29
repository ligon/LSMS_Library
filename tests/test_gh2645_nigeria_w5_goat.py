"""GH #2645. Keep a low PP goat quotation separate from the W5 quantity hold."""
import numpy as np
import pandas as pd

from lsms_library.countries.Nigeria._ import pp_community_prices as pp


def test_goat_price_is_retained_when_the_kg_count_is_blank():
    # Synthetic C2 quotes in distinct clusters. The last quotes exercise
    # explicitly one kg, a recorded non-one count, and a missing price.
    raw = pd.DataFrame({
        'state': 1, 'lga': 101, 'ea': [1, 2, 3, 4, 5], 'item_cd': 93,
        'c2q1': 1, 'c2q2b': 1, 'c2q2b_os': '', 'c2q2_cvn': 1., 'c2q2c': np.nan,
        'c2q2a': [np.nan, np.nan, 1., 2., np.nan],
        'c2q3': [5., 2600., 2500., 5., np.nan],
    }).reindex(columns=pp.pp_source('W5')['variable_order'])
    before = raw.copy()
    decisions = pp.pp_dispositions(raw, 'W5')
    assert decisions.Disposition.tolist() == [
        'served', 'served', 'served', 'w5-quantity-hold', 'unpriced',
    ]
    served = pp.pp_community_prices_for_source(raw, 'W5').reset_index()
    pd.testing.assert_frame_equal(raw, before)
    assert served.t.eq('2023Q3').all()
    assert served.j.eq('Goat').all() and served.u.eq('Kg').all()
    assert served.Size.isna().all() and served.Derivation.isna().all()
    prices = served.set_index('v').Price
    assert prices.index.is_unique and len(prices) == 3
    assert prices.reindex(decisions.v).iloc[:3].tolist() == [5., 2600., 2500.]
    assert not decisions.v.iloc[3:].isin(prices.index).any()
