"""GH #2006. EMC 2014 purchase answers in the released agriculture file.

Section W, pp. 12–13 of the INSD agriculture questionnaire, skips to the next
input after Non at W2 or W8. Preserve the disagreement for any future reader.
"""

import pytest

from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

pytestmark = pytest.mark.requires_s3
SOURCE = countries_root() / 'Burkina_Faso/2014/Data/emc2014_agri_couts_intrants.dta'
HOUSEHOLD = ['zd', 'menage']
PURCHASE = ['W9QUANTITE', 'W9UNITE', 'W9MONTANT']


@pytest.fixture(scope='module')
def emc():
    fields = HOUSEHOLD + ['A6', 'A11ANNEE', 'A11MOIS', 'W1', 'W2', 'W8'] + PURCHASE
    raw = get_dataframe(SOURCE, columns=fields, convert_categoricals=False, missing_codes=False)
    decoded = get_dataframe(SOURCE, columns=fields, convert_categoricals=False)
    assert raw.equals(decoded)
    return raw


def test_use_and_purchase_skips_overlap(emc):
    amount = emc.W9MONTANT
    detail = emc[PURCHASE].notna().any(axis=1)
    repeated = emc.duplicated(HOUSEHOLD + ['W1'], keep=False)
    assert repeated.sum() == 36 and not (detail & repeated).any()

    # Rows, any W9 detail, positive payments, positive XOF, zeros, detail without amount.
    for mask, expected in [
        (emc.W8.eq(1), (10_626, 10_626, 10_571, 496_257_612, 8, 47)),
        (emc.W8.eq(2), (24_940, 7, 5, 33_317_752, 0, 2)),
        (emc.W8.isna(), (102_676, 6, 6, 114_270, 0, 0)),
    ]:
        paid = mask & amount.gt(0)
        assert (mask.sum(), (mask & detail).sum(), paid.sum(), amount[paid].sum(),
                amount[mask].eq(0).sum(), (mask & detail & amount.isna()).sum()) == expected

    after_no = emc.W8.eq(2) & detail
    assert len(emc.loc[after_no, HOUSEHOLD].drop_duplicates()) == 7
    unpriced = emc.loc[after_no & amount.isna(), 'W9QUANTITE']
    assert unpriced.gt(0).sum() == unpriced.eq(0).sum() == 1
    disputed = emc.loc[after_no | (emc.W8.isna() & detail)]
    assert disputed.A6.eq(4).all() and disputed.A11ANNEE.eq(14).all() and disputed.A11MOIS.eq(12).all()
    unused = emc.W2.eq(2) & amount.gt(0)
    assert (unused.sum(), amount[unused].sum(), (unused & emc.W8.eq(1)).sum()) == (7, 139_100, 6)
    assert amount[unused & after_no].tolist() == [15_000]


def test_positive_amounts_after_non(emc):
    paid = emc.loc[emc.W9MONTANT.gt(0)]
    assert (len(emc), len(paid), paid.W9MONTANT.sum()) == (138_242, 10_582, 529_689_634)
    assert paid.W2.isin([1, 2]).all()
    no, yes = paid.loc[paid.W8.eq(2)], paid.loc[paid.W8.eq(1)]
    assert (no.W9QUANTITE.gt(0) & no.W9UNITE.notna()).sum() == 4
    without_size = no.loc[no.W9QUANTITE.isna() & no.W9UNITE.isna()]
    assert without_size.W9MONTANT.tolist() == [20_000]
    assert paid.W9MONTANT.nlargest(2).tolist() == [32_212_002, 5_400_000]
    assert paid.loc[paid.W9MONTANT.eq(999_999), 'W8'].tolist() == [1]

    # Different inputs can share the same answers. Count matches without folding them.
    key = HOUSEHOLD + PURCHASE
    matches = no.dropna(subset=PURCHASE).merge(yes[key + ['W1']], on=key, suffixes=('', '_yes'))
    assert matches.W1.ne(matches.W1_yes).all()
    assert sorted(matches.W9MONTANT) == [1_250, 15_000, 1_069_500]

    largest = no.loc[no.W9MONTANT.eq(32_212_002)]
    assert len(largest) == 1
    assert largest.W9QUANTITE.eq(3).all() and largest.W9UNITE.eq(2).all()  # kg
    peers = yes.merge(largest[['W1', 'W9UNITE', 'W9QUANTITE']], on=['W1', 'W9UNITE', 'W9QUANTITE'])
    assert len(peers) == len(peers[HOUSEHOLD].drop_duplicates()) == 65
    assert peers.merge(largest[HOUSEHOLD], on=HOUSEHOLD).empty
    assert (peers.W9MONTANT.median(), peers.W9MONTANT.max()) == (1_000, 9_000)
