"""Nigeria food_acquired: the acquisition-source split must not be inverted.

GH #591.  The GHS-Panel questionnaire was renumbered after wave 1 and the
wave scripts did not follow: q5a stayed bound to ``Produced`` in every wave,
but from W2 on q5a is the quantity consumed out of PURCHASES (own production
moved to q6a).  Consequences, all silent, all graded `sane`:

  * the purchased row held (total - purchases) ~= 0 while the expenditure
    rode on it, so Price = Expenditure / 0 = inf and food_prices_from_acquired
    DELETED the row -- 161 to 1,106 surviving price rows per wave against a
    120k-160k-row food_acquired;
  * food_quantities reported ~87-94% of Nigerian food as own-produced from
    2012 on (the mirror image of the truth: wave 1 says ~6%).

The requires_s3 marker skips these checks when credentials are missing.
A build error or empty result in the data job should fail the test.
"""
import pytest

pytestmark = [
    pytest.mark.filterwarnings('ignore::UserWarning'),
    pytest.mark.requires_s3,
]

COUNTRY = 'Nigeria'

# The #591 inversion put 87-94% of raw quantities under own production.
# The 25% bound is only a regression check. Quantities mix native units
# and, in W4 and W5, recent purchase events with seven-day consumption.
MAX_PRODUCED_SHARE = 0.25


@pytest.fixture(scope='module')
def food_acquired():
    ll = pytest.importorskip('lsms_library')
    df = ll.Country(COUNTRY).food_acquired()
    assert df is not None and not df.empty, 'Nigeria food_acquired is empty'
    return df


@pytest.fixture(scope='module')
def food_prices():
    ll = pytest.importorskip('lsms_library')
    df = ll.Country(COUNTRY).food_prices()
    assert df is not None and not df.empty, 'Nigeria food_prices is empty'
    return df


def test_all_waves_present(food_acquired):
    ts = set(food_acquired.index.get_level_values('t'))
    assert ts >= {'2010Q3', '2011Q1', '2012Q3', '2013Q1',
                  '2015Q3', '2016Q1', '2018Q3', '2019Q1',
                  '2023Q3', '2024Q1'}


def test_source_split_is_not_inverted(food_acquired):
    """Purchased quantity must exceed own-produced quantity in EVERY wave.

    Before #591 this failed in all six visits from 2012Q3 to 2019Q1 (e.g. 2013Q1:
    produced 8.97M vs purchased 1.03M -- the mirror image of the truth).
    """
    q = (food_acquired.groupby(['t', 's'])['Quantity'].sum()
         .unstack(fill_value=0))
    bad = {t: (row.get('purchased', 0), row.get('produced', 0))
           for t, row in q.iterrows()
           if not row.get('purchased', 0) > row.get('produced', 0)}
    assert not bad, f'produced > purchased (inverted s-split) in: {bad}'


def test_produced_share_is_plausible(food_acquired):
    """Check the raw quantity split for the #591 inversion in each visit.

    Before #591 the share was 87-94% from 2012Q3 to 2019Q1.
    """
    q = (food_acquired.groupby(['t', 's'])['Quantity'].sum()
         .unstack(fill_value=0))
    share = q.get('produced', 0) / q.sum(axis=1)
    bad = share[share > MAX_PRODUCED_SHARE]
    assert bad.empty, (
        f'implausible own-production share (> {MAX_PRODUCED_SHARE:.0%}) in:\n'
        f'{bad.round(3).to_string()}')


def test_gifts_are_their_own_acquisition_source(food_acquired):
    """Each visit separates purchases, own produce and gifts/other (W5 Q5)."""
    counts = (food_acquired.groupby(['t', 's'], observed=True)
              .size().unstack(fill_value=0))
    for role in ('purchased', 'produced', 'inkind'):
        assert role in counts and counts[role].gt(0).all(), role


def test_food_prices_does_not_collapse(food_acquired, food_prices):
    """Every wave must price the bulk of its purchased rows.

    This is the #591 symptom stated as an invariant: food_prices row count per
    wave must be within a factor of 2 of that wave's purchased-row count.
    Pre-fix, six waves priced 0.2%-1.6% of their purchased rows.
    """
    purchased = (food_acquired.xs('purchased', level='s')
                 .groupby('t').size())
    priced = food_prices.groupby('t').size()
    # A missing visit on either side is itself a failure (GH #2000).
    ratios = priced / purchased
    bad = ratios[ratios.isna() | (ratios < 0.5) | (ratios > 2.0)]
    assert bad.empty, (
        'food_prices row count is not within 2x of the purchased-row count '
        f'for:\n{ratios.round(4).to_string()}')


def test_no_infinite_prices_survive(food_prices):
    import numpy as np
    assert np.isfinite(food_prices['Price'].astype('float64')).all()
