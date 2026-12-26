"""Mali 2018-19. Three food households have no cover record (GH #2001)."""

import pandas as pd
import pytest

import lsms_library as ll


@pytest.mark.requires_s3
def test_country_and_feature_keep_the_food_cluster_without_adding_to_sample():
    c = ll.Country('Mali')
    wave = '2018-19'
    sample = c.sample().xs(wave, level='t')
    acquired = c.food_acquired().xs(wave, level='t').reset_index()
    outside = acquired[~acquired.i.isin(sample.index)]
    known = outside[['i', 'v']].drop_duplicates()
    assert len(known) == known.i.nunique() == 3
    assert known.v.notna().all()
    paid = acquired[acquired.s.eq('purchased') & acquired.Expenditure.fillna(0).ne(0)]
    expected = paid.groupby(['i', 'v', 'j', 's'], dropna=False, observed=True).Expenditure.sum()
    for out in (c.food_expenditures(waves=[wave]),
                ll.Feature('food_expenditures')(['Mali'], waves=[wave])):
        flat = out.reset_index()
        recovered = flat[~flat.i.isin(sample.index)]
        assert len(recovered) == 27
        assert round(recovered.Expenditure.sum(), 2) == 12_315
        assert recovered.v.notna().all()
        got = flat.set_index(['i', 'v', 'j', 's']).Expenditure
        assert got.index.is_unique and len(got) == len(expected)
        assert got.index.isin(expected.index).all()
        assert (got.to_numpy() == expected.reindex(got.index).to_numpy()).all()
    pd.testing.assert_frame_equal(sample, c.sample().xs(wave, level='t'))
