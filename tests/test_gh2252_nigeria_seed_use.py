"""The planting line carries its own seed-use answer, even on a mixed plot."""
import pandas as pd
import pytest

from lsms_library import Country, Feature
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.transformations import nitrogen_kg, seed_kg
from tests.test_gh2351_nigeria_seed_lines import NIGERIA, SOURCES, _seed, ng


def test_same_plot_and_label_distinct_use_and_purchase(ng):
    # The two yam codes have one harmonized crop name. A negative answer
    # alone must not bring an otherwise empty line back into the table.
    rows = [(1, 1121, 1, None), (1, 1123, 2, None), (1, 1123, 3, None),
            (1, 1121, 4, 3.), (1, 1121, 5, 4.), (1, 1123, 6, 2.)]
    part = _seed(ng, rows, seed_used=pd.Series([1, 2, 2, None, 9, 2], dtype='Int64'),
                 purchase_screen=pd.Series([None, 2, None, 1, 2, None], dtype='Int64'))
    out = ng.assemble_plot_inputs('2015Q3', [part])
    assert '_seed_used' not in out
    assert out.iloc[2].isna().all()
    served = out.dropna(how='all')
    assert served.index.get_level_values('input_obs').tolist() == [
        f'reported:crop_id:{n}' for n in (1, 2, 4, 5, 6)]
    assert str(served.Applied.dtype) == 'boolean'
    assert served.Applied.tolist() == [True, False, pd.NA, pd.NA, False]
    assert served.Purchased.tolist() == [pd.NA, False, True, False, pd.NA]
    assert served.Quantity.dropna().tolist() == [3., 4., 2.]


# Yes, No, blank on retained lines, and No on excluded lines.
ANSWERS = {'2010Q3': (11248, 0, 0, 847),
           '2012Q3': (11606, 1, 0, 839),
           '2015Q3': (10881, 899, 18, 35)}


@pytest.mark.requires_s3
def test_each_answer_matches_its_original_line():
    country = Country('Nigeria')
    data = country.plot_inputs()
    seed = data.index.get_level_values('input') == 'Seed'
    early = data.index.get_level_values('t').isin(ANSWERS)
    assert data.Applied[~seed | ~early].isna().all()
    assert len(data.loc[seed]) == 59042
    rows = data.loc[seed & early].reset_index()
    assert rows.loc[rows.Applied.isna(), 'Quantity'].gt(0).sum() == 11
    assert rows.loc[rows.Applied.eq(False), 'Quantity'].isna().all()
    key = ['i', 'plot_id', 'input_obs']
    for t, counts in ANSWERS.items():
        src = get_dataframe(str(NIGERIA / SOURCES[t][0]), convert_categoricals=False)
        walk = country.updated_ids.get(t, {})
        native = pd.DataFrame({
            'i': src.hhid.map(format_id).map(lambda x: walk.get(x, x)),
            'plot_id': src.plotid.map(format_id),
            'input_obs': 'reported:crop_id:' + src.cropid.map(format_id),
            'code': src.s11eq3,
        }).set_index(key).code
        served = rows[rows.t.eq(t)].set_index(key).Applied
        assert native.index.is_unique and served.index.is_unique
        assert served.index.isin(native.index).all()
        codes = native.reindex(served.index)
        assert served.eq(True).fillna(False).equals(codes.eq(1).astype('boolean').fillna(False))
        assert served.eq(False).fillna(False).equals(codes.eq(2).astype('boolean').fillna(False))
        omitted = native[~native.index.isin(served.index)]
        assert (served.sum(), (~served).sum(), served.isna().sum(), omitted.eq(2).sum()) == counts
        assert not omitted.eq(1).any()


@pytest.mark.requires_s3
def test_country_and_feature_omit_only_unknown_quantities():
    country = Country('Nigeria').plot_inputs()
    feature = Feature('plot_inputs')(['Nigeria'])
    key = ['t', 'i', 'plot_id', 'input', 'input_obs']
    direct = country.reset_index().set_index(key).Applied
    pooled = feature.reset_index().set_index(key).Applied
    assert direct.index.is_unique and pooled.index.is_unique
    assert len(direct) == len(pooled) and pooled.index.isin(direct.index).all()
    assert direct.reindex(pooled.index).equals(pooled)
    for frame in (country, feature):
        prior = frame.drop(columns='Applied')
        current = seed_kg(frame)
        assert current.equals(seed_kg(prior))
        assert len(current) == 4889
        record = current.attrs['seed_partial_plots']
        assert record['lines_nil']['not_applied'] == 900
        assert record['lines_omitted']['missing_quantity'] == 955
        assert (record['plots_partial'], record['plots_none']) == (787, 25471)
        before_n, after_n = nitrogen_kg(prior), nitrogen_kg(frame)
        assert before_n.equals(after_n)
        assert before_n.attrs['nitrogen_partial_plots'] == after_n.attrs['nitrogen_partial_plots']
