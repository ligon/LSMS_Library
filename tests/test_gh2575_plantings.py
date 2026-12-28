"""What a planting observation guarantees across stand and area surveys."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import coverage_matrix
from lsms_library.feature import _canonical_index_levels, _harmonize_country_frame


AREAS = ["PlotAreaPlanted", "AreaUnit"]
KEY = ["t", "v", "i", "plot_id", "j", "season", "planting_obs"]


def test_plantings_have_an_independent_place_in_live_coverage():
    providers = set(ll.Feature("plantings").countries)
    assert {"Uganda", "Ethiopia", "Malawi", "Nigeria", "Tanzania"} <= providers
    assert "plantings" in coverage_matrix.feature_vocabulary()
    assert _canonical_index_levels("plantings") == KEY


def test_empty_plot_measurements_survive_even_when_stand_is_the_only_answer():
    index = pd.MultiIndex.from_tuples(
        [("season", "v", "i", "p", "Beans", "rainy", obs)
         for obs in ("first", "second")],
        names=KEY,
    )
    lines = pd.DataFrame({
        "PlotAreaPlanted": pd.array([None, None], dtype="Float64"),
        "AreaUnit": pd.array([None, None], dtype="string"),
        "intercropped": pd.array([True, False], dtype="boolean"),
        "Unused": [None, None],
    }, index=index)
    with pytest.warns(UserWarning, match="dropping all-NaN.*Unused"):
        result = _harmonize_country_frame(lines, KEY, "Malawi", "plantings")
    pd.testing.assert_frame_equal(result, lines.drop(columns="Unused"))


@pytest.mark.requires_s3
def test_crop_and_tree_areas_stay_separate_from_categorical_shares():
    pooled = ll.Feature("plantings")(["Nigeria", "Tanzania"])
    assert pooled.index.names == ["country", *KEY]
    assert pooled.index.is_unique
    assert pooled[AREAS].isna().all(axis=None)
    ng = pooled.xs("Nigeria", level="country")
    tz = pooled.xs("Tanzania", level="country")
    assert (len(ng), len(tz)) == (63284, 42844)
    assert ng[["CropAreaPlanted", "TreeAreaHa"]].count().tolist() == [6505, 564]
    assert ng[["CropAreaOver100Ha", "TreeAreaOver100Ha"]].sum().tolist() == [46, 6]
    assert ng[["CropAreaWithheld", "TreeAreaWithheld"]].sum().tolist() == [16, 4]
    assert ng[["percent_planted", "TreePercentPlanted"]].count().tolist() == [24389, 623]
    assert ng["ShareCategory"].isna().all()
    assert tz[["CropAreaPlanted", "TreeAreaHa", "percent_planted",
               "TreePercentPlanted"]].isna().all(axis=None)
    assert tz.xs("2019-20", level="t")["ShareCode"].eq(3).sum() == 112
    assert tz["ShareIssue"].count() == 13
    assert tz.index.get_level_values("v").isna().sum() == 201


@pytest.mark.requires_s3
def test_only_stand_and_coverage_do_not_create_planted_hectares():
    names = ["Ethiopia", "Malawi"]
    combined = ll.Feature("plantings")(names)
    assert combined.index.names == ["country", *KEY]
    assert combined.index.is_unique
    assert combined[AREAS].isna().all(axis=None)
    et = combined.xs("Ethiopia", level="country")
    mw = combined.xs("Malawi", level="country")
    assert len(et) == 120645 and len(mw) == 161956
    assert et["percent_planted"].count() == 47908
    assert mw["percent_planted"].isna().all()
    assert et["ShareCategory"].isna().all()
    assert mw["ShareCategory"].count() == 88234
    for name, part in zip(names, (et, mw)):
        one = ll.Country(name).plantings().reorder_levels(KEY)
        # The union can promote string IDs from str to nullable string.
        # Verify every key before aligning to the country's index dtype.
        assert one.index.is_unique and one.index.isin(part.index).all()
        assert len(one) == len(part) and part.index.isin(one.index).all()
        assert set(one.columns) <= set(part.columns)
        pd.testing.assert_frame_equal(
            part.reindex(index=one.index, columns=one.columns), one, check_dtype=False,
            check_categorical=False, check_exact=True,
        )
