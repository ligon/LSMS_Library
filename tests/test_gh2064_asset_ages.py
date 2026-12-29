"""Optional review of reported durations (#2064 and #2065)."""
import numpy as np
import pandas as pd
import pytest

from lsms_library.diagnostics import suspect_asset_ages


def _assets():
    return pd.DataFrame({
        "Age": pd.array([1899, 1900, 2024, 2025, 9999, 9999, 9999, None, 99], dtype="Int64"),
        "Quantity": pd.array([1, 2, 1, 1, 0, -1, None, 1, 1], dtype="Int64"),
        "Value": range(9),
    }, index=pd.MultiIndex.from_tuples([("2018-19", "a", "b")] * 9,
                                       names=["t", "i", "j"]))


def test_keeps_each_original_row_once_even_with_duplicate_item_keys():
    assets = _assets()
    original = assets.copy()
    flagged = suspect_asset_ages(assets, country="Niger")
    pd.testing.assert_frame_equal(flagged.drop(columns="AgeFlag"), original.iloc[1:4])
    assert flagged["AgeFlag"].tolist() == [
        "possible_calendar_year", "possible_calendar_year", "above_2024"
    ]
    flagged.iloc[0, 0] = 0
    pd.testing.assert_frame_equal(assets, original)


def test_apply_only_to_reviewed_pairs_and_finite_numbers():
    assets = _assets()
    assert suspect_asset_ages(assets, country="Togo").empty
    data = pd.concat([assets, assets], keys=["Togo", "Niger"], names=["country"])
    data["Age"] = ["1900", "invalid", np.inf] * 6
    data["Quantity"] = [np.inf, 1, 1, "2", 1, 1, None, 1, 1] * 2
    flagged = suspect_asset_ages(data)
    pd.testing.assert_frame_equal(flagged.drop(columns="AgeFlag"), data.iloc[[12]])
    empty = suspect_asset_ages(data.iloc[:0])
    pd.testing.assert_frame_equal(empty.drop(columns="AgeFlag"), data.iloc[:0])
    assert suspect_asset_ages(assets.iloc[[0]], country="Niger").empty


def test_require_country_identity_and_item_fields():
    assets = _assets()
    with pytest.raises(ValueError, match="Supply country"):
        suspect_asset_ages(assets)
    with pytest.raises(ValueError, match="Omit country"):
        suspect_asset_ages(pd.concat({"Togo": assets}, names=["country"]), country="Niger")
    with pytest.raises(ValueError, match="AgeFlag"):
        suspect_asset_ages(assets.assign(AgeFlag=False), country="Niger")
    for invalid in (assets.reset_index(), assets[["Value"]]):
        with pytest.raises(ValueError, match="item-level"):
            suspect_asset_ages(invalid, country="Niger")


@pytest.mark.requires_s3
def test_reviewed_age_bands_on_country_and_feature_with_refresh_ownership():
    import lsms_library as ll

    # Includes all waves. The second Malawi source adds two panel-only
    # answers after the cross-section takes ownership of the shared interviews.
    expected = {
        "Malawi": {("2019-20", "above_2024"): 1,
                   ("2024-25", "possible_calendar_year"): 2,
                   ("2024-25", "above_2024"): 18},
        "Niger": {("2018-19", "possible_calendar_year"): 1},
        "Togo": {("2021-22", "possible_calendar_year"): 1},
    }
    pooled = ll.Feature("assets")(list(expected))
    flags = suspect_asset_ages(pooled)
    assert flags.index.names == pooled.index.names
    assert len(flags) == 23
    for country, counts in expected.items():
        assets = ll.Country(country).assets()
        selection = suspect_asset_ages(assets, country=country)
        for rows in (selection, flags.xs(country, level="country")):
            assert rows.groupby(["t", "AgeFlag"], observed=True).size().to_dict() == counts
            assert rows["Quantity"].gt(0).all()
            if country == "Malawi":
                current = rows.xs("2024-25", level="t")
                assert current.index.get_level_values("i").str.startswith("cs-24-").sum() == 18
        # Check amounts and unaffected siblings against the ordinary read.
        original = ll.Country(country).assets()
        pd.testing.assert_frame_equal(assets, original)
        pd.testing.assert_frame_equal(
            selection.drop(columns="AgeFlag"),
            original.loc[original["Age"].ge(1900) & original["Quantity"].gt(0)],
        )
