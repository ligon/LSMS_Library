"""farm_size sums the numeric area column as given; AreaUnit is not read (GH #2277).

``plot_features.Area`` is in hectares and ``AreaUnit`` names the survey's
original unit, so a frame of hectares labelled ``acres`` (Tanzania) totals in
hectares.  A second conversion by ``AreaUnit`` would return 0.40 here.
"""
import pandas as pd
import pytest

from lsms_library.transformations import farm_size


def _plots(**cols):
    idx = pd.MultiIndex.from_tuples(
        [("2012-13", "h1", "M1"), ("2012-13", "h1", "M2")],
        names=["t", "i", "plot_id"])
    return pd.DataFrame(cols, index=idx)


def test_total_is_in_hectares_whatever_area_unit_says():
    got = farm_size(_plots(Area=[0.4, 0.6], AreaUnit=["acres", "acres"]))
    assert got.loc[("2012-13", "h1"), "Farm_size"] == pytest.approx(1.0)


def test_total_is_in_the_units_of_the_chosen_column():
    plots = _plots(Area=[0.4, 0.6], AreaUnit=["acres", "acres"],
                   Acres=[1.0, 1.5])
    got = farm_size(plots, area_col="Acres")
    assert got.loc[("2012-13", "h1"), "Farm_size"] == pytest.approx(2.5)
