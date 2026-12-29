"""The same EHCVM cluster can carry a different region label in a later wave."""

import pytest

from lsms_library import Country, Feature


@pytest.mark.parametrize(
    "country,previous,counts,changes,comparison",
    [
        (
            "Mali", "2018-19",
            {"2014-15": 8, "2017-18": 8, "2018-19": 11, "2021-22": 9},
            {("Menaka", "Gao"): 23, ("Taoudénit", "Tombouctou"): 13},
            "changed",
        ),
        (
            "Togo", "2018",
            {"2018": 6, "2021-22": 6},
            {("Lomé commune", "Grand Lomé"): 98},
            "unknown",
        ),
    ],
)
@pytest.mark.requires_s3
def test_revisited_clusters_and_their_reported_regions(country, previous, counts, changes, comparison):
    panels = Country(country)
    for x in (panels.cluster_features(), Feature("cluster_features")([country])):
        assert x.index.is_unique
        assert x.Region.notna().all()
        assert x.Region.groupby(level="t", observed=True).nunique().to_dict() == counts
        if country == "Mali":
            assert x.Region.eq("Kidal").groupby(level="t", observed=True).sum().to_dict() == {
                "2014-15": 0, "2017-18": 0, "2018-19": 29, "2021-22": 27
            }
        else:
            assert x.Region.nunique() == 7
        metadata = x.attrs["sampling"][country]
        assert dict(metadata) == dict(panels.sampling)
        current = metadata["2021-22"]
        assert current.cluster_id_continuity == "stable"
        assert current.geography["cluster_features"]["Region"]["comparability"] == comparison
        for wave in counts:
            fields = metadata[wave].geography["cluster_features"]
            assert fields["District"]["coverage"] == "absent"
            assert fields["Region"]["coverage"] == "complete"
        before = x.xs(previous, level="t").Region
        after = x.xs("2021-22", level="t").Region
        assert len(after) == (513 if country == "Mali" else 540)
        assert after.index.isin(before.index).all()
        earlier = before.loc[after.index].rename("before")
        later = after.rename("after")
        changed = earlier.ne(later)
        groups = later[changed].groupby([earlier, later], observed=True).size()
        assert groups.to_dict() == changes
