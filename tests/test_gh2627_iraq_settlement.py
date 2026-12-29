"""One IHSES cluster has both settlement answers (GH #2627)."""

import warnings

import pytest

import lsms_library as ll
from lsms_library.country import GrainCollapseWarning, grain_reports, most_complete_row
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


@pytest.mark.requires_s3
def test_household_settlement_and_the_selected_cluster_row():
    path = countries_root() / "Iraq" / "2012" / "Data" / "2012ihses00_cover_page.dta"
    fields = [
        "questid", "cluster", "governorate", "qhada", "district", "block",
        "stratum", "weight", "q00_16", "q00_16_2", "q00_16_3",
    ]
    raw = get_dataframe(path, columns=fields, convert_categoricals=False, missing_codes=False)
    assert len(raw) == 25146 and raw.questid.is_unique
    assert raw.cluster.nunique() == 2828 and raw.q00_16.notna().all()
    mixed = raw.groupby("cluster").q00_16.transform("nunique").gt(1)
    selected = raw.loc[mixed]
    assert selected.cluster.nunique() == 1
    assert selected.q00_16.value_counts().to_dict() == {1: 7, 2: 2}
    for repeat in ("q00_16_2", "q00_16_3"):
        assert selected[repeat].notna().all() and selected[repeat].eq(selected.q00_16).all()
    for name in ("governorate", "qhada", "block", "stratum", "weight"):
        assert selected[name].notna().all() and selected[name].nunique() == 1
    assert selected.district.nunique() == 1 and selected.district.isna().sum() == 7

    owner = ll.Country("Iraq")
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always", GrainCollapseWarning)
        clusters = owner.cluster_features().xs("2012", level="t")
    assert any(issubclass(w.category, GrainCollapseWarning) for w in seen)
    assert any((r["rows"], r["conflicting_groups"], r["destroyed"]) == (25146, 1, 8)
               for r in grain_reports("Iraq", "cluster_features") if r.get("wave") == "2012")

    # The Wave carries one row per household under a repeated (t, v) key.
    wave = owner["2012"].cluster_features()
    assert len(wave) == len(raw) and wave[["Region", "Rural"]].notna().all().all()
    first = most_complete_row(wave, ["t", "v"]).xs("2012", level="t")
    last = most_complete_row(wave.iloc[::-1], ["t", "v"]).xs("2012", level="t")
    assert len(clusters) == 2828 and clusters.index.is_unique
    assert clusters.index.equals(first.index) and clusters[["Region", "Rural"]].notna().all().all()
    assert clusters.Region.eq(first.Region).all() and clusters.Rural.eq(first.Rural).all()
    assert first.Region.eq(last.Region).all()
    changes = first.Rural.ne(last.Rural)
    assert changes.sum() == 1
    assert first.Rural[changes].eq("Rural").all() and last.Rural[changes].eq("Urban").all()

    rows = owner.sample().xs("2012", level="t")
    raw.index = raw.questid.map(format_id)
    assert len(rows) == len(raw) and rows.index.is_unique
    assert rows.index.isin(raw.index).all() and rows[["v", "Rural"]].notna().all().all()
    assert rows.v.map(format_id).eq(raw.cluster.map(format_id).reindex(rows.index)).all()
    expected = raw.q00_16.map({1: "Urban", 2: "Rural"}).reindex(rows.index)
    assert expected.notna().all() and rows.Rural.eq(expected).all()
    assert rows.v.map(format_id).map(clusters.Rural).ne(expected).sum() == 7

    def check_markets(table, key, expected):
        result = ll.Feature(table)(["Iraq"], waves=["2012"], market="Rural")
        markets = result.reset_index().set_index(key, verify_integrity=True).m
        assert len(markets) == len(expected) and markets.index.isin(expected.index).all()
        assert markets.notna().all() and markets.reindex(expected.index).eq(expected).all()

    check_markets("sample", "i", expected)
    check_markets("cluster_features", "v", clusters.Rural)
