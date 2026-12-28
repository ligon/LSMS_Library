"""Check the inferred Guyana 1992 cover labels against the expenditure indicator."""

import pytest

import lsms_library as ll


def test_both_tables_decode_the_cover_code():
    wave = ll.Country("Guyana")["1992"]
    for name, spec in (
        ("df_cover", wave.resources["sample"]["df_cover"]),
        ("cluster_features", wave.resources["cluster_features"]),
    ):
        plan = wave.column_mapping(name, spec)
        source, labels = plan["../Data/COVERN.dta"]["myvars"]["Rural"]
        assert source == ["SECTOR"]
        assert labels == {1: "Rural", 2: "Urban"}


@pytest.mark.requires_s3
def test_cover_sector_matches_the_expenditure_urban_indicator():
    country = ll.Country("Guyana")
    files = country["1992"].sources
    keys = ["ED", "SN", "HH"]
    cover = files.read("COVERN.dta", columns=[*keys, "SECTOR"])
    # CONKM03.newid disagrees with its own three fields in 240 records.
    names = {"ed_dvsn": "ED", "ed_smpl": "SN", "smpl_hh": "HH"}
    spending = files.read("CONKM03.dta", columns=[*names, "urban"])
    spending = spending.rename(columns=str.lower).rename(columns=names)
    linked = cover.merge(spending, on=keys, how="left", validate="one_to_one")
    assert len(linked) == 1807
    assert spending["urban"].notna().all()
    matched = linked["urban"].notna()
    assert matched.sum() == 1762
    assert linked.loc[~matched, "SECTOR"].value_counts().to_dict() == {1: 32, 2: 13}
    assert linked.groupby(["ED", "SN"])["SECTOR"].nunique().eq(1).all()

    households = linked[keys].astype("int64").astype(str)
    linked["i"] = households.agg("-".join, axis=1)
    linked["v"] = households[["ED", "SN"]].agg("-".join, axis=1)
    sample = country.sample().xs("1992", level="t")
    clusters = country.cluster_features().xs("1992", level="t")
    assert len(sample) == 1807 and len(clusters) == 168
    # In CONKM03 the urban indicator is labelled "1-YES 0-NO".
    direct = linked.loc[matched, "urban"].map({0: "Rural", 1: "Urban"})
    assert direct.value_counts().to_dict() == {"Rural": 1121, "Urban": 641}
    for labels in (linked["i"].map(sample["Rural"]), linked["v"].map(clusters["Rural"])):
        assert labels.notna().all()
        assert labels[matched].eq(direct).all()
        assert labels.eq(linked["SECTOR"].map({1: "Rural", 2: "Urban"})).all()
