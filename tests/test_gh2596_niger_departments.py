"""The 2011–12 Niger department and the sampling stratum cross-cut each other."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import data_access


EARLY = "2011-12"
LATER = "2014-15"
RELEASE = "Niger/2011-12/Data/NER_2011_ECVMA_v01_M_Stata8"


def _cover(edition=""):
    path = data_access.get_data_file(f"{RELEASE}/ecvmasection00_p1{edition}.dta")
    return pd.read_stata(
        path, columns=["grappe", "hid", "ms00q10", "ms00q11", "ms00q15"],
        convert_categoricals=False,
    )


@pytest.mark.requires_s3
def test_department_uses_the_cover_in_both_ecvma_waves():
    raw = _cover()
    assert len(raw) == raw.hid.nunique() == 3968
    assert raw.equals(_cover("_en"))
    cols = ["ms00q10", "ms00q11", "ms00q15"]
    assert not raw[cols].isna().any().any()
    groups = raw.groupby("grappe")[cols]
    assert groups.nunique().eq(1).all().all()
    codes = groups.first()
    codes.index = codes.index.astype(int).astype(str)
    assert len(codes) == 270

    ner = ll.Country("Niger")
    result = ner.cluster_features(waves=[EARLY, LATER])
    a = result.xs(EARLY, level="t")
    b = result.xs(LATER, level="t")
    assert len(a) == len(b) == 270
    assert set(a.index) == set(b.index) == set(codes.index)
    for col, size in (("Region", 8), ("District", 35), ("Rural", 2)):
        assert a[col].notna().all() and a[col].nunique() == size
        assert a[col].sort_index().equals(b[col].sort_index())
    assert a.Rural.value_counts().to_dict() == {"Rural": 139, "Urban": 131}

    pairs = codes.join(a.District)[["ms00q11", "District"]].drop_duplicates()
    assert len(pairs) == pairs.ms00q11.nunique() == pairs.District.nunique() == 35
    labels = pairs.set_index("ms00q11").District
    assert labels.loc[34] == "Gaya" and labels.loc[81] == "Niamey"
    assert labels.loc[11] == "Tchirozérine" and labels.loc[23] == "N'Guigmi"


@pytest.mark.requires_s3
def test_district_markets_keep_the_recorded_strata():
    ner = ll.Country("Niger")
    clusters = ll.Feature("cluster_features")(["Niger"]).xs(
        ("Niger", EARLY), level=("country", "t")
    )
    # The market index replaces v. Match the original cluster by (i, t).
    sample = ner.sample(waves=[EARLY])
    markets = ner.sample(waves=[EARLY], market="District").reset_index("m")
    assert sample.index.is_unique and markets.index.is_unique
    hh = sample.join(markets[["m"]], validate="one_to_one").reset_index()
    assert len(hh) == hh.i.nunique() == 3968
    assert hh.m.notna().all() and hh.m.eq(hh.v.map(clusters.District)).all()
    assert hh.strata.notna().all() and hh.strata.nunique() == 25
    assert hh.m.nunique() == 35
    assert hh.groupby("strata").m.nunique().gt(1).sum() == 20
    assert hh.groupby("m").strata.nunique().gt(1).sum() == 26
    changed = hh.loc[hh.m.ne(hh.strata)]
    assert len(changed) == 3051 and changed.v.nunique() == 192
