"""Kazakhstan 1996. Household and projected cluster geography are distinct (#2612)."""

import warnings

import pytest
import yaml

import lsms_library as ll
from lsms_library.country import GrainCollapseWarning, grain_reports
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import legacy_locality


WAVE = countries_root() / "Kazakhstan" / "1996"


def test_sample_reads_oblast_directly_from_the_sampling_file():
    info = yaml.safe_load((WAVE / "_" / "data_info.yml").read_text())
    sample = info["sample"]
    assert sample["file"] == "../Data/KZ96SMP_PUF.dta"
    assert sample["idxvars"] == {"i": "rn"}
    assert sample["myvars"]["v"] == "loc_nr"
    assert sample["myvars"]["Region"] == "oblast"
    assert sample["myvars"]["Rural"] == info["cluster_features"]["myvars"]["Rural"]


def _households():
    """The two files identify person records by respond. A household can repeat."""
    fields = ["respond", "rn", "loc_nr", "oblast", "type_loc"]
    path = WAVE / "Data" / "KZ96SMP_PUF.dta"
    sample = get_dataframe(path, columns=fields, convert_categoricals=False)
    roster = get_dataframe(WAVE / "Data" / "KZ96INF_PUF.dta",
                           columns=fields, convert_categoricals=False)
    assert len(sample) == len(roster) == 7224
    assert sample.respond.is_unique and roster.respond.is_unique
    assert len(sample.merge(roster, on=fields, validate="one_to_one")) == 7224

    raw = get_dataframe(path, columns=["rn", "loc_nr", "oblast", "type_loc"])
    assert raw.notna().all().all()
    hh = raw.drop_duplicates().set_index("rn", verify_integrity=True)
    hh.index = hh.index.map(format_id)
    hh["v"] = hh.loc_nr.map(format_id)
    hh["Region"] = hh.oblast.astype("string")
    hh["Rural"] = hh.type_loc.astype("string").replace({"small town": "urban"}).str.title()
    assert len(hh) == 1996 and hh.v.nunique() == 135 and hh.Region.nunique() == 20
    return hh


@pytest.mark.requires_s3
def test_every_market_uses_the_households_own_answer():
    hh = _households()
    country = ll.Country("Kazakhstan")
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always", GrainCollapseWarning)
        clusters = country.cluster_features().xs("1996", level="t")
    assert any(issubclass(w.category, GrainCollapseWarning) for w in seen)
    assert any((r["rows"], r["conflicting_groups"], r["destroyed"]) == (7224, 2, 209)
               for r in grain_reports("Kazakhstan", "cluster_features")
               if r.get("site") == "Wave.cluster_features")
    assert len(clusters) == 135 and clusters.index.is_unique
    assert hh.v.isin(clusters.index).all()
    for column, differences in [("Region", 1), ("Rural", 50)]:
        projected = hh.v.map(clusters[column])
        assert projected.notna().all()
        assert projected.ne(hh[column]).sum() == differences

    def feature(**kwargs):
        return ll.Feature("sample")(["Kazakhstan"], **kwargs).xs("Kazakhstan", level="country")

    for read in (country.sample, feature):
        served = read().xs("1996", level="t")
        assert len(served) == len(hh) and served.index.is_unique
        assert served.v.astype("string").reindex(hh.index).equals(hh.v.astype("string"))
        for column in ("Region", "Rural"):
            assert served[column].astype("string").reindex(hh.index).equals(hh[column])
            market = read(market=column).reset_index().set_index("i", verify_integrity=True)
            assert len(market) == len(hh)
            assert market.m.astype("string").reindex(hh.index).equals(hh[column])

    locality = legacy_locality(country).reset_index().set_index("i", verify_integrity=True)
    assert locality.m.astype("string").reindex(hh.index).equals(hh.Region)
