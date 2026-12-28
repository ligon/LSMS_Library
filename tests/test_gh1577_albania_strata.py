"""Albania's stratum and region labels pass through the country table (#1577)."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.sampling import sampling_records


SPELLINGS = {
    "coastal": "Coastal", "central": "Central", "mountain": "Mountain",
    "tirana": "Tirana", "Mountains": "Mountain",
}


def test_albania_changes_only_the_five_strata_spellings():
    country = ll.Country("Albania", preload_panel_ids=False)
    table = country.categorical_mapping["strata"]
    assert len(table) == len(SPELLINGS)
    assert table.set_index("Alternate Spelling")["Preferred Label"].to_dict() == SPELLINGS

    keep = ["Mountain", "CENTRAL", "Other label", "16", None]
    raw = pd.Series([*SPELLINGS, *keep], dtype="string")
    expected = pd.Series([*SPELLINGS.values(), *keep], dtype="string")
    frame = pd.DataFrame({"strata": raw, "Rural": raw, "Region": raw})
    result = country._apply_categorical_mappings(frame)
    pd.testing.assert_series_equal(result.strata, expected, check_names=False)
    # Country finalizes values that both wave scripts already mapped.
    pd.testing.assert_frame_equal(country._apply_categorical_mappings(result), result)
    for col in ["Rural", "Region"]:
        pd.testing.assert_series_equal(result[col], raw, check_names=False)


def test_albania_2008_stratum_has_separate_evidence_from_the_design():
    record = sampling_records("Albania")["2008"]
    assert (record.design_tag, record.source_type, record.confidence) == (
        "not-stated", "not-found", "low")
    assert record.strata_holds == "native-label"
    assert record.served_strata["source_type"] == "derived-from-data"
    assert record.served_strata["confidence"] == "high"


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave,field,counts,changed", [
    ("2008", "stratum", {"coastal": 999, "central": 1000, "mountain": 1000, "tirana": 600}, 3599),
    ("2012", "region", {"Coastal": 1936, "Central": 2959, "Mountains": 1128, "Tirana": 648}, 1128),
])
def test_albania_released_label_coverage(wave, field, counts, changed):
    source = get_dataframe(countries_root() / "Albania" / wave / "Data" / "poverty.sav")
    labels = source[field].astype("string")
    assert labels.notna().all()
    assert labels.value_counts().to_dict() == counts
    assert labels.isin(SPELLINGS).sum() == changed
    if wave == "2012":
        # The four regions cannot identify the documented 24 domains.
        assert source[["prefecture", "urban"]].notna().all().all()
        cells = source.groupby(["prefecture", "urban"], observed=True).region.nunique()
        assert cells.value_counts().to_dict() == {1: 14, 2: 10}
