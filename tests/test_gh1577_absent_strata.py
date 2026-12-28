"""GH #1577. Distinguish populated samples without strata from unwired waves."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import sampling


# test_the_tag_agrees_with_the_served_strata in test_sampling.py exercises
# each shipped tag on real sample rows. Keep its input records discoverable.
@pytest.mark.parametrize("country,wave,source", [
    ("Azerbaijan", "1995", "PP.dta"),
    ("China", "1995-97", "TOTEXP.DTA"),
    ("Kazakhstan", "1996", "KZ96SMP_PUF.dta"),
    ("Kosovo", "2000", "ID.dta"),
    ("Liberia", "2018-19", "sect1_public.dta"),
    ("Panama", "1997", "INFORM.DTA"),
    ("Panama", "2003", "E03BASE.DTA"),
    ("Panama", "2008", "02hogar.dta"),
    ("Peru", "1994", "REG01.DTA"),
])
def test_absence_is_evidenced_only_for_the_served_column(country, wave, source):
    record = ll.Country(country, preload_panel_ids=False).sampling[wave]
    assert record.strata_holds == "absent"
    assert record.design_tag is None and not record.documented
    block = record.served_strata
    assert block["source_type"] == "derived-from-data"
    assert block["confidence"] == "high"
    assert f"{wave}/_/data_info.yml" in block["locator"]
    assert source in block["locator"]


@pytest.mark.parametrize("country,waves", [
    ("Liberia", ["2014-15", "2016-17"]),
    ("Peru", ["1985", "1990", "1991"]),
])
def test_waves_without_sample_rows_remain_unrecorded(country, waves):
    owner = ll.Country(country, preload_panel_ids=False)
    assert set(waves) <= set(owner.waves)
    assert set(waves).isdisjoint(owner.sampling)
    # A different table can carry these wave labels even without a sample.
    frame = pd.DataFrame({"t": waves}).set_index("t")
    sampling.attach(frame, country, known_waves=owner.waves)
    assert frame.attrs[sampling.ATTRS_RESOLUTION_KEY] == {country: "exact"}
    attached = frame.attrs[sampling.ATTRS_KEY][country]
    assert set(attached) == set(waves)
    for record in attached.values():
        assert record.design_tag == sampling.UNRECORDED_TAG
        assert record.strata_holds is None
