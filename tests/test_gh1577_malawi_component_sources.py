"""Strata in a mixed sample follow the source row, including shared interviews."""
import json

import pytest

import lsms_library as ll
from lsms_library.derivations import MULTI_SEP, derivation_records
from lsms_library.sampling import SamplingRecord, sampling_records


FIELD = "served_strata_by_component"
KEY = "Malawi::sample::ihps-stratum-by-baseline-ea"
COUNTS = {
    "2016-17": {"IHS": 12447, "IHPS": 2508},
    "2019-20": {"IHS": 11434, "IHPS": 3178},
    "2024-25": {"IHS": 12888, "IHPS": 1948},
}


def _parts():
    common = dict(source_type="derived-from-data", confidence="high", locator="cover")
    return {
        "IHS": dict(common, holds="geographic-proxy", variable="district"),
        "IHPS": dict(common, holds="constructed", derivation=KEY),
    }


def _load(parts, **extra):
    return SamplingRecord.from_config("Malawi", "2016-17", {FIELD: parts, **extra})


def test_component_sources_alone_make_a_record_without_a_design_claim():
    parts = _parts()
    r = _load(parts)
    parts["IHS"]["holds"] = "native-label"
    assert r.served_strata_by_component["IHS"]["holds"] == "geographic-proxy"
    assert r.strata_holds is None and r.served_strata is None
    assert r.design_tag is None and not r.documented
    assert json.loads(json.dumps(r))[FIELD] == _parts()
    with pytest.raises(TypeError):
        r[FIELD]["IHPS"]["variable"] = "district"
    with pytest.raises(ValueError, match="served_strata_by_component"):
        _load(_parts(), served_strata=parts["IHS"])


@pytest.mark.parametrize("invalid", [
    {}, "IHS", ["IHS", "IHPS"], {"IHS": _parts()["IHS"]},
    {**_parts(), "Unknown": _parts()["IHS"]},
    {**_parts(), "IHPS": None}, {**_parts(), "IHPS": {}},
    {**_parts(), "IHS": dict(_parts()["IHS"], locator="  ")},
    {**_parts(), "IHS": dict(_parts()["IHS"], variable=None)},
    {**_parts(), "IHPS": dict(_parts()["IHPS"], derivation="Malawi::assets::x")},
    {**_parts(), "IHPS": dict(_parts()["IHPS"], selector="ihps_weight")},
])
def test_partial_unknown_or_unsupported_components_fail(invalid):
    with pytest.raises(ValueError, match="served_strata_by_component"):
        _load(invalid)


def test_component_readings_match_the_registry_and_the_cover_fields():
    waves = sampling_records("Malawi")
    assert {w for w, r in waves.items() if r.get(FIELD)} == set(COUNTS)
    entry = derivation_records("Malawi")[KEY]
    assert entry.rows == {"SampleComponent": "IHPS"}
    for wave in COUNTS:
        record = waves[wave]
        assert record.strata_holds is None
        assert set(record[FIELD]) == set(COUNTS[wave])
        cross = record[FIELD]["IHS"]
        assert cross["holds"] == "geographic-proxy"
        assert cross["variable"] == "district (Cross_Sectional/hh_mod_a_filt.dta)"
        assert "derivation" not in cross
        panel = record[FIELD]["IHPS"]
        if wave in entry.waves:
            assert panel["holds"] == "constructed" and panel["derivation"] == KEY
        else:
            assert wave == "2024-25"
            assert panel["holds"] == "native-label"
            assert panel["variable"] == "strata (Panel/hh_mod_a_filt_24.dta)"
            assert "derivation" not in panel
    assert waves["2013-14"].strata_holds == "native-label"


@pytest.mark.requires_s3
def test_every_served_row_has_the_matching_component_record():
    country = ll.Country("Malawi")
    for frame in (country.sample(), ll.Feature("sample")(["Malawi"])):
        for wave, counts in COUNTS.items():
            here = frame.xs(wave, level="t")
            parts = frame.attrs["sampling"]["Malawi"][wave][FIELD]
            assert parts == country.sampling[wave][FIELD]
            component = here["SampleComponent"]
            assert component.notna().all()
            assert component.value_counts().to_dict() == counts
            holds = component.map({k: block["holds"] for k, block in parts.items()})
            assert holds.notna().all()
            cross = holds.eq("geographic-proxy")
            assert cross.sum() == counts["IHS"]
            assert here.loc[cross, "strata"].eq(here.loc[cross, "District"]).all()
            assert here.loc[~cross, "strata"].nunique() == 6
            stamped = here["Derivation"].fillna("").map(lambda s: KEY in s.split(MULTI_SEP))
            assert stamped.eq(holds.eq("constructed")).all()
            if wave == "2024-25":
                shared = cross & here["ihps_weight"].notna()
                assert shared.sum() == 815
                assert here.loc[shared, "ihps_strata"].notna().all()
                assert holds.eq("native-label").sum() == counts["IHPS"]
                assert here.loc[~cross, "strata"].eq(here.loc[~cross, "ihps_strata"]).all()
