"""GH #2619. Trace historical cluster geography without downloading a survey."""

from pathlib import Path

import pandas as pd

import lsms_library as ll
from lsms_library.countries.GhanaAHIES._ import ghanaahies
from lsms_library.countries.GhanaLSS._.ghanalss import appendix_i_cluster_attributes
from lsms_library.local_tools import code_label_map
from lsms_library.paths import countries_root


def _clusters(record):
    # None of these surveys supplies a separate sample.Region or sample.District.
    assert set(record.geography) == {"cluster_features"}
    return record.geography["cluster_features"]


def _populated(field, level, comparison, *sources):
    assert field["coverage"] == "complete"
    assert field["level"] == level
    assert field["parents"] == []
    assert field["comparability"] == comparison
    for source in sources:
        assert source in field["source"]


def test_erhs_woreda_names_do_not_need_a_state_to_disambiguate_them():
    folder = str(countries_root() / "EthiopiaRHS" / "_")
    lookup = pd.DataFrame({
        name: code_label_map(f"erhs_village_{name.lower()}", [folder], value=name, dual_keys=False)
        for name in ("Woreda", "Region")
    })
    assert len(lookup) == 18 and lookup.notna().all().all()
    assert lookup.Woreda.nunique() == 15
    assert lookup.groupby("Woreda").Region.nunique().eq(1).all()


def test_erhs_uses_the_same_association_lookups_on_seven_cluster_waves():
    country = ll.Country("EthiopiaRHS", preload_panel_ids=False)
    records = country.sampling
    assert set(records) == set(country.waves)
    assert all(r.strata_holds == "geographic-proxy" for r in records.values())
    assert "cluster_features" not in country["1989"].resources
    assert records["1989"].geography is None
    inputs = {
        "1994a": ("demo123.dta", "q1c"),
        "1994b": ("demo123.dta", "q1c"),
        "1995": ("demo123.dta", "q1c"),
        "1997": ("age_sex_r4.dta", "q1c"),
        "1999": ("roster.tab", "q1c"),
        "2004": ("consumptionaggregates_123456.tab", "paid"),
        "2009": ("consumptionAggrgates_r7.tab", "pa"),
    }
    assert set(inputs) == set(records) - {"1989"}
    for wave, (filename, association) in inputs.items():
        spec = country[wave].resources["cluster_features"]
        assert spec["file"] == filename and spec["converted_categoricals"] is False
        assert spec["idxvars"]["v"] == association
        fields = _clusters(records[wave])
        assert set(fields) == {"Region", "District"}
        comparison = "first" if wave == "1994a" else "same-definition"
        # The column is District; the level keeps the survey's own name (GH #2842).
        for name, level, label in [("Region", "regional state", "Region"),
                                   ("District", "woreda", "Woreda")]:
            lookup = f"erhs_village_{label.lower()}"
            assert spec["myvars"][name] == [association, {"mappings": [lookup, "Code", label]}]
            _populated(fields[name], level, comparison, f"{wave}/Data/{filename}", association, lookup)
            if wave == "1999":
                warning = fields[name]["meaning"] + " " + fields[name]["note"]
                assert all(s in warning for s in ("1997", "Round 4", "Round 5", "#2565"))
        assert "q1b" in fields["District"]["source"]
    for wave, food in [("1994b", "food2.dta"), ("1995", "food3.dta")]:
        assert food in records[wave].served_strata["variable"]
        assert food not in _clusters(records[wave])["Region"]["source"]
    assert "cons6" in _clusters(records["2004"])["Region"]["note"]


def test_ahies_quarterly_labels_come_from_the_annual_person_file():
    country = ll.Country("GhanaAHIES", preload_panel_ids=False)
    quarters = [f"{y}Q{q}" for y in (2022, 2023, 2024) for q in range(1, 5)]
    assert country.waves == quarters
    assert set(country.sampling) == set(quarters)
    for wave, record in country.sampling.items():
        assert record.strata_holds == "constructed"
        assert record.served_strata["derivation"] == ghanaahies.REGION_LOCALITY_STRATUM
        folder = country[wave].file_path
        assert folder.name == wave[:4]
        filename = Path(ghanaahies.person_file(folder / "_" / "cluster_features.py")).name
        fields = _clusters(record)
        assert set(fields) == {"Region", "District"}
        comparison = "first" if wave == quarters[0] else "same-definition"
        for name, variable in [("Region", "region"), ("District", "regdist")]:
            assert ghanaahies.CLUSTER_COLS[variable] == name
            _populated(fields[name], name.lower(), comparison, filename, variable, "quarter")
            assert "2021" in fields[name]["meaning"]
            assert f"{folder.name}/_/cluster_features.py" in fields[name]["locator"]


def test_ahies_keeps_quarter_specific_labels_on_the_same_cluster():
    # Synthetic contrast. Repeating a key is no reason to carry a name forward.
    people = pd.DataFrame({
        "quarter": ["2023Q1", "2023Q2", "2023Q3", "2023Q4"],
        "cluster": 1,
        "region": ["North", "NORTH", "South", "South"],
        "regdist": [" Plain", "Plain", "Plain", "River "],
        "urbrur": "Urban",
    })
    clusters = ghanaahies.build_cluster_features(people, 2023)
    assert clusters.index.get_level_values("t").tolist() == people.quarter.tolist()
    assert clusters.Region.tolist() == people.region.tolist()
    assert clusters.District.tolist() == ["Plain", "Plain", "Plain", "River"]


def test_glss_appendix_zones_cross_region_boundaries_and_include_accra_in_coastal():
    for year, offset in [("yr1", 1000), ("yr2", 2000)]:
        appendix = appendix_i_cluster_attributes(year, offset)
        assert appendix.groupby("Region").Ecological_zone.nunique().gt(1).any()
        assert appendix.groupby("Ecological_zone").Region.nunique().gt(1).all()
        accra = appendix.loc[appendix.Region.eq("Greater Accra"), "Ecological_zone"]
        assert set(accra) == {"Coastal"}


def test_glss_compares_zones_to_the_last_served_round():
    country = ll.Country("GhanaLSS", preload_panel_ids=False)
    records = country.sampling
    assert records["1988-89"].cluster_id_continuity == "wave-scoped"
    for wave, year in [("1987-88", "yr1"), ("1988-89", "yr2")]:
        assert records[wave].strata_holds == "absent"
        spec = country[wave].resources["cluster_features"]
        assert spec["file"] == "Y01A.DAT" and not spec["myvars"]
        fields = _clusters(records[wave])
        comparison = "first" if year == "yr1" else "same-definition"
        for name, level, variable in [
            ("Region", "region", "Reg"),
            ("Ecological_zone", "ecological zone", "EcoZone"),
        ]:
            _populated(fields[name], level, comparison, "Y01A.DAT", "CLUST", "Appendix I", year, variable)
            assert "appendix_i_clusters.org" in fields[name]["locator"]
    zones = {
        wave: _clusters(record)["Ecological_zone"] for wave, record in records.items()
        if "Ecological_zone" in _clusters(record)
    }
    assert set(zones) == {"1987-88", "1988-89", "2012-13"}
    later = zones["2012-13"]
    assert country["2012-13"].resources["cluster_features"]["myvars"]["Ecological_zone"] == "ez"
    _populated(later, "ecological zone", "changed", "PARTA/g6loc_edt.dta", "ez")
    assert "1988-89" in later["note"] and "GAMA" in later["note"]


def test_glss_residence_regions_keep_their_own_sources_and_code_lists():
    country = ll.Country("GhanaLSS", preload_panel_ids=False)
    records = country.sampling
    assert set(records) == set(country.waves)
    for record in records.values():
        assert _clusters(record)["District"]["coverage"] == "absent"
    # The cluster source differs from the sample proxy in GLSS5 and GLSS7.
    inputs = {
        "1991-92": ("POV_GH.DTA", "POV_GH.DTA"),
        "1998-99": ("SEC0A.DTA", "SEC0A.DTA"),
        "2005-06": ("aggregates/pov_gh5.dta", "parta/sec0.dta"),
        "2012-13": ("PARTA/g6loc_edt.dta", "PARTA/g6loc_edt.dta"),
        "2016-17": ("g7sec8h.dta", "g7sec0.dta"),
    }
    assert set(inputs) == set(records) - {"1987-88", "1988-89"}
    for wave, (source, proxy) in inputs.items():
        record = records[wave]
        assert record.strata_holds == "geographic-proxy"
        assert record.served_strata["variable"] == f"region ({proxy})"
        spec = country[wave].resources["cluster_features"]
        assert spec["file"] in (source, [source])
        assert spec["myvars"]["Region"] == "region"
        _populated(_clusters(record)["Region"], "region", "same-definition", source, "region")
    glss4 = _clusters(records["1998-99"])["Region"]
    assert "residence_region" in glss4["source"]
    # The same numeric codes have different residence meanings. Tie the
    # note to the two lookups, leaving the birthplace order independent.
    previous = country["1991-92"].formatting_functions["Region"]
    current = country["1998-99"].formatting_functions
    swapped = [k for k in range(1, 11) if previous(k) != current["Region"](k)]
    assert {previous(k) for k in swapped} == {"Eastern", "Volta"}
    for k in swapped:
        assert current["Birthplace"](k) == previous(k)
        assert current["Region"](k) in glss4["note"]
    assert "birthplace" in glss4["note"]
    assert "title case" in _clusters(records["2005-06"])["Region"]["meaning"]
