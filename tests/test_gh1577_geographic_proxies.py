"""Served geography and the IHS2 producer label mapping."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.derivations import derivation_records, resolve_callable
from lsms_library.sampling import sampling_records


KEY = "Malawi::sample::ihs2-stratum-label"
PROXIES = {
    ("Malawi", "2010-11"): "hh_a01 (Full_Sample/Household/hh_mod_a_filt.dta)",
    ("GhanaLSS", "2005-06"): "region (parta/sec0.dta)",
    ("GhanaLSS", "2012-13"): "region (PARTA/g6loc_edt.dta)",
    ("GhanaLSS", "2016-17"): "region (g7sec0.dta)",
    **{("CotedIvoire", f"19{y}-{y+1}"): f"REGION (WEIGHT{y}.DAT)" for y in range(85, 89)},
}


@pytest.mark.parametrize("country,wave", PROXIES)
def test_proxy_names_the_source_geography(country, wave):
    record = sampling_records(country)[wave]
    assert record.strata_holds == "geographic-proxy"
    assert record.served_strata["variable"] == PROXIES[country, wave]
    assert record.design_tag is None
    assert "derivation" not in record.served_strata
    spec = ll.Country(country, preload_panel_ids=False)[wave].resources["sample"]
    if wave == "2005-06":
        spec = next(v for v in spec.values()
                    if isinstance(v, dict) and "strata" in v.get("myvars", {}))
    source = spec["myvars"]["strata"]
    if country == "Malawi":
        source, lookup = source
        assert lookup["mappings"] == ["district", "Alternate Spelling", "Preferred Label"]
    file = spec["file"]
    if isinstance(file, list):
        file, = file
    variable, path = record.served_strata["variable"].split(" (")
    assert variable == source and file.endswith(path.rstrip(")"))


def test_ihs2_formatter_does_not_add_a_table():
    wave = ll.Country("Malawi", preload_panel_ids=False)["2004-05"]
    # Wave exposes script stems as tables, except for its own module.
    assert "sample" in wave.features
    for name in ("sample", "interview_date", "consumption"):
        assert callable(wave.formatting_functions[name])
    assert isinstance(wave.mapping, dict)
    for name in ("mapping", "2004-05"):
        assert name not in wave.features
        with pytest.raises(AttributeError):
            wave.__getattr__(name)


def test_remap_is_a_subset_of_one_labelled_field():
    record = sampling_records("Malawi")["2004-05"]
    assert record.strata_holds == "remapped-label"
    assert record.served_strata["variable"] == "strata (sec_a.dta)"
    assert record.served_strata["derivation"] == KEY
    entry = derivation_records("Malawi")[KEY]
    assert list(entry.waves) == ["2004-05"]
    hook = resolve_callable(entry.function.split(":")[0] + ":sample")
    replay = resolve_callable(entry.function)
    original = pd.Series(["City", "Town, non-city", None], index=[4, 8, 2])
    table = pd.DataFrame({"Alternate Spelling": ["Town, non-city"],
                          "Preferred Label": ["Town"]})
    served = replay(original, table)
    assert served.tolist()[:2] == ["City", "Town"]
    df = pd.DataFrame({"strata": served, "_strata_label": original, "weight": 1.5})
    out = hook(df)
    assert "_strata_label" not in out
    assert out.Derivation.dropna().to_dict() == {8: KEY}
    pd.testing.assert_frame_equal(out[["strata", "weight"]], df[["strata", "weight"]])
    df.loc[4, "strata"] = pd.NA
    with pytest.raises(RuntimeError, match="availability"):
        hook(df)


@pytest.mark.requires_s3
def test_ihs2_changed_labels_and_unchanged_stratum_membership():
    from lsms_library.local_tools import format_id, get_dataframe
    country = ll.Country("Malawi")
    wave = country["2004-05"]
    path = wave.file_path / "Data" / "sec_a.dta"
    columns = ["case_id", "strata"]
    codes = get_dataframe(path, columns=columns, convert_categoricals=False, missing_codes=False)
    labels = get_dataframe(path, columns=columns)
    rows = country.sample(waves=["2004-05"])
    assert rows.attrs["derivations"]["Malawi"][KEY]["rows"] == 1680
    assert rows.attrs["sampling"]["Malawi"]["2004-05"].strata_holds == "remapped-label"
    served = rows.droplevel("t").sort_index()
    source = labels.set_index(labels.case_id.map(format_id)).strata.astype("string").sort_index()
    numeric = codes.set_index(codes.case_id.map(format_id)).strata.sort_index()
    assert source.index.equals(served.index) and numeric.index.equals(served.index)
    assert len(served) == 11280 and source.notna().all()
    changed = source.ne(served.strata)
    assert changed.value_counts().to_dict() == {False: 9600, True: 1680}
    assert source[changed].value_counts().to_dict() == {
        "Lilongwe,non-city": 960, "Zomba, non-city": 480, "Blantyre, non-city": 240}
    assert source.nunique() == served.strata.nunique() == 30
    assert len(pd.DataFrame({"before": source, "after": served.strata}).drop_duplicates()) == 30
    assert served.Derivation.eq(KEY).fillna(False).eq(changed).all()
    assert served.Derivation[~changed].isna().all()
    inputs = country.derivation_inputs(KEY).droplevel("t").sort_index()
    assert inputs.index.equals(served.index[changed])
    assert numeric[changed].eq(inputs.strata).all()
    assert source[changed].eq(inputs.strata_label).all()
    replay = resolve_callable(derivation_records("Malawi")[KEY].function)
    restored = replay(inputs.strata_label, wave.categorical_mapping["district"])
    assert restored.eq(served.strata[changed]).all()
