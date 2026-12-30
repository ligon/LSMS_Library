"""GH #449 / #2290 -- only invented frames, real declarations/finalizer, forbid raw IO."""
from pathlib import Path

import pandas as pd
import pytest
import yaml

from lsms_library import Country, country, local_tools
from lsms_library.countries.Tanzania._ import tanzania_geovariables as geo
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.source_access import WaveSources


# Independent, source-specific expectations. The member paths below are
# purposefully not constructed from the producer's manifest.
DATA = "Tanzania/2008-15/Data/"
R1_HH = DATA + "NPS-R1/HH.Geovariables_Y1.dta"
R1_PLOT = DATA + "NPS-R1/Plot.Geovariables_Y1_revised2.dta"
R2_HH = DATA + "NPS-R2/HH.Geovariables_Y2.dta"
R2_PLOT = DATA + "NPS-R2/Plot.Geovariables_Y2.dta"
R3_HH = DATA + "NPS-R3/HouseholdGeovars_Y3.dta"
R3_PLOT = DATA + "NPS-R3/PlotGeovars_Y3.dta"
R4_OFFSET = DATA + "NPS-R4/npsy4.ea.offset.dta"
HH_COVARIATES = ["dist01", "dist02", "dist03", "dist04", "dist05", "soil01", "soil02"]
R12_HH_FIELDS = HH_COVARIATES + ["lat_modified", "lon_modified"]
R3_HH_FIELDS = HH_COVARIATES + ["lat_dd_mod", "lon_dd_mod"]
CASES = [
    (R1_HH, 76, 1, "2008-09", ["hhid"], R12_HH_FIELDS),
    (R1_PLOT, 76, 1, "2008-09", ["hhid", "plotnum"], ["dist01"]),
    (R2_HH, 1050, 2, "2010-11", ["y2_hhid"], R12_HH_FIELDS),
    (R2_PLOT, 1050, 2, "2010-11", ["y2_hhid", "plotnum"], ["dist01"]),
    (R3_HH, 2252, 3, "2012-13", ["y3_hhid"], R3_HH_FIELDS),
    (R3_PLOT, 2252, 3, "2012-13", ["y3_hhid", "plotnum"],
     ["plot01", "plot02", "plot03", "plot04"]),
]
COUNTRIES = Path(local_tools.__file__).resolve().parent / "countries"


@pytest.fixture(autouse=True)
def no_native_io(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("this synthetic test must not invoke a native or parquet reader/writer")

    for module, names in [(local_tools, ("get_dataframe", "to_parquet")),
                          (country, ("get_dataframe", "to_parquet")),
                          (pd, ("read_stata", "read_parquet"))]:
        for name in names:
            monkeypatch.setattr(module, name, forbidden)


def invented(keys, fields, ids, plots=None):
    out = pd.DataFrame({keys[0]: pd.array(ids, dtype="object")})
    if len(keys) == 2:
        out[keys[1]] = pd.array(plots, dtype="object")
    for i, f in enumerate(fields):
        out[f] = pd.array([i + j + 0.125 if j % 2 == 0 else pd.NA
                           for j in range(len(ids))], dtype="Float64")
    # Poison extra columns/attrs that must never be admitted. Plot members
    # continue to reject all coordinate columns.
    extra = {"ea_id": "not-sample", "unrelated": "not-admitted", "round": 4}
    for coord in ("lat_modified", "lon_modified", "lat_dd_mod", "lon_dd_mod"):
        if coord not in fields:
            extra[coord] = None
    out = out.assign(**extra)
    out.attrs["untrusted_source_metadata"] = "not-admitted"
    out.index = pd.Index([f"invented-{i}" for i in range(len(out))])
    return out


@pytest.mark.parametrize("path,catalog,round_no,wave,keys,fields", CASES)
def test_exact_source_key_allowlist_and_bridge_conserve_six_members(
        path, catalog, round_no, wave, keys, fields):
    source = geo.SOURCES[path]
    assert (source.catalog, source.round, source.wave) == (catalog, round_no, wave)
    assert source.keys == tuple(keys)
    sidecar = yaml.safe_load((COUNTRIES / (path + ".dvc")).read_text())["outs"][0]
    assert (source.member, source.md5, source.size) == (
        sidecar["path"], sidecar["md5"], sidecar["size"])
    ids = ["00001", "00002", "00003"]
    raw = invented(keys, fields, ids, [1, "01", 3])
    native = geo.extract_native(path, raw)
    expected = raw.loc[:, keys + fields].reset_index(drop=True)
    expected.attrs.clear()
    pd.testing.assert_frame_equal(native.rows, expected, check_exact=True)
    assert native.rows.attrs == {}
    # The second row's measures are all missing but its source key is valid.
    cover = pd.DataFrame({"round": [round_no, round_no, round_no, 4, round_no],
                          "r_hhid": ["00002", "00001", "00001", "00004", "00003"],
                          "UPHI": [1, 2, 3, 4, 5]})
    bridged = geo.bridge_native(native, cover, {})
    expected = expected.rename(columns={keys[0]: "i", "plotnum": "plot_id"}).assign(t=wave)
    levels = ["t", "i"] + (["plot_id"] if len(keys) == 2 else [])
    pd.testing.assert_frame_equal(bridged.admitted, expected.set_index(levels), check_exact=True)
    assert bridged.admitted_positions == (0, 1, 2) and bridged.review == ()
    assert bridged.cover_review == ()
    assert bridged.admitted.attrs == {}
    assert list(bridged.admitted.index.get_level_values("i")) == ids


def test_source_manifest_and_units_do_not_treat_bare_names_as_concepts():
    # This assertion also runs in the actual xdist worker importing the helper.
    code = Path(__file__).resolve().parents[1] / "lsms_library"
    assert COUNTRIES == code / "countries"
    assert Path(geo.__file__).resolve() == (
        code / "countries/Tanzania/_/tanzania_geovariables.py")
    assert set(geo.SOURCES) == {c[0] for c in CASES}

    def meanings(path):
        return {f.name: (f.concept, f.unit) for f in geo.SOURCES[path].fields}

    for path in (R1_HH, R2_HH, R3_HH):
        assert meanings(path)["dist01"] == ("nearest_major_road", "km")
        assert meanings(path)["soil01"] == ("household_elevation", "m")
        assert meanings(path)["soil02"] == ("household_slope", "%")
    assert meanings(R1_HH)["dist03"] == ("nearest_market", "km")
    assert meanings(R1_HH)["lat_modified"] == ("latitude", "deg")
    assert meanings(R1_HH)["lon_modified"] == ("longitude", "deg")
    assert geo.SOURCES[R1_HH].offset_basis == "enumeration area"
    for path in (R2_HH, R3_HH):
        assert meanings(path)["dist03"] == ("nearest_agricultural_market", "km")
        assert geo.SOURCES[path].offset_basis is None
    assert meanings(R2_HH)["lat_modified"] == ("latitude", "deg")
    assert meanings(R2_HH)["lon_modified"] == ("longitude", "deg")
    assert meanings(R3_HH)["lat_dd_mod"] == ("latitude", "deg")
    assert meanings(R3_HH)["lon_dd_mod"] == ("longitude", "deg")
    assert meanings(R2_PLOT)["dist01"] == ("plot_to_household_distance", "km")
    assert meanings(R2_HH)["dist04"] == meanings(R3_HH)["dist05"] == (
        "nearest_border_crossing", "km")
    assert meanings(R2_HH)["dist05"] == meanings(R3_HH)["dist04"] == (
        "district_residence_headquarters", "km")
    assert tuple(v[1] for v in meanings(R3_PLOT).values()) == ("km", "%", "m", "index")
    assert meanings(R1_PLOT) == {"dist01": ("plot_to_household_distance", "km")}
    # Plot geovariables remain strictly coordinate-free.
    for path in (R1_PLOT, R2_PLOT, R3_PLOT):
        assert not {"latitude", "longitude"} & {f.concept for f in geo.SOURCES[path].fields}
    # WB 2862 R4 Refresh EA offset sidecar pin.
    r4_sidecar = yaml.safe_load((COUNTRIES / (R4_OFFSET + ".dvc")).read_text())["outs"][0]
    assert geo.R4_EA_OFFSET.path == R4_OFFSET
    assert (geo.R4_EA_OFFSET.member, geo.R4_EA_OFFSET.md5, geo.R4_EA_OFFSET.size) == (
        r4_sidecar["path"], r4_sidecar["md5"], r4_sidecar["size"])
    assert geo.R4_EA_OFFSET.offset_basis == "enumeration area"


@pytest.mark.parametrize("path", [
    DATA + "NPS-R2/TZY2.HH.Geovariables.dta",
    DATA + "NPS-R2/TZY2.PlotGeovaribales.dta",
    "Plot.Geovariables_Y2.dta",
    DATA + "NPS-R1/Plot.Geovariables_Y2.dta",
])
def test_rejects_unadmitted_member_even_with_a_plausible_schema(path):
    raw = invented(["y2_hhid", "plotnum"], ["dist01"], ["00000017"], ["01"])
    with pytest.raises(ValueError, match="unadmitted"):
        geo.extract_native(path, raw)


@pytest.mark.parametrize("path,keys,fields", [
    (R2_HH, ["y2_hhid"], R12_HH_FIELDS), (R2_PLOT, ["y2_hhid", "plotnum"], ["dist01"]),
])
def test_w2_leading_zero_key_is_neither_bare_text_nor_numeric(path, keys, fields):
    padded = "0000000000000017"
    raw = invented(keys, fields, [padded, "17", 17], ["01", "01", "01"])
    cover = pd.DataFrame({"round": [2, 1, 3], "r_hhid": [padded, "17", "17"]})
    result = geo.bridge_native(geo.extract_native(path, raw), cover, {})
    assert list(result.admitted.index.get_level_values("i")) == [padded]
    assert result.review == (geo.ReviewRow(1, ("unmatched_cover_key",)),
                             geo.ReviewRow(2, ("malformed_household_key",)))


def test_missing_and_duplicate_columns_refuse_without_row_values():
    raw = invented(["y2_hhid", "plotnum"], ["dist01"], ["00000017"], ["01"])
    with pytest.raises(ValueError, match="missing required columns: plotnum"):
        geo.extract_native(R2_PLOT, raw.drop(columns="plotnum"))
    with pytest.raises(ValueError, match="duplicate source column names") as caught:
        geo.extract_native(R2_PLOT, pd.concat([raw, raw[["dist01"]]], axis=1))
    assert "00000017" not in str(caught.value)


@pytest.mark.parametrize("source_path,keys,fields", [
    (R3_HH, ["y3_hhid"], R3_HH_FIELDS), (R3_PLOT, ["y3_hhid", "plotnum"], ["plot01",
       "plot02", "plot03", "plot04"]),
])
def test_review_partitions_round_conflicts_duplicates_bad_keys_and_collision(
        source_path, keys, fields, caplog):
    ids = ["0012", "0013", "0013", "0014", "0015", "12", 12, " 0012", None,
           "0016", "0017", "0018", "0018", "0019"]
    plots = [1, 1, 1, 1, 2, 1, 1, 1, 1, None, "07", "01", "1", ""]
    raw = invented(keys, fields, ids, plots)
    # Equal duplicates at positions 1 and 2 are still disallowed. The
    # conflicting HH values at positions 11 and 12 are separately refused.
    raw.loc[[raw.index[1], raw.index[2]], fields] = 7.0
    cover = pd.DataFrame({"round": [3, 3, 3, 3, 3, 3, 3, 3, 3, 4, "3", 3],
                         "r_hhid": ["0012", "0012", "0013", "0014", "0015",
                                    "0016", "0017", "0018", "0019", "12",
                                    "not-3", pd.NA]})
    # 0014 maps onto a different raw household holding the target. The
    # households' plots have different numbers, which cannot cure the collision.
    updated = {"2012-13": {"0014": "0015"}}
    native = geo.extract_native(source_path, raw)
    result = geo.bridge_native(native, cover, updated)
    review = {r.position: r.reasons for r in result.review}
    assert review[1] == review[2] == ("duplicate_native_key",)
    assert review[3] == review[4] == ("ambiguous_canonical_household",)
    assert review[5] == ("unmatched_cover_key",)  # only W4; 0012 is not 12
    assert review[6] == review[7] == review[8] == ("malformed_household_key",)
    if len(keys) == 2:
        assert review[9] == review[13] == ("malformed_plot_key",)
        assert result.admitted_positions == (0, 10, 11, 12)
        assert list(result.admitted.index.get_level_values("plot_id")) == [1, "07", "01", "1"]
    else:
        assert review[11] == review[12] == ("duplicate_native_key",)
        assert result.admitted_positions == (0, 9, 10, 13)
    assert sorted((*result.admitted_positions, *review)) == list(range(len(raw)))
    pd.testing.assert_frame_equal(
        result.admitted.reset_index(drop=True),
        native.rows.iloc[list(result.admitted_positions)][fields].reset_index(drop=True),
        check_exact=True)
    assert result.cover_review == (geo.ReviewRow(10, ("malformed_cover_round",)),
                                   geo.ReviewRow(11, ("malformed_cover_household_key",)))
    assert "0012" not in repr(result)
    assert caplog.records == []


def test_w3_household_only_corrections_preserve_source_and_raw_input_walk(monkeypatch):
    replacements = {"old-A": "new-A", "old-B": "new-B"}
    monkeypatch.setattr(plots, "Y3_HHID_CORRECTIONS", replacements)
    wave = "2012-13"
    ids = ["missing", "old-B", "old-A", "exact"]
    raw = invented(["y3_hhid"], R3_HH_FIELDS, ids)
    native = geo.extract_native(R3_HH, raw)
    before = native.rows.copy(deep=True)
    cover = pd.DataFrame({"round": [3, 3, 3, 3, 4],
                          "r_hhid": ["exact", "new-A", "new-B", "new-A", "missing"]})
    walk = {wave: {"new-A": "panel-A", "panel-A": "too-far", "new-B": "panel-B"}}
    result = geo.bridge_native(native, cover, walk)
    pd.testing.assert_frame_equal(native.rows, before, check_exact=True)
    assert result.admitted_positions == (1, 2, 3)
    assert result.corrected_positions == (1, 2)
    assert result.review == (geo.ReviewRow(0, ("unmatched_cover_key",)),)
    assert list(result.admitted.index.get_level_values("i")) == ["new-B", "new-A", "exact"]
    pd.testing.assert_frame_equal(result.admitted.reset_index(drop=True),
                                  before.loc[1:, R3_HH_FIELDS].reset_index(drop=True),
                                  check_exact=True)
    served = geo._serving_fields(result, "household_geovariables")
    key = "Tanzania::household_geovariables::y3-hhid-upd-correction"
    assert served.Derivation.dropna().tolist() == [key, key]
    assert served.Derivation.isna().tolist() == [False, False, True]
    assert set(served.SourceMember) == {"2252/HouseholdGeovars_Y3.dta"}
    assert "y3_hhid" not in served

    # The input reader follows the same admission rules. The framework
    # walks the UPD number once and leaves the original answer untouched.
    def selected(sources, path, columns, *, checksum):
        assert sources._wave.year == wave
        if path == "Data/upd4_hh_a.dta":
            assert checksum == "dd8133164050755f4e2e33d37f08daa3"
            assert tuple(columns) == ("round", "r_hhid")
            return cover
        assert path == "Data/NPS-R3/HouseholdGeovars_Y3.dta"
        assert checksum == "255b31633e2b54ec44f9d7fc45ce62b5"
        assert list(columns) == ["y3_hhid", *R3_HH_FIELDS]
        return raw

    # The derivation registry loads a fresh copy of the country module by
    # path. Intercept the source reader common to both copies.
    monkeypatch.setattr(WaveSources, "read", selected)
    monkeypatch.setattr(Country, "updated_ids", property(lambda self: walk))
    c = Country("Tanzania", preload_panel_ids=False)
    record = c.derivations("household_geovariables")[key]
    assert tuple(record.columns) == ("i",) and tuple(record.waves) == (wave,)
    inputs = c.derivation_inputs(key)
    assert list(inputs.columns) == ["y3_hhid", "member"]
    assert list(inputs.index) == [(wave, "panel-B"), (wave, "panel-A")]
    assert inputs.y3_hhid.tolist() == ["old-B", "old-A"]
    assert set(inputs.member) == set(served.SourceMember)
    pd.testing.assert_frame_equal(c.derivation_inputs(key, wave=wave), inputs, check_exact=True)
    with pytest.raises(ValueError, match="2012-13"):
        c.derivation_inputs(key, wave="2010-11")


def test_w3_household_corrections_never_change_plots_or_earlier_rounds(monkeypatch):
    monkeypatch.setattr(plots, "Y3_HHID_CORRECTIONS", {"old": "new"})
    for path, _, rd, _, keys, fields in CASES:
        if path == R3_HH:
            continue
        frame = invented(keys, fields, ["old", "exact"], [1, 2])
        cover = pd.DataFrame({"round": [rd, rd], "r_hhid": ["new", "exact"]})
        result = geo.bridge_native(geo.extract_native(path, frame), cover, {})
        assert result.corrected_positions == ()
        assert result.admitted_positions == (1,)
        assert result.review == (geo.ReviewRow(0, ("unmatched_cover_key",)),)


def test_w3_household_corrections_cannot_bypass_existing_checks(monkeypatch):
    monkeypatch.setattr(plots, "Y3_HHID_CORRECTIONS", {"old": "new"})

    def check(ids, cover, walk=None):
        raw = geo.extract_native(R3_HH, invented(["y3_hhid"], R3_HH_FIELDS, ids))
        upd = pd.DataFrame({"round": 3, "r_hhid": cover})
        return geo.bridge_native(raw, upd, walk or {})

    assert check(["old"], ["other"]).review == (geo.ReviewRow(0, ("unmatched_cover_key",)),)
    collision = check(["old"], ["new", "other"], {"2012-13": {"new": "other"}})
    assert collision.review == (geo.ReviewRow(0, ("ambiguous_canonical_household",)),)
    assert collision.corrected_positions == ()
    duplicates = check(["old", "old"], ["new"])
    assert duplicates.review == tuple(geo.ReviewRow(i, ("duplicate_native_key",)) for i in (0, 1))
    assert duplicates.corrected_positions == ()
    for ids, cover in [(["old", "new"], ["new"]), (["old"], ["old", "new"])]:
        with pytest.raises(ValueError, match="conflicting W3 household") as caught:
            check(ids, cover)
        assert str(caught.value) == "conflicting W3 household geovariables correction"


def test_plot_bridge_uses_own_household_key_not_household_geovars():
    hh = geo.extract_native(R2_HH, invented(["y2_hhid"], R12_HH_FIELDS, ["0001"]))
    plot = geo.extract_native(R2_PLOT, invented(["y2_hhid", "plotnum"], ["dist01"],
                                                ["0002", "0002"], [1, 2]))
    cover = pd.DataFrame({"round": [2, 2], "r_hhid": ["0001", "0002"]})
    assert list(geo.bridge_native(hh, cover, {}).admitted.index) == [("2010-11", "0001")]
    assert list(geo.bridge_native(plot, cover, {}).admitted.index) == [
        ("2010-11", "0002", 1), ("2010-11", "0002", 2)]


def test_combined_reasons_are_private_and_no_bad_row_is_hidden():
    raw = invented(["y2_hhid", "plotnum"], ["dist01"], ["absent", "absent", "other"],
                   ["01", "01", None])
    result = geo.bridge_native(geo.extract_native(R2_PLOT, raw),
                               pd.DataFrame({"round": [2], "r_hhid": ["only-in-cover"]}), {})
    assert list(result.admitted.index.names) == ["t", "i", "plot_id"]
    assert len(result.admitted) == 0
    assert result.review == (
        geo.ReviewRow(0, ("unmatched_cover_key", "duplicate_native_key")),
        geo.ReviewRow(1, ("unmatched_cover_key", "duplicate_native_key")),
        geo.ReviewRow(2, ("unmatched_cover_key", "malformed_plot_key")))
    assert "absent" not in repr(result)


@pytest.mark.parametrize("path,keys,fields", [
    (R3_HH, ["y3_hhid"], R3_HH_FIELDS),
    (R3_PLOT, ["y3_hhid", "plotnum"], ["plot01", "plot02", "plot03", "plot04"]),
])
def test_real_finalizer_walks_once_before_its_sample_join(monkeypatch, path, keys, fields):
    wave = "2012-13"
    mapping = {wave: {"orig-A": "orig-B", "orig-B": "prev-C"}}
    # Make both observations nonempty for this boundary test (unit/mask
    # conservation, including hollow source rows, is checked above).
    raw = invented(keys, fields, ["orig-A", "orig-B"], ["01", "02"])
    raw.loc[raw.index[1], fields] = 3.5
    native = geo.extract_native(path, raw)
    bridged = geo.bridge_native(
        native, pd.DataFrame({"round": [3, 3], "r_hhid": ["orig-A", "orig-B"]}), mapping)
    assert list(bridged.admitted.index.get_level_values("i")) == ["orig-A", "orig-B"]
    walks = []

    def track_walk(frame, updated_ids, **kwargs):
        walks.append((tuple(frame.index.get_level_values("i")), updated_ids))
        return local_tools.id_walk(frame, updated_ids, **kwargs)

    monkeypatch.setattr(country, "id_walk", track_walk)
    c = Country("Tanzania", preload_panel_ids=False)
    c._updated_ids_cache = mapping
    c._panel_ids_attempted = True
    c.sample = lambda: pd.DataFrame(
        {"i": ["orig-B", "prev-C"], "t": [wave, wave], "v": ["sample-B", "sample-C"]}
    ).set_index(["i", "t"])
    scheme = {"index": "(" + ", ".join(bridged.admitted.index.names) + ")"}
    first = c._finalize_result(bridged.admitted, scheme, "invented_gh449")
    pd.testing.assert_index_equal(
        first.index.get_level_values("i"), pd.Index(["orig-B", "prev-C"], name="i"))
    assert list(first.index.get_level_values("v")) == ["sample-B", "sample-C"]
    assert first.attrs["id_converted"] is True
    second = c._finalize_result(first, {}, "invented_gh449")
    pd.testing.assert_frame_equal(second, first, check_exact=True)
    assert walks == [(("orig-A", "orig-B"), mapping)]


def test_eligibility_is_logical_and_separate_from_shared_folder():
    c = Country("Tanzania", preload_panel_ids=False)
    assert c["2012-13"].wave_folder == c["2014-15"].wave_folder == "2008-15"
    assert {w: len(geo.sources_for_wave(w)) for w in c.waves} == {
        "2008-09": 2, "2010-11": 2, "2012-13": 2, "2014-15": 1,
        "2019-20": 0, "2020-21": 0}
    for w in c.waves[:3]:
        hh, plot = geo.sources_for_wave(w)
        assert hh.plot_key is None and plot.plot_key is not None
        assert hh.wave == plot.wave == w
    (r4_off,) = geo.sources_for_wave("2014-15")
    assert r4_off == geo.R4_EA_OFFSET
    tables = {"household_geovariables", "plot_geovariables"}
    assert tables <= set(c.data_scheme)
    for w in c.waves:
        expected = tables if w in c.waves[:3] else {"household_geovariables"}
        assert tables.intersection(c[w].data_scheme) == expected


def test_shared_folder_driver_alone_cannot_enforce_w1_w3_eligibility(tmp_path, monkeypatch):
    # Keep the actual country wave map and the runtime's own declaration logic.
    # Only substitute the physical Wave folder with an invented driver.
    c = Country("Tanzania", preload_panel_ids=False)
    folder = tmp_path / "2008-15"
    (folder / "_").mkdir(parents=True)
    (folder / "_" / "invented_geovariables.py").touch()
    monkeypatch.setattr(country.Wave, "file_path", property(lambda self: tmp_path / self.wave_folder))
    # Baseline control: adding a script *without* opting into Logical Table
    # Waves still advertises all visits sharing the physical folder.
    assert "invented_geovariables" in c["2012-13"].data_scheme
    assert "invented_geovariables" in c["2014-15"].data_scheme
