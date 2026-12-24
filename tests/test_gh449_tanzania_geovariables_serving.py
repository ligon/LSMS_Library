"""Actual #449 registry/Make/cache routes, with strictly invented source leaves."""
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import Country, Feature, country, countries, local_tools
from lsms_library import _build_registry
from lsms_library._logical_waves import LogicalTableWave
from lsms_library.countries.Tanzania._ import tanzania_geovariables as geo
from lsms_library.paths import countries_root
from lsms_library.source_access import WaveSources


REPO = Path(__file__).resolve().parents[1]
WAVES = ("2008-09", "2010-11", "2012-13")
TABLES = ("household_geovariables", "plot_geovariables")
PANEL_MAP = {w: {f"00{r}-001": f"00{r}-002", f"00{r}-002": f"earlier-{r}"}
             for r, w in enumerate(WAVES, 1)}

# Expected operands from the held descriptors, not the implementation manifest.
COVER = "Data/upd4_hh_a.dta"
COVER_HASH = "dd8133164050755f4e2e33d37f08daa3"
MEMBERS = {
    TABLES[0]: (
        ("Data/NPS-R1/HH.Geovariables_Y1.dta", "a4c17010a1f9f25101868df5502d24fc"),
        ("Data/NPS-R2/HH.Geovariables_Y2.dta", "272ee4ce45e77c5e4786da59307af0b2"),
        ("Data/NPS-R3/HouseholdGeovars_Y3.dta", "255b31633e2b54ec44f9d7fc45ce62b5"),
    ),
    TABLES[1]: (
        ("Data/NPS-R1/Plot.Geovariables_Y1_revised2.dta", "c4da0c356b28ebfd745697996f2a0aa9"),
        ("Data/NPS-R2/Plot.Geovariables_Y2.dta", "53b22efb8fca37227a1844f600de290d"),
        ("Data/NPS-R3/PlotGeovars_Y3.dta", "e5766e507febbd369f45832c8fa45f72"),
    ),
}
HOUSEHOLD_KEYS = ("hhid", "y2_hhid", "y3_hhid")
HH_PAYLOAD = ("dist01", "dist02", "dist03", "dist04", "dist05", "soil01", "soil02")
PLOT_PAYLOAD = (("dist01",), ("dist01",), ("plot01", "plot02", "plot03", "plot04"))


def _fake_source(wave_sources, file, columns=None, *, checksum=None):
    """Only code used to substitute the approved native read leaf."""
    if os.getenv("GH449_FORBID_READER") == "1":
        raise AssertionError("warm replay tried to read an invented source")
    wave = wave_sources._wave
    assert wave.country.name == "Tanzania"
    assert wave.year in WAVES and wave.wave_folder == "2008-15"
    if file == COVER:
        assert checksum == COVER_HASH
        assert tuple(columns) == ("round", "r_hhid")
        rows = [(r, f"00{r}-{key}") for r in range(1, 4) for key in ("001", "002", "001")]
        # The same key exists for W4 but has no W3 membership.
        rows.append((4, "003-009"))
        result = pd.DataFrame(rows, columns=columns)
    else:
        r = WAVES.index(wave.year)
        if (file, checksum) == MEMBERS[TABLES[0]][r]:
            keys, fields = (HOUSEHOLD_KEYS[r],), HH_PAYLOAD
        else:
            assert (file, checksum) == MEMBERS[TABLES[1]][r]
            keys, fields = (HOUSEHOLD_KEYS[r], "plotnum"), PLOT_PAYLOAD[r]
        assert tuple(columns) == keys + fields
        ids = [f"00{r+1}-001", f"00{r+1}-002"]
        if r == 2:
            ids.append("003-009")  # synthetic unresolved W3 geovar household
        result = pd.DataFrame({keys[0]: ids})
        if "plotnum" in keys:
            result["plotnum"] = ["001", 2, "001"][:len(result)]
        for n, field in enumerate(fields):
            result[field] = pd.array([10 * (r+1) + n + 0.125, pd.NA, 70][:len(result)],
                                     dtype="Float64")
        # This is not actual coordinate data. Test the adapter even if a reader
        # erroneously hands it extra column names and metadata.
        result = result.assign(lat_modified=None, lon_modified=None, ea_id="not-sample")
        result.attrs["input_row_information"] = "must not enter caches"
    with open(os.environ["GH449_READ_LOG"], "a", encoding="utf-8") as log:
        print(json.dumps((wave.year, file, tuple(columns), checksum)), file=log)
    return result


def _install_invented_leaves(patches):
    """Called in both pytest and each real Make/Python child."""
    def panel_ids(c):
        assert c.name == "Tanzania"
        c._panel_ids_attempted = True
        c._panel_ids_cache = {}
        c._updated_ids_cache = PANEL_MAP

    def forbidden(*args, **kwargs):
        raise AssertionError("invented geo producer must not read another source or Sample")

    patches.setattr(Country, "_compute_panel_ids", panel_ids)
    patches.setattr(Country, "sample", forbidden, raising=False)
    patches.setattr(WaveSources, "read", _fake_source)
    patches.setattr(local_tools.DVCFS, "open", forbidden)


@pytest.fixture
def invented_leaves(tmp_path, monkeypatch):
    with monkeypatch.context() as m:
        # Restore real class methods after each test. A small fixture module,
        # not a shim around Make/the writer/finalizer, patches the same read
        # boundaries in actual subprocesses and refuses to start on error.
        log = tmp_path / "source-calls.jsonl"
        m.setenv("GH449_READ_LOG", str(log))
        m.delenv("GH449_FORBID_READER", raising=False)
        m.setenv("LSMS_COUNTRIES_ROOT", str(REPO / "lsms_library/countries"))
        m.setenv("LSMS_DATA_DIR", str(tmp_path / "parquets"))
        m.delenv("LSMS_DATA_ROOT", raising=False)
        m.delenv("VAR_DIR", raising=False)
        # This fixture verifies the ordinary cache route independently of
        # suite-wide rebuild flags or a caller's selected build backend.
        m.setenv("LSMS_BUILD_BACKEND", "dvc")
        m.delenv("LSMS_NO_CACHE", raising=False)
        m.setenv("LSMS_SKIP_AUTH", "1")
        m.setenv("LSMS_BUILD_WORKERS", "1")
        m.setattr(country, "_REBUILD_HISTORY", {})
        fixture_dir = tmp_path / "fixture"
        fixture_dir.mkdir()
        test_file = Path(__file__).resolve()
        (fixture_dir / "sitecustomize.py").write_text(
            "import os, sys, traceback\n"
            "try:\n"
            f"    sys.path.insert(0, {str(test_file.parent)!r})\n"
            f"    from {test_file.stem} import _install_invented_leaves\n"
            "    import lsms_library\n"
            "    from pathlib import Path\n"
            "    from pytest import MonkeyPatch\n"
            f"    assert Path(lsms_library.__file__).resolve() == Path({str(REPO / 'lsms_library/__init__.py')!r})\n"
            "    _install_invented_leaves(MonkeyPatch())\n"
            "except BaseException:\n"
            "    os.write(2, traceback.format_exc(limit=8).encode()[-2000:])\n"
            "    os._exit(94)\n",
            encoding="utf-8")
        m.setenv("PYTHONPATH", os.pathsep.join(map(str, (REPO, fixture_dir))))
        _install_invented_leaves(m)
        # The panel-ID stub changes the build closure. Match a new
        # sitecustomize process instead of using a memo from earlier tests.
        _build_registry.clear_caches()
        yield log, tmp_path / "parquets"
    # Do not leave fingerprints of the mocked closure for later tests.
    _build_registry.clear_caches()


def _calls(log):
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


def _table(table, *, waves=None):
    c = Country("Tanzania")
    return getattr(c, table)(waves=waves)


def _test_frame(table, frame, *, feature=False):
    grain = ["t", "i"] + (["plot_id"] if table == TABLES[1] else [])
    assert set(frame.index.names) == set(grain + (["country"] if feature else []))
    assert frame.index.is_unique
    assert len(frame) == 6 and set(frame.index.get_level_values("t")) == set(WAVES)
    assert set(frame.index.get_level_values("i")) == {
        f"00{r}-002" for r in range(1, 4)} | {f"earlier-{r}" for r in range(1, 4)}
    assert list(frame["SourceMember"].str.split("/").str[0].unique()) == ["76", "1050", "2252"]
    assert set(frame.columns).isdisjoint({"lat_modified", "lon_modified", "ea_id", "v", "r_hhid"})
    assert "input_row_information" not in frame.attrs
    if table == TABLES[0]:
        assert frame.loc[frame.index.get_level_values("i") == "003-002",
                         "DistanceToBorderCrossing"].iloc[0] == 34.125
        assert frame.loc[frame.index.get_level_values("i") == "003-002",
                         "DistanceToDistrictHeadquarters"].iloc[0] == 33.125
        assert frame.xs("2008-09", level="t")["DistanceToAgriculturalMarket"].isna().all()
        assert frame.xs("2012-13", level="t")["DistanceToMarket"].isna().all()
    else:
        w1 = frame.xs("2008-09", level="t")
        assert w1.drop(columns=["SourceMember", "PlotDistanceToHousehold"]).isna().all().all()
        assert w1.loc[w1.index.get_level_values("plot_id") == "001",
                      "PlotDistanceToHousehold"].iloc[0] == 10.125
        assert w1.loc[w1.index.get_level_values("plot_id") == "2",
                      "PlotDistanceToHousehold"].isna().all()
        assert set(w1.index.get_level_values("plot_id")) == {"001", "2"}
        w2 = frame.xs("2010-11", level="t")
        assert w2.drop(columns=["SourceMember", "PlotDistanceToHousehold"]).isna().all().all()
        assert frame.xs("2012-13", level="t")["PlotSlope"].max() == 31.125
    # A whole native row of missing measurements is preserved by its
    # non-null release provenance, not a synthetic measurement.
    assert frame.loc[frame.index.get_level_values("i") == "earlier-3"].drop(
        columns="SourceMember").isna().all().all()


@pytest.mark.parametrize("name,year,folder,wave_type", [
    ("Tanzania", "2008-09", "2008-15", LogicalTableWave),
    ("Tanzania", "2014-15", "2008-15", LogicalTableWave),
    ("Nigeria", "2010Q3", "2010-11", country.Wave),
])
def test_getitem_reuses_constructor_opt_in_without_a_resources_lookup(
    monkeypatch, name, year, folder, wave_type,
):
    c = Country(name)

    def forbidden(_):
        raise AssertionError("module wave lookup must not read resources")

    with monkeypatch.context() as m:
        m.setattr(Country, "resources", property(forbidden))
        w = c[year]
    assert type(w) is wave_type
    assert (w.country, w.year, w.wave_folder) == (c, year, folder)
    if name == "Tanzania":
        assert set(w.features).intersection(TABLES) == (set(TABLES) if year in WAVES else set())


@pytest.mark.parametrize("scope", [None, {}, True, ["2008-09"]])
def test_only_nonempty_logical_table_wave_mapping_opts_in(monkeypatch, scope):
    get_resources = Country.resources.fget

    def resources(c):
        scheme = dict(get_resources(c))
        if scope is None:
            scheme.pop("Logical Table Waves")
        else:
            scheme["Logical Table Waves"] = scope
        return scheme

    monkeypatch.setattr(Country, "resources", property(resources))
    c = Country("Tanzania")
    assert type(c["2008-09"]) is country.Wave


@pytest.mark.parametrize("table", TABLES)
@pytest.mark.parametrize("first_reader", ["country", "feature"])
def test_public_cold_warm_tanzania_and_feature(fresh_process_fingerprints, invented_leaves, table, first_reader,
                                              capfd):
    log, root = invented_leaves
    # Uganda serves the household table since GH #2240.
    serving = {"household_geovariables": ["Tanzania", "Uganda"], "plot_geovariables": ["Tanzania"]}[table]
    assert countries(table) == serving
    f = Feature(table)
    assert f.countries == serving
    if first_reader == "country":
        cold = _table(table)
        _test_frame(table, cold)
    else:
        cold = f(["Tanzania"], currency=None)
        _test_frame(table, cold, feature=True)
    calls = _calls(log)
    assert Counter((year, path, checksum) for year, path, cols, checksum in calls) == Counter(
        [(WAVES[0], COVER, COVER_HASH)] +
        [(w, path, checksum) for w, (path, checksum) in zip(WAVES, MEMBERS[table])])
    packet = capfd.readouterr()
    assert ("held 1 for review (unmatched_cover_key=1)" in packet.err
            or "held 1 for review (unmatched_cover_key=1)" in packet.out)
    assert "003-009" not in packet.err + packet.out
    cache = root / "Tanzania/var" / (table + ".parquet")
    before = (cache.stat().st_mtime_ns, cache.read_bytes())
    c = Country("Tanzania")
    assert local_tools.read_parquet_cache_hash(cache) == c._table_cache_hash(table, c.waves)
    # No Sample above. A warm replay must also require no source or Sample.
    warm = _table(table)
    assembled = f(["Tanzania"], currency=None)
    wanted = assembled[assembled.index.get_level_values("t") == "2012-13"]
    if table == TABLES[0]:
        # Standard Feature assembly drops and reports the optional W1-only
        # field in this W3-only request. The Country shape retains the column.
        with pytest.warns(UserWarning, match="dropping all-NaN.*DistanceToMarket"):
            subset = f(["Tanzania"], currency=None, waves=["2012-13", "2014-15"])
        wanted = wanted.drop(columns="DistanceToMarket")
    else:
        subset = f(["Tanzania"], currency=None, waves=["2012-13", "2014-15"])
    pd.testing.assert_frame_equal(subset, wanted, check_exact=True)
    _test_frame(table, warm)
    _test_frame(table, assembled, feature=True)
    pd.testing.assert_frame_equal(
        assembled.xs("Tanzania", level="country").reorder_levels(warm.index.names).sort_index(),
        warm.sort_index(), check_exact=True, check_index_type=False)
    pd.testing.assert_frame_equal(cold, warm if first_reader == "country" else assembled,
                                  check_exact=True)
    if first_reader == "country":
        env = {**os.environ, "GH449_FORBID_READER": "1"}
        command = (
            "import sys, traceback\n"
            "from contextlib import suppress\n"
            "from lsms_library import Country, Feature, local_tools\n"
            "c = Country('Tanzania')\n"
            "try:\n"
            f"    assert len(c.{table}()) == 6\n"
            f"    assert len(Feature({table!r})(['Tanzania'], currency=None)) == 6\n"
            "except Exception:\n"
            "    traceback.print_exc()\n"
            "    with suppress(Exception):\n"
            f"        stored = local_tools.read_parquet_cache_hash({str(cache)!r})\n"
            f"        expected = c._table_cache_hash({table!r}, c.waves)\n"
            "        print(f'warm cache hash: stored {stored}, expected {expected}', file=sys.stderr)\n"
            "    sys.exit(1)\n"
        )
        child = subprocess.run([sys.executable, "-c", command], env=env, cwd=REPO,
                               capture_output=True, text=True, timeout=120)
        assert child.returncode == 0, (
            f"fresh warm replay exited {child.returncode} for {table}\n"
            f"stdout (tail): {child.stdout[-2000:]}\n"
            f"stderr (tail): {child.stderr[-2000:]}")
    assert _calls(log) == calls
    assert before == (cache.stat().st_mtime_ns, cache.read_bytes())
    wave_parquet = root / "Tanzania/2008-15/_" / (table + ".parquet")
    assert wave_parquet.is_file()
    staged = pd.read_parquet(wave_parquet)
    assert "v" not in staged.index.names and "v" not in staged.columns
    assert "id_converted" not in staged.attrs
    assert set(staged.index.get_level_values("i")) == {
        f"00{r}-{num}" for r in range(1, 4) for num in ("001", "002")}


@pytest.mark.parametrize("table", TABLES)
def test_ineligible_w4_and_later_waves_never_reach_source_or_cache(invented_leaves, table):
    log, root = invented_leaves
    c = Country("Tanzania")
    for w in ("2014-15", "2019-20", "2020-21"):
        assert table not in c[w].features
        with pytest.warns(UserWarning, match=f"Data scheme does not contain {table}"):
            missing, origin = c[w].grab_data(table, _with_origin=True)
        assert origin == "missing" and len(missing) == 0
    for w in WAVES:
        assert table in c[w].features
    absent = getattr(c, table)(waves=["2014-15", "2019-20"])
    levels = {"t", "i"} | ({"plot_id"} if table == TABLES[1] else set())
    assert set(absent.index.names) == levels and len(absent) == 0
    with pytest.raises(KeyError, match="not a valid wave"):
        getattr(c, table)(waves=["1900-01"])
    assert _calls(log) == []
    assert list(root.rglob("*.parquet")) == []


@pytest.mark.parametrize("backend", ["dvc", "make"])
def test_cold_logical_subset_and_ordinary_sample_linkage(invented_leaves, monkeypatch, backend):
    log, root = invented_leaves
    monkeypatch.setenv("LSMS_BUILD_BACKEND", backend)
    # DVC's strict-subset proof and explicit Make both run the shared-folder
    # producer, but only the requested eligible visit is served.
    table = TABLES[1]
    plot = _table(table, waves=["2012-13"])
    assert list(plot.index.get_level_values("t")) == ["2012-13", "2012-13"]
    assert len(_calls(log)) == 4
    assert (root / "Tanzania/var/plot_geovariables.parquet").is_file() == (backend == "dvc")
    mixed = _table(table, waves=["2012-13", "2014-15"])
    pd.testing.assert_frame_equal(plot, mixed, check_index_type=False)

    sample_calls = []

    def sample(*args, **kwargs):
        sample_calls.append((args, kwargs))
        keys = plot.index.droplevel("plot_id").unique()
        return pd.DataFrame({"v": ["sample-group"] * len(keys)}, index=keys)

    c = Country("Tanzania")
    forbidden = Country.sample
    # Override only this instance. A second patch of the class on the outer
    # monkeypatch would reinstall the fixture's blocker after its teardown.
    c.sample = sample
    # Calling the ordinary sample enrichment is explicitly separate. Its
    # default asks for Sample without waves, hence across all logical waves.
    linked = c._join_v_from_sample(plot)
    assert Country.sample is forbidden
    assert sample_calls == [((), {})]
    assert set(linked.index.get_level_values("v")) == {"sample-group"}
    assert "v" not in plot.index.names


def test_sealed_reader_errors_are_redacted(monkeypatch):
    def bad(*args, **kwargs):
        raise ValueError("private source value, not for error output")

    monkeypatch.setattr(WaveSources, "read", bad)
    with pytest.raises(RuntimeError, match="upd4_hh_a.dta unavailable or invalid") as held:
        geo.build_geovariables(TABLES[0], [p.removeprefix("Data/") for p, _ in MEMBERS[TABLES[0]]],
                                "upd4_hh_a.dta")
    assert "private source value" not in str(held.value)
    assert held.value.__suppress_context__


def test_mixed_plot_id_collision_refuses_before_parquet():
    spec = geo.sources_for_wave("2008-09")[1]
    raw = pd.DataFrame({"hhid": ["0001", "0001"], "plotnum": [1, "1"], "dist01": [1.5, 2.0]})
    bridge = geo.bridge_native(geo.extract_native(spec.path, raw),
                               pd.DataFrame({"round": [1], "r_hhid": ["0001"]}), {})
    assert len(bridge.admitted) == 2
    with pytest.raises(ValueError, match="ambiguous plot keys") as held:
        geo._serving_fields(bridge, TABLES[1])
    assert "0001" not in str(held.value)


@pytest.mark.parametrize("table", TABLES)
def test_script_source_declaration_matches_only_its_exact_members_and_upd(table):
    script = countries_root() / "Tanzania/2008-15/_" / (table + ".py")
    # The generic scanner also sees the output parquet literal, not a
    # native input. Assert all and only the .dta dependency literals.
    assert {p for p in local_tools.scan_script_data_refs(script) if p.endswith(".dta")} == {
        path.removeprefix("Data/") for path, _ in MEMBERS[table]} | {"upd4_hh_a.dta"}


@pytest.mark.parametrize("table", TABLES)
def test_country_hash_tracks_exact_source_pointers_and_cover(table, monkeypatch):
    c = Country("Tanzania", preload_panel_ids=False)
    other = next(t for t in TABLES if t != table)

    def hashes():
        return {t: c._table_cache_hash(t, c.waves) for t in (table, other)}

    baseline = hashes()
    read = country.source_fingerprint
    for touched in [m[0] for m in MEMBERS[table]] + [COVER, "Data/NPS-R2/TZY2.HH.Geovariables.dta",
                                                   "Data/NPS-R2/TZY2.PlotGeovaribales.dta"]:
        relative_tail = "2008-15/" + touched

        def revised(path):
            fingerprint = read(path)
            if Path(path).as_posix().endswith(relative_tail):
                return fingerprint + ":invented-change"
            return fingerprint

        with monkeypatch.context() as m:
            m.setattr(country, "source_fingerprint", revised)
            after = hashes()
        assert (after[table] != baseline[table]) == ("TZY2." not in touched)
        assert (after[other] != baseline[other]) == (touched == COVER)
