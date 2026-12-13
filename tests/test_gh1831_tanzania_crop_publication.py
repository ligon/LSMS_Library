"""The stock modern Tanzania crop leaves and ordinary Country publication."""
from datetime import datetime
import json
import multiprocessing as mp
import os
from pathlib import Path
import shutil
import sys
from types import SimpleNamespace

import pandas as pd
import pyarrow.parquet as pq
import pytest

import lsms_library as ll
from lsms_library import _country_publication, country, local_tools
from lsms_library.paths import countries_root, data_root


TABLE = "crop_production"
MODERN = ["2019-20", "2020-21"]
ALL = ["2008-09", "2010-11", "2012-13", "2014-15", *MODERN]
SOURCE = Path(ll.__file__).resolve().parent / "countries" / "Tanzania"
pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("make") is None,
    reason="requires the existing Linux publication gate and GNU Make",
)


@pytest.fixture
def crop(tmp_path, monkeypatch):
    configs = tmp_path / "countries"
    data = tmp_path / "managed"
    tz = configs / "Tanzania"
    for folder in ("", "2008-15", *MODERN):
        target = tz / folder / "_"
        target.mkdir(parents=True)
        for file in (SOURCE / folder / "_").iterdir():
            if file.is_file() and (file.suffix in {".py", ".yml", ".org"} or file.name == "Makefile"):
                shutil.copyfile(file, target / file.name)
    # These are invented crosswalks, not copies of the checked-in panel IDs.
    (tz / "_" / "panel_ids.json").write_text("{}")
    (tz / "_" / "updated_ids.json").write_text(json.dumps({wave: {} for wave in ALL}))
    harvest = [
        ("4A", "ag4a_27", "ag4a_19", "ag4a_24_2", "ag4a_04"),
        ("6A", "ag6a_09", "ag6a_06a", "ag6a_07_4", "ag6a_05"),
        ("6B", "ag6b_09", "ag6b_06a", "ag6b_07_4", "ag6b_05"),
    ]
    sales = [("5A", "ag5a_02", "ag5a_03"), ("7A", "ag7a_03", "ag7a_04"),
             ("7B", "ag7b_03", "ag7b_04")]
    options = dict(version=118, write_index=False, time_stamp=datetime(2000, 1, 1))
    for pos, wave in enumerate(MODERN):
        hhid, plot = ("sdd_hhid", "plotnum") if pos == 0 else ("y5_hhid", "plot_id")
        spell = str.upper if pos == 0 else str.lower
        raw = tz / wave / "Data"
        raw.mkdir()
        for i, ((sec, amount, yes, month, inter), (sale, sold, value)) in enumerate(zip(harvest, sales), 1):
            hh = {hhid: [f"fixture-hh-{pos}"], "cropid": [10 + i]}
            pd.DataFrame({**hh, plot: [i], amount: [i * 10 + pos * 30],
                          yes: [1], month: [4], inter: [2]}).to_stata(
                raw / (spell("ag_sec_" + sec) + ".dta"), **options)
            pd.DataFrame({**hh, sold: [i], value: [i * 20]}).to_stata(
                raw / (spell("ag_sec_" + sale) + ".dta"), **options)

    for name in ("LSMS_NO_CACHE", "LSMS_DATE_STRICT", "MAKEFILES", "MAKEFLAGS",
                 "GNUMAKEFLAGS", "MFLAGS", "_LSMS_WAVE_RESULT", "_LSMS_WAVE_RESULT_PARENT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(configs))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_ALLOW_INTREE_SOURCES", "1")  # only the invented files above
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    make_dir = Path(shutil.which("make")).parent
    monkeypatch.setenv("PATH", os.pathsep.join(map(str,
        [Path(sys.executable).parent, make_dir, "/usr/bin", "/bin"])))
    countries_root.cache_clear()
    data_root.cache_clear()

    def fresh():
        return ll.Country("Tanzania", preload_panel_ids=False)

    model = fresh()
    assert model.file_path == tz and model.waves == ALL
    assert [model[w].wave_folder for w in ALL] == ["2008-15"] * 4 + MODERN
    assert [w for w in ALL if TABLE in model[w].data_scheme] == MODERN
    assert not model._resolve_materialize_stages(TABLE, MODERN)
    assert all(not model[w].resources.get(TABLE) for w in MODERN)
    var = data / "Tanzania" / "var"
    var.mkdir(parents=True)
    sample = pd.DataFrame({
        "v": ["sample19", "sample20"], "weight": [1., 1.], "panel_weight": [1., 1.],
        "strata": ["class1", "class2"], "Rural": ["Rural", "Rural"],
    }, index=pd.MultiIndex.from_tuples(
        [(w, f"fixture-hh-{n}") for n, w in enumerate(MODERN)], names=["t", "i"]))
    def seed_sample():
        local_tools.to_parquet(sample, var / "sample.parquet", absolute_path=True,
                               cache_hash=fresh()._table_cache_hash("sample", ALL), cache_waves=ALL)

    seed_sample()
    try:
        yield SimpleNamespace(fresh=fresh, tz=tz, target=var / (TABLE + ".parquet"),
                              scratch=tmp_path, seed_sample=seed_sample)
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


def receipt(path):
    md = pq.read_schema(path).metadata
    return (md.get(b"lsms_cache_hash"), json.loads(md[b"lsms_cache_waves"]))


def measure(frame):
    return (len(frame), sorted(set(frame.index.get_level_values("t"))), float(frame.Quantity.sum()))


def instrument(crop, monkeypatch, pause=None):
    """Observe the actual decoded descriptor and final call without replacing either."""
    trace = {"owned": [], "make": [], "writers": []}
    original_consume = country._OwnedWaveScope.consumed
    original_make = country._build_wave_script_target
    original_write = country.to_parquet

    def consume(self, wave, table, retained, opened):
        observed = original_consume(self, wave, table, retained, opened)
        if table == TABLE and observed is not None:
            trace["owned"].append(observed.folder)
        return observed

    def make(cwd, relative, *args, **kwargs):
        if Path(relative).name == TABLE + ".parquet":
            trace["make"].append(Path(relative).parts[-3])
        return original_make(cwd, relative, *args, **kwargs)

    def write(frame, target, *args, **kwargs):
        if Path(target) == crop.target:
            trace["writers"].append(
                (kwargs["cache_hash"], list(kwargs["cache_waves"]),
                 bool(kwargs.get("_publish_prepared_country"))))
            if pause is not None:
                pause()
        return original_write(frame, target, *args, **kwargs)

    monkeypatch.setattr(country._OwnedWaveScope, "consumed", consume)
    monkeypatch.setattr(country, "_build_wave_script_target", make)
    monkeypatch.setattr(country, "to_parquet", write)
    return trace


@pytest.mark.parametrize("default_wider", [False, True], ids=["modern", "all-six"])
def test_older_completion_does_not_replace_same_key_wider_crop_file(crop, monkeypatch, default_wider):
    assert _country_publication.supports_cooperative_publication()
    base = crop.fresh()
    key = base._table_cache_hash(TABLE, MODERN)
    assert key and key == base._table_cache_hash(TABLE, MODERN[:1])
    wider_coverage = ALL if default_wider else MODERN
    context = mp.get_context("fork")
    ready, release = context.Event(), context.Event()
    results = crop.scratch / "narrow.json"
    cold_frame = crop.scratch / "invented-narrow.pkl"

    def pause():
        ready.set()
        assert release.wait(45), "timeout waiting for the wider caller"

    def narrower():
        with pytest.MonkeyPatch.context() as local:
            trace = instrument(crop, local, pause)
            selected = crop.fresh().crop_production(waves=MODERN[:1])
            trace["result"] = measure(selected)
            selected.to_pickle(cold_frame)  # our own generated frame in this fixture
            results.write_text(json.dumps(trace))

    narrow = context.Process(target=narrower)
    narrow.start()
    try:
        assert ready.wait(45) and not crop.target.exists()
        with monkeypatch.context() as local:
            wide = instrument(crop, local)
            value = (crop.fresh().crop_production() if default_wider else
                     crop.fresh().crop_production(waves=MODERN))
        assert measure(value) == (6, MODERN, 210.)
        assert receipt(crop.target) == (key.encode(), wider_coverage)
        wider_bytes = crop.target.read_bytes()
    finally:
        release.set()
        narrow.join(45)
        if narrow.is_alive():
            narrow.terminate()
            narrow.join(5)
    assert narrow.exitcode == 0
    observed = json.loads(results.read_text())
    assert observed["result"] == [3, MODERN[:1], 60.]
    assert receipt(crop.target) == (key.encode(), wider_coverage)
    assert crop.target.read_bytes() == wider_bytes
    assert wide == {"owned": MODERN, "make": [],
                    "writers": [(key, wider_coverage, True)]}
    assert observed["owned"] == MODERN[:1] and not observed["make"]
    assert observed["writers"] == [[key, MODERN[:1], True]]
    assert all(local_tools.read_parquet_cache_hash(
        crop.target.parents[1] / w / "_" / crop.target.name) is None for w in MODERN)

    warm_trace = instrument(crop, monkeypatch)
    cold = pd.read_pickle(cold_frame)
    for selected in (MODERN[:1], [MODERN[0], MODERN[0]]):
        warm = crop.fresh().crop_production(waves=selected)
        pd.testing.assert_frame_equal(warm, cold, check_exact=True)
        assert warm.attrs == cold.attrs
    reversed_with_repeat = crop.fresh().crop_production(waves=[MODERN[1], MODERN[0], MODERN[1]])
    pd.testing.assert_frame_equal(reversed_with_repeat, value, check_exact=True)
    assert reversed_with_repeat.attrs == value.attrs
    assert warm_trace == {"owned": [], "make": [], "writers": []}
    assert crop.target.read_bytes() == wider_bytes


@pytest.mark.parametrize("proof", [True, False], ids=["stock", "unreviewed-yaml"])
def test_cached_old_aliases_in_union_require_physical_absence_proof(crop, monkeypatch, proof):
    if not proof:
        # A new YAML file is no longer the reviewed script-only layout, even
        # if it contributes nothing to this particular table.
        (crop.tz / "2008-15/_/data_info.yml").write_text("{}")
        crop.seed_sample()
    prior = ALL[:-1]
    assert measure(crop.fresh().crop_production(waves=prior)) == (3, MODERN[:1], 60.)
    key = crop.fresh()._table_cache_hash(TABLE, ALL)
    assert receipt(crop.target) == (key.encode(), prior)

    trace = instrument(crop, monkeypatch)
    assert measure(crop.fresh().crop_production(waves=MODERN)) == (6, MODERN, 210.)
    assert receipt(crop.target) == (key.encode(), ALL)
    assert trace == {"owned": MODERN, "make": [], "writers": [(key, ALL, proof)]}


def ordinary_fixture_sample(request, monkeypatch):
    """Keep the separate generated Sample cache usable under the crop flags."""
    actual_sample = request.sample

    def sample_from_fixture():
        with monkeypatch.context() as local:
            local.delenv("LSMS_NO_CACHE", raising=False)
            local.setenv("LSMS_BUILD_BACKEND", "dvc")
            return actual_sample()

    monkeypatch.setattr(request, "sample", sample_from_fixture)


@pytest.mark.parametrize("case", ["leaf-digest", "make-digest", "no-cache"])
def test_unrecognized_or_bypassed_admission_retains_old_cold_path(crop, monkeypatch, case):
    config = crop.tz / "_" / "data_scheme.yml"
    if case == "no-cache":
        crop.fresh().crop_production(waves=MODERN)
        monkeypatch.setenv("LSMS_NO_CACHE", "1")
    else:
        digest, scripts = crop.fresh()._owned_wave_contract(TABLE)
        old = scripts[MODERN[0]] if case == "leaf-digest" else digest
        new = ("0" if old[0] != "0" else "1") + old[1:]
        config.write_text(config.read_text().replace(old, new, 1))
        # The Country registry hash changes Sample's key here too.
        crop.seed_sample()
    trace = instrument(crop, monkeypatch)
    request = crop.fresh()
    if case == "no-cache":
        ordinary_fixture_sample(request, monkeypatch)
    assert measure(request.crop_production(waves=MODERN[:1])) == (3, MODERN[:1], 60.)
    key = request._table_cache_hash(TABLE, MODERN)
    assert receipt(crop.target) == (key.encode(), MODERN[:1])
    assert trace == {"owned": [], "make": MODERN[:1], "writers": [(key, MODERN[:1], False)]}


@pytest.mark.parametrize("strict", [False, True], ids=["normal", "strict-month"])
def test_explicit_make_not_enrolled_in_ordinary_custody(crop, monkeypatch, strict):
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "make")
    if strict:
        monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    trace = instrument(crop, monkeypatch)
    request = crop.fresh()
    ordinary_fixture_sample(request, monkeypatch)
    value = request.crop_production(waves=MODERN[:1])
    assert measure(value) == (3, MODERN[:1], 60.)
    # The public nullable text carrier preserves Tanzania's numeric spelling.
    assert value.harvest_month.tolist() == ["4.0"] * 3
    assert not trace["owned"] and not trace["writers"]
    key = request._table_cache_hash(TABLE, ALL)
    assert receipt(crop.target) == (key.encode(), ALL)
    inputs, present = local_tools.read_parquet_make_inputs(crop.target, _with_presence=True)
    assert present and set(inputs["tables"]) == {"sample"}
    if strict:
        raw = local_tools.read_parquet_datetime_audit(crop.target)
        observed = sorted((row["wave"], row["column"], row["kind"], row["n"],
                           row["parsed"], row["out_of_range"]) for row in raw)
        assert observed == [(wave, column, "month", 1, 1, 0) for wave in MODERN
                            for column in ("ag4a_24_2", "ag6a_07_4", "ag6b_07_4")]
