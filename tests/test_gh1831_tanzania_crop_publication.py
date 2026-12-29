"""The stock modern Tanzania crop leaves and ordinary Country publication."""
from datetime import datetime
import hashlib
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
from lsms_library.yaml_utils import load_yaml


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
            # GH #2097: 2008-15/_/crop_production.py reads checksum-pinned NPS
            # release members, which generated Stata cannot stand in for.
            # Without it these tests exercise the two modern leaves alone;
            # upd_leaf() installs a generated stand-in (stage 1's plot_features
            # tests do the same).
            if (folder, file.name) == ("2008-15", TABLE + ".py"):
                continue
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
        # GH #2097 (ruling S2-Q2): one short-rains record per wave, 5 kg of
        # crop 11, and its 5B sale, which attaches to that single record.
        hh = {hhid: [f"fixture-hh-{pos}"], "cropid": [11]}
        pd.DataFrame({**hh, plot: [1], "ag4b_28": [5], "ag4b_19": [1], "ag4b_24_2": [4],
                      "ag4b_04": [2]}).to_stata(raw / (spell("ag_sec_4B") + ".dta"), **options)
        pd.DataFrame({**hh, "ag5b_02": [1], "ag5b_03": [2]}).to_stata(
            raw / (spell("ag_sec_5B") + ".dta"), **options)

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
    # The stand-in 2008-15 leaf's households (upd_leaf) are sampled too.
    sample = pd.DataFrame({
        "v": [f"sample-upd-{k}" for k in range(1, 5)] + ["sample19", "sample20"],
        "weight": [1.] * 6, "panel_weight": [1.] * 6,
        "strata": ["class0"] * 4 + ["class1", "class2"], "Rural": ["Rural"] * 6,
    }, index=pd.MultiIndex.from_tuples(
        [(w, f"fixture-upd-{k}") for k, w in enumerate(ALL[:4], 1)]
        + [(w, f"fixture-hh-{n}") for n, w in enumerate(MODERN)], names=["t", "i"]))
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
        assert measure(value) == (8, MODERN, 220.)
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
    assert observed["result"] == [4, MODERN[:1], 65.]
    assert receipt(crop.target) == (key.encode(), wider_coverage)
    assert crop.target.read_bytes() == wider_bytes
    # GH #2097: this fixture omits the 2008-15 leaf, so the four rounds of an
    # all-six request are undeclared, and since the absent alias was retired
    # nothing claims them absent: that write is not an owned publication.  The
    # narrower owned publication still keeps it (above).  With the leaf, the
    # all-six write is owned: test_late_request_keeps_wider_file_with_the_upd_leaf.
    assert wide == {"owned": MODERN, "make": [],
                    "writers": [(key, wider_coverage, not default_wider)]}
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


@pytest.mark.parametrize("leaf", [False, True], ids=["modern-leaves", "upd-leaf"])
def test_cached_old_rounds_in_union_publish_as_owned_only_with_their_leaf(crop, monkeypatch, leaf):
    # Until GH #2097 the registry's absent alias proved that 2008-15 produced
    # no crop_production, and a union holding cached old rounds published as
    # owned.  The alias is retired: 2008-15 owns a leaf, and without it (this
    # fixture omits the real one) nothing claims the four rounds absent.
    if leaf:
        upd_leaf(crop)
    prior = ALL[:-1]
    old = (4, 28.) if leaf else (0, 0.)
    assert measure(crop.fresh().crop_production(waves=prior)) == (
        4 + old[0], prior if leaf else MODERN[:1], 65. + old[1])
    key = crop.fresh()._table_cache_hash(TABLE, ALL)
    assert receipt(crop.target) == (key.encode(), prior)

    trace = instrument(crop, monkeypatch)
    assert measure(crop.fresh().crop_production(waves=MODERN)) == (8, MODERN, 220.)
    assert receipt(crop.target) == (key.encode(), ALL)
    print("union", json.dumps(trace))
    assert trace["writers"] == [(key, ALL, leaf)] and not trace["make"]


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
    assert measure(request.crop_production(waves=MODERN[:1])) == (4, MODERN[:1], 65.)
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
    assert measure(value) == (4, MODERN[:1], 65.)
    # The public nullable text carrier preserves Tanzania's numeric spelling.
    assert value.harvest_month.tolist() == ["4.0"] * 4
    assert not trace["owned"] and not trace["writers"]
    key = request._table_cache_hash(TABLE, ALL)
    assert receipt(crop.target) == (key.encode(), ALL)
    inputs, present = local_tools.read_parquet_make_inputs(crop.target, _with_presence=True)
    assert present and set(inputs["tables"]) == {"sample"}
    if strict:
        raw = local_tools.read_parquet_datetime_audit(crop.target)
        observed = sorted((row["wave"], row["column"], row["kind"], row["n"],
                           row["parsed"], row["out_of_range"]) for row in raw)
        # GH #2097: the short rains' month (ag4b_24_2) is parsed and stamped too.
        assert observed == [(wave, column, "month", 1, 1, 0) for wave in MODERN
                            for column in ("ag4a_24_2", "ag4b_24_2", "ag6a_07_4", "ag6b_07_4")]


# GH #2097: crop_production is an owned leaf in all three physical folders,
# 2008-15 included, where one script produces the four NPS rounds.  The real
# 2008-15 leaf reads checksum-pinned release members, so these tests pin a
# generated stand-in for it in place of the real script's digest (as
# test_gh1831_tanzania_plot_features_publication does for plot_features).
def _stand_in():
    from lsms_library.countries.Tanzania._ import tanzania_nps_crops as C
    keys = [(t, f"fixture-upd-{k}", "1", "Maize", "long rains", "reported:4A:11")
            for k, t in enumerate(ALL[:4], 1)]
    values = dict(Quantity=7.0, u="kg", Quantity_sold=None, Value_sold=None, harvest_month=5,
                  intercropped=False, perennial=False, Derivation=None, Unit_sold=None,
                  SourceMember="3814/fixture.dta", season_year=None)
    return f'''"""Generated stand-in for the four-round 2008-15 crop_production leaf."""
import pandas as pd
from lsms_library.local_tools import to_parquet

keys = {keys!r}
values = {values!r}
df = pd.DataFrame({{c: [values[c]] * len(keys) for c in {list(C.COLUMNS)!r}}},
                  index=pd.MultiIndex.from_tuples(keys, names={list(C.INDEX)!r})).astype({C._DTYPES!r})
to_parquet(df, "{TABLE}.parquet")
'''


def upd_leaf(crop):
    """Install the stand-in 2008-15 leaf and re-pin the shipped digest to it."""
    script = crop.tz / "2008-15" / "_" / f"{TABLE}.py"
    script.write_text(_stand_in())
    scheme = crop.tz / "_" / "data_scheme.yml"
    text = scheme.read_text()
    shipped = load_yaml(scheme)["Independent Wave Leaves"][TABLE]["scripts"]["2008-15"]
    assert text.count(shipped) == 1
    scheme.write_text(text.replace(shipped, hashlib.sha256(script.read_bytes()).hexdigest()))
    crop.seed_sample()  # the registry is in Sample's key too


def test_shipped_leaves_pin_every_crop_script():
    registry = load_yaml(SOURCE / "_/data_scheme.yml")
    entry = registry["Independent Wave Leaves"][TABLE]
    assert set(entry) == {"make", "scripts"}  # no absent alias, no old-answer compiler
    assert entry["make"] == registry["Independent Wave Leaves"]["plot_features"]["make"]
    assert entry["make"] == country._wave_leaf_make_digest(SOURCE / "_/Makefile")
    assert entry["scripts"] == {
        folder: hashlib.sha256((SOURCE / folder / "_" / f"{TABLE}.py").read_bytes()).hexdigest()
        for folder in ("2008-15", *MODERN)}


@pytest.mark.parametrize("narrow", [ALL[:1], [ALL[0], MODERN[0]]], ids=["old", "mixed"])
def test_late_request_keeps_wider_file_with_the_upd_leaf(crop, monkeypatch, narrow):
    assert _country_publication.supports_cooperative_publication()
    upd_leaf(crop)
    model = crop.fresh()
    assert [w for w in ALL if TABLE in model[w].data_scheme] == ALL
    key = model._table_cache_hash(TABLE, narrow)
    assert key and key == model._table_cache_hash(TABLE, ALL)
    context = mp.get_context("fork")
    ready, release = context.Event(), context.Event()
    results = crop.scratch / "upd-narrow.json"

    def pause():
        ready.set()
        assert release.wait(45), "timeout waiting for the wider caller"

    def narrower():
        with pytest.MonkeyPatch.context() as local:
            trace = instrument(crop, local, pause)
            trace["result"] = measure(crop.fresh().crop_production(waves=narrow))
            results.write_text(json.dumps(trace))

    child = context.Process(target=narrower)
    child.start()
    try:
        assert ready.wait(45) and not crop.target.exists()
        with monkeypatch.context() as local:
            wide = instrument(crop, local)
            value = crop.fresh().crop_production()
        # Four stand-in round rows of 7 kg beside the two modern waves.
        assert measure(value) == (12, ALL, 248.)
        assert receipt(crop.target) == (key.encode(), ALL)
        wider_bytes = crop.target.read_bytes()
    finally:
        release.set()
        child.join(45)
        if child.is_alive():
            child.terminate()
            child.join(5)
    assert child.exitcode == 0
    observed = json.loads(results.read_text())
    assert observed["result"] == ([1, narrow, 7.] if narrow == ALL[:1] else [5, narrow, 72.])
    assert receipt(crop.target) == (key.encode(), ALL)
    assert crop.target.read_bytes() == wider_bytes, "late request discarded the wider crop file"
    # The 2008-15 leaf ran as an owned leaf, never through make.
    print("upd-leaf", json.dumps({"narrow": narrow, "wide": wide, "observed": observed}))
    assert "2008-15" in wide["owned"] and "2008-15" in observed["owned"]
    assert not wide["make"] and not observed["make"]
    assert wide["writers"] == [(key, ALL, True)]
    assert observed["writers"] == [[key, narrow, True]]
