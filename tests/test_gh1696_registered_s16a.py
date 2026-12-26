"""Generated Section 16A producer, raw-scope and pooled-fragment evidence."""

from datetime import datetime
from hashlib import md5, sha256
from pathlib import Path
import runpy
import shutil
import sys
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import _parcel_operand as proof
from lsms_library import local_tools as lt
from lsms_library import country as country_module
from lsms_library.paths import countries_root, data_root

CHECKOUT = Path(__file__).resolve().parents[1]
CONFIG = CHECKOUT / "lsms_library/countries"
CELLS = [
    ("Mali", "2021-22", "EHCVM21_7990113"),
    ("Niger", "2018-19", "E_7990113"),
    ("Niger", "2021-22", "E_7990113"),
    ("Burkina_Faso", "2018-19", "7990113"),
    ("Burkina_Faso", "2021-22", "799113"),
]
ROLES = ("plot_features", "plot_inputs")


def _register(root, path, frame, labels=None):
    fixture = root / "invented.dta"
    frame.to_stata(fixture, write_index=False, version=118,
                   time_stamp=datetime(2020, 1, 1), value_labels=labels)
    payload = fixture.read_bytes()
    address = md5(payload, usedforsecurity=False).hexdigest()
    blob = lt._DVC_CACHE_DIR / "files/md5" / address[:2] / address[2:]
    blob.parent.mkdir(parents=True, exist_ok=True)
    blob.write_bytes(payload)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.with_name(f"{path.name}.dvc").write_text(yaml.safe_dump({"outs": [
        {"path": path.name, "md5": address, "size": len(payload)},
    ]}))
    return address, sha256(payload).hexdigest()


def _parcel(area, amount):
    vals = {
        "grappe": 799, "menage": 113, "s16aq02": 2, "s16aq03": 1,
        "s16aq47": area, "s16aq45": 1, "s16aq09a": area + 1, "s16aq09b": 1,
        "s16aq10": 2, "s16aq13": 1, "s16aq18": 1, "s16aq17": 1, "s16aq19": 1,
        "s16aq20": 1, "s16aq46__latitude": 12.5, "s16aq46__longitude": -1.5,
        "s16aq22": 1, "s16aq23": 1, "s16aq24a": np.nan, "s16aq24b": np.nan,
        "s16aq27": 1, "s16aq29a1": amount, "s16aq29a2": 1, "s16aq30": 2,
    }
    for key in ("s16aq29", "s16aq31"):
        for letter in "abcd":
            for suffix in "12":
                vals.setdefault(key + letter + suffix, np.nan)
    return pd.DataFrame([vals])


def _household():
    vals = {
        "grappe": 799, "menage": 113, "vague": 1, "s16bq00": 1, "s16bq01": 3,
        "s16bq02": 1, "s16bq03a": 9.0, "s16bq03b": 2, "s16bq04": 1, "s16bq05": 2,
        "s16bq06": 1, "s16bq06_autre": "", "s16bq07a": np.nan, "s16bq07b": 2, "s16bq08": 2,
        "s16bq09a": np.nan, "s16bq09b": 2, "s16bq09c": np.nan,
        "s16aq09a": 100.0, "s16aq09b": 1,
    }
    labels = {"s16bq01": {3: "Engrais inorganiques - Urée"}}
    labels.update({c: {1: "Oui", 2: "Non"} for c in ("s16bq02", "s16bq05", "s16bq08")})
    labels.update({c: {2: "Kilogramme"} for c in ("s16bq03b", "s16bq07b", "s16bq09b")})
    return pd.DataFrame([vals]), labels


def _configuration(monkeypatch, tmp_path, country):
    assert Path(ll.__file__).resolve().is_relative_to(CHECKOUT)
    root = tmp_path / "config"
    shutil.copytree(CONFIG / country, root / country,
                    ignore=shutil.ignore_patterns("*.dta", "*.sav", "*.parquet"))
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(root))
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "cache"))
    monkeypatch.delenv("LSMS_ALLOW_INTREE_SOURCES", raising=False)
    monkeypatch.setattr(lt, "_DVC_CACHE_DIR", tmp_path / "invented-L1")

    def forbidden(*args, **kwargs):
        pytest.fail("fixture must not contact a provider")

    monkeypatch.setattr(lt, "DVCFS", SimpleNamespace(open=forbidden))
    monkeypatch.setattr(lt, "_try_get_data_file", forbidden)
    assert root == countries_root()
    return root / country


def _driver(monkeypatch, directory, wave, table):
    writer = directory / wave / "_" / (table + ".py")
    output = data_root(directory.name) / wave / "_" / (table + ".parquet")
    with monkeypatch.context() as run:
        run.syspath_prepend(str(directory / "_"))
        run.chdir(writer.parent)
        # runpy reuses this interpreter, unlike the actual child Make recipe.
        lt._resolve_data_path.cache_clear()
        runpy.run_path(str(writer), run_name="__main__")
    return pd.read_parquet(output)


def _public_scope(country, wave, selected, household):
    """Ordinary cold Country assembly over generated Wave artifacts, then Feature."""
    current = ll.Country(country, preload_panel_ids=False)
    folder = data_root(country) / "var"
    folder.mkdir(parents=True, exist_ok=True)
    sample = pd.DataFrame(
        {"v": ["101"] * len(current.waves), "weight": [1.] * len(current.waves)},
        index=pd.MultiIndex.from_tuples([(w, household) for w in current.waves],
                                       names=["t", "i"]),
    )
    lt.to_parquet(sample, folder / "sample.parquet", absolute_path=True,
                  cache_hash=current._table_cache_hash("sample", current.waves),
                  cache_waves=current.waves)
    applied = set()
    national, singleton = {}, {}
    for table, frame in selected.items():
        path = data_root(country) / wave / "_" / f"{table}.parquet"
        expected = frame.attrs[proof._BOUND_WAVE_ATTR]
        # Stock script outputs are produced above. Stamp this test artifact so
        # ordinary Country can exercise straight Wave reuse in a subprocess-
        # free lane without the fixture address override leaking to prod.
        with country_module._launch_wave_stamp(current[wave], table):  # GH #2079
            lt.to_parquet(frame, path, absolute_path=True,
                          cache_hash=current[wave]._input_hash(table))
        assert getattr(current[wave], table)().attrs[proof._BOUND_WAVE_ATTR] == expected
        normal = getattr(current, table)(waves=[wave])
        public = normal.attrs[proof.ATTRS_KEY][country][wave]
        assert {k: v for k, v in public.items()
                if k not in (proof._HOUSEHOLD_MAP, proof._MAP_INJECTIVE, proof._RETURNED)} == expected
        assert len(public[proof._HOUSEHOLD_MAP]) == 64
        assert len(public[proof._RETURNED]) == 64
        assert public[proof._MAP_INJECTIVE] is True
        applied.add(public[proof._HOUSEHOLD_MAP])
        assert proof._BOUND_WAVE_ATTR not in normal.attrs
        assert proof._RAW_WAVE_ATTR not in normal.attrs
        saved = (folder / f"{table}.parquet").read_bytes()
        fresh = ll.Country(country, preload_panel_ids=False)
        warm = getattr(fresh, table)(waves=[wave])
        assert warm.attrs[proof.ATTRS_KEY][country][wave] == public
        pd.testing.assert_frame_equal(warm, normal)
        assert (folder / f"{table}.parquet").read_bytes() == saved
        feature = ll.Feature(table)([country], waves=[wave], currency=None)
        assert feature.attrs[proof.ATTRS_KEY][country][wave] == public
        assert proof._BOUND_WAVE_ATTR not in feature.attrs
        assert proof._RAW_WAVE_ATTR not in feature.attrs
        national[table], singleton[table] = warm, feature
    assert len(applied) == 1
    for pair in (national, singleton):
        result = proof.check_returned_pair(pair["plot_inputs"], pair["plot_features"],
                                           country=country, wave=wave)
        assert result.status == "checked" and len(result.admitted) == 1
        assert next(iter(result.admitted))[1] == "2_1"
        assert not result.repeated_areas and not result.repeated_inputs


@pytest.mark.parametrize("country,wave,i", CELLS)
def test_actual_leaf_pair_and_same_name_replacement(monkeypatch, tmp_path, country, wave, i):
    path, release, held_address, keyspace = proof._BINDINGS[country][wave]
    real_pointer = CONFIG / country / wave / (path + ".dvc")
    outs = yaml.safe_load(real_pointer.read_text())["outs"]
    assert len(outs) == 1 and outs[0]["md5"] == held_address
    assert outs[0]["path"] == Path(path).name
    configuration = _configuration(monkeypatch, tmp_path, country)
    source = configuration / wave / path
    source_address, digest = _register(tmp_path, source, _parcel(2., 5.))
    from tests.s16b_oracle import invented_s16b
    invented_s16b(monkeypatch, country, wave)
    _register(tmp_path, source.with_name(source.name.replace("s16a_", "s16b_")), *_household())
    assert source_address != held_address

    # The registered held identity is not learned from a rewritten pointer.
    # Test both unchanged outputs and the explicit generated-only authority.
    without_proof = {role: _driver(monkeypatch, configuration, wave, role) for role in ROLES}
    assert all(proof._BOUND_WAVE_ATTR not in frame.attrs for frame in without_proof.values())
    monkeypatch.setitem(proof._BINDINGS[country], wave, (path, release, source_address, keyspace))
    with_proof = {role: _driver(monkeypatch, configuration, wave, role) for role in ROLES}
    for role, got in with_proof.items():
        expected_record = {
            "version": 2, "role": role, "sha256": digest, "keyspace": keyspace,
            "dvc_address": source_address, "release": release, "member": f"{country}/{wave}/{path}",
        }
        assert got.attrs[proof._BOUND_WAVE_ATTR] == expected_record
        assert set(got.index.get_level_values("i")) == {i}
        assert set(got.index.get_level_values("plot_id")) == (
            {"2_1"} if role == "plot_features" else {"2_1", "Farm-level"})
        strip = got.copy()
        strip.attrs.pop(proof._BOUND_WAVE_ATTR)
        assert len(strip.attrs.pop(proof._RAW_WAVE_ATTR)) == 64
        assert strip.attrs == without_proof[role].attrs
        pd.testing.assert_frame_equal(strip, without_proof[role], check_exact=True)
        carrier = pd.concat([got])
        proof.attach_country_build(carrier, [(wave, got)], country=country, table=role)
        assert carrier.attrs[proof.ATTRS_KEY][country][wave] == expected_record
        assert proof._BOUND_WAVE_ATTR not in carrier.attrs

    _public_scope(country, wave, with_proof, i)
    replacement_address, _ = _register(tmp_path, source, _parcel(8., 20.))
    assert replacement_address != source_address
    replacement = _driver(monkeypatch, configuration, wave, "plot_features")
    assert replacement.index.equals(with_proof["plot_features"].index)
    assert list(replacement.Area) == [8.]
    assert proof._BOUND_WAVE_ATTR not in replacement.attrs

    if (country, wave) == ("Burkina_Faso", "2021-22"):
        impostor = source.parent.parent / "Cross_Section" / source.name
        address, _ = _register(tmp_path, impostor, _parcel(2., 5.))
        assert address == source_address
        with proof.capture_wave(impostor, country=country, wave=wave, table="plot_features") as seen:
            assert list(lt.get_dataframe(impostor)["s16aq47"]) == [2.]
        assert seen == {}
        pointer = source.with_suffix(".dta.dvc")
        pointer.rename(pointer.with_suffix(".saved"))
        with proof.capture_wave(source, country=country, wave=wave, table="plot_features") as absent:
            assert lt._DVC_L1_STATA_CAPTURE.get() is None
        assert absent == {}


def _frame(country, wave, role="plot_features", value=4., plot="2_1", *, marked=True):
    levels, ids = ["t", "i", "plot_id"], [wave, "test_household", plot]
    f = pd.DataFrame({"Area": [value]}, index=pd.MultiIndex.from_tuples([ids], names=levels))
    if marked:
        proof.attach_wave(f, {"sha256": "1" * 64}, country=country, wave=wave, table=role)
    return f


def test_independent_scopes_and_opaque_duplicate_feature_pieces():
    parts = []
    receipts = {}
    for country, wave, marked in [(c, w, True) for c, w, _ in CELLS] + [
            ("Niger", "2018-19", False)]:
        raw = _frame(country, wave, marked=marked)
        frame = pd.concat([raw])
        proof.attach_country_build(frame, [(wave, raw)], country=country, table="plot_features")
        piece = pd.concat({country: frame}, names=["country"])
        receipts[id(piece)] = proof.capture_feature_piece(frame, country=country, table="plot_features")
        parts.append(piece)
    pooled = pd.concat(parts)
    proof.attach_feature(pooled, parts, receipts, table="plot_features")
    assert {c: set(w) for c, w in pooled.attrs[proof.ATTRS_KEY].items()} == {
        "Mali": {"2021-22"}, "Niger": {"2021-22"}, "Burkina_Faso": {"2018-19", "2021-22"},
    }


def test_same_year_opaque_sibling_disqualifies_only_its_own_scope():
    country, role = "Burkina_Faso", "plot_features"
    a = _frame(country, "2018-19")
    b = _frame(country, "2021-22")
    wrong_year = _frame(country, "2021-22", plot="3_1", marked=False)
    combined = pd.concat([a, b, wrong_year])
    parts = [("2018-19", a), ("2021-22", b), ("2014-15", wrong_year)]
    proof.attach_country_build(combined, parts, country=country, table=role)
    assert set(combined.attrs[proof.ATTRS_KEY][country]) == {"2018-19"}
    assert len(combined) == 3


def test_new_scope_requires_v2_and_matching_registry_identity():
    sample = _frame("Niger", "2021-22")
    legacy = {**sample.attrs[proof._BOUND_WAVE_ATTR], "version": 1}
    sample.attrs[proof._BOUND_WAVE_ATTR] = legacy
    carrier = pd.concat([sample])
    proof.attach_country_build(carrier, [("2021-22", sample)], country="Niger", table="plot_features")
    assert proof.ATTRS_KEY not in carrier.attrs


def test_farm_only_or_unproved_output_cannot_reemit_inherited_proof():
    frame = _frame("Niger", "2021-22", role="plot_inputs")
    marked = frame.attrs[proof._BOUND_WAVE_ATTR]
    frame.attrs["unrelated"] = "preserved"
    proof.attach_wave(frame, {}, country="Niger", wave="2021-22", table="plot_inputs")
    assert frame.attrs == {"unrelated": "preserved"}
    farm = _frame("Niger", "2021-22", role="plot_inputs", plot="Farm-level", marked=False)
    farm.attrs[proof._BOUND_WAVE_ATTR] = marked
    proof.attach_wave(farm, {"sha256": "1" * 64}, country="Niger",
                      wave="2021-22", table="plot_inputs")
    assert proof._BOUND_WAVE_ATTR not in farm.attrs


@pytest.mark.parametrize("country,role", [
    ("Mali", "plot_features"), ("Niger", "plot_features"),
    ("Niger", "plot_inputs"), ("Burkina_Faso", "plot_features"),
])
def test_country_compiler_retains_every_owned_scope(monkeypatch, tmp_path, country, role):
    configuration = _configuration(monkeypatch, tmp_path, country)
    current = ll.Country(country, preload_panel_ids=False)
    declared = []
    for wave in current.waves:
        if role not in current[wave].data_scheme:
            continue
        marked = wave in proof._BINDINGS[country]
        frame = _frame(country, wave, role=role, marked=marked)
        if role == "plot_inputs":
            frame["Quantity"] = [7.]
        path = data_root(country) / wave / "_" / f"{role}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        lt.to_parquet(frame, path, absolute_path=True)
        declared.append(wave)
    with monkeypatch.context() as run:
        run.syspath_prepend(str(configuration / "_"))
        run.chdir(configuration / "_")
        lt._resolve_data_path.cache_clear()
        runpy.run_path(str(configuration / "_" / f"{role}.py"), run_name="__main__")
    compiled = pd.read_parquet(data_root(country) / "var" / f"{role}.parquet")
    assert list(compiled.index.get_level_values("t")) == declared
    assert set(compiled.attrs[proof.ATTRS_KEY][country]) == set(proof._BINDINGS[country])
    assert all(len(record[proof._PREWALK]) == 64 and proof._HOUSEHOLD_MAP not in record
               for record in compiled.attrs[proof.ATTRS_KEY][country].values())
    assert proof._BOUND_WAVE_ATTR not in compiled.attrs
    assert proof._RAW_WAVE_ATTR not in compiled.attrs
