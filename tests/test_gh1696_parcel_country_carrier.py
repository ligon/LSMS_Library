"""Generated public paths for the private Mali 2018-19 operand proof."""

from pathlib import Path
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _parcel_operand as carrier
from lsms_library.country import Wave
from lsms_library.local_tools import data_root, to_parquet


CHECKOUT = Path(__file__).resolve().parents[1]
SOURCE = CHECKOUT / "lsms_library/countries"
WAVE = "2018-19"
LATER = "2021-22"
ROLES = ("plot_inputs", "plot_features")
FAKE_A = "1" * 64
FAKE_B = "2" * 64


def _frame(wave, table, plot="2_1"):
    levels = [wave, "12003", plot]
    names = ["t", "i", "plot_id"]
    if table == "plot_inputs":
        levels += ["Urea", "(not crop-specific)"]
        names += ["input", "crop"]
        columns = {
            "Quantity": [5.0], "u": ["Kg"], "Purchased": [pd.NA],
            "Quantity_purchased": [pd.NA], "Improved": [pd.NA], "Applied": [True],
        }
    else:
        columns = {
            "Area": [8.0], "AreaUnit": ["Hectare"], "SelfReportedArea": [8.0],
            "Tenure": ["Owned"], "TenureSystem": ["Title"], "SoilType": ["Sandy"],
            "Topography": ["Flat"], "SoilFertility": ["Good"], "Irrigated": [False],
        }
    return pd.DataFrame(columns, index=pd.MultiIndex.from_tuples([levels], names=names))


def _receipt(table, digest):
    return {"version": 1, "role": table, "sha256": digest}


def _get(frame):
    return frame.attrs[carrier.ATTRS_KEY]["Mali"][WAVE]


def _none(frame):
    assert carrier.ATTRS_KEY not in frame.attrs
    assert carrier._WAVE_ATTR not in frame.attrs


@pytest.fixture
def estate(tmp_path, monkeypatch):
    assert Path(ll.__file__).resolve().is_relative_to(CHECKOUT)
    configuration = tmp_path / "config"
    for country in ("Mali", "Niger"):
        def skip_payload(_root, names):
            return [n for n in names if Path(n).suffix in {".dta", ".sav", ".parquet"}]
        shutil.copytree(SOURCE / country, configuration / country, ignore=skip_payload)
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(configuration))
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.delenv("LSMS_BUILD_BACKEND", raising=False)
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    monkeypatch.setenv("LSMS_OFFLINE", "1")
    for name in ("Mali", "Niger"):
        c = ll.Country(name, preload_panel_ids=False)
        assert c.file_path.resolve() == configuration / name
        root = data_root(name)
        assert root.is_relative_to(tmp_path)
        (root / "var").mkdir(parents=True)
        sample = pd.DataFrame({"v": ["101"] * len(c.waves), "weight": [1.] * len(c.waves)},
                              index=pd.MultiIndex.from_tuples([(w, "12003") for w in c.waves],
                                                             names=["t", "i"]))
        to_parquet(sample, root / "var/sample.parquet", absolute_path=True,
                   cache_hash=c._table_cache_hash("sample", c.waves), cache_waves=c.waves)
        for wave in c.waves:
            for role in ROLES:
                obj = c[wave]
                if role not in obj.data_scheme:
                    continue
                frame = _frame(wave, role)
                if name == "Niger" and role == "plot_features":
                    frame = frame.rename(columns={"SelfReportedArea": "AreaSelfReported"})
                    frame["PlotCertificate"] = True
                if name == "Mali" and wave == WAVE:
                    frame.attrs[carrier._WAVE_ATTR] = _receipt(
                        role, FAKE_A if role == "plot_inputs" else FAKE_B)
                folder = root / wave / "_"
                folder.mkdir(exist_ok=True, parents=True)
                to_parquet(frame, folder / f"{role}.parquet",
                           absolute_path=True, cache_hash=obj._input_hash(role))
    return configuration


@pytest.mark.parametrize("role,digest", [("plot_inputs", FAKE_A), ("plot_features", FAKE_B)])
def test_actual_ordinary_country_and_feature_carry_only_selected_mali(estate, role, digest):
    country = ll.Country("Mali", preload_panel_ids=False)
    whole = getattr(country, role)()
    assert set(whole.index.get_level_values("t")) >= {WAVE, LATER}
    assert _get(whole)["sha256"] == digest
    assert _get(whole)["role"] == role
    assert carrier._WAVE_ATTR not in whole.attrs
    cache = data_root("Mali") / "var" / f"{role}.parquet"
    assert cache.is_file()
    cached = pd.read_parquet(cache)
    assert _get(cached) == _get(whole)
    before = cache.read_bytes()
    fresh = ll.Country("Mali", preload_panel_ids=False)
    selected = getattr(fresh, role)(waves=[WAVE])
    assert _get(selected) == _get(whole) and cache.read_bytes() == before
    assert selected.index.get_level_values("t").unique().tolist() == [WAVE]
    other = getattr(fresh, role)(waves=[LATER])
    assert not other.empty
    _none(other)
    assert cache.read_bytes() == before

    singleton = ll.Feature(role)(["Mali"], waves=[WAVE], currency=None)
    pooled = ll.Feature(role)(["Niger", "Mali"], waves=[WAVE], currency=None)
    assert set(pooled.index.get_level_values("country")) == {"Mali", "Niger"}
    assert _get(singleton) == _get(pooled) == _get(whole)
    pooled_mali = pooled.xs("Mali", level="country", drop_level=False).sort_index()
    assert pooled_mali.drop(columns=singleton.columns).isna().all().all()
    pd.testing.assert_frame_equal(singleton.sort_index(), pooled_mali[singleton.columns])
    _none(ll.Feature(role)(["Mali"], waves=[LATER], currency=None))
    _none(ll.Feature(role)(["Niger"], waves=[WAVE], currency=None))


def test_real_country_script_consolidates_and_warm_subset_keeps_receipt(estate):
    script = estate / "Mali/_/plot_inputs.py"
    result = subprocess.run([sys.executable, "-B", str(script)], cwd=script.parent,
                            capture_output=True, text=True, timeout=35)
    assert result.returncode == 0, result.stderr
    file = data_root("Mali") / "var/plot_inputs.parquet"
    payload = pd.read_parquet(file)
    assert _get(payload)["sha256"] == FAKE_A
    assert set(payload.index.get_level_values("t")) >= {WAVE, LATER}
    # The actual Make script writes a hashless Country result. Exercise the
    # existing caller-opted-in serve route, with no promotion from leaf attrs.
    to_parquet(payload, file, absolute_path=True,
               cache_waves=ll.Country("Mali", preload_panel_ids=False).waves)
    current = ll.Country("Mali", preload_panel_ids=False, assume_cache_fresh=True)
    assert _get(current.plot_inputs(waves=[WAVE])) == _get(payload)
    _none(current.plot_inputs(waves=[LATER]))
    mistaken_sibling = _frame(WAVE, "plot_inputs", plot="4_6")
    to_parquet(mistaken_sibling, data_root("Mali") / LATER / "_/plot_inputs.parquet",
               absolute_path=True)
    result = subprocess.run([sys.executable, "-B", str(script)], cwd=script.parent,
                            capture_output=True, text=True, timeout=35)
    assert result.returncode == 0, result.stderr
    output = pd.read_parquet(file)
    assert set(output.loc[WAVE].index.get_level_values("plot_id")) == {"2_1", "4_6"}
    _none(output)


@pytest.mark.parametrize("defect", ["stale-role", "malformed", "other-t", "farm-only", "missing"])
def test_wrong_wave_role_or_farm_only_does_not_gain_authority(defect):
    chosen = _frame(WAVE if defect != "other-t" else LATER, "plot_inputs",
                    plot="Farm-level" if defect == "farm-only" else "2_1")
    target = _frame(WAVE, "plot_inputs")
    if defect != "missing":
        chosen.attrs[carrier._WAVE_ATTR] = _receipt(
            "plot_features" if defect == "stale-role" else "plot_inputs",
            [] if defect == "malformed" else FAKE_A)
    target.attrs[carrier._WAVE_ATTR] = _receipt("plot_inputs", FAKE_A)
    carrier.attach_country_build(target, {WAVE: chosen}, country="Mali", table="plot_inputs")
    _none(target)


def test_disagreeing_or_excluded_feature_scopes_stay_unknown():
    one = _frame(WAVE, "plot_inputs")
    one.attrs[carrier._WAVE_ATTR] = _receipt("plot_inputs", FAKE_A)
    frame = one.copy()
    carrier.attach_country_build(frame, {WAVE: one}, country="Mali", table="plot_inputs")
    left, right = [pd.concat({"Mali": frame}, names=["country"]) for _ in range(2)]
    both = pd.concat([left, right])
    carrier.attach_feature(
        both, [left, right], {id(left): _get(frame), id(right): {**_get(frame), "sha256": FAKE_B}},
        table="plot_inputs")
    _none(both)
    retained = pd.concat({"Niger": frame}, names=["country"])
    carrier.attach_feature(retained, [retained], {id(retained): _get(frame)}, table="plot_inputs")
    _none(retained)


def test_unregistered_pool_member_does_not_scan_parcel_axes(monkeypatch):
    piece = pd.concat({"Niger": _frame(WAVE, "plot_inputs")}, names=["country"])
    result = piece.copy()

    def unexpected(*args, **kwargs):
        raise AssertionError("no operand-bearing candidate contributed this result")

    monkeypatch.setattr(carrier, "_parcel_rows", unexpected)
    carrier.attach_feature(result, [piece], {}, table="plot_inputs")
    _none(result)


@pytest.mark.parametrize("right", ["different", "unknown", "equal"])
def test_actual_feature_duplicate_contributors_require_same_proof(estate, monkeypatch, right):
    feature = ll.Feature("plot_inputs")
    a = ll.Country("Mali", preload_panel_ids=False).plot_inputs(waves=[WAVE])
    assert _get(a)["sha256"] == FAKE_A
    b = a.copy(deep=True)
    if right == "different":
        _get(b)["sha256"] = FAKE_B
    elif right == "unknown":
        b.attrs.pop(carrier.ATTRS_KEY)
    results = iter([a, b])
    monkeypatch.setattr(ll, "Country", lambda name, **kw: SimpleNamespace(
        plot_inputs=lambda: next(results)))
    result = feature(["Mali", "Mali"], currency=None)
    assert len(result) == len(a) + len(b)
    if right == "equal":
        assert _get(result)["sha256"] == FAKE_A
    else:
        _none(result)


def test_foreign_part_with_distinct_target_year_rows_blocks_receipt():
    marked = _frame(WAVE, "plot_inputs")
    marked.attrs[carrier._WAVE_ATTR] = _receipt("plot_inputs", FAKE_A)
    wrong_physical_part = _frame(WAVE, "plot_inputs", plot="4_6")
    both = pd.concat([marked, wrong_physical_part])
    assert both.index.is_unique
    carrier.attach_country_build(both, {WAVE: marked, LATER: wrong_physical_part},
                                 country="Mali", table="plot_inputs")
    _none(both)


def test_actual_country_duplicate_wave_uses_proof_of_winning_outcome(estate, monkeypatch):
    country = ll.Country("Mali", preload_panel_ids=False)
    marked = _frame(WAVE, "plot_inputs")
    marked.attrs[carrier._WAVE_ATTR] = _receipt("plot_inputs", FAKE_A)
    opaque = _frame(WAVE, "plot_inputs")
    opaque["Quantity"] = 22.
    outcomes = iter([(marked, "parquet"), (opaque, "memory")])
    stock = Wave.grab_data

    def replay(self, request, *, _with_origin=False):
        if self.country.name == "Mali" and self.year == WAVE and request == "plot_inputs":
            frame, origin = next(outcomes)
            return (frame, origin) if _with_origin else frame
        return stock(self, request, _with_origin=_with_origin)

    monkeypatch.setattr(Wave, "grab_data", replay)
    result = country.plot_inputs(waves=[WAVE, WAVE])
    assert result["Quantity"].tolist() == [22.]
    _none(result)
