"""Generated public paths for the private Mali 2018-19 operand proof."""

from pathlib import Path
import json
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _parcel_operand as carrier
from lsms_library import country as country_module
from lsms_library.country import Wave
from lsms_library.local_tools import data_root, id_walk, to_parquet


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
            return [n for n in names if Path(n).suffix in {".dta", ".sav", ".parquet"}
                    or n in {"panel_ids.json", "updated_ids.json"}]
        shutil.copytree(SOURCE / country, configuration / country, ignore=skip_payload)
        # Only generated maps may touch these invented keys. An explicit
        # empty wave map witnesses an identity walk (ledger #2748 §4).
        config = configuration / country / "_"
        (config / "panel_ids.json").write_text("{}", encoding="utf-8")
        (config / "updated_ids.json").write_text(json.dumps({WAVE: {}}), encoding="utf-8")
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
                    carrier.attach_wave(frame, {"sha256": FAKE_A if role == "plot_inputs" else FAKE_B},
                                        country=name, wave=wave, table=role)
                folder = root / wave / "_"
                folder.mkdir(exist_ok=True, parents=True)
                with country_module._launch_wave_stamp(obj, role):  # GH #2079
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
    assert len(_get(whole)["household_map_sha256"]) == 64
    assert _get(whole)[carrier._MAP_INJECTIVE] is True
    assert len(_get(whole)[carrier._RETURNED]) == 64
    assert carrier._WAVE_ATTR not in whole.attrs
    assert carrier._RAW_WAVE_ATTR not in whole.attrs
    cache = data_root("Mali") / "var" / f"{role}.parquet"
    assert cache.is_file()
    cached = pd.read_parquet(cache)
    assert _get(cached) == {k: v for k, v in _get(whole).items() if k != carrier._RETURNED}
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
    assert len(_get(payload)[carrier._PREWALK]) == 64
    assert "household_map_sha256" not in _get(payload)
    assert set(payload.index.get_level_values("t")) >= {WAVE, LATER}
    # The actual Make script writes a hashless Country result. Exercise the
    # existing caller-opted-in serve route, with no promotion from leaf attrs.
    to_parquet(payload, file, absolute_path=True,
               cache_waves=ll.Country("Mali", preload_panel_ids=False).waves)
    before = file.read_bytes()
    expected_raw = dict(_get(payload))
    expected_raw.pop(carrier._PREWALK)

    def check_readers(expected_id):
        # Trust skips the country hash. Both readers must still apply the
        # same walk to the original Make rows before the sample join.
        readers = [ll.Country("Mali", preload_panel_ids=p, assume_cache_fresh=True)
                   for p in (False, True)]
        lazy, loaded = [reader.plot_inputs(waves=[WAVE]) for reader in readers]
        pd.testing.assert_frame_equal(lazy, loaded, check_exact=True)
        assert lazy.index.get_level_values("i").tolist() == [expected_id]
        assert lazy.index.get_level_values("v").tolist() == ["101"]
        record = _get(lazy)
        assert record == _get(loaded)
        assert len(record[carrier._HOUSEHOLD_MAP]) == 64
        assert record[carrier._MAP_INJECTIVE] is True
        assert len(record[carrier._RETURNED]) == 64
        evidence = {carrier._HOUSEHOLD_MAP, carrier._MAP_INJECTIVE, carrier._RETURNED}
        assert {k: v for k, v in record.items() if k not in evidence} == expected_raw
        for reader in readers:
            _none(reader.plot_inputs(waves=[LATER]))
        assert file.read_bytes() == before and _get(pd.read_parquet(file)) == _get(payload)
        return readers, record

    _, first = check_readers("12003")
    (estate / "Mali/_/updated_ids.json").write_text(
        json.dumps({WAVE: {"12003": "88001"}}), encoding="utf-8")
    revised, second = check_readers("88001")
    assert second[carrier._HOUSEHOLD_MAP] != first[carrier._HOUSEHOLD_MAP]
    assert second[carrier._RETURNED] != first[carrier._RETURNED]

    # A retained pending record cannot be reused to bless different keys.
    substituted = payload.rename(index={"12003": "77001"}, level="i")
    to_parquet(substituted, file, absolute_path=True,
               cache_waves=ll.Country("Mali", preload_panel_ids=False).waves)
    for reader in revised:
        stale = reader.plot_inputs(waves=[WAVE])
        assert stale.index.get_level_values("i").tolist() == ["77001"]
        assert _get(stale) == expected_raw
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


@pytest.mark.parametrize("right", ["different", "different-map", "unknown", "equal"])
def test_actual_feature_duplicate_contributors_require_same_proof(estate, monkeypatch, right):
    feature = ll.Feature("plot_inputs")
    a = ll.Country("Mali", preload_panel_ids=False).plot_inputs(waves=[WAVE])
    assert _get(a)["sha256"] == FAKE_A
    b = a.copy(deep=True)
    if right == "different":
        _get(b)["sha256"] = FAKE_B
    elif right == "different-map":
        _get(b)["household_map_sha256"] = "7" * 64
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


def test_id_walk_receipt_only_for_actual_typed_explicit_scope():
    frame = _frame(WAVE, "plot_inputs")
    seen = {WAVE: None}
    plain = id_walk(frame, {WAVE: {}}, state="raw", _parcel_walks=seen)
    identity, injective = seen[WAVE]
    assert len(identity) == 64 and injective is True and plain.index.equals(frame.index)
    id_walk(frame, {}, state="raw", _parcel_walks=seen)
    assert seen == {WAVE: None}
    mapping = {WAVE: {"12003": "88001"}}
    mapped = id_walk(frame, mapping, state="raw", _parcel_walks=seen)
    moved, injective = seen[WAVE]
    assert moved != identity and len(moved) == 64 and injective is True
    assert mapped.index.get_level_values("i").tolist() == ["88001"]
    id_walk(mapped, mapping, state="raw", _parcel_walks=seen)
    assert seen == {WAVE: None}


def test_shared_applied_map_can_be_noninjective_across_two_operands():
    target = dict(country="Mali", table="plot_inputs")
    left = _frame(WAVE, "plot_inputs")
    right = left.rename(index={"12003": "12004"}, level="i")
    left_seen, right_seen = {WAVE: None}, {WAVE: None}
    mapping = {WAVE: {"12003": "88001", "12004": "88001"}}
    left_out = id_walk(left, mapping, state="raw", _parcel_walks=left_seen)
    right_out = id_walk(right, mapping, state="raw", _parcel_walks=right_seen)
    assert left_out.index.equals(right_out.index)
    assert left_seen == right_seen and left_seen[WAVE][1] is False

    carrier.attach_wave(left_out, {"sha256": FAKE_A}, wave=WAVE, **target)
    combined = left_out.copy()
    carrier.attach_country_build(combined, {WAVE: left_out}, applied_walks=left_seen, **target)
    assert _get(combined)[carrier._MAP_INJECTIVE] is False
    assert _get(combined)[carrier._HOUSEHOLD_MAP] == left_seen[WAVE][0]
    carrier.project_country(combined, **target)
    assert _get(combined)[carrier._MAP_INJECTIVE] is False


def test_only_typed_injectivity_on_an_applied_map_survives_projection():
    target = dict(country="Mali", table="plot_inputs")
    frame = _frame(WAVE, "plot_inputs")
    for value in (1, "true", None):
        record = {**_receipt("plot_inputs", FAKE_A), "keyspace": carrier._KEYSPACE,
                  carrier._HOUSEHOLD_MAP: "5" * 64, carrier._MAP_INJECTIVE: value}
        frame.attrs[carrier.ATTRS_KEY] = {"Mali": {WAVE: record}}
        carrier.project_country(frame, **target)
        assert carrier._MAP_INJECTIVE not in _get(frame)
        assert _get(frame)[carrier._HOUSEHOLD_MAP] == "5" * 64
    record = {**_receipt("plot_inputs", FAKE_A), "keyspace": carrier._KEYSPACE,
              carrier._MAP_INJECTIVE: True}
    frame.attrs[carrier.ATTRS_KEY] = {"Mali": {WAVE: record}}
    carrier.project_country(frame, **target)
    assert carrier._MAP_INJECTIVE not in _get(frame)


@pytest.mark.parametrize("change", ["old-source-only", "rekeyed", "duplicate", "source", "null"])
def test_only_the_original_raw_leaf_keys_can_request_map_observation(change):
    source = _frame(WAVE, "plot_inputs")
    target = dict(country="Mali", wave=WAVE, table="plot_inputs")
    carrier.attach_wave(source, {"sha256": FAKE_A}, **target)
    assert carrier.requests_leaf_walk(source, **target)
    if change == "old-source-only":
        source.attrs.pop(carrier._RAW_WAVE_ATTR)
    elif change == "rekeyed":
        source = id_walk(source, {WAVE: {"12003": "88001"}}, state="raw")
        source.attrs.pop("id_converted")
    elif change == "duplicate":
        source = pd.concat([source, source])
    elif change == "source":
        source.attrs[carrier._WAVE_ATTR]["sha256"] = FAKE_B
    else:
        unknown = source.copy()
        unknown.index = pd.MultiIndex.from_tuples(
            [(WAVE, "12003", None, "Urea", "(not crop-specific)")], names=source.index.names)
        source = pd.concat([source, unknown])
    assert not carrier.requests_leaf_walk(source, **target)
    combined = source.copy()
    carrier.attach_country_build(combined, {WAVE: source}, country="Mali", table="plot_inputs",
                                 raw_households=True)
    assert _get(combined)["sha256"] == (FAKE_B if change == "source" else FAKE_A)
    assert carrier._PREWALK not in _get(combined)
    assert carrier._RAW_WAVE_ATTR not in combined.attrs


def test_later_walk_that_changes_scoped_ids_withholds_old_token():
    source = _frame(WAVE, "plot_inputs")
    source.attrs[carrier._WAVE_ATTR] = _receipt("plot_inputs", FAKE_A)
    stored = source.copy()
    carrier.attach_country_build(stored, {WAVE: source}, country="Mali", table="plot_inputs",
                                 applied_walks={WAVE: ("5" * 64, True)})
    still = carrier.walk_country(stored, {WAVE: {}}, id_walk, country="Mali", table="plot_inputs")
    assert _get(still)["household_map_sha256"] == "5" * 64
    assert _get(still)[carrier._MAP_INJECTIVE] is True
    changed = carrier.walk_country(stored, {WAVE: {"12003": "88001"}}, id_walk,
                                   country="Mali", table="plot_inputs")
    assert "household_map_sha256" not in _get(changed)
    assert carrier._MAP_INJECTIVE not in _get(changed)
    assert _get(changed)["sha256"] == FAKE_A


def _declare_returned(frame, table, *, source=FAKE_A, moved="3", injective=True):
    frame.attrs["country"] = "Mali"
    frame.attrs[carrier.ATTRS_KEY] = {"Mali": {WAVE: {
        **_receipt(table, source), "keyspace": carrier._KEYSPACE,
        carrier._HOUSEHOLD_MAP: moved * 64, carrier._MAP_INJECTIVE: injective,
    }}}
    carrier.project_country(frame, country="Mali", table=table)
    return frame


def _checked(inputs, area):
    return carrier.check_returned_pair(inputs, area, country="Mali", wave=WAVE)


def _matched_fixture():
    one = _frame(WAVE, "plot_inputs")
    distinct = one.rename(index={"Urea": "DAP"}, level="input")
    household = _frame(WAVE, "plot_inputs", plot="Farm-level")
    return (_declare_returned(pd.concat([one, distinct, household]), "plot_inputs"),
            _declare_returned(_frame(WAVE, "plot_features"), "plot_features"))


def test_returned_pair_keeps_distinct_numerator_slots_and_harmless_repacking():
    inputs, area = _matched_fixture()
    want = frozenset({("12003", "2_1")})
    expected = _checked(inputs, area)
    assert expected.status == "checked" and expected.admitted == want
    assert not expected.repeated_inputs and not expected.repeated_areas
    renamed = inputs.rename_axis(index={"crop": "j", "plot_id": "plot"}).iloc[::-1]
    repacked = area.rename_axis(index={"plot_id": "plot"}).reset_index()
    assert _checked(renamed, repacked) == expected
    # This is a coordinate check, not a claim about analyst-supplied values.
    assert _checked(inputs.assign(Quantity=9), area) == expected


def test_numerator_reducer_axes_are_not_replaced_by_stale_alias_columns():
    inputs, area = _matched_fixture()
    changed = inputs.rename_axis(index={"plot_id": "plot"})
    changed = changed.assign(plot_id=changed.index.get_level_values("plot")).rename(
        index={"2_1": "3_1"}, level="plot")
    assert _get(changed) == _get(inputs)
    assert _checked(changed, area).status == "unproved_returned_cut"
    assert _checked(inputs.reset_index(), area).status == "unproved_returned_cut"
    area_alias = area.assign(plot=area.index.get_level_values("plot_id"))
    assert _checked(inputs, area_alias).status == "unproved_returned_cut"


def test_returned_digest_is_lossless_unordered_and_not_category_order_dependent():
    def digest(rows, *, categorical=False):
        axes = tuple(pd.CategoricalIndex(values, categories=sorted(set(values), reverse=True))
                     if categorical else pd.Index(values) for values in zip(*rows))
        return carrier._returned_digest(axes, "Mali", WAVE, _receipt("plot_features", FAKE_A))

    # Ambiguous concatenation, unicode normalization and duplicate rows must
    # never stand in for the exact typed coordinate multiset.
    first = [("a", "bc"), ("a\N{COMBINING ACUTE ACCENT}", "d")]
    assert digest(first) == digest(first[::-1], categorical=True)
    assert digest(first) != digest([("ab", "c"), first[1]])
    assert digest(first) != digest([first[0], ("\N{LATIN SMALL LETTER A WITH ACUTE}", "d")])
    assert digest(first) != digest([*first, first[0]])


@pytest.mark.parametrize("alter", ["input duplicate", "area duplicate", "ID", "crop", "sliced"])
def test_stale_attrs_do_not_admit_different_cuts(alter):
    inputs, area = _matched_fixture()
    if alter == "input duplicate":
        inputs = pd.concat([inputs, inputs])
    elif alter == "area duplicate":
        area = pd.concat([area, area])
    elif alter == "ID":
        area = area.rename(index={"12003": "12999"}, level="i")
    elif alter == "crop":
        inputs = inputs.rename(index={"(not crop-specific)": "Other"}, level="crop")
    else:
        inputs = inputs.iloc[1:]
    assert _checked(inputs, area).status == "unproved_returned_cut"


def test_emitted_duplicate_counts_are_independent_at_the_actual_join():
    inputs, area = _matched_fixture()
    key = frozenset({("12003", "2_1")})
    doubled_inputs = _declare_returned(pd.concat([inputs, inputs]), "plot_inputs")
    doubled_areas = _declare_returned(pd.concat([area, area]), "plot_features")
    n = _checked(doubled_inputs, area)
    a = _checked(inputs, doubled_areas)
    assert n.status == a.status == "checked" and not n.admitted and not a.admitted
    assert n.repeated_inputs == a.repeated_areas == key
    assert not n.repeated_areas and not a.repeated_inputs
    unmatched = _frame(WAVE, "plot_inputs", plot="7_1")
    enlarged = _declare_returned(pd.concat([inputs, unmatched, unmatched]), "plot_inputs")
    assert _checked(enlarged, area).admitted == key


@pytest.mark.parametrize("invalid", [float("inf"), 0, -1, complex(1, 2), True])
def test_returned_cut_requires_finite_positive_real_area(invalid):
    inputs, area = _matched_fixture()
    bad = _checked(inputs, area.assign(Area=invalid))
    assert bad.status == "checked" and not bad.admitted
    assert bad.invalid_area == {("12003", "2_1")}


def test_walk_source_and_scope_are_distinct_checks():
    inputs, area = _matched_fixture()
    assert _checked(inputs, _declare_returned(area.copy(), "plot_features", source=FAKE_B)).status == (
        "different_source_or_walk")
    assert _checked(inputs, _declare_returned(area.copy(), "plot_features", moved="4")).status == (
        "different_source_or_walk")
    assert _checked(inputs, _declare_returned(area.copy(), "plot_features", injective=False)).status == (
        "noninjective_walk")
    assert _checked(inputs, area.assign(country="Mali")).status == "unproved_scope"
    bad_country = area.copy()
    bad_country.attrs["country"] = pd.NA
    assert _checked(inputs, bad_country).status == "unproved_scope"
    legacy = area.copy()
    _get(legacy).pop(carrier._RETURNED)
    assert _checked(inputs, legacy).status == "unproved_returned_cut"


def test_feature_holds_keys_changed_after_receipt_and_checks_the_output_multiset():
    inputs, area = _matched_fixture()
    scope = dict(country="Mali", table="plot_inputs")
    held = carrier.capture_feature_piece(inputs, **scope)
    source = pd.concat({"Mali": inputs}, names=["country"])
    changed = source.rename(index={"12003": "999"}, level="i")
    carrier.attach_feature(changed, [changed], {id(changed): held}, table="plot_inputs")
    assert carrier._RETURNED not in _get(changed)
    wrong_final = pd.concat([source, source])
    carrier.attach_feature(wrong_final, [source], {id(source): held}, table="plot_inputs")
    assert carrier._RETURNED not in _get(wrong_final)
    true_dup = source.copy()
    carrier.attach_feature(wrong_final, [source, true_dup],
                           {id(source): held, id(true_dup): held}, table="plot_inputs")
    assert carrier._RETURNED in _get(wrong_final)
    pooled_area = pd.concat({"Mali": area}, names=["country"])
    cert = _checked(wrong_final, pooled_area)
    assert cert.status == "checked" and cert.repeated_inputs == {("12003", "2_1")}
