"""GH #2747: Senegal 2021-22 (EHCVM-2) ``crop_production`` and two-wave assembly.

Two tiers:
- Pure / synthetic unit & contract tests (no microdata required): condition table,
  prefix stripping, unit/sale/harvest-to-date helpers, derivations registry +
  callable resolution, ``_BUILD_TRANSFORMS`` closure coupling, and GH #1287
  concatenator refusal on ``Senegal/_/crop_production.py``.
- Held-data regression tests (``@pytest.mark.requires_s3``): module-scoped fixtures
  load each multi-wave DataFrame and raw source ONCE and verify exact counts,
  index uniqueness, 100% ``Value_sold`` / ``Quantity_sold`` conservation,
  ``derivation_inputs``, ``Feature('crop_production')(['Senegal'])``, and
  ``is_this_feature_sane``.

PYTEST_DONT_REWRITE
Rewriting a failed held-data assertion can render an intermediate Series
with household identifiers and answers, even when testing a scalar total.
"""
from __future__ import annotations

import importlib
import json
from pathlib import Path
import re
import runpy
import warnings

import numpy as np
import pandas as pd
from pandas.testing import assert_frame_equal
import pytest
import yaml

import lsms_library as ll
from tests._held_checks import private_held_check
from lsms_library import _build_registry, local_tools, missing_codes, paths
from lsms_library.diagnostics import is_this_feature_sane
from lsms_library.ehcvm import (
    CODED_OPERAND,
    DISPOSITIONS,
    FARM_LEVEL,
    HARVEST_REFUSED_ATTR,
    crop_condition_codes,
    crop_condition_labels,
    derive_hh_crop_harvest_total,
    derive_hh_crop_sale_attachment,
    harvest_totals,
    served_unit_labels,
    hh_crop_records,
    is_crop_sale,
    stamp_harvest_to_date,
)
from lsms_library.paths import countries_root

drv = importlib.import_module("lsms_library.derivations")

COUNTRY = "Senegal"
WAVE_18 = "2018-19"
WAVE_21 = "2021-22"
WAVES = [WAVE_18, WAVE_21]
KEY_SALE = "Senegal::crop_production::hh-crop-sale-single-row"
KEY_WINDOW = "Senegal::crop_production::harvest-to-date"
KEY_TOTAL = "Senegal::crop_production::harvest-from-dispositions"
KEY_REFUSED = "Senegal::crop_production::harvest-from-dispositions-refused"
KEY_KG = "Senegal::crop_production::survey-kg-estimate"
KEY_SOLD_KG = "Senegal::crop_production::sold-kg-estimate"
KEYS = (KEY_SALE, KEY_WINDOW, KEY_TOTAL, KEY_REFUSED, KEY_KG, KEY_SOLD_KG)
WRITE_INS = {v + "b_autre" for v in DISPOSITIONS}
PAIR = ["i", "crop"]
PLOT = [*PAIR, "plot_id"]
SYN_HHS = ("syn_hh_01", "syn_hh_02", "syn_hh_03", "syn_hh_04")
SYN_EAS = ("syn_ea_01", "syn_ea_02")
SYN_GRAPPE = 9901
SYN_MENAGE = 1

REPO_ROOT = Path(__file__).resolve().parents[1]
SENEGAL_DIR = countries_root() / COUNTRY
CONCAT_SCRIPT = SENEGAL_DIR / "_" / "crop_production.py"
WAVE21_DIR = SENEGAL_DIR / WAVE_21 / "_"
WAVE21_MAPPING = WAVE21_DIR / "mapping.py"


def _wave21_funcs():
    return local_tools.get_formatting_functions(WAVE21_MAPPING, "senegal_2021_mapping")


class _SchemeLoader(yaml.SafeLoader):
    pass


_SchemeLoader.add_constructor("!make", lambda loader, node: {"__make__": True})


# ---------------------------------------------------------------------------
# Tier 1: pure / synthetic config, helpers, derivations & concatenator tests
# ---------------------------------------------------------------------------


def test_wave21_condition_table_matches_ehcvm2_fold_and_differs_from_2018():
    wave_org = WAVE21_DIR / "categorical_mapping.org"
    assert wave_org.exists()
    df21 = local_tools.df_from_orgfile(
        wave_org, name="harmonize_crop_condition_ehcvm2", encoding="utf-8"
    )
    fold21 = {int(r["Code"]): str(r["Preferred Label"]).strip() for _, r in df21.iterrows()}
    assert fold21 == {1: "unshelled", 2: "shelled", 3: "shell_not_applicable"}

    # Canonical condition vocabulary check from lsms_library/data_info.yml
    info_path = REPO_ROOT / "lsms_library" / "data_info.yml"
    with open(info_path, encoding="utf-8") as fh:
        scheme = yaml.load(fh, Loader=_SchemeLoader)
    vocab = set(scheme["Columns"]["crop_production"]["condition"]["spellings"])
    assert set(fold21.values()) <= vocab
    assert "unknown_condition" not in fold21.values()

    # 2018-19 code 3 is shelled (Décortiqué), confirming wave isolation is required
    df18 = local_tools.df_from_orgfile(
        SENEGAL_DIR / "_" / "categorical_mapping.org",
        name="harmonize_crop_condition_ehcvm1",
        encoding="utf-8",
    )
    fold18 = {int(r["Code"]): str(r["Preferred Label"]).strip() for _, r in df18.iterrows()}
    assert fold18[3] == "shelled" and fold21[3] == "shell_not_applicable"


def test_prefix_strip_and_unit_labels_on_synthetic_values():
    funcs = _wave21_funcs()
    strip = funcs["strip_code_prefix"]
    unit_labels = funcs["unit_labels"]

    assert strip("1. Kg") == "Kg"
    assert strip("18. tas") == "tas"
    assert strip("3. Sac (50 Kg)") == "Sac (50 Kg)"
    assert strip("10. Arachide") == "Arachide"
    assert pd.isna(strip(pd.NA))

    raw = pd.Series(
        ["1. Kg", "18. tas", "3. Sac (50 Kg)", "21. Autre (à préciser)", pd.NA],
        dtype="string",
    )
    got = unit_labels(raw)
    assert got.iloc[0] == "Kg"
    assert got.iloc[1] == "Tas"
    assert got.iloc[2] == "Sac (50 Kg)"
    assert got.iloc[3] == "Autre (à préciser)"
    assert pd.isna(got.iloc[4])


def test_condition_codes_and_native_labels_synthetic():
    table = {1: "unshelled", 2: "shelled", 3: "shell_not_applicable"}
    codes = pd.Series([1.0, 2.0, 3.0, np.nan, 99.0])
    cond = crop_condition_codes(codes, table).fillna("unknown_condition")
    assert cond.tolist() == [
        "unshelled",
        "shelled",
        "shell_not_applicable",
        "unknown_condition",
        "unknown_condition",
    ]

    labels = pd.Series(["1. Epis/coques", "2. Grains", "3. NA", np.nan, "  "])
    native = crop_condition_labels(labels)
    assert native.iloc[:3].tolist() == ["1. Epis/coques", "2. Grains", "3. NA"]
    assert native.iloc[3:].isna().all()


def test_synthetic_sale_attachment_window_stamp_and_dedup():
    harvest = pd.DataFrame({
        "i": [SYN_HHS[0], SYN_HHS[0], SYN_HHS[1], SYN_HHS[2]],
        "crop": ["Mil", "Mil", "Arachide", "Maïs"],
        "plot_id": ["1_1", "1_2", "1_1", "1_1"],
        "Quantity": [10.0, 20.0, 15.0, np.nan],
        "finished": ["Oui", "Oui", "Non", "Récolte nulle"],
    })
    sales = pd.DataFrame({
        "i": [SYN_HHS[0], SYN_HHS[1]],
        "crop": ["Mil", "Arachide"],
        "Quantity_sold": [5.0, 8.0],
        "Unit_sold": ["Kg", "Sac (50 Kg)"],
        "Value_sold": [2500.0, 40000.0],
    })
    out = derive_hh_crop_sale_attachment(harvest, sales, KEY_SALE)
    out = stamp_harvest_to_date(out, KEY_WINDOW)

    # Multi-line crop -> Farm-level unkeyed row
    hh0 = out[out["i"] == SYN_HHS[0]]
    assert len(hh0) == 3
    farm = hh0[hh0["plot_id"] == FARM_LEVEL].iloc[0]
    assert farm["Value_sold"] == 2500.0
    assert pd.isna(farm["Quantity"]) and pd.isna(farm["Derivation"])

    # Single-line unfinished crop with sale -> combined sorted Derivation key
    hh1 = out[out["i"] == SYN_HHS[1]].iloc[0]
    assert hh1["Value_sold"] == 40000.0
    assert hh1["Derivation"] == drv.MULTI_SEP.join(sorted([KEY_SALE, KEY_WINDOW]))

    # Récolte nulle blank stays NA, unkeyed
    hh2 = out[out["i"] == SYN_HHS[2]].iloc[0]
    assert pd.isna(hh2["Quantity"]) and pd.isna(hh2["Derivation"])

    # Exact duplicate drops; conflicting sale raises (out-of-range synthetic grappe 9901)
    dup_sales = pd.DataFrame({
        "grappe": [SYN_GRAPPE, SYN_GRAPPE],
        "menage": [SYN_MENAGE, SYN_MENAGE],
        "s16dq01": [10, 10],
        "s16dq06": [5000.0, 5000.0],
    })
    assert len(hh_crop_records(dup_sales)) == 1
    dup_sales.loc[1, "s16dq06"] = 6000.0
    with pytest.raises(ValueError, match="two different records"):
        hh_crop_records(dup_sales)


def test_both_released_sources_are_tracked_and_kg_is_optional():
    refs = set(local_tools.scan_script_data_refs(WAVE21_DIR / "crop_production.py"))
    assert {"../Data/s16c_me_sen2021.dta", "../Data/s16d_me_sen2021.dta"} <= refs
    for ref in refs:
        if ref.endswith(".dta"):
            assert (WAVE21_DIR / (ref + ".dvc")).is_file()
    schema = yaml.load((SENEGAL_DIR / "_" / "data_scheme.yml").read_text(encoding="utf-8"),
                       Loader=_SchemeLoader)["Data Scheme"]["crop_production"]
    for col in ("Quantity_kg", "Quantity_sold_kg"):
        assert schema[col] == {"type": "float", "optional": True}


def test_positive_native_amount_excludes_zero_kg_only():
    rule = _wave21_funcs()["derive_crop_kg_estimate"]
    kg = pd.Series([0, 0, 0, 7, 200000, np.nan])
    q = pd.Series([1, 0, np.nan, np.nan, 3, 12])
    pd.testing.assert_series_equal(rule(kg, q), pd.Series([np.nan, 0, 0, 7, 200000, np.nan]))


def test_mask_specificity_and_sale_filter_under_native_reads():
    fields = ["s16dq02a", "s16dq03a", "s16dq05a", "s16dq13a", "s16dq06", "s16dq05c"]
    frame = pd.DataFrame({field: [9999., 999999., 2.] for field in fields})
    frame["s16dq17a"] = 9999.
    frame["s16dq05b"] = "Kg"
    frame["s16dq01"] = [1, 2, 3]
    frame["s16dq04"] = 1
    frame["grappe"] = SYN_GRAPPE
    frame["menage"] = SYN_MENAGE
    frame["i"] = SYN_HHS[0]
    frame["crop"] = frame["s16dq01"]
    frame.loc[2, "s16dq05a"] = 9999.
    with missing_codes.native():
        decoded, mask, _ = missing_codes.decode(frame, COUNTRY, "2021-22/Data/s16d_me_sen2021.dta")
    assert set(mask) == set(fields)
    assert decoded.loc[0, fields].isna().all()
    assert decoded.loc[1, fields[:-1]].eq(999999).all()
    assert pd.isna(decoded.loc[1, "s16dq05c"])
    assert decoded["s16dq17a"].eq(9999).all()
    sales = _wave21_funcs()["crop_sales"](frame, decoded)
    assert sales.index.tolist() == [1, 2]
    assert pd.isna(sales.loc[2, "Quantity_sold"]) and sales.loc[2, "Value_sold"] == 2
    assert frame.loc[2, "s16dq05a"] == 9999


@pytest.mark.parametrize("code, label, amount", [
    (1, "Kg", 2.), (19, "Autre (à préciser)", 2.), (19, "Autre (à préciser)", 9999.),
], ids=["listed-no-hit", "other-no-hit", "other-mask-hit"])
def test_disposition_reads_preserve_numeric_units(monkeypatch, code, label, amount):
    source = pd.DataFrame({"grappe": [SYN_GRAPPE], "menage": [SYN_MENAGE],
                           "s16dq01": [1], "s16dq06": [20.], "s16dq05c": [2.]})
    units = [field + "b" for field in DISPOSITIONS]
    for field in DISPOSITIONS:
        source[field + "a"] = 2.
        source[field + "b"] = code
    source["s16dq02a"] = amount

    def read(path, *, convert_categoricals, missing_codes=True):
        assert path.name == "s16d_me_sen2021.dta"
        assert missing_codes is convert_categoricals
        frame = source.copy()
        if convert_categoricals:
            frame[units] = f"{code}. {label}"
        return frame

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    records = _wave21_funcs()["crop_disposition_records"]
    raw, decoded = records(WAVE_21)
    assert raw is not decoded
    assert raw.columns.tolist() == [*source.columns, "i", "crop"]
    assert_frame_equal(raw[source.columns], source, check_exact=True)
    assert decoded[units].eq(label).fillna(False).all(axis=None)
    assert decoded[CODED_OPERAND].tolist() == [amount == 9999]
    assert decoded["s16dq02a"].isna().tolist() == [amount == 9999]

    # A genuine mismatch between code 19 and its label must still fail.
    source[units[0]] = 1 if code == 19 else 19
    with pytest.raises(ValueError, match="unit dictionary"):
        records(WAVE_21)


def test_other_units_require_matching_specifications_for_addition():
    records = pd.DataFrame(index=range(5))
    for field in DISPOSITIONS:
        records[field + "a"] = 0.
        records[field + "b"] = "Autre (à préciser)"
        records[field + "b_autre"] = ""
    records["s16dq02a"] = 1.
    records["s16dq03a"] = [0., 1., 1., 1., 1.]
    records["s16dq02b_autre"] = ["", " Panier  BLEU ", "panier", "", "panier"]
    records["s16dq03b_autre"] = ["", "panier bleu", "charrette", "", ""]
    assert _wave21_funcs()["_same_other_unit"](records).tolist() == [True, True, False, False, False]


@pytest.mark.parametrize("recorded_kg", [0., 25.])
def test_prior_kg_or_unfinished_plot_prevents_a_second_total_and_conflicts_raise(recorded_kg):
    funcs = _wave21_funcs()
    lines = pd.DataFrame({
        "i": [SYN_HHS[0], SYN_HHS[0], SYN_HHS[1], SYN_HHS[2], SYN_HHS[3]],
        "crop": [1] * 5, "Quantity": [np.nan, np.nan, np.nan, 1., np.nan],
        "Quantity_kg": [np.nan, recorded_kg, np.nan, np.nan, np.nan],
        "finished": ["Oui", "Oui", "Non", "Oui", "Oui"],
    })
    records = pd.DataFrame({"i": SYN_HHS, "crop": 1, "s16dq01": 1,
                            "grappe": SYN_GRAPPE, "menage": SYN_HHS})
    for field in DISPOSITIONS:
        records[field + "a"] = 5.
        records[field + "b"] = "Kg"
        records[field + "b_autre"] = ""
    select = funcs["harvest_dispositions"]
    kept = select(lines, records, records)
    assert kept.i.tolist() == [SYN_HHS[3]]
    repeat = pd.concat([records, records.iloc[[-1]]], ignore_index=True)
    assert len(select(lines, repeat, repeat)) == 1
    repeat.loc[4, "s16dq02a"] = 6.
    with pytest.raises(ValueError, match="two different records"):
        select(lines, repeat, repeat)


def test_derivations_registry_and_build_transforms_closures():
    recs = drv.derivation_records(COUNTRY)
    assert recs[KEY_SALE].resolve() is derive_hh_crop_sale_attachment
    assert recs[KEY_TOTAL].resolve() is derive_hh_crop_harvest_total
    assert recs[KEY_REFUSED].resolve() is harvest_totals
    assert recs[KEY_REFUSED].rows == 0
    for key in (KEY_TOTAL, KEY_REFUSED):
        assert WRITE_INS <= set(recs[key].raw_variables)
    for key in KEYS:
        assert recs[key].waves == [WAVE_21]
        assert callable(recs[key].resolve())
        fn = recs[key].resolve("inputs")
        assert callable(fn)
        with pytest.raises(ValueError, match="2021-22 only"):
            fn(WAVE_18)
    # _BUILD_TRANSFORMS closure coupling invariant
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, f"Empty closure for _BUILD_TRANSFORMS[{name!r}]"


def _synthetic_crop_frame(wave: str) -> pd.DataFrame:
    ids = [SYN_HHS[0], SYN_HHS[1]] if wave == WAVE_18 else [SYN_HHS[2], SYN_HHS[3]]
    df = pd.DataFrame({
        "t": [wave, wave],
        "i": ids,
        "plot_id": ["1_1", "2_1"],
        "crop": ["Mil", "Arachide"],
        "u": ["Kg", "Sac (50 Kg)"],
        "condition": ["shelled", "unshelled"],
        "Quantity": pd.array([100.0, 50.0], dtype="Float64"),
        "Quantity_sold": pd.array([20.0, pd.NA], dtype="Float64"),
        "Unit_sold": pd.array(["Kg", pd.NA], dtype="string"),
        "Value_sold": pd.array([5000.0, pd.NA], dtype="Float64"),
        "harvest_month": pd.array([pd.NA, pd.NA], dtype="Float64"),
        "intercropped": pd.array([False, True], dtype="boolean"),
        "condition_native": pd.array(["2. Grains", "1. Epis/coques"], dtype="string"),
    }).set_index(["t", "i", "plot_id", "crop", "u", "condition"])
    df.attrs = {"id_converted": False}
    return df


def _wave_refusals():
    """A country hit need not leave a live wave. Wave checks the launch stamp."""
    wave = ll.Country(COUNTRY, preload_panel_ids=False)[WAVE_21]
    return wave.crop_production().attrs[HARVEST_REFUSED_ATTR]


@pytest.mark.parametrize("obsolete", [False, True], ids=["missing-wave", "obsolete-wave"])
def test_refusal_evidence_requires_a_current_wave(tmp_path, monkeypatch, obsolete):
    from lsms_library import country

    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.delenv(local_tools._WAVE_STAMP_ENV, raising=False)
    paths.data_root.cache_clear()
    path = tmp_path / COUNTRY / WAVE_21 / "_" / "crop_production.parquet"
    path.parent.mkdir(parents=True)

    def publish(count):
        frame = _synthetic_crop_frame(WAVE_21)
        frame.attrs[HARVEST_REFUSED_ATTR] = {"refused": count}
        local_tools.to_parquet(frame, path, absolute_path=True)

    if obsolete:
        old = {f"{COUNTRY}/{WAVE_21}/crop_production": {"visits": {WAVE_21: "0" * 64}}}
        with monkeypatch.context() as patch:
            patch.setenv(local_tools._WAVE_STAMP_ENV, json.dumps(old))
            publish(1)

    builds = []

    def build(cwd, target, *, force):
        builds.append(force)
        publish(2)  # Wave supplies the current stamp to the producer.

    monkeypatch.setattr(country, "_build_wave_script_target", build)
    assert _wave_refusals() == {"refused": 2}
    assert _wave_refusals() == {"refused": 2}  # Warm hit
    assert builds == [obsolete]  # Only a stale file requires forced Make.


@pytest.fixture
def run_concat(tmp_path, monkeypatch):
    country = tmp_path / "countries" / COUNTRY
    build = country / "_"
    build.mkdir(parents=True)
    (build / "data_scheme.yml").write_text(
        "Country: Senegal\nWaves: ['2011', '2018-19', '2021-22']\n"
        "Data Scheme:\n  crop_production:\n    materialize: make\n",
        encoding="utf-8",
    )
    target = build / "crop_production.py"
    target.write_text(CONCAT_SCRIPT.read_text(encoding="utf-8"), encoding="utf-8")
    for wave in ["2011", *WAVES]:
        (country / wave / "_").mkdir(parents=True)
        if wave in WAVES:
            (country / wave / "_" / "crop_production.py").write_text(
                "# declaration only\n", encoding="utf-8"
            )
    root = tmp_path / "data"
    frames = {wave: _synthetic_crop_frame(wave) for wave in WAVES}
    reads, writes = [], []

    def read(fn, **kwargs):
        path = Path(fn)
        wave = path.parts[-3]
        reads.append((wave, path))
        if wave not in present:
            raise FileNotFoundError(f"injected absent wave {wave}")
        if wave in failures:
            raise failures[wave]
        return frames[wave].copy(deep=True)

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(
        local_tools, "to_parquet", lambda frame, *a, **k: writes.append(frame.copy(deep=True))
    )
    monkeypatch.setattr(paths, "data_root", lambda c=None: root / c if c else root)
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(country.parent))
    paths.countries_root.cache_clear()
    monkeypatch.chdir(build)
    present, failures = set(WAVES), {}

    def run(*, missing=None, error=None, undeclare=None, duplicate=False):
        nonlocal present, failures
        present = set(WAVES) - ({missing} if missing else set())
        failures = {WAVES[-1]: error} if error else {}
        for wave in present:
            d = root / COUNTRY / wave / "_"
            d.mkdir(parents=True, exist_ok=True)
            (d / "crop_production.parquet").touch()
        if undeclare:
            (country / undeclare / "_" / "crop_production.py").unlink()
        if duplicate:
            frames[WAVES[-1]] = pd.concat([frames[WAVES[-1]], frames[WAVES[-1]]])
        runpy.run_path(str(target), run_name="__senegal_crop_concat_test__")
        return writes

    run.reads, run.writes, run.frames = reads, writes, frames
    yield run
    paths.countries_root.cache_clear()


@pytest.mark.parametrize("missing", WAVES)
def test_concatenator_refuses_missing_declared_wave(run_concat, missing):
    with pytest.raises(FileNotFoundError, match=f"wave {missing} declares crop_production"):
        run_concat(missing=missing)
    assert run_concat.writes == []


def test_concatenator_healthy_and_skips_undeclared(run_concat):
    written = run_concat()
    assert len(written) == 1
    assert [w for w, _ in run_concat.reads] == WAVES
    expected = pd.concat([run_concat.frames[w] for w in WAVES])
    assert_frame_equal(written[0], expected, check_exact=True)


def test_concatenator_refuses_duplicate_index(run_concat):
    with pytest.raises(AssertionError, match="Non-unique"):
        run_concat(duplicate=True)
    assert run_concat.writes == []


def test_concatenator_skips_retired_wave(run_concat):
    run_concat(undeclare=WAVE_18)
    assert [w for w, _ in run_concat.reads] == [WAVE_21]
    assert_frame_equal(run_concat.writes[0], run_concat.frames[WAVE_21], check_exact=True)


# ---------------------------------------------------------------------------
# Tier 2: held-data verification (module-scoped fixtures load ONCE!)
# ---------------------------------------------------------------------------


def _keyed(frame, key):
    return frame["Derivation"].astype("string").fillna("").str.split("+", regex=False).map(
        lambda keys: key in keys)


class _HeldTables(dict):
    def __repr__(self):
        return "<Senegal crop tables>"


def _matching_rows(frame, keys):
    """Check coverage without including missing household keys in a KeyError."""
    missing = int((~keys.isin(frame.index)).sum())
    assert missing == 0, f"Missing household-crop pairs: {missing}"
    return frame.loc[frame.index.isin(keys)]


def test_held_tables_and_missing_pairs_report_no_keys():
    marker = "synthetic-private-key"
    index = pd.MultiIndex.from_tuples([(marker, "test crop")], names=PAIR)
    frame = pd.DataFrame({"Quantity": [10]}, index=index)
    assert marker not in repr(_HeldTables(plots=frame))
    with pytest.raises(AssertionError, match="^Missing household-crop pairs: 1$"):
        _matching_rows(frame.head(0), index)


def _compare(got, expected, columns):
    """Exact by key, keeping any failure messages free of survey identifiers."""
    unique = got.index.is_unique and expected.index.is_unique
    sizes = len(got), len(expected)
    missing = int((~expected.index.isin(got.index)).sum())
    assert unique
    assert sizes[0] == sizes[1]
    assert missing == 0
    actual = got.reindex(expected.index)
    for col in columns:
        a, b = actual[col], expected[col]
        same = a.eq(b).fillna(False) | (a.isna() & b.isna())
        mismatches = int((~same).sum())
        assert mismatches == 0, col


def _source(sen, path, crop_col, names):
    """Recreate household-crop keys from stored codes without the wave helpers."""
    raw = local_tools.get_dataframe(path, convert_categoricals=False, missing_codes=False)
    data = raw.loc[raw[crop_col].notna()].copy()
    data["crop"] = data[crop_col].map(names)
    assert data.crop.notna().all()
    data["i"] = (data.grappe.astype(int).astype(str) + "0"
                 + data.menage.astype(int).astype(str).str.zfill(2))
    data["t"] = WAVE_21
    data = local_tools.id_walk(data.set_index(["t", "i"]), sen.updated_ids, state="raw")
    return data.reset_index()


def _dictionary(labels, *, unit=False):
    clean = {int(k): re.sub(r"^\d+\s*\.\s*", "", str(v).strip()) for k, v in labels.items()}
    if unit:
        return dict(zip(clean, served_unit_labels(COUNTRY, clean.values())))
    return clean


def _total_oracle(c, d, unit_names):
    """Check the four raw 16D amounts independently of the shared sum helper."""
    single_or_multiple = c.groupby(PAIR, sort=False)
    eligible = (c.s16cq11.eq(1) & c.s16cq16a.isna() & c.s16cq16c.isna())
    good = eligible.groupby([c.i, c.crop]).all()
    subset = d.loc[pd.MultiIndex.from_frame(d[PAIR]).isin(good.index[good])]
    assert not subset.duplicated(PAIR).any()
    totals, refused, incompatible = [], [], 0
    for row in subset.itertuples():
        parts, coded = [], False
        for field in ("s16dq02", "s16dq03", "s16dq05", "s16dq13"):
            q = getattr(row, field + "a")
            if q == 9999:
                coded = True
            elif pd.notna(q) and q > 0:
                u = getattr(row, field + "b")
                other = getattr(row, field + "b_autre")
                text = "" if pd.isna(other) else " ".join(str(other).casefold().split())
                parts.append((q, u, text))
        if not parts or len({u for _, u, _ in parts}) != 1 or pd.isna(parts[0][1]):
            continue
        unit = parts[0][1]
        if unit == 19 and len(parts) > 1:
            names = {text for _, _, text in parts}
            if len(names) != 1 or "" in names:
                incompatible += 1
                continue
        pair = (row.i, row.crop)
        if coded:
            refused.append(pair)
            continue
        plots = single_or_multiple.get_group(pair)
        plot = plots.plot_id.item() if len(plots) == 1 else FARM_LEVEL
        totals.append((*pair, plot, sum(q for q, _, _ in parts), unit_names[unit]))
    assert incompatible == 2
    return (pd.DataFrame(totals, columns=PLOT + ["Quantity", "u"]).set_index(PLOT),
            pd.MultiIndex.from_tuples(refused, names=PAIR))


@pytest.fixture(scope="module")
@private_held_check
def senegal_bundle():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        sen = ll.Country(COUNTRY)
        cp = sen.crop_production()
        feat = ll.Feature("crop_production")([COUNTRY])
        samp = sen.sample()
        inputs = {key: sen.derivation_inputs(key, wave=WAVE_21).xs(WAVE_21, level="t")
                  for key in KEYS}

    data = SENEGAL_DIR / WAVE_21 / "Data"
    pc, pd_ = data / "s16c_me_sen2021.dta", data / "s16d_me_sen2021.dta"
    labels = local_tools.get_dataframe(pc, categories_only=True)
    labels_d = local_tools.get_dataframe(pd_, categories_only=True)
    crops = _dictionary(labels["s16cq04"])
    c = _source(sen, pc, "s16cq04", crops)
    d = _source(sen, pd_, "s16dq01", crops)
    c["plot_id"] = (c.s16cq02.astype(int).astype(str) + "_"
                    + c.s16cq03.astype(int).astype(str))
    units = _dictionary(labels["s16cq16b"], unit=True)
    du = _dictionary(labels_d["s16dq05b"], unit=True)
    assert units[19] == "Charette"
    assert du[19] == units[21] == "Autre (à préciser)"
    for k in ("s16dq02b", "s16dq03b", "s16dq13b"):
        assert _dictionary(labels_d[k], unit=True) == du
    c["u"] = c.s16cq16b.map(units).fillna("Unknown")
    totals, refused = _total_oracle(c, d, du)
    served = cp.xs(WAVE_21, level="t").reset_index()
    return _HeldTables(cp=cp, feat=feat, sample=samp, served=served, inputs=inputs,
                       c=c, d=d, du=du, totals=totals, refused=refused)


@pytest.mark.requires_s3
@private_held_check
def test_synthetic_ids_have_zero_overlap_with_real_sample(senegal_bundle):
    samp = senegal_bundle["sample"]
    real_i = set(samp.index.get_level_values("i").astype(str))
    real_v = set(samp["v"].dropna().astype(str))
    syn_grappe_hh = f"{SYN_GRAPPE}0{SYN_MENAGE:02d}"
    all_syn_hhs = set(SYN_HHS) | {syn_grappe_hh, f"E2_{syn_grappe_hh}"}
    all_syn_eas = set(SYN_EAS) | {str(SYN_GRAPPE)}
    household_overlap = len(all_syn_hhs & real_i)
    cluster_overlap = len(all_syn_eas & real_v)
    assert household_overlap == 0
    assert cluster_overlap == 0


@pytest.mark.requires_s3
@private_held_check
def test_two_wave_assembly_uniqueness_and_sample_alignment(senegal_bundle):
    cp = senegal_bundle["cp"]
    samp = senegal_bundle["sample"]

    unique = cp.index.is_unique
    names = cp.index.names
    missing_clusters = cp.index.get_level_values("v").isna().sum()
    missing_units = cp.index.get_level_values("u").isna().sum()
    assert unique
    assert names == ["i", "t", "v", "plot_id", "crop", "u", "condition"]
    assert missing_clusters == 0
    assert missing_units == 0

    counts = cp.index.get_level_values("t").value_counts().to_dict()
    nrows = len(cp)
    assert counts == {WAVE_18: 8416, WAVE_21: 6719}
    assert nrows == 15135

    # Post-walk household alignment with sample() in 2021-22 (zero orphans)
    hh21 = set(cp.xs(WAVE_21, level="t").index.get_level_values("i"))
    samp21 = set(samp.xs(WAVE_21, level="t").index.get_level_values("i"))
    households = len(hh21)
    orphans = len(hh21 - samp21)
    assert households == 2649
    assert orphans == 0
    crop_households = set(senegal_bundle["c"]["i"])
    assert len(crop_households.symmetric_difference(hh21)) == 0
    joined = cp.reset_index()[["t", "i", "v"]].drop_duplicates().set_index(["t", "i"])
    sample = samp.reset_index().set_index(["t", "i"])
    _compare(joined, sample.reindex(joined.index), ["v"])

    # Sanity check has zero failures
    report = is_this_feature_sane(cp, COUNTRY, "crop_production")
    failed = [c.name for c in report.checks if c.status == "fail"]
    assert not failed, failed


@pytest.mark.requires_s3
@private_held_check
def test_recorded_harvest_condition_kg_and_window_by_plot(senegal_bundle):
    from lsms_library.transformations import harvest_kg

    b = senegal_bundle
    c, rows = b["c"].copy(), b["served"]
    assert len(c) == 6488 and c["s16cq16a"].count() == 4661
    assert c.s16cq11.eq(1).sum() == 5279
    assert (c.s16cq11.eq(1) & c.s16cq16a.isna()).sum() == 801
    c["condition"] = c.s16cq16d.map(
        {1: "unshelled", 2: "shelled", 3: "shell_not_applicable"}).fillna("unknown_condition")
    assert rows.condition.value_counts().to_dict() == {
        "shelled": 2420, "unshelled": 1899, "unknown_condition": 1851,
        "shell_not_applicable": 549,
    }
    assert rows.condition_native.isna().all()
    earlier = b["cp"].xs(WAVE_18, level="t")
    assert earlier.condition_native.notna().any()
    assert earlier[["Quantity_kg", "Quantity_sold_kg"]].isna().all().all()
    c["Quantity"] = c.s16cq16a
    c["Quantity_kg"] = c.s16cq16c.mask(c.s16cq16c.eq(0) & c.s16cq16a.gt(0))
    assert c.s16cq16c.eq(0).sum() == 24
    assert c.Quantity_kg.eq(0).sum() == 7
    assert c.Quantity_kg.count() == 3663
    assert c.Quantity_kg.sum() == pytest.approx(4034400.01, rel=0, abs=1e-6)
    assert (c.Quantity_kg.gt(0) & c.Quantity.isna()).sum() == 94
    assert harvest_kg(b["cp"]).attrs["survey_kg_rows_by_wave"] == {
        WAVE_18: 0, WAVE_21: 3656,
    }

    plots = rows.loc[rows.plot_id.ne(FARM_LEVEL)].set_index(PLOT)
    raw = c.set_index(PLOT)
    absent = raw.index.difference(plots.index)
    assert len(absent) == 1
    assert raw.loc[absent, ["s16cq07", "s16cq11", "Quantity", "Quantity_kg"]].isna().all().all()
    raw = raw.drop(absent)
    _compare(plots, raw, ["condition", "Quantity_kg"])
    unchanged = plots.loc[~_keyed(plots, KEY_TOTAL)]
    _compare(unchanged, raw.drop(b["totals"].index.intersection(raw.index)), ["Quantity", "u"])
    nulle = raw.loc[raw.s16cq11.eq(3)]
    assert len(nulle) == 327
    assert nulle.Quantity.isna().sum() == 319
    assert nulle.Quantity.eq(0).sum() == 1 and nulle.Quantity.gt(0).sum() == 7
    assert (nulle.Quantity.isna() & nulle.u.ne("Unknown")).sum() == 5
    _compare(plots.reindex(nulle.index), nulle, ["Quantity", "u", "Quantity_kg"])
    assert not _keyed(plots.reindex(nulle.index), KEY_WINDOW).any()

    partial = raw.loc[raw.s16cq11.eq(2) & (raw.Quantity.notna() | raw.Quantity_kg.notna())]
    assert len(partial) == 179 and partial.Quantity.count() == 175
    _compare(plots.loc[_keyed(plots, KEY_WINDOW)], partial, ["Quantity", "Quantity_kg"])
    _compare(b["inputs"][KEY_WINDOW].reorder_levels(PLOT), partial,
             ["s16cq11", "s16cq12", "s16cq16a", "s16cq16b", "s16cq16c"])
    weighed = raw.dropna(subset=["Quantity_kg"])
    _compare(b["inputs"][KEY_KG].reorder_levels(PLOT), weighed,
             ["s16cq16a", "s16cq16b", "s16cq16c"])
    assert _keyed(rows, KEY_KG).equals(rows.Quantity_kg.notna())
    for field in ("crop", "u", "Unit_sold"):
        assert not rows[field].dropna().astype(str).str.match(r"^\d+\s*\.").any()


@pytest.mark.requires_s3
@private_held_check
def test_disposition_totals_and_refusals_at_their_exact_keys(senegal_bundle):
    b = senegal_bundle
    rows, totals = b["served"], b["totals"]
    assert len(totals) == 333
    assert totals.Quantity.sum() == pytest.approx(117582.2, rel=0, abs=1e-8)
    assert rows.Quantity.count() == 4661 + 333
    assert rows.Quantity.sum() == pytest.approx(
        b["c"].s16cq16a.sum() + totals.Quantity.sum(), rel=0, abs=1e-9)
    derived = rows.loc[_keyed(rows, KEY_TOTAL)]
    _compare(derived.set_index(PLOT), totals, ["Quantity", "u"])
    assert derived.Quantity_kg.isna().all()
    farms = rows.loc[rows.plot_id.eq(FARM_LEVEL)]
    assert len(farms) == 232
    assert farms.condition.eq("unknown_condition").all() and farms.condition_native.isna().all()
    assert farms.loc[~_keyed(farms, KEY_TOTAL), "u"].eq("Unknown").all()
    assert _keyed(farms, KEY_TOTAL).sum() == 34
    assert (_keyed(farms, KEY_TOTAL) & farms.Unit_sold.notna()).sum() == 4
    assert not _keyed(farms, KEY_SALE).any()
    assert _keyed(derived, KEY_SALE).sum() == 76
    refused_count = len(b["refused"])
    assert refused_count == 5
    d = b["d"].set_index(PAIR)
    fields = [v + part for v in DISPOSITIONS for part in ("a", "b")]
    _compare(b["inputs"][KEY_TOTAL], _matching_rows(d, derived.set_index(PAIR).index), fields)
    _compare(b["inputs"][KEY_REFUSED], _matching_rows(d, b["refused"]), fields)
    assert not _keyed(rows, KEY_REFUSED).any()
    eligible_plots = b["c"].sort_values("plot_id").groupby(PAIR)
    input_plots = b["inputs"][KEY_TOTAL]
    for field in ("s16cq02", "s16cq03", "s16cq04", "s16cq11"):
        answers = eligible_plots[field].agg(tuple).reindex(input_plots.index)
        mismatches = int((input_plots[field] != answers).sum())
        assert mismatches == 0, field
    assert _wave_refusals() == {
        "records_with_decoded_operand": 13, "refused": 5, "refused_single_line": 5,
        "refused_farm_level": 0,
    }


@pytest.mark.requires_s3
@private_held_check
def test_sales_placement_and_original_answers(senegal_bundle):
    b = senegal_bundle
    c, d, rows = b["c"], b["d"].copy(), b["served"]
    assert len(d) == 4721 and d.groupby(PAIR).ngroups == 4719
    assert (d.s16dq05a.gt(0) | d.s16dq06.gt(0)).sum() == 1475
    assert d.s16dq06.sum() == 442852430 and d.s16dq05a.sum() == 553170.25
    coded = {"s16dq02a": 38, "s16dq03a": 4, "s16dq05a": 4, "s16dq13a": 11,
             "s16dq06": 5, "s16dq05c": 32}
    assert d[list(coded)].eq(9999).sum().to_dict() == coded
    assert d.s16dq05c.eq(999999).sum() == 1
    assert d[[v + "a" for v in DISPOSITIONS]].eq(9999).any(axis=1).sum() == 50
    d["Quantity_sold"] = d.s16dq05a.mask(d.s16dq05a.eq(9999))
    d["Value_sold"] = d.s16dq06.mask(d.s16dq06.eq(9999))
    d["Quantity_sold_kg"] = d.s16dq05c.mask(d.s16dq05c.isin([9999, 999999])
                                            | (d.s16dq05c.eq(0) & d.Quantity_sold.gt(0)))
    d["Unit_sold"] = d.s16dq05b.map(b["du"])
    d = d.loc[d.Quantity_sold.gt(0) | d.Value_sold.gt(0)].copy()
    assert len(d) == 1472 and not d.duplicated(PAIR).any()
    singles = c.loc[~c.duplicated(PAIR, keep=False)].set_index(PAIR)
    d = d.join(singles[["plot_id", "s16cq02", "s16cq03", "s16cq04"]], on=PAIR)
    d["plot_id"] = d.plot_id.fillna(FARM_LEVEL)
    sold = rows.loc[rows.Quantity_sold.notna() | rows.Value_sold.notna()]
    assert len(sold) == 1472 and sold.plot_id.eq(FARM_LEVEL).sum() == 202
    _compare(sold.set_index(PLOT), d.set_index(PLOT),
             ["Quantity_sold", "Unit_sold", "Value_sold", "Quantity_sold_kg"])
    assert sold.Quantity_sold.sum() == 513174.25
    assert sold.Value_sold.sum() == 442802435
    assert sold.Quantity_sold_kg.sum() == 2680669
    assert sold.Quantity_sold_kg.count() == 1429
    assert sold.Unit_sold.eq("Autre (à préciser)").sum() == 105
    _compare(rows.loc[_keyed(rows, KEY_SALE)].set_index(PLOT),
             d.loc[d.plot_id.ne(FARM_LEVEL)].set_index(PLOT),
             ["Quantity_sold", "Unit_sold", "Value_sold", "Quantity_sold_kg"])
    assert _keyed(rows, KEY_SOLD_KG).equals(rows.Quantity_sold_kg.notna())
    assert not (rows.Quantity_sold_kg.notna() & rows.Unit_sold.isna()).any()
    assert (_keyed(rows, KEY_SALE) & _keyed(rows, KEY_WINDOW)).sum() == 27
    raw = ["s16dq01", "s16dq04", "s16dq05a", "s16dq05b", "s16dq05c", "s16dq06"]
    _compare(b["inputs"][KEY_SALE], d.loc[d.plot_id.ne(FARM_LEVEL)].set_index(PAIR),
             raw + ["s16cq02", "s16cq03", "s16cq04"])
    _compare(b["inputs"][KEY_SOLD_KG], d.dropna(subset=["Quantity_sold_kg"]).set_index(PAIR), raw)


@pytest.mark.requires_s3
@private_held_check
def test_provenance_and_feature_parity(senegal_bundle):
    b = senegal_bundle
    cp, feat, rows = b["cp"], b["feat"], b["served"]
    records = drv.derivation_records(COUNTRY)
    country_columns, feature_columns = set(cp.columns), set(feat.columns)
    assert WRITE_INS.isdisjoint(country_columns | feature_columns)
    expected = {KEY_SALE: 1270, KEY_WINDOW: 179, KEY_KG: 3663, KEY_SOLD_KG: 1429,
                KEY_TOTAL: 333, KEY_REFUSED: 0}
    for key, count in expected.items():
        fields = set(b["inputs"][key].columns)
        private = WRITE_INS if key in (KEY_TOTAL, KEY_REFUSED) else set()
        assert WRITE_INS.isdisjoint(fields)
        assert fields | private == set(records[key].raw_variables), key
        registered = cp.attrs["derivations"][COUNTRY][key]["rows"]
        marked = _keyed(rows, key).sum()
        n_inputs = len(b["inputs"][key])
        assert registered == marked == count, key
        assert n_inputs == (5 if key == KEY_REFUSED else count), key
    for keys in rows.Derivation.dropna().unique():
        parts = keys.split(drv.MULTI_SEP)
        assert parts == sorted(set(parts)) and set(parts) <= set(KEYS)
    unique = feat.index.is_unique
    sizes = len(feat), len(cp)
    counts = feat.index.get_level_values("t").value_counts().to_dict()
    assert unique and sizes == (15135, 15135)
    assert counts == {WAVE_18: 8416, WAVE_21: 6719}
    for level, value in [("country", COUNTRY), ("currency", "XOF"),
                         ("season", "unknown_season"), ("production_obs", "unresolved_observation")]:
        mismatches = (~feat.index.get_level_values(level).isin([value])).sum()
        assert mismatches == 0, level
    # Neither wave records a month. Feature drops all-null optional columns.
    months = cp["harvest_month"].count()
    assert months == 0 and "harvest_month" not in feature_columns
    feature = feat.reset_index().rename(columns={"j": "crop"}).set_index(cp.index.names)
    _compare(feature, cp, ["Quantity", "Quantity_kg", "Quantity_sold", "Quantity_sold_kg",
                           "Value_sold", "Unit_sold", "condition_native", "Derivation",
                           "intercropped"])
