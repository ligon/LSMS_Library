"""Niger 2011–12 section 3E timing responses and cycle area (#1529 and #2161).

R37 (a) introduced the area without multiplying by the cycle count.
The later #2161 ruling decodes 999 on read. Zero and 99 remain.
The common tail only casts the result to a nullable numeric type.

Two tiers: config and synthetic (no microdata), and ``TestServed``, whose oracle reads
the source through ``get_dataframe`` and imports nothing from ``Niger/_/``.
"""
from __future__ import annotations

import runpy
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.derivations import records_for
from lsms_library.paths import countries_root

COUNTRY = "Niger"
TABLE = "crop_production"
WAVE = "2011-12"
COLUMN = "cycle_area_native"
TIMING = {
    "as03eq04a": "first_planting_month_native",
    "as03eq04b": "first_planting_year_native",
    "as03eq05": "weeks_to_harvest_native",
    "as03eq06": "cycle_count_native",
    "as03eq07": "weeks_to_replant_native",
}
DRY = "NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta"


@pytest.fixture(scope="module")
def niger():
    """``Niger/_/niger.py``, imported as the wave scripts do; no data at import."""
    sys.path.insert(0, str(countries_root() / COUNTRY / "_"))
    try:
        import niger as module
    finally:
        sys.path.pop(0)
    return module


def _scheme_entry():
    with open(countries_root() / COUNTRY / "_" / "data_scheme.yml", encoding="utf-8") as f:
        return yaml.safe_load(f.read().replace("!make", "make"))["Data Scheme"][TABLE]


class TestDeclared:
    def test_timing_fields_are_optional_native_integers(self):
        path = Path(__file__).resolve().parents[1] / "lsms_library" / "data_info.yml"
        canonical = yaml.safe_load(path.read_text(encoding="utf-8"))["Columns"][TABLE]
        scheme = _scheme_entry()
        for column in TIMING.values():
            assert scheme[column] == {"type": "int", "optional": True}
            assert column not in scheme["index"]
            assert canonical[column]["type"] == "int"
            assert canonical[column]["optional"] is True
        for key, record in records_for(COUNTRY, TABLE).items():
            assert not set(TIMING.values()).intersection(record.get("columns") or []), key

    def test_declared_optional_float_column(self):
        entry = _scheme_entry()
        assert entry[COLUMN] == {"type": "float", "optional": True}
        assert COLUMN not in entry["index"]

    def test_canonical_declaration_is_optional_float(self):
        path = Path(__file__).resolve().parents[1] / "lsms_library" / "data_info.yml"
        with open(path, encoding="utf-8") as f:
            canonical = yaml.safe_load(f)["Columns"][TABLE][COLUMN]
        assert canonical["type"] == "float" and canonical["optional"] is True
        assert "spellings" not in canonical

    def test_no_derivation_names_the_column(self):
        # A decode: no registered construction may claim it.
        for key, record in records_for(COUNTRY, TABLE).items():
            assert COLUMN not in list(record.get("columns") or []), key


class TestTail:
    def _frame(self, **extra):
        frame = pd.DataFrame({"i": ["1", "2", "3"], "plot_id": ["Farm-level"] * 3,
                              "crop": ["Mil", "Oignon", "Tomate"], "u": ["Kg"] * 3,
                              "Quantity": [1.0, 2.0, 3.0], "Quantity_sold": [np.nan] * 3,
                              "Value_sold": [np.nan] * 3,
                              "production_obs": ["reported:3E:1", "reported:3E:2",
                                                 "reported:3E:3"]})
        return frame.assign(**extra)

    def test_the_tail_keeps_the_value_as_recorded(self, niger):
        got = niger._finish_crop_production(self._frame(**{COLUMN: [999, 0, 2500]}), WAVE)
        assert got[COLUMN].dtype == "Float64"
        assert got[COLUMN].tolist() == [999.0, 0.0, 2500.0]

    def test_a_wave_without_it_carries_na(self, niger):
        got = niger._finish_crop_production(self._frame(), WAVE)[COLUMN]
        assert got.dtype == "Float64" and got.isna().all()


def test_wave_decodes_cycle_area_before_combining_seasons(tmp_path, monkeypatch, niger):
    """Run the real reader, source-specific missing policy and script offline."""
    from lsms_library import local_tools

    # One household has both 2E line 1 and 3E line 1. Only 3E asks cycle area.
    wet = pd.DataFrame([
        dict(hid=1, as02eq01=1, as02eq03=2, as02eq0=1, as02eq06=1,
             as02eq07a=20, as02eq07b=1, as02eq07c=20,
             as02eq12a=2, as02eq12b=1, as02eq12c=2, as02eq13=100)
    ])
    wet_name = "ecvmaas2e_p2.dta"
    wet.to_stata(tmp_path / wet_name, version=118, write_index=False, value_labels={
        "as02eq06": {1: "Mil"}, "as02eq07b": {1: "Kg"}, "as02eq12b": {1: "Kg"},
    })
    dry = pd.DataFrame([
        dict(hid=1, as03eq01=line, as03eq03=1,
             as03eq04a=month, as03eq04b=year, as03eq05=weeks,
             as03eq06=cycles, as03eq07=gap, as03eq08=area,
             as03eq09a=10, as03eq09b=1, as03eq09c=10,
             as03eq11a=1, as03eq11b=1, as03eq11c=1, as03eq12=50)
        for line, month, year, weeks, cycles, gap, area in [
            (1, 11, 2010, 12, 2, 0, 999),
            (2, 1, 2011, 0, 1, np.nan, 0),
            (3, 9, 2010, 99, 2, 90, 99),
            (4, 11, 2011, 8, 3, 99, 2500),
            (4, 11, 2011, 8, 3, 99, 2500),  # exact repeat
        ]
    ])
    dry.to_stata(tmp_path / Path(DRY).name, version=118, write_index=False, value_labels={
        "as03eq03": {1: "Mil"}, "as03eq09b": {1: "Kg"}, "as03eq11b": {1: "Kg"},
    })

    wave_dir = countries_root() / COUNTRY / WAVE
    data = (wave_dir / "Data" / Path(DRY).parent).resolve()

    def generated_blob(path):
        # Keep the logical survey path all the way to apply_on_read.
        source = Path(path).resolve()
        assert source in {data / wet_name, data / Path(DRY).name}
        return tmp_path / source.name

    written = {}
    monkeypatch.chdir(wave_dir / "_")
    monkeypatch.setattr(sys, "path", list(sys.path))  # The script appends to sys.path.
    monkeypatch.setitem(sys.modules, "niger", niger)
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", lambda path: None)
    monkeypatch.setattr(local_tools, "_dvc_cache_path", generated_blob)
    monkeypatch.setattr(local_tools, "to_parquet", lambda df, name: written.update({name: df}))
    runpy.run_path(str(wave_dir / "_" / "crop_production.py"))

    got = written["crop_production.parquet"].reset_index().set_index("production_obs")
    assert got.index.is_unique
    dry_keys = [f"reported:3E:{n}" for n in range(1, 5)]
    assert set(got.index) == {"reported:1", *dry_keys}
    assert got[COLUMN].dtype == "Float64"
    assert pd.isna(got.loc["reported:1", COLUMN])
    lines = got.loc[dry_keys]
    assert lines["plot_id"].eq("Farm-level").all()
    pd.testing.assert_series_equal(
        lines[COLUMN].reset_index(drop=True),
        pd.Series([pd.NA, 0, 99, 2500], name=COLUMN, dtype="Float64"),
    )
    assert lines["Quantity"].tolist() == [20, 10, 20, 30]
    assert lines["Quantity_kg"].tolist() == [20, 10, 20, 30]
    assert lines["Quantity_sold"].tolist() == [1, 1, 1, 1]
    assert lines["Value_sold"].tolist() == [50, 50, 50, 50]
    columns = list(TIMING.values())
    assert got.loc["reported:1", columns].isna().all()
    expected = pd.DataFrame(
        [[11, 2010, 12, 2, 0], [1, 2011, 0, 1, pd.NA],
         [9, 2010, 99, 2, 90], [11, 2011, 8, 3, 99]],
        columns=columns, dtype="Int64",
    )
    pd.testing.assert_frame_equal(lines[columns].reset_index(drop=True), expected)


def _read(wave, name, **kw):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(countries_root() / COUNTRY / wave / "Data" / name), **kw)


@pytest.fixture(scope="module")
def built():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = ll.Country(COUNTRY).crop_production()
    return df


@pytest.fixture(scope="module")
def dry_source():
    """The raw 3E records, exact repeats dropped, keyed as the served rows are."""
    raw = _read(WAVE, DRY, convert_categoricals=False)
    raw = raw[~raw.duplicated()].copy()
    raw["i"] = raw["hid"].map(lambda x: str(int(x)))
    raw["production_obs"] = "reported:3E:" + raw["as03eq01"].astype(int).astype("string")
    return raw.set_index(["i", "production_obs"])


@pytest.mark.requires_s3
class TestServed:
    def _dry(self, built):
        got = built.xs(WAVE, level="t").reset_index()
        return got[got["plot_id"] == "Farm-level"].set_index(["i", "production_obs"])

    def test_the_source_has_what_the_ruling_describes(self):
        # Native read: the file as R37 (a) described it, before the GH #2161 decode.
        raw = _read(WAVE, DRY, convert_categoricals=False, missing_codes=False)
        raw = raw[~raw.duplicated()]
        area = raw["as03eq08"]
        assert area.notna().all()
        assert int((area == 999).sum()) == 41
        assert int((area == 0).sum()) == 60
        assert int((raw["as03eq06"] > 1).sum()) == 49

    def test_every_dry_row_is_its_record_as_recorded(self, built, dry_source):
        got = self._dry(built)[COLUMN]
        assert set(got.index) == set(dry_source.index)
        want = dry_source["as03eq08"].astype("float64").reindex(got.index)
        np.testing.assert_array_equal(got.astype("float64").to_numpy(), want.to_numpy())

    def test_the_literal_999_is_decoded_and_0_kept(self, built):
        # R37 (a) served the 41 literal 999s as recorded; GH #2161 (maintainer
        # ruling 2026-12-21) decodes them.  The 60 zeros stay.
        got = self._dry(built)[COLUMN]
        assert int((got == 999).sum()) == 0
        assert int(got.isna().sum()) == 41
        assert int((got == 0).sum()) == 60

    def test_never_multiplied_by_the_cycles(self, built, dry_source):
        got = self._dry(built)[COLUMN].astype("float64")
        src = dry_source.reindex(got.index)
        multi = (src["as03eq06"] > 1) & (src["as03eq08"] > 0)
        assert int(multi.sum()) > 0
        assert (got[multi] == src.loc[multi, "as03eq08"].astype("float64")).all()
        assert not (got[multi] == (src.loc[multi, "as03eq08"]
                                   * src.loc[multi, "as03eq06"]).astype("float64")).any()

    def test_na_off_the_dry_season(self, built):
        frame = built.reset_index()
        off = ~((frame["t"] == WAVE) & (frame["plot_id"] == "Farm-level"))
        assert frame.loc[off, COLUMN].isna().all()
        assert frame.loc[off, list(TIMING.values())].isna().all().all()

    def test_timing_matches_every_reported_line(self, built, dry_source):
        # The household and crop alone would conflate eight lines.
        got = self._dry(built)[list(TIMING.values())]
        assert got.index.is_unique and len(got) == 575
        assert set(got.index) == set(dry_source.index)
        expected = dry_source[list(TIMING)].rename(columns=TIMING).astype("Int64")
        pd.testing.assert_frame_equal(got, expected.reindex(got.index), check_exact=True)
        assert got["cycle_count_native"].value_counts().to_dict() == {1: 526, 2: 37, 3: 8, 4: 4}
        gap = got["weeks_to_replant_native"]
        assert (gap.isna() == got["cycle_count_native"].eq(1)).all()
        assert gap.eq(0).sum() == 3 and gap.eq(99).sum() == 1
        weeks = got["weeks_to_harvest_native"]
        assert weeks.eq(0).sum() == 9 and weeks.eq(99).sum() == 1
