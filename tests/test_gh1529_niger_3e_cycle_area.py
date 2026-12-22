"""Niger 2011-12: section 3E's ``as03eq08`` served as recorded -- GH #1529.

Ruling @ligon 2026-12-11 (R37 (a)): serve 3E.8 ``as03eq08`` as a raw column on the
section-3E (``plot_id = 'Farm-level'``) rows of ``crop_production``, keep its literal
999 (and 0) and say so, and never multiply it by the cycle count ``as03eq06``.  The
column is ``cycle_area_native``: a decode, not a registered derivation, because
nothing is computed and the name claims no window or unit.

Two tiers: config and synthetic (no microdata), and ``TestServed``, whose oracle reads
the source through ``get_dataframe`` and imports nothing from ``Niger/_/``.
"""
from __future__ import annotations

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
DRY = "NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta"


@pytest.fixture(scope="module")
def niger():
    """``Niger/_/niger.py``, imported as the wave scripts do; no data at import."""
    import sys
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
    raw["production_obs"] = "reported:3E:" + raw["as03eq01"].astype(int).astype(str)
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
