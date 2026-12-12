"""Niger 2014-15: the harvest START is ``harvest_start_month`` (GH #1045, ruling R6).

ECVMA2 question 2E.6a, ``AS02EQ06A``, asks "En quel mois avez-vous commencé la
récolte de [NOM PRODUIT]?" (Stata label 'Mois de début de la récolte'; 00 = no
harvest or not yet begun).  It was served as ``harvest_month`` until ruling R6
(@ligon 2026-12-11, "R6 yes", for consistency with Nigeria's A5).  It is the
canonical optional ``harvest_start_month`` now, in Niger's native ``Float64``
month code, and ``harvest_month`` is NA in 2014-15 as in every other Niger
wave: the end month ``AS02EQ06B`` (2E.6b) is not read.  Pinned here:

1. the config (data-free): Niger's scheme declares both months optional floats;
2. the wiring (data-free): the wave script and the registry ``inputs`` reader
   name the start month ``harvest_start_month``, never ``harvest_month``, and
   ``_finish_crop_production`` carries both, start first, ``Float64``;
3. the identification (data-gated): the Stata labels of the 2E.6 pair;
4. the built 2014-15 table (data-gated; builds the wave if it is not warm):
   the moved count, native and served, and ``harvest_month`` all NA.
"""
from __future__ import annotations

import ast
import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

NIGER = countries_root() / "Niger"
TABLE = "crop_production"
WAVE = "2014-15"
HARVEST = "Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E1P2.dta"

#: Non-null ``harvest_start_month`` in 2014-15: exactly the rows that served
#: ``harvest_month`` before R6 (cold build of d6fff5eee, pool run
#: ne6-base-build-1, compared row for row).  NATIVE is the wave parquet
#: (``Float64``, 8,799 of 10,026 rows), SERVED the public frame (text).  The
#: source holds 8,799 codes 1-12 and 729 ``00``s on its 9,528 lines.
NATIVE_HARVEST_START = 8799
SERVED_HARVEST_START = 8799


@pytest.fixture(scope="module")
def niger():
    spec = importlib.util.spec_from_file_location("niger_1045_r6", NIGER / "_" / "niger.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --------------------------------------------------------------------------
# 1. config (data-free)
# --------------------------------------------------------------------------

def test_scheme_declares_both_months_optional_floats():
    scheme = load_yaml(NIGER / "_" / "data_scheme.yml")["Data Scheme"][TABLE]
    for col in ("harvest_start_month", "harvest_month"):
        assert scheme[col] == {"type": "float", "optional": True}, (col, scheme[col])
    assert "planting_month" not in scheme


def test_canonical_schema_declares_the_text_carrier():
    canon = load_yaml(countries_root().parent / "data_info.yml")["Columns"][TABLE]
    assert canon["harvest_start_month"]["type"] == "str"
    assert canon["harvest_start_month"]["optional"] is True


# --------------------------------------------------------------------------
# 2. wiring (data-free)
# --------------------------------------------------------------------------

def test_wave_script_serves_the_start_month_as_harvest_start_month():
    src = (NIGER / WAVE / "_" / "crop_production.py").read_text()
    keys = set()
    for node in ast.walk(ast.parse(src)):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "DataFrame" and node.args
                and isinstance(node.args[0], ast.Dict)):
            keys |= {k.value for k in node.args[0].keys if isinstance(k, ast.Constant)}
    assert "harvest_start_month" in keys
    assert "harvest_month" not in keys
    # The parse receipt still names the SOURCE variable, which did not move.
    assert "column='AS02EQ06A'" in src


def test_registry_inputs_reader_names_the_same_column(niger):
    spec = niger._HH_SALE_SOURCE[WAVE]
    assert spec["harvest_start_month"] == "AS02EQ06A"
    assert "harvest_month" not in spec
    assert all("harvest_start_month" not in s and "harvest_month" not in s
               for w, s in niger._HH_SALE_SOURCE.items() if w != WAVE)


def test_a_start_month_alone_is_a_served_line(niger):
    df = pd.DataFrame({"i": ["a", "a", "b", "b"], "crop": ["Mil"] * 4,
                       "Quantity": [np.nan, np.nan, 5.0, np.nan],
                       "harvest_start_month": [10.0, np.nan, np.nan, np.nan]})
    assert niger.served_harvest_lines(df).tolist() == [True, False, True, False]


def test_finish_carries_both_months_start_first(niger):
    raw = pd.DataFrame({"i": ["a", "b"], "plot_id": ["1_1", "1_2"], "crop": ["Mil", "Mil"],
                        "u": ["Kg", "Kg"], "Quantity": [5.0, 3.0],
                        "Quantity_sold": [np.nan, np.nan], "Value_sold": [np.nan, np.nan],
                        "harvest_start_month": pd.array([10, pd.NA], dtype="Int64")})
    out = niger._finish_crop_production(raw.copy(), WAVE)
    cols = list(out.columns)
    assert cols.index("harvest_start_month") + 1 == cols.index("harvest_month")
    assert out["harvest_start_month"].dtype == "Float64"
    assert out["harvest_start_month"].tolist()[0] == 10.0
    assert pd.isna(out["harvest_start_month"].iloc[1])
    assert out["harvest_month"].dtype == "Float64"
    assert out["harvest_month"].isna().all()
    # A wave with no month at all carries both, all NA.
    other = niger._finish_crop_production(raw.drop(columns="harvest_start_month"), "2018-19")
    for col in ("harvest_start_month", "harvest_month"):
        assert other[col].dtype == "Float64" and other[col].isna().all(), col


# --------------------------------------------------------------------------
# 3. identification (data-gated)
# --------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_the_pair_is_start_then_end():
    pyreadstat = pytest.importorskip("pyreadstat")
    from lsms_library.data_access import get_data_file
    path = get_data_file(str(NIGER / WAVE / HARVEST))
    assert path is not None, f"raw Niger harvest file unavailable: {WAVE}/{HARVEST}"
    _, meta = pyreadstat.read_dta(str(path), metadataonly=True)
    labels = dict(zip(meta.column_names, meta.column_labels))
    assert labels["AS02EQ06A"] == "Mois de début de la récolte"
    assert labels["AS02EQ06B"] == "Mois de fin de la récolte"


# --------------------------------------------------------------------------
# 4. the built table (data-gated; builds 2014-15 if it is not warm)
# --------------------------------------------------------------------------

@pytest.fixture(scope="module")
def served():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Niger").crop_production(waves=[WAVE])


@pytest.mark.requires_s3
def test_served_moved_count(served):
    t = np.asarray(served.index.get_level_values("t"))
    assert set(t) == {WAVE}
    assert int(served["harvest_start_month"].notna().sum()) == SERVED_HARVEST_START
    assert str(served["harvest_start_month"].dtype) == "string"
    assert set(served["harvest_start_month"].dropna()) <= {f"{m}.0" for m in range(1, 13)}
    assert served["harvest_month"].isna().all()


@pytest.mark.requires_s3
def test_native_moved_count(served):
    from lsms_library.paths import data_root
    path = data_root("Niger") / WAVE / "_" / f"{TABLE}.parquet"
    if not path.exists():
        pytest.skip(f"no 2014-15 wave parquet at {path} (served from the country cache)")
    native = pd.read_parquet(path)
    assert int(native["harvest_start_month"].notna().sum()) == NATIVE_HARVEST_START
    assert native["harvest_start_month"].dtype == "Float64"
    assert native["harvest_month"].isna().all()
