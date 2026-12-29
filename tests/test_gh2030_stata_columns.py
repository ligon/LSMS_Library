"""GH #2030: ``get_dataframe(..., columns=[...])`` reads the requested columns
of a Stata file whose unrequested string column cannot be decoded."""
from __future__ import annotations

import io
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from pandas.io.stata import StataWriterUTF8

from lsms_library import local_tools as lt
from lsms_library.paths import countries_root

GOOD = ["hhid", "days", "n"]


def _dta(path: Path, *, corrupt: bool) -> Path:
    """A version-118 file whose strL ``other`` holds a byte that is not UTF-8."""
    df = pd.DataFrame({"hhid": ["a1", "a2", "a3"], "days": [1.0, 2.5, np.nan],
                       "n": [3, 4, 5], "other": ["fine", "MARKéR", "ok"]})
    StataWriterUTF8(path, df, write_index=False, convert_strl=["other"]).write_file()
    if corrupt:
        raw = path.read_bytes()
        needle = "MARKéR".encode()
        assert raw.count(needle) == 1
        path.write_bytes(raw.replace(needle, b"MARK\xe9XR"))
    return path


@pytest.fixture
def bad(tmp_path):
    return _dta(tmp_path / "bad.dta", corrupt=True)


def test_the_full_read_still_reports_the_decoding_error(bad):
    with pytest.raises(ValueError, match="cannot be decoded"):
        lt.get_dataframe(bad, convert_categoricals=False)


def test_the_requested_columns_are_read(bad):
    df = lt.get_dataframe(bad, convert_categoricals=False, columns=GOOD)
    assert list(df.columns) == GOOD
    assert list(df["hhid"]) == ["a1", "a2", "a3"]
    np.testing.assert_array_equal(df["days"].to_numpy(), [1.0, 2.5, np.nan])
    assert list(df["n"]) == [3, 4, 5]


def test_the_order_is_the_request(bad):
    assert list(lt.get_dataframe(bad, columns=["n", "hhid"]).columns) == ["n", "hhid"]


def test_a_request_for_the_corrupt_column_reports_it(bad):
    with pytest.raises(ValueError, match="cannot be decoded"):
        lt.get_dataframe(bad, columns=["hhid", "other"])


@pytest.mark.parametrize("corrupt", [True, False])
def test_an_absent_column_is_named(tmp_path, corrupt):
    path = _dta(tmp_path / "x.dta", corrupt=corrupt)
    with pytest.raises(KeyError, match=r"not in the file: \['nope'\]"):
        lt.get_dataframe(path, columns=["hhid", "nope"])


@pytest.mark.parametrize("tagged", ["n", "nope"])
def test_projection_reports_the_missing_column_before_reading_its_tags(tmp_path, tagged):
    path = _dta(tmp_path / "good.dta", corrupt=False)
    with pytest.raises(KeyError, match=r"not in the file: \['nope'\]"):
        lt.get_dataframe(path, columns=["n", "nope"],
                         stata_missing_map={tagged: {".d": "unasked"}})


def test_projected_stata_tags_preserve_column_order(tmp_path):
    path = _dta(tmp_path / "good.dta", corrupt=False)
    tags = {"days": {".d": "unasked"}}
    full = lt.get_dataframe(path, stata_missing_map=tags)
    cols = ["n", "days"]
    pd.testing.assert_frame_equal(
        lt.get_dataframe(path, columns=cols, stata_missing_map=tags), full[cols])


def test_a_decodable_file_gives_the_full_reads_columns(tmp_path):
    path = _dta(tmp_path / "good.dta", corrupt=False)
    full = lt.get_dataframe(path)
    pd.testing.assert_frame_equal(lt.get_dataframe(path, columns=GOOD), full[GOOD])


def test_a_stream_reads_like_a_path(bad):
    with open(bad, "rb") as f:
        stream = lt._read_stata_columns(io.BytesIO(f.read()), str(bad), GOOD, False, None)
    pd.testing.assert_frame_equal(stream, lt._read_stata_columns(str(bad), str(bad), GOOD,
                                                                 False, None))


def test_the_missing_code_decode_and_read_audit_still_run(bad, monkeypatch):
    from lsms_library import missing_codes
    seen = []
    monkeypatch.setattr(missing_codes, "apply_on_read",
                        lambda df, fn: seen.append(("decode", list(df.columns))) or df)
    monkeypatch.setattr(lt, "check_read", lambda df, fn: seen.append(("audit", list(df.columns))) or df)
    lt.get_dataframe(bad, columns=GOOD)
    assert seen == [("decode", GOOD), ("audit", GOOD)]


@pytest.mark.parametrize("kw,match", [
    ({"columns": []}, "distinct non-empty"),
    ({"columns": ["n", "n"]}, "distinct non-empty"),
    ({"columns": ["n"], "categories_only": True}, "categories_only"),
    ({"columns": ["n"], "stata_missing_map": {"days": {".d": "x"}}}, "among columns"),
])
def test_bad_arguments_are_refused(bad, kw, match):
    with pytest.raises(ValueError, match=match):
        lt.get_dataframe(bad, **kw)


def test_another_format_is_refused(tmp_path):
    csv = tmp_path / "x.csv"
    pd.DataFrame({"a": [1], "b": [2]}).to_csv(csv, index=False)
    with pytest.raises(ValueError, match="only supported for Stata"):
        lt.get_dataframe(csv, columns=["a"])


# --- the real file the issue names (needs its DVC blob) ---------------------

MALAWI = Path(countries_root()) / "Malawi" / "2016-17" / "Data" / "Cross_Sectional" / "ag_mod_d.dta"
LABOR = ["case_id", "y3_hhid", "gardenid", "plotid", "ag_d42b1", "ag_d42c1",
         "ag_d46a1", "ag_d46b1", "ag_d50a", "ag_d50b", "ag_d50c"]


@pytest.fixture(scope="module")
def malawi_blob():
    try:
        lt._ensure_dvc_pulled(str(MALAWI))
    except Exception as exc:  # no credentials, offline: the source is not here
        pytest.skip(f"Malawi ag_mod_d.dta unavailable: {exc}")
    blob = lt._dvc_cache_path(str(MALAWI))
    if blob is None or not Path(blob).is_file():
        pytest.skip("Malawi ag_mod_d.dta blob not in L1")
    return blob


def test_malawi_matches_the_country_reader(malawi_blob):
    sys.path.insert(0, str(MALAWI.parents[3] / "_"))  # countries/Malawi/_
    try:
        import malawi
    finally:
        sys.path.pop(0)
    want = malawi.read_module_d_columns(MALAWI, LABOR)
    # The country helper skips a requested column the file lacks and
    # returns file order; get_dataframe(columns=) refuses an absent column,
    # naming it.  Of LABOR, the cross-sectional file lacks one.
    cols = list(want.columns)
    absent = [c for c in LABOR if c not in cols]
    assert set(cols) <= set(LABOR) and len(absent) == 1, absent
    got = lt.get_dataframe(MALAWI, convert_categoricals=False, columns=cols)
    pd.testing.assert_frame_equal(got.reset_index(drop=True), want.reset_index(drop=True))
    with pytest.raises(KeyError, match=re.escape(str(absent))):
        lt.get_dataframe(MALAWI, convert_categoricals=False, columns=LABOR)


def test_malawi_full_read_and_free_text_still_fail(malawi_blob):
    with pytest.raises(ValueError, match="cannot be decoded"):
        lt.get_dataframe(MALAWI, convert_categoricals=False)
    with pytest.raises(ValueError, match="cannot be decoded"):
        lt.get_dataframe(MALAWI, convert_categoricals=False, columns=["case_id", "ag_d55_2oth"])


def test_a_column_name_is_not_a_sequence_of_one_letter_names(tmp_path):
    path = tmp_path / "ambiguous.dta"
    frame = pd.DataFrame({"id": [22], "i": [2], "d": [6]})
    frame.to_stata(path, write_index=False)
    with pytest.raises(ValueError, match="columns"):
        lt.get_dataframe(path, columns="id")
    assert lt.get_dataframe(path, columns=("id",)).to_dict("list") == {"id": [22]}


def test_interrupted_projection_cleans_its_temporary_stata_copy(tmp_path, monkeypatch):
    class BrokenStream(io.BytesIO):
        def read(self, *args):
            raise OSError("simulated interruption")

    monkeypatch.setattr(lt.tempfile, "tempdir", str(tmp_path))
    with pytest.raises(OSError, match="simulated interruption"):
        lt._read_stata_columns(BrokenStream(), "survey.dta", ["n"], False, None)
    assert list(tmp_path.iterdir()) == []
