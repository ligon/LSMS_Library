"""GH #2012 / #2083: ``to_parquet`` stores an object column of bools (with
nulls) as ``boolean`` and one of numbers as ``Int64`` / ``float64``, and keeps
text that spells booleans or numbers as text."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library.local_tools import get_dataframe, to_parquet


def _roundtrip(df, tmp_path, name="x.parquet"):
    path = tmp_path / name
    to_parquet(df.copy(), path, absolute_path=True)
    return get_dataframe(path)


def test_the_issue_example(tmp_path):
    x = pd.DataFrame({"flag": pd.Series([True, False, None], dtype=object),
                      "typed": pd.Series([True, False, None], dtype="boolean")})
    y = _roundtrip(x, tmp_path)
    assert str(y["flag"].dtype) == "boolean" == str(y["typed"].dtype)
    assert y.eq(False).sum().to_dict() == {"flag": 1, "typed": 1}
    assert y["flag"].isna().tolist() == [False, False, True]


def test_numpy_bools_and_pd_na(tmp_path):
    x = pd.DataFrame({"f": pd.Series([np.bool_(True), False, pd.NA, np.nan], dtype=object)})
    y = _roundtrip(x, tmp_path)
    assert str(y["f"].dtype) == "boolean"
    assert y["f"].tolist()[:2] == [True, False] and y["f"].isna().sum() == 2


@pytest.mark.parametrize("values", [
    ["True", "False", None],          # the words are text, not flags
    ["None", "False", None],          # the #645 labels
    [True, "False", None],            # genuinely mixed
    [True, 1, None],                  # a bool beside a number is mixed
    ["1", "2.5", None],               # numbers written as text stay text
    [1, "2", None],                   # a number beside text is mixed
    [2**53 + 1, 0.5, None],           # float64 cannot hold the int exactly
    [2**70, 1, None],                 # past int64
])
def test_text_and_mixed_columns_stay_text(tmp_path, values):
    y = _roundtrip(pd.DataFrame({"c": pd.Series(values, dtype=object)}), tmp_path)
    assert pd.api.types.is_string_dtype(y["c"]) and not pd.api.types.is_bool_dtype(y["c"])
    assert y["c"].tolist()[:2] == [str(v) for v in values[:2]]
    assert y["c"].isna().tolist() == [False, False, True]


@pytest.mark.parametrize("scalar,large", [
    (int, 2**53 + 1), (np.int64, 2**53 + 1), (np.uint64, 2**53 + 1),
    (np.int64, 2**63 - 1), (np.int64, -(2**53 + 1)), (np.uint64, 2**64 - 1),
])
def test_adjacent_integers_next_to_a_float_keep_their_digits(tmp_path, scalar, large):
    other = large - 1 if large > 0 else large + 1
    values = [scalar(large), scalar(other), 0.5, pd.NA]
    y = _roundtrip(pd.DataFrame({"x": pd.Series(values, dtype=object)}), tmp_path)
    assert y.x.tolist() == [str(large), str(other), "0.5", pd.NA]
    assert y.x.nunique() == 3


def test_exact_large_integer_next_to_a_float_can_be_stored_as_a_number(tmp_path):
    values = [np.uint64(2**54), np.int64(-2**53), 0.5, None]
    y = _roundtrip(pd.DataFrame({"x": pd.Series(values, dtype=object)}), tmp_path)
    assert y.x.dtype == np.dtype("float64")
    assert y.x.tolist()[:3] == [2**54, -2**53, 0.5] and pd.isna(y.x[3])


def test_an_all_null_column_is_unchanged(tmp_path):
    y = _roundtrip(pd.DataFrame({"c": pd.Series([None, None], dtype=object)}), tmp_path)
    assert pd.api.types.is_string_dtype(y["c"]) and y["c"].isna().all()


def test_an_object_bool_index_level_stays_text(tmp_path):
    # Only a level with a null reaches the writer as object: reset_index
    # turns an all-bool object level into numpy bool.
    x = pd.DataFrame({"v": [1.0, 2.0, 3.0]},
                     index=pd.Index([True, False, None], dtype=object, name="k"))
    assert x.reset_index()["k"].dtype == object
    y = _roundtrip(x, tmp_path)
    assert pd.api.types.is_string_dtype(y.index.dtype)
    assert list(y.index[:2]) == ["True", "False"] and pd.isna(y.index[2])


def test_numbers_with_nulls_read_back_as_numbers(tmp_path):
    # GH #2083: Mali's EHCVM GPS after the #1983 decode (floats and nulls in
    # an object column) used to read back as text from the cache.
    x = pd.DataFrame({
        "lat": pd.Series([14.66235019, None, -12.5, pd.NA], dtype=object),
        "age": pd.Series([47, None, np.int64(3), np.nan], dtype=object),
        "mix": pd.Series([1, 2.5, None, np.float32(0.25)], dtype=object),
    })
    y = _roundtrip(x, tmp_path)
    assert {c: str(t) for c, t in y.dtypes.items()} == {
        "lat": "float64", "age": "Int64", "mix": "float64"}
    assert y["lat"].tolist()[0] == 14.66235019 and y["lat"].isna().sum() == 2
    assert y["age"].tolist() == [47, pd.NA, 3, pd.NA]
    assert y["mix"].tolist()[:2] == [1.0, 2.5] and y["mix"].tolist()[3] == 0.25
    # Each value equals the number it was written as, which is what an
    # uncached read serves.
    assert (y["lat"].dropna().to_numpy() == [14.66235019, -12.5]).all()


def test_an_object_number_index_level_stays_text(tmp_path):
    # pd.NA keeps the level object through reset_index (None would make it
    # float64 before the writer sees it), so this is the one an index cast
    # would reach.
    x = pd.DataFrame({"v": [1.0, 2.0, 3.0]},
                     index=pd.Index([101, 102, pd.NA], dtype=object, name="cluster"))
    assert x.reset_index()["cluster"].dtype == object
    y = _roundtrip(x, tmp_path)
    assert pd.api.types.is_string_dtype(y.index.dtype)
    assert list(y.index[:2]) == ["101", "102"] and pd.isna(y.index[2])


def test_missing_sentinels_do_not_turn_flags_and_numbers_into_text(tmp_path):
    x = pd.DataFrame({
        "flag": pd.Series([True, False, pd.NaT, None], dtype=object),
        "int": pd.Series([np.int64(1), 2, pd.NaT, pd.NA], dtype=object),
        "real": pd.Series([1.5, 2, pd.NaT, np.nan], dtype=object),
    })
    y = _roundtrip(x, tmp_path)
    assert y.dtypes.astype(str).tolist() == ["boolean", "Int64", "float64"]
    pd.testing.assert_frame_equal(y.isna(), x.isna())
    assert y.iloc[0].tolist() == [True, 1, 1.5]
