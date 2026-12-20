"""GH #2012: ``to_parquet`` stores an object column of bools (with nulls) as
``boolean``, and keeps text that spells booleans as text."""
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
])
def test_text_and_mixed_columns_stay_text(tmp_path, values):
    y = _roundtrip(pd.DataFrame({"c": pd.Series(values, dtype=object)}), tmp_path)
    assert pd.api.types.is_string_dtype(y["c"]) and not pd.api.types.is_bool_dtype(y["c"])
    assert y["c"].tolist()[:2] == [str(v) for v in values[:2]]
    assert y["c"].isna().tolist() == [False, False, True]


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
