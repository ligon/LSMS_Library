"""GH #2782. Côte d'Ivoire 16B on invented grids through the wave script."""
from importlib import import_module
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import country, local_tools
from lsms_library.countries.CotedIvoire._ import cotedivoire
from lsms_library.paths import countries_root
from tests.s16b_oracle import invented_s16b

COUNTRY, WAVE = "CotedIvoire", "2021-22"
FLAG = "Input_code_compromised"
DIRECTORY = countries_root() / COUNTRY / WAVE / "_"


def _grid(cluster, household, codes):
    return pd.DataFrame({"grappe": cluster, "menage": household, "s16bq01": codes})


def _numbers(reverse):
    # One damaged household has a repeated applied key and a singleton.
    # Another has a singleton only. A complete control shares each half-key.
    grids = [_grid(1, 1, [1, 1] + [2] * 22),
             _grid(2, 2, [1, 2] * 12),
             _grid(1, 2, list(range(1, 25))),
             _grid(2, 1, [1, 2] * 11)]
    frame = pd.concat(grids, ignore_index=True)
    frame["s16bq02"] = 0
    frame.loc[[0, 1, 2, 24, 48, 72], "s16bq02"] = 1
    frame["s16bq03a"] = 3.0
    frame["s16bq03b"] = 1
    frame["s16bq05"] = frame["s16bq08"] = 2
    # A gift and a purchase tie before attachment of the payment.
    frame.loc[0, ["s16bq05", "s16bq07a", "s16bq07b"]] = [1, 3, 1]
    frame.loc[1, ["s16bq08", "s16bq09a", "s16bq09b", "s16bq09c"]] = [1, 3, 1, 84]
    return frame.iloc[::-1] if reverse else frame


def _build(monkeypatch, frame):
    labelled = frame.copy()
    labelled["s16bq01"] = frame["s16bq01"].map({1: "Semences de riz", 2: "Semences de maïs"})
    for field in ("s16bq03b", "s16bq07b", "s16bq09b"):
        labelled[field] = frame[field].map({1: "Kilogramme"})
    for field in ("s16bq05", "s16bq08"):
        labelled[field] = frame[field].map({1: "Oui", 2: "Non"})

    def read(path, convert_categoricals):
        assert path == "../Data/s16b_me_civ2021.dta"
        return (labelled if convert_categoricals else frame).copy()

    written = []
    mapping = import_module("lsms_library.countries.CotedIvoire.2021-22._.mapping")
    monkeypatch.setitem(sys.modules, "mapping", mapping)
    monkeypatch.setitem(sys.modules, "cotedivoire", cotedivoire)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.chdir(DIRECTORY)
    invented_s16b(monkeypatch, COUNTRY, WAVE)
    monkeypatch.setattr(cotedivoire, "SACK_PRICE_PAYMENTS", {})
    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", lambda df, path: written.append(df.copy()))
    runpy.run_path(str(DIRECTORY / "plot_inputs.py"))
    result, = written
    return result


@pytest.mark.parametrize("reverse", [False, True])
def test_payment_preserves_the_first_tied_row_in_either_order(monkeypatch, reverse):
    result = _build(monkeypatch, _numbers(reverse))
    levels = list(result.index.names)
    before = result.drop(columns=FLAG)
    # Every old cell, including missing payment on a losing row, is preserved.
    expected = country.most_complete_row(before, levels, exclude=["Value_purchased"])
    assert len(result) == 6 and len(expected) == 5
    for data in (before, result):
        report = country._audit_index_collapse(data, levels)
        assert (report["dropped"], report["destroyed"], report["conflicting_groups"]) == (1, 1, 1)
    with pytest.warns(country.GrainCollapseWarning):
        served = country._normalize_dataframe_index(
            result, {"index": "(t, i, input, crop, u)"}, WAVE, "plot_inputs", COUNTRY)
    pd.testing.assert_frame_equal(served.drop(columns=FLAG), expected)
    assert served["Received_as_gift"].sum() == int(not reverse)
    assert served["Purchased"].sum() == int(reverse)
    assert result["Value_purchased"].dropna().tolist() == ([84] if reverse else [])
    assert served["Value_purchased"].dropna().tolist() == ([84] if reverse else [])
    assert str(served[FLAG].dtype) == "boolean"
    assert int(served[FLAG].sum()) == 3
    assert int(served[FLAG].isna().sum()) == 1
    by_id = served[FLAG].groupby(level="i")
    assert (by_id.nunique(dropna=False) == 1).all()
    # The second damaged household has no repeated applied key.
    assert sorted(by_id.size().loc[by_id.first().fillna(False)]) == [1, 2]
    expected_flags = pd.array([True, True, True, True, False, pd.NA], dtype="boolean")
    pd.testing.assert_extension_array_equal(
        result[FLAG].array, expected_flags[::-1] if reverse else expected_flags)


@pytest.mark.parametrize("cluster,household,codes", [
    (1, 1, [1, 2] * 11),                   # too few positions
    (1, 1, [1, 2] * 12 + [None]),          # 24 nonblanks but an extra line
    (1, 1, [1, 2] * 11 + [1, None]),       # only 23 filled positions
    (1, 1, [1] * 24),                      # other low-diversity grids
    (1, 1, [1, 2, 3] * 8),
    (1, 1, [1, 99] * 12),                  # unknown code
    (1, 1, list(range(1, 24)) + [99]),     # same in a distinct grid
    (None, 1, [1, 2] * 12),                # incomplete household identities
    (1, None, list(range(1, 25))),
])
def test_unrecognized_grid_has_no_verdict(monkeypatch, cluster, household, codes):
    rows = _numbers(False).iloc[:len(codes)].copy()
    rows["grappe"], rows["menage"], rows["s16bq01"] = cluster, household, codes
    rows.loc[rows.index[1:], "s16bq02"] = 0
    result = _build(monkeypatch, rows)
    assert len(result) == 1
    assert result[FLAG].isna().all()
