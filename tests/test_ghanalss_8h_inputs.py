"""GH #1141. The 8H input grain is one screened source record per item."""

from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll


KEY = "GhanaLSS::food_acquired::8h-farmgate"
# Invented codes for the two labelled gates deliberately make 1 mean "no".
CASES = [
    ("1998-99", "SEC8H.DTA", "1203", "s8hq10", [0, 4, 5]),
    ("2005-06", "partb/sec8h.dta", "1203", "s8hq14", [1, 4, 5]),
    ("2012-13", "PARTB/sec8h.dta", "12/03", "s8hq10", [1, 4, 5]),
    ("2016-17", "g7sec8h.dta", "12/03", "s8hq{v}p", [0, 2, 3, 4, 5]),
]


@pytest.mark.parametrize("wave,source,household,price,positions", CASES,
                         ids=[case[0] for case in CASES])
@pytest.mark.parametrize("all_no", [False, True])
def test_inputs_follow_the_item_gate_before_the_visit_melt(
    monkeypatch, wave, source, household, price, positions, all_no
):
    country = ll.Country("GhanaLSS")
    reader = country.derivations()[KEY].resolve("inputs")
    labelled = wave in ("2005-06", "2012-13")
    yes, no = (7, 1) if labelled else (1, 2)
    codes = [1, 7 if labelled else 2, None, 9, yes, yes]
    if all_no:
        codes = [no] * len(codes)
        positions = []

    # One household, several items. The first visit includes a reported zero,
    # a blank screener with answers, a price alone and a quantity alone.
    q = "s8hq3q" if wave == "2016-17" else "s8hq3"
    raw = pd.DataFrame({
        "clust": 12, "nh": 3, "hhid": 1203, "hid": "12/03",
        "homagrcd" if wave == "1998-99" else "foodcd": range(6),
        "s8hq1": pd.array(codes, dtype="Int64"),
        "s8hq2": [3, 1, 2, 8, 4, 6],
        q: [0, 3, 4, 5, None, 7],
        price.format(v=3): [10, 11, 12, 13, 14, None],
    }, index=[8, 3, 1, 7, 4, 9])
    before = raw.copy()

    def read(path, *, convert_categoricals, columns=None):
        assert Path(path) == country.file_path / wave / "Data" / source
        frame = raw.copy()
        if convert_categoricals and labelled:
            frame["s8hq1"] = pd.Categorical(raw["s8hq1"].map({1: "no", 7: "yes", 9: "Yes"}))
        return frame if columns is None else frame[columns]

    monkeypatch.setitem(reader.__globals__, "get_dataframe", read)
    # Only the first two rounds form a panel. Keep this test entirely offline.
    monkeypatch.setattr(ll.Country, "updated_ids", property(lambda self: None))
    actual = country.derivation_inputs(KEY, wave=wave)
    keep = [c for c in raw if c.startswith("s8hq") or c == "homagrcd"]
    expected = before.iloc[positions][keep].copy()
    expected.index = pd.MultiIndex.from_arrays(
        [[wave] * len(expected), [household] * len(expected)], names=["t", "i"])
    pd.testing.assert_frame_equal(actual, expected, check_index_type=False)
    assert actual.attrs["price_variable"] == price
    pd.testing.assert_frame_equal(raw, before)


def test_stata_label_selects_the_row_but_raw_codes_are_returned(monkeypatch, tmp_path):
    from lsms_library.local_tools import get_dataframe

    fixture = tmp_path / "invented.dta"
    pd.DataFrame({
        "hid": ["51/01", "51/02", "51/03"],
        "s8hq1": [1, 7, 9], "s8hq8": [12, 0, 8], "s8hq9": [3, 4, 5],
    }).to_stata(fixture, write_index=False, version=118, value_labels={
        "s8hq1": {1: "no", 7: "yes", 9: "Yes"}, "s8hq9": {4: "kilogram"},
    })
    reader = ll.Country("GhanaLSS").derivations()[KEY].resolve("inputs")
    monkeypatch.setitem(reader.__globals__, "get_dataframe",
                        lambda path, **kw: get_dataframe(fixture, **kw))
    actual = reader("2012-13")
    assert actual.index.tolist() == [("2012-13", "51/02")]
    assert actual.to_dict("list") == {"s8hq1": [7], "s8hq8": [0], "s8hq9": [4]}


def test_inputs_refuse_misaligned_screener(monkeypatch):
    reader = ll.Country("GhanaLSS").derivations()[KEY].resolve("inputs")

    def read(path, *, convert_categoricals, columns=None):
        if convert_categoricals:
            return pd.DataFrame({"s8hq1": ["yes", "no"]}, index=[1, 0])
        return pd.DataFrame({"hid": ["12/01", "12/02"], "s8hq1": [2, 1]})

    monkeypatch.setitem(reader.__globals__, "get_dataframe", read)
    with pytest.raises(ValueError, match="s8hq1"):
        reader("2012-13")


def test_inputs_refuse_glss3_before_reading(monkeypatch):
    reader = ll.Country("GhanaLSS").derivations()[KEY].resolve("inputs")
    monkeypatch.setitem(reader.__globals__, "get_dataframe", lambda *a, **kw: pytest.fail("read"))
    with pytest.raises(ValueError, match="1991-92"):
        reader("1991-92")
