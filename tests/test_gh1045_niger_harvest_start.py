"""ECVMA2's own harvest-start month is discrete and cannot invent line support.

Served as ``harvest_start_month`` since GH #1045 ruling R6 (@ligon 2026-12-11);
``harvest_month`` is NA in this wave.
"""
from collections import Counter
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import Country, datetime_parse, local_tools
from lsms_library.paths import countries_root, data_root


WAVE = "2014-15"
BASIS = "NER_2014_ECVMA-II_v02_M_STATA8"
HARVEST = "ECVMA2_AS2E1P2.dta"
SALE = "ECVMA2_AS2E2P2.dta"
KEY = "Niger::crop_production::hh-crop-sale-single-row"


@pytest.mark.parametrize("bad", [None, 4.5], ids=["missing-control", "fractional"])
def test_ecvma2_month_and_sale_support(tmp_path, monkeypatch, request, bad):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "private-data"))
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)

    # (household suffix, field, start, own harvest quantity, own harvest kg).
    # 1: two hollow lines once the invalid month is cleared; sale must be Farm-level.
    # 2: sole valid month support, 3: sole valid quantity support, 4: lone hollow.
    # 5: two genuine harvest lines incl. recorded zero, 6: two out-of-range months.
    cases = [
        (1, 1, bad, 9999, 999999), (1, 2, 0, 9999, 999998),
        (2, 1, 12, 9999, 999999), (2, 2, 0, 9999, 999998),
        (3, 1, bad, 9999, 999999), (3, 2, 0, 8, 16),
        (4, 1, 0, 9999, 999999),
        (5, 1, 1, 9, 18), (5, 2, 12, 0, 0),
        (6, 1, 99, 9999, 999999), (6, 2, 13, 9999, 999999),
        (7, 1, 1, 3, 6),
    ]
    harvest = pd.DataFrame([
        dict(GRAPPE=8765, MENAGE=person, EXTENSION=1, AS02EQ01=field,
             AS02EQ03=1, CULTURE=1, AS02EQ06A=month, AS02EQ06B=9,
             AS02EQ07A=qty, AS02EQ07B=1, AS02EQ07C=kg)
        for person, field, month, qty, kg in cases
    ])
    harvest.to_stata(tmp_path / HARVEST, version=118, write_index=False,
                     value_labels={"CULTURE": {1: "Mil"}, "AS02EQ07B": {1: "Kg"}})
    sale = pd.DataFrame([
        dict(GRAPPE=8765, MENAGE=person, EXTENSION=1, AS02EQ110B=1, AS02EQ12B=1,
             AS02EQ12A=person + 1 if person < 7 else 9999,
             AS02EQ12C=10 * person if person < 7 else 9999,
             AS02EQ13=100 * person if person < 7 else 9999999)
        for person in range(1, 8)
    ])
    sale.to_stata(tmp_path / SALE, version=118, write_index=False,
                  value_labels={"AS02EQ110B": {1: "Mil"}, "AS02EQ12B": {1: "Kg"}})

    traces = []
    stock = local_tools.get_dataframe

    def reader(path, *, convert_categoricals=True, missing_codes=True, **kwargs):
        orig = path
        path = Path(path)
        assert path.parent.name == BASIS
        assert path.parent.parent.name == "Data"
        assert path.name in (HARVEST, SALE)
        traces.append((path.name, convert_categoricals))
        df = stock(tmp_path / path.name, convert_categoricals=convert_categoricals,
                   missing_codes=False, **kwargs)
        if missing_codes:
            from lsms_library.missing_codes import apply_on_read
            df = apply_on_read(df, orig)
        return df

    def refuse(*args, **kwargs):
        pytest.fail("the generated-only fixture tried reading a provider")

    monkeypatch.setattr(local_tools, "get_dataframe", reader)
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", refuse)
    country = Country("Niger", preload_panel_ids=False)
    wave_dir = countries_root() / "Niger" / WAVE / "_"
    monkeypatch.chdir(wave_dir)
    monkeypatch.syspath_prepend(str(wave_dir.parent.parent / "_"))
    # The Wave script imports the country module by its unqualified name.
    monkeypatch.setitem(sys.modules, "niger", sys.modules.get("niger"))
    sys.modules.pop("niger")
    with pytest.warns(datetime_parse.DatetimeParseWarning):
        result = runpy.run_path(str(wave_dir / "crop_production.py"))["df"]
    output = data_root("Niger") / WAVE / "_" / "crop_production.parquet"
    (report,) = local_tools.read_parquet_datetime_audit(output)
    assert report["column"] == "AS02EQ06A" and report["kind"] == "month"
    assert report["n"] == len(cases) and report["sentinel"] == 0
    assert report["out_of_range"] == (2 if bad is None else 4)
    inputs = country.derivation_inputs(KEY, wave=WAVE)
    assert datetime_parse.datetime_reports("Niger", "crop_production") == [report]
    assert Counter(traces) == Counter({(name, fmt): 2 for name in (HARVEST, SALE)
                                       for fmt in (False, True)})

    def hh(person):
        return f"87650{person:02d}1"

    assert result.index.is_unique
    assert result["harvest_start_month"].dtype == "Float64"
    assert result["harvest_month"].dtype == "Float64"
    assert result["harvest_month"].isna().all()  # the start is never harvest_month (R6)
    copy = result.reset_index()
    month = copy.set_index(["i", "plot_id"])["harvest_start_month"]
    assert month.loc[(hh(2), "1_1")] == 12
    assert month.loc[(hh(5), "1_1")] == 1
    assert month.loc[(hh(5), "2_1")] == 12
    support = copy[(copy["Quantity_sold"] > 0).fillna(False)].set_index("i")
    assert support.index.is_unique
    actual = support["plot_id"].to_dict()
    expected = dict(zip(map(hh, range(1, 7)),
                        ["Farm-level", "1_1", "2_1", "1_1", "Farm-level", "Farm-level"]))
    input_keys = set(inputs.index.get_level_values("i"))
    expected_inputs = {hh(2), hh(3), hh(4)}
    assert (actual, input_keys) == (expected, expected_inputs), (
        f"sale placements {actual}, derivation input keys {sorted(input_keys)}"
    )
    assert pd.isna(month.loc[(hh(1), "1_1")])
    assert pd.isna(month.loc[(hh(3), "1_1")])
    assert pd.isna(month.loc[(hh(3), "2_1")])  # end-month field was populated, but not read
    assert pd.isna(month.loc[(hh(6), "1_1")])  # 99 is not a valid start month/sentinel label
    assert pd.isna(month.loc[(hh(6), "2_1")])
    assert support.loc[hh(3), ["Quantity", "Quantity_kg"]].tolist() == [8, 16]
    assert copy.set_index(["i", "plot_id"]).loc[(hh(5), "2_1"), ["Quantity", "Quantity_kg"]].tolist() == [0, 0]
    assert set(copy.loc[copy["Derivation"].eq(KEY).fillna(False), "i"]) == {hh(2), hh(3), hh(4)}
    assert inputs["AS02EQ13"].sum() == 900
    assert tuple(copy[c].sum() for c in ("Quantity_sold", "Quantity_sold_kg", "Value_sold")) == (27, 210, 2100)
    for person in range(1, 7):
        assert support.loc[hh(person), ["Quantity_sold", "Quantity_sold_kg",
                                        "Value_sold", "Unit_sold"]].tolist() == [
            person + 1, 10 * person, 100 * person, "Kg",
        ]
