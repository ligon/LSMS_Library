"""Mali #1045: own catalog 3409 month value-labels in real 2017 crop build."""
import runpy
from pathlib import Path

import numpy as np
import pandas as pd

import lsms_library
from lsms_library import local_tools


MONTHS = ("harvest_month", "planting_month")
SCRIPT = (Path(lsms_library.__file__).resolve().parent / "countries" / "Mali"
          / "2017-18" / "_" / "crop_production.py")
LABELS = {2: "f", 4: "Avril", 8: "Ao", 12: "d",
          10: "April", 99: "Manquant"}
FIELDS = {"eaci17_s7fp2.dta": "s7fq12b", "eaci17_s11cp1.dta": "s11cq14b"}
#: The harvest state, s7fq13b, in its own list (GH #1436, ruling R39 a).  The script reads
#: its file a second time by code, as the EHCVM waves do, to fold the state.
STATE = "s7fq13b"
STATE_LABELS = {1: "Epis/Panicules", 2: "Décortiqué", 3: "Non-Décortiqué", 4: "Egrener"}
CODED = {"eaci17_s7fp2.dta"}


def _invented_sources(root):
    root.mkdir()
    hh = {"grappe": 1, "exploitation": list(range(1, 8))}
    inputs = {
        "eaci17_s7fp2.dta": pd.DataFrame(
            hh | {"s7fq01": 1, "s7fq02": 1, "s7fq03": "Mil", "s7fq13c": "Kg",
                  "s7fq13a": list(range(21, 28)), "s7fq13d": 1, "s7fq10": "Non",
                  "s7fq12b": [2, 8, 12, 4, 99, np.nan, 10],
                  STATE: [1, 2, 3, 4, np.nan, 2, 1]}),
        "eaci17_s11cp1.dta": pd.DataFrame(
            hh | {"s11cq01": 1, "s11cq02": 1, "s11cq03": "Mil",
                  "s11cq14b": [12, 2, 8, 4, 99, np.nan, 10]}),
        "eaci17_s7gp2.dta": pd.DataFrame(
            {"grappe": [1], "exploitation": 1, "s7gq01": "Mil", "s7gq20": "Oui",
             "s7gq21a": 2, "s7gq21b": "Kg", "s7gq21d": 1, "s7gq22": 20}),
        "eaci17_s11fp1.dta": pd.DataFrame(
            {"grappe": [1], "exploitation": 1, "s11fq01": "Manguier", "s11fq03": "Oui",
             "s11fq10": "3 mois", "s11fq11a": 7, "s11fq11b": "Kg",
             "s11fq14a": 2, "s11fq14b": "Kg", "s11fq15": 30}),
    }
    for name, frame in inputs.items():
        field = FIELDS.get(name)
        labels = {} if field is None else {field: LABELS}
        if name in CODED:
            labels[STATE] = STATE_LABELS
        frame.to_stata(root / name, version=114, write_index=False, value_labels=labels)


def _run_crop(raw, monkeypatch, script=SCRIPT):
    reads, writes = {}, []
    stock_reader = local_tools.get_dataframe

    def read(path, *args, **kwargs):
        # Only bind the four script-declared operands; keep the real Stata decoder.
        fname = Path(path).name
        assert str(path) == f"../Data/{fname}"
        assert fname in (*FIELDS, "eaci17_s7gp2.dta", "eaci17_s11fp1.dta")
        assert not args
        if kwargs:
            # The one coded read: the harvest state's file, by code (GH #1436).
            assert fname in CODED and kwargs == {"convert_categoricals": False}
            assert (fname, "codes") not in reads
            coded = stock_reader(raw / fname, **kwargs)
            reads[(fname, "codes")] = coded[STATE].tolist()
            return coded
        assert fname not in reads
        decoded = stock_reader(raw / fname)
        field = FIELDS.get(fname)
        reads[fname] = [] if field is None else decoded[field].tolist()
        return decoded

    def write(df, filename, **kwargs):
        assert filename == "crop_production.parquet"
        writes.append(df.copy(deep=True))

    def refuse(*args, **kwargs):
        raise AssertionError("declared invented Stata must not acquire sources")

    with monkeypatch.context() as m:
        m.chdir(SCRIPT.parent)
        m.syspath_prepend(str(SCRIPT.parents[2] / "_"))
        m.setattr(local_tools, "get_dataframe", read)
        m.setattr(local_tools, "_ensure_dvc_pulled", refuse)
        m.setattr(local_tools, "to_parquet", write)
        runpy.run_path(str(script))
    assert len(reads) == 4 + len(CODED) and len(writes) == 1
    return reads, writes[0]


def _assert_default_decoded(reads):
    harvest = reads["eaci17_s7fp2.dta"]
    planting = reads["eaci17_s11cp1.dta"]
    assert harvest[:5] == ["f", "Ao", "d", "Avril", "Manquant"]
    assert planting[:5] == ["d", "f", "Ao", "Avril", "Manquant"]
    assert pd.isna(harvest[5]) and pd.isna(planting[5])
    assert harvest[6] == planting[6] == "April"


def _assert_output(result, fixed):
    assert len(result) == 8 and result.index.is_unique
    for column in MONTHS:
        assert result[column].dtype == "Int64"
    tree = result[result["perennial"]]
    assert len(tree) == 1 and tree.iloc[0]["months_harvested"] == 3
    assert tree.iloc[0][list(MONTHS)].isna().all()
    assert tree.iloc[0]["Quantity"] == 21
    field = result[~result["perennial"]].sort_values("Quantity")
    assert field["Quantity"].tolist() == list(range(21, 28))
    tail = [4, None, None, None]
    head = ([2, 8, 12], [12, 2, 8]) if fixed else ([None] * 3, [None] * 3)
    for column, leading in zip(MONTHS, head, strict=True):
        pd.testing.assert_extension_array_equal(
            field[column].array, pd.array(leading + tail, dtype="Int64"))
    assert field.iloc[0]["Quantity_sold"] == 2
    assert field.iloc[0]["Value_sold"] == 20


def test_own_2017_stata_month_aliases_reach_the_stock_crop_build(tmp_path, monkeypatch):
    raw = tmp_path / "invented"
    _invented_sources(raw)
    reads, result = _run_crop(raw, monkeypatch)
    _assert_default_decoded(reads)
    _assert_output(result, fixed=True)
    # The state rides through the same build (GH #1436): its own fold, the answer kept.
    field = result[~result["perennial"]].reset_index().sort_values("Quantity")
    assert field["condition"].tolist() == [
        "unshelled", "shelled", "unshelled", "unknown_condition",
        "unknown_condition", "shelled", "unshelled"]
    assert field["condition_native"].tolist()[:4] == [STATE_LABELS[c] for c in (1, 2, 3, 4)]
    assert pd.isna(field["condition_native"].iloc[4])
