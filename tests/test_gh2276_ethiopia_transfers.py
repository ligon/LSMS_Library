"""Ethiopia household gifts, with totals and splits kept separate."""
import pandas as pd
import pytest

from lsms_library import Country, Feature
from lsms_library.derivations import derivation_records, resolve_callable


KEY = "Ethiopia::private_transfers::gate-zero"
AMOUNTS = ["Cash", "Food", "NonFood"]
PARTS = ["AmountRural", "AmountUrban", "AmountAbroad"]
COUNTS = {  # households with a section, Yes, No, blank, different complete split
    "2011-12": (3969, 955, 10952, 0, 19),
    "2013-14": (5262, 1651, 14135, 0, 74),
    "2015-16": (4954, 1294, 13568, 0, 1),
    "2018-19": (6770, 1432, 18710, 168, 0),
    "2021-22": (4959, 1459, 13355, 63, 2),
}


def test_negative_answer_separates_routing_observation_and_choice():
    record = derivation_records("Ethiopia")[KEY]
    bases = {item["basis"] for item in record["assumptions"]}
    assert bases == {"questionnaire", "derived-from-data", "modelling-choice"}


def _run(frame):
    record = derivation_records("Ethiopia")[KEY]
    assert set(record.waves) == set(COUNTS)
    assert set(record.columns) == set(AMOUNTS)
    return resolve_callable(record.function)(frame)


def _section():
    # Includes a separate institutional source after the three individual gifts.
    frame = pd.DataFrame({
        "item": [101, 102, 103, 104],
        "gate": [1, 2, None, 1],
        "total": [20, None, None, 300],
        "AmountRural": [10, 0, None, 300],
        "AmountUrban": [5, None, None, 0],
        "AmountAbroad": [4, None, None, 0],
    })
    return frame.assign(i="home", t="2013-14").set_index(["i", "t"])


def test_retain_partial_zero_and_do_not_balance_the_total():
    frame = _run(_section()).droplevel(["t", "i"])
    assert frame.index.tolist() == [("cash", "101"), ("food", "102"), ("nonfood", "103")]
    cash, food, other = (frame.iloc[n] for n in range(3))
    assert cash.Cash == 20 and cash[PARTS].tolist() == [10, 5, 4]
    assert cash.SplitStatus == "differs" and cash.Response == "reported"
    assert not food.Received and food.Response == "gate-no" and food.Derivation == KEY
    assert food.Food == food.AmountRural == 0 and food.SplitStatus == "partial"
    assert food[["Cash", "NonFood", "AmountUrban", "AmountAbroad"]].isna().all()
    assert other.Response == "blank"
    assert other[AMOUNTS + PARTS + ["Derivation", "Received", "SplitStatus"]].isna().all()
    assert frame.AmountPeriod.eq("12 months").all()


def test_no_filling_from_parts_or_overwriting_explicit_amounts():
    source = _section()
    source["gate"] = [1, 2, 1, 1]
    source["total"] = [0, None, None, 300]
    source["AmountRural"] = [10, 5, 7, 300]
    got = _run(source)
    assert got.Derivation.isna().all()
    assert got.Response.tolist() == ["contradicts-gate", "contradicts-gate", "gate-yes-blank"]
    assert got.iloc[0].Cash == 0 and got.iloc[0].SplitStatus == "differs"
    assert got.iloc[1:].AmountRural.tolist() == [5, 7]
    assert got.iloc[1:][AMOUNTS].isna().all().all()
    source["total"] = [19, 12, None, 300]
    got = _run(source)
    assert got.iloc[0].SplitStatus == "agrees"
    assert got.iloc[1].Food == 12 and got.iloc[1].Response == "contradicts-gate"


@pytest.mark.parametrize("fault,why", [
    ("lost", "one of each"), ("duplicate", "one of each"), ("gate", "receipt code"),
    ("id", "identifier"), ("field", "incomplete"), ("waves", "one household wave"),
])
def test_a_damaged_section_is_not_an_implicit_no(fault, why):
    f = _section().reset_index()
    if fault == "lost":
        f = f.drop(1)
    elif fault == "duplicate":
        f = pd.concat([f, f.iloc[[1]]])
    elif fault == "gate":
        f.loc[1, "gate"] = 9
    elif fault == "id":
        f.loc[1, "i"] = "  "
    elif fault == "waves":
        f.loc[1, "t"] = "2015-16"
    else:
        f = f.drop(columns="AmountUrban")
    from lsms_library.countries.Ethiopia._ import ethiopia_transfers as tr
    with pytest.raises(tr.TransferError, match=why):
        tr.private_transfers(f.set_index(["t", "i"]))


def _comparable(frame):
    keys = ["t", "i", "asked", "transfer_obs"]
    extra = [k for k in frame.index.names if k not in keys]
    if extra:
        frame = frame.droplevel(extra)
    return frame.reorder_levels(keys).sort_index()


@pytest.mark.requires_s3
def test_all_household_questions_and_original_no_answers():
    c = Country("Ethiopia")
    native = c.private_transfers(currency="index")
    assert len(native) == 77742 and native.index.is_unique
    assert native.index.get_level_values("v").notna().all()
    assert set(native.index.get_level_values("currency")) == {"ETB"}
    assert native.attrs["derivations"]["Ethiopia"][KEY]["rows"] == 70720
    assert native.Response.eq("contradicts-gate").sum() == 6
    assert native.SplitStatus.eq("partial").sum() == 2
    assert native.SplitStatus.eq("absent").sum() == 56
    assert native[AMOUNTS].notna().sum(axis=1).eq(native.Received.notna().astype(int)).all()
    marked = _comparable(native[native.Derivation.notna()])
    inputs = c.derivation_inputs(KEY).sort_index()
    assert inputs.index.equals(marked.index)
    assert marked.Derivation.eq(KEY).all() and marked.Received.eq(False).all()
    assert marked[AMOUNTS].sum(axis=1, min_count=1).eq(0).all()
    lone = marked[marked.SplitStatus.eq("partial")]
    assert len(lone) == 1 and lone.iloc[0].Food == 0
    assert lone.index.get_level_values("t")[0] == "2013-14"
    assert lone[PARTS].count().sum() == 1 and lone[PARTS].eq(0).sum().sum() == 1
    for w, (hh, yes, no, blank, different) in COUNTS.items():
        x = native.xs(w, level="t")
        assert len(x) == 3 * hh and x.index.get_level_values("i").nunique() == hh
        assert x.Received.sum() == yes and x.Received.isna().sum() == blank
        assert x.Response.eq("gate-no").sum() == no
        assert x.SplitStatus.eq("differs").sum() == different
        evidence = inputs.xs(w, level="t")
        prefix = "hh_s12q" if w < "2018" else "s13q"
        assert len(evidence) == no and evidence[prefix + "01"].eq(2).all()
        assert evidence[prefix + "02"].isna().all()
        parts = evidence.filter(regex=f"^{prefix}04")
        assert len(parts.columns) == 3
        assert parts.count().sum() == int(w == "2013-14")
        assert parts.eq(0).sum().sum() == int(w == "2013-14")
    pooled = Feature("private_transfers")(["Ethiopia"])
    pd.testing.assert_frame_equal(_comparable(pooled)[native.columns], _comparable(native),
                                  check_dtype=False)


@pytest.mark.requires_s3
@pytest.mark.parametrize("basis", ["FX", "PPP-2017"])
def test_all_six_local_values_use_the_same_conversion(basis):
    from lsms_library.conversion import convert

    c = Country("Ethiopia")
    native = c.private_transfers(currency="index")
    reference = convert(native, basis, country="Ethiopia", columns=AMOUNTS + PARTS)
    result = c.private_transfers(numeraire=basis)
    pooled = Feature("private_transfers")(["Ethiopia"], numeraire=basis)
    for table in (result, pooled):
        assert set(table.index.get_level_values("currency")) == {basis}
        pd.testing.assert_frame_equal(_comparable(table)[native.columns],
                                      _comparable(reference)[native.columns], check_dtype=False)
