"""Niger ECVMA-II movers retain their design grappe and their own first cover."""

import importlib.util

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools as lt
from lsms_library.paths import countries_root


WAVE = "2014-15"
ROOT = countries_root() / "Niger" / WAVE


@pytest.fixture(scope="module")
def mapping():
    spec = importlib.util.spec_from_file_location("niger_cover", ROOT / "_" / "mapping.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sources():
    # The cover order differs. The second household is a split-off.
    idx = pd.MultiIndex.from_tuples(
        [(WAVE, "1", i) for i in ("10010", "10012", "10012", "10010")],
        names=["t", "v", "i"],
    )
    return pd.DataFrame({
        "welfare_grappe": [1, 1, None, None], "cover_grappe": [None, None, 1, 1],
        "raw_extension": [0, 2, 2, 0],
        "weight": [4, 7, None, None], "panel_weight": [4, 7, None, None],
        "Rural": ["Urban", "Rural", None, None],
        "Region": [None, None, "B", "A"], "District": [None, None, "X", None],
    }, index=idx)


def test_match_on_the_full_key_even_if_a_cover_answer_is_blank(mapping):
    result = mapping.df_welfare(_sources())
    assert result.index.get_level_values("i").tolist() == ["10010", "10012"]
    assert result.Region.tolist() == ["A", "B"]
    assert pd.isna(result.District.iloc[0]) and result.District.iloc[1] == "X"
    assert result.weight.tolist() == result.panel_weight.tolist() == [4, 7]
    assert result.Rural.tolist() == ["Urban", "Rural"]


@pytest.mark.parametrize("source,required", [
    ("welfare_grappe", "hhweight"),
    ("cover_grappe", "MS00Q10"),
    ("cover_grappe", "MS00Q11"),
])
def test_missing_column_is_distinct_from_blank_answer(monkeypatch, mapping, source, required):
    wave = ll.Country("Niger")[WAVE]
    spec = wave.resources["sample"]["df_welfare"]
    plan = wave.column_mapping("df_welfare", spec)
    marker = next(item["myvars"][source] for item in plan.values()
                  if isinstance(item, dict) and source in item["myvars"])
    raw = pd.DataFrame({"GRAPPE": [1], "hhweight": [None], "MS00Q10": [None], "MS00Q11": [None]})

    def read(frame):
        monkeypatch.setattr(lt, "get_dataframe", lambda *a, **kw: frame)
        return lt.df_data_grabber("unused", {"v": "GRAPPE"}, missing_ok=True,
                                  marker=marker)["marker"].iloc[0]

    assert read(raw) == 1
    absent = read(raw.drop(columns=required))
    assert pd.isna(absent)
    paired = _sources()
    paired[source] = absent
    with pytest.raises(mapping.SampleCoverError, match=required):
        mapping.df_welfare(paired)


@pytest.mark.parametrize("take", [
    [0, 1, 2], [0, 1, 2, 2], [0, 0, 2, 3], [0, 1, 2, 3, 3],
])
def test_unmatched_or_repeated_households_are_refused(mapping, take):
    with pytest.raises(mapping.SampleCoverError):
        mapping.df_welfare(_sources().iloc[take])


def test_equal_counts_do_not_establish_a_match(mapping):
    df = _sources().reset_index()
    df.loc[3, "i"] = "10011"
    with pytest.raises(mapping.SampleCoverError):
        mapping.df_welfare(df.set_index(["t", "v", "i"]))


@pytest.mark.parametrize("pos", [0, 3])
@pytest.mark.parametrize("extension", [pd.NA, 0.5, 3])
def test_invalid_extension_cannot_match_zero_in_the_other_file(mapping, pos, extension):
    df = _sources().astype({"raw_extension": "Float64"})
    df.iloc[pos, df.columns.get_loc("raw_extension")] = extension
    with pytest.raises(mapping.SampleCoverError):
        mapping.df_welfare(df)


def test_missing_source_or_key_is_refused(mapping):
    df = _sources().reset_index()
    for col in ["welfare_grappe", "i"]:
        broken = df.copy()
        broken.loc[0, col] = None
        with pytest.raises(mapping.SampleCoverError):
            mapping.df_welfare(broken.set_index(["t", "v", "i"]))


@pytest.mark.requires_s3
def test_first_passage_reaches_every_household_market():
    country = ll.Country("Niger")
    wave = country[WAVE]
    path = ROOT / "Data" / "NER_2014_ECVMA-II_v02_M_STATA8" / "ECVMA2_MS00P1.dta"
    keys = lt.get_dataframe(path, columns=["GRAPPE", "MENAGE", "EXTENSION"],
                            convert_categoricals=False)
    assert keys.notna().all().all() and keys.EXTENSION.isin([0, 1, 2]).all()
    assert keys.duplicated(["GRAPPE", "MENAGE"], keep=False).sum() == 118
    raw = lt.get_dataframe(path, columns=["MS00Q10", "MS00Q11"])
    raw.columns = ["Region", "District"]
    expected = country._apply_categorical_mappings(raw)
    expected["i"] = keys.apply(wave.formatting_functions["i"], axis=1)
    expected["t"] = WAVE
    expected["v"] = keys.GRAPPE.map(lt.format_id)
    expected["extension"] = keys.EXTENSION
    expected = lt.id_walk(expected.set_index(["t", "i"]), country.updated_ids,
                          state="raw").droplevel("t")
    assert expected.index.is_unique and len(expected) == 3617
    assert expected.District.nunique() == 36

    single = country.sample(waves=[WAVE]).xs(WAVE, level="t")
    pooled = country.sample()
    assert pooled.drop(WAVE, level="t")[["Region", "District"]].isna().all().all()
    all_waves = pooled.xs(WAVE, level="t")
    assert single.index.is_unique and len(single) == len(all_waves) == len(expected)
    for col in ["v", "Region", "District"]:
        target = expected[col].astype("string")
        for sample in (single, all_waves):
            assert sample[col].astype("string").reindex(expected.index).equals(target)

    cl = country.cluster_features(waves=[WAVE]).xs(WAVE, level="t")
    assert len(cl) == 270 and cl.District.nunique() == 35
    for col, households, people in [("Region", 2, 6), ("District", 4, 16)]:
        disagrees = expected[col].ne(expected.v.map(cl[col]))
        assert disagrees.sum() == households
        assert expected.loc[disagrees, "extension"].value_counts().to_dict() == {
            1: 1, 2: households - 1,
        }
        rows = ll.Feature("household_roster")(
            ["Niger"], waves=[WAVE], market=col
        ).reset_index()
        assert len(rows) == 22671 and rows.m.notna().all()
        assert rows.m.eq(rows.i.map(expected[col])).all()
        assert rows.i.isin(expected.index[disagrees]).sum() == people
