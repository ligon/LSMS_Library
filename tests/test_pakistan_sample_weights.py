"""Pakistan PIHS 1991 sample raising factors (GH #2052)."""

from collections import Counter
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import country, local_tools
from lsms_library.paths import data_root


@pytest.fixture
def sources(tmp_path, monkeypatch):
    """Use the real YAML, hook and cache gates with four in-memory sources."""
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.delenv("LSMS_BUILD_BACKEND", raising=False)
    frames = {
        "F00A.DTA": pd.DataFrame({
            "hid": [51, 31, 11, 21, 12], "clust": [5, 3, 1, 2, 1],
        }),
        "REGIONS.DTA": pd.DataFrame({
            "hhcode": [11, 21, 31, 41], "province": [1, 2, 3, 4],
            "urbrural": [1, 2, 1, 2],
        }),
        "F01A.DTA": pd.DataFrame({
            "hid": [41, 11, 11, 12, 21, 51, 61, 71],
            "pid": [1, 1, 2, 1, 1, 1, 1, 1],
            "clust": [4, 1, 1, 1, 2, 5, 6, 7],
        }, dtype=float),
        "WEIGHTS.DAT": pd.DataFrame({
            "CLUST": ["2", "1", "6", "4", "3", "\x1a"],
            "WEIGHT": [200, 88, 600, 400, 300, None],
        }),
    }
    original = local_tools.get_dataframe
    reads = Counter()

    def read(path, **kwargs):
        path = Path(path)
        if path.suffix == ".parquet":
            return original(path, **kwargs)
        assert path.parts[-4:-1] == ("Pakistan", "1991", "Data")
        reads[path.name] += 1
        if path.name not in frames:
            raise FileNotFoundError(path.name)
        if path.name in {"F01A.DTA", "WEIGHTS.DAT"}:
            assert kwargs["missing_codes"] is False
        frame = frames[path.name]
        return frame[kwargs.get("columns") or frame.columns].copy()

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    return frames, reads


def test_sample_inputs_include_both_hook_dependencies():
    wave = ll.Country("Pakistan")["1991"]
    uses = wave.sources.uses()
    sample = uses[uses.feature == "sample"]
    assert set(sample.file) == {
        "Data/F00A.DTA", "Data/REGIONS.DTA", "Data/F01A.DTA", "Data/WEIGHTS.DAT",
    }
    assert set(sample.loc[sample.role == "file", "file"]) == {
        "Data/F01A.DTA", "Data/WEIGHTS.DAT",
    }
    assert all((wave.file_path / (name + ".dvc")).is_file() for name in sample.file)


@pytest.mark.parametrize("filename", ["F01A.DTA", "WEIGHTS.DAT"])
def test_changed_source_invalidates_both_sample_caches(filename, monkeypatch):
    pakistan = ll.Country("Pakistan")
    source = pakistan["1991"].file_path / "Data" / filename
    original = country.source_fingerprint

    def hashes():
        return (pakistan["1991"]._input_hash("sample"),
                pakistan._table_cache_hash("sample", pakistan.waves))

    before = hashes()
    monkeypatch.setattr(country, "source_fingerprint",
                        lambda path: "changed" if path == source else original(path))
    after = hashes()
    assert all(a and b and a != b for a, b in zip(before, after))


@pytest.mark.parametrize("first", ["wave", "country", "feature"])
def test_only_roster_links_on_the_outer_join_cold_and_warm(sources, monkeypatch, first):
    frames, reads = sources
    for lever in ("LSMS_READ_STRICT", "LSMS_GRAIN_STRICT", "LSMS_CODES_STRICT"):
        monkeypatch.setenv(lever, "1")

    # The cover-only 12 shares a cluster with 11. The region-only 41 has
    # a verified factor. 31 has a covered v but no roster. 51 is uncovered.
    # Of the roster-only households (61 and 71), one has a factor.
    expected = pd.DataFrame({
        "v": ["1", "1", "2", "3", None, "5"],
        "Rural": ["Urban", None, "Rural", "Urban", "Rural", None],
        "strata": ["1", None, "2", "3", "4", None],
        "weight": [88, 88, 200, None, 400, None],
    }, index=pd.MultiIndex.from_product(
        [["11", "12", "21", "31", "41", "51"], ["1991"]], names=["i", "t"]))
    expected["panel_weight"] = expected.weight
    scaled = expected.astype({"weight": "Float64", "panel_weight": "Float64"})
    scaled[["weight", "panel_weight"]] /= (88 + 88 + 200 + 400) / 4

    def check(route):
        if route == "feature":
            result = ll.Feature("sample")(["Pakistan"]).xs("Pakistan", level="country")
        elif route == "country":
            result = ll.Country("Pakistan").sample()
        else:
            result = ll.Country("Pakistan")["1991"].sample()
        pd.testing.assert_frame_equal(
            result.sort_index(), expected if route == "wave" else scaled,
            check_dtype=False, check_like=True)

    check(first)
    for route in ("wave", "country", "feature", "wave", "country", "feature"):
        check(route)
    assert reads == Counter({name: 1 for name in frames})
    for tier in ("1991/_", "var"):
        stored = pd.read_parquet(data_root("Pakistan") / tier / "sample.parquet")
        pd.testing.assert_frame_equal(
            stored.sort_index(), expected, check_dtype=False, check_like=True)


def test_factors_cannot_be_used_as_cluster_keys(sources):
    frames, _ = sources
    frames["WEIGHTS.DAT"] = frames["WEIGHTS.DAT"][["WEIGHT", "CLUST"]]
    with pytest.raises(ValueError, match="CLUST followed by WEIGHT"):
        ll.Country("Pakistan")["1991"].sample()


def test_last_factor_survives_a_reader_that_already_omits_the_marker(sources):
    frames, _ = sources
    # Use an eligible household's cluster as the final numeric record.
    frames["WEIGHTS.DAT"] = frames["WEIGHTS.DAT"].iloc[[0, 1, 2, 4, 3]]
    wave = ll.Country("Pakistan")["1991"].sample()
    assert wave.loc[("41", "1991"), "weight"] == 400


@pytest.mark.parametrize("filename", ["F01A.DTA", "WEIGHTS.DAT"])
def test_missing_weight_source_cannot_publish_an_unweighted_wave(sources, filename):
    frames, _ = sources
    del frames[filename]
    with pytest.raises(FileNotFoundError):
        ll.Country("Pakistan")["1991"].sample()
    assert not (data_root("Pakistan") / "1991/_/sample.parquet").exists()


@pytest.mark.parametrize("row, field, value", [
    (0, "CLUST", "1"),      # duplicate cluster
    (0, "CLUST", "2.5"),    # format_id would silently truncate
    (0, "CLUST", "\x1a"),   # internal DOS marker
    (0, "WEIGHT", None),    # incomplete numeric record
    (0, "WEIGHT", 0),
    (0, "WEIGHT", -1),
    (0, "WEIGHT", 1.5),
    (0, "WEIGHT", float("inf")),
    (5, "CLUST", "9"),      # incomplete last record
    (5, "WEIGHT", 33),      # marker with a payload
])
def test_reject_invalid_factor_records(sources, row, field, value):
    frames, _ = sources
    frames["WEIGHTS.DAT"].loc[row, field] = value
    with pytest.raises(ValueError, match="WEIGHTS.DAT"):
        ll.Country("Pakistan")["1991"].sample()


@pytest.mark.parametrize("row, field, value", [
    (2, "pid", 1),     # duplicate person
    (2, "clust", 2),   # conflicting clusters within a household
    (3, "clust", 2),   # disagreement with a nonblank cover cluster
    (0, "clust", None),
    (0, "clust", 4.5),
    (0, "hid", 41.5),
])
def test_reject_ambiguous_roster_links(sources, row, field, value):
    frames, _ = sources
    frames["F01A.DTA"].loc[row, field] = value
    with pytest.raises(ValueError, match="F01A"):
        ll.Country("Pakistan")["1991"].sample()


def test_duplicate_cover_key_is_not_a_second_household(sources):
    frames, _ = sources
    cover = frames["F00A.DTA"]
    frames["F00A.DTA"] = pd.concat([cover, cover.iloc[:1]], ignore_index=True)
    with pytest.raises(ValueError, match="unique.*household"):
        ll.Country("Pakistan")["1991"].sample()


@pytest.mark.requires_s3
def test_pihs_1991_coverage_and_scale():
    pakistan = ll.Country("Pakistan")
    raw = pakistan["1991"].sample()
    served = pakistan.sample()
    # Keep any failure report at aggregate grain.
    keys = (len(raw), len(served), raw.index.nunique(), served.index.nunique(),
            raw.index.isin(served.index).sum())
    assert keys == (4967,) * 5
    without_v = raw.loc[raw.v.isna(), "weight"]
    coverage = (len(without_v), without_v.count(), raw.weight.count(), raw.weight.sum())
    assert coverage == (10, 10, 4791, 13116531)
    same_raw_factors = raw.panel_weight.equals(raw.weight)
    assert same_raw_factors
    expected = (raw.weight / raw.weight.mean()).reindex(served.index)
    for column in ("weight", "panel_weight"):
        mask_errors = served[column].isna().ne(expected.isna()).sum()
        max_error = (served[column] - expected).abs().max()
        assert mask_errors == 0 and max_error < 1e-12
