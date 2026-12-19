"""Generated Tanzania #1045 crosswalk clocks with separate source admission."""
import runpy
import sys
from collections import Counter
from datetime import date
from pathlib import Path
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import Country, datetime_parse, local_tools
from lsms_library.countries.Tanzania._ import tanzania
from lsms_library.paths import data_root


WAVES = (("2019-20", 2020, 14), ("2020-21", 2021, 7))
FORMAT = "%Y-%m-%dT%H:%M:%S"


def _fixtures(wave, year):
    earlier = wave == "2019-20"
    hh_name, cm_name = (("HH_SEC_A.dta", "CM_SEC_A.dta") if earlier
                        else ("hh_sec_a.dta", "cm_sec_a.dta"))
    i = "sdd_hhid" if earlier else "y5_hhid"
    series = ["01-01-011-02-003", "01-09-011-02-003", "01-05-011-02-004"]
    clusters = ["301", "302", "303"] if earlier else series
    geo_ward, geo_seq = (12, 3) if earlier else (11, 4)
    claimed = pd.Timestamp(year, 6, 7, 10, 11, 12)
    other = pd.Timestamp(year, 8, 7, 10, 11, 12)
    hh = pd.DataFrame({
        i: ["981001", "981002", "981003"],
        "clusterid": [301, 302, 303], "t0_region": 1,
        "t0_ward_code": [11, 11, geo_ward], "y5_cluster": series,
        "hh_a18": [f"06/07/{year} 10:11:12", other.strftime(FORMAT), ""],
    })
    cm = pd.DataFrame({
        "interview__key": ["ambiguous_geo", "geo_only", "no_geo"],
        "id_01": [1, 1, 9], "id_03": [11, geo_ward, 99],
        "id_04": 2, "id_05": [3, geo_seq, 3],
        "cm_start": [claimed.strftime(FORMAT), "not a date", ""],
    })
    return hh, cm, hh_name, cm_name, clusters, claimed, other


def _result(out, key):
    row = out.xs(key, level="v").iloc[0]
    return row.match, row.n_candidates, None if pd.isna(row.cluster) else row.cluster


@pytest.mark.parametrize("wave,year,days", WAVES)
def test_same_stata_hh_stamp_outside_declared_grammar_cannot_disambiguate(
        wave, year, days, tmp_path, monkeypatch, request):
    hh, cm, hh_name, cm_name, clusters, _, other = _fixtures(wave, year)
    raw = tmp_path / "invented"
    raw.mkdir()
    for name, frame in ((hh_name, hh), (cm_name, cm)):
        frame.to_stata(raw / name, version=118, write_index=False)
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "data"))
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    reads, writes = Counter(), []
    read = local_tools.get_dataframe

    def invented_read(path, *args, **kwargs):
        leaf = Path(path).name
        assert leaf in (hh_name, cm_name)
        reads[leaf] += 1
        return read(raw / leaf, *args, **kwargs)

    def refuse(*args, **kwargs):
        raise AssertionError("unexpected acquisition of an invented source")

    def write(frame, filename, **kwargs):
        assert filename == "community_cluster_xwalk.parquet"
        writes.append(frame.copy(deep=True))

    monkeypatch.setattr(local_tools, "get_dataframe", invented_read)
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", refuse)
    script = (Path(tanzania.__file__).resolve().parents[1] / wave / "_"
              / "community_cluster_xwalk.py")
    declared = yaml.safe_load(script.with_name("data_info.yml").read_text())["interview_date"]
    assert declared["file"] == hh_name and declared["myvars"]["int_t"] == {
        "datetime": "hh_a18", "format": FORMAT, "calendar": "gregorian",
    }

    def wave_script():
        with monkeypatch.context() as context:
            context.chdir(script.parent)
            context.syspath_prepend(str(script.parents[2] / "_"))
            context.setattr(local_tools, "to_parquet", write)
            runpy.run_path(str(script))

    wave_script()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", datetime_parse.DatetimeParseWarning)
        public = Country("Tanzania", preload_panel_ids=False)[wave].grab_data("interview_date")
    assert reads == {hh_name: 2, cm_name: 1} and len(writes) == 1
    out = writes[0]
    assert list(out.index.names) == ["t", "v"] and out.index.is_unique
    assert str(out.n_candidates.dtype) == "Int64"
    assert _result(out, "ambiguous_geo") == ("region", 2, None)
    assert _result(out, "geo_only") == ("cluster", 1, clusters[2])
    assert _result(out, "no_geo") == ("region", 0, None)
    assert public.int_t.dropna().tolist() == [other]
    report, = datetime_parse.datetime_reports("Tanzania", "interview_date")
    assert report["parsed"] == report["unparsed"] == report["missing"] == 1

    reversed_hh = tanzania.link_community_to_cluster(wave, cm, hh.iloc[[1, 0, 2]])
    pd.testing.assert_frame_equal(reversed_hh, out, check_exact=True)
    # Optional matching evidence has never been a strict public date consumer.
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    wave_script()
    pd.testing.assert_frame_equal(writes[1], out, check_exact=True)
    assert not datetime_parse.datetime_reports("Tanzania", "community_cluster_xwalk")


@pytest.mark.parametrize("wave,year,days", WAVES)
def test_exact_naive_and_decoded_clocks_keep_windows_and_separate_admission(wave, year, days):
    hh, cm, _, _, clusters, clock, other = _fixtures(wave, year)
    trimmed = hh.assign(hh_a18=[f" {clock.strftime(FORMAT)} ", other.strftime(FORMAT), ""])
    edge = clock + pd.Timedelta(days=days)
    bound_cm = cm.iloc[[0, 0]].copy()
    bound_cm["interview__key"] = ["edge", "later"]
    bound_cm["cm_start"] = [edge.strftime(FORMAT),
                            (edge + pd.Timedelta(seconds=1)).strftime(FORMAT)]
    out = tanzania.link_community_to_cluster(wave, bound_cm, trimmed)
    assert _result(out, "edge") == ("cluster", 2, clusters[0])
    assert _result(out, "later") == ("region", 2, None)

    fine = clock + pd.Timedelta(nanoseconds=987)
    native = pd.Series([fine, other, pd.NaT], dtype="datetime64[ns]")
    mixed = pd.Series([fine, other.strftime(FORMAT), pd.NaT], dtype=object)
    pd.testing.assert_series_equal(tanzania._xwalk_household_dates(native), native)
    pd.testing.assert_series_equal(tanzania._xwalk_household_dates(mixed), native)
    # Keep even the sub-microsecond part of a date that arrives already decoded.
    edge += pd.Timedelta(nanoseconds=987)
    bound_cm["cm_start"] = [edge, edge + pd.Timedelta(nanoseconds=1)]
    for input_clock in (native, mixed):
        hh_exact = hh.assign(hh_a18=input_clock)
        fine_out = tanzania.link_community_to_cluster(wave, bound_cm, hh_exact)
        assert _result(fine_out, "edge") == ("cluster", 2, clusters[0])
        assert _result(fine_out, "later") == ("region", 2, None)

    decoded_objects = pd.Series([date(year, 6, 7), np.datetime64(fine.to_datetime64())],
                                dtype=object)
    actual = tanzania._xwalk_household_dates(decoded_objects)
    assert actual.tolist() == [clock.normalize(), fine]
    day_cm = cm.iloc[[0]].assign(
        cm_start=pd.Series([date(year, 6, 7)], dtype=object))
    assert _result(tanzania.link_community_to_cluster(wave, day_cm, trimmed),
                   "ambiguous_geo") == ("cluster", 2, clusters[0])
    # Community text is separately admitted. Keep the existing timezone comparison.
    slash_cm = cm.iloc[[0]].assign(cm_start=f"06/07/{year} 10:11:12")
    cm_only = tanzania.link_community_to_cluster(wave, slash_cm, trimmed)
    assert _result(cm_only, "ambiguous_geo") == ("region", 2, None)
    aware = native.dt.tz_localize("+03:00")
    pd.testing.assert_series_equal(tanzania._xwalk_household_dates(aware), aware)
    aware_cm = cm.iloc[[0]].assign(cm_start=clock.tz_localize("+03:00"))
    assert _result(tanzania.link_community_to_cluster(wave, aware_cm, hh.assign(hh_a18=aware)),
                   "ambiguous_geo") == ("cluster", 2, clusters[0])
    with pytest.raises(TypeError):
        tanzania.link_community_to_cluster(wave, cm.iloc[[0]], hh.assign(hh_a18=aware))



@pytest.mark.parametrize("wave,year,days", WAVES)
def test_stata_cm_clock_order_and_inclusive_boundaries(
        wave, year, days, tmp_path, monkeypatch, request):
    hh, cm, hh_name, cm_name, clusters, clock, other = _fixtures(wave, year)
    # A fourth household is in the ambiguous key and does not change its
    # first cluster's minimum. Give that cluster an end two days later.
    hh = hh.assign(hh_a18=[clock.strftime(FORMAT), other.strftime(FORMAT), ""])
    id_col = "sdd_hhid" if wave == "2019-20" else "y5_hhid"
    late_hh = hh.iloc[[0]].assign(
        hh_a18=(clock + pd.Timedelta(days=2)).strftime(FORMAT), **{id_col: "981004"})
    hh = pd.concat([hh, late_hh], ignore_index=True)
    edge = clock + pd.Timedelta(days=days + 2)
    early = clock - pd.Timedelta(days=days)
    cases = {
        "slash": f"06/07/{year} 10:11:12",
        "exact_end_edge": edge.strftime(FORMAT),
        "past_end_edge": (edge + pd.Timedelta(seconds=1)).strftime(FORMAT),
        "exact_start_edge": early.strftime(FORMAT),
        "past_start_edge": (early - pd.Timedelta(seconds=1)).strftime(FORMAT),
        "space_instead_of_t": clock.strftime(FORMAT).replace("T", " "),
        "unpadded": f"{year}-6-07T10:11:12",
        "fraction_text": clock.strftime(FORMAT) + ".123",
        "offset_text": clock.strftime(FORMAT) + "+03:00",
        "nondigit_text": clock.strftime(FORMAT).replace("10:", "\uff110:"),
        "bad_civil_date": f"{year}-02-30T10:11:12",
        "hour_rollover": f"{year}-06-07T24:00:00",
        "minute_rollover": f"{year}-06-07T10:60:12",
        "second_rollover": f"{year}-06-07T10:11:60",
        "all_space": "   ",
        "padded_text": " " + clock.strftime(FORMAT),
    }
    invented = pd.concat(
        [cm.iloc[[0]].assign(interview__key=key, cm_start=stamp)
         for key, stamp in cases.items()] + [cm.iloc[1:]], ignore_index=True,
    )
    expected = {
        key: ("cluster", 2, clusters[0]) if key in ("exact_end_edge", "exact_start_edge")
        else ("region", 2, None)
        for key in cases
    }
    expected.update({"geo_only": ("cluster", 1, clusters[2]), "no_geo": ("region", 0, None)})

    raw = tmp_path / "invented"
    raw.mkdir()
    hh.to_stata(raw / hh_name, version=118, write_index=False)
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    reads = Counter()
    stock = local_tools.get_dataframe

    def invented_read(path, *, convert_categoricals, **kwargs):
        leaf = Path(path).name
        assert leaf in (hh_name, cm_name) and not convert_categoricals
        reads[leaf] += 1
        return stock(raw / leaf, convert_categoricals=False, **kwargs)

    def refuse(*args, **kwargs):
        pytest.fail("unexpected acquisition of an invented source")

    monkeypatch.setattr(local_tools, "get_dataframe", invented_read)
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", refuse)
    script = (Path(tanzania.__file__).resolve().parents[1] / wave / "_"
              / "community_cluster_xwalk.py")
    second_order = invented.iloc[[1, 0, *range(2, len(invented))]]
    outputs = []
    writer = local_tools.to_parquet
    artifact = tmp_path / "community_cluster_xwalk.parquet"

    def export(frame, filename):
        assert filename == artifact.name
        return writer(frame, artifact, absolute_path=True)

    for ordered in (invented, second_order):
        ordered.to_stata(raw / cm_name, version=118, write_index=False)
        with monkeypatch.context() as context:
            context.chdir(script.parent)
            context.syspath_prepend(str(script.parents[2] / "_"))
            context.delitem(sys.modules, "tanzania", raising=False)
            context.setattr(local_tools, "to_parquet", export)
            runpy.run_path(str(script))
        outputs.append(pd.read_parquet(artifact))

    assert reads == {cm_name: 2, hh_name: 2}
    for out in outputs:
        assert out.index.names == ["t", "v"] and out.index.is_unique
        assert {key: _result(out, key) for key in expected} == expected
    pd.testing.assert_frame_equal(
        outputs[0].sort_index(), outputs[1].sort_index(), check_exact=True)
    assert not datetime_parse.datetime_reports("Tanzania", "community_cluster_xwalk")
