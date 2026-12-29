"""Mali #1045, owned roster clocks through real Wave and public calls."""
from collections import Counter
from pathlib import Path
import warnings

import numpy as np
import pandas as pd
import yaml

import lsms_library
from lsms_library import Country, Feature, datetime_parse, local_tools
from lsms_library.paths import data_root


MODERN = ("2018-19", "2021-22")
LEGACY = "2014-15"


def _invented_inputs():
    cluster = 987654
    files, expected = {}, {}
    for wave, year in zip(MODERN, (2018, 2021), strict=True):
        early = year == 2018
        iso = f"{year}-07-04T11:20:07"
        keys = {"grappe": cluster, "menage": range(1, 8)}
        files[f"s00_me_mli{year}.dta"] = pd.DataFrame(keys | {
            "vague": 1, "s00q01": "Bamako", "s00q04": "Urbain",
            "s00q23a": [iso, f"04/07/{year}", "Manquant", iso, iso, iso, iso],
        })
        files[f"s01_me_mli{year}.dta"] = pd.DataFrame(keys | {
            "s01q00a" if early else "membres__id": 1,
            "s01q01": "Masculin", "s01q02": "Chef de ménage",
            "s01q04a": [np.nan, np.nan, np.nan, 50, np.nan, 39 if early else 9999, np.nan],
            "s01q03a": [21, 1, 1, 21, 9999, 9999, 15],
            "s01q03b": ["Juin", "d" if early else "Décembre", "d" if early else "Décembre",
                        "Juin", "f" if early else "Février", "Ne sait pas", "Ao" if early else "Août"],
            "s01q03c": [2000, 2000, 2000, 2000, 2000, 9999, 2000],
            "s01q12": "Oui",
        })
        files[f"ehcvm_ponderations_mli{year}.dta"] = (
            pd.DataFrame({"grappe": [cluster], "hhweight": [2.0]})
            if early else pd.DataFrame(keys | {"hhweight": 2.0}))
        day = pd.Timestamp(year, 7, 4)

        def elapsed(dob):
            return round((day - pd.Timestamp(dob)).days / 365.25, 2)

        expected[wave] = [
            elapsed("2000-06-21"), year - 2000, year - 2000, 50,
            elapsed("2000-02-15"), 39 if early else None, elapsed("2000-08-15"),
        ]

    # Real declared four-wave Sample dependencies and older stated-age control.
    old = {"grappe": [cluster], "menage": [100]}
    eaci17 = {"grappe": [cluster], "exploitation": [101]}
    files.update({
        "EACIIND_p1.dta": pd.DataFrame(
            old | {"s01q00": 1, "s01q01": "Masculin", "s01q02": "Chef de ménage",
                   "s01q04a": 33, "s01q11": 12}),
        "EACICONTROLE_p1.dta": pd.DataFrame(old | {"s00q04": "Urbain"}),
        "EACIPOIDS.dta": pd.DataFrame(old | {"poids_menage": 2.0}),
        "eaci17_s00p1.dta": pd.DataFrame(eaci17 | {"s0q04": "Rural"}),
        "EACI17_ECHANTILLON.dta": pd.DataFrame(eaci17 | {"poids_leger": 2.0, "strate": 1}),
    })
    return files, expected


def _values(series):
    return [None if pd.isna(value) else float(value) for value in series]


def test_own_mali_clock_uses_public_grammar_for_age(tmp_path, monkeypatch, request):
    raw = tmp_path / "invented"
    raw.mkdir()
    files, expected = _invented_inputs()
    for name, frame in files.items():
        frame.to_stata(raw / name, version=118, write_index=False)

    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "derived"))
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)
    for env in ("LSMS_DATE_STRICT", "LSMS_READ_STRICT", "LSMS_CLUSTER_STRICT"):
        monkeypatch.delenv(env, raising=False)
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    read = local_tools.get_dataframe
    reads = Counter()

    def invented_read(path, *args, **kwargs):
        name = Path(path).name
        assert name in files, f"Unexpected declared role: {name}"
        reads[name] += 1
        return read(raw / name, *args, **kwargs)

    def refuse(*args, **kwargs):
        raise AssertionError("invented Stata should not invoke source acquisition")

    monkeypatch.setattr(local_tools, "get_dataframe", invented_read)
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", refuse)
    countries = Path(lsms_library.__file__).resolve().parent / "countries"
    country = Country("Mali", preload_panel_ids=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", datetime_parse.DatetimeParseWarning)
        for wave, sibling in zip(MODERN, ("df_cover", "df_temp"), strict=True):
            config = countries / "Mali" / wave / "_" / "data_info.yml"
            declarations = yaml.safe_load(config.read_text())
            roster = declarations["household_roster"]
            assert sibling in roster["dfs"]
            cover = roster[sibling]
            public = declarations["interview_date"]
            year = int(wave[:4])
            assert cover["file"] == public["file"] == f"s00_me_mli{year}.dta"
            assert cover["myvars"]["interview_date"] == public["myvars"]["Int_t"] == {
                "datetime": "s00q23a", "format": "%Y-%m-%dT%H:%M:%S",
                "sentinels": ["Manquant"], "resolution": "day", "calendar": "gregorian",
            }

            obj = country[wave]
            result = obj.grab_data("household_roster").sort_index(level="i")
            date = obj.grab_data("interview_date").sort_index(level="i")
            assert result.index.get_level_values("i").equals(date.index.get_level_values("i"))
            assert date.Int_t.iloc[0] == pd.Timestamp(year, 7, 4)
            assert date.Int_t.iloc[1:3].isna().all()
            assert _values(result.Age) == expected[wave]
            assert "interview_date" not in result
            assert reads[f"s00_me_mli{year}.dta"] == 2
            assert reads[f"s01_me_mli{year}.dta"] == 1

        assert _values(country[LEGACY].grab_data("household_roster").Age) == [33.0]
        assert reads["EACICONTROLE_p1.dta"] == 0
        for table, field in (("interview_date", "Int_t"), ("household_roster", "interview_date")):
            reports = datetime_parse.datetime_reports("Mali", table)
            assert len(reports) == 2 and {r["wave"] for r in reports} == set(MODERN)
            assert all(r["column"] == field and r["parsed"] == 5 and r["sentinel"] == 1
                       and r["unparsed"] == 1 for r in reports)

        waves = [LEGACY, *MODERN]
        public_roster = country.household_roster(waves=waves)
        feature_roster = Feature("household_roster")(["Mali"], waves=waves)
    assert len(public_roster) == 15 and public_roster.index.is_unique
    assert str(public_roster.Age.dtype) == "Float64"
    assert "interview_date" not in public_roster
    feature_age = feature_roster.xs("Mali", level="country").Age
    pd.testing.assert_series_equal(feature_age.reorder_levels(public_roster.index.names).sort_index(),
                                   public_roster.Age.sort_index())
    assert _values(public_roster.xs(LEGACY, level="t").Age) == [33.0]
    for wave in MODERN:
        selected = public_roster.xs(wave, level="t").sort_index(level="i")
        # 2026-12-21, GH #2057 (ruling Q-2057, maintainer 2026-12-20: a
        # correction, "ship it"): the public roster serves the DOB-derived
        # age unrounded, the value grab_data returns above.  This line used
        # to expect np.round(a), because Mali's data_scheme declares
        # ``Age: int`` and _enforce_declared_dtypes rounded it before the
        # canonical Float64 cast.  What #1045 pins here (the public clock
        # grammar, and which file supplies the interview date) is unchanged;
        # only that rounding step is gone.
        assert _values(selected.Age) == expected[wave]
