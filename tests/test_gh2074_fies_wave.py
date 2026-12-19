"""EHCVM §8A responses stay nullable at the public Wave boundary (#2074)."""
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, local_tools


ITEMS = ["Worried", "HealthyDiet", "FewFoods", "SkippedMeal",
         "AteLess", "RanOut", "Hungry", "WholeDay"]
WAVES = [
    (country, year)
    for country in ("Benin", "CotedIvoire", "Mali", "Senegal", "Togo")
    for year in ("2018" if country == "Togo" else "2018-19", "2021-22")
]


@pytest.mark.parametrize("country,year", WAVES)
def test_wave_fies_answers_and_score_survive_cache(monkeypatch, tmp_path, country, year):
    # Exercise the real YAML, ID rules, mapping hook and parquet path.
    # The Stata reader normally decodes Côte d'Ivoire 2018–19 tags .b/.c
    # as missing before the YAML sees them.
    unknown, refused = ("Ne sait pas", "Refus")
    if (country, year) == ("CotedIvoire", "2018-19"):
        unknown = refused = None
    forms = [
        ["Non"] * 8,
        ["Oui"] * 8,
        ["Non"] + [refused] * 7,
        ["Oui", "Non", unknown, refused, "Non", "Oui", None, "Oui"],
        [refused] * 8,
        [unknown] * 8,
        [None] * 8,
    ]
    raw = pd.DataFrame(forms, columns=[f"s08aq0{k}" for k in range(1, 9)])
    raw["grappe"] = 23
    raw["menage"] = range(1, 8)
    if (country, year) == ("CotedIvoire", "2021-22"):
        # The hook keeps keyed empty forms and drops unkeyed blanks.
        raw.loc[len(raw)] = None

    reads = []

    def read(path, **kwargs):
        assert Path(path).name.lower().startswith("s08a_me_")
        reads.append(path)
        return raw.copy()

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    first = Country(country)[year].food_security()
    assert len(reads) == 1
    cached = Country(country)[year].food_security()
    assert len(reads) == 1
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    bypass = Country(country)[year].food_security()
    assert len(reads) == 2

    pd.testing.assert_frame_equal(first, cached, check_exact=True)
    pd.testing.assert_frame_equal(first, bypass, check_exact=True)
    assert set(first.index.get_level_values("t")) == {year}
    answers = first.sort_index(level="i")
    assert answers.index.get_level_values("i").str[-3:].tolist() == [
        f"{k:03d}" for k in range(1, 8)
    ]
    expected = pd.DataFrame(
        [[{"Oui": True, "Non": False}.get(value) for value in row] for row in forms],
        index=answers.index, columns=ITEMS, dtype="boolean",
    )
    expected["FIES_score"] = pd.array([0, 8, 0, 3, None, None, None], dtype="Int64")
    pd.testing.assert_frame_equal(answers[expected.columns], expected, check_exact=True)
