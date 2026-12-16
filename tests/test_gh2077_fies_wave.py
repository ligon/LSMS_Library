"""Direct Wave reads preserve scalar FIES item and score types (#2077)."""
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, local_tools


ITEMS = ["Worried", "HealthyDiet", "FewFoods", "SkippedMeal",
         "AteLess", "RanOut", "Hungry", "WholeDay"]


@pytest.mark.parametrize("country,year,prefix,labels", [
    ("GhanaLSS", "2016-17", "", ("Yes", "No", "Don't Know", "Refused")),
    ("Malawi", "2016-17", "cs-17-", ("yes", "no", "DON'T KNOW", "refused")),
    ("Malawi", "2019-20", "cs-19-", ("YES", "NO", "DON'T KNOW", "REFUSED")),
])
@pytest.mark.parametrize("only_empty", [False, True], ids=["mixed", "unanswered"])
def test_scalar_fies_wave_cache(monkeypatch, tmp_path, country, year, prefix, labels, only_empty):
    # Inject the labelled source data. Keep the YAML, country mappers,
    # household IDs, scores and Wave cache implementation under test.
    yes, no, unknown, refused = labels
    forms = [[unknown] * 8, [refused] * 8, [None] * 8]
    scores = [None] * 3
    if not only_empty:
        forms.extend([[yes] * 8, [no] * 8, [no] + [unknown] * 7,
                      [refused, yes, no, yes, None, unknown, yes, no]])
        scores.extend([8, 0, 0, 3])

    ghana = country == "GhanaLSS"
    fields = [f"s9cq{k}" for k in range(1, 9)] if ghana else [f"hh_t{k}" for k in range(13, 21)]
    raw = pd.DataFrame(forms, columns=fields)
    ids = range(101, 101 + len(raw))
    raw["hid" if ghana else "case_id"] = ids
    reads = []

    def read(path, **kwargs):
        assert Path(path).name.lower() == ("g7sec9c.dta" if ghana else "hh_mod_t.dta")
        reads.append(path)
        return raw.copy()

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    first = Country(country)[year].food_security()
    assert len(reads) == 1
    warm = Country(country)[year].food_security()
    assert len(reads) == 1
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    bypass = Country(country)[year].food_security()
    assert len(reads) == 2

    pd.testing.assert_frame_equal(first, warm, check_exact=True)
    pd.testing.assert_frame_equal(warm, bypass, check_exact=True)
    got = first.sort_index()
    assert got.index.names == ["t", "i"]
    assert got.index.tolist() == [(year, f"{prefix}{i}") for i in ids]
    expected = pd.DataFrame(
        [[{yes: True, no: False}.get(value) for value in form] for form in forms],
        index=got.index, columns=ITEMS, dtype="boolean",
    )
    expected["FIES_score"] = pd.array(scores, dtype="Int64")
    pd.testing.assert_frame_equal(got[expected.columns], expected, check_exact=True)
