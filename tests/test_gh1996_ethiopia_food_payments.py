"""GH #1996. Verify the source operands, grain and overlap of Ethiopia's audit."""
import re

import pandas as pd
import pytest

from lsms_library.countries.Ethiopia._.food_payment_audit import audit_food_payments
from lsms_library.paths import countries_root
from lsms_library.source_access import WaveSources


def test_direct_answers_stay_paired_and_unchanged(monkeypatch):
    # Include a legitimate numerical coincidence on a positive Q3, a blank Q2,
    # a near-match, and payments that are zero, negative or absent.
    answers = pd.DataFrame({
        "hh_s5aq02_a": [10, 8.0000001, 3, None, 4, 1, 5, 0, 6, 3],
        "hh_s5aq03_a": [0, 0, None, None, 4, 1, -1, 0, 0, None],
        "hh_s5aq04": [10, 8, 3, 2, 4, 2, 6, 0, None, -1],
    })
    original = answers.copy()
    calls = []

    def read(self, file, columns):
        assert file == "sect5a_hh_w1.dta"
        assert list(columns) == list(answers.columns)
        calls.append(file)
        return answers

    monkeypatch.setattr(WaveSources, "read", read)
    first = audit_food_payments("2011-12")
    pd.testing.assert_frame_equal(first, audit_food_payments("2011-12"))
    assert len(calls) == 2  # Explicit source audit even on a repeat request.
    pd.testing.assert_frame_equal(answers, original)
    assert list(first.columns) == ["payments", "etb", "q2_matches", "q2_match_etb"]
    counts = first.loc["2011-12"]
    assert counts.loc["zero"].tolist() == [2, 18, 1, 10]
    assert counts.loc["blank"].tolist() == [2, 5, 1, 3]
    assert counts.loc["positive"].tolist() == [2, 6, 1, 4]
    assert counts.loc["negative"].tolist() == [1, 6, 0, 0]
    assert counts.sum().tolist() == [7, 35, 3, 17]


def test_each_wave_reads_the_builders_operands_even_when_no_payment(monkeypatch):
    calls = []

    def read(self, file, columns):
        calls.append((file, columns))
        return pd.DataFrame([[5, 0, 0]], columns=columns)

    monkeypatch.setattr(WaveSources, "read", read)
    report = audit_food_payments()
    waves = report.index.unique("wave")
    assert len(waves) == len(calls) == 5
    assert len(report) == 4 * len(waves)
    assert report.eq(0).all().all()
    for t, (file, columns) in zip(waves, calls):
        path = countries_root() / "Ethiopia" / t / "_" / "food_acquired.py"
        script = path.read_text()
        assert f"../Data/{file}" in script
        names = ("quantity", "quantity_purchased", "value_purchased")
        assert len(columns) == len(names)
        for name, column in zip(names, columns):
            assert re.search(rf"\b{name}\s*=\s*'{column}'", script), (t, name)


def test_source_failure_cannot_be_reported_as_clean(monkeypatch):
    def unavailable(self, file, columns):
        raise FileNotFoundError(file)

    monkeypatch.setattr(WaveSources, "read", unavailable)
    with pytest.raises(FileNotFoundError):
        audit_food_payments("2021-22")
