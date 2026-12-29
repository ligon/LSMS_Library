"""The reviewed food questions and their coverage, without survey access."""
from pathlib import Path

import pytest

import lsms_library as ll


@pytest.mark.parametrize("country,wave,locator", [
    ("Nigeria", "2010Q3", "p. 33, Section 7B"),
    ("Nigeria", "2011Q1", "p. 57, Section 10B"),
    ("Nigeria", "2012Q3", "p. 56, Section 7B"),
    ("Nigeria", "2013Q1", "p. 62, Section 10B"),
    ("Nigeria", "2015Q3", "p. 32, Section 7B"),
    ("Nigeria", "2016Q1", "p. 47, Section 10B"),
    ("Nigeria", "2018Q3", "p. 28, Section 7B"),
    ("Nigeria", "2019Q1", "p. 45, Section 10B"),
    ("Tanzania", "2008-09", "pp. 95–96, K1"),
    ("Tanzania", "2010-11", "pp. 93–94, K1"),
    ("Tanzania", "2012-13", "pp. 91–92, J1"),
    ("Tanzania", "2014-15", "pp. 89–90, J1"),
    ("Tanzania", "2019-20", "p. 53, Section J"),
    ("Tanzania", "2020-21", "J1 p. 34 and J1A p. 39"),
    ("Burkina_Faso", "2014", "p. 15, Section C"),
])
def test_questionnaire_and_coverage(country, wave, locator):
    r = ll.recall_records(country)[wave]
    assert r.basis == "questionnaire"
    assert locator in r.evidence
    if country == "Burkina_Faso":
        assert "au cours des 7 derniers jours" in r.recall_verbatim
        assert "Only the passage 1 questionnaire is held locally" in r.evidence
        assert (r.recall_days, r.n_asks, r.n_asks_for("Quantity")) == (7, 4, 1)
        assert (r.exposure_days("Expenditure"), r.exposure_days("Quantity")) == (28, 7)
        return

    assert "in the past 7 days?" in r.recall_verbatim
    assert "Q2" in r.evidence or "Q1–" in r.evidence
    if country == "Nigeria" and wave in {"2018Q3", "2019Q1"}:
        assert "purchase any [ITEM] in the past 30 days?" in r.recall_verbatim
        assert "in the most recent purchase?" in r.recall_verbatim
        assert r.within_wave_variation == "by-s"
        assert (r.recall_days, r.n_asks, r.total_exposure_days) == (None, None, None)
        return

    if country == "Tanzania" and locator.startswith("pp."):
        assert "nps_upq_questionnaire.pdf p. 87, Module J1" in r.evidence
    assert (r.recall_days, r.n_asks, r.total_exposure_days) == (7, 1, 7)


def test_guide_counts_match_the_packaged_inventory():
    guide = Path(__file__).resolve().parents[1] / ".coder/coverage/food_recall.org"
    text = " ".join(guide.read_text(encoding="utf-8").split())
    counts = ll.recall().basis.value_counts()
    recorded = ll.recall(recorded_only=True)
    assert f"*{counts['questionnaire']} of {len(recorded)}* stated windows" in text
    current = text.split("The current distribution is *", 1)[1].split("*", 1)[0]
    for basis, n in counts.items():
        assert f"{basis} {n}" in current
