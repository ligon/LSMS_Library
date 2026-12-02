"""Source-free tests for the GH #1906 Feature-audit harness gaps.

Invented countries, tables and frames throughout; nothing reads a Country
build or a cached parquet.
"""
from __future__ import annotations

from types import SimpleNamespace
import warnings

import pandas as pd
import pytest

from bench.feature_audit import cluster, scan


# ---------------------------------------------------------------------------
# Item 1 -- country attribution of runtime warnings
# ---------------------------------------------------------------------------

_CANDIDATES = ["Ethiopia", "EthiopiaRHS", "Tanzania", "Tanzania_Kegera",
               "Serbia", "Serbia and Montenegro", "Albania"]


@pytest.mark.parametrize("msg,expected", [
    # The audit sites and the v-join begin `Country/table` or `Country:`.
    ("Ethiopia/sample: required declared column 'Rural' is 100% NULL", "Ethiopia"),
    ("EthiopiaRHS/sample: required declared column 'Rural' is 100% NULL", "EthiopiaRHS"),
    ("Tanzania_Kegera/household_roster(market='Region'): 3 of 9 row(s)", "Tanzania_Kegera"),
    ("Tanzania: served without `v`: sample() has no `v` column.", "Tanzania"),
    ("Serbia and Montenegro/housing/2003: declared index (t, i) is NOT UNIQUE.",
     "Serbia and Montenegro"),
    ("Serbia/housing: declared index (t, i) is NOT UNIQUE.", "Serbia"),
    # Feature.__call__'s per-country catch and kwarg filter.
    ("Failed to load shocks for Ethiopia: TypeError: boom", "Ethiopia"),
    ("Failed to load shocks for EthiopiaRHS: TypeError: boom", "EthiopiaRHS"),
    ("No data for shocks in Tanzania", "Tanzania"),
    ("No data for shocks in Tanzania_Kegera", "Tanzania_Kegera"),
    ("shocks: Serbia's method does not accept 'units'; ignored for this country",
     "Serbia"),
    # A path naming the country directory.
    ("Makefile not found in /x/lsms_library/countries/Albania/_. Unable to generate",
     "Albania"),
    # Cross-country warnings name no single country.
    ("household_roster: this result pools 2 materially different population "
     "universes", None),
    ("food_prices: labels='Aggregate' unavailable for 2 country(ies) "
     "['Ethiopia', 'Tanzania']", None),
    # Two countries named -> ambiguous, never guessed.
    ("Ethiopia/sample: see also Failed to load x for Tanzania: y", None),
    # A country name inside prose is not an anchor.
    ("an Albania-like survey layout", None),
])
def test_attribute_country_is_delimiter_anchored(msg, expected):
    assert scan._attribute_country(msg, _CANDIDATES) == expected


def test_attribution_needs_candidates():
    assert scan._attribute_country("Albania/sample: x", None) is None
    assert scan._attribute_country("Albania/sample: x", []) is None
    assert scan._attribute_country("Albania/sample: x", ["Benin"]) is None


@pytest.fixture
def three_phase(monkeypatch):
    """Patch the build so every phase emits the same warnings."""
    frame = pd.DataFrame({"Quantity": [1.0]})
    messages = [
        "Invented/sample: required declared column 'Rural' is 100% NULL",
        "Makefile not found in /x/countries/Invented/_. Unable to generate",
        "Failed to load shocks for Other: KeyError: 'x'",
        "shocks: this result pools 2 materially different population universes",
    ]

    def build(*args, **kwargs):
        for m in messages:
            warnings.warn(m, UserWarning)
        return frame

    monkeypatch.setattr(scan.ll, "Country", lambda name: name)
    monkeypatch.setattr(scan, "load_feature", build)
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: build)
    monkeypatch.setattr(scan, "is_this_feature_sane",
                        lambda *a, **kw: SimpleNamespace(checks=[]))
    monkeypatch.setattr(scan, "_null_read_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_scale_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_assembly_invariants", lambda *a, **kw: [])
    return messages


def test_phase_1a_attributes_every_warning_to_the_built_country(three_phase):
    findings, _, _ = scan._scan_one_country("shocks", "Invented")
    runtime = [f for f in findings if f.check == "runtime_warning"]
    assert len(runtime) == len(three_phase)
    # Even a message naming another country: the build was Invented's.
    assert {f.country for f in runtime} == {"Invented"}
    assert {f.fingerprint for f in runtime} == {"shocks|Invented||runtime_warning"}


@pytest.mark.parametrize("phase", ["1b", "2"])
def test_assembly_phases_attribute_only_what_the_message_names(three_phase, phase):
    countries = ["Invented", "Other"]
    if phase == "1b":
        findings, _ = scan.phase1b_assembly("shocks", countries, {})
    else:
        findings = scan._scan_one_kwarg("shocks", countries, {"market": "Region"},
                                        {}, {}, None, {})
    runtime = [f for f in findings if f.check == "runtime_warning"]
    assert [f.country for f in runtime] == ["Invented", "Invented", "Other", None]
    records = [f.to_record() for f in runtime]
    clustered = cluster.cluster(records)
    # Attributed records feed cluster.py's country set, so country names in
    # the detail normalise to <C> and the same cause clusters across countries.
    assert {c for g in clustered for c in g["countries"]} == {"Invented", "Other"}
