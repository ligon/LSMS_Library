"""GH #1108. Exercise disclosure and reconciliation with invented inputs."""

from types import SimpleNamespace

import pandas as pd
import pytest

from lsms_library import _ghanalss_fertilizer_nshare_audit as audit


@pytest.fixture
def toy(monkeypatch):
    # Invented keys, field codes and amounts. The same households occur in
    # both rounds. Each has three fertilizer crops and two unrelated lines.
    units = {"demo-carton": "Mini Bag", "demo-mass": "Kg", "demo-orb": "Orb"}
    rows = []
    raw = {}
    for wave in audit._WAVES:
        block = []
        for n in range(20):
            key = f"simulator-household-{n}"
            for token, label in units.items():
                qty, cost = 71001.53125 + n, 85013.40625 + n
                rows.append((wave, key, "Fertilizer", token, qty, label, cost))
                block.append(dict(HID=key, CLUST="demo-zone", FERTCR=token,
                                  FERTQNT=qty, FERTQNTU=token, FERTAMT=cost))
            for category in ("Manure", "Seed"):
                rows.append((wave, key, category, "demo-fern", pd.NA, pd.NA, pd.NA))
        # An unnamed crop falls outside the two served blocks.
        block.append(dict(FERTCR=pd.NA, FERTQNT=99102.875, FERTAMT=80011.71875))
        fields = audit._FIELDS | ({"UNIQUEID"} if wave == audit._WAVES[0] else set())
        raw[wave] = pd.DataFrame(block, columns=sorted(fields))

    inputs = pd.DataFrame(rows, columns="t i input j Quantity u Cost".split())
    inputs = inputs.assign(v="demo-zone", plot_id="Farm-level").set_index(
        ["i", "t", "v", "plot_id", "input", "j"]).convert_dtypes()
    inputs.attrs["country"] = "GhanaLSS"
    fake = SimpleNamespace(plot_inputs=lambda waves: inputs, updated_ids={},
                           _apply_categorical_mappings=lambda frame: frame)
    monkeypatch.setattr(audit, "Country", lambda name: fake)
    monkeypatch.setattr(audit, "get_dataframe", lambda path: raw[path.parent.parent.name])
    monkeypatch.setattr(audit, "code_label_map",
                        lambda name, dirs: units if name == "agric_unit" else {k: k for k in units})
    return inputs, raw


def test_full_summary_is_invariant_to_private_amounts_and_rare_units(toy, capsys):
    inputs, _ = toy
    expected = {
        "input_lines": 200, "fertilizer_lines": 120, "fertilizer_household_waves": 40,
        "bag_lines": 40, "positive_fertilizer_lines_with_mass_factor": 40,
        "nitrogen": "unavailable", "matched_input_lines": 0,
        "unmatched_fertilizer_lines": 120, "refused_manure_lines": 40,
        "household_waves_with_omissions_and_no_result": 40,
        "coverage_warnings": 1, "load_warnings": {},
    }
    assert audit.audit() == expected
    # A zero with a payment and a unique spelling cannot be recovered.
    inputs.iloc[0] = [0, "Maxi Bag", 99109.125]
    inputs.iloc[2] = [52011.125, "simulated nebula", 72333.3125]
    assert audit._summary(inputs) == {k: v for k, v in expected.items() if k != "load_warnings"}
    assert capsys.readouterr() == ("", "")


def test_suppresses_even_a_residual_obtainable_by_subtraction(toy):
    inputs, _ = toy
    residual = inputs.u.eq("Orb").fillna(False)
    sparse = inputs.drop(index=inputs.index[residual][1:])
    assert audit._summary(sparse) == {"status": "suppressed"}
    assert audit._summary(inputs[inputs.index.get_level_values("input") == "Manure"]) == {
        "status": "suppressed"}
    shifted = inputs.reset_index()
    shifted.loc[3, "i"] = "manure-only-demo-household"
    assert audit._summary(shifted.set_index(inputs.index.names)) == {"status": "suppressed"}


@pytest.mark.parametrize("field", ["FERTQNT", "FERTAMT", "FERTCR", "FERTQNTU", "CLUST", "HID", "new"])
def test_changed_source_is_refused_without_values(toy, field):
    _, raw = toy
    source = raw["1988-89"]
    source.loc[0, field] = 951119.4375 if field in ("FERTQNT", "FERTAMT") else "demo-canary"
    with pytest.raises(RuntimeError, match="GhanaLSS audit failed") as exc:
        audit.audit()
    assert "demo-" not in str(exc.value)
    assert "951119" not in str(exc.value)


def test_needs_country_native_inputs_and_cluster_join(toy):
    inputs, _ = toy
    for bad in (inputs.iloc[0:0], inputs.iloc[:100], inputs.droplevel("v"),
                inputs.assign(country="GhanaLSS"),
                inputs.assign(country="GhanaLSS").set_index("country", append=True)):
        with pytest.raises(ValueError, match="both native"):
            audit._summary(bad)
    inputs.attrs["country"] = "Elsewhere"
    with pytest.raises(ValueError, match="both native"):
        audit._summary(inputs)


def test_zero_estimates_and_missing_estimates_differ(toy):
    inputs, _ = toy
    # A category with a defined zero share and measured quantities.
    rows = inputs.reset_index()
    seed = rows.input.eq("Seed")
    rows.loc[seed, ["input", "Quantity", "u"]] = ["Phosphate Fertilizer", 61007.125, "Kg"]
    assert audit._summary(rows.set_index(inputs.index.names)) == {
        "nitrogen": "zero", "review_required": True}


@pytest.mark.requires_s3
def test_held_country_both_waves_and_source_reconciliation():
    report = audit.audit()
    load = report.pop("load_warnings")
    assert "SampleUnavailableWarning" not in load
    assert report == {
        "input_lines": 11282, "fertilizer_lines": 1091, "fertilizer_household_waves": 706,
        # 210 since GH #2793 (2026-12-31) declared ``Gallon`` a volume: the 12
        # fertilizer lines bought by the gallon (40 gallons) gain a mass (was 198).
        "bag_lines": 789, "positive_fertilizer_lines_with_mass_factor": 210,
        "nitrogen": "unavailable", "matched_input_lines": 0,
        "unmatched_fertilizer_lines": 1091, "refused_manure_lines": 443,
        "household_waves_with_omissions_and_no_result": 896,
        "coverage_warnings": 1,
    }
