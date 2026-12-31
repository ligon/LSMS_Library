"""Tanzania Y5 village prices. Only counts and predicates leave the held fixture."""

import pandas as pd
import pytest

from lsms_library import _tanzania_2020_community_prices_audit as audit
from lsms_library.countries.Tanzania._ import tanzania_residence as residence


# Artificial source codes outside the survey vocabulary and fractional lots.
ITEM, OTHER = 82017, 94183
FOOD = audit.FOODS[0]
WAVE = audit.WAVE


def _hits(raw):
    return raw.rename(columns={
        "interview__key": "v", "item_id": "item_code", "cm_f061": "unit_code",
        "cm_f062": "amount", "cm_f063": "payment",
    }).assign(country="Tanzania", t=WAVE, cluster="mock/site/" + raw.interview__key)


def _inputs(quotes):
    columns = ["interview__key", "item_id", *audit.VILLAGE, *audit.DISTRICT]
    raw = pd.DataFrame(quotes, columns=columns)
    walk = pd.DataFrame({"v": raw.interview__key.unique()})
    walk = walk.assign(t=WAVE, match="cluster", cluster="mock/site/" + walk.v)
    geo = pd.DataFrame({"t": WAVE, "v": walk.cluster, "Region": "mock/place", "Rural": "mock/type"})
    return dict(
        raw=raw, walk=walk, geography=geo, linked_hits=_hits(raw.iloc[:0]),
        item_names={str(ITEM): FOOD, str(OTHER): FOOD},
        forms=pd.DataFrame(columns=["y5_hhid", "j", "unit", "quantity", "bill"]),
        cover=pd.DataFrame(columns=["y5_hhid", "y5_cluster", "y4_hhid",
                                    *residence.QUESTIONS[WAVE]]),
    )


def _kg_inputs():
    # Five cheap and five expensive peers. One repeated cheap peer must
    # have just one vote. The other code shares the label but has no peers.
    peers = [(f"mock/peer/{k}", ITEM, 1, 5.25, 5.25 * rate)
             for k, rate in enumerate([3.125] * 5 + [154.625] * 5)]
    rows = peers + [
        ("mock/peer/0", ITEM, 1, 3.25, 3.25 * 3.125),
        ("mock/focus", ITEM, 1, 157.75, 1),
        ("mock/focus", ITEM, 1, 173.125, 173.125 * 78.875 / 1000),
        ("mock/focus", OTHER, 1, 196.375, 1),
    ]
    return _inputs([(*row, None, None, None) for row in rows])


def test_kg_excludes_the_whole_interview_and_checks_all_its_district_fields():
    data = _kg_inputs()
    before = data["raw"].copy()
    result = audit.summarize(**data)
    pd.testing.assert_frame_equal(data["raw"], before)
    kg = result["interview"]
    assert kg == result["exact_cluster"]
    assert (kg["quotes"], kg["eligible"], kg["voters"]) == (14, 13, 11)
    assert kg["possible_reversals"] == kg["reversed_in_band"] == 1
    assert kg["other_low"] == kg["grams_in_band"] == 1
    assert kg["district_fields_blank"]
    # A lone unit code on a different item supplies no usable district rate.
    data["raw"].loc[data["raw"].item_id.eq(OTHER), "cm_f064"] = 2
    assert not audit.summarize(**data)["interview"]["district_fields_blank"]


def test_kg_amount_and_rate_thresholds_are_inclusive_and_independent():
    data = _kg_inputs()
    # The other interviews' median is 78.875. Only the first of these
    # boundary, too expensive, too small, and ordinary lots qualifies.
    lots = [(100, 78.875), (100, 79.125), (99.75, 1), (115.25, 115.25 * 78.875)]
    raw = data["raw"]
    for quantity, payment in lots:
        raw.loc[len(raw)] = ["mock/focus", ITEM, 1, quantity, payment, None, None, None]
    kg = audit.summarize(**data)["interview"]
    assert kg["other_low"] == 2
    assert kg["possible_reversals"] == 1


@pytest.mark.parametrize("link", ["region", "blank", "shared"])
def test_unresolved_and_shared_links_change_cluster_support_only(link):
    data = _kg_inputs()
    walk = data["walk"]
    if link == "region":
        walk.loc[0, "match"] = "region"
    elif link == "blank":
        walk.loc[0, "cluster"] = " "
    else:
        walk.loc[0, "cluster"] = walk.loc[1, "cluster"]
    result = audit.summarize(**data)
    assert result["interview"]["possible_reversals"] == 1
    assert result["exact_cluster"]["voters"] == 10
    assert result["exact_cluster"]["eligible"] == 0
    assert not result["same_candidates_among_matches"]


def _paired():
    # Both sit on the inclusive tenfold boundary. With these invented
    # decimals, rounding each rate to float first can lose a selection.
    grams, bill = 86.125, 13.125
    data = _inputs([
        ("mock/one", ITEM, 2, grams, 10 * bill, 1, grams / 1000, bill),
        ("mock/two", ITEM, 2, grams * 10, bill, 2, grams, bill),
    ])
    statuses = [residence.SAME, residence.SAME, residence.NEW,
                residence.SAME, residence.UNKNOWN, residence.NA_STATUS]
    for k, status in enumerate(statuses):
        answers = next(codes for codes, (_, label, _) in residence.ANSWERS[WAVE].items()
                       if label == status)
        household = f"mock/buyer/{k}"
        site = data["walk"].loc[k // 3, "cluster"]
        data["cover"].loc[k] = [household, site, f"mock/previous/{k}", *answers]
        data["forms"].loc[k] = [household, FOOD, 2, grams, bill]
    return data


def test_both_directions_and_known_movement_are_distinct():
    data = _paired()
    dual = audit.summarize(**data)["dual"]
    assert dual["both"] == dual["flags"] == dual["supported_flags"] == 2
    assert dual["both_directions"] and dual["disjoint"]
    assert dual["equal_mass_different_bill"] and dual["equal_bill_different_mass"]
    assert dual["same_location"]["both_supported"] == 0
    assert dual["exclude_new"]["both_supported"] == 1
    data["linked_hits"] = _hits(data["raw"].iloc[:1])
    assert not audit.summarize(**data)["dual"]["disjoint"]


def test_any_support_precedes_the_three_household_check():
    data = _paired()
    data["forms"] = data["forms"].iloc[:1]
    dual = audit.summarize(**data)["dual"]
    assert dual["both"] == dual["flags"] == 1
    assert dual["both_supported"] == dual["supported_flags"] == 0


def test_a_nonbuyer_can_make_a_previous_household_claim_ambiguous():
    data = _paired()
    cover = data["cover"]
    extra = cover.iloc[:1].assign(y5_hhid="mock/nonbuyer")
    data["cover"] = pd.concat([cover, extra], ignore_index=True)
    data["forms"] = data["forms"].iloc[:1]
    dual = audit.summarize(**data)["dual"]
    assert dual["both"] == dual["exclude_new"]["both"] == 1
    assert dual["same_location"]["both"] == 0


def test_one_tenfold_comparison_alone_is_insufficient():
    data = _paired()
    data["forms"].loc[:2, "bill"] *= 10
    data["raw"].loc[1, "cm_f065"] *= 10
    dual = audit.summarize(**data)["dual"]
    assert dual["both_supported"] == 2
    assert dual["flags"] == 0


def test_singleton_gate_precedes_district_support_and_rejects_opposite_directions():
    data = _paired()
    extra = data["raw"].iloc[[1]].assign(item_id=OTHER, cm_f064=None)
    data["raw"] = pd.concat([data["raw"], extra], ignore_index=True)
    data["forms"].loc[:2, "bill"] *= 100
    dual = audit.summarize(**data)["dual"]
    assert (dual["quotes"], dual["cells"], dual["singletons"]) == (3, 2, 1)
    assert dual["both"] == 1 and dual["flags"] == 0


def test_explicit_mass_complete_geography_and_exact_link_required():
    data = _paired()
    data["forms"].loc[:2, "unit"] = 3
    data["raw"].loc[1, "cm_f064"] = 4
    dual = audit.summarize(**data)["dual"]
    assert dual["with_purchases"] == dual["with_district"] == 1
    assert dual["both"] == dual["flags"] == 0
    data["walk"].loc[0, "match"] = "region"
    data["geography"].loc[1, "Rural"] = " "
    assert audit.summarize(**data)["dual"]["quotes"] == 0


@pytest.mark.parametrize("source", ["raw", "walk", "geography", "forms", "cover", "linked_hits"])
def test_foreign_tags_cannot_supply_peers_geography_support_or_overlap(source):
    data = _kg_inputs() if source == "raw" else _paired()
    data["linked_hits"] = _hits(data["raw"].iloc[:1])
    frame = data[source].assign(t=WAVE)
    frame.loc[0, "t"] = "2019-20"
    data[source] = frame.set_index("t")
    with pytest.raises(ValueError, match="Tanzania Y5"):
        audit.summarize(**data)
    data[source] = frame.assign(t=WAVE, country="mock/foreign")
    with pytest.raises(ValueError, match="Tanzania Y5"):
        audit.summarize(**data)


@pytest.mark.parametrize("source", ["walk", "geography", "cover", "forms"])
def test_ambiguous_links_and_repeated_purchases_are_rejected_in_either_order(source):
    data = _paired()
    frame = data[source]
    extra = frame.iloc[:1].copy()
    if source == "walk":
        extra["cluster"] = "mock/conflict"
    for parts in ((frame, extra), (extra, frame)):
        data[source] = pd.concat(parts, ignore_index=True)
        with pytest.raises(ValueError, match="duplicate"):
            audit.summarize(**data)


def test_missing_mappings_and_unchecked_overlap_cannot_become_empty_results():
    data = _paired()
    for mapping in ({str(OTHER): FOOD}, {str(ITEM): " "}):
        data["item_names"] = mapping
        with pytest.raises(ValueError, match="unmapped market"):
            audit.summarize(**data)
    data = _paired()
    data["linked_hits"] = None
    with pytest.raises(ValueError, match="Linked screen required"):
        audit.summarize(**data)
    data["linked_hits"] = _hits(data["raw"].iloc[:1])
    data["walk"].loc[0, "match"] = "region"
    with pytest.raises(ValueError, match="unmatched linked"):
        audit.summarize(**data)


def test_form_uses_its_own_item_dictionary_by_code():
    raw = pd.DataFrame({
        "y5_hhid": ["mock/buyer/a", "mock/buyer/b"], "itemcode": [OTHER, ITEM],
        "toy03_1": 1, "toy03_2": 5.125, "toy04": 47.375,
    })
    labels = {ITEM: "imagined", OTHER: "invented"}
    names = {"imagined": "mock/A", "invented": "mock/B"}
    assert audit._food_form(raw, "toy", labels, names).j.tolist() == ["mock/B", "mock/A"]
    with pytest.raises(ValueError, match="Unmapped household"):
        audit._food_form(raw, "toy", {}, names)


@pytest.fixture(scope="module")
def held_audit():
    def aggregate(value):
        if isinstance(value, dict):
            return all(aggregate(v) for v in value.values())
        return type(value) in (int, bool)

    result = audit.held_summary()
    if not aggregate(result):
        pytest.fail("Expected only counts and predicates in the held fixture", pytrace=False)
    return result


@pytest.mark.requires_s3
def test_held_kg_comparison_by_interview_and_by_exact_cluster(held_audit):
    result = held_audit
    interview = result["interview"]
    exact = result["exact_cluster"]
    assert result["linked_contributors"] == 18
    assert result["same_candidates_among_matches"]
    for kg, population, lows in (
        (interview, (4781, 483, 4736), (12, 8)),
        (exact, (4475, 452, 4431), (11, 7)),
    ):
        assert (kg["quotes"], kg["voters"], kg["eligible"]) == population
        assert kg["possible_reversals"] == kg["reversed_in_band"] == 9
        assert (kg["other_low"], kg["grams_in_band"]) == lows
        assert kg["district_fields_blank"] and kg["partial_linked_overlap"]
    assert interview["fewest_peers_for_reversals"] == 225
    assert exact["fewest_peers_for_reversals"] == 213


@pytest.mark.requires_s3
def test_held_joint_support_and_residence_sensitivities(held_audit):
    dual = held_audit["dual"]
    assert dual["mass_purchases"] == 21477
    assert (dual["quotes"], dual["cells"], dual["singletons"]) == (4390, 4381, 4372)
    assert (dual["with_district"], dual["with_purchases"]) == (1139, 3523)
    assert (dual["both"], dual["both_supported"]) == (923, 660)
    assert dual["flags"] == dual["supported_flags"] == 6
    assert dual["both_directions"] and dual["distinct_markets"] and dual["disjoint"]
    assert dual["equal_mass_different_bill"] and dual["equal_bill_different_mass"]
    for label, coverage in (("same_location", (686, 345)), ("exclude_new", (901, 604))):
        restricted = dual[label]
        assert (restricted["both"], restricted["both_supported"]) == coverage
        assert restricted["fewer_supported_flags"]
