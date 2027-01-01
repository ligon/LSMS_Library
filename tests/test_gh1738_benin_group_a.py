"""Benin #1738, Option 1. Exercise the generator before any household ID walk."""
from __future__ import annotations

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Benin._ import panel_ids as gen
from lsms_library.derivations import summary_for_frame
from lsms_library.local_tools import id_walk
from tests._held_checks import private_held_check
from tests.test_gh1738_benin_unlinked_panel_rosters import audited_group_a

OLD, NEW = "2018-19", "2021-22"
KEY = "Benin::panel_ids::same-key-roster-continuation"
STRATUM = "Benin::sample::region-milieu-stratum"
BOTH = KEY + "+" + STRATUM
HH = ["grappe", "menage"]
G = 98765  # invented cluster throughout the offline cases


def _fiction():
    """Native, one of two retained, and a perfect match at a different key."""
    c18 = pd.DataFrame({"grappe": G, "menage": [1, 2, 3], "s00q23a": "2018-12-11"})
    c21 = pd.DataFrame({
        "grappe": G, "menage": [1, 2, 4], "s00q23a": "2021-11-03",
        "PanelHH": ["Panel", " Non panel ", "Non panel"],
        "s00q07d": "Oui", "s00q07e": "Oui", "s00q08": ["selected", "replacement", "selected"],
    })
    r18 = pd.DataFrame({
        "grappe": G, "menage": [1, 2, 2, 3], "s01q00a": [1, 1, 2, 1],
        "s01q01": [1, 1, 2, 2], "s01q02": [1, 1, 2, 1],
        "s01q03c": [1970, 1978, 1980, 1990], "s01q04a": None,
    })
    r21 = pd.DataFrame({
        "grappe": G, "menage": [1, 2, 2, 2, 4], "membres__id": [1, 1, 2, 3, 1],
        "s01q00aa": [1, 1, 2, None, 1], "s01q01": [1, 1, None, 1, 2],
        "s01q02": [1, 1, None, 2, 1], "s01q03c": [1970, 1978, None, 1995, 1990],
        "s01q04a": None,
    })
    return c18, c21, r21, r18


def test_native_inference_and_cross_key_control_are_distinct():
    sources = _fiction()
    links, baseline, current, counts = gen.link(*sources)
    assert links == {"E2_98765001": "98765001", "E2_98765002": "98765002"}
    assert counts == dict(linked=2, group_a=1, own_id=1, panel_no_target=0,
                          recurring_non_panel=1, all_preloaded_left=0)
    assert len(baseline) == len(current) == 3
    rows = gen.group_a_continuations(*sources)
    assert set(rows.index) == {(G, 2, 1), (G, 2, 2)}  # leaver included, arrival excluded
    assert rows["s00q08"].eq("replacement").all()
    assert rows["members_2018"].eq(2).all()
    assert rows["s01q00a"].eq(rows["membres__id"]).all()
    # A perfect match to another same-grappe household cannot rescue the recurring key.
    sources[2].loc[1, ["s01q01", "s01q03c"]] = [2, 1990]
    assert gen.link(*sources)[0] == {"E2_98765001": "98765001"}


@pytest.mark.parametrize("increase,qualifies", [(0, False), (1, True), (5, True), (6, False)])
def test_stated_age_takes_precedence_and_the_bounds_are_inclusive(increase, qualifies):
    sources = _fiction()
    _, _, new, old = sources
    old.loc[1, "s01q04a"] = 50
    new.loc[1, "s01q04a"] = 50 + increase
    new["age"] = 53  # never use a downstream age that could already assume a link
    assert gen.link(*sources)[3]["group_a"] == int(qualifies)


def test_denominator_includes_unseen_baseline_members_and_all_preloads_must_fit():
    c18, c21, new, old = _fiction()
    larger = pd.concat([old, old.iloc[[2]].assign(s01q00a=4)], ignore_index=True)
    assert gen.group_a_continuations(c18, c21, new, larger).empty  # one out of three
    new.loc[2, "membres__id"] = 4  # even a departed preload must fit its own key
    assert gen.group_a_continuations(c18, c21, new, old).empty


def test_one_hit_needs_matching_heads_and_two_hits_do_not():
    sources = _fiction()
    new = sources[2]
    new.loc[1, "s01q02"] = 2
    assert gen.group_a_continuations(*sources).empty
    new.loc[3, "s01q02"] = 1  # an arrival can be the current head
    assert len(gen.group_a_continuations(*sources)) == 2
    new.loc[3, "s01q01"] = 2
    assert gen.group_a_continuations(*sources).empty
    new.loc[2, ["s01q00aa", "s01q01", "s01q02", "s01q03c"]] = [1, 2, 2, 1980]
    assert len(gen.group_a_continuations(*sources)) == 2


@pytest.mark.parametrize("field", ["s01q01", "s01q03c"])
def test_two_missing_answers_never_make_a_match(field):
    sources = _fiction()
    for roster in sources[2:]:
        roster[field] = roster[field].astype("Int64")
        roster.loc[1, field] = pd.NA
    assert gen.group_a_continuations(*sources).empty


def test_all_left_on_both_cover_flags_and_an_arrival_never_qualify():
    sources = _fiction()
    sources[2].loc[[0, 1], "s01q00aa"] = 2
    links, _, _, counts = gen.link(*sources)
    assert links == {} and counts["all_preloaded_left"] == 1 and counts["group_a"] == 0
    assert gen.all_preloaded_left(sources[2]) == {(G, 1), (G, 2)}
    sources[2].loc[[1, 2], "s01q00aa"] = pd.NA
    assert gen.group_a_continuations(*sources).empty


def test_row_order_index_labels_and_numeric_spellings_are_irrelevant():
    sources = _fiction()
    expected = gen.link(*sources)
    mixed = []
    for j, frame in enumerate(sources):
        shuffled = frame.sample(frac=1, random_state=37 + j).copy()
        shuffled.index = [0] * len(shuffled)
        if j % 2 == 0:
            for col in shuffled.columns.intersection(
                    [*HH, "membres__id", "s01q00aa", "s01q01", "s01q02", "s01q03c"]):
                shuffled[col] = shuffled[col].astype("Float64").astype("string")
        else:
            shuffled["menage"] = shuffled["menage"].astype("string").str.zfill(3)
        mixed.append(shuffled)
    assert gen.link(*mixed) == expected


@pytest.mark.parametrize("frame,col,value,message", [
    (0, "grappe", None, "blank grappe"),
    (1, "menage", 1001, "three-digit"),
    (1, "PanelHH", None, "PanelHH vocabulary"),
    (1, "PanelHH", "unknown", "PanelHH vocabulary"),
    (1, "s00q23a", None, "interview date"),
    (2, "s01q00aa", 1.5, "s01q00aa codes"),
    (2, "membres__id", None, "invalid membres__id"),
    (2, "s01q01", 3, "sex code"),
    (3, "s01q00a", "1.5", "invalid s01q00a"),
    (3, "s01q00a", "02", "duplicate member"),
    (3, "menage", 7, "roster and cover"),
])
def test_invalid_evidence_is_refused(frame, col, value, message):
    sources = _fiction()
    data = sources[frame]
    data[col] = data[col].astype(object)
    data.loc[1, col] = value
    with pytest.raises(AssertionError, match=message):
        gen.link(*sources)


def test_conflicting_covers_or_heads_are_never_resolved_by_row_order():
    c18, c21, new, old = _fiction()
    conflict = c21.iloc[[1]].assign(PanelHH="Panel")
    with pytest.raises(AssertionError, match="duplicate household cover"):
        gen.group_a_continuations(c18, pd.concat([c21, conflict]), new, old)
    new.loc[3, "s01q02"] = 1
    with pytest.raises(AssertionError, match="ambiguous household head"):
        gen.group_a_continuations(c18, c21, new, old)


def test_release_and_partition_drift_fail_before_publication(monkeypatch):
    monkeypatch.setattr(gen, "source_fingerprint", lambda path: "changed")
    with pytest.raises(AssertionError, match="source changed"):
        gen.reviewed_links()
    monkeypatch.setattr(gen, "_sources", _fiction)
    with pytest.raises(AssertionError, match="partition changed"):
        gen.reviewed_links()


def test_inputs_refuse_a_same_count_swap_onto_an_unrelated_nonpanel_key(monkeypatch):
    # A full invented tier exercises the production count guard unchanged.
    sources = tuple(pd.concat([frame.assign(grappe=G + n) for n in range(45)],
                              ignore_index=True) for frame in _fiction())
    monkeypatch.setattr(gen, "_sources", lambda: sources)
    links = set(gen.link(*sources)[0])
    monkeypatch.setattr(gen._m21, "_linked_ids", lambda: links)
    raw = gen.inputs_group_a(NEW)
    assert raw.index.nunique() == 45 and len(raw) == 90
    assert raw.index.get_level_values("i").str.startswith("E2_").all()
    assert not raw.attrs.get("id_converted")
    links.remove("E2_98765002")
    links.add("E2_98765004")
    with pytest.raises(AssertionError, match="disagrees with the crosswalk"):
        gen.inputs_group_a(NEW)


def test_registry_names_the_inference_and_rejects_the_other_wave():
    country = ll.Country("Benin")
    rec = country.derivations("panel_ids")[KEY]
    assert rec.waves == [NEW] and rec.columns == ["i"] and rec.rows is None
    # The registry loads the file by path into its own module.
    assert rec.function == "lsms_library.countries.Benin._.panel_ids:group_a_continuations"
    pd.testing.assert_frame_equal(rec.resolve()(*_fiction()), gen.group_a_continuations(*_fiction()))
    assert rec.resolve("inputs").__name__ == "inputs_group_a"
    assert {"PanelHH", "s00q08", "s01q00aa", "s01q00a", "membres__id"} <= set(rec.raw_variables)
    with pytest.raises(KeyError, match="2021-22 only"):
        country.derivation_inputs(KEY, wave=OLD)


def test_sample_refuses_a_half_update_or_a_cross_key_even_if_the_maps_agree(monkeypatch):
    links = gen.link(*_fiction())[0]
    panel, updated = gen.crosswalks(links)
    maps = {"updated_ids": updated, "panel_ids": panel}
    monkeypatch.setattr("lsms_library.country._read_crosswalk_json", lambda path, name: maps[name])
    assert gen._m21._linked_ids() == set(links)
    maps["panel_ids"] = {}
    with pytest.raises(ValueError, match="paired same-key") as caught:
        gen._m21._linked_ids()
    # The reader must be able to find both files and the way out.
    assert all(f"{name}.json" in str(caught.value) for name in maps)
    assert "remove" in str(caught.value)
    maps["panel_ids"], maps["updated_ids"] = gen.crosswalks({"E2_98765004": "98765003"})
    with pytest.raises(ValueError, match="paired same-key"):
        gen._m21._linked_ids()


def test_the_proxy_follows_the_link_and_the_key_the_flag_before_a_single_walk(monkeypatch):
    mapping = gen._m21
    links = gen.link(*_fiction())[0]
    monkeypatch.setattr(mapping, "_linked_ids", lambda: set(links))
    frame = pd.DataFrame({
        "t": NEW, "i": ["E2_98765004", "E2_98765002", "E2_98765001", "E2_98765005"],
        "PanelHH": ["Non panel", "Non panel", "Panel", "Panel"],
        "weight": [31., 43., 17., 13.], "panel_weight": [31., 43., 17., 13.],
        "strata": ["A", "B", "C", "D"],
    }).set_index(["t", "i"])
    out = mapping.sample(frame)
    assert out.index.equals(frame.index) and out["weight"].equals(frame["weight"])
    assert "PanelHH" not in out and "PanelHH" in frame
    assert out["Derivation"].tolist() == [STRATUM, BOTH, STRATUM, STRATUM]
    assert out["panel_weight"].notna().tolist() == [False, True, True, False]
    assert out["panel_weight"].iloc[1:3].tolist() == [43, 17]   # linked, flagged or not
    walked = id_walk(out, {OLD: {}, NEW: links}, state="raw")
    assert list(walked.index.get_level_values("i")) == [
        "E2_98765004", "98765002", "98765001", "E2_98765005"]
    walked.attrs.clear()
    pd.testing.assert_frame_equal(id_walk(walked, {OLD: {}, NEW: links}), walked)
    with pytest.raises(ValueError, match="unique raw"):
        mapping.sample(walked.assign(PanelHH="Panel"))
    with pytest.raises(ValueError, match="known PanelHH"):
        mapping.sample(frame.assign(PanelHH=pd.NA))
    with pytest.raises(ValueError, match="unique raw"):
        mapping.sample(pd.concat([frame, frame.iloc[[1]]]))
    assert mapping.sample(frame.assign(strata=None))["Derivation"].iloc[1] == KEY


@pytest.mark.requires_s3
class TestReviewedRelease:
    @pytest.fixture(scope="class")
    @private_held_check
    def evidence(self):
        c18, c21, r21, r18 = gen._sources()
        strict = audited_group_a(c18, c21, r18, r21)
        return c18, c21, r21, r18, strict

    @private_held_check
    def test_high_tier_is_exact_before_the_walk_and_safe_on_the_full_panel(self, evidence):
        c18, c21, r21, r18, strict = evidence
        links, baseline, current, counts = gen.link(c18, c21, r21, r18)
        assert counts == gen.EXPECTED and (len(baseline), len(current)) == (8012, 8032)
        assert links == gen.reviewed_links()
        # Rebuild the pre-ruling population independently, including the anti-link.
        pre = r21[r21["s01q00aa"].notna()]
        left = pre["s01q00aa"].eq(2).groupby([pre[col] for col in HH]).all()
        gone = set(left[left].index)
        earlier = set(zip(c18.grappe, c18.menage))
        panel = set(zip(c21.grappe[c21.PanelHH == "Panel"], c21.menage[c21.PanelHH == "Panel"]))
        native = (earlier & panel) - gone
        assert len(native) == 6815 and len(earlier & panel & gone) == 63
        assert strict <= earlier and strict.isdisjoint(panel | gone)
        assert len(earlier.intersection(zip(c21.grappe, c21.menage)) - panel - strict) == 71
        expected = {f"{int(g)}{int(m):03d}" for g, m in native | strict}
        assert links == {"E2_" + key: key for key in expected}
        assert set(links) <= current and expected <= baseline and expected.isdisjoint(current)
        assert len((current - set(links)) | expected) == len(current)
        # Same comparison after permutation and a change of identifier representation.
        shuffled = []
        for j, source in enumerate((c18, c21, r21, r18)):
            frame = source.sample(frac=1, random_state=j).reset_index(drop=True)
            for col in frame.columns.intersection([*HH, "membres__id", "s01q00a"]):
                frame[col] = frame[col].astype("string")
            shuffled.append(frame)
        assert gen.link(*shuffled) == (links, baseline, current, counts)

    @private_held_check
    def test_registered_inputs_are_the_exact_preloads_with_both_sources(self, evidence):
        c18, c21, r21, r18, strict = evidence
        country = ll.Country("Benin")
        inputs = country.derivation_inputs(KEY, wave=NEW)
        assert set(country.derivations()[KEY].raw_variables) <= set(inputs)
        assert len(inputs) == 252 and inputs.index.names == ["t", "i"]
        assert inputs.attrs["id_converted"] and set(inputs.index.get_level_values("t")) == {NEW}
        assert set(inputs.index.get_level_values("i")) == {f"{int(g)}{int(m):03d}" for g, m in strict}
        assert set(zip(inputs.grappe, inputs.menage)) == strict
        # Check exact member identity, cover flags (including replacement) and answers.
        person = [*HH, "membres__id"]
        answers = ["s01q01", "s01q02", "s01q03c", "s01q04a"]
        flags = ["PanelHH", "s00q07d", "s00q07e", "s00q08", "s00q23a"]
        keep = r21["s01q00aa"].notna() & pd.MultiIndex.from_frame(r21[HH]).isin(strict)
        expected = r21.loc[keep, [*person, "s01q00aa", *answers]].merge(
            c21[[*HH, *flags]], on=HH, validate="many_to_one")
        prior = r18[[*HH, "s01q00a", *answers]].merge(
            c18[[*HH, "s00q23a"]], on=HH, validate="many_to_one")
        expected = expected.merge(prior, left_on=person, right_on=[*HH, "s01q00a"],
                                  suffixes=("", "_2018"), validate="one_to_one")
        # The group keys are canonical integers. Keep every survey answer
        # at its original precision, including the baseline's integer codes.
        expected = expected.astype({col: "int64" for col in HH}).set_index(person).sort_index()
        actual = inputs.set_index(person, verify_integrity=True).sort_index()
        pd.testing.assert_frame_equal(actual[expected.columns], expected, check_exact=True)
        assert actual["s00q08"].astype("string").str.contains("remplacement", case=False).any()
        assert actual["PanelHH"].astype("string").str.strip().eq("Non panel").all()
        assert actual["members_2018"].eq(r18.groupby(HH).size().reindex(
            actual.index.droplevel("membres__id")).to_numpy()).all()
        for year, roster in [("2018", r18), ("2021", r21[~r21.s01q00aa.eq(2)])]:
            heads = roster.loc[roster.s01q02.eq(1)].set_index(HH)["s01q01"]
            expected_sex = heads.reindex(actual.index.droplevel("membres__id"))
            pd.testing.assert_series_equal(actual["head_sex_" + year].reset_index(drop=True),
                                           expected_sex.reset_index(drop=True),
                                           check_names=False, check_dtype=False)
        # Loss of attrs must not permit a second rename.
        copy = inputs.copy()
        copy.attrs.clear()
        pd.testing.assert_frame_equal(id_walk(copy, country.updated_ids), inputs)

    @private_held_check
    def test_wave_country_and_feature_have_the_same_mask_and_baseline(self, evidence):
        c18, _, _, _, strict = evidence
        country = ll.Country("Benin")
        inferred = {f"{int(g)}{int(m):03d}" for g, m in strict}
        raw = country[NEW].grab_data("sample")
        assert raw.index.get_level_values("i").str.startswith("E2_").all()
        assert set(raw[raw.Derivation.eq(BOTH)].index.get_level_values("i")) == {
            "E2_" + key for key in inferred}
        assert raw.loc[raw.Derivation.eq(BOTH), "panel_weight"].eq(
            raw.loc[raw.Derivation.eq(BOTH), "weight"]).all()
        sample = country.sample()
        assert len(sample) == 16044 and sample.index.is_unique and "PanelHH" not in sample
        assert summary_for_frame(sample, "Benin", "sample")[KEY]["rows"] == 45
        assert summary_for_frame(sample, "Benin", "sample")[STRATUM]["rows"] == len(sample)
        earlier, later = (sample.xs(wave, level="t") for wave in (OLD, NEW))
        assert set(later[later.Derivation.eq(BOTH)].index) == inferred
        assert earlier.Derivation.eq(STRATUM).all()
        assert len(earlier) == 8012 and len(later) == 8032
        assert earlier.index.intersection(later.index).size == 6860
        served = later.loc[sorted(inferred), "panel_weight"].astype(float)
        assert later["panel_weight"].notna().sum() == 6860 and served.notna().all()
        # CONTENTS.org, "Their =panel_weight= is their =poids=": mean and share of the total.
        assert served.mean() == pytest.approx(1.3505, abs=1e-4)
        assert served.sum() / later["panel_weight"].sum() == pytest.approx(0.00886, abs=1e-5)
        weights = gen._read(OLD, "ehcvm_ponderations_ben2018.dta", convert_categoricals=False)
        joined = c18[HH].merge(weights[["grappe", "hhweight"]], on="grappe", validate="many_to_one")
        baseline = pd.Series(joined.hhweight.to_numpy(), index=[
            f"{int(g)}{int(m):03d}" for g, m in zip(joined.grappe, joined.menage)])
        for col in ("weight", "panel_weight"):
            pd.testing.assert_series_equal(earlier[col].astype(float).sort_index(),
                                           (baseline / baseline.mean()).sort_index(), check_names=False)
        # Check every household after both the single-wave and Feature paths.
        subset = country.sample(waves=[NEW]).xs(NEW, level="t")
        pd.testing.assert_frame_equal(later.sort_index(), subset.sort_index(), check_dtype=False)
        feature = ll.Feature("sample")(["Benin"]).xs("Benin", level="country")
        pd.testing.assert_frame_equal(sample.sort_index(), feature.reorder_levels(
            sample.index.names).sort_index()[sample.columns], check_dtype=False)
