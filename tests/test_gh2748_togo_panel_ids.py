"""GH #2748: Togo panel household linkage across 2018 (EHCVM-1) and 2021-22 (EHCVM-2).

Source-free tests pin the committed Design-A crosswalk (``panel_ids.json`` and
``updated_ids.json``), single-pass ``id_walk`` safety on synthetic ``syn_hh_*`` IDs,
``panel_ids.py`` linkage rules and hazard guards, ``Makefile`` GH #914 hygiene,
``derivations.yml`` / ``sampling.yml`` / ``data_scheme.yml`` wiring, and
``_BUILD_TRANSFORMS`` closure coupling.

Held-data tests (``@pytest.mark.requires_s3``) load each raw source and multi-wave
table ONCE via module-scoped fixtures and verify exact linkage counts, roster
continuity against a same-grappe control, ``check_panel_consistency``, ``panel_weight``
masking, and longitudinal household overlap across ``sample``, ``household_roster``,
``food_acquired``, ``food_expenditures``, ``consumption``, ``plot_features``, ``crop_production``,
and ``nonfood_expenditures``.
"""
from __future__ import annotations

import importlib
import importlib.util
import json
import re
import subprocess
import sys
import warnings
from collections import Counter

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import paths
from lsms_library.country import _read_crosswalk_json
from lsms_library.local_tools import _walk_partition, get_dataframe, id_walk
from lsms_library.paths import countries_root

C_DIR = countries_root() / "Togo" / "_"
OLD, NEW = "2018", "2021-22"
PREFIX = "E2_"

#: The weights flag alone, then the committed links after the 29 names.
FLAGGED = 4044
LINKED = 4069
#: Corrected by name, the people decide (maintainer, 2026-12-31).
RELINKED = {(48, 8): (48, 11), (76, 15): (76, 5), (377, 1): (377, 3), (470, 3): (470, 7)}
UNLINKED = (470, 7)
#: The weights flag of each household linked to another number, and the 2018 household of
#: its own number, if any.
RELINKED_FLAG = {(48, 8): 1, (76, 15): 2, (377, 1): 2, (470, 3): 1}
#: 2021-22 households that share exact dates with another 2018 number and stay unlinked.
SPLIT_OFFS = [(378, 15), (387, 14), (388, 3)]
#: panel == 2 and linked to the same number: (combinations of sex and exact birth date in
#: both rosters, usable combinations born before 2020 in 2021-22). Twins count once.
SAME_PEOPLE = {
    (24, 5): (3, 5), (32, 8): (3, 5), (44, 2): (2, 5), (50, 1): (2, 3), (55, 2): (5, 7),
    (55, 6): (3, 7), (91, 1): (4, 6), (95, 3): (2, 6), (147, 6): (3, 3), (152, 5): (3, 4),
    (178, 8): (2, 3), (324, 1): (2, 2), (326, 2): (5, 7), (392, 6): (2, 3),
    (405, 10): (2, 4), (414, 2): (2, 4), (415, 2): (2, 5), (416, 8): (3, 4),
    (435, 6): (2, 2), (446, 5): (3, 4), (470, 4): (2, 2), (477, 9): (2, 2),
    (501, 8): (2, 4), (539, 6): (2, 5),
}
PANEL_BOTH = 3935
PONDERATIONS_AGAINST_COVER = 109
COVER_EXCLUDED_BY_PONDERATIONS = 431
COVER_NO_TARGET = 11
RECURRING_NON_PANEL = 966
NEW_NON_PANEL = 1010
FLAG_OWN_ID = 2418
OWN_ID = 2393

SYNTHETIC_HH_IDS = ("syn_hh_01", "syn_hh_02", "syn_hh_03")
SYNTHETIC_EA_IDS = ("syn_ea_01", "syn_ea_02")
# Also covers the numeric examples in the #1575 strata and #1697 wave tests.
SYNTHETIC_GRAPPES = (9901, 9902, 9903, 9904)


def _bare(key):
    return f"{key[0]}0{key[1]:02d}"


def _committed():
    updated = _read_crosswalk_json(C_DIR / "updated_ids.json", "updated_ids")
    panel = _read_crosswalk_json(C_DIR / "panel_ids.json", "panel_ids")
    assert updated.keys() == {OLD, NEW}
    return updated, panel


def _generator():
    """Import ``Togo/_/panel_ids.py`` without running ``__main__``."""
    spec = importlib.util.spec_from_file_location("togo_panel_ids_for_test", C_DIR / "panel_ids.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _mapping_2021():
    """Import ``Togo/2021-22/_/mapping.py`` by path."""
    path = countries_root() / "Togo" / NEW / "_" / "mapping.py"
    spec = importlib.util.spec_from_file_location("togo_2021_mapping_for_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ---------------------------------------------------------------------------
# Source-free tests
# ---------------------------------------------------------------------------


class TestCommittedCrosswalk:

    def test_shape_and_bijection_of_committed_json(self):
        updated, panel = _committed()
        assert updated[OLD] == {}
        assert len(updated[NEW]) == LINKED
        assert panel == {f"{NEW},{k}": f"{OLD},{v}" for k, v in updated[NEW].items()}

    def test_every_link_is_same_key_but_four_and_bijective(self):
        links = _committed()[0][NEW]
        assert {k: v for k, v in links.items() if k != PREFIX + v} == {
            PREFIX + _bare(k): _bare(v) for k, v in RELINKED.items()}
        assert not [v for v in links.values() if v.startswith(PREFIX)]
        assert len(links) == len(set(links.values()))

    def test_the_households_corrected_by_name(self):
        links = _committed()[0][NEW]
        assert {k: links.get(PREFIX + _bare(k)) for k in RELINKED} == {
            k: _bare(v) for k, v in RELINKED.items()}
        # 2021-22's own 48-11 and 470-7 are other families, and nobody has 2018's 48-8,
        # 377-1 or 470-3.
        assert not {"E2_48011", "E2_470007"} & links.keys()
        assert not {"48008", "377001", "470003"} & set(links.values())
        assert not [k for k in SAME_PEOPLE if links.get(PREFIX + _bare(k)) != _bare(k)]
        assert not [k for k in SPLIT_OFFS if PREFIX + _bare(k) in links]

    def test_a_walk_moves_the_relinked_households_and_no_other(self):
        """48-8 becomes 48011 and 470-3 470007, beside E2_48011 and E2_470007, which stay."""
        ids = ["E2_48008", "E2_48011", "E2_470003", "E2_24005", "E2_470007", "E2_76015", "E2_377001"]
        frame = pd.DataFrame({"x": range(8)}, index=pd.MultiIndex.from_tuples(
            [(NEW, k) for k in ids] + [(OLD, "48011")], names=["t", "i"]))
        once = id_walk(frame, _committed()[0])
        assert list(once.index.get_level_values("i")) == [
            "48011", "E2_48011", "470007", "24005", "E2_470007", "76005", "377003", "48011"]
        once.attrs = {}
        pd.testing.assert_frame_equal(id_walk(once, _committed()[0]), once)

    def test_single_pass_walk_partition_has_no_chain(self):
        links = _committed()[0][NEW]
        raw_only, walked_only, chained = _walk_partition(links)
        assert not chained
        assert raw_only == links.keys()
        assert walked_only == set(links.values())

    def test_synthetic_id_walk_uniqueness_and_idempotence(self):
        syn_links = {
            f"{PREFIX}{SYNTHETIC_HH_IDS[0]}": SYNTHETIC_HH_IDS[0],
            f"{PREFIX}{SYNTHETIC_HH_IDS[1]}": SYNTHETIC_HH_IDS[1],
        }
        syn_updated = {OLD: {}, NEW: syn_links}
        unlinked = f"{PREFIX}{SYNTHETIC_HH_IDS[2]}"
        idx = pd.MultiIndex.from_tuples(
            [
                (NEW, f"{PREFIX}{SYNTHETIC_HH_IDS[0]}"),
                (NEW, f"{PREFIX}{SYNTHETIC_HH_IDS[1]}"),
                (NEW, unlinked),
                (OLD, SYNTHETIC_HH_IDS[0]),
                (OLD, SYNTHETIC_HH_IDS[2]),
            ],
            names=["t", "i"],
        )
        df = pd.DataFrame({"val": [1.0, 2.0, 3.0, 4.0, 5.0]}, index=idx)
        once = id_walk(df, syn_updated)
        assert once.index.is_unique
        assert list(once.index.get_level_values("i")) == [
            SYNTHETIC_HH_IDS[0],
            SYNTHETIC_HH_IDS[1],
            unlinked,
            SYNTHETIC_HH_IDS[0],
            SYNTHETIC_HH_IDS[2],
        ]
        twice = id_walk(once.copy(), syn_updated)
        pd.testing.assert_frame_equal(twice, once)
        fresh = once.copy()
        fresh.attrs = {}
        pd.testing.assert_frame_equal(id_walk(fresh, syn_updated), once)

    def test_generator_passes_committed_crosswalk(self):
        original_path = sys.path.copy()
        gen = _generator()
        assert sys.path == original_path
        links = _committed()[0][NEW]
        targets = set(links.values())
        gen.check_single_pass(
            links,
            baseline=targets | {SYNTHETIC_HH_IDS[0]},
            current=set(links) | {PREFIX + SYNTHETIC_HH_IDS[0]},
        )

    @pytest.mark.parametrize(
        "hazard,message",
        [
            ("chain", "chained"),
            ("occupied", "held by a 2021-22 household"),
            ("shared target", "claim one 2018 household"),
            ("not a 2018 household", "not a 2018 household"),
            ("absent source", "source is not a 2021-22 household"),
            ("not the same key", "not the same"),
        ],
    )
    def test_generator_refuses_each_hazard(self, hazard, message):
        gen = _generator()
        links = {
            f"{PREFIX}{SYNTHETIC_HH_IDS[0]}": SYNTHETIC_HH_IDS[0],
            f"{PREFIX}{SYNTHETIC_HH_IDS[1]}": SYNTHETIC_HH_IDS[1],
        }
        baseline = {SYNTHETIC_HH_IDS[0], SYNTHETIC_HH_IDS[1]}
        current = set(links)
        if hazard == "chain":
            links = {
                f"{PREFIX}{PREFIX}{SYNTHETIC_HH_IDS[0]}": f"{PREFIX}{SYNTHETIC_HH_IDS[0]}",
                f"{PREFIX}{SYNTHETIC_HH_IDS[0]}": SYNTHETIC_HH_IDS[0],
            }
            baseline = {f"{PREFIX}{SYNTHETIC_HH_IDS[0]}", SYNTHETIC_HH_IDS[0]}
            current = set(links)
        elif hazard == "occupied":
            current = current | {SYNTHETIC_HH_IDS[0]}
        elif hazard == "shared target":
            links = {**links, f"{PREFIX}{SYNTHETIC_HH_IDS[2]}": SYNTHETIC_HH_IDS[0]}
        elif hazard == "not a 2018 household":
            baseline = {SYNTHETIC_HH_IDS[0]}
        elif hazard == "absent source":
            current = {f"{PREFIX}{SYNTHETIC_HH_IDS[0]}"}
        elif hazard == "not the same key":
            links = {f"{PREFIX}{SYNTHETIC_HH_IDS[0]}": SYNTHETIC_HH_IDS[1]}
        with pytest.raises(AssertionError, match=message) as exc:
            gen.check_single_pass(links, baseline, current)
        assert not any(identifier in str(exc.value) for identifier in SYNTHETIC_HH_IDS)

    def test_generator_link_rule_on_synthetic_frames(self):
        gen = _generator()
        g1, g2, g3, g4 = SYNTHETIC_GRAPPES
        old = pd.DataFrame({"grappe": [g1, g1, g2, g3], "menage": [1, 2, 1, 1]})
        new = pd.DataFrame(
            {
                "grappe": [g1, g1, g2, g3, g3, g4],
                "menage": [1, 2, 1, 1, 9, 1],
                "PanelHH": [
                    "Ménage panel",
                    "Ménage non-panel",
                    "Ménage panel",
                    "Ménage non-panel",
                    "Ménage panel",
                    "Ménage non-panel",
                ],
            }
        )
        weights = pd.DataFrame(
            {
                "grappe": [g1, g1, g2, g3, g3, g4],
                "menage": [1, 2, 1, 1, 9, 1],
                "panel": [1, 1, 2, 2, 2, 2],
            }
        )
        links, baseline, current, counts = gen.link(old, new, weights)
        assert links == {f"{PREFIX}{g1}001": f"{g1}001", f"{PREFIX}{g1}002": f"{g1}002"}
        assert counts == {
            "linked": 2,
            "panel_both": 1,
            "ponderations_panel_against_cover_flag": 1,
            "ponderations_panel_no_target": 0,
            "cover_panel_excluded_by_ponderations": 1,
            "cover_panel_no_target": 1,
            "recurring_non_panel": 1,
            "new_non_panel": 1,
            "linked_by_people": 0,
            "other_people": 0,
            "linked_by_name": 0,
            "own_id": 4,
        }
        assert gen.cover_panel_excluded_by_ponderations(old, new, weights) == {(g2, 1)}
        assert gen.ponderations_panel_against_cover_flag(old, new, weights) == {(g1, 2)}
        gen.check_single_pass(links, baseline, current)

        bad_w = weights.copy()
        bad_w.loc[0, "panel"] = 3
        with pytest.raises(AssertionError, match="panel codes changed"):
            gen.link(old, new, bad_w)

        with pytest.raises(AssertionError, match="panel codes changed"):
            gen.link(old, new, weights.assign(panel=weights.panel + 0.5))

        for field in ("grappe", "menage"):
            for position, source in enumerate((old, new, weights)):
                inputs = [old, new, weights]
                inputs[position] = source.assign(**{field: source[field] + 0.5})
                with pytest.raises(AssertionError, match="finite integers"):
                    gen.link(*inputs)

        bad_c = new.copy()
        bad_c.loc[0, "PanelHH"] = "Oui"
        with pytest.raises(AssertionError, match="PanelHH vocabulary"):
            gen.link(old, bad_c, weights)


def _named_covers(key, panel, others=()):
    """Covers holding one named household, whose people the names speak of."""
    keys = [key, *others, (9901, 1), (9901, 2)]
    old = pd.DataFrame(keys, columns=["grappe", "menage"])
    flags = [panel] + [2] * len(others) + [1, 2]
    label = {1: "Ménage panel", 2: "Ménage non-panel"}
    return old, old.assign(PanelHH=[label[f] for f in flags]), old.assign(panel=flags)


class TestNames:
    """Each name changes the outcome of the flag, on covers without the survey's answers."""

    def test_the_names_are_the_ruled_ones(self):
        gen = _generator()
        assert gen.LINKED_BY_PEOPLE == RELINKED
        assert gen.OTHER_PEOPLE == {UNLINKED}
        assert gen.LINKED_BY_NAME == SAME_PEOPLE.keys()

    @pytest.mark.parametrize("key", sorted(SAME_PEOPLE), ids=_bare)
    def test_same_people(self, key, monkeypatch):
        gen = _generator()
        frames = _named_covers(key, 2)
        links, baseline, current, counts = gen.link(*frames)
        gen.check_single_pass(links, baseline, current)
        assert links[PREFIX + _bare(key)] == _bare(key)
        assert (counts["linked"], counts["linked_by_name"]) == (2, 1)
        with pytest.raises(AssertionError, match="review the names"):
            gen.link(*_named_covers(key, 1))           # the flag links it already
        monkeypatch.setattr(gen, "LINKED_BY_NAME", gen.LINKED_BY_NAME - {key})
        assert PREFIX + _bare(key) not in gen.link(*frames)[0]

    def test_other_people(self, monkeypatch):
        gen = _generator()
        frames = _named_covers(UNLINKED, 1)
        links, _, _, counts = gen.link(*frames)
        assert "E2_470007" not in links and counts["other_people"] == 1
        with pytest.raises(AssertionError, match="review the names"):
            gen.link(*_named_covers(UNLINKED, 2))      # the flag does not link it
        monkeypatch.setattr(gen, "OTHER_PEOPLE", frozenset())
        assert gen.link(*frames)[0]["E2_470007"] == "470007"

    @pytest.mark.parametrize("key", sorted(RELINKED), ids=_bare)
    def test_linked_by_people(self, key, monkeypatch):
        gen = _generator()
        target, flag = RELINKED[key], RELINKED_FLAG[key]
        raw = PREFIX + _bare(key)
        old, cover, weights = _named_covers(key, flag, others=[target])
        # 2018 has no 76-15. 2021-22 has no 76-5 or 377-3.
        if key == (76, 15):
            old = old.iloc[1:]
        if target in {(76, 5), (377, 3)}:
            cover, weights = cover.drop(index=1), weights.drop(index=1)
        links, baseline, current, counts = gen.link(old, cover, weights)
        gen.check_single_pass(links, baseline, current)
        assert links[raw] == _bare(target) and PREFIX + _bare(target) not in links
        assert (counts["linked"], counts["linked_by_people"]) == (2, 1)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {k: v for k, v in RELINKED.items() if k != key})
        with pytest.raises(AssertionError, match="nor one of LINKED_BY_PEOPLE"):
            gen.check_single_pass(links, baseline, current)
        assert gen.link(old, cover, weights)[0].get(raw) == (_bare(key) if flag == 1 else None)

    def test_two_households_cannot_claim_one(self, monkeypatch):
        """470-3 can have 470007 only because 2021-22's 470-7 is unlinked, by name."""
        gen = _generator()
        frames = _named_covers((470, 3), 1, others=[(470, 7)])
        frames[2]["panel"] = [1, 1, 1, 2]
        gen.check_single_pass(*gen.link(*frames)[:3])
        monkeypatch.setattr(gen, "OTHER_PEOPLE", frozenset())
        with pytest.raises(AssertionError, match="claim one 2018 household"):
            gen.check_single_pass(*gen.link(*frames)[:3])


def _invented_covers():
    old = pd.DataFrame({"grappe": SYNTHETIC_GRAPPES[:2], "menage": [1, 2]})
    new = old.assign(PanelHH=["Ménage panel", "Ménage non-panel"])
    return old, new, old.assign(panel=[1, 2])


class TestCoordinateChecks:
    @pytest.mark.parametrize("position", [0, 1, 2], ids=["baseline", "followup", "weights"])
    def test_bad_coordinates_and_duplicates_fail_in_all_three_readers(self, position):
        gen = _generator()
        for reader in (gen.link, gen.cover_panel_excluded_by_ponderations,
                       gen.ponderations_panel_against_cover_flag):
            frames = list(_invented_covers())
            source = frames[position]
            frames[position] = pd.concat([source, source.iloc[:1]])
            with pytest.raises(AssertionError, match="duplicate household"):
                reader(*frames)
            for field in ("grappe", "menage"):
                for invalid in (True, np.bool_(True), 0, -1, 1.25, np.inf, None, pd.NA,
                                np.nan, "1.0", "artificial-field"):
                    bad = source[field].astype(object)
                    bad.iloc[0] = invalid
                    frames[position] = source.assign(**{field: bad})
                    with pytest.raises(AssertionError, match="positive finite integers") as exc:
                        reader(*frames)
                    safe = "artificial-field" not in str(exc.value) and exc.value.__context__ is None
                    assert safe

    def test_overwidth_alias_and_formatter_collision_across_waves(self, monkeypatch):
        gen = _generator()
        old, new, weights = _invented_covers()
        x, y = SYNTHETIC_GRAPPES[:2]
        old = old.assign(grappe=[100*x + 1, y])
        # Different pairs have identical spellings under minimum-width padding.
        assert gen._id_2018(100*x + 1, 1) == gen._id_2018(x, 1001)
        for m in (100, 1001):
            with pytest.raises(AssertionError, match="two-digit"):
                gen.link(old, new.assign(menage=[m, 2]), weights.assign(menage=[m, 2]))

        # Even a future formatter that aliases two valid keys must fail closed.
        spell = gen._id_2018
        monkeypatch.setattr(gen, "_id_2018", lambda g, m: spell(x if g == 100*x + 1 else g, m))
        for reader in (gen.link, gen.cover_panel_excluded_by_ponderations,
                       gen.ponderations_panel_against_cover_flag):
            with pytest.raises(AssertionError, match="distinct coordinates"):
                reader(old, new, weights)

    def test_exact_pairs_and_weight_alignment(self):
        gen = _generator()
        old, new, weights = _invented_covers()
        old, new, weights = (df.assign(menage=[99.0, 2.0]) for df in (old, new, weights))
        expected = gen.link(old, new, weights)
        assert len(expected[0]) == 1
        assert gen.link(old.iloc[::-1], new.iloc[::-1], weights) == expected
        for reader in (gen.link, gen.cover_panel_excluded_by_ponderations,
                       gen.ponderations_panel_against_cover_flag):
            with pytest.raises(AssertionError, match="key set"):
                reader(old, new, weights.assign(menage=[1, 2]))
            with pytest.raises(AssertionError, match="panel codes"):
                reader(old, new, weights.assign(panel=[True, 2]))
            with pytest.raises(AssertionError, match="PanelHH vocabulary"):
                reader(old, new.assign(PanelHH=[None, gen.COVER_NON_PANEL]), weights)
            with pytest.raises(AssertionError, match="duplicate household columns"):
                reader(old, new, pd.concat([weights, weights[["panel"]]], axis=1))

    @pytest.mark.parametrize("drift", ["partition", "baseline"])
    def test_release_drift_is_private_and_prevents_writes(self, drift, monkeypatch, capsys):
        gen = _generator()
        counts = gen.EXPECTED.copy()
        if drift == "partition":
            counts["artificial-field"] = 1
        baseline = {f"artificial-field-{n}" for n in range(6171 if drift == "partition" else 6170)}
        monkeypatch.setattr(gen, "_sources", _invented_covers)
        monkeypatch.setattr(gen, "link", lambda *args: ({}, baseline, set(), counts))
        monkeypatch.setattr(gen, "write", lambda links: pytest.fail("unexpected publication"))
        with pytest.raises(AssertionError, match="release partition changed") as exc:
            gen.main()
        captured = capsys.readouterr()
        safe = "artificial-field" not in str(exc.value) and not captured.out and not captured.err
        assert safe

    def test_generator_reads_only_the_fields_it_needs(self, monkeypatch):
        gen = _generator()
        keys = ["grappe", "menage"]
        calls = []

        def reader(path, *, columns, convert_categoricals):
            calls.append((path.name, columns, convert_categoricals))

        monkeypatch.setattr(gen, "get_dataframe", reader)
        gen._sources()
        assert calls == [
            ("s00_me_tgo2018.dta", keys, False),
            ("s00_me_tgo2021.dta", keys + ["PanelHH"], True),
            ("ehcvm_ponderations_tgo2021.dta", keys + ["panel"], False),
        ]


class TestMakefileAndConfig:

    def test_scheme_mapping_and_sample_panel_weight_mask(self, monkeypatch, tmp_path):
        scheme_text = (C_DIR / "data_scheme.yml").read_text(encoding="utf-8")
        assert any(line.strip().startswith("panel_ids:") for line in scheme_text.splitlines())
        assert "panel_weight: float" in scheme_text

        m21 = _mapping_2021()
        assert m21.ID_PREFIX == PREFIX
        linked_syn = f"{PREFIX}{SYNTHETIC_HH_IDS[0]}"
        unlinked_syn = f"{PREFIX}{SYNTHETIC_HH_IDS[1]}"
        monkeypatch.setattr(paths, "data_root", lambda country: tmp_path / country)
        private = tmp_path / "Togo" / "_"
        private.mkdir(parents=True)
        (private / "panel_ids.json").write_text(
            json.dumps({f"{NEW},{linked_syn}": f"{OLD},{SYNTHETIC_HH_IDS[0]}"}), encoding="utf-8"
        )
        # A private rename may give a replacement a fresh id. Only the
        # membership map decides which of the two weights to keep.
        (private / "updated_ids.json").write_text(
            json.dumps({NEW: {linked_syn: SYNTHETIC_HH_IDS[0], unlinked_syn: SYNTHETIC_HH_IDS[2]}}),
            encoding="utf-8",
        )

        frame = pd.DataFrame(
            {
                "v": [SYNTHETIC_EA_IDS[0], SYNTHETIC_EA_IDS[1]],
                "strata": ["Invented Hill Rural", "Invented Coast Urbain"],
                "Rural": ["Rural", "Urban"],
                "weight": [2.0, 4.0],
                "panel_weight": [2.0, 4.0],
                "WeightsPanel": [1, 1],
            },
            index=pd.MultiIndex.from_tuples(
                [(linked_syn, NEW), (unlinked_syn, NEW)], names=["i", "t"]
            ),
        )
        out = m21.sample(frame)
        assert out.loc[(linked_syn, NEW), "panel_weight"] == 2.0
        assert pd.isna(out.loc[(unlinked_syn, NEW), "panel_weight"])
        assert out["weight"].notna().all() and "WeightsPanel" not in out
        # A household linked against the survey's flag has no panel weight (GH #2748).
        against = m21.sample(frame.assign(WeightsPanel=[2, 1]))
        assert against["panel_weight"].isna().all() and against["weight"].notna().all()
        with pytest.raises(ValueError, match="must be 1 or 2"):
            m21.sample(frame.assign(WeightsPanel=[None, 1]))
        # Without the weights file there is no proxy to mask.
        assert "panel_weight" not in m21.sample(
            frame.drop(columns=["weight", "panel_weight", "WeightsPanel"]))

    def test_derivations_and_sampling_registered(self):
        from lsms_library.derivations import derivation_records, resolve_callable
        from lsms_library.sampling import sampling_records

        recs = derivation_records("Togo")
        for key, fn_name in (
            ("Togo::panel_ids::cover-panel-flag-excluded-by-ponderations", "cover_panel_excluded_by_ponderations"),
            ("Togo::panel_ids::ponderations-panel-linked-against-cover-flag", "ponderations_panel_against_cover_flag"),
            ("Togo::panel_ids::linked-by-people-not-number", "linked_by_people"),
            ("Togo::panel_ids::other-people-not-linked", "other_people"),
            ("Togo::panel_ids::same-people-linked-by-name", "linked_by_name"),
        ):
            rec = recs[key]
            assert rec.rows == 0 and list(rec.waves) == [NEW] and rec.table == "panel_ids"
            assert resolve_callable(rec.function).__name__ == fn_name
            assert callable(resolve_callable(rec.inputs))

        samp = sampling_records("Togo")
        panel_meta = samp[NEW]["panel"]
        assert panel_meta["household_continuity"] == "rotating-panel"
        assert panel_meta["cluster_id_continuity"] == "stable"
        assert "4,044" in panel_meta["cluster_id_note"] and "4,069" in panel_meta["cluster_id_note"]

    def test_makefile_gh914_and_wave_script_recipes(self):
        mk_text = (C_DIR / "Makefile").read_text(encoding="utf-8")
        assert ".PHONY: all panel-ids clean" in mk_text

        for lineno, line in enumerate(mk_text.splitlines(), 1):
            if line.startswith("#") or not line.strip():
                continue
            target_part = line.split(":", 1)[0] if ":" in line else ""
            assert not re.search(r"\b(panel_ids|updated_ids)\.json\b", target_part), (
                f"Togo/_/Makefile:{lineno} declares JSON as rule target: {line}"
            )
            if line.startswith("\t") and "rm " in line and ".json" in line:
                assert not re.search(r"\b(panel_ids|updated_ids)\.json\b", line), (
                    f"Togo/_/Makefile:{lineno} deletes committed JSON: {line}"
                )

        script_text = (C_DIR / "panel_ids.py").read_text(encoding="utf-8")
        for bad in (
            "open('panel_ids.json'",
            'open("panel_ids.json"',
            "open('updated_ids.json'",
            'open("updated_ids.json"',
        ):
            assert bad not in script_text

        for table in (
            "crop_production",
            "livestock",
            "nonfood_expenditures",
            "people_last7days",
            "plot_features",
            "plot_inputs",
            "plot_labor",
        ):
            assert f"../%/_/{table}.parquet: ../%/_/{table}.py" in mk_text

        proc_regen = subprocess.run(
            ["make", "-n", "panel-ids"], cwd=C_DIR, capture_output=True, text=True, timeout=60
        )
        assert proc_regen.returncode == 0 and "panel_ids.py" in proc_regen.stdout

        for target in ("panel_ids.json", "updated_ids.json"):
            proc = subprocess.run(
                ["make", "-n", target], cwd=C_DIR, capture_output=True, text=True, timeout=60
            )
            assert proc.returncode == 0 and "panel_ids.py" not in proc.stdout

    def test_build_transforms_closure_coupling(self):
        br = importlib.import_module("lsms_library._build_registry")
        for name, (fn, _tables) in br._BUILD_TRANSFORMS.items():
            parts = br._closure_parts(fn, set())
            assert len(parts) > 0, name


# ---------------------------------------------------------------------------
# Held-data tests (module-scoped fixtures: each table loaded ONCE)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def raw_togo_sources():
    root = countries_root() / "Togo"
    d18 = root / OLD / "Data1"
    d21 = root / NEW / "Data"
    keys = ["grappe", "menage"]
    roster = keys + ["s01q01", "s01q02", "s01q03a", "s01q03b", "s01q03c", "s01q04a"]
    return {
        "c18": get_dataframe(d18 / "s00_me_tgo2018.dta", convert_categoricals=False, columns=keys),
        "c21_lbl": get_dataframe(d21 / "s00_me_tgo2021.dta", convert_categoricals=True,
                                 columns=keys + ["PanelHH"]),
        "c21_code": get_dataframe(d21 / "s00_me_tgo2021.dta", convert_categoricals=False,
                                  columns=keys + ["vague", "s00q07d", "s00q07f1", "s00q07f2"]),
        "w21": get_dataframe(d21 / "ehcvm_ponderations_tgo2021.dta", convert_categoricals=False,
                             columns=keys + ["panel", "poids"]),
        "s18": get_dataframe(d18 / "s01_me_tgo2018.dta", convert_categoricals=False,
                             columns=roster + ["s01q00a"]),
        "s21": get_dataframe(d21 / "s01_me_tgo2021.dta", convert_categoricals=False,
                             columns=roster + ["membres__id", "s01q00aa"]),
    }


@pytest.fixture(scope="module")
def served_togo_tables():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        c = ll.Country("Togo")
        tables = {
            "country": c,
            "sample": c.sample(),
            "feature_sample": ll.Feature("sample")(["Togo"]),
            "household_roster": c.household_roster(),
            "food_acquired": c.food_acquired(),
            "food_expenditures": c.food_expenditures(),
            "consumption": c.consumption(),
            "plot_features": c.plot_features(),
            "crop_production": c.crop_production(),
            "nonfood_expenditures": c.nonfood_expenditures(),
        }
    return tables


def _linked_and_control_keys(sources, early):
    """For each link in cover order, draw one other 2018 household in the cluster."""
    by_cluster = {}
    for key in sorted(early):
        by_cluster.setdefault(key[0], []).append(key)
    cover = sources["c21_code"]
    panel = sources["w21"].set_index(["grappe", "menage"]).panel
    rng = np.random.default_rng(2425)
    for g, m in zip(cover.grappe, cover.menage):
        key = int(g), int(m)
        if key not in panel.index:
            raise AssertionError("missing weights key")
        if panel.at[key] == 1:
            if key not in early:
                raise AssertionError("missing linked roster")
            others = [k for k in by_cluster[key[0]] if k != key]
            yield key, others[rng.integers(len(others))]


def _explicit_pairs(cover, baseline):
    """Reject incomplete or invalid destinations without rounding into a real key."""
    gen = _generator()
    prior = set(gen._pair(baseline))
    keys = gen._pair(cover)
    pairs = []
    for key, g, m in zip(keys, cover.s00q07f1, cover.s00q07f2):
        if pd.isna(g) and pd.isna(m):
            continue
        if not gen._integer(g) or not gen._integer(m) or (g, m) not in prior:
            raise AssertionError("invalid explicit destination")
        pairs.append((key, (int(g), int(m))))
    return pairs


def _pointer_tie(early, late, key, dest):
    """No comparison is possible without eligible members for all three roles."""
    from lsms_library._ehcvm_panel_link_audit import max_bipartite_member_matches as matches

    if not early.get(key) or not early.get(dest) or not late.get(key):
        return None
    return matches(early[key], late[key], year_tol=1) == matches(early[dest], late[key], year_tol=1)


def test_missing_alternative_is_not_a_zero_match_tie():
    from lsms_library._ehcvm_panel_link_audit import MemberRecord

    current, proposed = SYNTHETIC_HH_IDS[:2]
    person = MemberRecord(1, 1, 1990, 31, None, False, 1)
    other = MemberRecord(2, 2, 1970, 48, None, False, 1)
    early, late = {proposed: [other]}, {current: [person]}
    assert _pointer_tie(early, late, current, proposed) is None
    early[current] = [other]
    assert _pointer_tie(early, late, current, proposed) is True
    early[current] = [person]
    assert _pointer_tie(early, late, current, proposed) is False
    assert _pointer_tie(early, {}, current, proposed) is None
    assert _pointer_tie({current: [person]}, late, current, proposed) is None


def test_malformed_pointers_never_become_household_matches():
    old, new, _ = _invented_covers()
    g = SYNTHETIC_GRAPPES[0]
    for invalid in (None, True, 1.5, 9, "artificial-field"):
        cover = new.assign(s00q07f1=[g, None], s00q07f2=pd.Series([invalid, None], dtype=object))
        with pytest.raises(AssertionError, match="invalid explicit destination"):
            _explicit_pairs(cover, old)


@pytest.mark.requires_s3
class TestHeldSources:

    def test_generator_matches_committed_json_and_expected_counts(self, raw_togo_sources):
        gen = _generator()
        links, baseline, current, counts = gen.link(
            raw_togo_sources["c18"],
            raw_togo_sources["c21_lbl"],
            raw_togo_sources["w21"],
        )
        gen.check_single_pass(links, baseline, current)
        assert links == _committed()[0][NEW]
        assert counts == gen.EXPECTED == {
            "linked": LINKED,
            "panel_both": PANEL_BOTH,
            "ponderations_panel_against_cover_flag": PONDERATIONS_AGAINST_COVER,
            "ponderations_panel_no_target": 0,
            "cover_panel_excluded_by_ponderations": COVER_EXCLUDED_BY_PONDERATIONS,
            "cover_panel_no_target": COVER_NO_TARGET,
            "recurring_non_panel": RECURRING_NON_PANEL,
            "new_non_panel": NEW_NON_PANEL,
            "linked_by_people": len(RELINKED),
            "other_people": 1,
            "linked_by_name": len(SAME_PEOPLE),
            "own_id": OWN_ID,
        }

    def test_s01q00aa_null_and_s00q07f_vague2_only(self, raw_togo_sources):
        s21 = raw_togo_sources["s21"]
        c21 = raw_togo_sources["c21_code"]
        assert len(s21) == 28815
        assert s21["s01q00aa"].isna().all()
        assert c21.vague.isin([1, 2]).all() and c21.s00q07d.isin([1, 2]).all()
        pairs = _explicit_pairs(c21, raw_togo_sources["c18"])
        assert len(pairs) == 1941
        assert c21.loc[c21.s00q07f1.notna(), "vague"].eq(2).all()
        differing = [dest for key, dest in pairs if key != dest]
        agreeing = [dest for key, dest in pairs if key == dest]
        assert len(set(differing)) == len(differing) == 55
        assert len(set(agreeing)) == len(agreeing)
        # Two households can name one 2018 household, across the two groups only.
        assert len(set(differing) & set(agreeing)) == 2

    def test_weight_means_and_groups_on_the_raw_scale(self, raw_togo_sources):
        keys = ["grappe", "menage"]
        cover = raw_togo_sources["c21_lbl"]
        weights = raw_togo_sources["w21"]
        records = cover[keys + ["PanelHH"]].merge(weights, on=keys, validate="one_to_one")
        assert len(records) == len(cover) == len(weights) == 6462
        assert records.poids.notna().all()
        by_panel = records.groupby(["grappe", "panel"]).poids.nunique()
        assert len(by_panel) == 1054
        assert by_panel.eq(1).all()
        mixed = records.groupby(["grappe", "PanelHH"], observed=True).poids.nunique().gt(1)
        assert (int(mixed.sum()), int(mixed.groupby(level=0).any().sum())) == (359, 323)
        linked = records.panel.eq(1)
        flagged = records.PanelHH.astype("string").str.strip().eq("Ménage panel")
        recurring = records.set_index(keys).index.isin(raw_togo_sources["c18"].set_index(keys).index)
        for mask, n, mean in (
            (linked, FLAGGED, 249.0),
            (~linked, FLAG_OWN_ID, 360.3),
            (linked & flagged, PANEL_BOTH, 249.3),
            (linked & ~flagged, PONDERATIONS_AGAINST_COVER, 235.4),
            (~linked & flagged & recurring, COVER_EXCLUDED_BY_PONDERATIONS, 345.2),
            (~linked & flagged & ~recurring, COVER_NO_TARGET, 474.3),
            (~linked & ~flagged & recurring, RECURRING_NON_PANEL, 359.7),
            (~linked & ~flagged & ~recurring, NEW_NON_PANEL, 365.9),
        ):
            assert (int(mask.sum()), round(float(records.loc[mask, "poids"].mean()), 1)) == (n, mean)
        code = raw_togo_sources["c21_code"].set_index(keys).s00q07d
        assert code.index.is_unique and set(code.index) == set(records.set_index(keys).index)
        assert (code.eq(1).sum(), code.eq(2).sum()) == (3938, 2524)
        # 512 linked households answered "no" to an interview in 2018/19.
        no = code.reindex(records.set_index(keys).index).eq(2).to_numpy()
        assert ((no & linked & flagged).sum(), (no & linked & ~flagged).sum()) == (403, 109)

    def test_disclosed_derivation_inputs(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c = ll.Country("Togo")
            excl = c.derivation_inputs(
                "Togo::panel_ids::cover-panel-flag-excluded-by-ponderations", wave=NEW
            )
            incl = c.derivation_inputs(
                "Togo::panel_ids::ponderations-panel-linked-against-cover-flag", wave=NEW
            )
        # 22 of the 431 are linked by name and leave this entry.
        unlinked = COVER_EXCLUDED_BY_PONDERATIONS - 22
        for frame, n in ((excl, unlinked), (incl, PONDERATIONS_AGAINST_COVER)):
            assert frame.index.names == ["t", "i"] and frame.index.is_unique
            assert len(frame) == n
            assert list(frame.columns) == [
                "grappe", "menage", "PanelHH", "s00q07d", "s00q07e", "s00q08", "panel", "poids"
            ]
        excl_ids = set(excl.index.get_level_values("i"))
        assert len(excl_ids) == unlinked
        assert not [i for i in excl_ids if not i.startswith(PREFIX)]
        assert excl["PanelHH"].astype(str).str.strip().eq("Ménage panel").all()
        assert excl["panel"].eq(2).all()
        incl_ids = set(incl.index.get_level_values("i"))
        assert len(incl_ids) == PONDERATIONS_AGAINST_COVER
        assert incl_ids <= set(_committed()[0][NEW].values())
        assert incl["PanelHH"].astype(str).str.strip().eq("Ménage non-panel").all()
        assert incl["panel"].eq(1).all()

    def test_derivation_inputs_return_the_rosters_of_the_named(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c = ll.Country("Togo")
            frames = {name: c.derivation_inputs(f"Togo::panel_ids::{name}") for name in (
                "linked-by-people-not-number", "other-people-not-linked", "same-people-linked-by-name")}
        ids = {name: {t: set(f.xs(t, level="t").index.get_level_values("i")) for t in (OLD, NEW)}
               for name, f in frames.items()}
        same = {_bare(k) for k in SAME_PEOPLE}
        assert ids == {
            "linked-by-people-not-number": {
                OLD: {"48008", "48011", "76005", "377001", "377003", "470003", "470007"},
                NEW: {"48011", "E2_48011", "76005", "377003", "470007", "E2_470007"}},
            "other-people-not-linked": {OLD: {"470003", "470007"}, NEW: {"470007", "E2_470007"}},
            "same-people-linked-by-name": {OLD: same, NEW: same},
        }
        now = frames["same-people-linked-by-name"].xs(NEW, level="t")
        assert now["panel"].eq(2).all() and now["poids"].notna().all()

    def test_roster_continuity_strongly_exceeds_control(self, raw_togo_sources):
        c18 = raw_togo_sources["c18"]
        c21_lbl = raw_togo_sources["c21_lbl"]
        w21 = raw_togo_sources["w21"]
        s18 = raw_togo_sources["s18"]
        s21 = raw_togo_sources["s21"]

        def _k(g, m):
            return f"{int(g)}0{int(m):02d}"

        h18 = s18[s18["s01q02"] == 1].assign(key=lambda d: [_k(g, m) for g, m in zip(d["grappe"], d["menage"])])
        h21 = s21[s21["s01q02"] == 1].assign(key=lambda d: [_k(g, m) for g, m in zip(d["grappe"], d["menage"])])
        sex18 = h18.set_index("key")["s01q01"]
        sex21 = h21.set_index("key")["s01q01"]

        # Four links join two numbers, so look each round up under its own.
        links = {cur.removeprefix(PREFIX): prev for cur, prev in _committed()[0][NEW].items()}
        linked = list(links)
        agree = float((sex21.reindex(linked).to_numpy()
                       == sex18.reindex(list(links.values())).to_numpy()).mean())

        old_keys = [(int(g), _k(g, m)) for g, m in zip(c18["grappe"], c18["menage"])]
        by_grappe: dict[int, list[str]] = {}
        for g, k in sorted(old_keys):
            by_grappe.setdefault(g, []).append(k)
        other = []
        for g, m in zip(c21_lbl["grappe"].astype(int), c21_lbl["menage"].astype(int)):
            k = _k(g, m)
            rest = [x for x in by_grappe.get(g, []) if x != k]
            if rest:
                other.append((k, rest[len(k) % len(rest)]))
        control = float(
            (sex21.reindex([a for a, _ in other]).to_numpy() == sex18.reindex([b for _, b in other]).to_numpy()).mean()
        )
        assert agree > 0.90 and control < 0.75 and agree - control > 0.25

        # Verify both decisions against the actual targets.
        w_map = {_k(g, m): int(p) for g, m, p in zip(w21["grappe"], w21["menage"], w21["panel"])}
        old_set = {k for _, k in old_keys}
        p_flag = c21_lbl["PanelHH"].astype(str).str.strip()
        k21 = [_k(g, m) for g, m in zip(c21_lbl["grappe"], c21_lbl["menage"])]
        assert len(w_map) == len(w21) == len(k21)
        assert w_map.keys() == set(k21)
        grp109 = [k for k, f in zip(k21, p_flag) if k in old_set and f == "Ménage non-panel" and w_map[k] == 1]
        grp431 = [k for k, f in zip(k21, p_flag) if k in old_set and f == "Ménage panel" and w_map[k] == 2]
        assert (len(grp109), len(grp431)) == (PONDERATIONS_AGAINST_COVER, COVER_EXCLUDED_BY_PONDERATIONS)
        assert set(grp109) <= set(linked)
        assert set(grp431) & set(linked) == (
            {_bare(k) for k in SAME_PEOPLE} - {"24005", "32008", "415002"} | {"377001"})
        agree_431 = float((sex21.reindex(grp431).to_numpy() == sex18.reindex(grp431).to_numpy()).mean())
        assert agree_431 < 0.65 and agree - agree_431 > 0.25

    def test_one_year_member_and_head_comparisons(self, raw_togo_sources):
        """Pin the numerators and denominators in CONTENTS using #2425's matcher."""
        from lsms_library._ehcvm_panel_link_audit import (
            extract_members_from_s01, max_bipartite_member_matches,
        )

        early = extract_members_from_s01(raw_togo_sources["s18"], survey_year=2018)
        late = extract_members_from_s01(
            raw_togo_sources["s21"], survey_year=2021, is_followup=True, born_cutoff=2019
        )
        keys = ["grappe", "menage"]
        cover = raw_togo_sources["c21_lbl"].set_index(keys)
        flags = cover.PanelHH.astype("string").str.strip().eq("Ménage panel")
        panel = raw_togo_sources["w21"].set_index(keys).panel

        def totals(pairs):
            households = matches = people = sex = age = 0
            for previous, now in pairs:
                if previous not in early or now not in late:
                    raise AssertionError("missing roster for a scored pair")
                first, second = early[previous], late[now]
                households += 1
                matches += max_bipartite_member_matches(first, second, year_tol=1)
                people += len(second)
                head = next(r for r in first if r.rel == 1)
                followup = next(r for r in second if r.rel == 1)
                if head.sex == followup.sex:
                    sex += 1
                    age += int(1 <= followup.age - head.age <= 5)
            return households, matches, people, sex, age

        for code, flagged, expected in (
            (1, True, (3935, 9316, 17777, 3786, 2295)),
            (1, False, (109, 236, 470, 102, 59)),
            (2, True, (431, 511, 1818, 240, 46)),
            (2, False, (966, 335, 3515, 559, 66)),
        ):
            group = cover.index[(panel.reindex(cover.index) == code) & (flags == flagged)]
            assert totals((k, k) for k in group if k in early) == expected

        links = list(_linked_and_control_keys(raw_togo_sources, early))
        assert totals((k, k) for k, _ in links) == (4044, 9552, 18247, 3888, 2354)
        assert totals((other, k) for k, other in links) == (4044, 2295, 18247, 2572, 287)

        pairs = _explicit_pairs(raw_togo_sources["c21_code"], raw_togo_sources["c18"])
        assert all(dest in early and k in late for k, dest in pairs)

        # The same follow-up households at both 2018 numbers: matches at the current
        # number, at the pointer, and which number does better.
        def compare(households):
            current = pointer = people = 0
            better = {"current": 0, "pointer": 0, "tie": 0}
            for k, dest in households:
                same = max_bipartite_member_matches(early[k], late[k], year_tol=1)
                other = max_bipartite_member_matches(early[dest], late[k], year_tol=1)
                assert _pointer_tie(early, late, k, dest) is (same == other)
                current, pointer, people = current + same, pointer + other, people + len(late[k])
                better["current" if same > other else "pointer" if other > same else "tie"] += 1
            return current, pointer, people, better

        differing = [(k, dest) for k, dest in pairs if dest != k]
        linked = [(k, dest) for k, dest in differing if panel.at[k] == 1]
        others = [(k, dest) for k, dest in differing if panel.at[k] != 1]
        without = [(k, dest) for k, dest in others if k not in early]
        assert (len(linked), len(others), len(without)) == (38, 17, 3)
        assert all(k in early for k, _ in linked)
        assert compare(linked) == (77, 21, 160, {"current": 29, "pointer": 3, "tie": 6})
        assert compare([p for p in others if p not in without]) == (
            10, 8, 49, {"current": 4, "pointer": 5, "tie": 5})
        assert all(_pointer_tie(early, late, k, dest) is None for k, dest in without)

    def test_exact_birth_dates_name_the_corrected_households(self, raw_togo_sources):
        """CONTENTS.org, "Twenty-nine households by name: the people decide, not the number"."""
        rounded = {(1, 1), (15, 1), (15, 6), (30, 6), (1, 7), (31, 12)}

        def dates(frame):
            result = {}
            fields = ["grappe", "menage", "s01q01", "s01q03a", "s01q03b", "s01q03c"]
            for g, m, *person in frame[fields].dropna().astype(int).itertuples(index=False, name=None):
                sex, day, month, year = person
                if (day, month) not in rounded and 1 <= day <= 31 and 1 <= month <= 12 and 1900 < year < 2020:
                    result.setdefault((g, m), set()).add((sex, year, month, day))
            return result

        early, late = dates(raw_togo_sources["s18"]), dates(raw_togo_sources["s21"])
        clusters = {}
        for g, m in raw_togo_sources["c18"][["grappe", "menage"]].astype(int).itertuples(index=False, name=None):
            clusters.setdefault(g, []).append((g, m))
        linked = {tuple(k) for k in raw_togo_sources["w21"].query("panel == 1")[["grappe", "menage"]]
                  .astype(int).itertuples(index=False, name=None)}
        contradicted, own_only, renumbered = {}, {}, {}
        for key, people in late.items():
            shared = {k: len(people & early.get(k, set())) for k in clusters.get(key[0], [])}
            own = shared.pop(key, 0)
            other = max(shared, key=shared.get, default=None)
            most = shared[other] if other else 0
            if key in linked and most > own:
                contradicted[key] = (other, most)
            elif key not in linked and own >= 2 and most == 0:
                own_only[key] = (own, len(people))
            elif key not in linked and most >= 2:
                renumbered[key] = (other, most)
        assert contradicted == {
            (48, 8): ((48, 11), 1), (470, 3): ((470, 7), 2), (406, 5): ((406, 1), 1),
            (424, 12): ((424, 1), 1), (498, 5): ((498, 10), 1), (537, 5): ((537, 1), 1),
        }
        assert own_only == SAME_PEOPLE
        assert renumbered == {
            (76, 15): ((76, 5), 2), (377, 1): ((377, 3), 2), (378, 15): ((378, 7), 2),
            (387, 14): ((387, 6), 3), (388, 3): ((388, 6), 2),
        }

        # 48-8 against 2018's 48-11: every one of its people, by sex and birth year.
        def born(frame, key):
            rows = frame[frame.grappe.eq(key[0]) & frame.menage.eq(key[1])]
            return sorted(zip(rows.s01q01.astype(int), rows.s01q03c.astype(int)))

        s18, s21 = raw_togo_sources["s18"], raw_togo_sources["s21"]
        now = born(s21, (48, 8))
        assert now == [(1, 1993), (2, 1966), (2, 2000), (2, 2005)]
        assert set(now) - set(born(s18, (48, 11))) == set()
        assert set(now) & set(born(s18, (48, 8))) == {(2, 2000)}
        # 2021-22's 48-11, two people: one woman of the birth year of 2018's head of 48-8.
        assert born(s21, (48, 11)) == [(1, 1973), (2, 1974)]
        assert born(s18, (48, 8)) == [(1, 2007), (2, 1974), (2, 2000)]
        assert (48, 11) not in linked and not late[48, 11] & early[48, 8]
        # 470-3 has the three children of 2018's 470-7, one of them a month off, and no exact
        # date in its own number. 2021-22's 470-7 has no usable date at all.
        assert late[470, 3] & early[470, 7] == {(1, 2012, 12, 20), (2, 2018, 2, 23)}
        assert (1, 2016, 1, 9) in late[470, 3] and (1, 2016, 2, 9) in early[470, 7]
        assert not late[470, 3] & early[470, 3] and (470, 7) not in late
        # 76-15 is all three people of 2018's 76-5, one a year off.
        assert born(s18, (76, 5)) == [(2, 1983), (2, 2009), (2, 2018)]
        assert born(s21, (76, 15)) == [(2, 1983), (2, 2009), (2, 2019)]
        # The free targets, and the two numbers that one round lacks.
        now, before = set(late), set(clusters[76]) | set(clusters[377])
        assert not {(76, 5), (377, 3)} & {tuple(k) for k in raw_togo_sources["c21_lbl"][
            ["grappe", "menage"]].astype(int).itertuples(index=False, name=None)}
        assert (76, 15) in now and (76, 15) not in before and {(76, 5), (377, 1), (377, 3)} <= before
        # Twins share a date, so one more person than combinations matches in 55-6 and 387-14.
        people = lambda frame, key: Counter(
            frame[frame.grappe.eq(key[0]) & frame.menage.eq(key[1])]
            [["s01q01", "s01q03c", "s01q03b", "s01q03a"]].dropna().astype(int)
            .itertuples(index=False, name=None))
        for key, target, count in (((55, 6), (55, 6), 4), ((387, 14), (387, 6), 4)):
            shared = people(s21, key) & people(s18, target)
            assert sum(n for p, n in shared.items() if (p[3], p[2]) not in rounded) == count

    def test_member_overlap_and_households_without_a_match(self, raw_togo_sources):
        """Independent #2425 demographic check, without inferring personal identifiers."""
        def members(frame, survey_year):
            birth = frame.s01q03c.where(frame.s01q03c.between(1900, survey_year))
            age = frame.s01q04a.where(frame.s01q04a.between(0, 120))
            year = birth.fillna(survey_year - age)
            usable = year.notna() & frame.s01q01.notna() & (year <= 2019)
            result = {}
            people = frame.loc[usable, ["grappe", "menage", "s01q01", "s01q02"]]
            for (g, m, sex, rel), y in zip(people.itertuples(index=False, name=None), year[usable]):
                result.setdefault((int(g), int(m)), []).append((sex, int(y), rel == 1))
            return result

        early = members(raw_togo_sources["s18"], 2018)
        late = members(raw_togo_sources["s21"], 2021)

        def compare(previous, current):
            if previous not in early or current not in late:
                raise AssertionError("missing roster in the independent check")
            gaps = [(abs(y - z), h and j)
                    for s, y, h in early[previous] for t, z, j in late[current] if s == t]
            return (any(gap <= 5 and heads for gap, heads in gaps),
                    not any(gap <= 2 for gap, _ in gaps),
                    not any(gap <= 5 for gap, _ in gaps))

        linked, alternatives = [], []
        for key, other in _linked_and_control_keys(raw_togo_sources, early):
            linked.append(compare(key, key))
            alternatives.append(compare(other, key))
        assert len(linked) == len(alternatives) == FLAGGED
        # Same-sex head within five birth years, no member within two, no member within five.
        assert np.sum(linked, axis=0).tolist() == [2994, 452, 244]
        assert np.sum(alternatives, axis=0).tolist() == [612, 2062, 1393]


@pytest.mark.requires_s3
class TestServedMultiWave:

    def test_country_and_feature_panel_ids_and_consistency(self, served_togo_tables):
        from lsms_library.diagnostics import check_panel_consistency

        c = served_togo_tables["country"]
        updated, panel = _committed()
        assert c.panel_ids == panel
        assert c.updated_ids == updated
        assert "Togo" in ll.Feature("panel_ids").countries
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            report = check_panel_consistency(c)
        assert report.ok, report

    def test_sample_overlap_weights_and_zero_synthetic_collision(self, served_togo_tables):
        s = served_togo_tables["sample"]
        fs = served_togo_tables["feature_sample"]
        assert s.index.is_unique and fs.index.is_unique

        s_reset = s.reset_index()
        s_reset["t"] = s_reset["t"].astype(str)
        assert not s_reset.duplicated(["i", "t"]).any()

        # Both forms of every numeric #1575, #1697 and #2748 example, including
        # the private membership map, must be disjoint from both whole waves.
        real_i = set(s_reset["i"].astype(str))
        real_v = set(s_reset["v"].astype(str))
        syn_grappe_hhs = {f"{g}0{m:02d}" for g in SYNTHETIC_GRAPPES for m in (1, 2, 9)}
        examples = set(SYNTHETIC_HH_IDS) | syn_grappe_hhs | {"a", "b", "c"}
        clusters = set(SYNTHETIC_EA_IDS) | {str(g) for g in SYNTHETIC_GRAPPES}
        assert not (examples | {PREFIX + x for x in examples}) & real_i
        assert not clusters & real_v

        w18 = s_reset[s_reset["t"] == OLD].set_index("i")
        w21 = s_reset[s_reset["t"] == NEW].set_index("i")
        assert (len(w18), len(w21)) == (6171, 6462)

        both = w18.index.intersection(w21.index)
        targets = set(_committed()[0][NEW].values())
        assert len(both) == LINKED
        assert set(both) == targets
        moved = w18.loc[both, "v"].astype(str) != w21.loc[both, "v"].astype(str)
        assert not list(both[moved])
        assert {"48011", "24005", "76005", "377003", "470007"} <= set(both)
        assert not {"48008", "377001", "470003"} & set(both)

        linked_mask = w21.index.isin(targets)
        assert (int(linked_mask.sum()), int((~linked_mask).sum())) == (LINKED, OWN_ID)
        # The 26 linked against the weights flag have no panel weight.
        against = {_bare(k) for k in SAME_PEOPLE} | {"76005", "377003"}
        assert against <= targets
        proxied = w21.index.isin(targets - against)
        assert int(proxied.sum()) == LINKED - 26 == FLAGGED - 1
        assert w21.loc[proxied, "panel_weight"].notna().all()
        assert w21.loc[~proxied, "panel_weight"].isna().all()
        assert w21["weight"].notna().all() and w18["panel_weight"].notna().all()

        # Feature('sample')(['Togo']) matches Country('Togo').sample()
        fs_togo = fs.xs("Togo", level="country")
        assert len(fs_togo) == len(s)
        fs_i18 = set(fs_togo.xs(OLD, level="t").index.get_level_values("i"))
        fs_i21 = set(fs_togo.xs(NEW, level="t").index.get_level_values("i"))
        assert fs_i18 == set(w18.index)
        assert fs_i21 == set(w21.index)

    @pytest.mark.parametrize(
        "table_name,min_overlap",
        [
            ("household_roster", LINKED),
            ("food_acquired", 3500),
            ("food_expenditures", 3500),
            ("consumption", LINKED),
            ("plot_features", 1500),
            ("crop_production", 1500),
            ("nonfood_expenditures", 3500),
        ],
    )
    def test_multi_wave_tables_unique_and_longitudinally_linked(
        self, served_togo_tables, table_name, min_overlap
    ):
        df = served_togo_tables[table_name]
        assert df.index.is_unique
        t_vals = df.index.get_level_values("t").astype(str)
        sample = served_togo_tables["sample"]
        levels = ["t", "i", "v"]
        assert {OLD, NEW} <= set(t_vals)
        assert "v" in df.index.names
        assert not (df.index.get_level_values("v").astype(str) == "Mover").any()
        # Matching overlap counts alone cannot detect a wrong household or cluster.
        # sample owns v as a column, the joined features carry it on their index.
        expected = sample.reset_index()[levels].astype(str)
        observed = df.index.to_frame(index=False)[levels].astype(str).drop_duplicates()
        unknown = pd.MultiIndex.from_frame(observed).difference(pd.MultiIndex.from_frame(expected))
        assert not list(unknown)
        i18 = set(df.index.get_level_values("i")[t_vals == OLD].astype(str))
        i21 = set(df.index.get_level_values("i")[t_vals == NEW].astype(str))
        overlap = len(i18 & i21)
        assert min_overlap <= overlap <= LINKED
