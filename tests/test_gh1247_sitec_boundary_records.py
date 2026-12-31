"""Tests for GH #1247: Empirical Site C wave-boundary audit & proposed
``sampling.yml`` ``panel:`` / ``cluster_id_measurement:`` records for
``Iraq``, ``Albania``, and ``Timor-Leste``.

Two tiers:
  1. Offline synthetic, config-validation, and static isolation tests (always
     run, zero S3/L1 dependency):
     - ``SamplingRecord.from_config`` and ``_SamplingLoader`` validation of
       the six proposed ``panel:`` + ``cluster_id_measurement:`` records
       merged in memory into the shipped ``Iraq``, ``Albania``, and
       ``Timor-Leste`` ``_/sampling.yml`` files.
     - ``ClusterIdentityWarning`` emission and exact first-line measurement
       formatting across full, partial, and non-adjacent wave selections
       (including silence inside Albania's stable ``2002..2004`` panel).
     - GH #1247 Item-2 diagnostic candidate screen distinguishing
       ``comparability: changed`` / ``unknown`` coding shifts from
       ``comparability: same-definition`` geographic mismatches, handling
       absent ``cluster_features`` via ``sample.Rural`` / shared-vocab
       ``sample.strata``, flagging key collisions, and marking unscreenable
       overlapping boundaries explicitly.
     - Build-closure check: AST scan of ``lsms_library/``, full
       ``_build_registry._BUILD_TRANSFORMS`` closure check, and deterministic
       64-hex cache-hash computation (zero hardcoded hash strings).
  2. Held-data L1 tests (``@pytest.mark.requires_s3``):
     - Module-scoped single-load verification pinning all seven wave
       boundaries, Albania's undeclared ``1996`` directory, Albania's
       ``2002 -> 2003 -> 2004`` panel ``v`` continuity vs
       ``2004 -> 2005 -> 2008 -> 2012`` independent cross-section serial
       collisions, Iraq's ``2006-07 -> 2012`` governorate / ``Rural``
       disagreements, Timor-Leste's ``2001 -> 2007-08`` ``v`` / ``Rural``
       overlap, and ``ClusterIdentityWarning`` on the served ``sample()``
       frames.
"""
from __future__ import annotations

import ast
from pathlib import Path
import re

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _sitec_boundary_records_audit as audit
from lsms_library import sampling as S


# ---------------------------------------------------------------------------
# Tier 1: Offline synthetic & config-validation tests
# ---------------------------------------------------------------------------


def _synth_sample(rows: list[tuple[str, str, str | None, str | None, str | None]]) -> pd.DataFrame:
    """Build a synthetic ``sample`` DataFrame from ``(t, i, v, Rural, strata)`` tuples."""
    return pd.DataFrame(rows, columns=["t", "i", "v", "Rural", "strata"]).set_index(["i", "t"])


def _synth_cf(rows: list[tuple[str, str, str | None, str | None]]) -> pd.DataFrame:
    """Build a synthetic ``cluster_features`` DataFrame from ``(t, v, Region, Rural)`` tuples."""
    return pd.DataFrame(rows, columns=["t", "v", "Region", "Rural"]).set_index(["t", "v"])


def _synth_geo_rec(comparability: str | None) -> dict[str, object]:
    if comparability is None:
        return {}
    return {
        "geography": {
            "cluster_features": {
                "Region": {"comparability": comparability},
            }
        }
    }


@pytest.fixture(autouse=True)
def _no_source_reads(request, monkeypatch):
    """An unmarked test that reaches a loader fails here instead of reading data."""
    if request.node.get_closest_marker("requires_s3"):
        return

    def refuse(*args, **kwargs):
        raise AssertionError("an offline test called a data loader")

    monkeypatch.setattr(audit, "_load_country_tables", refuse)
    monkeypatch.setattr(audit, "get_dataframe", refuse)
    for table in ("sample", "cluster_features"):
        monkeypatch.setattr(ll.Country, table, refuse, raising=False)


class TestProposedSamplingRecordsValidation:
    """Check the six proposed Site C boundary records against the loader, in memory."""

    @pytest.mark.parametrize(
        "country,expected_waves,expected_continuities",
        [
            (
                "Iraq",
                ("2006-07", "2012"),
                {"2012": ("independent", "redefined", True)},
            ),
            (
                "Timor-Leste",
                ("2001", "2007-08"),
                {"2007-08": ("independent", "redefined", True)},
            ),
            (
                "Albania",
                ("2002", "2003", "2004", "2005", "2008", "2012"),
                {
                    "2003": ("panel", "stable", False),
                    "2004": ("panel", "stable", False),
                    "2005": ("independent", "redefined", True),
                    "2012": ("independent", "redefined", True),
                },
            ),
        ],
    )
    def test_merged_sampling_records_validate_cleanly(
        self, country, expected_waves, expected_continuities
    ):
        recs = audit.load_merged_sampling_records(country)
        assert tuple(sorted(recs.keys())) == tuple(sorted(expected_waves))

        for wave, rec in recs.items():
            assert isinstance(rec, S.SamplingRecord)
            if wave in expected_continuities:
                hh_cont, cl_cont, expect_meas = expected_continuities[wave]
                assert rec.household_continuity == hh_cont
                assert rec.cluster_id_continuity == cl_cont
                panel = rec["panel"]
                assert panel["source_type"] in S.SOURCE_TYPES
                assert panel["confidence"] in S.CONFIDENCE_LEVELS
                assert panel.get("locator")
                assert panel.get("cluster_id_note")
                meas = panel.get("cluster_id_measurement")
                if expect_meas:
                    assert meas is not None
                    assert meas["linked_households"] == 0
                    assert list(meas["not_applicable"]) == ["clusters_renumbered"]
                    assert meas["source_type"] == "derived-from-data"
                    assert meas["confidence"] == "high"
                    assert meas.get("locator")
                    assert meas.get("note")
                else:
                    assert meas is None

        # Existing Albania 2008 not-stated design triple must survive intact
        if country == "Albania":
            r08 = recs["2008"]
            assert r08.design_tag == "not-stated"
            assert r08.source_type == "not-found"
            assert r08.confidence == "low"
            assert not r08.documented
            # CONTENTS.org: "This is a documented gap"; no boundary record is proposed
            assert "2008" not in audit.PROPOSED_BOUNDARY_PANELS["Albania"]
            assert "panel" not in r08

    def test_measurement_block_refused_on_stable_boundary(self):
        bad_panel = dict(audit.PROPOSED_BOUNDARY_PANELS["Albania"]["2003"])
        bad_panel["cluster_id_measurement"] = {
            "linked_households": 1717,
            "households_changed": 0,
            "clusters_renumbered": 0,
            "source_type": "derived-from-data",
            "confidence": "high",
            "locator": "synthetic test",
        }
        with pytest.raises(ValueError, match="allowed only on"):
            S.SamplingRecord.from_config("Albania", "2003", {"panel": bad_panel})

    def test_yaml_rendering_round_trips_through_canonical_loader(self):
        for country in audit.TARGET_COUNTRIES:
            rendered = audit.render_proposed_panel_yaml(country)
            parsed = S.yaml.load(rendered, Loader=S._SamplingLoader)
            assert set(parsed.keys()) == set(audit.PROPOSED_BOUNDARY_PANELS[country].keys())


class TestClusterIdentityWarningFormatting:
    """Verify ClusterIdentityWarning emission & GH #1135 first-line measurement format."""

    @staticmethod
    def _minimal_frame(waves: list[str]) -> pd.DataFrame:
        rows = [(w, f"syn_hh_{k}", "syn_v_1") for k, w in enumerate(waves, start=1)]
        return pd.DataFrame(rows, columns=["t", "i", "v"]).set_index(["i", "t"])

    def test_iraq_and_timor_leste_emit_expected_first_line(self):
        for country, waves in (
            ("Iraq", ["2006-07", "2012"]),
            ("Timor-Leste", ["2001", "2007-08"]),
        ):
            recs = audit.load_merged_sampling_records(country)
            df = self._minimal_frame(waves)
            sim = audit.simulate_cluster_identity_warning(
                df, country=country, table="sample", waves=waves, records=recs
            )
            assert sim["warned"] is True
            assert sim["n_warnings"] == 1
            assert sim["unchanged_identity"] is True
            expected_first = (
                f"{country}/sample: `v` is not a comparable cluster id across 1 wave "
                f"boundary(ies) in this frame (waves {waves[0]} .. {waves[-1]}). "
                f"Size by boundary -- {waves[0]} -> {waves[-1]}: cluster ids renumbered: "
                "not applicable; no household is linked across it, so no household share."
            )
            assert sim["first_line"] == expected_first
            assert "cluster_id_continuity=redefined" in sim["message"]
            assert "household_continuity=independent" in sim["message"]

    def test_albania_panel_silent_and_cross_sections_warn_with_between_tag(self):
        recs = audit.load_merged_sampling_records("Albania")
        all_waves = ["2002", "2003", "2004", "2005", "2008", "2012"]

        # 2002..2004 panel: both boundaries are stable -> zero warnings!
        sim_panel = audit.simulate_cluster_identity_warning(
            self._minimal_frame(["2002", "2003", "2004"]),
            country="Albania",
            table="sample",
            waves=all_waves,
            records=recs,
        )
        assert sim_panel["warned"] is False
        assert sim_panel["report"] is None

        # Full 2002..2012 span: 2 declared incomparable boundaries; 2005->2008 has no record
        sim_full = audit.simulate_cluster_identity_warning(
            self._minimal_frame(all_waves),
            country="Albania",
            table="sample",
            waves=all_waves,
            records=recs,
        )
        assert sim_full["warned"] is True
        assert "across 2 wave boundary(ies)" in sim_full["first_line"]
        for pair in ("2004 -> 2005", "2008 -> 2012"):
            assert f"{pair}: cluster ids renumbered: not applicable" in sim_full["first_line"]
        assert "2005 -> 2008" not in sim_full["first_line"]
        assert "2002 -> 2003" not in sim_full["first_line"]
        assert "2003 -> 2004" not in sim_full["first_line"]

        # Non-adjacent waves [2002, 2008]: crosses 2004->2005, which is between them
        sim_span = audit.simulate_cluster_identity_warning(
            self._minimal_frame(["2002", "2008"]),
            country="Albania",
            table="sample",
            waves=all_waves,
            records=recs,
        )
        assert sim_span["warned"] is True
        assert "2004 -> 2005 (between the waves you asked for):" in sim_span["first_line"]


class TestItem2CandidateScreenSynthetic:
    """Verify GH #1247 Item-2 candidate screen comparability & collision logic."""

    def test_region_comparability_changed_or_unknown_does_not_false_positive(self):
        # 10 overlapping clusters; Region changes coding scheme (1..10 -> R1..R10), Rural agrees 10/10
        s_rows = []
        cf_rows = []
        for k in range(1, 11):
            rur = "Rural" if k <= 5 else "Urban"
            vk = f"syn_v_{k}"
            s_rows.append(("W1", f"syn_a_{k}", vk, rur, "S1"))
            s_rows.append(("W2", f"syn_b_{k}", vk, rur, "S1"))
            cf_rows.append(("W1", vk, str(k), rur))
            cf_rows.append(("W2", vk, f"R{k}", rur))
        s_df = _synth_sample(s_rows)
        cf_df = _synth_cf(cf_rows)

        # Under comparability="changed": Region diff suppressed, Rural agrees -> clean_screened!
        res_changed = audit.screen_undeclared_cluster_collisions(
            "Synth",
            waves=["W1", "W2"],
            sample_df=s_df,
            cf_df=cf_df,
            sampling_recs={"W2": _synth_geo_rec("changed")},
        )
        assert len(res_changed) == 1
        assert res_changed[0].status == "clean_screened"
        assert res_changed[0].region_suppressed_by_comparability is True
        assert res_changed[0].region_disagree == 10

        # Under comparability="unknown": also suppressed -> clean_screened!
        res_unknown = audit.screen_undeclared_cluster_collisions(
            "Synth",
            waves=["W1", "W2"],
            sample_df=s_df,
            cf_df=cf_df,
            sampling_recs={"W2": _synth_geo_rec("unknown")},
        )
        assert res_unknown[0].status == "clean_screened"
        assert res_unknown[0].region_suppressed_by_comparability is True

        # Under comparability="same-definition": 10/10 Region mismatch flags candidate_collision!
        res_same = audit.screen_undeclared_cluster_collisions(
            "Synth",
            waves=["W1", "W2"],
            sample_df=s_df,
            cf_df=cf_df,
            sampling_recs={"W2": _synth_geo_rec("same-definition")},
        )
        assert res_same[0].status == "candidate_collision"
        assert res_same[0].region_suppressed_by_comparability is False
        assert any("same-definition" in r for r in res_same[0].reasons)

    def test_absent_cf_falls_back_to_sample_rural_strata_and_detects_i_collision(self):
        # W1 & W2 share syn_v_1..10 AND colliding syn_hh_1..10; no cluster_features at all
        s_rows = []
        for k in range(1, 11):
            rur1 = "Rural" if k <= 5 else "Urban"
            rur2 = "Urban" if k <= 6 else "Rural"  # k=1..5 and 7..10 flip -> 9/10 Rural flips
            st1 = "North" if k <= 5 else "South"
            st2 = "South" if k <= 5 else "North"   # 10/10 strata flips (same vocab)
            s_rows.append(("W1", f"syn_hh_{k}", f"syn_v_{k}", rur1, st1))
            s_rows.append(("W2", f"syn_hh_{k}", f"syn_v_{k}", rur2, st2))
        s_df = _synth_sample(s_rows)
        empty_cf = _synth_cf([])

        res = audit.screen_undeclared_cluster_collisions(
            "Synth",
            waves=["W1", "W2"],
            sample_df=s_df,
            cf_df=empty_cf,
            sampling_recs={},
        )
        c = res[0]
        assert c.status == "candidate_collision"
        assert c.rural_source == "sample"
        assert c.rural_disagree == 9
        assert c.strata_shared_vocab is True
        assert c.strata_disagree == 10
        assert c.i_collision_suspected is True

    def test_unscreenable_disjoint_and_declared_statuses(self):
        # W1->W2: overlapping v, Region changed, Rural/strata missing -> unscreened_no_comparable_attribute
        # W2->W3: disjoint v -> disjoint_v
        # W3->W4: overlapping v, already declared -> declared
        s_df = _synth_sample([
            ("W1", "syn_a1", "syn_v_1", None, None),
            ("W2", "syn_b1", "syn_v_1", None, None),
            ("W3", "syn_c1", "syn_v_100", "Rural", "North"),
            ("W4", "syn_d1", "syn_v_100", "Urban", "South"),
        ])
        cf_df = _synth_cf([
            ("W1", "syn_v_1", "D1", None),
            ("W2", "syn_v_1", "S1", None),
            ("W3", "syn_v_100", "North", "Rural"),
            ("W4", "syn_v_100", "South", "Urban"),
        ])
        recs = {
            "W2": _synth_geo_rec("changed"),
            "W4": {"panel": {"cluster_id_continuity": "redefined"}},
        }
        res = audit.screen_undeclared_cluster_collisions(
            "Synth",
            waves=["W1", "W2", "W3", "W4"],
            sample_df=s_df,
            cf_df=cf_df,
            sampling_recs=recs,
        )
        assert [r.status for r in res] == [
            "unscreened_no_comparable_attribute",
            "disjoint_v",
            "declared",
        ]

    def test_a_few_shared_i_contradictions_are_not_a_key_collision(self):
        rows = [(w, f"syn_hh_{k}", f"syn_v_{k}", "Rural", "S") for w in ("W1", "W2") for k in range(40)]
        rows[-1] = ("W2", "syn_hh_39", "syn_v_39", "Urban", "S")  # one mover
        res = audit.screen_undeclared_cluster_collisions(
            "Synth", waves=["W1", "W2"], sample_df=_synth_sample(rows),
            cf_df=_synth_cf([]), sampling_recs={},
        )
        assert res[0].i_collision_suspected is False
        assert res[0].status == "clean_screened"

    def test_missing_v_is_not_a_shared_cluster(self):
        s_df = _synth_sample([("W1", "a", None, "Rural", "S"), ("W2", "b", None, "Urban", "S")])
        cf_df = _synth_cf([("W1", None, "N", "Rural"), ("W2", None, "S", "Urban")])
        m = audit.audit_wave_boundary("Synth", "W1", "W2", s_df, cf_df)
        assert (m.n_v_overlap, m.n_cf_v_overlap, m.cf_rural_disagree) == (0, 0, 0)

    def test_equal_link_counts_do_not_make_equal_links(self):
        a = pd.DataFrame({"prev": ["1", "2"], "curr": ["11", "12"]})
        b = pd.DataFrame({"prev": ["1", "2"], "curr": ["12", "11"]})
        assert audit.compare_link_pairs(a, a)["pairs_shared"] == 2
        got = audit.compare_link_pairs(a, b)
        assert (got["pairs_a"], got["pairs_b"], got["pairs_shared"]) == (2, 2, 0)

    def test_invalid_thresholds_raise(self):
        s_df = _synth_sample([("W1", "syn_a1", "syn_v_1", "Rural", "S1")])
        cf_df = _synth_cf([])
        with pytest.raises(ValueError, match="min_disagree_count"):
            audit.screen_undeclared_cluster_collisions(
                "Synth", waves=["W1"], sample_df=s_df, cf_df=cf_df, min_disagree_count=0
            )
        with pytest.raises(ValueError, match="min_disagree_share"):
            audit.screen_undeclared_cluster_collisions(
                "Synth", waves=["W1"], sample_df=s_df, cf_df=cf_df, min_disagree_share=1.5
            )


class TestBuildClosureIsolationAndHygiene:
    """No library module imports the audit and no build closure reaches it."""

    def test_audit_module_not_imported_by_library_or_builders(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_sitec_boundary_records_audit"
        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any(target in alias.name for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target in mod or any(alias.name == target for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Build/library modules must not import {target}: {importers}"

    def test_zero_build_transforms_closure_coupling_and_deterministic_64hex_hashes(self):
        target = "_sitec_boundary_records_audit"
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, name
            assert target not in name
            assert target not in getattr(fn, "__module__", ""), name
            assert all(target not in str(p) for p in parts), name

        hex64 = re.compile(r"^[0-9a-f]{64}$")
        for country_name in audit.TARGET_COUNTRIES:
            c = ll.Country(country_name)
            for table in ("sample", "cluster_features"):
                h1 = c._table_cache_hash(table, c.waves)
                h2 = c._table_cache_hash(table, c.waves)
                assert hex64.match(h1), (country_name, table, h1)
                assert h1 == h2
            for wave in c.waves:
                wh1 = c[wave]._input_hash("sample")
                wh2 = c[wave]._input_hash("sample")
                assert hex64.match(wh1), (country_name, wave, wh1)
                assert wh1 == wh2

    def test_no_host_paths_or_dispatch_env_vars_in_tracked_files(self):
        forbidden = ("/local/", "/global/", "SUCODER_DISPATCH")
        for path in (Path(audit.__file__).resolve(), Path(__file__).resolve()):
            text = path.read_text(encoding="utf-8")
            for token in forbidden:
                # Avoid matching the literal tuple definition inside this very test
                if path == Path(__file__).resolve():
                    lines = [
                        ln for ln in text.splitlines()
                        if "forbidden = (" not in ln
                    ]
                    body = "\n".join(lines)
                else:
                    body = text
                assert token not in body, (path.name, token)


# ---------------------------------------------------------------------------
# Tier 2: Held-data L1 verification (@pytest.mark.requires_s3)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def held_tables() -> dict[str, tuple]:
    """Each country's ``(waves, sample, cluster_features, has_panel_ids)``, read once."""
    return {c: audit._load_country_tables(c) for c in audit.TARGET_COUNTRIES}


@pytest.fixture(scope="module")
def held_boundary_audit(held_tables) -> dict[str, list[audit.BoundaryMetrics]]:
    """Compute boundary metrics once per country for the whole module."""
    return {
        c: audit.audit_country_boundaries(c, waves=w, sample_df=s, cf_df=cf)
        for c, (w, s, cf, _) in held_tables.items()
    }


@pytest.fixture(scope="module")
def held_albania_linkage(held_tables) -> dict[str, object]:
    """Compute Albania 2002->2003->2004 raw panel linkage once for the module."""
    _, s, _, has_panel_ids = held_tables["Albania"]
    return audit.audit_albania_panel_linkage(s, has_panel_ids)


@pytest.mark.requires_s3
class TestSiteCHeldBoundaryAudit:
    """Pin all 7 wave boundaries across Iraq, Timor-Leste, and Albania on held L1 data."""

    def test_iraq_2006_07_to_2012_serial_collision(self, held_boundary_audit):
        rows = held_boundary_audit["Iraq"]
        assert len(rows) == 1
        m = rows[0]
        assert (m.from_wave, m.to_wave) == ("2006-07", "2012")
        assert (m.n_sample_prev, m.n_sample_curr) == (17_822, 25_146)
        assert (m.n_distinct_v_prev, m.n_distinct_v_curr) == (2_961, 2_828)
        assert m.n_v_overlap == 2_735
        assert m.n_i_overlap == 0
        # Region: raw vs folded mosul == NAINAWA (129 mosul->NAINAWA pairs)
        assert m.cf_region_comparability == "unknown"
        assert m.cf_region_both == 2_735
        assert (m.cf_region_agree, m.cf_region_disagree) == (663, 2_072)
        assert (m.cf_region_folded_agree, m.cf_region_folded_disagree) == (792, 1_943)
        # Rural: 1,182 / 2,735 disagreements; 1 mixed 2012 cluster (GH #2627)
        assert (m.cf_rural_both, m.cf_rural_agree, m.cf_rural_disagree) == (2_735, 1_553, 1_182)
        assert (m.sample_rural_mixed_prev, m.sample_rural_mixed_curr) == (0, 1)
        assert (m.sample_rural_ov, m.sample_rural_agree, m.sample_rural_disagree) == (2_734, 1_552, 1_182)

    def test_timor_leste_2001_to_2007_08_serial_collision(self, held_boundary_audit):
        rows = held_boundary_audit["Timor-Leste"]
        assert len(rows) == 1
        m = rows[0]
        assert (m.from_wave, m.to_wave) == ("2001", "2007-08")
        assert (m.n_sample_prev, m.n_sample_curr) == (1_800, 4_477)
        assert (m.n_distinct_v_prev, m.n_distinct_v_curr) == (300, 300)
        assert m.n_v_overlap == 90
        assert m.n_i_overlap == 0
        # Region coding changes from C/E/W to R1..R5 (comparability: unknown)
        assert m.cf_region_comparability == "unknown"
        assert (m.cf_region_both, m.cf_region_agree, m.cf_region_disagree) == (90, 0, 90)
        # Comparable Rural flips on 43 / 90 (chance ~ 45.3)
        assert (m.cf_rural_both, m.cf_rural_agree, m.cf_rural_disagree) == (90, 47, 43)
        assert m.cf_rural_both - m.cf_rural_chance_agree == pytest.approx(45, abs=1)

    def test_albania_1996_directory_undeclared_documentation_only(self):
        info = audit.audit_albania_1996_directory_status()
        assert info["dir_exists"] is True
        assert info["declared_in_country_waves"] is False
        assert info["declared_waves"] == ["2002", "2003", "2004", "2005", "2008", "2012"]
        assert info["has_data_dir"] is False
        assert info["has_config_dir"] is False
        assert info["subdirs_1996"] == ["Documentation"]

    def test_albania_five_boundaries_panel_continuity_vs_cross_section_collisions(
        self, held_boundary_audit, held_albania_linkage
    ):
        rows = held_boundary_audit["Albania"]
        assert [(m.from_wave, m.to_wave) for m in rows] == [
            ("2002", "2003"),
            ("2003", "2004"),
            ("2004", "2005"),
            ("2005", "2008"),
            ("2008", "2012"),
        ]
        m02_03, m03_04, m04_05, m05_08, m08_12 = rows

        # 2002 -> 2003: panel follow-up keeps 2002 PSU; Region shifts from 36 district codes to 16 stratum codes
        assert (m02_03.n_distinct_v_prev, m02_03.n_distinct_v_curr, m02_03.n_v_overlap) == (450, 449, 449)
        assert (m02_03.n_v_na_prev, m02_03.n_v_na_curr) == (0, 46)
        assert m02_03.n_i_overlap == 0
        assert m02_03.cf_region_comparability == "changed"
        assert (m02_03.cf_region_agree, m02_03.cf_region_disagree) == (12, 437)
        assert m02_03.cf_rural_both == 0

        # 2003 -> 2004: panel follow-up keeps 2002 PSU; Region shifts from 16 stratum codes to 36 district names
        assert (m03_04.n_distinct_v_prev, m03_04.n_distinct_v_curr, m03_04.n_v_overlap) == (449, 448, 448)
        assert (m03_04.n_v_na_prev, m03_04.n_v_na_curr) == (46, 172)
        assert m03_04.n_i_overlap == 0
        assert m03_04.cf_region_comparability == "changed"
        assert (m03_04.cf_region_agree, m03_04.cf_region_disagree) == (0, 448)
        assert m03_04.cf_rural_both == 0

        # Raw 2002 -> 2003 -> 2004 linkage confirms 0 changed v and 0 renumbered clusters
        assert held_albania_linkage["country_has_panel_ids"] is False
        b23 = held_albania_linkage["boundary_2002_2003"]
        assert b23["v_na_sentinel_999"] == 46
        assert b23["linked_households_both_v"] == 1_717
        assert b23["households_same_v"] == 1_717
        assert b23["households_changed_v"] == 0
        assert b23["clusters_renumbered"] == 0

        b34 = held_albania_linkage["boundary_2003_2004"]
        assert b34["v_na_sentinels_995_999"] == 78
        assert b34["v_na_coverless"] == 94
        assert b34["cover_both_v"] == 1_697
        assert b34["cover_same_v"] == 1_697
        assert b34["cover_changed_v"] == 0
        assert b34["cover_clusters_renumbered"] == 0
        assert b34["pid_both_v"] == 1_697
        assert b34["pid_same_v"] == 1_697
        assert b34["pid_changed_v"] == 0
        assert b34["pid_clusters_renumbered"] == 0
        # The two linkages name the same households, not only the same number
        assert b34["cover_vs_pid_pairs"] == {
            "pairs_a": 1_697, "pairs_b": 1_697, "pairs_shared": 1_697,
            "pairs_only_a": 0, "pairs_only_b": 0,
        }

        d24 = held_albania_linkage["direct_2002_2004"]
        assert d24["linked_households_both_v"] == 1_711
        assert d24["households_same_v"] == 1_711
        assert d24["households_changed_v"] == 0

        # 2004 -> 2005: fresh draw shares all 448 v; against the 2002 anchor 90 flip Rural, 50 strata
        assert (m04_05.n_distinct_v_prev, m04_05.n_distinct_v_curr, m04_05.n_v_overlap) == (448, 480, 448)
        assert m04_05.n_i_overlap == 0
        assert m04_05.cf_region_comparability == "changed"
        anchor = held_albania_linkage["anchor_2004_2005_via_2002"]
        assert anchor == {
            "overlapping_v": 448,
            "rural_compared": 448, "rural_disagree": 90,
            "strata_compared": 448, "strata_disagree": 50,
        }

        # 2005 -> 2008: 450 shared v and 3,022 shared psu-hh keys; the design is not stated
        assert (m05_08.n_distinct_v_prev, m05_08.n_distinct_v_curr, m05_08.n_v_overlap) == (480, 450, 450)
        assert m05_08.n_i_overlap == 3_022
        assert m05_08.n_i_overlap_same_v == 3_022
        assert m05_08.n_i_overlap_rural_disagree == 493
        assert m05_08.n_i_overlap_strata_disagree == 145
        assert m05_08.n_cf_curr == 0
        assert (m05_08.sample_rural_ov, m05_08.sample_rural_agree, m05_08.sample_rural_disagree) == (450, 376, 74)
        assert m05_08.sample_strata_shared_vocab is True
        assert (m05_08.sample_strata_ov, m05_08.sample_strata_agree, m05_08.sample_strata_disagree) == (450, 428, 22)

        # 2008 -> 2012: fresh 834-PSU draw collides on all 450 v
        assert (m08_12.n_distinct_v_prev, m08_12.n_distinct_v_curr, m08_12.n_v_overlap) == (450, 834, 450)
        assert m08_12.n_i_overlap == 0
        assert (m08_12.n_cf_prev, m08_12.n_cf_curr) == (0, 0)
        assert (m08_12.sample_rural_ov, m08_12.sample_rural_agree, m08_12.sample_rural_disagree) == (450, 207, 243)
        assert m08_12.sample_strata_shared_vocab is True
        assert (m08_12.sample_strata_ov, m08_12.sample_strata_agree, m08_12.sample_strata_disagree) == (450, 161, 289)

    def test_item2_screen_and_cluster_warning_on_held_frames(self, held_tables):
        # On the shipped records: 4 candidate_collision, 3 unscreened (Albania 2002->2005)
        frames = {c: dict(waves=w, sample_df=s, cf_df=cf) for c, (w, s, cf, _) in held_tables.items()}
        before = {
            c: [
                (x.from_wave, x.to_wave, x.status)
                for x in audit.screen_undeclared_cluster_collisions(c, **frames[c])
            ]
            for c in audit.TARGET_COUNTRIES
        }
        assert before["Iraq"] == [("2006-07", "2012", "candidate_collision")]
        assert before["Timor-Leste"] == [("2001", "2007-08", "candidate_collision")]
        assert before["Albania"] == [
            ("2002", "2003", "unscreened_no_comparable_attribute"),
            ("2003", "2004", "unscreened_no_comparable_attribute"),
            ("2004", "2005", "unscreened_no_comparable_attribute"),
            ("2005", "2008", "candidate_collision"),
            ("2008", "2012", "candidate_collision"),
        ]

        # With the proposed records merged every boundary but Albania 2005->2008 is declared
        for country in audit.TARGET_COUNTRIES:
            merged = audit.load_merged_sampling_records(country)
            after = audit.screen_undeclared_cluster_collisions(
                country, sampling_recs=merged, **frames[country]
            )
            undeclared = [(x.from_wave, x.to_wave, x.status) for x in after if x.status != "declared"]
            assert undeclared == (
                [("2005", "2008", "candidate_collision")] if country == "Albania" else []
            )

            waves, s_df, _, _ = held_tables[country]
            s_idx = s_df.set_index(["i", "t"])
            sim = audit.simulate_cluster_identity_warning(
                s_idx, country=country, table="sample", waves=waves, records=merged
            )
            assert sim["warned"] is True
            assert sim["unchanged_identity"] is True

        # Real Albania 2002..2004 panel slice must remain silent
        alb_merged = audit.load_merged_sampling_records("Albania")
        alb_waves, alb_s, _, _ = held_tables["Albania"]
        alb_panel = alb_s.loc[alb_s["t"].isin(["2002", "2003", "2004"])].set_index(["i", "t"])
        sim_panel = audit.simulate_cluster_identity_warning(
            alb_panel, country="Albania", table="sample", waves=alb_waves, records=alb_merged
        )
        assert sim_panel["warned"] is False
        assert sim_panel["report"] is None
