"""GH #1710: Empirical asset-label collision census & Ruling E3 Preferred/Aggregate split tests.

Two tiers:
1. Offline synthetic & static tests (``-m "not requires_s3"``):
   - Synthetic Preferred uniqueness vs opt-in ``labels='Aggregate'`` additive
     ``Value`` summation (preserving non-additive payload on Preferred,
     projecting ``Value`` only on Aggregate, distinguishing real zero vs all-NA).
   - Country-local Ruling E3 split table validation for ``Togo``, ``Benin``,
     and ``CotedIvoire`` (coverage, strict injectivity, exact prior coarse
     preservation, alignment with reviewed ``Mali`` exemplar).
   - Static global ``harmonize_assets.org`` many-to-one audit, ``Ethiopia`` /
     ``Nigeria`` static config audits, and corpus-wide
     ``AssetLabelCollisionWarning`` scope audit.
   - Static checks that no library module or build closure reaches the audit.
2. Held-data verification tests (``@pytest.mark.requires_s3``):
   - Module-scoped loaders read each country's ``assets`` ONCE and pin exact
     current ``(t, i, j)`` collision counts across ``Togo`` (``2021-22``),
     ``Benin`` (``2018-19``, ``2021-22``), ``CotedIvoire`` (``2018-19``,
     ``2021-22``), ``Malawi`` (``2004-05``–``2024-25``), and ``Tanzania``
     (``2019-20``), and check ``0`` collisions and exact ``Aggregate`` ``Value``
     parity under the proposed ``Togo``/``Benin``/``CotedIvoire`` splits.
"""
from __future__ import annotations

import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _assets_preferred_collisions_audit as audit
from lsms_library import _build_registry
from lsms_library.country import Country


HEX_CHARS = frozenset("0123456789abcdef")


def _assert_64_hex(digest: str) -> None:
    assert isinstance(digest, str)
    assert len(digest) == 64
    assert set(digest) <= HEX_CHARS


# ---------------------------------------------------------------------------
# Part A — Offline synthetic & static unit tests (no microdata)
# ---------------------------------------------------------------------------

class TestGH1710SyntheticPreferredVsAggregate:
    def test_preferred_uniqueness_and_aggregate_additive_value_summation(self):
        # Synthetic EHCVM pre-relabel frame covering:
        # - 3-way Furniture collision (HH-A)
        # - 2-way Cooker collision with real zero + missing Value (HH-A)
        # - 2-way Computer collision with all-NA Value (HH-B) -> stays NA in Aggregate
        # - Distinct wave variants (Bicyclette in W1 vs Bicyclette, vélo de course in W2)
        rows = [
            ("2018-19", "synth-hh-001", "Salon  (Fauteuils et table basse)", 1.0, 4.0, 120_000.0, 200_000.0),
            ("2018-19", "synth-hh-001", "Table à manger  (table + chaises)", 1.0, 3.0, 80_000.0, 110_000.0),
            ("2018-19", "synth-hh-001", "Armoires et autres meubles", 2.0, 6.0, 50_000.0, 90_000.0),
            ("2018-19", "synth-hh-001", "Cuisinière à gaz ou électrique", 1.0, 2.0, 0.0, 45_000.0),
            ("2018-19", "synth-hh-001", "Foyers améliorés", 2.0, 1.0, np.nan, 5_000.0),
            ("2018-19", "synth-hh-001", "Bicyclette", 1.0, 5.0, 30_000.0, 60_000.0),
            ("2018-19", "synth-hh-002", "Ordinateur", 1.0, 2.0, np.nan, 180_000.0),
            ("2018-19", "synth-hh-002", "Tablette", 1.0, 1.0, np.nan, 75_000.0),
            ("2021-22", "synth-hh-001", "Bicyclette, vélo de course", 1.0, 1.0, 55_000.0, 70_000.0),
        ]
        df_raw = (
            pd.DataFrame(
                rows,
                columns=["t", "i", "j", "Quantity", "Age", "Value", "Purchase Price"],
            )
            .set_index(["i", "t", "j"])
            .astype("Float64")
        )
        prop_local = audit.build_proposed_harmonize_assets_table("Benin")
        old_map = dict(zip(prop_local["Original Label"], prop_local["Aggregate Label"]))

        # Legacy coarse map collides on 3 groups (Furniture 3 rows, Cooker 2 rows, Computer 2 rows)
        legacy_census = audit.measure_collisions_on_frame(df_raw, old_map)
        assert legacy_census["raw_is_unique"] is True
        assert legacy_census["mapped_is_unique"] is False
        assert legacy_census["collision_groups"] == 3
        assert legacy_census["collision_affected_rows"] == 7
        assert legacy_census["excess_rows"] == 4
        # Privacy check: synthetic household IDs must never appear in census output
        assert "synth-hh-001" not in str(legacy_census)
        assert "synth-hh-002" not in str(legacy_census)

        w1 = legacy_census["waves"]["2018-19"]
        assert w1["by_bucket"]["Furniture"]["groups"] == 1
        assert w1["by_bucket"]["Furniture"]["affected_rows"] == 3
        assert w1["by_bucket"]["Furniture"]["excess_rows"] == 2
        assert w1["by_bucket"]["Furniture"]["total_val"] == pytest.approx(250_000.0)
        assert w1["by_bucket"]["Furniture"]["dropped_val"] == pytest.approx(130_000.0)
        assert w1["by_bucket"]["Furniture"]["total_qty"] == pytest.approx(4.0)
        assert w1["by_bucket"]["Furniture"]["dropped_qty"] == pytest.approx(3.0)

        # Proposed Ruling E3 split eliminates all Preferred collisions and preserves exact Aggregate Value
        sim = audit.simulate_preferred_and_aggregate(df_raw, prop_local, current_mapping=old_map)
        assert sim["n_rows_input"] == 9
        assert sim["n_rows_preferred"] == 9
        assert sim["preferred_is_unique"] is True
        assert sim["preferred_collision_groups"] == 0
        assert sim["preferred_excess_rows"] == 0
        assert sim["payload_exact_preserved"] is True
        assert sim["additive_columns"] == ["Value"]
        assert sim["aggregate_rows"] == 5  # 9 - 4 collapsed coarse rows
        assert sim["aggregate_is_unique"] is True
        assert sim["aggregate_unmatched_labels"] == 0
        assert sim["aggregate_value_sum"] == pytest.approx(335_000.0)
        assert sim["aggregate_all_na_groups"] == 1  # Computer group stays NA
        assert sim["aggregate_zero_groups"] == 1  # Cooker group (0.0 + NA) stays 0.0
        assert sim["aggregate_matches_legacy_value"] is True
        assert sim["aggregate_max_abs_diff"] == pytest.approx(0.0)

    def test_country_aggregate_asset_labels_real_method_value_only(self):
        # Exercise real Country._aggregate_asset_labels on a synthetic Preferred frame
        prop_local = audit.build_proposed_harmonize_assets_table("Togo")
        prop_merged = audit.merge_with_global_harmonize_assets(prop_local)
        c = Country("Togo", preload_panel_ids=False)
        cm = dict(c.categorical_mapping)
        cm["harmonize_assets"] = prop_merged
        c.__dict__["_categorical_mapping_cache"] = cm

        pref_rows = [
            ("synth-hh-1", "2021-22", "Living Room Set (Armchairs and Coffee Table)", 1.0, 2.0, 100_000.0, 150_000.0),
            ("synth-hh-1", "2021-22", "Dining Table and Chairs", 1.0, 5.0, 50_000.0, 70_000.0),
            ("synth-hh-1", "2021-22", "Computer", 1.0, 1.0, np.nan, 200_000.0),
            ("synth-hh-1", "2021-22", "Tablet", 1.0, 1.0, np.nan, 80_000.0),
            ("synth-hh-2", "2021-22", "Charcoal Iron", 1.0, 3.0, 0.0, 3_000.0),
            ("synth-hh-2", "2021-22", "Electric Iron", 1.0, 1.0, np.nan, 10_000.0),
        ]
        df_pref = (
            pd.DataFrame(
                pref_rows,
                columns=["i", "t", "j", "Quantity", "Age", "Value", "Purchase Price"],
            )
            .set_index(["i", "t", "j"])
            .astype("Float64")
        )
        df_agg = c._aggregate_asset_labels(df_pref)
        assert list(df_agg.columns) == ["Value"]
        assert df_agg.index.is_unique
        assert len(df_agg) == 3
        assert df_agg.loc[("synth-hh-1", "2021-22", "Furniture"), "Value"] == pytest.approx(150_000.0)
        assert pd.isna(df_agg.loc[("synth-hh-1", "2021-22", "Computer"), "Value"])
        assert df_agg.loc[("synth-hh-2", "2021-22", "Iron"), "Value"] == pytest.approx(0.0)


class TestGH1710ProposedSplitAndStaticAudits:
    @pytest.mark.parametrize("country_name,expected_rows", [
        ("Togo", 47),
        ("Benin", 47),
        ("CotedIvoire", 45),
    ])
    def test_proposed_split_tables_complete_injective_and_match_mali_exemplar(
        self, country_name, expected_rows
    ):
        tbl = audit.build_proposed_harmonize_assets_table(country_name)
        assert len(tbl) == expected_rows
        assert list(tbl.columns) == ["Original Label", "Preferred Label", "Aggregate Label"]
        assert tbl["Original Label"].is_unique
        assert tbl["Preferred Label"].is_unique

        # Verify exact alignment with reviewed Mali exemplar (PR #1929)
        mali_tbl = audit.load_country_local_harmonize_assets("Mali")
        assert mali_tbl is not None
        mali_lookup = {
            r["Original Label"]: (r["Preferred Label"], r["Aggregate Label"])
            for _, r in mali_tbl.iterrows()
        }
        for orig, pref, agg in tbl.itertuples(index=False, name=None):
            assert mali_lookup[orig] == (pref, agg)

        org_text = audit.format_proposed_org_table(country_name)
        assert org_text.startswith("#+name: harmonize_assets\n")
        assert "| Original Label" in org_text
        assert "Aggregate Label" in org_text

    def test_global_harmonize_assets_and_isa_static_audits(self):
        g = audit.audit_global_harmonize_assets_table()
        # The same table, counted from its text.
        text = audit._global_harmonize_assets_path().read_text(encoding="utf-8")
        body = text.split("#+name: harmonize_assets", 1)[1]
        lines = [ln for ln in body.splitlines() if ln.startswith("|") and not ln.startswith("|-")]
        header, *rows = [[c.strip() for c in ln.strip("|").split("|")] for ln in lines]
        targets = pd.Series([r[header.index("Preferred Label")] for r in rows]).value_counts()
        assert g["n_rows"] == len(rows) > 100
        assert g["n_many_to_one_targets"] == int((targets > 1).sum())
        assert (
            g["n_semantic_coarse_targets"] + g["n_spelling_or_case_only_targets"]
            == g["n_many_to_one_targets"]
        )
        assert "Truck/Van" in g["semantic_coarse_targets"]
        assert "Appliances" in g["semantic_coarse_targets"]
        assert "Other" in g["semantic_coarse_targets"]
        assert "Furniture" in g["semantic_coarse_targets"]

        eth = audit.audit_static_isa_config("Ethiopia")
        assert eth["declares_assets"] is True
        assert eth["declares_value"] is False
        assert eth["aggregate_labels_supported_by_schema"] is False
        assert eth["inherits_global_only"] is True
        assert set(eth["waves_declaring_assets"]) == {
            "2011-12", "2013-14", "2015-16", "2018-19", "2021-22"
        }

        nga = audit.audit_static_isa_config("Nigeria")
        assert nga["declares_assets"] is True
        assert nga["declares_value"] is True
        assert nga["inherits_global_only"] is True
        assert set(nga["waves_declaring_assets"]) == {
            "2010-11", "2012-13", "2015-16", "2018-19"
        }
        assert nga["waves_declaring_assets"]["2010-11"]["is_multi_df"] is True
        assert nga["waves_declaring_assets"]["2012-13"]["is_multi_df"] is True

    def test_warning_scope_corpus_audit(self, tmp_path, monkeypatch):
        """Four invented countries, one for each answer the audit can give."""
        split = (
            "| Original Label | Preferred Label | Aggregate Label |\n|-\n"
            "| Fer a | Iron A | Iron |\n| Fer b | Iron B | Iron |\n"
        )
        coarse = (
            "| Original Label | Preferred Label |\n|-\n| Fer a | Iron |\n| Fer b | Iron |\n"
        )
        for name, table, assets in (
            ("Coarse", coarse, True), ("Split", split, True),
            ("GlobalOnly", None, True), ("NoAssets", coarse, False),
        ):
            d = tmp_path / name / "_"
            d.mkdir(parents=True)
            line = "  assets:\n    index: (t, i, j)\n" if assets else "  shocks:\n    index: (t, i)\n"
            (d / "data_scheme.yml").write_text("Data Scheme:\n" + line)
            if table is not None:
                (d / "categorical_mapping.org").write_text("#+name: harmonize_assets\n" + table)
        monkeypatch.setattr(audit, "countries_root", lambda: tmp_path)
        monkeypatch.setattr(audit, "_ASSET_LABEL_COLLISION_COUNTRIES", frozenset({"Split"}))
        out = audit.audit_warning_scope_corpus()
        assert out["n_assets_countries"] == 3
        assert out["global_only_countries"] == ["GlobalOnly"]
        assert out["unmonitored_local_many_to_one_countries"] == ["Coarse"]
        assert out["monitored_all_have_aggregate_column"] is True

        monkeypatch.setattr(audit, "_ASSET_LABEL_COLLISION_COUNTRIES", frozenset({"Coarse"}))
        out = audit.audit_warning_scope_corpus()
        assert out["unmonitored_local_many_to_one_countries"] == []
        assert out["monitored_all_have_aggregate_column"] is False

    def test_proposal_still_builds_after_a_country_lands_its_split(self, monkeypatch):
        before = audit.build_proposed_harmonize_assets_table("Togo")
        monkeypatch.setattr(audit, "load_country_local_harmonize_assets", lambda _name: before.copy())
        after = audit.build_proposed_harmonize_assets_table("Togo")
        pd.testing.assert_frame_equal(after, before)
        coarse = audit.coarse_mapping(audit.merge_with_global_harmonize_assets(after))
        assert coarse["Fer à repasser à charbon"] == coarse["Fer à repasser électrique"] == "Iron"

        wrong = before.assign(**{"Aggregate Label": "Other"})
        monkeypatch.setattr(audit, "load_country_local_harmonize_assets", lambda _name: wrong)
        with pytest.raises(ValueError, match="Aggregate mismatch"):
            audit.build_proposed_harmonize_assets_table("Togo")


class TestGH1710StaticReach:
    def test_audit_module_unimported_by_all_runtime_modules(self):
        pkg_root = Path(ll.__file__).resolve().parent
        audit_path = Path(audit.__file__).resolve()
        importers: list[str] = []
        for py in pkg_root.rglob("*.py"):
            if py.resolve() == audit_path:
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_assets_preferred_collisions_audit" in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_assets_preferred_collisions_audit" in mod or any(
                        a.name == "_assets_preferred_collisions_audit" for a in node.names
                    ):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == []

    def test_zero_build_transforms_closure_coupling(self):
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, f"Empty closure for {name}"
            for part in parts:
                assert "_assets_preferred_collisions_audit" not in str(part)

    def test_cache_hashes_are_deterministic(self):
        fp_assets = _build_registry.build_transforms_fingerprint("assets")
        _assert_64_hex(fp_assets)
        assert _build_registry.build_transforms_fingerprint("assets") == fp_assets

        targets = [
            ("Togo", ["2018", "2021-22"]),
            ("Benin", ["2018-19", "2021-22"]),
            ("CotedIvoire", ["2018-19", "2021-22"]),
            ("Malawi", ["2004-05", "2010-11", "2013-14", "2016-17", "2019-20", "2024-25"]),
            ("Tanzania", ["2019-20"]),
        ]
        for cname, waves in targets:
            c = Country(cname, preload_panel_ids=False)
            h1 = c._table_cache_hash("assets", waves)
            h2 = c._table_cache_hash("assets", waves)
            _assert_64_hex(h1)
            assert h1 == h2
            for w in waves:
                wh1 = c[w]._input_hash("assets")
                wh2 = c[w]._input_hash("assets")
                _assert_64_hex(wh1)
                assert wh1 == wh2


# ---------------------------------------------------------------------------
# Part B — Held-data verification tests (loaded ONCE per country via cache)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def held_togo():
    return audit.audit_held_country_assets("Togo", ("2021-22",), simulate_split=True)


@pytest.fixture(scope="module")
def held_benin():
    return audit.audit_held_country_assets("Benin", None, simulate_split=True)


@pytest.fixture(scope="module")
def held_cotedivoire():
    return audit.audit_held_country_assets("CotedIvoire", None, simulate_split=True)


@pytest.fixture(scope="module")
def held_malawi():
    return audit.audit_held_country_assets("Malawi", None, simulate_split=False)


@pytest.fixture(scope="module")
def held_tanzania():
    return audit.audit_held_country_assets("Tanzania", None, simulate_split=False)


@pytest.mark.requires_s3
@pytest.mark.filterwarnings("ignore")
class TestGH1710HeldItem1EHCVMCollisionsAndSplit:
    def test_togo_2021_22_exact_collisions_and_zero_collision_split(self, held_togo):
        cur = held_togo["coarse"]
        assert held_togo["served_rows"] == 33_619
        assert cur["raw_is_unique"] is True
        assert cur["mapped_is_unique"] is False
        assert cur["collision_groups"] == 784
        assert cur["collision_affected_rows"] == 1_742
        assert cur["excess_rows"] == 958

        w = cur["waves"]["2021-22"]
        assert w["total_rows"] == 33_619
        assert w["n_households"] == 6_320
        assert w["n_raw_items"] == 43
        assert w["n_unmapped_items"] == 0
        assert w["raw_dup_rows"] == 0
        assert w["by_bucket"]["Furniture"]["groups"] == 498
        assert w["by_bucket"]["Furniture"]["excess_rows"] == 650
        assert w["by_bucket"]["Cooker"]["groups"] == 144
        assert w["by_bucket"]["Cooker"]["excess_rows"] == 163
        assert w["by_bucket"]["DVD/CD Player"]["groups"] == 65
        assert w["by_bucket"]["Iron"]["groups"] == 47
        assert w["by_bucket"]["Computer"]["groups"] == 20
        assert w["by_bucket"]["Appliances"]["groups"] == 9
        assert w["by_bucket"]["Camera"]["groups"] == 1
        assert w["coll_val"] == pytest.approx(110_470_243.0)
        assert w["dropped_val"] == pytest.approx(43_431_000.0)
        assert w["dropped_qty"] == pytest.approx(1_259.0)

        sim = held_togo["proposed_split"]
        assert sim["preferred_is_unique"] is True
        assert sim["preferred_collision_groups"] == 0
        assert sim["preferred_excess_rows"] == 0
        assert sim["payload_exact_preserved"] is True
        assert sim["aggregate_rows"] == 32_661
        assert sim["aggregate_is_unique"] is True
        assert sim["aggregate_unmatched_labels"] == 0
        assert sim["aggregate_matches_legacy_value"] is True
        assert sim["aggregate_max_abs_diff"] == pytest.approx(0.0)

    def test_benin_exact_collisions_and_zero_collision_split(self, held_benin):
        cur = held_benin["coarse"]
        assert held_benin["served_rows"] == 78_526
        assert cur["raw_is_unique"] is True
        assert cur["mapped_is_unique"] is False
        assert cur["collision_groups"] == 2_923
        assert cur["collision_affected_rows"] == 6_655
        assert cur["excess_rows"] == 3_732

        w18 = cur["waves"]["2018-19"]
        assert w18["total_rows"] == 38_191
        assert w18["coll_groups"] == 1_459
        assert w18["affected_rows"] == 3_320
        assert w18["excess_rows"] == 1_861
        assert w18["by_bucket"]["Furniture"]["groups"] == 1_199
        assert w18["by_bucket"]["Cooker"]["groups"] == 127
        assert w18["by_bucket"]["DVD/CD Player"]["groups"] == 58
        assert w18["by_bucket"]["Iron"]["groups"] == 34
        assert w18["by_bucket"]["Computer"]["groups"] == 23
        assert w18["by_bucket"]["Appliances"]["groups"] == 11
        assert w18["by_bucket"]["Musical Instrument"]["groups"] == 4
        assert w18["by_bucket"]["Camera"]["groups"] == 3
        assert w18["coll_val"] == pytest.approx(222_636_150.0)
        assert w18["dropped_val"] == pytest.approx(83_003_850.0)

        w21 = cur["waves"]["2021-22"]
        assert w21["total_rows"] == 40_335
        assert w21["coll_groups"] == 1_464
        assert w21["affected_rows"] == 3_335
        assert w21["excess_rows"] == 1_871
        assert w21["by_bucket"]["Furniture"]["groups"] == 1_326
        assert w21["by_bucket"]["Cooker"]["groups"] == 75
        assert w21["by_bucket"]["Iron"]["groups"] == 26
        assert w21["by_bucket"]["Appliances"]["groups"] == 13
        assert w21["by_bucket"]["DVD/CD Player"]["groups"] == 12
        assert w21["by_bucket"]["Computer"]["groups"] == 7
        assert w21["by_bucket"]["Camera"]["groups"] == 5
        assert w21["coll_val"] == pytest.approx(240_286_580.0)
        assert w21["dropped_val"] == pytest.approx(84_359_300.0)

        sim = held_benin["proposed_split"]
        assert sim["preferred_is_unique"] is True
        assert sim["preferred_collision_groups"] == 0
        assert sim["preferred_excess_rows"] == 0
        assert sim["payload_exact_preserved"] is True
        assert sim["aggregate_rows"] == 74_794
        assert sim["aggregate_is_unique"] is True
        assert sim["aggregate_unmatched_labels"] == 0
        assert sim["aggregate_matches_legacy_value"] is True
        assert sim["aggregate_max_abs_diff"] == pytest.approx(0.0)

    def test_cotedivoire_exact_collisions_and_zero_collision_split(self, held_cotedivoire):
        cur = held_cotedivoire["coarse"]
        assert held_cotedivoire["served_rows"] == 143_737
        assert cur["raw_is_unique"] is True
        assert cur["mapped_is_unique"] is False
        assert cur["collision_groups"] == 3_395
        assert cur["collision_affected_rows"] == 7_652
        assert cur["excess_rows"] == 4_257

        w18 = cur["waves"]["2018-19"]
        assert w18["total_rows"] == 66_857
        assert w18["coll_groups"] == 1_742
        assert w18["affected_rows"] == 3_911
        assert w18["excess_rows"] == 2_169
        assert w18["by_bucket"]["Furniture"]["groups"] == 1_423
        assert w18["by_bucket"]["Cooker"]["groups"] == 125
        assert w18["by_bucket"]["DVD/CD Player"]["groups"] == 91
        assert w18["by_bucket"]["Computer"]["groups"] == 63
        assert w18["by_bucket"]["Iron"]["groups"] == 23
        assert w18["by_bucket"]["Appliances"]["groups"] == 10
        assert w18["by_bucket"]["Camera"]["groups"] == 6
        assert w18["by_bucket"]["Other"]["groups"] == 1
        assert w18["coll_val"] == pytest.approx(217_073_340.0)
        assert w18["dropped_val"] == pytest.approx(85_912_650.0)

        w21 = cur["waves"]["2021-22"]
        assert w21["total_rows"] == 76_880
        assert w21["coll_groups"] == 1_653
        assert w21["affected_rows"] == 3_741
        assert w21["excess_rows"] == 2_088
        assert w21["by_bucket"]["Furniture"]["groups"] == 1_413
        assert w21["by_bucket"]["Cooker"]["groups"] == 125
        assert w21["by_bucket"]["Computer"]["groups"] == 46
        assert w21["by_bucket"]["DVD/CD Player"]["groups"] == 31
        assert w21["by_bucket"]["Appliances"]["groups"] == 18
        assert w21["by_bucket"]["Iron"]["groups"] == 15
        assert w21["by_bucket"]["Camera"]["groups"] == 3
        assert w21["by_bucket"]["Musical Instrument"]["groups"] == 1
        assert w21["by_bucket"]["Other"]["groups"] == 1
        assert w21["coll_val"] == pytest.approx(257_606_594.0)
        assert w21["dropped_val"] == pytest.approx(86_957_637.0)

        sim = held_cotedivoire["proposed_split"]
        assert sim["preferred_is_unique"] is True
        assert sim["preferred_collision_groups"] == 0
        assert sim["preferred_excess_rows"] == 0
        assert sim["payload_exact_preserved"] is True
        assert sim["aggregate_rows"] == 139_480
        assert sim["aggregate_is_unique"] is True
        assert sim["aggregate_unmatched_labels"] == 0
        assert sim["aggregate_matches_legacy_value"] is True
        assert sim["aggregate_max_abs_diff"] == pytest.approx(0.0)


@pytest.mark.requires_s3
@pytest.mark.filterwarnings("ignore")
class TestGH1710HeldItem2ISAGlobalInheritance:
    def test_malawi_six_waves_zero_global_inheritance_collisions(self, held_malawi):
        cur = held_malawi["current"]
        assert held_malawi["served_rows"] == 422_826
        assert cur["raw_is_unique"] is True
        assert cur["mapped_is_unique"] is True
        assert cur["collision_groups"] == 0
        assert cur["collision_affected_rows"] == 0
        assert cur["excess_rows"] == 0

        expected_waves = {
            "2004-05": (214_285, 19, 6),
            "2010-11": (43_473, 32, 8),
            "2013-14": (17_622, 32, 0),  # ALL-CAPS labels
            "2016-17": (42_447, 33, 8),
            "2019-20": (38_470, 34, 8),
            "2024-25": (66_529, 36, 8),
        }
        assert set(cur["waves"]) == set(expected_waves)
        for wave, (n_rows, n_raw, n_mapped) in expected_waves.items():
            winfo = cur["waves"][wave]
            assert winfo["total_rows"] == n_rows
            assert winfo["n_raw_items"] == n_raw
            assert winfo["n_mapped_items"] == n_mapped
            assert winfo["raw_dup_rows"] == 0
            assert winfo["coll_groups"] == 0
            assert held_malawi["counterfactual_casefold_global"][wave]["n_casefold_collision_targets"] == 0

    def test_tanzania_2019_20_zero_global_inheritance_collisions(self, held_tanzania):
        cur = held_tanzania["current"]
        assert held_tanzania["served_rows"] == 61_725
        assert cur["raw_is_unique"] is True
        assert cur["mapped_is_unique"] is True
        assert cur["collision_groups"] == 0
        assert cur["collision_affected_rows"] == 0
        assert cur["excess_rows"] == 0

        w = cur["waves"]["2019-20"]
        assert w["total_rows"] == 61_725
        assert w["n_households"] == 1_182
        assert w["n_raw_items"] == 53
        assert w["n_mapped_items"] == 0  # ALL-CAPS labels
        assert w["n_unmapped_items"] == 53
        assert w["raw_dup_rows"] == 0
        assert held_tanzania["counterfactual_casefold_global"]["2019-20"]["n_casefold_hits"] == 7
        assert held_tanzania["counterfactual_casefold_global"]["2019-20"]["n_casefold_collision_targets"] == 0
