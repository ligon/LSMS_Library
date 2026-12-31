"""Historical SUM vs MEAN diagnostic for Niger ECVMA2 (#2718, GH #2249).

These controls describe the source and the two counterfactuals. The served
stage-specific construction is tested in test_gh2249_niger_stage_dedup.py.

Two tiers:
  1. Synthetic offline unit tests (always run, data-free): verify repeated-key
     detection and cross-roster alignment, exact stage-block repetition counting
     with sentinel handling, ``sum`` vs ``mean`` per-hectare intensity
     discrimination under both duplication and crop-split regimes, 2011-12
     longitudinal DiD logic, and strict build-closure / zero cache-hash
     coupling via AST scan, ``_BUILD_TRANSFORMS`` inspection, and deterministic
     64-hex hash checks (zero hardcoded hex digests).
  2. Held-data L1 tests (``@pytest.mark.requires_s3``): pin every GH #2249
     baseline count (5,139 lines, 405 repeated keys / 912 lines / 507 excess,
     cross-roster alignment, 36 / 88 / 10 / 14 exact non-family stage-block
     repetitions totalling 1,576 days and 1,403,795 FCFA, 2011-12 6,662 unique
     keys) and the per-hectare / longitudinal benchmark ratios.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry as R
from lsms_library import _niger_2014_2a_labour_audit as audit
from lsms_library.country import Country, Wave
from tests._section2a_checks import private_section2a_check


REPO_ROOT = Path(__file__).resolve().parents[1]
PKG_ROOT = REPO_ROOT / "lsms_library"


def _blank_as2ap2_row(grappe: int, menage: int, ext: int, order: int, field: int, parcel: int) -> dict:
    row: dict = {
        "PASSAGE": 2,
        "GRAPPE": grappe,
        "MENAGE": menage,
        "EXTENSION": ext,
        "AS02AQA": order,
        "AS02AQ01": field,
        "AS02AQ03": parcel,
        "AS02AQ04": 1,
        "AS02AQE": order,
        "AS02AQ01_05": field,
        "AS02AQ03_05": parcel,
        "AS02AQF": order,
        "AS02AQ01_06": field,
        "AS02AQ03_06": parcel,
        "AS02AQG": order,
        "AS02AQ01_07": field,
        "AS02AQ03_07": parcel,
    }
    for q in (*range(28, 34), *range(36, 42)):
        row[f"AS02AQ{q}A"] = np.nan
        row[f"AS02AQ{q}B"] = np.nan
    for q in (34, 35, 42, 43):
        row[f"AS02AQ{q}A"] = 2
        for x in ("B", "C", "D", "E"):
            row[f"AS02AQ{q}{x}"] = np.nan
    return row


def _synthetic_alignment_fixture():
    """Synthetic fixture with 2 repeated keys (x2 and x3) and 1 single-line key."""
    r1 = _blank_as2ap2_row(901, 1, 0, 1, 1, 1)  # repeated key A (x2), order 1
    r2 = _blank_as2ap2_row(901, 1, 0, 2, 1, 1)  # repeated key A (x2), order 2
    r3 = _blank_as2ap2_row(901, 2, 0, 1, 1, 1)  # repeated key B (x3), order 1
    r4 = _blank_as2ap2_row(901, 2, 0, 2, 1, 1)  # repeated key B (x3), order 2
    r5 = _blank_as2ap2_row(901, 2, 0, 3, 1, 1)  # repeated key B (x3), order 3
    r6 = _blank_as2ap2_row(901, 3, 0, 1, 1, 1)  # single-line key C
    as2ap2 = pd.DataFrame([r1, r2, r3, r4, r5, r6])

    # Planting AS2AP1: key A once, key B omitted, key C once
    as2ap1 = pd.DataFrame([
        dict(GRAPPE=901, MENAGE=1, EXTENSION=0, AS02AQA=1, AS01Q01=1, AS01Q03=1),
        dict(GRAPPE=901, MENAGE=3, EXTENSION=0, AS02AQA=1, AS01Q01=1, AS01Q03=1),
    ])
    # Harvest area roster AS1P2: key A once (order 1), key B twice (orders 1, 2)
    as1p2 = pd.DataFrame([
        dict(GRAPPE=901, MENAGE=1, EXTENSION=0, AS01QA=1, AS01Q01=1, AS01Q03=1),
        dict(GRAPPE=901, MENAGE=2, EXTENSION=0, AS01QA=1, AS01Q01=1, AS01Q03=1),
        dict(GRAPPE=901, MENAGE=2, EXTENSION=0, AS01QA=2, AS01Q01=1, AS01Q03=1),
        dict(GRAPPE=901, MENAGE=3, EXTENSION=0, AS01QA=1, AS01Q01=1, AS01Q03=1),
    ])
    # Pass-2 Section 1 parcel-crop continuation AS1AP2: exact match for key A
    as1ap2 = pd.DataFrame([
        dict(GRAPPE=901, MENAGE=1, EXTENSION=0, AS01QB=1, AS01Q01=1, AS01Q03=1),
        dict(GRAPPE=901, MENAGE=1, EXTENSION=0, AS01QB=2, AS01Q01=1, AS01Q03=1),
        dict(GRAPPE=901, MENAGE=2, EXTENSION=0, AS01QB=1, AS01Q01=1, AS01Q03=1),
        dict(GRAPPE=901, MENAGE=2, EXTENSION=0, AS01QB=2, AS01Q01=1, AS01Q03=1),
    ])
    # Harvest crop roster AS2E1P2: key A exact order set + distinct crops (1, 8);
    # key B orders 1,2 match same crop (1, 1) -> same-crop collision
    as2e1p2 = pd.DataFrame([
        dict(GRAPPE=901, MENAGE=1, EXTENSION=0, AS02EQ0=1, AS02EQ01=1, AS02EQ03=1, CULTURE=1),
        dict(GRAPPE=901, MENAGE=1, EXTENSION=0, AS02EQ0=2, AS02EQ01=1, AS02EQ03=1, CULTURE=8),
        dict(GRAPPE=901, MENAGE=2, EXTENSION=0, AS02EQ0=1, AS02EQ01=1, AS02EQ03=1, CULTURE=1),
        dict(GRAPPE=901, MENAGE=2, EXTENSION=0, AS02EQ0=2, AS02EQ01=1, AS02EQ03=1, CULTURE=1),
        dict(GRAPPE=901, MENAGE=3, EXTENSION=0, AS02EQ0=1, AS02EQ01=1, AS02EQ03=1, CULTURE=2),
    ])
    return as2ap2, as2ap1, as1p2, as1ap2, as2e1p2


def _synthetic_intensity_fixture(mode: str):
    """Build synthetic 2-cluster panel fixture under 'duplicate' or 'split' regime.

    Single-line intercropped controls have true sowing=20 days/ha, harvest=10 days/ha
    (total 30 days/ha) and Pass-1 placebo=5 days/ha.
    Repeated-key parcels have K=2 lines:
      - mode=='duplicate': each line records the full 20+10 days/ha -> SUM=60 (2x), MEAN=30 (1x).
      - mode=='split':     each line records half (10+5 days/ha) -> SUM=30 (1x), MEAN=15 (0.5x).
    """
    rows_2a2, rows_2a1, rows_e1, area_rows_14 = [], [], [], []
    rows_11_p2, area_rows_11 = [], []
    rng = np.random.default_rng(42)

    for cl_idx, grappe in enumerate((901, 902)):
        cl_shift = 1.0 if cl_idx == 0 else 1.4
        # 12 single-line intercropped controls per cluster + 8 repeated-key parcels per cluster
        for m in range(1, 21):
            is_rep = m > 12
            area = float(round(0.8 + 0.15 * (m % 7), 3))
            noise = float(np.exp(rng.normal(0.0, 0.05)))
            true_sow = round(20.0 * cl_shift * area * noise, 2)
            true_harv = round(10.0 * cl_shift * area * noise, 2)
            true_pp = round(5.0 * cl_shift * area * noise, 2)
            hid_str = f"{grappe}0{m:02d}0"

            area_rows_14.append(dict(i=hid_str, plot_id="1_1", Area=area))
            rows_2a1.append(dict(
                GRAPPE=grappe, MENAGE=m, EXTENSION=0, AS02AQA=1, AS01Q01=1, AS01Q03=1,
                AS02AQ17B=true_pp, AS02AQ23A=2, AS02AQ24A=2,
            ))
            rows_e1.append(dict(GRAPPE=grappe, MENAGE=m, EXTENSION=0, AS02EQ0=1, AS02EQ01=1, AS02EQ03=1, CULTURE=1))
            rows_e1.append(dict(GRAPPE=grappe, MENAGE=m, EXTENSION=0, AS02EQ0=2, AS02EQ01=1, AS02EQ03=1, CULTURE=8))

            if is_rep:
                factor = 1.0 if mode == "duplicate" else 0.5
                for o in (1, 2):
                    r = _blank_as2ap2_row(grappe, m, 0, o, 1, 1)
                    r["AS02AQ28A"] = 1
                    r["AS02AQ28B"] = round(true_sow * factor, 2)
                    r["AS02AQ36A"] = 1
                    r["AS02AQ36B"] = round(true_harv * factor, 2)
                    rows_2a2.append(r)
            else:
                r = _blank_as2ap2_row(grappe, m, 0, 1, 1, 1)
                r["AS02AQ28A"] = 1
                r["AS02AQ28B"] = true_sow
                r["AS02AQ36A"] = 1
                r["AS02AQ36B"] = true_harv
                rows_2a2.append(r)

            # Matching 2011-12 single-line baseline for same panel household
            hid_11 = grappe * 1000 + m * 10
            area_rows_11.append(dict(i=str(hid_11), plot_id="1_1", Area=area))
            rows_11_p2.append(dict(
                hid=hid_11, as01q03=1, as01q05=1,
                as02aq28b=true_sow, as02aq36b=true_harv,
                as02aq34a=2, as02aq35a=2, as02aq42a=2, as02aq43a=2,
            ))

    id_map = {f"{g}0{m:02d}0": str(g * 1000 + m * 10) for g in (901, 902) for m in range(1, 21)}
    return (
        pd.DataFrame(rows_2a2),
        pd.DataFrame(rows_2a1),
        pd.DataFrame(rows_e1),
        pd.DataFrame(area_rows_14).assign(i=lambda d: d["i"].map(id_map)),
        pd.DataFrame(rows_11_p2),
        pd.DataFrame(area_rows_11),
        id_map,
    )


class TestNiger20142AAuditSynthetic:
    def test_repeated_key_detection_and_cross_roster_alignment(self):
        as2ap2, as2ap1, as1p2, as1ap2, as2e1p2 = _synthetic_alignment_fixture()
        before = as2ap2.copy(deep=True)

        res = audit.audit_as2ap2_repeated_keys(
            as2ap2, as2ap1=as2ap1, as1p2=as1p2, as1ap2=as1ap2, as2e1p2=as2e1p2
        )
        assert as2ap2.equals(before)
        assert res["n_rows"] == 6
        assert res["order_key_unique"] is True
        assert res["n_distinct_parcels"] == 3
        assert res["n_repeated_keys"] == 2
        assert res["n_repeated_rows"] == 5
        assert res["n_excess_rows"] == 3
        assert res["n_repeated_households"] == 2
        assert res["multiplicity_counts"] == {2: 1, 3: 1}
        assert all(v == 0 for v in res["subpage_disagreements"].values())

        al = res["cross_roster_alignment"]
        assert al["as2ap1"]["once"] == 1
        assert al["as2ap1"]["omitted"] == 1
        assert al["as1p2"]["once"] == 1
        assert al["as1p2"]["twice"] == 1
        assert al["as1p2"]["repeated_rows_matching_parcel_order"] == 3
        assert al["as1ap2"]["repeated_rows_matching_parcel_order"] == 4
        assert al["as1ap2"]["exact_order_set_keys"] == 1
        assert al["as2e1p2"]["repeated_rows_matching_parcel_order"] == 4
        assert al["as2e1p2"]["exact_order_set_keys"] == 1
        assert al["as2e1p2"]["all_lines_distinct_crops_keys"] == 1
        assert al["as2e1p2"]["same_crop_collision_keys"] == 1

    def test_stage_block_exact_repetitions_and_sentinels(self):
        # Key A (x3): identical 2A.35 on orders 1 & 2, distinct 2A.35 on order 3;
        # identical 2A.34 on orders 1 & 2 (outlay 34E must NOT count as hired wage);
        # identical family sowing on orders 1 & 2; distinct family harvest.
        r1 = _blank_as2ap2_row(901, 1, 0, 1, 1, 1)
        r1.update(AS02AQ28A=1, AS02AQ28B=10, AS02AQ36A=1, AS02AQ36B=4,
                  AS02AQ34A=1, AS02AQ34B=3, AS02AQ34C=0, AS02AQ34D=0, AS02AQ34E=2000,
                  AS02AQ35A=1, AS02AQ35B=5, AS02AQ35C=2, AS02AQ35D=0, AS02AQ35E=7000)
        r2 = _blank_as2ap2_row(901, 1, 0, 2, 1, 1)
        r2.update(AS02AQ28A=1, AS02AQ28B=10, AS02AQ36A=1, AS02AQ36B=6,
                  AS02AQ34A=1, AS02AQ34B=3, AS02AQ34C=0, AS02AQ34D=0, AS02AQ34E=2000,
                  AS02AQ35A=1, AS02AQ35B=5, AS02AQ35C=2, AS02AQ35D=0, AS02AQ35E=7000)
        r3 = _blank_as2ap2_row(901, 1, 0, 3, 1, 1)
        r3.update(AS02AQ28A=1, AS02AQ28B=99, AS02AQ36A=1, AS02AQ36B=2,  # 99 sentinel ignored
                  AS02AQ35A=1, AS02AQ35B=5, AS02AQ35C=2, AS02AQ35D=0, AS02AQ35E=8000)  # diff wage -> not identical

        # Key B (x2): identical 2A.43 with wage sentinel 999999 -> days counted, wage 0
        r4 = _blank_as2ap2_row(901, 2, 0, 1, 1, 1)
        r4.update(AS02AQ43A=1, AS02AQ43B=4, AS02AQ43C=0, AS02AQ43D=0, AS02AQ43E=999999)
        r5 = _blank_as2ap2_row(901, 2, 0, 2, 1, 1)
        r5.update(AS02AQ43A=1, AS02AQ43B=4, AS02AQ43C=0, AS02AQ43D=0, AS02AQ43E=999999)

        df = pd.DataFrame([r1, r2, r3, r4, r5])
        st = audit.audit_stage_block_repetitions(df)

        assert st["nonfamily_blocks"]["2A.34"]["exact_5col_excess_rows"] == 1
        assert st["nonfamily_blocks"]["2A.34"]["exact_5col_excess_days"] == pytest.approx(3.0)
        assert st["nonfamily_blocks"]["2A.34"]["exact_5col_excess_col_e"] == pytest.approx(2000.0)
        assert st["nonfamily_blocks"]["2A.34"]["exact_5col_excess_hired_wage"] == pytest.approx(0.0)

        assert st["nonfamily_blocks"]["2A.35"]["exact_5col_excess_rows"] == 1
        assert st["nonfamily_blocks"]["2A.35"]["exact_5col_excess_days"] == pytest.approx(7.0)
        assert st["nonfamily_blocks"]["2A.35"]["exact_5col_excess_hired_wage"] == pytest.approx(7000.0)

        assert st["nonfamily_blocks"]["2A.43"]["exact_5col_excess_rows"] == 1
        assert st["nonfamily_blocks"]["2A.43"]["exact_5col_excess_days"] == pytest.approx(4.0)
        assert st["nonfamily_blocks"]["2A.43"]["exact_5col_excess_hired_wage"] == pytest.approx(0.0)

        assert st["total_nonfamily_exact_excess_rows"] == 3
        assert st["total_nonfamily_exact_excess_days"] == pytest.approx(14.0)
        assert st["total_hired_exact_excess_wage"] == pytest.approx(7000.0)

        assert st["family_blocks"]["2A.28-33"]["exact_block_excess_rows"] == 1
        assert st["family_blocks"]["2A.28-33"]["exact_block_excess_days"] == pytest.approx(10.0)
        assert st["family_blocks"]["2A.36-41"]["exact_block_excess_rows"] == 0

        kc = st["key_classification"]
        assert len(kc) == 2
        assert bool(kc["any_nonfamily_identical"].all()) is True

    def test_intensity_discriminator_separates_duplication_from_crop_split(self):
        # Regime A: repeated parcel totals (K=2) -> SUM ~ 2.0x, MEAN ~ 1.0x, placebo ~ 1.0x
        a2_dup, a1_dup, e1_dup, ar14_dup, p11_dup, ar11_dup, id_map = _synthetic_intensity_fixture("duplicate")
        pt_dup = audit.parcel_labour_intensity_table(a2_dup, ar14_dup, as2ap1=a1_dup, as2e1p2=e1_dup, id_map=id_map)
        ic_dup = audit.compare_intensity_sum_vs_mean(pt_dup)
        assert ic_dup["controlled"]["tot_ph"]["sum_grappe_fe"]["multiplier"] == pytest.approx(2.0, rel=0.05)
        assert ic_dup["controlled"]["tot_ph"]["mean_grappe_fe"]["multiplier"] == pytest.approx(1.0, rel=0.05)
        assert ic_dup["controlled"]["tot_pp_placebo"]["grappe_fe"]["multiplier"] == pytest.approx(1.0, rel=0.05)

        lg_dup = audit.compare_2011_12_longitudinal(pt_dup, p11_dup, ar11_dup)
        assert lg_dup["n_2011_duplicate_keys"] == 0
        assert lg_dup["did"]["tot_ph"]["did_sum_multiplier"] == pytest.approx(2.0, rel=0.05)
        assert lg_dup["did"]["tot_ph"]["did_mean_multiplier"] == pytest.approx(1.0, rel=0.05)

        # Regime B: pure crop split (K=2) -> SUM ~ 1.0x, MEAN ~ 0.5x
        a2_sp, a1_sp, e1_sp, ar14_sp, _, _, id_map = _synthetic_intensity_fixture("split")
        pt_sp = audit.parcel_labour_intensity_table(a2_sp, ar14_sp, as2ap1=a1_sp, as2e1p2=e1_sp, id_map=id_map)
        ic_sp = audit.compare_intensity_sum_vs_mean(pt_sp)
        assert ic_sp["controlled"]["tot_ph"]["sum_grappe_fe"]["multiplier"] == pytest.approx(1.0, rel=0.05)
        assert ic_sp["controlled"]["tot_ph"]["mean_grappe_fe"]["multiplier"] == pytest.approx(0.5, rel=0.05)

    def test_build_closure_sanctioned_io_and_zero_cache_hash_coupling(self):
        # 1. AST scan: no other module under lsms_library/ imports _niger_2014_2a_labour_audit.
        audit_path = PKG_ROOT / "_niger_2014_2a_labour_audit.py"
        importers: list[str] = []
        for py_file in PKG_ROOT.rglob("*.py"):
            if py_file.resolve() == audit_path.resolve():
                continue
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_niger_2014_2a_labour_audit" in alias.name:
                            importers.append(str(py_file.relative_to(REPO_ROOT)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_niger_2014_2a_labour_audit" in mod or any(
                        a.name == "_niger_2014_2a_labour_audit" for a in node.names
                    ):
                        importers.append(str(py_file.relative_to(REPO_ROOT)))
        assert not importers, f"Audit module imported by package code: {importers}"

        # 2. Sanctioned read-only IO check on the audit module itself.
        audit_src = audit_path.read_text(encoding="utf-8")
        for forbidden in ("read_stata", "pyreadstat", "dvc.api", "to_parquet"):
            assert forbidden not in audit_src, f"Forbidden IO token {forbidden!r} in audit module"

        # 3. Absent from _BUILD_TRANSFORMS and every shipped build closure.
        assert all("_niger_2014_2a_labour_audit" not in qn for qn in R._BUILD_TRANSFORMS)
        seen, parts = set(), []
        for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
            parts += R._closure_parts(fn, seen)
        assert parts, "closure walk produced no parts"
        leaked = [p.split("=")[0] for p in parts if "_niger_2014_2a_labour_audit" in p]
        assert not leaked, f"Audit module leaked into build closure: {leaked}"

        # 4. Deterministic 64-hex hash computation for Niger plot_labor (no hardcoded digests).
        niger = Country("Niger")
        ch1 = niger._table_cache_hash("plot_labor", niger.waves)
        ch2 = niger._table_cache_hash("plot_labor", niger.waves)
        assert ch1 == ch2 and re.fullmatch(r"[0-9a-f]{64}", ch1)

        w14 = Wave("2014-15", "2014-15", niger)
        wh1 = w14._input_hash("plot_labor")
        wh2 = w14._input_hash("plot_labor")
        assert wh1 == wh2 and re.fullmatch(r"[0-9a-f]{64}", wh1)


@pytest.mark.requires_s3
class TestNiger20142AHeldL1Audit:
    @private_section2a_check
    def test_held_2014_15_baseline_and_cross_roster_counts(self):
        res = audit.run_niger_2014_2a_audit(include_2011=False)
        ka = res["key_audit"]

        assert ka["n_rows"] == 5139
        assert ka["n_unique_hh_order"] == 5139
        assert ka["order_key_unique"] is True
        assert ka["n_distinct_parcels"] == 4632
        assert ka["n_repeated_keys"] == 405
        assert ka["n_repeated_rows"] == 912
        assert ka["n_excess_rows"] == 507
        assert ka["n_repeated_households"] == 273
        assert ka["multiplicity_counts"] == {2: 322, 3: 67, 4: 14, 5: 1, 6: 1}
        assert all(v == 0 for v in ka["subpage_disagreements"].values())

        al = ka["cross_roster_alignment"]
        assert al["as2ap1"]["once"] == 397
        assert al["as2ap1"]["omitted"] == 8
        assert al["as1p1"]["once"] == 400
        assert al["as1p1"]["omitted"] == 5
        assert al["as1p2"]["once"] == 400
        assert al["as1p2"]["twice"] == 3
        assert al["as1p2"]["omitted"] == 2
        assert al["as1p2"]["repeated_rows_matching_parcel_order"] == 226
        assert al["as1ap2"]["repeated_rows_matching_parcel_order"] == 836
        assert al["as1ap2"]["exact_order_set_keys"] == 281
        assert al["as2e1p2"]["repeated_rows_matching_parcel_order"] == 838
        assert al["as2e1p2"]["all_lines_distinct_crops_keys"] == 356
        assert al["as2e1p2"]["ge2_distinct_crops_keys"] == 364
        assert al["as2e1p2"]["exact_order_set_keys"] == 280
        assert al["as2e1p2"]["same_crop_collision_keys"] == 0

    @private_section2a_check
    def test_held_2014_15_stage_block_exact_repetitions(self):
        res = audit.run_niger_2014_2a_audit(include_2011=False)
        sa = res["stage_audit"]
        nf = sa["nonfamily_blocks"]

        assert nf["2A.34"]["pos_rows_on_repeated"] == 83
        assert nf["2A.34"]["shared_pos_rows"] == 73
        assert nf["2A.34"]["exact_5col_excess_rows"] == 36
        assert nf["2A.34"]["exact_5col_excess_days"] == pytest.approx(414.0)

        assert nf["2A.35"]["pos_rows_on_repeated"] == 234
        assert nf["2A.35"]["shared_pos_rows"] == 191
        assert nf["2A.35"]["exact_5col_excess_rows"] == 88
        assert nf["2A.35"]["exact_5col_excess_days"] == pytest.approx(1066.0)
        assert nf["2A.35"]["exact_5col_excess_hired_wage"] == pytest.approx(1297245.0)

        assert nf["2A.42"]["pos_rows_on_repeated"] == 34
        assert nf["2A.42"]["shared_pos_rows"] == 21
        assert nf["2A.42"]["exact_5col_excess_rows"] == 10
        assert nf["2A.42"]["exact_5col_excess_days"] == pytest.approx(24.0)

        assert nf["2A.43"]["pos_rows_on_repeated"] == 94
        assert nf["2A.43"]["shared_pos_rows"] == 58
        assert nf["2A.43"]["exact_5col_excess_rows"] == 14
        assert nf["2A.43"]["exact_5col_excess_days"] == pytest.approx(72.0)
        assert nf["2A.43"]["exact_5col_excess_hired_wage"] == pytest.approx(106550.0)

        assert sa["total_nonfamily_exact_excess_rows"] == 148
        assert sa["total_nonfamily_exact_excess_days"] == pytest.approx(1576.0)
        assert sa["total_hired_exact_excess_wage"] == pytest.approx(1403795.0)

        fam = sa["family_blocks"]
        assert fam["2A.28-33"]["exact_block_excess_rows"] == 274
        assert fam["2A.28-33"]["exact_block_excess_days"] == pytest.approx(13706.0)
        assert fam["2A.36-41"]["exact_block_excess_rows"] == 78
        assert fam["2A.36-41"]["exact_block_excess_days"] == pytest.approx(1772.0)

    @private_section2a_check
    def test_held_intensity_and_2011_12_longitudinal_benchmarks(self):
        res = audit.run_niger_2014_2a_audit(include_2011=True)
        ic = res["intensity"]
        lg = res["longitudinal_2011_12"]

        assert ic["n_repeated_valid"] == 395
        assert ic["mean_k_lines_repeated"] == pytest.approx(2.256, abs=0.01)

        # Pass-1 post-planting placebo: zero baseline selection
        pp = ic["controlled"]["tot_pp_placebo"]["grappe_fe"]
        assert pp["multiplier"] == pytest.approx(0.98, abs=0.03)
        assert abs(pp["t_stat"]) < 1.0

        # Controlled Grappe-FE: SUM ~ 2.23x (matches K=2.256), MEAN ~ 1.05x
        assert ic["controlled"]["tot_ph"]["sum_grappe_fe"]["multiplier"] == pytest.approx(2.23, abs=0.03)
        assert ic["controlled"]["tot_ph"]["mean_grappe_fe"]["multiplier"] == pytest.approx(1.05, abs=0.03)
        assert ic["controlled"]["tot_sow"]["sum_grappe_fe"]["multiplier"] == pytest.approx(2.21, abs=0.03)
        assert ic["controlled"]["tot_harv"]["sum_grappe_fe"]["multiplier"] == pytest.approx(2.11, abs=0.03)
        assert ic["controlled"]["tot_harv"]["mean_grappe_fe"]["multiplier"] == pytest.approx(1.00, abs=0.03)
        assert ic["controlled"]["hir_ph"]["sum_grappe_fe"]["multiplier"] == pytest.approx(2.01, abs=0.05)
        assert ic["controlled"]["hir_ph"]["mean_grappe_fe"]["multiplier"] == pytest.approx(1.01, abs=0.05)

        # Subgroup split: both identical-block and distinct-block inflate under SUM
        assert ic["subgroups"]["any_stage_identical"]["sum_grappe_fe"]["multiplier"] == pytest.approx(2.48, abs=0.03)
        assert ic["subgroups"]["any_stage_identical"]["mean_grappe_fe"]["multiplier"] == pytest.approx(1.09, abs=0.03)
        assert ic["subgroups"]["all_stages_distinct"]["sum_grappe_fe"]["multiplier"] == pytest.approx(1.79, abs=0.03)
        assert ic["subgroups"]["all_stages_distinct"]["mean_grappe_fe"]["multiplier"] == pytest.approx(0.99, abs=0.03)

        # Within-household FE (150 dual-type households in 2014-15)
        wh = ic["within_household_fe"]
        assert wh["n_dual_households"] == 150
        assert wh["tot_ph_sum"]["multiplier"] == pytest.approx(2.05, abs=0.03)
        assert wh["tot_ph_mean"]["multiplier"] == pytest.approx(1.03, abs=0.03)

        # 2011-12 key uniqueness and panel Difference-in-Differences
        assert lg["n_2011_complete_keys"] == 6662
        assert lg["n_2011_unique_keys"] == 6662
        assert lg["n_2011_duplicate_keys"] == 0
        assert lg["n_matched_panel_hhs"] == 253
        assert lg["did"]["tot_ph"]["did_sum_multiplier"] == pytest.approx(2.16, abs=0.04)
        assert lg["did"]["tot_ph"]["did_mean_multiplier"] == pytest.approx(1.04, abs=0.04)
