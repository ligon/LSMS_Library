"""GH #2336: ``derivation_inputs`` filters rows on decoded values while returning native values.

``Country.derivation_inputs`` runs each registered ``inputs`` callable inside
``missing_codes.native()`` so returned frames preserve stored survey values (missing-value
codes intact).  Four callables selected rows by presence/positivity directly on those native
values, causing a coded missing cell to pass the filter even though the build decoded it to
NA and did not stamp the key on that row:

* ``CotedIvoire`` ``2021-22`` ``hh-crop-sale-single-row``: 7,675 -> 7,674
* ``CotedIvoire`` ``2021-22`` ``harvest-to-date``: 3,595 -> 3,589
* ``Mali`` ``2014-15`` ``gram-centilitre-poids``: 3,090 -> 3,089
* ``Niger`` ``2021-22`` ``survey-kg-estimate``: 11,942 -> 11,941

Fast unit tests verify decoded-presence selection + native value retention without survey
files and audit every ``def inputs_*`` callable across all countries with a ``derivations.yml``
and ``missing_codes.yml``.  Data-backed tests (``@pytest.mark.requires_s3``) verify the
repaired entries and native value retention against built survey tables.
"""
from __future__ import annotations

import ast
import importlib
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import missing_codes as mc
from lsms_library.ehcvm import is_crop_sale
from lsms_library.paths import countries_root

importlib.import_module("lsms_library.derivations")
_deriv = sys.modules["lsms_library.derivations"]

REPAIRED = [
    ("CotedIvoire", "2021-22", "crop_production",
     "CotedIvoire::crop_production::hh-crop-sale-single-row", 7674),
    ("CotedIvoire", "2021-22", "crop_production",
     "CotedIvoire::crop_production::harvest-to-date", 3589),
    ("Mali", "2014-15", "community_prices",
     "Mali::community_prices::gram-centilitre-poids", 3089),
    ("Niger", "2021-22", "crop_production",
     "Niger::crop_production::survey-kg-estimate", 11941),
    ("Benin", "2021-22", "crop_production",
     "Benin::crop_production::hh-crop-sale-single-row", 4787),
]

#: Audited presence-filtering ``inputs_*`` callables whose AST touches a column name that
#: appears in that country's ``missing_codes.yml`` for another wave or non-presence reason:
#: - Benin 2021-22 ``inputs_hh_crop_sale``: verified empirically (4,787 == 4,787 above).
#: - Mali 2014-15 ``inputs_coded_acquisitions``: intentionally selects coded rows (159 == 159).
#: - Niger 2018-19 ``inputs_harvest_to_date``: filters on s16cq11/s16cq16a, not s16cq16c (24 == 24).
#: - Niger ``inputs_ecvma_second_visit_area``: selects fixed pinned tuple list.
#: - Niger ``inputs_cs07_second_entries``: filters on duplicate slot rank > 0.
#: - Nigeria ``inputs_w2_free_fertilizer_hundredths``: s11dq8 is curated for W1 only, not W2.
#: - Nigeria 2018-19 ``inputs_food_acquired_w4_last_purchase``: s7bq5a is curated for W2 only, not W4.
_AUDITED_MISSING_CODE_OVERLAP_ALLOWLIST = frozenset({
    ("Benin", "2021-22/_/mapping.py", "inputs_hh_crop_sale"),
    ("Mali", "2014-15/_/mapping.py", "inputs_coded_acquisitions"),
    ("Niger", "2018-19/_/mapping.py", "inputs_harvest_to_date"),
    ("Niger", "_/niger.py", "inputs_ecvma_second_visit_area"),
    ("Niger", "_/niger.py", "inputs_cs07_second_entries"),
    ("Nigeria", "_/nigeria.py", "inputs_w2_free_fertilizer_hundredths"),
    ("Nigeria", "2018-19/_/mapping.py", "inputs_food_acquired_w4_last_purchase"),
})

_PRESENCE_ATTRS = frozenset({"notna", "notnull", "gt", "ge", "lt", "le", "ne"})


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


def _function_decodes_missing_codes(fn_node: ast.FunctionDef) -> bool:
    for node in ast.walk(fn_node):
        if isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name) and func.id in {"_decoded", "decode"}:
                return True
            if isinstance(func, ast.Attribute) and func.attr in {"_decoded", "decode"}:
                return True
    return False


def _function_filters_by_presence(fn_node: ast.FunctionDef) -> bool:
    for node in ast.walk(fn_node):
        if isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name) and func.id == "is_crop_sale":
                return True
            if isinstance(func, ast.Attribute) and func.attr in _PRESENCE_ATTRS:
                return True
        elif isinstance(node, ast.Compare):
            if any(isinstance(op, (ast.Gt, ast.GtE, ast.Lt, ast.LtE)) for op in node.ops):
                return True
    return False


class TestUnitDecodedPresenceFiltering:
    """Data-free synthetic tests of decoded-presence row selection + native value retention."""

    def test_civ_sale_selection_excludes_double_coded_and_retains_partial_native_code(self):
        """A sale row where BOTH s16dq05a and s16dq06 are 9999 is excluded once decoded;
        a row where ONE is 9999 and the other is valid positive is kept WITH native 9999."""
        raw = pd.DataFrame({
            "s16dq02a": [10.0, np.nan, np.nan, 5.0],
            "s16dq05a": [9999.0, 9999.0, 20.0, 15.0],
            "s16dq06": [9999.0, 50000.0, 9999.0, 30000.0],
            "s16dq13a": [np.nan, np.nan, np.nan, np.nan],
        })
        with mc.native():
            decoded, mask, _ = mc.decode(raw, "CotedIvoire", "2021-22/Data/s16d_me_civ2021.dta")
            keep = is_crop_sale(decoded["s16dq05a"], decoded["s16dq06"])
            selected = raw.loc[keep].copy()

        assert mask is not None
        assert keep.tolist() == [False, True, True, True]
        assert len(selected) == 3
        assert selected.loc[1, "s16dq05a"] == 9999.0
        assert selected.loc[2, "s16dq06"] == 9999.0
        assert raw.loc[0, "s16dq05a"] == 9999.0

    def test_civ_harvest_to_date_excludes_coded_9999_under_native(self):
        raw = pd.DataFrame({
            "s16cq11": ["Non", "Non", "Oui", "Non"],
            "s16cq16a": [9999.0, 12.5, 10.0, np.nan],
        })
        with mc.native():
            decoded, _, _ = mc.decode(raw, "CotedIvoire", "2021-22/Data/s16c_me_civ2021.dta")
            keep = decoded["s16cq11"].astype("string").str.strip().eq("Non") & decoded["s16cq16a"].notna()
            selected = raw.loc[keep]

        assert keep.tolist() == [False, True, False, False]
        assert selected["s16cq16a"].tolist() == [12.5]

    def test_mali_poids_excludes_decoded_price_and_retains_sibling_native_code(self):
        """A reading whose own price is coded 99999 is excluded; a valid reading on the same
        source row whose sibling reading carries 999999 is kept with native 999999 intact."""
        raw = pd.DataFrame({
            "s04q03": [2.0, 2.0],
            "s04q04": [250.0, 250.0],
            "s04q05": [350.0, 999999.0],
            "s04q06": [2.0, 2.0],
            "s04q07": [250.0, 250.0],
            "s04q08": [99999.0, 400.0],
            "s04q09": [99.0, 99.0],
            "s04q10": [np.nan, np.nan],
            "s04q11": [np.nan, np.nan],
        })
        with mc.native():
            decoded, _, _ = mc.decode(raw, "Mali", "2014-15/Data/EACIS04_p1.dta")
            keep_obs1 = (pd.to_numeric(decoded["s04q03"], errors="coerce").isin({2, 4})
                         & pd.to_numeric(decoded["s04q05"], errors="coerce").gt(0)
                         & pd.to_numeric(decoded["s04q04"], errors="coerce").ge(5.0))
            keep_obs2 = (pd.to_numeric(decoded["s04q06"], errors="coerce").isin({2, 4})
                         & pd.to_numeric(decoded["s04q08"], errors="coerce").gt(0)
                         & pd.to_numeric(decoded["s04q07"], errors="coerce").ge(5.0))
            out_obs1 = raw.loc[keep_obs1]
            out_obs2 = raw.loc[keep_obs2]

        assert keep_obs1.tolist() == [True, False]
        assert keep_obs2.tolist() == [False, True]
        assert out_obs1.loc[0, "s04q08"] == 99999.0
        assert out_obs2.loc[1, "s04q05"] == 999999.0

    def test_niger_survey_kg_excludes_decoded_999_under_native(self):
        raw = pd.DataFrame({
            "s16cq16a": [36.0, 10.0, 5.0],
            "s16cq16c": [999.0, 25.0, np.nan],
        })
        with mc.native():
            decoded, _, _ = mc.decode(raw, "Niger", "2021-22/Data/s16c_me_ner2021.dta")
            keep = pd.to_numeric(decoded["s16cq16c"], errors="coerce").notna()
            selected = raw.loc[keep]

        assert keep.tolist() == [False, True, False]
        assert selected["s16cq16c"].tolist() == [25.0]

    def test_civ_derivations_yml_harvest_to_date_count_updated_to_3589(self):
        rec = _deriv.derivation_records("CotedIvoire")[
            "CotedIvoire::crop_production::harvest-to-date"
        ]
        texts = " ".join(a["text"] for a in rec.assumptions)
        assert "3,589" in texts
        assert "3,595" not in texts

    def test_all_presence_filtering_inputs_callables_with_missing_codes_decode_or_are_audited(self):
        """Cross-country static guard across all countries with derivations.yml: any ``def inputs_*``
        callable that filters by presence/positivity and touches a column curated in that country's
        ``missing_codes.yml`` must call ``missing_codes.decode`` / ``_decoded`` or be explicitly
        audited in ``_AUDITED_MISSING_CODE_OVERLAP_ALLOWLIST``."""
        root = countries_root()
        unchecked = []
        scanned = 0
        for yml in sorted(root.glob("*/_/derivations.yml")):
            country = yml.parent.parent.name
            mc_path = root / country / "_" / mc.CURATED_FILE
            curated_vars = (
                {d.variable.lower() for d in mc.load_decisions(mc_path)}
                if mc_path.is_file()
                else set()
            )
            # Also collect raw_variables declared on each inputs callable in derivations.yml
            fn_raw_vars: dict[str, set[str]] = {}
            for rec in _deriv.derivation_records(country).values():
                if rec.inputs:
                    fn_name = str(rec.inputs).split(":")[-1].split(".")[-1]
                    fn_raw_vars.setdefault(fn_name, set()).update(
                        str(v).lower() for v in (rec.raw_variables or ())
                    )

            for py in sorted((root / country).rglob("*.py")):
                tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
                rel_py = str(py.relative_to(root / country))
                for node in ast.walk(tree):
                    if not isinstance(node, ast.FunctionDef) or not node.name.startswith("inputs_"):
                        continue
                    scanned += 1
                    if not curated_vars or not _function_filters_by_presence(node):
                        continue
                    string_lits = {
                        n.value.lower()
                        for n in ast.walk(node)
                        if isinstance(n, ast.Constant) and isinstance(n.value, str)
                    } | fn_raw_vars.get(node.name, set())
                    if not (string_lits & curated_vars):
                        continue
                    if _function_decodes_missing_codes(node):
                        continue
                    if (country, rel_py, node.name) in _AUDITED_MISSING_CODE_OVERLAP_ALLOWLIST:
                        continue
                    unchecked.append((country, rel_py, node.name, sorted(string_lits & curated_vars)))

        assert scanned >= 330
        assert unchecked == [], (
            f"Presence-filtering inputs_* callables touch curated missing_codes variables "
            f"without decoding missing codes under native(): {unchecked}"
        )


def _served_key_count(df: pd.DataFrame, key: str) -> int:
    if "Derivation" not in df.columns:
        return 0
    return int(
        df["Derivation"]
        .astype("string")
        .fillna("")
        .str.split("+")
        .apply(lambda ks: key in ks)
        .sum()
    )


@pytest.mark.requires_s3
@pytest.mark.parametrize("country,wave,table,key,expected", REPAIRED,
                         ids=[r[3] for r in REPAIRED])
def test_repaired_entries_match_served_counts_and_keep_native_values(
    country, wave, table, key, expected
):
    c = ll.Country(country, preload_panel_ids=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = getattr(c[wave], table)()
        inp = c.derivation_inputs(key, wave=wave)

    n_served = _served_key_count(df, key)
    assert len(inp) == n_served == expected

    # Verify native recorded cell values survive on selected rows while excluded coded rows are gone.
    if key == "CotedIvoire::crop_production::hh-crop-sale-single-row":
        assert ("2021-22", "E2_703007", "Coton") not in inp.index
        assert int(pd.to_numeric(inp["s16dq05a"], errors="coerce").eq(9999).sum()) == 2
        assert int(pd.to_numeric(inp["s16dq06"], errors="coerce").eq(9999).sum()) == 4
    elif key == "CotedIvoire::crop_production::harvest-to-date":
        assert not pd.to_numeric(inp["s16cq16a"], errors="coerce").eq(9999).any()
    elif key == "Mali::community_prices::gram-centilitre-poids":
        idx_df = inp.index.to_frame(index=False)
        dropped = (
            idx_df["v"].astype(str).eq("334")
            & idx_df["variety"].astype(str).eq("5211")
            & idx_df["visit"].eq(1)
            & idx_df["obs"].eq(2)
        )
        assert not dropped.any()
        sibling_codes = inp[["s04q05", "s04q08", "s04q11"]].apply(
            lambda s: pd.to_numeric(s, errors="coerce").isin([99999, 999999])
        )
        assert int(sibling_codes.sum().sum()) >= 1
    elif key == "Niger::crop_production::survey-kg-estimate":
        assert not pd.to_numeric(inp["s16cq16c"], errors="coerce").eq(999).any()
