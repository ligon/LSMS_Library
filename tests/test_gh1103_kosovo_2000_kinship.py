"""Kosovo 2000 household_roster: decode s1a_q03 from integer codes (GH #1103).

``POP.dta`` stores Stata value labels truncated to 8 characters, colliding
blood relatives with in-laws (``3`` Son/Daughter and ``8`` Son/Daughter-in-law
both arrived as ``'Son/Daug'``; ``6`` Father/Mother and ``11`` Father/Mother-in-law
both arrived as ``'Father/M'``) and misfiling ``9`` (``'Brother/'``), ``5``
(``'Niece/Ne'``), and ``12`` (``'Other re'``).  Setting
``converted_categoricals: false`` activates the integer ``mapping:`` dicts in
``Kosovo/2000/_/data_info.yml`` and allows retiring the 5 dead Kosovo-only
truncated keys from ``categorical_mapping/kinship.yml`` while keeping the 4
8-character truncated keys still emitted by ``India`` ``1997-98``
(``SECT01A.DTA`` ``v01a03``).
"""
from __future__ import annotations

import warnings
from pathlib import Path

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import Country, Feature, country as country_mod
from lsms_library.country import _expand_kinship, _load_kinship_map
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root, data_root

WAVE = countries_root() / "Kosovo" / "2000"
DATA_INFO = WAVE / "_" / "data_info.yml"
POP_DTA = WAVE / "Data" / "POP.dta"

#: Questionnaire hheng.pdf p. 3 codes 1..15 ->
#: (Relationship label, Generation, Distance, Affinity, POP.dta person count)
EXPECTED_CODES: dict[int, tuple[str, int | None, int | None, str, int]] = {
    1: ("Head", 0, 0, "consanguineal", 2880),
    2: ("Wife/Husband", 0, 0, "affinal", 2468),
    3: ("Son/Daughter", -1, 0, "consanguineal", 7646),
    4: ("Grandchild", -2, 0, "consanguineal", 2019),
    5: ("Niece/Nephew", -1, 1, "consanguineal", 455),
    6: ("Father/Mother", 1, 0, "consanguineal", 623),
    7: ("Sister/Brother", 0, 1, "consanguineal", 545),
    8: ("Son/Daughter-in-law", -1, 0, "affinal", 971),
    9: ("Brother/Sister-in-law", 0, 1, "affinal", 187),
    10: ("Grandfather/Grandmother", 2, 0, "consanguineal", 17),
    11: ("Father/Mother-in-law", 1, 0, "affinal", 22),
    12: ("Other relative", None, None, "consanguineal", 71),
    13: ("Servant", 0, 0, "servant", 0),
    14: ("Tenant", 0, 0, "guest", 1),
    15: ("Other", 0, 0, "unrelated", 12),
}

RETIRED_KOSOVO_TRUNCATED_KEYS = frozenset({
    "Wife/Hus",
    "Sister/B",
    "Grandfat",
    "Niece/Ne",
    "Other Re",
})

#: All 10 Stata value labels on India/1997-98/Data/SECT01A.DTA v01a03 ->
#: (Relationship label, Generation, Distance, Affinity)
INDIA_V01A03_EXPECTED: list[tuple[str, int, int, str]] = [
    ("Head", 0, 0, "consanguineal"),
    ("Spouse o", 0, 0, "affinal"),
    ("Son/Daug", -1, 0, "consanguineal"),
    ("Spouse S", -1, 0, "affinal"),
    ("Grandchi", -2, 0, "consanguineal"),
    ("Father/M", 1, 0, "consanguineal"),
    ("Brother/", 0, 1, "consanguineal"),
    ("F/M in-l", 1, 0, "affinal"),
    ("B/S in-l", 0, 1, "affinal"),
    ("Servant/", 0, 0, "servant"),
]

EXPECTED_MARITAL_COUNTS: dict[int, tuple[str, int]] = {
    1: ("Married", 7283),
    2: ("Living t", 39),
    3: ("Living a", 53),
    4: ("Divorced", 32),
    5: ("Widow/er", 835),
    6: ("Never ma", 9675),
}

KINSHIP_COLS = ["Relationship", "Generation", "Distance", "Affinity"]


def _none(val):
    return None if pd.isna(val) else val


# ---------------------------------------------------------------------------
# Offline tests (no held data required)
# ---------------------------------------------------------------------------


def test_kosovo_data_info_reads_roster_codes_without_categoricals():
    cfg = yaml.safe_load(DATA_INFO.read_text(encoding="utf-8"))["household_roster"]
    assert cfg["converted_categoricals"] is False
    assert cfg["myvars"]["Sex"][0] == "s1a_q02"
    assert cfg["myvars"]["Sex"][1]["mapping"] == {1: "Male", 2: "Female"}

    rel_map = cfg["myvars"]["Relationship"][1]["mapping"]
    assert cfg["myvars"]["Relationship"][0] == "s1a_q03"
    assert rel_map == {code: entry[0] for code, entry in EXPECTED_CODES.items()}

    marital_map = cfg["myvars"]["Marital"][1]["mapping"]
    assert cfg["myvars"]["Marital"][0] == "s1a_q06"
    assert marital_map == {code: label for code, (label, _n) in EXPECTED_MARITAL_COUNTS.items()}


def test_all_15_kosovo_relationship_labels_resolve_cleanly_in_kinship_yml():
    """All 15 decoded labels resolve with zero warnings and exact Kroeber tuples."""
    codes = sorted(EXPECTED_CODES)
    idx = pd.MultiIndex.from_tuples(
        [("syn_hh_01", "2000", "syn_ea_01", f"syn_p_{c:02d}") for c in codes],
        names=["i", "t", "v", "pid"],
    )
    frame = pd.DataFrame(
        {"Relationship": [EXPECTED_CODES[c][0] for c in codes]},
        index=idx,
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        out = _expand_kinship(frame, roster_country="Kosovo")

    got = [tuple(map(_none, row)) for row in out[KINSHIP_COLS].itertuples(index=False)]
    want = [EXPECTED_CODES[c][:4] for c in codes]
    assert got == want


def test_retired_kosovo_truncated_keys_are_absent_from_kinship_yml():
    kin = _load_kinship_map()
    still_present = RETIRED_KOSOVO_TRUNCATED_KEYS & set(kin)
    assert not still_present, (
        f"Dead 8-char truncated Kosovo keys reappeared in kinship.yml: {sorted(still_present)}"
    )


def test_all_10_india_1997_98_v01a03_labels_resolve_cleanly_in_kinship_yml():
    """All 10 India 1997-98 v01a03 8-char labels resolve with 0 warnings."""
    idx = pd.MultiIndex.from_tuples(
        [("syn_hh_01", "1997-98", "syn_v_01", f"syn_p_{n:02d}") for n in range(len(INDIA_V01A03_EXPECTED))],
        names=["i", "t", "v", "pid"],
    )
    frame = pd.DataFrame(
        {"Relationship": [entry[0] for entry in INDIA_V01A03_EXPECTED]},
        index=idx,
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        out = _expand_kinship(frame, roster_country="India")

    got = [tuple(map(_none, row)) for row in out[KINSHIP_COLS].itertuples(index=False)]
    assert got == INDIA_V01A03_EXPECTED


def test_kinship_yml_and_kosovo_config_do_not_enter_non_kosovo_cache_hashes(monkeypatch):
    """Prove 0 cache-hash movement for every non-Kosovo household_roster country.

    ``kinship.yml`` is a read-time transform input, not a build input, and
    ``Kosovo/2000/_/data_info.yml`` is scoped strictly to Kosovo.
    """
    hashed_paths: dict[str, set[Path]] = {}
    real_cached_file_hash = country_mod.cached_file_hash
    current_country = {"name": ""}

    def spy_cached_file_hash(path):
        hashed_paths.setdefault(current_country["name"], set()).add(Path(path).resolve())
        return real_cached_file_hash(path)

    monkeypatch.setattr(country_mod, "cached_file_hash", spy_cached_file_hash)

    kinship_yml = (Path(country_mod.__file__).with_name("categorical_mapping") / "kinship.yml").resolve()
    kosovo_di = DATA_INFO.resolve()

    checked = 0
    for cdir in sorted(countries_root().iterdir()):
        if not cdir.is_dir() or cdir.name.startswith((".", "_")):
            continue
        if not (cdir / "_" / "data_scheme.yml").is_file():
            continue
        c = Country(cdir.name)
        if "household_roster" not in c.data_scheme:
            continue
        current_country["name"] = cdir.name
        h = c._table_cache_hash("household_roster", c.waves)
        assert h is not None
        seen = hashed_paths.get(cdir.name, set())
        assert kinship_yml not in seen, f"{cdir.name} hashed read-time kinship.yml"
        if cdir.name != "Kosovo":
            assert kosovo_di not in seen, f"{cdir.name} hashed Kosovo data_info.yml"
            checked += 1
        else:
            assert kosovo_di in seen, "Kosovo must hash its own 2000/_/data_info.yml"

    assert checked >= 30


# ---------------------------------------------------------------------------
# Held-data tests (Kosovo/2000 POP.dta + Country / Feature builds)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def kosovo_roster_bundle():
    """Load POP.dta and build Country + Feature Kosovo rosters ONCE for the module."""
    cols = ["psu", "hhid", "s1a_q00", "s1a_q02", "s1a_q03", "s1a_q05", "s1a_q06"]
    raw_codes = get_dataframe(POP_DTA, columns=cols, convert_categoricals=False)
    raw_labels = get_dataframe(POP_DTA, categories_only=True)
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message=r"Unknown relationship labels")
        country_df = Country("Kosovo").household_roster()
        feature_df = Feature("household_roster")(["Kosovo"])
    return raw_codes, raw_labels, country_df, feature_df


@pytest.mark.requires_s3
def test_pop_dta_stata_labels_exhibit_8_char_truncation_collisions(kosovo_roster_bundle):
    _raw_codes, raw_labels, _country_df, _feature_df = kosovo_roster_bundle
    s1a_q03 = {int(k): v for k, v in raw_labels["s1a_q03"].items()}
    assert s1a_q03[3] == s1a_q03[8] == "Son/Daug"
    assert s1a_q03[6] == s1a_q03[11] == "Father/M"
    assert s1a_q03[9] == "Brother/"
    assert s1a_q03[5] == "Niece/Ne"
    assert s1a_q03[12] == "Other re"


@pytest.mark.requires_s3
def test_country_and_feature_serve_exact_code_decoded_kinship_counts(kosovo_roster_bundle):
    raw_codes, _raw_labels, country_df, feature_df = kosovo_roster_bundle

    # Feature('household_roster')(['Kosovo']) must match Country('Kosovo').household_roster()
    feat_kosovo = feature_df.xs("Kosovo", level="country")
    assert country_df.reorder_levels(feat_kosovo.index.names).sort_index().equals(
        feat_kosovo.sort_index()
    )
    assert len(country_df) == len(raw_codes) == 17917

    raw = raw_codes.copy()
    raw["i"] = raw["hhid"].map(format_id)
    raw["pid"] = raw["s1a_q00"].map(format_id)
    assert not raw.duplicated(["i", "pid"]).any()

    served = country_df.reset_index()
    merged = served.merge(
        raw[["i", "pid", "s1a_q02", "s1a_q03", "s1a_q06"]],
        on=["i", "pid"],
        how="left",
        indicator=True,
    )
    assert len(merged) == 17917 and merged["_merge"].eq("both").all()

    # Exact code-to-kinship verification for all 15 codes (including 3 vs 8, 6 vs 11, 9, 5, 12, 14, 15)
    for code, (rel, gen, dist, aff, expected_n) in EXPECTED_CODES.items():
        grp = merged[merged["s1a_q03"].eq(code)]
        assert len(grp) == expected_n, f"code {code} ({rel}): expected {expected_n}, got {len(grp)}"
        observed = {
            tuple(map(_none, row))
            for row in grp[KINSHIP_COLS].drop_duplicates().itertuples(index=False)
        }
        assert observed == ({(rel, gen, dist, aff)} if expected_n else set()), (code, observed)

    # Confirm blood vs in-law separation directly
    assert merged.loc[merged["s1a_q03"].eq(3), "Affinity"].eq("consanguineal").all()
    assert merged.loc[merged["s1a_q03"].eq(8), "Affinity"].eq("affinal").all()
    assert merged.loc[merged["s1a_q03"].eq(6), "Affinity"].eq("consanguineal").all()
    assert merged.loc[merged["s1a_q03"].eq(11), "Affinity"].eq("affinal").all()
    assert merged.loc[merged["s1a_q03"].eq(9), "Affinity"].eq("affinal").all()
    assert merged.loc[merged["s1a_q03"].eq(5), "Distance"].eq(1).all()
    assert merged.loc[merged["s1a_q03"].eq(12), "Generation"].isna().all()
    assert merged.loc[merged["s1a_q03"].eq(12), "Distance"].isna().all()
    assert merged.loc[merged["s1a_q03"].eq(12), "Affinity"].eq("consanguineal").all()
    assert merged.loc[merged["s1a_q03"].eq(14), "Affinity"].eq("guest").all()
    assert merged.loc[merged["s1a_q03"].eq(15), "Affinity"].eq("unrelated").all()

    # Sex and Marital decode completely with zero nulls and exact counts
    assert merged["Sex"].isna().sum() == 0
    assert (merged["s1a_q02"].eq(1) & merged["Sex"].eq("M")).sum() == 8821
    assert (merged["s1a_q02"].eq(2) & merged["Sex"].eq("F")).sum() == 9096

    assert merged["Marital"].isna().sum() == 0
    for code, (label, count) in EXPECTED_MARITAL_COUNTS.items():
        mgrp = merged[merged["s1a_q06"].eq(code)]
        assert len(mgrp) == count and mgrp["Marital"].eq(label).all()


@pytest.mark.requires_s3
def test_cold_india_household_roster_resolves_all_v01a03_labels_without_warnings(tmp_path, monkeypatch):
    """Cold Country('India').household_roster() in isolated LSMS_DATA_DIR emits 0 kinship warnings."""
    india_dta = countries_root() / "India" / "1997-98" / "Data" / "SECT01A.DTA"
    raw_labels = get_dataframe(india_dta, categories_only=True)
    observed_v01a03 = {v for _k, v in sorted(raw_labels["v01a03"].items())}
    assert observed_v01a03 == {entry[0] for entry in INDIA_V01A03_EXPECTED}

    cold_dir = tmp_path / "cold_lsms_data"
    cold_dir.mkdir()
    dvc_blobs = data_root() / "dvc-cache"
    if not dvc_blobs.exists():
        dvc_blobs = Path.home() / ".local" / "share" / "lsms_library" / "dvc-cache"
    if dvc_blobs.exists():
        (cold_dir / "dvc-cache").symlink_to(dvc_blobs)

    try:
        with monkeypatch.context() as m:
            m.setenv("LSMS_DATA_DIR", str(cold_dir))
            m.delenv("LSMS_NO_CACHE", raising=False)
            data_root.cache_clear()
            assert data_root() == cold_dir

            with warnings.catch_warnings():
                warnings.filterwarnings("error", message=r"Unknown relationship labels")
                india_roster = Country("India").household_roster()
    finally:
        data_root.cache_clear()

    assert (cold_dir / "India" / "var" / "household_roster.parquet").is_file()
    assert len(india_roster) == 14493
    rel_nonnull = india_roster["Relationship"].notna()
    assert int(rel_nonnull.sum()) == 14493
    assert set(india_roster["Relationship"].unique()) == {entry[0] for entry in INDIA_V01A03_EXPECTED}
    assert india_roster.loc[rel_nonnull, "Affinity"].notna().all()
    shared_4 = india_roster["Relationship"].isin(["Father/M", "Son/Daug", "Brother/", "Grandchi"])
    assert int(shared_4.sum()) == 8664
    assert india_roster.loc[shared_4, "Affinity"].eq("consanguineal").all()
