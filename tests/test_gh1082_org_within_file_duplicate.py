"""GH #1082: within-file duplicate ``#+name:`` tables raise
:class:`CategoricalMappingConflictError` in both Org readers.

Before this fix, declaring the same ``#+name:`` twice in one ``.org`` file
split the two readers silently:

- ``df_from_orgfile`` emitted a warning and returned the *first* copy (or
  surfaced ``EmptyCategoricalTableError`` if the first copy was empty even
  when a second copy existed);
- ``all_dfs_from_orgfile`` / ``_all_dfs_from_org_lines`` silently overwrote
  ``tables[name]`` and kept the *last* copy.

Both readers now raise :class:`CategoricalMappingConflictError` (a
``RuntimeError`` that neither ``get_categorical_mapping`` /
``code_label_map`` nor ``load_categorical_level(on_unreadable=...)``
swallows), matching the cross-file level conflict contract from GH #953.

100% source-free: temporary Org files + shipped repo ``.org`` sweep only.
"""
from __future__ import annotations

from pathlib import Path
import warnings

import pytest

import lsms_library
from lsms_library import _build_registry
from lsms_library.local_tools import (
    CategoricalKeyDeclarationError,
    CategoricalMappingConflictError,
    EmptyCategoricalTableError,
    _CATEGORICAL_DOC_FILES,
    _capture_categorical_files,
    all_dfs_from_orgfile,
    categorical_mapping_files,
    code_label_map,
    df_from_orgfile,
    get_categorical_mapping,
    global_categorical_level,
    load_categorical_level,
)
from lsms_library.paths import countries_root


FULL_FOO = (
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | lower |\n"
    "| 2    | lower2 |\n"
)

DUP_EXACT = (
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | first |\n"
    "\n"
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | second |\n"
)

DUP_CASE = (
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | first |\n"
    "\n"
    "#+NAME: FOO\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | second |\n"
)

DUP_WHITESPACE = (
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | first |\n"
    "\n"
    "#+name:   foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | second |\n"
)

DUP_EMPTY_FIRST_HEADER_ONLY = (
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "\n"
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | populated |\n"
)

DUP_EMPTY_FIRST_BARE_NAME = (
    "#+name: foo\n"
    "\n"
    "prose between declarations\n"
    "\n"
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | populated |\n"
)

DUP_POPULATED_FIRST_EMPTY_SECOND_EOF = (
    "#+name: foo\n"
    "| Code | Label |\n"
    "|------+-------|\n"
    "| 1    | populated |\n"
    "\n"
    "#+name: foo\n"
)


@pytest.fixture
def tree(tmp_path: Path) -> list[str]:
    """Wave ``_/`` and country ``_/`` levels, local-first."""
    wave = tmp_path / "wave" / "_"
    country = tmp_path / "country" / "_"
    wave.mkdir(parents=True)
    country.mkdir(parents=True)
    return [str(wave) + "/", str(country) + "/"]


# --------------------------------------------------------------------------
# 1. Exception hierarchy invariant
# --------------------------------------------------------------------------

def test_conflict_error_hierarchy_escapes_absent_and_unreadable_catches():
    assert issubclass(CategoricalMappingConflictError, RuntimeError)
    for base in (
        KeyError,
        ValueError,
        LookupError,
        OSError,
        FileNotFoundError,
        EmptyCategoricalTableError,
        CategoricalKeyDeclarationError,
    ):
        assert not issubclass(CategoricalMappingConflictError, base), base


# --------------------------------------------------------------------------
# 2. df_from_orgfile within-file duplicate detection
# --------------------------------------------------------------------------

@pytest.mark.parametrize(
    "content, query",
    [
        (DUP_EXACT, "foo"),
        (DUP_EXACT, "FOO"),
        (DUP_CASE, "foo"),
        (DUP_CASE, "FOO"),
        (DUP_CASE, "Foo"),
        (DUP_WHITESPACE, "foo"),
    ],
)
def test_df_from_orgfile_raises_on_within_file_duplicate(tmp_path: Path, content: str, query: str):
    org = tmp_path / "categorical_mapping.org"
    org.write_text(content, encoding="utf-8")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(CategoricalMappingConflictError) as excinfo:
            df_from_orgfile(org, name=query, encoding="utf-8")
    assert not caught, f"expected hard conflict error, not warnings: {caught}"
    msg = str(excinfo.value)
    assert str(org) in msg
    assert repr(query) in msg
    assert "1" in msg and "6" in msg


def test_df_from_orgfile_reports_case_variant_names_and_three_occurrences(tmp_path: Path):
    org = tmp_path / "dup_three.org"
    org.write_text(
        "#+name: FoodCD\n"
        "| Code | Label |\n"
        "|------+-------|\n"
        "| 1    | a |\n"
        "\n"
        "#+name: foodcd\n"
        "| Code | Label |\n"
        "|------+-------|\n"
        "| 2    | b |\n"
        "\n"
        "#+NAME: FOODCD\n"
        "| Code | Label |\n"
        "|------+-------|\n"
        "| 3    | c |\n",
        encoding="utf-8",
    )
    with pytest.raises(CategoricalMappingConflictError) as excinfo:
        df_from_orgfile(org, name="FOODCD", encoding="utf-8")
    msg = str(excinfo.value)
    assert "3 times" in msg
    assert "'FoodCD' at line 1" in msg
    assert "'foodcd' at line 6" in msg
    assert "'FOODCD' at line 11" in msg


@pytest.mark.parametrize(
    "content",
    [
        DUP_EMPTY_FIRST_HEADER_ONLY,
        DUP_EMPTY_FIRST_BARE_NAME,
        DUP_POPULATED_FIRST_EMPTY_SECOND_EOF,
    ],
)
def test_df_from_orgfile_empty_plus_populated_duplicate_raises_conflict(tmp_path: Path, content: str):
    org = tmp_path / "empty_dup.org"
    org.write_text(content, encoding="utf-8")
    with pytest.raises(CategoricalMappingConflictError) as excinfo:
        df_from_orgfile(org, name="foo", encoding="utf-8")
    assert str(org) in str(excinfo.value)
    assert "'foo'" in str(excinfo.value)


def test_df_from_orgfile_unrelated_duplicate_does_not_block_unique_table(tmp_path: Path):
    org = tmp_path / "mixed.org"
    org.write_text(
        DUP_EXACT
        + "\n#+name: bar\n| Code | Label |\n|------+-------|\n| 9    | syn_bar |\n",
        encoding="utf-8",
    )
    df = df_from_orgfile(org, name="bar", encoding="utf-8")
    assert df["Label"].tolist() == ["syn_bar"]
    with pytest.raises(CategoricalMappingConflictError):
        df_from_orgfile(org, name="foo", encoding="utf-8")


def test_df_from_orgfile_missing_name_still_raises_keyerror(tmp_path: Path):
    org = tmp_path / "single.org"
    org.write_text(FULL_FOO, encoding="utf-8")
    with pytest.raises(KeyError, match="missing_tbl"):
        df_from_orgfile(org, name="missing_tbl", encoding="utf-8")


def test_df_from_orgfile_name_none_preserves_single_and_multi_table_behavior(tmp_path: Path):
    bare = tmp_path / "bare.org"
    bare.write_text(
        "#+title: Bare\n"
        "| Code | Label |\n"
        "|------+-------|\n"
        "| 1    | syn_only |\n",
        encoding="utf-8",
    )
    df_bare = df_from_orgfile(bare, name=None, encoding="utf-8")
    assert df_bare["Label"].tolist() == ["syn_only"]

    multi = tmp_path / "multi.org"
    multi.write_text(
        "#+name: first_tbl\n"
        "| Code | Label |\n"
        "|------+-------|\n"
        "| 1    | syn_first |\n"
        "\n"
        "#+name: second_tbl\n"
        "| Code | Label |\n"
        "|------+-------|\n"
        "| 2    | syn_second |\n",
        encoding="utf-8",
    )
    df_multi = df_from_orgfile(multi, name=None, encoding="utf-8")
    assert df_multi["Label"].tolist() == ["syn_first"]

    # Even when a file duplicates a #+name:, name=None keeps its documented
    # "first table in the file" contract.
    dup = tmp_path / "dup.org"
    dup.write_text(DUP_EXACT, encoding="utf-8")
    df_dup = df_from_orgfile(dup, name=None, encoding="utf-8")
    assert df_dup["Label"].tolist() == ["first"]


# --------------------------------------------------------------------------
# 3. all_dfs_from_orgfile & load_categorical_level within-file duplicates
# --------------------------------------------------------------------------

@pytest.mark.parametrize(
    "content, expected_tokens",
    [
        (DUP_EXACT, ["'foo'", "lines 1, 6"]),
        (DUP_CASE, ["'foo' at line 1", "'FOO' at line 6"]),
        (DUP_WHITESPACE, ["'foo'", "lines 1, 6"]),
        (DUP_EMPTY_FIRST_HEADER_ONLY, ["'foo'", "lines 1, 5"]),
        (DUP_EMPTY_FIRST_BARE_NAME, ["'foo'", "lines 1, 5"]),
        (DUP_POPULATED_FIRST_EMPTY_SECOND_EOF, ["'foo'", "lines 1, 6"]),
    ],
)
def test_all_dfs_from_orgfile_raises_on_within_file_duplicate(
    tmp_path: Path, content: str, expected_tokens: list[str]
):
    org = tmp_path / "categorical_mapping.org"
    org.write_text(content, encoding="utf-8")
    with pytest.raises(CategoricalMappingConflictError) as excinfo:
        all_dfs_from_orgfile(org, encoding="utf-8")
    msg = str(excinfo.value)
    assert str(org) in msg
    for token in expected_tokens:
        assert token in msg


def test_load_categorical_level_propagates_within_file_conflict_past_on_unreadable(tmp_path: Path):
    """``load_categorical_level`` must NOT swallow a within-file duplicate via
    ``on_unreadable`` or through the ``_snapshot`` read-time path."""
    level = tmp_path / "level"
    level.mkdir()
    org = level / "categorical_mapping.org"
    org.write_text(DUP_CASE, encoding="utf-8")

    skipped: list[tuple[Path, Exception]] = []
    with pytest.raises(CategoricalMappingConflictError) as excinfo:
        load_categorical_level(
            level, on_unreadable=lambda p, e: skipped.append((p, e))
        )
    assert not skipped, f"conflict was swallowed by on_unreadable: {skipped}"
    assert str(org) in str(excinfo.value)

    snapshot = _capture_categorical_files(level, [org], packaged_level=None)
    with pytest.raises(CategoricalMappingConflictError):
        load_categorical_level(
            level,
            on_unreadable=lambda p, e: skipped.append((p, e)),
            _snapshot=snapshot,
        )
    assert not skipped


# --------------------------------------------------------------------------
# 4. Cascade non-swallowing (get_categorical_mapping & code_label_map)
# --------------------------------------------------------------------------

@pytest.mark.parametrize(
    "content",
    [DUP_EXACT, DUP_CASE, DUP_EMPTY_FIRST_HEADER_ONLY, DUP_EMPTY_FIRST_BARE_NAME],
)
@pytest.mark.parametrize("asdict", [True, False])
def test_cascade_never_falls_through_from_wave_duplicate_to_country(
    tree: list[str], content: str, asdict: bool
):
    Path(tree[0], "categorical_mapping.org").write_text(content, encoding="utf-8")
    Path(tree[1], "categorical_mapping.org").write_text(FULL_FOO, encoding="utf-8")

    with pytest.raises(CategoricalMappingConflictError) as excinfo:
        get_categorical_mapping(
            tablename="foo", dirs=tree, asdict=asdict, Label="Label"
        )
    assert str(Path(tree[0], "categorical_mapping.org")) in str(excinfo.value)

    with pytest.raises(CategoricalMappingConflictError):
        code_label_map("foo", tree)


def test_cascade_never_falls_through_from_country_duplicate_to_global(tree: list[str]):
    """A within-file duplicate ``u_kg`` at country level must NOT fall through
    to the cross-country ``lsms_library/categorical_mapping/u.org``."""
    # Sanity: global u_kg is reachable when country has no conflict.
    assert code_label_map("u_kg", tree, value="Kg", idxvars="Unit")

    Path(tree[1], "categorical_mapping.org").write_text(
        "#+name: u_kg\n"
        "| Unit   | Kg |\n"
        "|--------+----|\n"
        "| SynA   | 10 |\n"
        "\n"
        "#+name: U_KG\n"
        "| Unit   | Kg |\n"
        "|--------+----|\n"
        "| SynB   | 20 |\n",
        encoding="utf-8",
    )
    with pytest.raises(CategoricalMappingConflictError, match="u_kg"):
        get_categorical_mapping(tablename="u_kg", dirs=tree, idxvars="Unit", Kg="Kg")
    with pytest.raises(CategoricalMappingConflictError, match="u_kg"):
        code_label_map("u_kg", tree, value="Kg", idxvars="Unit")


def test_cascade_directory_spelling_within_file_duplicate_raises(tree: list[str]):
    d = Path(tree[0], "categorical_mapping")
    d.mkdir()
    dup_file = d / "foo.org"
    dup_file.write_text(DUP_EXACT, encoding="utf-8")
    Path(tree[1], "categorical_mapping.org").write_text(FULL_FOO, encoding="utf-8")

    with pytest.raises(CategoricalMappingConflictError, match="foo.org"):
        get_categorical_mapping(tablename="foo", dirs=tree, Label="Label")
    with pytest.raises(CategoricalMappingConflictError, match="foo.org"):
        code_label_map("foo", tree)
    with pytest.raises(CategoricalMappingConflictError, match="foo.org"):
        load_categorical_level(tree[0])


def test_cascade_explicit_fn_within_file_duplicate_raises(tree: list[str]):
    Path(tree[0], "custom.org").write_text(DUP_CASE, encoding="utf-8")
    Path(tree[1], "custom.org").write_text(FULL_FOO, encoding="utf-8")

    with pytest.raises(CategoricalMappingConflictError, match="custom.org"):
        get_categorical_mapping(
            fn="custom.org", tablename="foo", dirs=tree, Label="Label"
        )
    with pytest.raises(CategoricalMappingConflictError, match="custom.org"):
        code_label_map("foo", tree, fn="custom.org")


# --------------------------------------------------------------------------
# 5. Full 40-country + global repo .org parse sweep & build-closure check
# --------------------------------------------------------------------------

def _all_categorical_levels() -> tuple[list[Path], int]:
    country_dirs = [c for c in sorted(countries_root().iterdir()) if c.is_dir()]
    levels: list[Path] = [global_categorical_level()]
    for c in country_dirs:
        if (c / "_").is_dir():
            levels.append(c / "_")
        for w in sorted(c.iterdir()):
            if w.is_dir() and w.name != "_" and (w / "_").is_dir():
                levels.append(w / "_")
    return levels, len(country_dirs)


def test_all_shipped_categorical_mapping_files_parse_cleanly_across_40_countries():
    """Every shipped categorical-mapping file across all 40 countries and the
    global level parses with 0 conflicts in both Org readers."""
    levels, n_countries = _all_categorical_levels()
    assert n_countries >= 40, f"expected >=40 countries, found {n_countries}"

    cat_files: list[Path] = []
    for level in levels:
        cat_files.extend(categorical_mapping_files(level))
    assert len(cat_files) >= 45, f"unexpectedly few categorical files: {len(cat_files)}"

    total_tables = 0
    for path in cat_files:
        tables = all_dfs_from_orgfile(path, encoding="utf-8")
        total_tables += len(tables)
        for name in tables:
            single = df_from_orgfile(path, name=name, encoding="utf-8")
            assert list(single.columns) == list(tables[name].columns), (path, name)
            assert len(single) == len(tables[name]), (path, name)
    assert total_tables >= 300, f"unexpectedly few categorical tables: {total_tables}"


def test_all_non_doc_org_files_in_package_have_zero_duplicate_table_names():
    """Every non-doc ``.org`` file under ``lsms_library/`` (excluding
    ``_CATEGORICAL_DOC_FILES``) parses cleanly through ``all_dfs_from_orgfile``
    with 0 within-file duplicate ``#+name:`` conflicts."""
    pkg_root = Path(lsms_library.__file__).resolve().parent
    org_files = [
        p for p in sorted(pkg_root.rglob("*.org"))
        if p.name not in _CATEGORICAL_DOC_FILES
    ]
    assert len(org_files) > 300, f"unexpectedly few .org files: {len(org_files)}"

    parsed = 0
    for path in org_files:
        try:
            all_dfs_from_orgfile(path, encoding="utf-8")
        except UnicodeDecodeError:
            # Two legacy non-categorical units.org files (GhanaSPS, Senegal)
            # are latin-1 encoded; still verify zero duplicate #+name: tables.
            all_dfs_from_orgfile(path, encoding="latin-1")
        parsed += 1
    assert parsed == len(org_files)


def test_build_transforms_closure_reaches_org_readers():
    """Cache-fingerprint guard: every registered build transform produces a
    non-empty AST closure and the updated Org readers remain tracked."""
    reached: set[str] = set()
    for _name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0
        for part in parts:
            qn = part.split("=", 1)[0]
            if qn in {
                "lsms_library.local_tools.df_from_orgfile",
                "lsms_library.local_tools.all_dfs_from_orgfile",
                "lsms_library.local_tools._all_dfs_from_org_lines",
            }:
                reached.add(qn)
    assert reached == {
        "lsms_library.local_tools.df_from_orgfile",
        "lsms_library.local_tools.all_dfs_from_orgfile",
        "lsms_library.local_tools._all_dfs_from_org_lines",
    }


@pytest.mark.parametrize(
    "org_body,target_name",
    [
        ("#+name: foo\n#+name: foo\n| Code | Label |\n| 1 | syn_only |\n", "foo"),
        ("#+name: foo\n#+caption: x\n#+name: FOO\n| Code | Label |\n| 1 | syn_only |\n", "foo"),
        (
            "#+name: bar\n#+name: foo\n| Code | Label |\n| 1 | syn_first |\n\n"
            "#+name: foo\n| Code | Label |\n| 1 | syn_only |\n",
            "foo",
        ),
    ],
)
def test_consecutive_hash_plus_name_lines_raise_across_all_org_readers(tmp_path, org_body, target_name):
    """Regression guard for consecutive #+name: lines in the same #+ block."""
    org_path = tmp_path / "categorical_mapping.org"
    org_path.write_text(org_body, encoding="utf-8")
    with pytest.raises(CategoricalMappingConflictError):
        df_from_orgfile(org_path, name=target_name, encoding="utf-8")
    with pytest.raises(CategoricalMappingConflictError):
        all_dfs_from_orgfile(org_path, encoding="utf-8")

