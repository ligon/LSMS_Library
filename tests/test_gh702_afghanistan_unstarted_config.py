"""Corpus-wide structural guard for country `_/` reachability and unstarted state (GH #702).

Complements ``TestCountryConfigIsReachable`` in ``tests/test_schema_consistency.py``
(GH #684 / PR #691).  While that test catches misfiled country-level
``_/data_info.yml`` files and empty ``Data Scheme:`` blocks, it did not check
country directories that carry a ``_/`` subdirectory with *no* ``_/data_scheme.yml``
at all.

GH #702 surfaced ``Afghanistan`` as the sole such directory in the corpus:
``Afghanistan/_/`` holds survey-universe documentation (``CONTENTS.org``,
``population.yml``) plus legacy pre-``lsms_library`` scaffolding
(``afghanistan.py``, ``Makefile``), while intentionally omitting
``_/data_scheme.yml`` so ``coverage_matrix.unconfigured_countries()`` continues
to report it honestly as unconfigured until its waves are formally wired.

These tests enforce that:
1. Every non-hidden country directory under ``countries_root()`` that possesses
   a ``_/`` subdirectory either declares a reachable, non-empty
   ``_/data_scheme.yml`` *or* belongs to ``DOCUMENTED_UNSTARTED_COUNTRIES``
   with explicit documentation in ``_/CONTENTS.org`` and visibility in
   ``coverage_matrix.unconfigured_countries()``.
2. No country directory carries a misfiled country-level ``_/data_info.yml``
   without ``_/data_scheme.yml``, and no allowlisted unstarted country carries
   orphaned wave-level ``*/_/data_info.yml`` configs.
"""
from __future__ import annotations

from pathlib import Path

import pytest

import lsms_library as ll
from lsms_library import catalog
from lsms_library.coverage_matrix import unconfigured_countries
from lsms_library.errors import UnregisteredCountryError
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml


# Explicit allowlist of countries that intentionally possess a `_/` directory
# without a `_/data_scheme.yml`.  Remove an entry here as soon as its tables
# are declared in `_/data_scheme.yml`.
DOCUMENTED_UNSTARTED_COUNTRIES: frozenset[str] = frozenset({"Afghanistan"})


def _audit_country_underscore_dirs(
    root: Path,
    allowlist: frozenset[str] = DOCUMENTED_UNSTARTED_COUNTRIES,
) -> list[str]:
    """Return a list of invariant violations under *root* (empty == clean)."""
    violations: list[str] = []
    unconf = unconfigured_countries(lambda: root)

    seen_with_underscore: set[str] = set()
    for p in sorted(root.iterdir()):
        if not p.is_dir() or p.name.startswith((".", "_")):
            continue
        u_dir = p / "_"
        if not u_dir.is_dir():
            continue
        seen_with_underscore.add(p.name)

        scheme_path = u_dir / "data_scheme.yml"
        data_info_path = u_dir / "data_info.yml"

        if data_info_path.exists() and not scheme_path.exists():
            violations.append(
                f"{p.name}: misfiled country-level `_/data_info.yml` without "
                f"`_/data_scheme.yml` (GH #684 / #702)"
            )

        if scheme_path.is_file():
            if p.name in allowlist:
                violations.append(
                    f"{p.name}: declares `_/data_scheme.yml` and must be "
                    f"removed from DOCUMENTED_UNSTARTED_COUNTRIES"
                )
            with open(scheme_path, "r", encoding="utf-8") as fh:
                data = load_yaml(fh) or {}
            scheme = data.get("Data Scheme") if isinstance(data, dict) else None
            if not isinstance(scheme, dict) or not scheme:
                violations.append(
                    f"{p.name}: `_/data_scheme.yml` lacks a non-empty "
                    f"`Data Scheme:` mapping"
                )
            continue

        # No `_/data_scheme.yml` despite having a `_/` directory.
        if p.name not in allowlist:
            violations.append(
                f"{p.name}: has `_/` without `_/data_scheme.yml` and is not in "
                f"DOCUMENTED_UNSTARTED_COUNTRIES (declare tables or explicitly "
                f"document deliberately unstarted status per GH #702)"
            )
            continue

        contents_path = u_dir / "CONTENTS.org"
        if not contents_path.is_file():
            violations.append(
                f"{p.name}: allowlisted unstarted country is missing "
                f"`_/CONTENTS.org`"
            )
        else:
            text = contents_path.read_text(encoding="utf-8")
            lower = text.lower()
            if "deliberately unstarted" not in lower or "#702" not in text:
                violations.append(
                    f"{p.name}: `_/CONTENTS.org` must explicitly document its "
                    f"`deliberately unstarted` status with a `#702` reference"
                )

        if p.name not in unconf:
            violations.append(
                f"{p.name}: allowlisted unstarted country is missing from "
                f"`coverage_matrix.unconfigured_countries()`"
            )

        orphaned_wave_configs = sorted(
            str(x.relative_to(p)) for x in p.glob("*/_/data_info.yml")
        )
        if orphaned_wave_configs:
            violations.append(
                f"{p.name}: unstarted country has orphaned wave-level configs "
                f"{orphaned_wave_configs} unreachable without `_/data_scheme.yml`"
            )

    stale_allowlist = sorted(allowlist - seen_with_underscore)
    if stale_allowlist:
        violations.append(
            f"stale DOCUMENTED_UNSTARTED_COUNTRIES entries without `_/` dir: "
            f"{stale_allowlist}"
        )

    return violations


class TestCorpusUnderscoreReachability:
    """Pin corpus-wide `_/` reachability and Afghanistan's unstarted state (GH #702)."""

    def test_every_country_with_underscore_dir_is_configured_or_documented_unstarted(self):
        violations = _audit_country_underscore_dirs(countries_root())
        assert not violations, "\n".join(violations)

    def test_no_country_has_misfiled_country_level_data_info_without_scheme(self):
        root = countries_root()
        offenders = sorted(
            p.parent.parent.name
            for p in root.glob("*/_/data_info.yml")
            if not (p.parent / "data_scheme.yml").is_file()
        )
        assert not offenders, (
            f"Country directories with misfiled `_/data_info.yml` and no "
            f"`_/data_scheme.yml`: {offenders}"
        )

    def test_afghanistan_has_no_orphaned_wave_configs_and_is_reported_unconfigured(self):
        root = countries_root()
        afg = root / "Afghanistan"
        assert (afg / "_").is_dir()
        assert not (afg / "_" / "data_scheme.yml").exists()
        assert not (afg / "_" / "data_info.yml").exists()

        # Zero wave-level `_/` dirs or `data_info.yml` files that would be orphaned.
        assert sorted(afg.glob("*/_/data_info.yml")) == []
        assert sorted(afg.glob("*/_")) == []

        # Both ALCS 2016-17 and IE&LFS 2020 wave Data/ dirs carry DVC sidecars.
        assert sorted(afg.glob("2016-17/Data/*.dvc"))
        assert sorted(afg.glob("2020/Data/*.dvc"))

        # Reported honestly as unconfigured with 2 waves, and absent from registered catalog.
        unconf = unconfigured_countries(countries_root)
        assert unconf.get("Afghanistan") == 2
        assert "Afghanistan" not in catalog.countries()

        with pytest.raises(UnregisteredCountryError):
            ll.Country("Afghanistan", preload_panel_ids=False)

        co = ll.Country("Afghanistan", preload_panel_ids=False, allow_unregistered=True)
        assert co.data_scheme == []
        assert co.waves == []

    def test_afghanistan_contents_org_ascii_prose_and_unstarted_documentation(self):
        contents = countries_root() / "Afghanistan" / "_" / "CONTENTS.org"
        text = contents.read_text(encoding="utf-8")
        assert "deliberately unstarted" in text.lower()
        assert "GH #702" in text
        assert "afghanistan.py" in text
        assert "Makefile" in text
        assert "population.yml" in text
        assert "2016-17" in text and "2020" in text
        # Preserve existing universe/population documentation intact.
        assert "* Sampling universe, exclusions and sub-samples" in text

        # Verify all prose outside #+begin_quote ... #+end_quote blocks stays ASCII
        # per the file's own header rule.
        in_quote = False
        non_ascii_lines: list[tuple[int, str]] = []
        for lineno, line in enumerate(text.splitlines(), start=1):
            stripped = line.strip().lower()
            if stripped == "#+begin_quote":
                in_quote = True
                continue
            if stripped == "#+end_quote":
                in_quote = False
                continue
            if not in_quote and not line.isascii():
                non_ascii_lines.append((lineno, line))
        assert not non_ascii_lines, (
            f"Non-ASCII prose outside #+begin_quote blocks in "
            f"Afghanistan/_/CONTENTS.org: {non_ascii_lines}"
        )


class TestUnderscoreReachabilityGuardSynthetic:
    """Verify the guard helper itself catches each failure mode on synthetic trees."""

    def test_catches_unlisted_underscore_dir_without_scheme(self, tmp_path):
        root = tmp_path / "countries"
        (root / "Abandoned" / "_").mkdir(parents=True)
        (root / "Abandoned" / "_" / "abandoned.py").write_text("# stub\n", encoding="utf-8")
        violations = _audit_country_underscore_dirs(root, allowlist=frozenset())
        assert any("Abandoned" in v and "not in DOCUMENTED_UNSTARTED_COUNTRIES" in v for v in violations)

    def test_catches_misfiled_country_data_info_without_scheme(self, tmp_path):
        root = tmp_path / "countries"
        (root / "Misfiled" / "_").mkdir(parents=True)
        (root / "Misfiled" / "_" / "data_info.yml").write_text("Data Scheme: {}\n", encoding="utf-8")
        violations = _audit_country_underscore_dirs(root, allowlist=frozenset())
        assert any("Misfiled" in v and "misfiled country-level `_/data_info.yml`" in v for v in violations)

    def test_catches_allowlisted_country_missing_doc_or_having_orphaned_wave(self, tmp_path):
        root = tmp_path / "countries"
        (root / "Unstarted" / "_").mkdir(parents=True)
        (root / "Unstarted" / "_" / "CONTENTS.org").write_text("* notes\n", encoding="utf-8")
        (root / "Unstarted" / "2020" / "Data").mkdir(parents=True)
        (root / "Unstarted" / "2020" / "_").mkdir(parents=True)
        (root / "Unstarted" / "2020" / "_" / "data_info.yml").write_text("Data: {}\n", encoding="utf-8")
        violations = _audit_country_underscore_dirs(root, allowlist=frozenset({"Unstarted"}))
        assert any("deliberately unstarted" in v for v in violations)
        assert any("orphaned wave-level configs" in v for v in violations)

    def test_catches_stale_allowlist_entry_once_wired(self, tmp_path):
        root = tmp_path / "countries"
        (root / "NowWired" / "_").mkdir(parents=True)
        (root / "NowWired" / "_" / "data_scheme.yml").write_text(
            "Country: NowWired\nData Scheme:\n  sample:\n    index: [t, i]\n",
            encoding="utf-8",
        )
        violations = _audit_country_underscore_dirs(root, allowlist=frozenset({"NowWired"}))
        assert any("must be removed from DOCUMENTED_UNSTARTED_COUNTRIES" in v for v in violations)
