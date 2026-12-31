"""Data access layer with resource-based permissions and multi-source fallback.

Provides :func:`get_data_file` --- the single entry point for obtaining a
raw data file (e.g. ``Uganda/2013-14/Data/GSEC1.dta``).  It tries
sources in order:

1. **Local file** --- already on disk (e.g. from a previous download).
2. **DVC remotes** --- for each remote defined in ``.dvc/config`` that the
   user has read credentials for.
3. **World Bank Microdata Library** --- download the Stata zip from the
   NADA API and extract the requested file.  Requires ``MICRODATA_API_KEY``.

The :func:`permissions` function returns a dict of
``{resource_name: access_level}`` where resource names come from DVC
remote names (parsed from ``.dvc/config``) plus ``"wb_api"`` for the
World Bank Microdata Library, and access levels are ``"read"`` or
``"write"``.

When a valid ``MICRODATA_API_KEY`` is detected, the module automatically
decrypts the S3 read credentials (``s3_reader_creds.gpg``) so that DVC
can stream data without the user having to run ``ll.authenticate()``
interactively.  The decrypted plaintext is written to the user-writable
path returned by :func:`lsms_library.config.s3_creds_path` (defaulting
to ``~/.config/lsms_library/s3_creds``), not into the package tree —
this is what makes the library safe to install into a read-only
site-packages directory.

Environment variables
---------------------
MICRODATA_API_KEY
    World Bank Microdata Library API key.  Proves the user has accepted
    the WB terms of use.
LSMS_S3_WRITE_KEY
    If set, grants write access to S3 remotes.
LSMS_S3_CREDS
    Override path for the decrypted S3 reader credentials.  Defaults
    to ``<config_dir>/s3_creds`` (see :func:`lsms_library.config.s3_creds_path`).
LSMS_SKIP_AUTH
    If ``"1"``/``"true"``/``"yes"``, skip the interactive GPG passphrase
    prompt on import.
"""

from __future__ import annotations

import base64
import configparser
import filecmp
import functools
import hashlib
import json
import logging
import os
import random
import re
import shutil
import signal
import stat
import subprocess
import tempfile
import time
import urllib.error
import uuid
import warnings
import zipfile
from collections.abc import Sequence
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import NamedTuple
from urllib.parse import urlparse, urljoin

from . import config
from .catalog_relations import derived_from, same_study_aliases
from .paths import countries_root, data_root
from .provenance import (
    CatalogEntryError,
    WaveProvenance,
    acquired_release,
    held_secondary_entry,
    normalise_subdir,
    read_provenance,
    source_org_path,
    with_catalog_subdir,
    write_provenance,
)

logger = logging.getLogger(__name__)

# GH #436: countries config-tree root.  Import-time snapshot of
# ``countries_root()`` -- honors ``LSMS_COUNTRIES_ROOT`` when the env var is set
# *before* import (the worktree model); it does NOT track a later override +
# ``countries_root.cache_clear()`` within the same process.
_COUNTRIES_DIR = countries_root()


def _fetch_destination(path: Path, populate_cache: bool = False) -> Path:
    """Where a raw file fetched at READ time is written.

    ``countries_root()`` is the *config* tree: reviewed YAML, scripts and
    committed crosswalks.  The runtime must never write into it (GH #803 for
    parquets, GH #914 for the panel crosswalk, GH #831 for this).  Two reasons,
    one fatal and one merely expensive:

    * On a shared install -- a JupyterHub, a system Python, anything installed
      as root -- the package directory is not writable by the user running the
      code, so a fetch raises ``PermissionError`` from inside whatever call
      needed the file.
    * Even where it succeeds it litters: two sweeps found 433 workspace copies
      of source files under ``countries_root()`` (1.31 GB), and a copy without
      a ``.dvc`` sidecar *shadows the DVC blob silently*, because the reader's
      chain is local file -> DVC -> WB and the stray wins at step one.

    So a read-path fetch lands under ``data_root()``, mirroring the config
    tree's layout (``{data_root}/{Country}/{wave}/Data/...``) beside the rest
    of the cache, and the resolved path is what gets returned to the reader.

    ``populate_cache=True`` is the ACQUISITION path (``add_wave`` /
    ``populate_and_push``), run by a maintainer in a writable checkout that
    then ``dvc add``s what was extracted.  Landing in the config tree is the
    entire point there, so that branch is unchanged.
    """
    if populate_cache:
        return _COUNTRIES_DIR / path
    return data_root() / path


def _normalise_subdir(subdir: str | os.PathLike | None) -> str | None:
    """Validate an acquisition ``subdir=`` (GH #1276), before any download.

    ONE directory name directly inside the wave's ``Data/``
    (``'Cross_Section'``); nested paths are refused, so two entries' subtrees
    can never contain one another.  The rules are
    :func:`lsms_library.provenance.normalise_subdir`'s, shared with the
    ``#+CATALOG_SUBDIR:`` parser.  ``None`` means no subdirectory (the whole
    of ``Data/``, the behaviour before #1276).
    """
    return normalise_subdir(subdir)


def _acquisition_data_dir(country: str, wave: str,
                          subdir: str | None = None) -> Path:
    """Where an acquisition extracts a release: ``{wave}/Data/`` or, with
    ``subdir=``, ``{wave}/Data/{subdir}/`` (GH #1276).

    That directory is also the whole scope of the extraction: sidecar
    matching, placement and the leftover report all stay inside it
    (:func:`_extract_all_from_zip` is given it as ``dest_dir``), so a second
    catalog entry acquired into its own subdirectory never matches or touches
    the files another entry holds elsewhere in ``Data/``.  The location is
    decided by :func:`_fetch_destination`, the single function that decides
    where acquisition writes.

    Under ``subdir=`` the subdirectory must be a real directory of ``Data/``
    (or not exist yet): a symbolic link is refused even when it points inside
    ``Data/``, because ``_extract_all_from_zip`` confines itself to the
    *resolved* directory, and a link would carry the whole acquisition out of
    the tree or onto another entry's subdirectory.
    """
    sub = _normalise_subdir(subdir)
    if sub is None:
        return _fetch_destination(Path(country, wave, "Data"),
                                  populate_cache=True)
    target = _fetch_destination(Path(country, wave, "Data", sub),
                                populate_cache=True)
    base = _fetch_destination(Path(country, wave, "Data"), populate_cache=True)
    if target.is_symlink() or target.resolve() != base.resolve() / sub:
        raise ValueError(
            f"{country}/{wave}: Data/{sub} is a symbolic link or resolves "
            f"outside Data/ ({target.resolve()}); an acquisition confined to "
            "it would write somewhere else.")
    return target


def _receipt_key(country: str, wave: str,
                 subdir: str | None = None) -> tuple[str, ...]:
    """The ``_ACQUIRED_RELEASES`` key of one acquisition: ``(country, wave)``,
    with the subdirectory appended under ``subdir=`` (GH #1276) so two
    confined acquisitions of one wave in one process never share a receipt.
    Without ``subdir=`` the key is the pre-#1276 one."""
    return (country, wave) if subdir is None else (country, wave, subdir)


def _subdir_mapping(country: str, wave: str,
                    prov: WaveProvenance) -> dict[str, str]:
    """The record's ``#+CATALOG_SUBDIR:`` mapping, or a ``ValueError`` naming
    what is wrong with it.  Every per-entry line (``SUBDIR``, ``HELD``,
    ``LATEST``) is validated, so a record an acquisition could not finish
    writing is refused before anything is downloaded: an id ``#+CATALOG_ID:``
    does not list, a ``HELD`` / ``LATEST`` line naming the primary, an id
    named twice, a malformed line (GH #1276 / #1283)."""
    try:
        prov.validate_entry_lines()
        return prov.subdir_map()
    except CatalogEntryError as exc:
        raise ValueError(f"{country}/{wave}: {exc}. Fix "
                         "Documentation/SOURCE.org before acquiring with "
                         "subdir=.") from None


def _check_subdir_acquisition(country: str, wave: str,
                              catalog_id: str | None, subdir: str,
                              prov: WaveProvenance | None = None) -> None:
    """Refuse a ``subdir=`` acquisition that could overwrite, duplicate or
    mislabel another entry's files (GH #1276).  Raises ``ValueError`` before
    anything is downloaded.

    Confinement makes the extraction itself safe; it does not make the
    *subdirectory* the right one.  ``add_wave('6277', subdir='Panel')`` on a
    wave whose ``Data/Panel/`` holds 6224 used to overwrite 52 of its 53
    files and exit 0 (red team on #1276).  So the record's
    ``#+CATALOG_SUBDIR:`` lines decide, and an acquisition is refused when:

    * the record maps *catalog_id* to another subdirectory, or *subdir* to
      another entry (case-insensitively);
    * ``Data/`` holds an entry whose name differs from *subdir* only in case;
    * ``Data/<subdir>`` is a symbolic link, or not a directory;
    * ``Data/`` holds sidecars at its top level, outside any subdirectory: a
      confined acquisition beside them would leave them re-acquirable only
      without ``subdir=`` (ambiguous once a second entry is held) or
      duplicate them into the subdirectory;
    * a subdirectory holding sidecars is not mapped -- unless it is *subdir*
      itself and the record lists exactly one entry, *catalog_id*: that
      entry re-acquired into its own subdirectory, the one case where the
      files can only be its, and the acquisition then writes the line.

    Refusing rather than warning is deliberate: the overwrite the red team
    found exited 0 with warnings in the log.  What it costs is one
    ``#+CATALOG_SUBDIR:`` line per entry, written once.
    """
    prov = prov if prov is not None else read_provenance(
        _COUNTRIES_DIR, country, wave)
    where = f"{country}/{wave}"
    mapping = _subdir_mapping(country, wave, prov)
    entry = catalog_id or "the primary entry"
    if catalog_id is not None and mapping.get(catalog_id, subdir) != subdir:
        raise ValueError(
            f"{where}: Documentation/SOURCE.org maps {catalog_id} to "
            f"Data/{mapping[catalog_id]}/ (#+CATALOG_SUBDIR:), not "
            f"Data/{subdir}/. Acquire it with subdir="
            f"{mapping[catalog_id]!r}.")
    owner = next((i for i, s in mapping.items()
                  if s.casefold() == subdir.casefold()), None)
    if owner is not None and owner != catalog_id:
        raise ValueError(
            f"{where}: Documentation/SOURCE.org maps Data/{mapping[owner]}/ "
            f"to {owner} (#+CATALOG_SUBDIR:); refusing to acquire {entry} "
            f"into Data/{subdir}/, over another entry's files.")

    data = _acquisition_data_dir(country, wave)
    if not data.exists():
        return
    clash = sorted(p.name for p in data.iterdir()
                   if p.name != subdir and p.name.casefold() == subdir.casefold())
    if clash:
        raise ValueError(
            f"{where}: Data/ already holds {clash[0]!r}, which differs from "
            f"subdir={subdir!r} only in case: one directory on a "
            "case-insensitive filesystem, a duplicate of the entry on a "
            f"case-sensitive one. Use subdir={clash[0]!r}.")
    target = data / subdir
    if target.is_symlink() or (target.exists() and not target.is_dir()):
        raise ValueError(
            f"{where}: Data/{subdir} is "
            f"{'a symbolic link' if target.is_symlink() else 'not a directory'}"
            "; refusing to acquire into it.")
    _acquisition_data_dir(country, wave, subdir)     # resolves inside Data/
    sidecars = sorted(data.rglob("*.dvc"))
    loose = [s for s in sidecars if s.parent == data]
    if loose:
        raise ValueError(
            f"{where}: Data/ holds {len(loose)} sidecar(s) outside any "
            f"subdirectory (e.g. {loose[0].name}). Acquiring beside them with "
            "subdir= would leave them re-acquirable only without subdir= -- "
            "ambiguous once a second entry is held -- or duplicate them into "
            f"Data/{subdir}/. Move them into their entry's own subdirectory "
            "first and record it in Documentation/SOURCE.org: "
            "'#+CATALOG_SUBDIR: <catalog id> <subdirectory>' (GH #1276).")
    mapped = set(mapping.values())
    occupied = {s.relative_to(data).parts[0] for s in sidecars} - mapped
    # The target first: its refusal is the one that names the fix.
    for d in sorted(occupied, key=lambda d: (d != subdir, d)):
        if d == subdir:
            if catalog_id is not None and prov.catalog_ids == [catalog_id]:
                continue    # its one entry, into its own subdirectory
            raise ValueError(
                f"{where}: Data/{subdir}/ already holds sidecars, and no "
                "#+CATALOG_SUBDIR: line says which entry they are (the record "
                f"lists {', '.join(prov.catalog_ids) or 'no entry'}). "
                f"Refusing to acquire {entry} over them. If they are "
                f"{entry}'s, add '#+CATALOG_SUBDIR: {catalog_id or '<catalog id>'}"
                f" {subdir}' to Documentation/SOURCE.org; if they are another "
                f"entry's, acquire {entry} into a subdirectory of its own.")
        raise ValueError(
            f"{where}: Data/{d}/ holds sidecars that no #+CATALOG_SUBDIR: "
            "line accounts for. Before acquiring with subdir=, record which "
            "entry they are in Documentation/SOURCE.org: "
            f"'#+CATALOG_SUBDIR: <catalog id> {d}'. If Data/{d}/ is a folder "
            "of one entry's own release (Nigeria's 'Post Harvest Wave 5/' is "
            "one) rather than an entry of its own, subdir= cannot keep two "
            "entries apart on this wave.")


def _is_refresh_only(country: str, wave: str, subdir: str | None,
                     add_members: bool) -> bool:
    """Is a ``subdir=`` acquisition REFRESH-ONLY (GH #1276, red team r2)?

    Yes when ``Data/<subdir>/`` already holds sidecars and *add_members* is
    false: only release members matching a held sidecar there are placed,
    the rest are reported "not placed: outside the held subset".  A
    subdirectory may hold PART of an entry -- Malawi's ``2016-17/Data/Panel/``
    holds the 2016 round of 3819, 99 of the 396 files 3819's zip ships -- and
    a full re-acquisition would import the other rounds.  The first
    acquisition into an empty subdirectory (Burkina 6277) is a full one.
    """
    if subdir is None:
        return False
    target = _acquisition_data_dir(country, wave, subdir)
    return (not add_members and target.is_dir()
            and any(True for _ in target.rglob("*.dvc")))


def _refuse_unconfined(country: str, wave: str,
                       catalog_id: str | None) -> None:
    """Refuse an acquisition WITHOUT ``subdir=`` on a record that maps its
    entries to subdirectories (GH #1276, red team r2).

    Unconfined, the acquisition matches sidecars across every subdirectory,
    places new members at the top of ``Data/``, and -- for an entry other
    than the primary -- replaces the record: Malawi 2016-17 lost 2936,
    ``#+CATALOG_COVERS: 2939``, both ``SUBDIR`` lines, ``HELD`` and the note
    in the red team's probe.  A record with no ``#+CATALOG_SUBDIR:`` line is
    not affected: there the pre-#1276 behaviour is unchanged.  *catalog_id*
    ``None`` means the record's primary entry (``populate_and_push``).
    """
    prov = read_provenance(_COUNTRIES_DIR, country, wave)
    if not prov.catalog_subdirs:
        return
    catalog_id = catalog_id or prov.catalog_id
    try:
        mapping = prov.subdir_map()
    except CatalogEntryError:
        mapping = {}
    where = mapping.get(catalog_id) if catalog_id else None
    hint = (f"Use subdir={where!r}." if where else
            f"{catalog_id or 'The entry'} is not mapped: record its "
            "subdirectory (#+CATALOG_SUBDIR: <id> <subdir>), or acquire it "
            "into a new one with subdir=.")
    raise ValueError(
        f"{country}/{wave}: Documentation/SOURCE.org maps its entries to "
        f"subdirectories of Data/ ({'; '.join(prov.catalog_subdirs)}). An "
        "acquisition without subdir= would match sidecars across all of them, "
        "place new members at the top of Data/ and, for an entry other than "
        f"the primary, replace the record. {hint}")


def _acquisition(func):
    """Run an ACQUISITION entry point inside
    ``local_tools.allow_intree_sources()`` (GH #831).

    ``get_dataframe`` refuses a sidecar-less source inside the config tree
    unless the caller opts in.  ``add_wave`` / ``populate_and_push`` extract
    into the config tree on purpose (``_fetch_destination(...,
    populate_cache=True)``) and ``dvc add`` what landed, so anything read
    during them is acquisition, not a stray -- they are the sanctioned
    opt-in.  Lazy import: ``local_tools`` imports this module lazily too.
    """
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        from .local_tools import allow_intree_sources
        with allow_intree_sources():
            return func(*args, **kwargs)
    return wrapper

# ---------------------------------------------------------------------------
# Country -> WB catalog registry
# ---------------------------------------------------------------------------
#
# An ISO alpha-3 code alone is not enough to identify "our" surveys, because
# several of our country directories are *different survey series from the
# same nation*:
#
#   GhanaLSS / GhanaSPS  -- both ISO GHA (Living Standards Survey vs.
#                           Socioeconomic Panel Survey)
#   Tanzania / Tanzania_Kegera
#                        -- both ISO TZA (National Panel Survey vs. the
#                           Kagera Health and Development Survey)
#
# Without a discriminator each of those directories sees the other's catalog
# entries as *its own* missing waves.  ``idno_pattern`` is a regex matched
# against the catalog entry's ``idno`` (e.g. ``GHA_1987_GLSS_v02_M``), which
# encodes the survey series and is the WB's own stable study identifier.
#
# ``discoverable=False`` marks a country whose data does not come from the WB
# catalog at all.  It is recorded explicitly -- rather than simply omitted --
# so that "we deliberately do not discover this" is distinguishable from "we
# forgot to add a country code".
#
# ``repositories`` (GH #597) lists the WB *collections* to search for a country,
# defaulting to ``("lsms",)``.  The World Bank publishes whole household-survey
# series outside the ``lsms`` collection -- Armenia's Integrated Living
# Conditions Survey sits in ``central``, South Africa's General Household Survey
# in ``datafirst`` -- and a search hard-coded to ``lsms`` cannot see them at all.
# They were not "not yet fetched"; they were unfindable.
#
# The fix is deliberately *targeted*.  Dropping the collection filter entirely
# inflates a country's result set 30-400x with material we do not want (Findex,
# Afrobarometer, DHS, enterprise surveys, and -- in ``datafirst`` -- 320 rows of
# South African election studies, school registers and media surveys).  That
# trades a false-negative problem for a false-positive one, and the second is
# worse: it buries the real gaps in noise.  A missing-wave list nobody trusts is
# worse than no list.
#
# So widening a country to a second repository is paired with an
# ``idno_pattern`` that pins the *survey series*.  The two levers compose:
# ``repositories`` says where to look, ``idno_pattern`` says what counts.  Both
# are config, not heuristics -- auditable beats clever.
#
# Widening without pinning the series would also resurface studies we already
# hold under a *different* catalog id in another repository: ``central`` id 3016
# (``MWI_2010_IHS-III_v01_M_v01_A_ML``) is the same Malawi IHS3 as ``lsms`` id
# 1003 (``MWI_2010_IHS-III_v01_M``), which we hold as ``Malawi/2010-11/``, and
# ``datafirst`` id 902 (``ZAF_1993_PSLSD``) is the same 1993 South African survey
# as ``lsms`` id 297 (``ZAF_1993_IHS``), which we hold as ``South Africa/1993/``.
# Naive widening reports both as missing waves.  They are not.


class CountryCatalog:
    """How a country directory maps onto the WB Microdata Library catalog."""

    __slots__ = ("code", "idno_pattern", "discoverable", "reason",
                 "repositories")

    def __init__(self, code: str | None, idno_pattern: str | None = None,
                 discoverable: bool = True, reason: str | None = None,
                 repositories: Sequence[str] | None = None):
        self.code = code
        self.idno_pattern = idno_pattern
        self.discoverable = discoverable
        self.reason = reason
        # Default: the LSMS collection alone, which is where all but a handful
        # of our series live.
        self.repositories: tuple[str, ...] = tuple(repositories or ("lsms",))

    def matches(self, entry: dict) -> bool:
        """True when a catalog *entry* belongs to this country directory."""
        if not self.idno_pattern:
            return True
        return bool(re.search(self.idno_pattern, str(entry.get("idno", ""))))


# A regional entry the catalog tags with several countries is not one country's
# wave: LSMS-HBI (WB 8591, ``AFR_2014-2024_LSMS-HBI_v01_M``) surfaced as a missing
# wave of Ethiopia, Malawi, Nigeria and Uganda.  It is held whole under
# ``Harmonized_LSMS-HBI``.  Tanzania's series pin already excludes it.
_NOT_REGIONAL = r"^(?!AFR_)"

_COUNTRY_CATALOG: dict[str, CountryCatalog] = {
    "Afghanistan": CountryCatalog("AFG"),
    "Albania": CountryCatalog("ALB"),
    # ARM: the Integrated Living Conditions Survey (ILCS, 2001-2018) is an
    # annual living-standards series published under ``central``, NOT ``lsms``
    # -- 18 waves that a lsms-only search could not see (GH #597).  ``lsms``
    # carries only the 1996 Household Budget Survey, which we hold as ``1996/``.
    # The pattern admits both series and nothing else: ``central`` also returns
    # Armenian Labour Force Surveys, a migration survey and a time-use survey,
    # plus global Findex / Global Consumption Database rows tagged to every
    # country.
    "Armenia": CountryCatalog("ARM", idno_pattern=r"_(HBS|ILCS)_",
                              repositories=("lsms", "central")),
    "Azerbaijan": CountryCatalog("AZE"),
    "Benin": CountryCatalog("BEN"),
    "Bosnia-Herzegovina": CountryCatalog("BIH"),
    "Brazil": CountryCatalog("BRA"),
    "Bulgaria": CountryCatalog("BGR"),
    "Burkina_Faso": CountryCatalog("BFA"),
    "Cambodia": CountryCatalog("KHM"),
    "China": CountryCatalog("CHN"),
    "CotedIvoire": CountryCatalog("CIV"),
    "Ethiopia": CountryCatalog("ETH", idno_pattern=_NOT_REGIONAL),
    # GHA is shared: GLSS (Living Standards Survey) vs GSPS (Socioeconomic
    # Panel Survey).  Without the idno filter each sees the other's waves.
    "GhanaLSS": CountryCatalog("GHA", idno_pattern=r"_GLSS"),
    "GhanaSPS": CountryCatalog("GHA", idno_pattern=r"_GSPS"),
    "Guatemala": CountryCatalog("GTM"),
    "Guinea-Bissau": CountryCatalog("GNB"),
    "Guyana": CountryCatalog("GUY"),
    "India": CountryCatalog("IND"),
    "Iraq": CountryCatalog("IRQ"),
    "Kazakhstan": CountryCatalog("KAZ"),
    "Kosovo": CountryCatalog("XKX"),
    "Kyrgyz Republic": CountryCatalog("KGZ"),
    # LBR: the Household Income and Expenditure Survey (2014-15, 2016) is in
    # `central`, not `lsms` (GH #597).  `lsms` carries only the 2018-19 National
    # Household *Forest* Survey, which is what we hold as `2018-19/`.
    #
    # NHFS is in the pattern for *identity*, not remit: it is the catalog entry
    # backing a wave dir we hold, so discovery must be able to report it as held.
    # By the remit predicate (see the #597 PR) a forest-resources survey is NOT
    # in remit -- it is held-but-out-of-remit, the same class as KenyaLPS.  The
    # two axes are distinct and this entry is where they visibly diverge.
    "Liberia": CountryCatalog("LBR", idno_pattern=r"_(HIES|NHFS)_",
                              repositories=("lsms", "central")),
    "Malawi": CountryCatalog("MWI", idno_pattern=_NOT_REGIONAL),
    "Mali": CountryCatalog("MLI"),
    "Nepal": CountryCatalog("NPL"),
    "Nicaragua": CountryCatalog("NIC"),
    "Niger": CountryCatalog("NER"),
    "Nigeria": CountryCatalog("NGA", idno_pattern=_NOT_REGIONAL),
    "Pakistan": CountryCatalog("PAK"),
    "Panama": CountryCatalog("PAN"),
    "Peru": CountryCatalog("PER"),
    "Rwanda": CountryCatalog("RWA"),
    "Senegal": CountryCatalog("SEN"),
    "Serbia": CountryCatalog("SRB"),
    # Serbia and Montenegro was a distinct ISO entity (SCG); its two LSMS
    # rounds are catalog ids 80 and 81, matching our 2002/ and 2003/ dirs.
    "Serbia and Montenegro": CountryCatalog("SCG"),
    # ZAF: three series live in ``datafirst`` (UCT's DataFirst archive), not
    # ``lsms`` -- 28 waves invisible to a lsms-only search (GH #597).  ``lsms``
    # carries only the 1993 Integrated Household Survey, which we hold as
    # ``1993/``.  Each series is acquired for a STATED reason, and they are not
    # interchangeable -- see ``capability.py``:
    #
    #   GHS (21 waves, 2002-2025)  roster, housing, education, employment.
    #                              Does NOT carry a consumption module, so it
    #                              cannot populate ``food_acquired``.
    #   IES (5 waves)              income + expenditure + acquisition diary.
    #   LCS (2 waves)              living conditions + expenditure diary.
    #                              IES and LCS are what feed the demand path.
    #
    # The series pin matters more here than anywhere else: ``datafirst`` returns
    # 320 ZAF rows -- quarterly labour force surveys, censuses, victim-of-crime
    # and domestic-tourism surveys, election studies, school registers, media
    # surveys.  Widening the repository without pinning the series would report
    # ~357 "missing waves" for South Africa, which is not a denominator anyone
    # could use.
    "South Africa": CountryCatalog("ZAF", idno_pattern=r"_(IHS|GHS|IES|LCS)_",
                                   repositories=("lsms", "datafirst")),
    "Tajikistan": CountryCatalog("TJK"),
    # TZA is shared: the National Panel Survey vs the Kagera Health and
    # Development Survey (a separate longitudinal study).
    "Tanzania": CountryCatalog("TZA", idno_pattern=r"_NPS"),
    "Tanzania_Kegera": CountryCatalog("TZA", idno_pattern=r"_KHDS"),
    "Timor-Leste": CountryCatalog("TLS"),
    "Togo": CountryCatalog("TGO"),
    "Uganda": CountryCatalog("UGA", idno_pattern=_NOT_REGIONAL),

    # --- Not World Bank datasets -------------------------------------------
    # A harmonized five-country dataset derived from LSMS-ISA waves, not a wave of
    # any one country.  The catalog has no code for the set, so it is searched
    # through one member (MWI) and pinned by the series.
    "Harmonized_LSMS-HBI": CountryCatalog("MWI", idno_pattern=r"_LSMS-HBI_"),
    "EthiopiaRHS": CountryCatalog(
        None, discoverable=False,
        reason="Ethiopian Rural Household Survey is an IFPRI/Addis Ababa "
               "University study distributed via Harvard Dataverse "
               "(doi:10.7910/DVN/T8G8IV), not the World Bank Microdata "
               "Library.  There is nothing to discover in the WB catalog."),
    # GhanaAHIES: the Annual Household Income and Expenditure Survey is
    # published on the Ghana Statistical Service NADA
    # (microdata.statsghana.gov.gh, entries 119 and 128), the host that also
    # supplied GLSS6/7.  Its downloads are anonymous but the host refuses
    # ``api/resources`` even to a keyed user, so neither ``discover_waves``
    # nor ``add_wave`` can drive it.  Whether the WB Microdata Library
    # mirrors it is UNCHECKED (2026-09-17); flip this to a GHA spec with an
    # ``_AHIES`` idno pin if it does.  See slurm_logs/ghana_ahies/README.org.
    "GhanaAHIES": CountryCatalog(
        None, discoverable=False,
        reason="Ghana AHIES is distributed by the Ghana Statistical Service "
               "NADA (microdata.statsghana.gov.gh), not the World Bank "
               "Microdata Library; the GSS host's resources API refuses "
               "unauthenticated and keyed callers alike, so discovery is "
               "manual.  See slurm_logs/ghana_ahies/README.org."),
    "KenyaLPS": CountryCatalog(
        None, discoverable=False,
        reason="Kenya Life Panel Survey is not distributed via the World "
               "Bank Microdata Library (a KEN/lsms catalog query returns no "
               "entries)."),
}

# Backwards-compatible view: the plain {country: ISO code} mapping that this
# module exposed before the registry above.  Countries that are not WB-sourced
# are absent, exactly as they were before.
_COUNTRY_CODES: dict[str, str] = {
    name: spec.code for name, spec in _COUNTRY_CATALOG.items()
    if spec.code is not None
}


def _dvc_cmd() -> list[str]:
    """Return the argv prefix that runs ``dvc`` for the current interpreter.

    Prefers ``[sys.executable, "-m", "dvc"]`` whenever the ``dvc`` package is
    importable: that is exactly the venv the library itself is running in, and
    it does not depend on a console-script shebang.  Shebangs are what broke
    on Savio (2026-09-17): the squashfs venv image (``bin/savio_venv.sh``)
    ships ``.venv/bin/dvc`` with ``#!/global/scratch/.../.venv/bin/python`` --
    a path that no longer exists -- so ``exec`` failed with ``ENOENT`` and
    ``push_to_cache_batch`` pushed 0 of 6 files.  ``SkunkWorks/savio_venv.md``
    already says "always invoke as ``.venv/bin/python -m <module>``"; this
    makes the library obey it.

    Falls back to the venv-local ``dvc`` script, then bare ``"dvc"``, when the
    package is not importable from this interpreter.
    """
    import importlib.util
    import sys
    if importlib.util.find_spec("dvc") is not None:
        return [sys.executable, "-m", "dvc"]
    venv_dvc = Path(sys.executable).parent / "dvc"
    if venv_dvc.exists():
        return [str(venv_dvc)]
    return ["dvc"]


# DVC serializes every repo operation on ``.dvc/tmp/lock``.  Concurrent
# WRITERS therefore collide: multiple RAs running ``populate_and_push`` at
# once, or a ``make -j`` materialize, fail with "Unable to acquire lock"
# instead of queueing.  (The READ path does not hit this at all -- it warms
# the cache via the direct-S3 bypass in ``local_tools._ensure_dvc_pulled``,
# which never calls ``Repo.fetch`` and never takes the lock.  Concurrent
# reads should always go through ``get_dataframe()`` / that bypass, NEVER a
# raw ``dvc pull`` CLI, which would re-introduce the contention.)  This is
# the cheap, in-process mitigation short of a full fetch/write queue (see
# SkunkWorks/dvc_writer_distribution.org): retry the write CLI on lock
# contention with exponential backoff + jitter so colliding writers serialize
# gracefully rather than failing.
_DVC_LOCK_MARKERS = (
    "unable to acquire lock",
    "lock is busy",
    "failed to acquire lock",
    "lockerror",
)


def _dvc_lock_files(dvc_dir: Path) -> set[Path]:
    """Lock files currently present in ``.dvc/tmp``."""
    try:
        return {q for q in (dvc_dir / "tmp").glob("*lock*") if q.is_file()}
    except OSError:
        return set()


def _any_dvc_process_running() -> bool:
    """True if any ``dvc`` process is alive, or if we cannot tell.

    Fails safe: "unsure" must mean "do not touch that lock".
    """
    try:
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                cmdline = (entry / "cmdline").read_bytes()
            except OSError:
                continue
            if b"dvc" in cmdline and b"data_access" not in cmdline:
                return True
        return False
    except OSError:
        return True


def _terminate_dvc(proc: subprocess.Popen, grace: float = 30.0) -> bool:
    """Stop ``proc`` politely first.  Returns True if SIGKILL was needed.

    ``subprocess.run(timeout=...)`` sends SIGKILL, and that is what orphaned
    locks here: killed outright, ``dvc`` never runs the cleanup that releases
    its ``flufl`` lock, and that lock's lease is an mtime a YEAR ahead -- so
    nothing afterwards treats it as stale and every later write blocks.

    SIGTERM instead, to the whole process group (``dvc`` spawns children), and
    escalate only if it will not go.

    Windows has no process groups or signals (``os.getpgid`` / ``os.killpg``
    do not exist there), so the tree is ended with ``taskkill /T /F``.  That
    is a hard kill -- there is no polite equivalent for a console process --
    so it returns True; the caller's lock sweep runs either way.
    """
    if not hasattr(os, "killpg"):
        try:
            subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           check=False)
        except OSError:
            proc.kill()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass
        return True
    try:
        pgid = os.getpgid(proc.pid)
    except OSError:
        return False
    try:
        os.killpg(pgid, signal.SIGTERM)
    except OSError:
        pass
    try:
        proc.wait(timeout=grace)
        return False
    except subprocess.TimeoutExpired:
        logger.warning("dvc did not exit %.0fs after SIGTERM; sending SIGKILL",
                       grace)
        try:
            os.killpg(pgid, signal.SIGKILL)
        except OSError:
            pass
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass
        return True


def _sweep_orphaned_locks(dvc_dir: Path, before: set[Path]) -> None:
    """Remove lock files this run created, after a hard kill left them behind.

    Deliberately narrow, and both checks fail safe: only files absent before
    we started (so a pre-existing lock, or ``rwlock`` -- a normal persistent
    file -- is never touched), and only when no ``dvc`` process is alive (so a
    concurrent writer\'s lock is never stolen).
    """
    if _any_dvc_process_running():
        logger.warning("dvc lock(s) may have been orphaned, but another dvc "
                       "process is running -- leaving them alone")
        return
    for q in _dvc_lock_files(dvc_dir) - before:
        try:
            q.unlink()
            logger.warning("removed lock orphaned by our own killed dvc: %s", q)
        except OSError as exc:
            logger.warning("could not remove orphaned lock %s: %s", q, exc)


def _run_dvc(cmd, *, cwd, timeout, env=None) -> subprocess.CompletedProcess:
    """``subprocess.run`` for dvc, but a timeout does not leave a lock behind.

    The write is NOT made atomic -- no wrapper can make an external process\'s
    multi-step index update atomic -- but it is now *self-cleaning*: on
    timeout the child is asked to exit and given the chance to release its
    lock, and if it must be killed outright, the lock it created is removed.
    """
    dvc_dir = Path(cwd) / ".dvc"
    before = _dvc_lock_files(dvc_dir)
    proc = subprocess.Popen(cmd, cwd=cwd, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True,
                            start_new_session=True, env=env)
    try:
        out, err = proc.communicate(timeout=timeout)
        return subprocess.CompletedProcess(cmd, proc.returncode, out, err)
    except subprocess.TimeoutExpired:
        _terminate_dvc(proc)
        try:
            out, err = proc.communicate(timeout=10)
        except Exception:
            out, err = "", ""
        # Sweep on EVERY timeout, not only after SIGKILL.  Measured: dvc does
        # not release its flufl lock on SIGTERM either -- it exits promptly and
        # politely and still leaves the lock behind.  Gating the sweep on
        # "we had to SIGKILL" therefore cleaned up nothing, which a test
        # forcing a short timeout caught.  Sweeping unconditionally is safe:
        # if dvc HAD released the lock there is simply nothing new to remove.
        _sweep_orphaned_locks(dvc_dir, before)
        raise subprocess.TimeoutExpired(cmd, timeout, output=out, stderr=err)


def _dvc_timeout(default: int = 1800) -> int:
    """Seconds to allow a single ``dvc`` write, overridable per environment.

    ``dvc add`` rebuilds its index by READING EVERY ``.dvc`` SIDECAR before it
    hashes the file being added, so its cost scales with the repo's sidecar
    count (~10k here) times the filesystem's per-file metadata latency -- not
    with the size of the file being added.

    **On a shared parallel filesystem that latency is highly variable, and no
    fixed timeout is correct.**  Deliberately not quoting a typical duration:
    the number depends on what every other tenant of the appliance is doing,
    so any figure recorded here would be a single draw dressed up as a
    property of the repo.  Illustrative only, both observed in one session
    against the same unchanged tree: a full walk took roughly twice as long at
    one moment as at another an hour later, while repeated samples *within*
    each moment agreed closely.  The between-moment variation is the one that
    matters and it is not ours to control.

    That is the whole argument for making this configurable rather than
    picking a better constant.  The previous hardcoded 600 s was comfortably
    sufficient under light load and impossible under heavy load -- and when it
    expired it killed ``dvc add`` mid-write, orphaning a ``flufl`` lock whose
    lease is encoded as an mtime a YEAR in the future, so nothing afterwards
    treats it as stale.  A too-short timeout does not merely fail; it leaves
    the repo locked.

    Set ``LSMS_DVC_TIMEOUT`` (seconds) to suit the filesystem in front of you:
    a laptop or local SSD wants far less than a busy networked one.  An
    invalid value warns and falls back rather than crashing a write.

    If writes are slow enough to be painful, the durable fix is fewer index
    walks rather than a longer clock -- :func:`push_to_cache_batch` amortises
    one rebuild over many files.
    """
    raw = os.environ.get("LSMS_DVC_TIMEOUT")
    if raw:
        try:
            v = int(raw)
            if v > 0:
                return v
        except ValueError:
            pass
        logger.warning("Ignoring invalid LSMS_DVC_TIMEOUT=%r; using %ds",
                       raw, default)
    return default


def _run_dvc_with_lock_retry(cmd, *, cwd, timeout, retries: int = 5,
                             base_delay: float = 4.0,
                             env=None) -> subprocess.CompletedProcess:
    """Run a ``dvc`` CLI command, retrying only on DVC lock contention.

    Returns the final :class:`subprocess.CompletedProcess`.  A non-zero exit
    whose stderr does not look like lock contention is returned immediately
    (no retry) so genuine errors surface fast.  ``subprocess.TimeoutExpired``
    propagates to the caller's existing handler.

    The retry targets the global ``.dvc/tmp/lock`` collision between
    concurrent writers; backoff is exponential with uniform jitter to avoid a
    thundering herd of writers waking together.
    """
    sub = cmd[1] if len(cmd) > 1 else "dvc"
    result = _run_dvc(cmd, cwd=cwd, timeout=timeout, env=env)
    for attempt in range(1, retries + 1):
        if result.returncode == 0:
            return result
        stderr_lc = (result.stderr or "").lower()
        if not any(m in stderr_lc for m in _DVC_LOCK_MARKERS):
            return result  # genuine failure, not lock contention
        delay = base_delay * (2 ** (attempt - 1)) + random.uniform(0, base_delay)
        logger.warning("dvc %s: lock contention (attempt %d/%d); retrying in %.1fs",
                       sub, attempt, retries, delay)
        time.sleep(delay)
        result = _run_dvc(cmd, cwd=cwd, timeout=timeout, env=env)
    return result


# Base64-obfuscated passphrase for s3_reader_creds.gpg.
# The real access gate is WB API key validation; this just keeps the
# passphrase from being grep-able as a plaintext string.
_S3_UNLOCK_PASSPHRASE = "QnVubnkgbXVmZmlu"


# ---------------------------------------------------------------------------
# DVC config parsing
# ---------------------------------------------------------------------------

def _parse_dvc_remotes(dvc_dir: Path | None = None,
                       ) -> dict[str, dict[str, str]]:
    """Parse ``.dvc/config`` and return ``{remote_name: {key: value}}``.

    Handles the configparser quirk where section names like
    ``['remote "ligonresearch_s3"']`` may include surrounding single
    quotes.
    """
    if dvc_dir is None:
        dvc_dir = _COUNTRIES_DIR / ".dvc"

    cfg_path = dvc_dir / "config"
    if not cfg_path.exists():
        return {}

    cfg = configparser.ConfigParser()
    cfg.read(cfg_path)

    remotes: dict[str, dict[str, str]] = {}
    for section in cfg.sections():
        m = re.match(r"""'?remote\s+["'](.+?)["']'?""", section)
        if m:
            name = m.group(1)
            remotes[name] = dict(cfg.items(section))
    return remotes


# ---------------------------------------------------------------------------
# Credential probing
# ---------------------------------------------------------------------------

def _check_remote_access(remote_name: str, remote_cfg: dict[str, str],
                         dvc_dir: Path) -> str | None:
    """Determine access level for a single DVC remote.

    Returns ``"read"``, ``"write"``, or ``None``.

    For S3 remotes, read access means the reader credentials the library
    hands ``DVCFileSystem`` exist: :func:`config.s3_creds_path`
    (``~/.config/lsms_library/s3_creds``), which ``local_tools._build_dvcfs``
    passes as ``credentialpath``.  The in-tree ``<dvc_dir>/s3_creds`` named
    by the remote's own ``credentialpath`` is NOT read access: the reader
    never opens it, so counting it reported access on credentials no read
    would use (GH #1064, ruling 2026-12-21; the test gate dropped the same
    rung in #1031).

    Write access is reported only alongside read access, since ``"write"``
    also answers :func:`can_read`.  It is detected via:
    - ``LSMS_S3_WRITE_KEY`` env var (value is the AWS secret access key;
      paired with ``LSMS_S3_WRITE_KEY_ID`` for the access key id), or
    - ``AWS_ACCESS_KEY_ID`` / ``AWS_SECRET_ACCESS_KEY`` env vars
      (standard boto3 credentials), or
    - A ``s3_write_creds`` file at :func:`config.s3_write_creds_path`
      (``~/.config/lsms_library/s3_write_creds``), or the legacy
      in-tree ``<dvc_dir>/s3_write_creds`` fallback.  That in-tree rung,
      and its twin in :func:`_resolve_write_credentialpath`, is the
      acquisition exception to "``countries_root()`` is read-only at
      runtime": ``dvc add`` / ``dvc push`` run against the config tree, and
      only an acquisition writer reaches them (GH #1064, ruling 2026-12-21).

    Note: ``~/.aws/credentials`` is *not* checked for write access
    because there is no way to distinguish reader vs writer keys from
    the file alone (that depends on the IAM policy attached to the key).
    To grant write access, set ``LSMS_S3_WRITE_KEY`` explicitly.
    """
    url = remote_cfg.get("url", "")

    if url.startswith("s3://"):
        # The file DVCFileSystem is handed (local_tools._build_dvcfs), and
        # only that one: the in-tree <dvc_dir>/<credentialpath> is never read
        # (GH #1064).
        user_creds = config.s3_creds_path()
        if not (user_creds.exists() and user_creds.stat().st_size > 0):
            return None

        # Check for write credentials (several forms)
        if os.environ.get("LSMS_S3_WRITE_KEY"):
            return "write"
        if (os.environ.get("AWS_ACCESS_KEY_ID")
                and os.environ.get("AWS_SECRET_ACCESS_KEY")):
            return "write"
        # Prefer the user-writable location (mirrors s3_creds); fall back
        # to the legacy in-tree .dvc/s3_write_creds for editable installs
        # that predate the user-config layout -- kept as the acquisition
        # exception (GH #1064, ruling 2026-12-21).
        user_write = config.s3_write_creds_path()
        if user_write.exists() and user_write.stat().st_size > 0:
            return "write"
        write_creds = dvc_dir / "s3_write_creds"
        if write_creds.exists() and write_creds.stat().st_size > 0:
            return "write"
        return "read"

    if url.startswith("gdrive://"):
        cred_key = "gdrive_service_account_json_file_path"
        cred_path = remote_cfg.get(cred_key)
        if cred_path:
            cred_file = dvc_dir / cred_path
            if cred_file.exists() and cred_file.stat().st_size > 0:
                return "read"
        return None

    # Unknown remote type --- no opinion
    return None


# ---------------------------------------------------------------------------
# WB API key validation (session-cached)
# ---------------------------------------------------------------------------

_wb_key_validated: bool | None = None


def _validate_wb_api_key(api_key: str) -> bool:
    """Lightweight check that *api_key* is accepted by the WB.

    Performs a cheap catalog search and caches the result for the
    session so subsequent calls are free.
    """
    global _wb_key_validated
    if _wb_key_validated is not None:
        return _wb_key_validated

    import json
    import urllib.request

    url = "https://microdata.worldbank.org/index.php/api/catalog/search?ps=1"
    req = urllib.request.Request(url)
    req.add_header("X-API-KEY", api_key)
    req.add_header("Accept", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read())
        _wb_key_validated = data.get("result", {}).get("found", 0) > 0
    except (urllib.error.URLError, OSError, TimeoutError,
            json.JSONDecodeError):
        # network / HTTP / decode failure — treat as un-validated; programmer
        # bugs (TypeError, AttributeError) propagate.
        _wb_key_validated = False

    return _wb_key_validated


# ---------------------------------------------------------------------------
# GPG decryption helpers
# ---------------------------------------------------------------------------

def _derive_fernet_key(passphrase: str) -> bytes:
    """Derive the Fernet key for ``s3_reader_creds.enc`` from *passphrase*.

    Unsalted and deterministic ON PURPOSE.  This is not a KDF protecting a
    secret; it is the same cosmetic anti-grep obfuscation the GPG passphrase
    always was, in a form pure-Python ``cryptography`` can open.  The World
    Bank API key check remains the authoritative access gate (see ``CLAUDE.md``,
    "Three-Tier Credential Model"), and these are read-only cache credentials.

    Must stay byte-identical to ``scripts/reencrypt_s3_creds.py``; a test pins
    it, because a silent drift here bricks the unlock for every pip user at
    once and the symptom would be an unrelated-looking botocore error.
    """
    return base64.urlsafe_b64encode(hashlib.sha256(passphrase.encode()).digest())


def _fernet_decrypt(enc_file: Path, passphrase: str) -> str | None:
    """Decrypt the Fernet-encrypted credentials file.  ``None`` on failure.

    Pure Python -- no ``gpg`` binary.  This is the primary unlock path as of
    GH #741: ``python-gnupg`` wraps a binary that is absent by default on
    Windows and macOS, so a valid WB API key was necessary but not sufficient.
    """
    try:
        from cryptography.fernet import Fernet, InvalidToken
    except ImportError:
        logger.debug("cryptography not installed; cannot use the .enc path")
        return None
    try:
        return Fernet(_derive_fernet_key(passphrase)).decrypt(
            enc_file.read_bytes()).decode()
    except (InvalidToken, OSError, ValueError) as exc:
        logger.debug("Fernet decryption failed: %s", exc)
        return None


def _gpg_decrypt(gpg_file: Path, passphrase: str) -> str | None:
    """Decrypt a symmetric-GPG file, trying python-gnupg then ``gpg(1)``.

    Returns the decrypted text, or ``None`` on failure.
    """
    # Try the python-gnupg library first
    try:
        import gnupg
        g = gnupg.GPG()
        decrypted = g.decrypt(gpg_file.read_bytes(), passphrase=passphrase)
        if decrypted.ok:
            return str(decrypted)
    except ImportError:
        pass
    except (OSError, RuntimeError, ValueError) as exc:
        # python-gnupg wraps the gpg binary; runtime/IO/value errors are the
        # plausible failure modes.  Programmer bugs surface unchanged.
        logger.debug("python-gnupg decryption failed: %s", exc)

    # Subprocess fallback (works when only the gpg binary is installed)
    for extra_args in ([], ["--pinentry-mode", "loopback"]):
        try:
            result = subprocess.run(
                ["gpg", "--batch", "--yes", "--passphrase-fd", "0",
                 "--decrypt", str(gpg_file)] + extra_args,
                input=passphrase.encode(),
                capture_output=True,
                timeout=30,
            )
            if result.returncode == 0:
                return result.stdout.decode()
        except (OSError, subprocess.SubprocessError) as exc:
            # subprocess failure (binary missing, timeout, etc.); other
            # exceptions are programmer bugs and should propagate.
            logger.debug("gpg subprocess error: %s", exc)

    return None


def _reader_credentials_env() -> dict[str, str] | None:
    """Subprocess env pointing a ``dvc`` CLI READ at the user-config creds.

    ``.dvc/config`` pins ``credentialpath = s3_creds``, which the ``dvc`` CLI
    resolves *in-tree* (``countries_root()/.dvc/s3_creds``).  The library no
    longer writes that file (GH #1001: ``countries_root()`` is read-only at
    runtime), so a CLI read of the remote -- ``unpushed_blobs``'s
    ``dvc status --cloud`` -- is handed the user-config file instead.
    ``dvc_s3`` applies ``credentialpath`` with
    ``os.environ.setdefault("AWS_SHARED_CREDENTIALS_FILE", ...)``, so a
    variable already present in the child's environment wins.

    Returns ``None`` (inherit the environment unchanged) when the user has
    already exported ``AWS_SHARED_CREDENTIALS_FILE`` or has no user-config
    creds.  Deliberately NOT used for ``dvc push``: there the writer creds
    arrive through the very ``credentialpath`` this would pre-empt (see
    :func:`_s3_writer_credentialpath`).
    """
    if os.environ.get("AWS_SHARED_CREDENTIALS_FILE"):
        return None
    creds = config.s3_creds_path()
    if not (creds.exists() and creds.stat().st_size > 0):
        return None
    return {**os.environ, "AWS_SHARED_CREDENTIALS_FILE": str(creds)}


def _auto_unlock_s3(dvc_dir: Path | None = None) -> bool:
    """Decrypt ``s3_reader_creds.gpg`` using the obfuscated passphrase.

    Called automatically when a valid WB API key is present.  The API
    key validation is the real access gate; the obfuscated passphrase
    just keeps the value from being trivially discoverable via grep.

    Writes to :func:`config.s3_creds_path` only.  *dvc_dir* is READ (for
    the encrypted files) and never written: ``countries_root()`` is
    read-only at runtime (GH #1001).  The reader hands that path to
    ``DVCFileSystem`` itself (``local_tools._build_dvcfs``), so no in-tree
    ``.dvc/s3_creds`` copy is needed.

    Returns ``True`` if ``s3_creds`` was written (or already exists).
    """
    if dvc_dir is None:
        dvc_dir = _COUNTRIES_DIR / ".dvc"

    creds_file = config.s3_creds_path()
    creds_file.parent.mkdir(parents=True, exist_ok=True)
    if creds_file.exists() and creds_file.stat().st_size > 0:
        return True

    enc_file = dvc_dir / "s3_reader_creds.enc"
    gpg_file = dvc_dir / "s3_reader_creds.gpg"
    if not enc_file.exists() and not gpg_file.exists():
        return False

    passphrase = base64.b64decode(_S3_UNLOCK_PASSPHRASE).decode()

    # Pure-Python path first (GH #741): `cryptography` is a hard dependency,
    # whereas `python-gnupg` only wraps a `gpg` binary that Windows and macOS
    # do not ship.  The .gpg fallback is kept, not deprecated -- it still
    # serves wheels built before the .enc existed, and costs nothing here.
    decrypted = None
    if enc_file.exists():
        decrypted = _fernet_decrypt(enc_file, passphrase)
    if decrypted is None and gpg_file.exists():
        decrypted = _gpg_decrypt(gpg_file, passphrase)

    if decrypted is None:
        # warnings.warn, not logger.warning: the people this strands are new
        # users who have not configured logging, and the failure they would
        # otherwise see is `NoCredentialsError` from botocore three layers
        # down -- which sends them to inspect their AWS config and their WB
        # account, neither of which is the problem.
        warnings.warn(
            "LSMS_Library: your World Bank API key validated, but unlocking "
            "the S3 read cache failed.\n"
            "  Falling back to direct World Bank downloads -- slower, but "
            "functional; nothing is blocked.\n"
            f"  Tried: {enc_file.name} "
            f"({'present' if enc_file.exists() else 'MISSING'}, needs the "
            "`cryptography` package) and "
            f"{gpg_file.name} "
            f"({'present' if gpg_file.exists() else 'MISSING'}, needs the "
            "`gpg` binary).\n"
            "  If `cryptography` is missing, `pip install cryptography` "
            "restores the fast path.\n"
            "  See https://github.com/ligon/LSMS_Library/issues/741",
            RuntimeWarning,
            stacklevel=2,
        )
        return False

    try:
        creds_file.write_text(decrypted, encoding="utf-8")
    except OSError as exc:
        logger.warning("Could not write s3_creds: %s", exc)
        return False

    logger.info("Auto-unlocked S3 read credentials via WB API key.")
    return True


# ---------------------------------------------------------------------------
# Permissions (public API)
# ---------------------------------------------------------------------------

_cached_permissions: dict[str, str] | None = None


def permissions(path: str | Path | None = None) -> dict[str, str]:
    """Return ``{resource_name: access_level}`` for available resources.

    Resource names come from DVC remote names defined in
    ``.dvc/config`` (e.g. ``"ligonresearch_s3"``, ``"ligonresearch"``)
    plus ``"wb_api"`` for the World Bank Microdata Library.

    Access levels are ``"read"`` or ``"write"``.  Resources the user
    cannot reach are absent from the dict.

    Parameters
    ----------
    path : str or Path, optional
        Path to a specific data file.  Reserved for future per-file /
        per-LICENSE access checks.  Currently unused.

    Returns
    -------
    dict[str, str]
    """
    global _cached_permissions
    if _cached_permissions is not None:
        return dict(_cached_permissions)

    perms: dict[str, str] = {}
    dvc_dir = _COUNTRIES_DIR / ".dvc"

    # --- WB API key (and auto-unlock of S3 creds) -----------------------
    api_key = config.microdata_api_key()
    if api_key and _validate_wb_api_key(api_key):
        perms["wb_api"] = "read"
        # A valid WB key proves ToU acceptance, which is what the GPG
        # passphrase was gating.  Auto-decrypt S3 read creds so DVC
        # works without an interactive authenticate() call.
        _auto_unlock_s3(dvc_dir)

    # --- DVC remotes (checked *after* auto-unlock so freshly written
    #     creds are visible) ----------------------------------------------
    remotes = _parse_dvc_remotes(dvc_dir)
    for name, remote_cfg in remotes.items():
        level = _check_remote_access(name, remote_cfg, dvc_dir)
        if level is not None:
            perms[name] = level

    _cached_permissions = perms
    return dict(perms)


def can_read(resource: str, path: str | Path | None = None) -> bool:
    """Check whether *resource* is readable in the current session."""
    return permissions(path).get(resource) in ("read", "write")


def can_write(resource: str, path: str | Path | None = None) -> bool:
    """Check whether *resource* is writable in the current session."""
    return permissions(path).get(resource) == "write"


def reset_permissions_cache() -> None:
    """Clear cached permissions (e.g. after new credentials are written)."""
    global _cached_permissions, _wb_key_validated
    _cached_permissions = None
    _wb_key_validated = None


# ---------------------------------------------------------------------------
# World Bank NADA download helpers
# ---------------------------------------------------------------------------

def _read_source_url(country: str, wave: str) -> str | None:
    """Read the primary URL, excluding secondary metadata and notes (#1115).

    Reuse the same body/explicit-CATALOG_URL rule as the provenance accessor;
    a note containing a catalog link is not an acquisition instruction.
    """
    return read_provenance(_COUNTRIES_DIR, country, wave).url


def _extract_catalog_id(url: str) -> str | None:
    m = re.search(r'/catalog/(\d+)', url)
    return m.group(1) if m else None


def _get_catalog_idno(catalog_url: str) -> str | None:
    """Scrape the NADA string idno from the catalog HTML page."""
    import urllib.request

    try:
        req = urllib.request.Request(catalog_url)
        req.add_header("User-Agent", "lsms_library")
        with urllib.request.urlopen(req, timeout=30) as resp:
            html = resp.read().decode("utf-8", errors="replace")
        m = re.search(r'data-idno="([^"]+)"', html)
        return m.group(1) if m else None
    except (urllib.error.URLError, OSError, TimeoutError):
        # network / HTTP / timeout — caller treats None as "scrape failed".
        return None


class _StataLookupMiss:
    """Why the resources lookup found no Stata zip (GH #2110).  Always falsy.

    ``outcome`` is one of ``empty`` (a successful search listing no Stata
    zip, the only outcome that says anything about the archive), ``denied``
    (HTTP 401/403, or a 400 whose JSON ``errors`` field says access is
    denied), ``http`` (any other HTTP status, an unrecognised 400 included),
    ``transport`` (no HTTP answer: DNS, connection, timeout) or ``malformed``
    (an answer that is not the resources JSON).  ``status`` is the HTTP
    status where there was one.  It carries no URL, header or body.
    """
    __slots__ = ("outcome", "status")

    def __init__(self, outcome: str, status: int | None = None):
        self.outcome, self.status = outcome, status

    def __bool__(self):
        return False

    def __repr__(self):
        return f"_StataLookupMiss({self.outcome!r}, {self.status!r})"


_DENIAL_TEXT = re.compile(r"\bden(?:y|ied|ial)\b|not\s+authori[sz]ed|forbidden|"
                          r"no\s+(?:access|permission)", re.IGNORECASE)


def _denied_in(body: bytes) -> bool:
    """True when a 400 body is JSON whose ``errors`` field states a denial."""
    try:
        data = json.loads(body[:65536])
    except (ValueError, UnicodeDecodeError):
        return False
    errors = data.get("errors") if isinstance(data, dict) else None
    return bool(errors) and bool(_DENIAL_TEXT.search(json.dumps(errors)))


def _find_stata_zip_url(api_base: str, idno: str,
                        api_key: str) -> tuple[str, str] | _StataLookupMiss:
    """Find the Stata zip download URL from the NADA resources API.

    Returns ``(download_url, filename)``, or a falsy :class:`_StataLookupMiss`
    saying why there is none (GH #2110: a denied or failed request used to
    return ``None`` like a successful empty search, and the caller reported
    every one of them as a missing Stata archive).
    """
    import urllib.request

    url = f"{api_base}/api/resources/{idno}"
    req = urllib.request.Request(url)
    req.add_header("X-API-KEY", api_key)
    req.add_header("Accept", "application/json")

    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as e:
        status = e.code
        if status in (401, 403):
            return _StataLookupMiss("denied", status)
        if status == 400:
            try:
                body = e.read(65536)
            except Exception:
                body = b""
            if _denied_in(body or b""):
                return _StataLookupMiss("denied", status)
        return _StataLookupMiss("http", status)
    except (urllib.error.URLError, OSError, TimeoutError) as e:
        logger.debug("NADA resources API transport error for %s: %s",
                     idno, type(e).__name__)
        return _StataLookupMiss("transport")
    try:
        data = json.loads(raw)
    except ValueError as e:
        # json.JSONDecodeError and UnicodeDecodeError are ValueErrors.
        logger.debug("NADA resources API answer for %s is not JSON: %s",
                     idno, type(e).__name__)
        return _StataLookupMiss("malformed")

    resources = data.get("resources") if isinstance(data, dict) else None
    if not isinstance(resources, list):
        return _StataLookupMiss("malformed")
    for r in resources:
        if not isinstance(r, dict):
            return _StataLookupMiss("malformed")
        filename = (r.get("filename") or "").lower()
        title = (r.get("title") or "").lower()
        if ("stata" in filename or "stata" in title) and filename.endswith(".zip"):
            download_url = r.get("_links", {}).get("download")
            if not download_url:
                rid = r.get("resource_id") or r.get("id")
                sid = r.get("survey_id", "")
                download_url = (f"{api_base}/catalog/{sid}"
                                f"/download/{rid}/{r.get('filename', '')}")
            return download_url, r.get("filename", f"{idno}.zip")
    return _StataLookupMiss("empty", 200)


def _report_stata_lookup_miss(miss, catalog_id: str, idno: str,
                              source_url: str) -> None:
    """Warn about a lookup that found no Stata zip, by its cause (GH #2110).

    Only a successful search listing no Stata zip says the archive is
    missing.  The other causes name the catalog id, the HTTP status and the
    cause only: no key, header, signed URL or response body.  ``None`` is the
    pre-#2110 contract (and what a test double returns): read as ``empty``.
    """
    outcome = getattr(miss, "outcome", "empty")
    if outcome == "empty":
        logger.warning("No Stata zip found for %s (%s)", idno, source_url)
        return
    status = getattr(miss, "status", None)
    cause = {
        "denied": "the World Bank denied access to the study's resource list",
        "http": "the resources request failed",
        "transport": "the resources request got no HTTP answer",
        "malformed": "the resources answer was not the expected JSON",
    }.get(outcome, "the resources lookup failed")
    logger.warning(
        "World Bank resources lookup for catalog %s (%s): %s (%s%s). This "
        "says nothing about whether a Stata archive exists; nothing was "
        "downloaded.", catalog_id, idno, cause, outcome,
        f", HTTP {status}" if status is not None else "")


def _documentation_html(html: str, catalog_id: str) -> list[dict]:
    """Recognize NADA resource attributes, not arbitrary page links."""
    from html.parser import HTMLParser

    class Resources(HTMLParser):
        def __init__(self):
            super().__init__()
            self.recognized = False
            self.items = {}
            self.titles = {}
            self.title_id = None
            self.resource_depth = 0

        def handle_starttag(self, tag, attrs):
            a = dict(attrs)
            if tag == 'div':
                if self.resource_depth:
                    self.resource_depth += 1
                elif 'resources' in (a.get('class') or '').split():
                    self.recognized = True
                    self.resource_depth = 1
            if tag == 'span' and self.resource_depth and 'resource-info' in (a.get('class') or '').split():
                self.title_id = a.get('id')
                if not re.fullmatch(r'\d+', self.title_id or ''):
                    raise ValueError('Malformed catalog resource identity')
                self.titles[self.title_id] = ''
            if tag != 'a' or 'download' not in (a.get('class') or '').split():
                return
            href = a.get('href') or ''
            match = re.search(r'/catalog/' + re.escape(catalog_id) + r'/download/(\d+)(?:/|$)', href)
            ddi = href.rstrip('/').endswith(f'/catalog/{catalog_id}/pdf-documentation')
            if not match and not ddi:
                if self.resource_depth:
                    raise ValueError('Malformed catalog resource download link')
                return
            rid = match.group(1) if match else 'ddi'
            row = dict(resource_id=rid, filename=a.get('data-filename'),
                       title=self.titles.get(rid, '').strip() or a.get('title'), type=a.get('data-dctype'),
                       download_url=href, generated_ddi=ddi)
            old = self.items.get(rid)
            if old and any(old[k] != row[k] for k in ('filename', 'type', 'download_url')):
                raise ValueError(f'Conflicting catalog resource {rid}')
            self.items[rid] = row

        def handle_data(self, data):
            if self.title_id is not None:
                self.titles[self.title_id] += data

        def handle_endtag(self, tag):
            if tag == 'span':
                self.title_id = None
            if tag == 'div' and self.resource_depth:
                self.resource_depth -= 1

    parser = Resources()
    parser.feed(html)
    if not parser.recognized:
        raise ValueError('Unrecognized Related Materials resource layout')
    if parser.resource_depth or not set(parser.titles) <= set(parser.items):
        raise ValueError('Incomplete Related Materials resource blocks')
    if any(not row['generated_ddi'] and not re.search(r'\b(?:doc|data)/', str(row.get('type') or ''), re.I)
           for row in parser.items.values()):
        raise ValueError('Unrecognized Related Materials resource type')
    return list(parser.items.values())


def _documentation_resources(catalog_id: str, api_key: str | None) -> tuple[list[dict], dict]:
    """A failed lookup is never a successful empty inventory."""
    import urllib.request
    base = 'https://microdata.worldbank.org/index.php'
    catalog = f'{base}/catalog/{catalog_id}'
    attempts = []
    idno = _get_catalog_idno(catalog)
    if idno:
        url = f'{base}/api/resources/{idno}'
        try:
            req = urllib.request.Request(url, headers={'Accept': 'application/json'})
            if api_key:
                req.add_header('X-API-KEY', api_key)
            with urllib.request.urlopen(req, timeout=30) as response:
                data = json.load(response)
            if not isinstance(data, dict) or not isinstance(data.get('resources'), list):
                raise ValueError('Unrecognized resources API schema')
            rows = []
            for r in data['resources']:
                if not isinstance(r, dict) or not isinstance(r.get('_links', {}), dict):
                    raise ValueError('Unrecognized resources API record')
                download = r.get('_links', {}).get('download')
                if download is not None and not isinstance(download, str):
                    raise ValueError('Unrecognized resources API download link')
                kind = r.get('type') or r.get('dc_type')
                if not isinstance(kind, str) or not re.search(r'\b(?:doc|data)/', kind, re.I):
                    raise ValueError('Resources API record has no recognized type')
                rid = r.get('resource_id') or r.get('id')
                rows.append(dict(resource_id=str(rid) if rid is not None else None,
                                 filename=r.get('filename'), title=r.get('title'),
                                 type=kind, language=r.get('language'),
                                 download_url=download or (
                                     f'{catalog}/download/{rid}' if rid is not None else None)))
            return rows, dict(status='listed', url=url, attempts=attempts)
        except (urllib.error.URLError, OSError, TimeoutError, ValueError) as exc:
            attempts.append(dict(url=url, error=f'{type(exc).__name__}: {exc}'))
    else:
        attempts.append(dict(url=catalog, error='Could not resolve IDNO'))
    url = catalog + '/related-materials'
    try:
        with urllib.request.urlopen(urllib.request.Request(url), timeout=30) as response:
            html = response.read().decode('utf-8')
        return _documentation_html(html, catalog_id), dict(status='listed', url=url, attempts=attempts)
    except (urllib.error.URLError, OSError, TimeoutError, ValueError) as exc:
        attempts.append(dict(url=url, error=f'{type(exc).__name__}: {exc}'))
        return [], dict(status='discovery_failed', url=url, attempts=attempts)


def _write_documentation_receipt(path: Path, report: dict) -> None:
    """Git-managed atomic receipt; never follow a receipt/parent symlink."""
    for p in [path, *path.parents]:
        if p.is_symlink():
            raise OSError(f'Symbolic-link documentation path: {p}')
        if p == _COUNTRIES_DIR:
            break
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                         prefix='.lsms-documents-', delete=False) as dst:
            temporary = Path(dst.name)
            json.dump(report, dst, indent=2, ensure_ascii=False)
            dst.write('\n')
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _document_holding(receipt: dict, catalog_id: str | None = None) -> dict:
    """Reject unknown receipt schemas without replacing their evidence."""
    if (not isinstance(receipt, dict) or not isinstance(receipt.get('held'), dict)
            or (catalog_id is not None and receipt.get('catalog_id') != catalog_id)):
        raise ValueError('Unrecognized existing documentation receipt')
    for rid, row in receipt['held'].items():
        if (not isinstance(rid, str) or not isinstance(row, dict)
                or not isinstance(row.get('path'), str)
                or Path(row['path']).name != row['path']
                or not re.fullmatch(r'[0-9a-f]{64}', str(row.get('sha256', '')))):
            raise ValueError('Unrecognized document holding identity')
    return receipt['held']


@_acquisition
def fetch_documentation(country: str, wave: str, catalog_id: str, *,
                        push: bool = True, remote: str | None = None) -> dict:
    """Acquire catalog documents separately from the raw held release.

    Returns and atomically persists DOCUMENTS-{catalog_id}.json. Expected
    retrieval/IO conflicts are explicit incomplete results. Held identities
    never certify current remote contents. push=False is local-only and does
    not invoke DVC. Ordinary readers and raw acquisition receipts are unchanged.
    """
    import urllib.request
    for label, value in [('country', country), ('wave', wave)]:
        if not isinstance(value, str) or not value or Path(value).name != value or value in ('.', '..') or '\\' in value:
            raise ValueError(f'Invalid {label}: {value!r}')
    match = re.fullmatch(r'(?:https://microdata\.worldbank\.org/(?:index\.php/)?catalog/)?(\d+)/?', str(catalog_id))
    if match is None:
        raise ValueError(f'Invalid catalog id: {catalog_id!r}')
    cid = match.group(1)
    directory = _COUNTRIES_DIR / country / wave / 'Documentation'
    receipt = directory / f'DOCUMENTS-{cid}.json'
    report = dict(catalog_id=cid, catalog_url=f'https://microdata.worldbank.org/catalog/{cid}',
                  status='incomplete', discovery={}, resources=[], held={},
                  freshness='Held identities do not certify current remote contents.')
    receipt_valid = not receipt.exists()
    try:
        for p in [directory, *directory.parents]:
            if p.is_symlink():
                raise OSError(f'Symbolic-link documentation ancestor: {p}')
            if p == _COUNTRIES_DIR:
                break
        directory.mkdir(parents=True, exist_ok=True)
        if receipt.is_symlink():
            raise OSError(f'Symbolic-link documentation receipt: {receipt}')
        prior = _document_holding(json.loads(receipt.read_text(encoding='utf-8')), cid) if receipt.exists() else {}
        receipt_valid = True
        report['held'] = prior.copy()
        other_owners = {}
        for other in directory.glob('DOCUMENTS-*.json'):
            if other == receipt:
                continue
            if other.is_symlink():
                raise ValueError(f'Symbolic-link catalog receipt: {other}')
            old = json.loads(other.read_text(encoding='utf-8'))
            for row in _document_holding(old).values():
                other_owners.setdefault(row['path'].casefold(), set()).add(row['sha256'])
        items, report['discovery'] = _documentation_resources(cid, config.microdata_api_key())
        if report['discovery']['status'] == 'discovery_failed':
            report['status'] = 'discovery_failed'
        else:
            names = set()
            with tempfile.TemporaryDirectory(prefix='lsms-documents-') as temporary:
                plan = []
                for resource in items:
                    row = dict(resource, status='listed')
                    report['resources'].append(row)
                    if not (row.get('generated_ddi') or re.search(r'\bdoc/', str(row.get('type') or ''), re.I)):
                        row['status'] = 'not_selected'
                        continue
                    name, rid = row.get('filename'), row.get('resource_id')
                    if (not isinstance(name, str) or not name or Path(name).name != name or '\\' in name
                            or name.startswith('.') or name.casefold().endswith('.dvc')
                            or name.casefold() in ('source', 'source.org', 'license', 'license.org')
                            or name.casefold().startswith('documents-')
                            or not isinstance(rid, str) or not re.fullmatch(r'\d+|ddi', rid)):
                        raise ValueError(f'Unsafe document identity/filename: {rid!r}/{name!r}')
                    dest = directory / name
                    if name.casefold() in names or any(p.name.casefold() == name.casefold() and p.name != name for p in directory.iterdir()):
                        raise ValueError(f'Colliding document filename: {name}')
                    names.add(name.casefold())
                    if dest.is_symlink() or dest.with_name(dest.name + '.dvc').is_symlink():
                        raise ValueError(f'Symbolic-link document/sidecar: {name}')
                    url = urljoin(report['catalog_url'] + '/', row.get('download_url') or '')
                    if not row.get('download_url') or urlparse(url).scheme not in ('http', 'https'):
                        raise ValueError(f'Invalid document URL: {name}')
                    row.update(path=name, download_url=url)
                    staged = Path(temporary) / str(len(report['resources']))
                    try:
                        with urllib.request.urlopen(urllib.request.Request(url), timeout=300) as response, staged.open('wb') as dst:
                            if 'text/html' in (response.headers.get('Content-Type', '') if getattr(response, 'headers', None) else ''):
                                raise OSError('Document response is HTML')
                            shutil.copyfileobj(response, dst)
                        content = staged.read_bytes()
                        if not content:
                            raise OSError('Empty document response')
                    except (urllib.error.URLError, OSError, TimeoutError) as exc:
                        row.update(status='download_failed', error=f'{type(exc).__name__}: {exc}')
                        continue
                    row.update(bytes=len(content), sha256=hashlib.sha256(content).hexdigest(), md5=hashlib.md5(content).hexdigest())
                    if any(h != row['sha256'] for h in other_owners.get(name.casefold(), ())):
                        raise ValueError(f'Document belongs to another catalog: {name}')
                    old = report['held'].get(rid, {})
                    same = dest.is_file() and dest.read_bytes() == content
                    if dest.exists() and not same and (old.get('path') != name or hashlib.sha256(dest.read_bytes()).hexdigest() != old.get('sha256')):
                        raise ValueError(f'Unowned or changed held document: {name}')
                    sidecar = dest.with_name(dest.name + '.dvc')
                    if sidecar.exists():
                        # Even an attributed receipt cannot authorize replacing
                        # an unrelated edited pointer. Prove old OR new bytes.
                        from io import BytesIO
                        import yaml
                        from dvc_data.hashfile.hash import fobj_md5
                        declaration = yaml.safe_load(sidecar.read_text(encoding='utf-8'))
                        outs = declaration.get('outs') if isinstance(declaration, dict) else None
                        if (not isinstance(outs, list) or len(outs) != 1
                                or not isinstance(outs[0], dict) or 'md5' not in outs[0]
                                or outs[0].get('path') != name):
                            raise ValueError(f'Unrecognized document sidecar: {name}')
                        convention = outs[0].get('hash')
                        if convention not in (None, 'md5', 'md5-dos2unix'):
                            raise ValueError(f'Unknown document sidecar hash convention: {name}')
                        algorithm = 'md5' if convention == 'md5' else 'md5-dos2unix'
                        declared = outs[0]['md5']
                        if not isinstance(declared, str) or not re.fullmatch(r'[0-9a-fA-F]{32}', declared):
                            raise ValueError(f'Invalid document sidecar checksum: {name}')
                        with staged.open('rb') as src:
                            proven = {fobj_md5(src, name=algorithm)}
                        if old.get('path') == name:
                            prior_md5 = old.get('md5')
                            if algorithm == 'md5' and isinstance(prior_md5, str) and re.fullmatch(r'[0-9a-fA-F]{32}', prior_md5):
                                proven.add(prior_md5.lower())  # receipt records raw bytes
                            if dest.is_file():
                                prior_bytes = dest.read_bytes()
                                if hashlib.sha256(prior_bytes).hexdigest() == old.get('sha256'):
                                    proven.add(fobj_md5(BytesIO(prior_bytes), name=algorithm))
                        if declared.lower() not in proven:
                            raise ValueError(f'Unowned or changed document sidecar: {name}')
                    plan.append((staged, dest, row, same))
                # Validate the entire successful membership before placement.
                for staged, dest, row, same in plan:
                    if not same:
                        handle = None
                        try:
                            with tempfile.NamedTemporaryFile(dir=directory, prefix='.lsms-document-', delete=False) as dst:
                                handle = Path(dst.name)
                            shutil.copyfile(staged, handle)
                            os.replace(handle, dest)
                        finally:
                            if handle is not None:
                                handle.unlink(missing_ok=True)
                    row['status'] = 'local-only'
                paths = [dest for _, dest, _, _ in plan]
                confirmed = set()
                if push and paths:
                    try:
                        pushed = push_to_cache_batch([p.relative_to(_COUNTRIES_DIR) for p in paths], remote=remote)
                        confirmed = {(_COUNTRIES_DIR / Path(p)).resolve() for p in pushed}
                        if len(pushed) != len(confirmed) or not confirmed <= set(paths):
                            confirmed = set()
                    except (OSError, subprocess.SubprocessError) as exc:
                        report['push_error'] = f'{type(exc).__name__}: {exc}'
                    for _, dest, row, _ in plan:
                        row['status'] = 'pushed' if dest in confirmed else 'push_failed'
                for _, _, row, _ in plan:
                    if row['status'] in ('pushed', 'local-only'):
                        report['held'][row['resource_id']] = dict(row)
                selected = [r for r in report['resources'] if r['status'] != 'not_selected']
                report['status'] = ('not_listed' if not selected else 'complete'
                                    if all(r['status'] in ('pushed', 'local-only') for r in selected) else 'incomplete')
    except (OSError, ValueError) as exc:
        report.update(status='incomplete', error=f'{type(exc).__name__}: {exc}')
        if isinstance(exc, ValueError) and report['resources'] and report['resources'][-1]['status'] == 'listed':
            report['resources'][-1]['status'] = 'placement_conflict'
    try:
        if not receipt_valid:
            raise OSError('Existing documentation receipt could not be validated; preserved unchanged')
        _write_documentation_receipt(receipt, report)
    except OSError as exc:
        report.update(status='incomplete', receipt_error=f'{type(exc).__name__}: {exc}')
    if report['status'] not in ('complete', 'not_listed'):
        logger.warning('%s/%s catalog%s: incomplete documentation (%s); see %s', country, wave, cid, report['status'], receipt)
    return report


def _download_and_extract(download_url: str, zip_filename: str,
                          target_file: str, dest_path: Path,
                          api_key: str) -> bool:
    """Download a zip from the WB and extract a specific file.

    Parameters
    ----------
    download_url : str
        URL to download the Stata zip.
    zip_filename : str
        Name of the zip file (for logging).
    target_file : str
        The .dta/.csv filename to extract (basename, case-insensitive).
    dest_path : Path
        Where to write the extracted file.
    api_key : str
        NADA API key for authentication.

    Returns
    -------
    bool
        True if the file was extracted successfully.
    """
    import urllib.request

    req = urllib.request.Request(download_url)
    req.add_header("X-API-KEY", api_key)

    target_lower = target_file.lower()

    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as tmp:
        tmp_path = tmp.name

    try:
        logger.info("Downloading %s ...", zip_filename)
        with urllib.request.urlopen(req, timeout=300) as resp:
            with open(tmp_path, "wb") as f:
                while True:
                    chunk = resp.read(65536)
                    if not chunk:
                        break
                    f.write(chunk)

        with zipfile.ZipFile(tmp_path) as zf:
            for name in zf.namelist():
                if Path(name).name.lower() == target_lower:
                    dest_path.parent.mkdir(parents=True, exist_ok=True)
                    with zf.open(name) as src, open(dest_path, "wb") as dst:
                        while True:
                            chunk = src.read(65536)
                            if not chunk:
                                break
                            dst.write(chunk)
                    logger.info("Extracted %s -> %s", name, dest_path)
                    return True

        logger.warning("File %s not found in %s", target_file, zip_filename)
        return False
    except (urllib.error.URLError, OSError, TimeoutError,
            zipfile.BadZipFile) as e:
        # network / HTTP / disk / corrupt-zip; programmer bugs propagate.
        logger.error("Download/extract failed: %s", e)
        return False
    finally:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass


def _extract_all_from_zip(download_url: str, zip_filename: str,
                          dest_dir: Path, api_key: str,
                          report: dict | None = None, *,
                          refresh_only: bool = False) -> list[Path]:
    """Stage a whole release, compare it, then place its data files (GH #1149).

    An existing sidecar's unique, case-insensitive basename fixes the member's
    destination, including nested layouts. New members keep their zip-relative
    paths. Ambiguous or escaping destinations raise before any placement.
    *dest_dir* is the whole scope: only sidecars beneath it are matched, and
    nothing is placed outside it. ``add_wave`` / ``populate_and_push`` pass
    ``Data/<subdir>/`` under ``subdir=`` (GH #1276), so a second catalog entry
    whose member names equal files another entry holds elsewhere in ``Data/``
    neither overwrites them nor makes their sidecars ambiguous.

    Return the files written. ``report['members']`` also includes existing
    files verified byte-identical to the staged member; those need no write.
    A differing raw file WITHOUT a matching sidecar stays ``skipped`` and
    cannot certify a held release. ``revised`` compares staged content with
    the declared sidecar checksum, using DVC's raw/legacy hashing convention.
    ``leftovers`` names old sidecars absent from the resolved release; nothing
    retires them. Recoverable download/IO errors retain partial results and
    set ``error``, so the existing provenance gate refuses a complete release.

    With *refresh_only* (GH #1276, red team r2) a member is placed only when
    it matches a held sidecar under *dest_dir*; every other data member is
    named in ``report['not_placed']`` and neither staged nor placed.  That is
    how a subdirectory holding PART of an entry is refreshed without
    importing the rest: Malawi's ``2016-17/Data/Panel/`` holds the 99 files of
    3819's 2016 round, and 3819's zip ships 396.  A not-placed member is not
    shipped, so it cannot turn a held sidecar into a non-leftover.
    """
    # The report is the existing acquisition receipt, not a second provenance
    # pipeline (ledger 1149-staged-reacquisition sections2/4).
    report = report if report is not None else {}
    report.update(skipped=[], error=None, members=[], revised=[], leftovers=[],
                  not_placed=[])
    import urllib.request
    import yaml
    from dvc_data.hashfile.hash import fobj_md5

    extracted: list[Path] = []
    try:
        with tempfile.TemporaryDirectory(prefix="lsms-acquire-") as tmp:
            staging = Path(tmp)
            archive = staging / "release.zip"
            logger.info("Downloading %s (full zip) ...", zip_filename)
            req = urllib.request.Request(download_url)
            req.add_header("X-API-KEY", api_key)
            with urllib.request.urlopen(req, timeout=600) as resp:
                with open(archive, "wb") as dst:
                    shutil.copyfileobj(resp, dst)

            data_suffixes = (".dta", ".csv", ".sav", ".dta.gz")
            sidecars: dict[str, list[Path]] = {}
            for sidecar in sorted(dest_dir.rglob("*.dvc")):
                basename = sidecar.name.removesuffix(".dvc")
                if basename.lower().endswith(data_suffixes):
                    sidecars.setdefault(basename.casefold(), []).append(sidecar)

            root = dest_dir.resolve()
            plan = []
            destinations: dict[str, str] = {}
            with zipfile.ZipFile(archive) as zf:
                for member in zf.infolist():
                    if member.is_dir() or not member.filename.lower().endswith(data_suffixes):
                        continue
                    relative = PurePosixPath(member.filename.replace("\\", "/"))
                    if (relative.is_absolute() or ".." in relative.parts
                            or re.match(r"^[A-Za-z]:", relative.parts[0])
                            or stat.S_ISLNK(member.external_attr >> 16)):
                        raise ValueError(f"Unsafe archive member: {member.filename}")
                    matches = sidecars.get(relative.name.casefold(), [])
                    if len(matches) > 1:
                        raise ValueError(
                            f"Ambiguous sidecars for {member.filename}: "
                            + ", ".join(str(p.relative_to(dest_dir)) for p in matches))
                    sidecar = matches[0] if matches else None
                    if refresh_only and sidecar is None:
                        # Outside the held subset: reported, never placed.
                        report["not_placed"].append(member.filename)
                        continue
                    dest = (sidecar.with_suffix("") if sidecar is not None
                            else dest_dir.joinpath(*relative.parts))
                    if (not dest.resolve().is_relative_to(root)
                            or (sidecar is not None
                                and not sidecar.resolve().is_relative_to(root))):
                        raise ValueError(f"Destination escapes Data/: {dest}")
                    key = str(dest.resolve()).casefold()
                    if key in destinations:
                        raise ValueError(
                            f"Archive members {destinations[key]} and "
                            f"{member.filename} resolve to the same destination: {dest}")
                    if any(key.startswith(prior + os.sep)
                           or prior.startswith(key + os.sep)
                           for prior in destinations):
                        raise ValueError(f"Overlapping archive destinations: {dest}")
                    if dest.exists() and not dest.is_file():
                        raise ValueError(f"Destination is not a file: {dest}")
                    for parent in dest.parents:
                        if parent == dest_dir:
                            break
                        if parent.exists() and not parent.is_dir():
                            raise ValueError(f"Destination parent is not a directory: {parent}")
                    destinations[key] = member.filename
                    staged = staging / f"member-{len(plan)}"
                    with zf.open(member) as src, open(staged, "wb") as dst:
                        shutil.copyfileobj(src, dst)
                    identical = (dest.exists()
                                 and filecmp.cmp(staged, dest, shallow=False))
                    if sidecar is not None:
                        declared = yaml.safe_load(sidecar.read_text(encoding="utf-8"))
                        outs = declared.get("outs") if isinstance(declared, dict) else None
                        if (not isinstance(outs, list) or len(outs) != 1
                                or not isinstance(outs[0], dict)
                                or not re.fullmatch(r"[0-9a-fA-F]{32}",
                                                    str(outs[0].get("md5", "")))
                                or outs[0].get("hash", "md5-dos2unix")
                                not in ("md5", "md5-dos2unix")):
                            raise ValueError(f"Cannot compare sidecar checksum: {sidecar}")
                        # DVC3 explicit md5 is raw bytes; absent hash means the
                        # DVC2 text-aware algorithm. Reuse its implementation.
                        algorithm = outs[0].get("hash", "md5-dos2unix")
                        with staged.open("rb") as src:
                            staged_md5 = fobj_md5(src, name=algorithm)
                        if staged_md5 != outs[0]["md5"].lower():
                            report["revised"].append({
                                "path": dest, "sidecar": sidecar,
                                "algorithm": algorithm,
                                "declared_md5": outs[0]["md5"],
                                "staged_md5": staged_md5})
                    plan.append((staged, dest, sidecar, identical))

            shipped = {str(dest.resolve()).casefold() for _, dest, _, _ in plan}
            report["leftovers"] = sorted(
                p for group in sidecars.values() for p in group
                if str(p.with_suffix("").resolve()).casefold() not in shipped)
            for revised in report["revised"]:
                logger.warning("Revised release member: %s (%s %s -> %s)",
                               revised["path"], revised["algorithm"],
                               revised["declared_md5"], revised["staged_md5"])
            for leftover in report["leftovers"]:
                logger.warning("Release does not ship sidecar: %s", leftover)

            # No Data/ write has happened before this point. Atomic per-file
            # replacement avoids modifying a DVC hardlink/blob through a raw
            # workspace copy. This is staging, not whole-release rollback.
            for staged, dest, sidecar, identical in plan:
                if identical:
                    report["members"].append(dest)
                    continue
                if dest.exists() and sidecar is None:
                    report["skipped"].append(dest)
                    continue
                dest.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(dir=dest.parent,
                                                 prefix=".lsms-acquire-",
                                                 delete=False) as dst:
                    temporary = Path(dst.name)
                try:
                    shutil.copyfile(staged, temporary)
                    os.replace(temporary, dest)
                finally:
                    temporary.unlink(missing_ok=True)
                extracted.append(dest)
                report["members"].append(dest)
                logger.info("  Extracted %s", dest.relative_to(dest_dir))
        return extracted
    except (urllib.error.URLError, OSError, TimeoutError,
            zipfile.BadZipFile) as e:
        # network / HTTP / disk / corrupt-zip; programmer bugs propagate.
        logger.error("Full zip download/extract failed: %s", e)
        report["error"] = f"{type(e).__name__}: {e}"
        return extracted


class _AcquiredRelease(NamedTuple):
    """What one acquisition download put on disk (GH #1128)."""
    catalog_id: str
    idno: str
    extracted: tuple[Path, ...]     # files written
    skipped: tuple[Path, ...]       # differing untracked files, NOT verified
    error: str | None               # the download / extraction failed
    members: tuple[Path, ...] = ()  # written OR verified byte-identical
    subdir: str | None = None       # Data/<subdir>/ it was confined to (GH #1276)
    refresh_only: bool = False      # placed only members matching held sidecars
    not_placed: tuple[str, ...] = ()  # release members outside the held subset


def _acquired_data_files(country: str, wave: str,
                         subdir: str | None = None) -> list[Path]:
    """Actual release membership, including verified identical nested files.

    Confined to ``Data/<subdir>/`` under ``subdir=`` (GH #1276): the members
    an extraction records never leave its directory, and the fallback scan
    below covers only that subtree.
    """
    acq = _ACQUIRED_RELEASES.get(_receipt_key(country, wave, subdir))
    if acq is not None:
        return sorted(acq.members)
    # Retain the local push-only behavior when no WB acquisition occurred.
    data_dir = _acquisition_data_dir(country, wave, subdir)
    return sorted(f for f in data_dir.rglob("*")
                  if f.is_file() and f.name.lower().endswith(
                      (".dta", ".csv", ".sav", ".dta.gz")))


# ``(country, wave)`` -> the release the last acquisition download for that
# wave extracted.  Set by ``get_data_file(..., populate_cache=True)`` -- the
# only place that knows which idno it fetched and whether every file landed --
# and consumed by ``_record_acquired_release``.
# The key is ``_receipt_key``: ``(country, wave)``, plus the subdirectory
# under ``subdir=`` (GH #1276).
_ACQUIRED_RELEASES: dict[tuple[str, ...], _AcquiredRelease] = {}


# ---------------------------------------------------------------------------
# Push to cache
# ---------------------------------------------------------------------------

def _check_write_access(remote: str | None = None) -> bool:
    """Verify write access to at least one DVC remote.

    Returns ``True`` if credentials are available, ``False`` otherwise
    (with an error logged).
    """
    perms = permissions()
    if remote:
        if perms.get(remote) != "write":
            logger.error("No write access to remote %r (have: %s)",
                         remote, perms.get(remote))
            return False
    else:
        writable = [r for r, lvl in perms.items()
                    if r != "wb_api" and lvl == "write"]
        if not writable:
            logger.error("No writable DVC remotes. Set LSMS_S3_WRITE_KEY "
                         "or provide write credentials.")
            return False
    return True


def _default_remote(dvc_dir: Path) -> str | None:
    """Return the ``core.remote`` configured in ``.dvc/config``, or None."""
    cfg = configparser.ConfigParser()
    cfg.read(dvc_dir / "config")
    if cfg.has_option("core", "remote"):
        return cfg.get("core", "remote")
    return None


def _resolve_write_credentialpath(dvc_dir: Path) -> tuple[Path | None, bool]:
    """Resolve a credentials file usable for *writing* to S3.

    Mirrors the write-credential precedence documented on
    :func:`_check_remote_access`:

    1. ``s3_write_creds`` at :func:`config.s3_write_creds_path`
       (``~/.config/lsms_library/s3_write_creds``), then the legacy
       in-tree ``<dvc_dir>/s3_write_creds`` (the acquisition exception to a
       read-only config tree, kept by ruling on GH #1064, 2026-12-21);
    2. env vars — ``LSMS_S3_WRITE_KEY_ID`` / ``LSMS_S3_WRITE_KEY`` (the
       latter is the secret), or standard ``AWS_ACCESS_KEY_ID`` /
       ``AWS_SECRET_ACCESS_KEY`` — synthesized into a temp INI file.

    Returns ``(path, is_temp)``.  ``is_temp`` is True when a temporary
    file was written from env vars and the caller must delete it.
    Returns ``(None, False)`` when no write credentials are available.

    A boto/INI credentials file is needed (rather than relying on env
    vars at push time) because the DVC S3 remote pins ``credentialpath``
    to the *reader* creds, and an explicit credentialpath wins over the
    boto env-var chain — so a push silently authenticates as the reader
    unless we point credentialpath at the writer file.
    """
    user_write = config.s3_write_creds_path()
    if user_write.exists() and user_write.stat().st_size > 0:
        return user_write, False
    legacy = dvc_dir / "s3_write_creds"
    if legacy.exists() and legacy.stat().st_size > 0:
        return legacy, False

    key_id = (os.environ.get("LSMS_S3_WRITE_KEY_ID")
              or os.environ.get("AWS_ACCESS_KEY_ID"))
    secret = (os.environ.get("LSMS_S3_WRITE_KEY")
              or os.environ.get("AWS_SECRET_ACCESS_KEY"))
    if key_id and secret:
        tmp = tempfile.NamedTemporaryFile(
            "w", suffix=".ini", prefix="lsms_s3_write_", delete=False)
        tmp.write(f"[default]\naws_access_key_id = {key_id}\n"
                  f"aws_secret_access_key = {secret}\n")
        tmp.close()
        return Path(tmp.name), True

    return None, False


@contextmanager
def _s3_writer_credentialpath(remote: str | None, dvc_dir: Path):
    """Temporarily point an S3 remote's ``credentialpath`` at the writer creds.

    The DVC remote config pins ``credentialpath`` to the read-only
    ``s3_creds``; ``dvc push`` therefore authenticates as the reader and
    fails with ``AccessDenied`` even when writer credentials exist.  This
    context manager resolves the writer creds (see
    :func:`_resolve_write_credentialpath`) and applies them via a *local*
    config override (``.dvc/config.local``, git-ignored) for the duration
    of the block, snapshotting and fully restoring the prior state so the
    committed ``.dvc/config`` is never touched.

    No-op (yields normally) when the target remote is not an S3 remote or
    no writer credentials are available — in which case the push proceeds
    with whatever the existing config provides.
    """
    target = remote or _default_remote(dvc_dir)
    remotes = _parse_dvc_remotes(dvc_dir)
    cfg = remotes.get(target or "", {})
    is_s3 = cfg.get("url", "").startswith("s3://")

    write_path: Path | None = None
    is_temp = False
    if is_s3 and target:
        write_path, is_temp = _resolve_write_credentialpath(dvc_dir)

    if not write_path:
        yield
        return

    config_local = dvc_dir / "config.local"
    had_local = config_local.exists()
    prior = config_local.read_text(encoding="utf-8") if had_local else None
    try:
        _run_dvc_with_lock_retry(
            [*_dvc_cmd(), "remote", "modify", "--local",
             target, "credentialpath", str(write_path)],
            cwd=str(dvc_dir.parent), timeout=60,
        )
        logger.info("Using S3 writer credentials for push to %r", target)
        yield
    finally:
        # Restore .dvc/config.local to its exact prior state.
        if prior is not None:
            config_local.write_text(prior, encoding="utf-8")
        elif config_local.exists():
            config_local.unlink()
        if is_temp:
            try:
                os.unlink(write_path)
            except OSError:
                pass


def push_to_cache(path: str | Path,
                  remote: str | None = None,
                  dvc_add: bool = True) -> bool:
    """Push a local data file to a DVC remote.

    Runs ``dvc add`` on the file (creating a ``.dvc`` pointer), then
    ``dvc push`` to upload it to the remote.  Requires write access to
    the target remote.

    Parameters
    ----------
    path : str or Path
        Relative path like ``Uganda/2013-14/Data/GSEC1.dta``.
        Interpreted relative to the countries directory.
    remote : str, optional
        DVC remote name to push to.  Defaults to the ``core.remote``
        configured in ``.dvc/config``.
    dvc_add : bool
        If True (default), run ``dvc add`` before pushing.  Set to
        False if the file is already DVC-tracked.

    Returns
    -------
    bool
        True if the push succeeded.
    """
    path = Path(path)
    abs_path = _COUNTRIES_DIR / path

    if not abs_path.exists():
        logger.error("Cannot push non-existent file: %s", abs_path)
        return False

    if not _check_write_access(remote):
        return False

    try:
        if dvc_add:
            result = _run_dvc_with_lock_retry(
                [*_dvc_cmd(), "add", str(abs_path)],
                cwd=str(_COUNTRIES_DIR), timeout=_dvc_timeout(),
            )
            if result.returncode != 0:
                logger.error("dvc add failed: %s", result.stderr.strip())
                return False
            logger.info("dvc add: %s", abs_path)

        push_cmd = [*_dvc_cmd(), "push", str(abs_path) + ".dvc"]
        if remote:
            push_cmd.extend(["-r", remote])
        with _s3_writer_credentialpath(remote, _COUNTRIES_DIR / ".dvc"):
            result = _run_dvc_with_lock_retry(
                push_cmd,
                cwd=str(_COUNTRIES_DIR), timeout=_dvc_timeout(),
            )
        if result.returncode != 0:
            logger.error("dvc push failed: %s", result.stderr.strip())
            return False

        logger.info("Pushed to cache: %s", path)
        return True
    except (OSError, subprocess.SubprocessError) as exc:
        # subprocess invocation / timeout / dvc binary missing; programmer
        # bugs (TypeError, etc.) propagate.
        logger.error("push_to_cache error: %s", exc)
        return False


def push_to_cache_batch(paths: list[str | Path],
                        remote: str | None = None,
                        dvc_add: bool = True) -> list[Path]:
    """Push multiple local data files to a DVC remote in batch.

    Unlike :func:`push_to_cache`, this runs a single ``dvc add`` and a
    single ``dvc push`` for all files, which is dramatically faster.
    Follows the procedure in CONTRIBUTING.org steps 8--9:
    ``dvc add *.dta`` then ``dvc push``.

    Parameters
    ----------
    paths : list of str or Path
        Relative paths like ``Uganda/2013-14/Data/GSEC1.dta``.
        Interpreted relative to the countries directory.
    remote : str, optional
        DVC remote name to push to.  Defaults to the ``core.remote``
        configured in ``.dvc/config``.
    dvc_add : bool
        If True (default), run ``dvc add`` before pushing.  Set to
        False if the files are already DVC-tracked.

    Returns
    -------
    list[Path]
        Absolute paths of files that were successfully added and pushed.
    """
    if not paths:
        return []

    if not _check_write_access(remote):
        return []

    # Resolve and validate all paths
    abs_paths: list[Path] = []
    for p in paths:
        ap = _COUNTRIES_DIR / Path(p)
        if not ap.exists():
            logger.warning("Skipping non-existent file: %s", ap)
            continue
        abs_paths.append(ap)

    if not abs_paths:
        logger.error("No valid files to push.")
        return []

    try:
        # --- Batched dvc add -----------------------------------------------
        if dvc_add:
            add_cmd = [*_dvc_cmd(), "add"] + [str(p) for p in abs_paths]
            logger.info("dvc add: %d files ...", len(abs_paths))
            result = _run_dvc_with_lock_retry(
                add_cmd,
                cwd=str(_COUNTRIES_DIR),
                timeout=600 + 30 * len(abs_paths),
            )
            if result.returncode != 0:
                logger.error("dvc add (batch) failed: %s",
                             result.stderr.strip())
                return []
            logger.info("dvc add: %d files done.", len(abs_paths))

        # --- Batched dvc push ----------------------------------------------
        dvc_files = [str(p) + ".dvc" for p in abs_paths]
        push_cmd = [*_dvc_cmd(), "push"] + dvc_files
        if remote:
            push_cmd.extend(["-r", remote])
        logger.info("dvc push: %d files ...", len(abs_paths))
        with _s3_writer_credentialpath(remote, _COUNTRIES_DIR / ".dvc"):
            result = _run_dvc_with_lock_retry(
                push_cmd,
                cwd=str(_COUNTRIES_DIR),
                timeout=600 + 60 * len(abs_paths),
            )
        if result.returncode != 0:
            logger.error("dvc push (batch) failed: %s",
                         result.stderr.strip())
            return []
        logger.info("dvc push: %d files done.", len(abs_paths))

        return abs_paths
    except (OSError, subprocess.SubprocessError) as exc:
        # subprocess invocation / timeout / dvc binary missing; programmer
        # bugs (TypeError, etc.) propagate.
        logger.error("push_to_cache_batch error: %s", exc)
        return []


def unpushed_blobs(remote: str | None = None,
                   targets: list[str | Path] | None = None) -> list[str]:
    """Return DVC-tracked paths whose blobs are missing from the remote.

    Wraps ``dvc status --cloud`` (read-only; needs remote *read* access).
    Catches the "``dvc add``ed locally but never ``dvc push``ed" trap,
    where a ``.dvc`` pointer is committed but the blob never reached the
    shared cache — invisible until a build needs the file and fails with
    "No storage files available".

    Parameters
    ----------
    remote : str, optional
        Remote to compare against (defaults to ``core.remote``).
    targets : list of str or Path, optional
        Specific paths (relative to the countries dir, e.g.
        ``Uganda/2013-14/Data/foo.dta``) to check; defaults to the whole
        repository.

    Returns
    -------
    list[str]
        Sorted paths that are out of sync with the remote (need a push).
        Empty when everything tracked is already on the remote.
    """
    cmd = [*_dvc_cmd(), "status", "--cloud", "--json"]
    if remote:
        cmd += ["-r", remote]
    if targets:
        cmd += [str(t) for t in targets]
    result = _run_dvc_with_lock_retry(
        cmd, cwd=str(_COUNTRIES_DIR), timeout=_dvc_timeout(),
        env=_reader_credentials_env(),
    )
    out = (result.stdout or "").strip()
    if not out:
        return []
    try:
        data = json.loads(out)
    except json.JSONDecodeError:
        logger.warning("Could not parse `dvc status --cloud` output: %s",
                       (result.stderr or out)[:200])
        return []
    if isinstance(data, dict):
        return sorted(data.keys())
    return []


def _record_acquired_release(country: str, wave: str,
                             entry: dict | None = None,
                             subdir: str | None = None) -> WaveProvenance | None:
    """Record in ``SOURCE.org`` the release an acquisition just put on disk.

    The acquisition path is the only writer of the HELD release keys
    (``#+CATALOG_IDNO:`` / ``#+CATALOG_DOI:``), and it clears the latest-seen
    trio a re-stamp queued (``#+CATALOG_LATEST_*``), because the newer release
    is now the one held (GH #1114 / #1128).  See
    :func:`lsms_library.provenance.acquired_release`.

    Written only when the download demonstrably put the WHOLE release there:
    nothing failed, and every member was written or verified byte-identical.
    A differing untracked raw file stays unverified/skipped, and cannot be
    used to certify the new held release. Otherwise SOURCE stays unchanged.

    *entry* is the catalog row for the entry, if the caller already has it;
    otherwise it is looked up (for the DOI, title and years).  Returns the
    record written, or ``None``.

    A REFRESH-ONLY acquisition (a ``subdir=`` that already held sidecars;
    GH #1276 red team r2) is recorded only when every held member in the
    subdirectory was verified or replaced from the release: a held file the
    release does not ship blocks it, where in a full acquisition it is only
    named.  Release members outside the held subset were not placed and do
    not block (a ``HELD`` line never claims the whole entry, GH #1283).

    An acquisition confined to ``Data/<subdir>/`` (GH #1276) of an entry
    that is NOT the record's primary one is a secondary entry: it is
    appended to ``#+CATALOG_ID:``, its ``#+CATALOG_HELD:`` line names the
    release acquired and its ``#+CATALOG_LATEST:`` line is cleared (GH
    #1283; see :func:`lsms_library.provenance.held_secondary_entry`); the
    primary's ``#+CATALOG_IDNO:`` / ``#+CATALOG_DOI:`` do not move.  The
    record is returned, and written only if something changed.  Without
    ``subdir=``, acquiring another entry replaces the primary one, as before.

    Under ``subdir=`` the record also gains ``#+CATALOG_SUBDIR: <id>
    <subdir>`` if it lacks it (:func:`provenance.with_catalog_subdir`), on
    the same complete-release gate, so the subdirectory an entry was
    acquired into is what the next acquisition is checked against.
    """
    acq = _ACQUIRED_RELEASES.pop(_receipt_key(country, wave, subdir), None)
    if acq is None or not acq.members:
        logger.warning("%s/%s: no World Bank release was extracted; "
                       "SOURCE.org not updated.", country, wave)
        return None
    if acq.error or acq.skipped:
        why = (f"the download failed ({acq.error})" if acq.error else
               f"{len(acq.skipped)} file(s) already in Data/ were not "
               f"overwritten (e.g. {acq.skipped[0].name}) and may be another "
               "release's")
        logger.warning("%s/%s: %s, so it cannot be said that the directory "
                       "holds %s. SOURCE.org not updated; review the "
                       "unverified files and re-run to record the release.", country, wave, why,
                       acq.idno)
        return None
    # Files the release did NOT ship stay where they are (nothing deletes
    # them): Ethiopia 6161's v03 only renamed a file, so acquiring it leaves
    # v02's eth_plotgeovariables_y5.dta beside Pub_ETH_PlotGeovariables_Y5.
    # The release is still held whole; say what else is there.  The scan is
    # recursive: when it was written, Nigeria/2023-24's Data/ held 0
    # top-level entries and 106 sidecars under subdirectories (``Post Harvest
    # Wave 5/...``), which a top-level listing reported as nothing (red team
    # r1, R5 iii).  The
    # GH1149 compares resolved paths, not basenames: a nested leftover cannot
    # disappear merely because a different directory ships the same name.
    shipped = {p.resolve() for p in acq.members}
    # Under subdir= (GH #1276) the release was confined to Data/<subdir>/, and
    # so is this scan: another entry's files elsewhere in Data/ are not
    # leftovers of this one.
    data_dir = _acquisition_data_dir(country, wave, acq.subdir)
    where = f"Data/{acq.subdir}/" if acq.subdir else "Data/"
    others = sorted(
        str(f.relative_to(data_dir)) for f in data_dir.rglob("*")
        if f.is_file()
        and f.name.removesuffix(".dvc").lower().endswith(
            (".dta", ".csv", ".sav", ".dta.gz"))
        and (f.with_suffix("") if f.suffix == ".dvc" else f).resolve()
        not in shipped)
    if others and acq.refresh_only:
        # A refresh-only acquisition demonstrates only that the HELD SUBSET
        # came from this release, so every held member must have been
        # verified or replaced from it.  A held file it does not ship is a
        # held file of some other release: the subset is not this release's,
        # and the held release does not move (GH #1276 red team r2, #1114).
        # Full mode is the opposite on purpose: there the whole release
        # landed, and a leftover is only named (Ethiopia 6161, GH #1149).
        logger.warning(
            "%s/%s: %s holds %d file(s) that %s does not ship (e.g. %s). A "
            "refresh-only acquisition records the held release only when "
            "every held member was verified or replaced from it, so "
            "SOURCE.org was not updated (GH #1276).", country, wave, where,
            len(others), acq.idno, ", ".join(others[:5]))
        return None
    if others:
        logger.warning("%s/%s: %s also holds %d file(s) (searched "
                       "recursively) that %s does not ship: %s. They "
                       "remain outside the acquired release; check the wave's config does "
                       "not read them (GH #1149).",
                       country, wave, where, len(others), acq.idno,
                       ", ".join(others))
    existing = read_provenance(_COUNTRIES_DIR, country, wave)
    if entry is None or str(entry.get("id")) != acq.catalog_id:
        entry = None
        spec = _COUNTRY_CATALOG.get(country)
        if spec is not None and spec.code:
            entry = next((e for e in _wb_catalog_search(spec.code,
                                                        collection=None)
                          if str(e["id"]) == acq.catalog_id), None)
    entry = entry or {}
    same = str(entry.get("idno") or "").strip() == acq.idno.strip()
    if (acq.subdir is not None and existing.is_worldbank
            and existing.catalog_id != acq.catalog_id):
        # A SECONDARY entry, held in its own subdirectory (GH #1276, the #600
        # pattern).  It joins #+CATALOG_ID:, its #+CATALOG_HELD: line names
        # the release that landed and its #+CATALOG_LATEST: line goes (GH
        # #1283); the primary entry's held release and every other key stay
        # as they were.
        prov = with_catalog_subdir(
            held_secondary_entry(
                existing, acq.catalog_id, acq.idno,
                # The row's DOI is its idno's; a row for another release says
                # nothing (as for the primary, below).
                doi=(entry.get("doi") or None) if same else None),
            acq.catalog_id, acq.subdir)
        logger.info("%s/%s: %s is held in %s as a secondary catalog entry "
                    "beside the primary %s: #+CATALOG_HELD: %s.", country,
                    wave, acq.catalog_id, where, existing.catalog_id,
                    acq.idno)
        if prov is not existing:
            write_provenance(_COUNTRIES_DIR, prov)
        return prov
    ys, ye = entry.get("year_start"), entry.get("year_end")
    prov = acquired_release(
        existing,
        country=country, wave=wave, catalog_id=acq.catalog_id,
        idno=acq.idno,
        # The row's DOI is its idno's; a row for another release says nothing.
        doi=(entry.get("doi") or None) if same else None,
        title=entry.get("title") or None,
        years=(f"{ys}-{ye}" if ys and ye else (str(ys) if ys else None)),
        repository=entry.get("repository") or None,
        url=(f"https://microdata.worldbank.org/index.php/catalog/"
             f"{acq.catalog_id}"),
        method="add-wave")
    if acq.subdir is not None:
        prov = with_catalog_subdir(prov, acq.catalog_id, acq.subdir)
    write_provenance(_COUNTRIES_DIR, prov)
    return prov


def _run_acquisition_missing_code_scan(
    country: str,
    wave: str,
    data_files: list[Path],
    *,
    subdir: str | None = None,
    con: object | None = None,
):
    """Pre-push missing-code scan hook (GH #2160, Ruling 5 of #1983).

    Scans newly landed files before any DVC/S3 push, writes deterministic,
    privacy-safe review artifacts under
    ``data_root() / "missing_code_review" / country / wave`` (never editing
    ``countries/{C}/_/``), and emits a concise human-readable summary.
    Malformed files are recorded in ``summary.json`` rather than aborting
    acquisition; unexpected review-write errors log a warning and continue.
    """
    try:
        from ._acquisition_missing_scan import (
            format_scan_summary,
            scan_and_write_review,
        )
        result = scan_and_write_review(
            country,
            wave,
            data_files,
            countries_dir=_COUNTRIES_DIR,
            subdir=subdir,
        )
        summary_line = format_scan_summary(result)
        logger.info("%s", summary_line)
        if con is not None:
            con.print(f"  {summary_line}")
        else:
            print(summary_line)
        return result
    except Exception as exc:  # noqa: BLE001 -- never abort acquisition or corrupt provenance
        logger.warning(
            "%s/%s: pre-push missing-code scan failed (%s: %s); continuing acquisition.",
            country, wave, type(exc).__name__, exc,
        )
        return None


@_acquisition
def populate_and_push(country: str, wave: str,
                      remote: str | None = None,
                      subdir: str | None = None,
                      add_members: bool = False) -> list[Path]:
    """Download all data files for a wave from WB and push to DVC cache.

    Convenience wrapper that follows the procedure in CONTRIBUTING.org:
    downloads the full Stata zip via the WB NADA API, extracts all data
    files into the ``Data/`` directory, runs a single batched
    ``dvc add`` on all files, then a single batched ``dvc push``.

    Requires both ``wb_api`` read access and write access to a DVC
    remote.

    ``SOURCE.org`` is updated to name the release downloaded, and any
    ``#+CATALOG_LATEST_*`` keys are cleared -- but only when the whole release
    landed (see :func:`_record_acquired_release`) AND every file of it was
    pushed.  The record is written after the push, not before: a release
    that is on disk in one checkout but not on the remote is not held by the
    library -- every other reader reaches the files through DVC -- so
    recording it first would name a release the remote does not have (red
    team r1, R5 i).

    Parameters
    ----------
    country : str
        Country name (directory name), e.g. ``"Uganda"``.
    wave : str
        Wave identifier, e.g. ``"2013-14"``.
    remote : str, optional
        DVC remote to push to.  Defaults to the configured default.
    subdir : str, optional
        Confine the acquisition to ``Data/<subdir>/`` (GH #1276): extract
        there, match existing sidecars only there, and push only those files.
        The entry fetched is the one ``SOURCE.org`` maps to *subdir*
        (``#+CATALOG_SUBDIR:``), else the primary entry when the record lists
        only one.  A record listing several entries and mapping none to
        *subdir* is refused, since it cannot say which to fetch; name the
        entry with :func:`add_wave`.  Every refusal of
        :func:`_check_subdir_acquisition` applies, before any download.
        Into a subdirectory that already holds sidecars the acquisition is
        REFRESH-ONLY: only release members matching a held sidecar there are
        placed and pushed, the rest are reported.  Without ``subdir=``, a
        record that maps its entries to subdirectories is refused.
    add_members : bool
        With ``subdir=`` only: place release members that match no held file
        too -- for a new release that adds files to a holding that is
        COMPLETE.  Never on a partial holding (Malawi's 3819 in ``Panel/``).

    Returns
    -------
    list[Path]
        Paths of files successfully pushed.
    """
    subdir = _normalise_subdir(subdir)
    if add_members and subdir is None:
        raise ValueError("add_members= applies only with subdir=")
    route: dict = {}      # without subdir= the pre-#1276 call
    if subdir is None:
        _refuse_unconfined(country, wave, None)
    else:
        prov = read_provenance(_COUNTRIES_DIR, country, wave)
        held = prov.catalog_ids
        owner = next((i for i, s in _subdir_mapping(country, wave,
                                                    prov).items()
                      if s == subdir), None)
        if owner is None and len(held) > 1:
            raise ValueError(
                f"{country}/{wave} holds {len(held)} catalog entries "
                f"({', '.join(held)}) and no #+CATALOG_SUBDIR: line says "
                f"which one Data/{subdir}/ holds, so populate_and_push cannot "
                "tell which to fetch. Add '#+CATALOG_SUBDIR: <catalog id> "
                f"{subdir}' to Documentation/SOURCE.org, or name the entry: "
                f"add_wave({country!r}, '<catalog id>', wave={wave!r}, "
                f"subdir={subdir!r}, confirm=False).")
        fetch = owner or prov.catalog_id
        _check_subdir_acquisition(country, wave, fetch, subdir, prov)
        route["_subdir"] = subdir
        if _is_refresh_only(country, wave, subdir, add_members):
            route["_refresh_only"] = True
        if fetch is not None and fetch != prov.catalog_id:
            # A secondary entry: route the download to it, as add_wave does.
            route["_source_url"] = ("https://microdata.worldbank.org/"
                                    f"index.php/catalog/{fetch}")
    key = _receipt_key(country, wave, subdir)
    # Use a dummy filename to trigger the download; populate_cache=True
    # extracts everything from the zip.
    _ACQUIRED_RELEASES.pop(key, None)      # this call's, only
    dummy = f"{country}/{wave}/Data/_probe_.dta"
    get_data_file(dummy, populate_cache=True, **route)

    # Acquisition only: extract into the config tree so the caller can
    # `dvc add` what landed.  The read path never reaches this (see
    # _fetch_destination).
    data_dir = _acquisition_data_dir(country, wave, subdir)
    if not data_dir.exists():
        _ACQUIRED_RELEASES.pop(key, None)
        logger.warning("No Data directory after download: %s", data_dir)
        return []

    data_files = _acquired_data_files(country, wave, subdir)
    if not data_files:
        _ACQUIRED_RELEASES.pop(key, None)
        logger.warning("No data files found in %s", data_dir)
        return []

    _run_acquisition_missing_code_scan(country, wave, data_files, subdir=subdir)

    rel_paths = [f.relative_to(_COUNTRIES_DIR) for f in data_files]
    logger.info("Downloaded %d data files for %s/%s; adding to DVC ...",
                len(rel_paths), country, wave)

    try:
        pushed = push_to_cache_batch(rel_paths, remote=remote, dvc_add=True)
    except BaseException:
        _ACQUIRED_RELEASES.pop(key, None)
        raise

    # The held release moves only here and in add_wave (GH #1128) -- and here
    # only once the remote holds every file, so the record never names a
    # release the shared store does not have.
    try:
        expected = {f.resolve() for f in data_files}
        confirmed = {(_COUNTRIES_DIR / Path(p)).resolve() for p in pushed}
    except BaseException:
        _ACQUIRED_RELEASES.pop(key, None)
        raise
    if confirmed == expected:
        _record_acquired_release(country, wave, subdir=subdir)
    else:
        _ACQUIRED_RELEASES.pop(key, None)
        logger.warning("%s/%s: %d of %d file(s) pushed, so the release is not "
                       "recorded in SOURCE.org: it is on disk here but not "
                       "on the remote.  Re-run once the push succeeds.",
                       country, wave, len(pushed), len(rel_paths))
    return pushed


# ---------------------------------------------------------------------------
# Wave discovery and setup
# ---------------------------------------------------------------------------

def _wb_catalog_search(country_code: str,
                       collection: str | None = "lsms",
                       ) -> list[dict]:
    """Query the WB Microdata Library catalog for a country.

    Returns a list of dicts with keys: ``id``, ``idno``, ``title``,
    ``year_start``, ``year_end``, ``url``, ``doi``, ``repository``.

    ``collection=None`` searches every collection, which is what provenance
    resolution needs: a wave we hold may sit outside the ``lsms`` collection.

    The ``doi`` field is what lets us resolve the many ``SOURCE.org`` files
    that record a ``https://doi.org/10.48529/…`` link instead of a
    ``/catalog/{id}`` URL -- the DOI does not encode the numeric id, but the
    catalog row carries both.
    """
    import json
    import urllib.request

    api_key = config.microdata_api_key()
    if not api_key:
        logger.error("No MICRODATA_API_KEY; cannot search WB catalog.")
        return []

    base = "https://microdata.worldbank.org/index.php/api/catalog/search"
    results: list[dict] = []
    page = 1
    page_size = 100

    while True:
        url = f"{base}?ps={page_size}&page={page}&country={country_code}"
        if collection:
            url += f"&collection={collection}"
        req = urllib.request.Request(url)
        req.add_header("X-API-KEY", api_key)
        req.add_header("Accept", "application/json")

        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = json.loads(resp.read())
        except (urllib.error.URLError, OSError, TimeoutError,
                json.JSONDecodeError) as exc:
            # network / HTTP / decode failure; programmer bugs propagate.
            logger.error("WB catalog search failed: %s", exc)
            return results

        result = data.get("result", {})
        rows = result.get("rows", []) or []
        for row in rows:
            sid = str(row.get("id", ""))
            results.append({
                "id": sid,
                "idno": row.get("idno", ""),
                "title": row.get("title", ""),
                "year_start": row.get("year_start", ""),
                "year_end": row.get("year_end", ""),
                "doi": row.get("doi", "") or "",
                "repository": row.get("repositoryid", "") or "",
                "url": (f"https://microdata.worldbank.org"
                        f"/index.php/catalog/{sid}"),
            })

        try:
            found = int(result.get("found", 0))
        except (TypeError, ValueError):
            found = len(results)
        if len(rows) < page_size or len(results) >= found:
            break
        page += 1

    return results


def _wb_catalog_search_many(country_code: str,
                            collections: Sequence[str],
                            ) -> list[dict]:
    """Search several WB collections and union the results.

    Deduplicated on the catalog ``id``: a study can be listed in more than one
    collection, and the same row must not be counted twice.  Order is preserved
    (first collection wins), so the ``lsms`` view of a study -- which is the one
    whose id our ``SOURCE.org`` files record -- takes precedence.

    Note this dedups on the catalog **id**, which does *not* catch a study that
    the WB has catalogued twice under two *different* ids in two repositories
    (Malawi IHS3 is both ``lsms`` 1003 and ``central`` 3016).  Nothing in the
    catalog metadata links those, so the defence against them is the per-country
    ``idno_pattern`` -- see the note above :class:`CountryCatalog`.
    """
    seen: set[str] = set()
    out: list[dict] = []
    for coll in collections:
        for row in _wb_catalog_search(country_code, coll):
            if row["id"] in seen:
                continue
            seen.add(row["id"])
            out.append(row)
    return out


def _local_waves(country: str) -> list[str]:
    """Return the list of wave directories that already exist locally."""
    country_dir = _COUNTRIES_DIR / country
    if not country_dir.is_dir():
        return []
    return sorted(
        d.name for d in country_dir.iterdir()
        if d.is_dir() and re.match(r"\d{4}", d.name)
    )


def _catalog_to_wave_label(entry: dict) -> str:
    """Convert a WB catalog entry to our wave label convention.

    E.g. year_start=2021, year_end=2022 -> ``"2021-22"``.
    """
    ys = str(entry.get("year_start", ""))
    ye = str(entry.get("year_end", ""))
    if ys and ye and ys != ye:
        return f"{ys}-{ye[-2:]}"
    return ys


def wave_provenance(country: str, wave: str) -> WaveProvenance:
    """Return the recorded provenance of one local wave directory.

    A wave with no ``SOURCE.org`` yields a record whose ``source`` is
    ``"unknown"`` -- never a guess.  See :mod:`lsms_library.provenance`.
    """
    return read_provenance(_COUNTRIES_DIR, country, wave)


def local_catalog_ids(country: str) -> dict[str, list[str]]:
    """Map each WB catalog id we hold locally -> the wave dirs holding it.

    The relation is **many-to-many** and both directions are live:

    * one entry, several dirs -- WB id 1001 (``UGA_2005-2009_UNPS``) backs both
      ``Uganda/2005-06/`` and ``Uganda/2009-10/``;
    * one dir, several entries -- ``Malawi/2016-17/`` holds the Fourth
      Integrated Household Survey (2936) in ``Data/Cross_Sectional/`` **and**
      the 2016 round of the Integrated Household Panel Survey, as re-released
      in 3819, in ``Data/Panel/`` (GH #1277).  Reading only the first id
      reported a study we hold as missing (GH #600).
    """
    held: dict[str, list[str]] = {}
    for wave in _local_waves(country):
        prov = read_provenance(_COUNTRIES_DIR, country, wave)
        if not prov.is_worldbank:
            continue
        for cid in prov.catalog_ids:
            held.setdefault(cid, []).append(wave)
    return {k: sorted(v) for k, v in held.items()}


def local_held_idnos(country: str) -> dict[str, set[str]]:
    """Map each catalog id we hold -> the release idnos recorded for it.

    A directory's PRIMARY entry records its release in ``#+CATALOG_IDNO:``;
    each SECONDARY entry in its own ``#+CATALOG_HELD:`` line (GH #1283), so
    both are here.  A secondary with no ``HELD`` line (a hand-written record
    nothing has acquired into) has no recorded release and is absent: whether
    we hold its latest release cannot be judged.  A per-entry line that
    cannot be trusted raises ``ValueError`` naming the wave, rather than
    being read as "no release".
    """
    held: dict[str, set[str]] = {}
    for wave in _local_waves(country):
        prov = read_provenance(_COUNTRIES_DIR, country, wave)
        if not prov.is_worldbank:
            continue
        if prov.idno:
            held.setdefault(prov.catalog_id, set()).add(prov.idno.strip())
        try:
            secondaries = prov.held_releases()
        except CatalogEntryError as exc:
            raise ValueError(f"{country}/{wave}: {exc}") from None
        for cid, rel in secondaries.items():
            held.setdefault(cid, set()).add(rel.idno.strip())
    return held


def local_covered_ids(country: str) -> dict[str, list[str]]:
    """Map each catalog id *covered* by a release we hold -> the dirs covering it.

    Covered is **not** held: ``Tanzania/2008-15/`` holds the Uniform Panel
    Dataset (3814) and none of the files of the four individual NPS rounds (76,
    1050, 2252, 2862) -- but the UPD's ``round`` column carries those four
    rounds' data, which is why ``Country('Tanzania').waves`` exposes four waves
    out of the one directory.  Those entries are neither held nor missing, and
    calling them either is a false claim.

    See ``#+CATALOG_COVERS:`` in :mod:`lsms_library.provenance`.
    """
    covered: dict[str, list[str]] = {}
    for wave in _local_waves(country):
        prov = read_provenance(_COUNTRIES_DIR, country, wave)
        if not prov.is_worldbank:
            continue
        for cid in prov.covers:
            covered.setdefault(cid, []).append(wave)
    return {k: sorted(v) for k, v in covered.items()}


def _logical_wave_labels(country: str) -> set[str]:
    """Wave labels the country *exposes* that are not directories of their own.

    Multi-round folders back several logical waves: ``Tanzania/2008-15/`` backs
    ``2008-09``, ``2010-11``, ``2012-13`` and ``2014-15`` (see
    ``.claude/skills/multi-round-waves.md``).  Those labels name waves we
    genuinely have, so a catalog entry carrying one of them can never honestly
    be reported as a confident ``no`` -- at worst it is ``unknown``.

    This is the structural backstop for GH #600: it fires from the country's own
    ``wave_folder_map``, with nothing to hand-maintain, so the *next* multi-round
    folder someone adds cannot emit a false "missing wave" even if its
    ``SOURCE.org`` never gets a ``#+CATALOG_COVERS:`` line.

    A country whose module cannot be loaded yields an empty set: this refines a
    ``no`` into an ``unknown`` and must never be able to break discovery.
    """
    # ``Country`` reads the *package* config tree, so it can only be asked about
    # the tree this module is pointed at.  When they differ (a test's temp tree),
    # say nothing rather than answer from the wrong tree.
    if Path(_COUNTRIES_DIR) != Path(countries_root()):
        return set()
    try:
        from .country import Country
        # Acquisition: discovery runs on directories not yet wired up (all
        # ten unregistered dirs are in _COUNTRY_CATALOG), so opt in (GH #915).
        waves = set(Country(country, allow_unregistered=True).waves)
    except (ImportError, OSError, KeyError, ValueError, AttributeError) as exc:
        logger.debug("Could not read logical waves for %s: %s", country, exc)
        return set()
    return waves - set(_local_waves(country))


def discover_waves(country: str,
                   collection: str | None = None,
                   ) -> list[dict]:
    """Find WB catalog entries for *country*, flagging which we already hold.

    Matching is done on the **WB catalog id** recorded in each wave's
    ``Documentation/SOURCE.org`` (see :mod:`lsms_library.provenance`), not on
    a wave label reconstructed from the entry's year range.  Label matching
    was wrong in both directions:

    * *False positive* -- ``Nigeria/2018-19/`` holds GHS-Panel Wave 4 (id
      3557), but the Living Standards Survey (id 3827) also spans 2018-2019,
      so it too rendered as the label ``"2018-19"`` and was reported as
      already held.  It is not.
    * *False negative* -- WB id 1001 (``UGA_2005-2009_UNPS``) renders as
      ``"2005-10"``, which matches no directory, so it looked missing even
      though we hold it, split across ``2005-06/`` and ``2009-10/``.

    Each returned dict carries the WB catalog fields plus:

    ``wave``
        Our directory-name convention, derived from the entry's year range.
        Retained for display and for the label fallback below.
    ``local``
        ``bool`` -- ``True`` only when a local wave directory *records* this
        catalog id (or the id of the same study under another repository's id;
        see ``same_study`` in :mod:`lsms_library.catalog_relations`).  Unchanged
        in type and truthiness from previous releases, so existing callers keep
        working: ``covered`` / ``derived`` / ``unknown`` rows all keep
        ``local=False``, because we do not hold their *files*.
    ``local_status``
        ``"yes"`` / ``"stale-release"`` / ``"covered"`` / ``"derived"`` /
        ``"unknown"`` / ``"no"``.
        A ``no`` has to be **earned** -- it is a confident claim that we neither
        hold this study nor anything containing it, and a confident wrong answer
        is worse than an admitted gap (GH #600):

        ``yes``
            A wave dir records this catalog id.
        ``stale-release``
            A wave dir records this catalog id, and the release it records
            holding (``#+CATALOG_IDNO:``) is older than the catalog's latest
            (this row's ``idno``) -- as Nigeria/2023-24 was when it held
            ``v01_M`` of 6410 and the catalog moved to ``v02_M`` (2026-09-16).
            Held (``local=True``), and an
            acquisition target: ``add_wave`` / ``populate_and_push`` fetch the
            newer release (GH #1128).  Judged per ENTRY: the primary on
            ``#+CATALOG_IDNO:``, a secondary on its ``#+CATALOG_HELD:`` line
            (GH #1283) -- Burkina 2021-22's 6277 held at ``v01_M`` reads
            ``stale-release`` when the catalog is at ``v02_M``.  A secondary
            with no ``HELD`` line cannot be judged and reads ``yes``.
        ``covered``
            We do not hold this entry's files, but a release we *do* hold
            subsumes its content -- ``Tanzania/2008-15/`` holds the Uniform
            Panel Dataset (3814), whose ``round`` column carries the four
            individual NPS rounds (76, 1050, 2252, 2862).  Not a gap; not an
            acquisition target.  Declared per-directory with
            ``#+CATALOG_COVERS:``.
        ``derived``
            This entry is built *out of* entries we hold, all of them -- e.g.
            Nigeria 5835 (``NGA_2010-2019_NUPD``), the four GHS-Panel waves we
            hold, harmonized.  Declared in ``catalog_relations.yml``; downgraded
            back to ``no`` automatically if any constituent stops being held.
        ``unknown``
            We cannot say.  Either a directory whose label matches this entry
            has no recorded WB catalog id, or the entry's label is a *logical*
            wave living inside a multi-round folder whose record does not
            account for it.  A structurally incomplete record must never
            masquerade as a complete one.
        ``no``
            Not held, not covered, not derived: a real gap.
    ``local_waves``
        The wave directories that back, cover, or constitute this entry (empty
        for ``no``).
    ``held_idnos``
        The release idnos the dirs holding this entry record for it, as
        primary (``#+CATALOG_IDNO:``) or secondary (``#+CATALOG_HELD:``)
        (sorted; empty where none is recorded, or the entry is not held).
        Compare with the row's ``idno``, the catalog's latest.

    Which WB *collections* are searched is per-country config: the
    ``repositories`` field of :class:`CountryCatalog`, defaulting to
    ``("lsms",)``.  Armenia adds ``central`` and South Africa adds ``datafirst``,
    where their living-standards series are actually published (GH #597).  The
    results are unioned and deduplicated on the catalog id.

    Parameters
    ----------
    country : str
        Country directory name, e.g. ``"Ethiopia"``.
    collection : str, optional
        Search this single collection instead of the country's configured
        ``repositories``.  Escape hatch for exploration; leave it ``None``
        (the default) to get the configured behaviour.

    Returns
    -------
    list[dict]
        Catalog entries sorted by year, annotated with local status.  Empty
        for countries whose data does not come from the WB catalog at all
        (e.g. ``EthiopiaRHS``); those log an explanatory message.
    """
    spec = _COUNTRY_CATALOG.get(country)
    if spec is None:
        logger.error("No WB catalog mapping for %r. Add it to "
                     "_COUNTRY_CATALOG in data_access.py.", country)
        return []
    if not spec.discoverable or not spec.code:
        logger.info("%s is not discoverable via the WB catalog: %s",
                    country, spec.reason or "not a World Bank dataset.")
        return []

    collections = (collection,) if collection else spec.repositories
    entries = [e for e in _wb_catalog_search_many(spec.code, collections)
               if spec.matches(e)]

    aliases = same_study_aliases()

    def canonical_holdings(records):
        # Equivalence applies to BOTH sides of the lookup, including a tree
        # that records an alias instead of the registry's canonical id.
        merged = {}
        for cid, waves in records.items():
            merged.setdefault(aliases.get(cid, cid), set()).update(waves)
        return {cid: sorted(waves) for cid, waves in merged.items()}

    held = canonical_holdings(local_catalog_ids(country))
    # Releases are compared on the EXACT id: an alias is another entry, whose
    # idno differs by construction.
    held_idnos = local_held_idnos(country)
    covered = canonical_holdings(local_covered_ids(country))
    derived = derived_from()

    # Labels we cannot resolve to a catalog id, for two different reasons:
    #  * a wave DIR with no recorded WB id (no SOURCE.org, or a non-WB source);
    #  * a LOGICAL wave with no dir of its own, i.e. one of several rounds
    #    living inside a multi-round folder (Tanzania's 2008-15/) that the
    #    folder's record does not otherwise account for.
    # Both mean "a wave with this label exists locally, but nothing ties it to
    # this catalog entry".  That is an `unknown`, never a `no` (GH #600).
    unresolved = {
        w for w in _local_waves(country)
        if not read_provenance(_COUNTRIES_DIR, country, w).is_worldbank
    } | _logical_wave_labels(country)

    for e in entries:
        e["wave"] = _catalog_to_wave_label(e)
        cid = aliases.get(e["id"], e["id"])
        constituents = [aliases.get(c, c) for c in derived.get(cid, [])]
        e["held_idnos"] = sorted(held_idnos.get(str(e["id"]), ()))
        latest = str(e.get("idno") or "").strip()
        if cid in held:
            e["local"] = True
            # A held entry whose recorded release is not the catalog's latest
            # is still held -- and is a re-acquisition target (GH #1128).
            stale = bool(latest) and any(h != latest for h in e["held_idnos"])
            e["local_status"] = "stale-release" if stale else "yes"
            e["local_waves"] = held[cid]
        elif cid in covered:
            # Content held, files not: a release we hold subsumes this entry.
            e["local"] = False
            e["local_status"] = "covered"
            e["local_waves"] = covered[cid]
        elif constituents and all(c in held for c in constituents):
            # A derived re-release of studies we hold -- ALL of them.  Holding
            # only some is not enough, and then this falls through to `no`.
            e["local"] = False
            e["local_status"] = "derived"
            e["local_waves"] = sorted(
                {w for c in constituents for w in held[c]})
        elif e["wave"] in unresolved:
            # A wave with this label exists, but nothing records what it holds.
            # Do not claim either way.
            e["local"] = False
            e["local_status"] = "unknown"
            e["local_waves"] = [e["wave"]]
        else:
            e["local"] = False
            e["local_status"] = "no"
            e["local_waves"] = []

    return sorted(entries, key=lambda e: str(e.get("year_start", "")))


def _get_console(verbose: bool):
    """Return a ``rich.console.Console`` if *verbose*, else ``None``."""
    if not verbose:
        return None
    try:
        from rich.console import Console
        return Console()
    except ImportError:
        return None


@_acquisition
def add_wave(country: str, catalog_id: str,
             wave: str | None = None,
             confirm: bool = True,
             push: bool = True,
             remote: str | None = None,
             verbose: bool = True,
             subdir: str | None = None,
             add_members: bool = False,
             documentation: bool = True) -> list[Path]:
    """Download a new survey wave from the WB and register it locally.

    Creates the directory structure (``Data/``, ``Documentation/``,
    ``_/``), writes ``SOURCE.org``, downloads the Stata zip, extracts
    all data files, and optionally pushes to the DVC remote.

    ``SOURCE.org`` records the release downloaded as the one held
    (``#+CATALOG_IDNO:`` / ``#+CATALOG_DOI:``) and clears any
    ``#+CATALOG_LATEST_*`` keys -- re-running ``add_wave`` on a wave the
    backfill queued as having a newer release is how that release is acquired
    (GH #1128).  It is written once the whole release has landed (see
    :func:`_record_acquired_release`); everything else the record already
    holds for the same entry is kept.

    Parameters
    ----------
    country : str
        Country directory name, e.g. ``"Ethiopia"``.
    catalog_id : str
        WB Microdata Library catalog ID (the numeric id or the full
        URL).
    wave : str, optional
        Wave label for the directory name, e.g. ``"2021-22"``.  If
        omitted, derived from the catalog entry's year range.
    confirm : bool
        If True (default), print a summary and ask for user
        confirmation before downloading.
    push : bool
        If True (default), run ``dvc add`` + ``dvc push`` after
        extracting the data files.
    remote : str, optional
        DVC remote to push to.
    verbose : bool
        If True (default), show progress spinners and a summary table.
        Requires ``rich`` (degrades to plain logging if unavailable).
    subdir : str, optional
        Acquire into ``Data/<subdir>/`` of the wave and nowhere else (GH
        #1276): the files are extracted there, existing sidecars are matched
        only there, and only those files are pushed.  This is how a wave
        directory holds a second, disjoint catalog entry -- the #600
        pattern, e.g. ``Malawi/2016-17``'s ``Data/Cross_Sectional/`` (2936)
        and ``Data/Panel/`` (3819) -- without touching the files the first
        entry holds when their names coincide.  It must be ONE directory
        name directly inside ``Data/``.  ``SOURCE.org`` records which
        subdirectory holds which entry, one ``#+CATALOG_SUBDIR: <id> <subdir>``
        line per entry; this call writes the line once the release has
        landed, and is refused before any download when the record maps
        *catalog_id* or *subdir* otherwise, or when ``Data/`` holds sidecars
        that no line accounts for (see :func:`_check_subdir_acquisition`).
        Re-acquiring either entry with its own ``subdir=`` is unambiguous.
        When *catalog_id* is not the record's primary entry it is appended to
        ``#+CATALOG_ID:``, its ``#+CATALOG_HELD:`` line records the release
        acquired and its ``#+CATALOG_LATEST:`` line is cleared (GH #1283);
        ``#+CATALOG_IDNO:`` / ``#+CATALOG_DOI:`` keep describing the primary.
        Into a subdirectory that already holds sidecars the acquisition is
        REFRESH-ONLY: only release members matching a held sidecar there are
        placed and pushed; every other member is reported "not placed:
        outside the held subset", and the held release is recorded only when
        every held member was verified or replaced.  ``None`` (the default) is
        the whole of ``Data/``, as before -- except on a record that maps its
        entries to subdirectories (``#+CATALOG_SUBDIR:``), where an
        acquisition without ``subdir=`` is refused.
    add_members : bool
        With ``subdir=`` only: also place release members that match no held
        file -- for a new release that adds files to a holding that is
        COMPLETE.  Never on a partial holding: Malawi's ``Panel/`` holds one
        round of 3819, and ``add_members=True`` would import the other three.
    documentation : bool
        Fetch published catalog documents separately after raw acquisition
        (default True). Failures are explicitly reported in
        ``Documentation/DOCUMENTS-{catalog_id}.json`` and do not change raw
        release success, held provenance or this function's raw-file return.

    Returns
    -------
    list[Path]
        Paths of data files that were downloaded (and pushed, if
        *push* is True).
    """
    import time

    subdir = _normalise_subdir(subdir)      # refuse before any download
    if add_members and subdir is None:
        raise ValueError("add_members= applies only with subdir=")
    con = _get_console(verbose)

    def status(msg):
        """Context manager: rich spinner when verbose, no-op otherwise."""
        if con is not None:
            return con.status(msg, spinner="dots")
        import contextlib
        return contextlib.nullcontext()

    def log(msg, style=""):
        if con is not None:
            con.print(f"  {msg}", style=style)
        else:
            logger.info(msg)

    # --- Resolve catalog ID -------------------------------------------------
    m = re.search(r'(\d+)', str(catalog_id))
    if not m:
        logger.error("Cannot parse catalog ID from %r", catalog_id)
        return []
    cat_id = m.group(1)
    catalog_url = (f"https://microdata.worldbank.org"
                   f"/index.php/catalog/{cat_id}")

    with status(f"Resolving catalog {cat_id} ..."):
        idno = _get_catalog_idno(catalog_url)
    if not idno:
        logger.error("Could not resolve IDNO for catalog %s", cat_id)
        return []
    log(f"IDNO: [bold]{idno}[/bold]")

    # --- Look up the catalog entry (wave label + provenance metadata) --------
    entry: dict | None = None
    spec = _COUNTRY_CATALOG.get(country)
    if spec is not None and spec.code:
        with status("Looking up catalog entry ..."):
            for e in _wb_catalog_search(spec.code, collection=None):
                if str(e["id"]) == cat_id:
                    entry = e
                    break

    if wave is None:
        if entry is not None:
            wave = _catalog_to_wave_label(entry)
        if not wave:
            logger.error("Cannot derive wave label; pass wave= explicitly.")
            return []

    wave_dir = _COUNTRIES_DIR / country / wave
    key = _receipt_key(country, wave, subdir)
    if subdir is not None:
        # Refuse a subdirectory that could overwrite, duplicate or mislabel
        # another entry's files, before anything is downloaded (GH #1276).
        _check_subdir_acquisition(country, wave, cat_id, subdir)
    else:
        # ... and an unconfined acquisition on a record that maps its
        # entries to subdirectories (red team r2).
        _refuse_unconfined(country, wave, cat_id)
    refresh = _is_refresh_only(country, wave, subdir, add_members)

    # --- Confirmation -------------------------------------------------------
    if confirm:
        exists = wave_dir.exists()
        status_note = " (directory already exists)" if exists else ""
        if con is not None:
            from rich.panel import Panel
            from rich.text import Text
            lines = Text()
            lines.append(f"  Country:    {country}\n")
            lines.append(f"  Wave:       {wave}{status_note}\n")
            if subdir is not None:
                lines.append(f"  Into:       Data/{subdir}/ only"
                             + (" (refresh only)" if refresh else "") + "\n")
            lines.append(f"  Catalog:    {catalog_url}\n")
            lines.append(f"  IDNO:       {idno}\n")
            lines.append(f"  Push to S3: {'yes' if push else 'no'}")
            con.print(Panel(lines, title="Add Wave", border_style="blue"))
        else:
            print(f"\n  Country:    {country}")
            print(f"  Wave:       {wave}{status_note}")
            if subdir is not None:
                print(f"  Into:       Data/{subdir}/ only"
                      + (" (refresh only)" if refresh else ""))
            print(f"  Catalog:    {catalog_url}")
            print(f"  IDNO:       {idno}")
            print(f"  Push to S3: {'yes' if push else 'no'}")
        resp = input("\n  Proceed? [y/N] ").strip().lower()
        if resp not in ("y", "yes"):
            log("Aborted.", style="yellow")
            return []

    t0 = time.time()

    # --- Create directory structure -----------------------------------------
    (wave_dir / "Data").mkdir(parents=True, exist_ok=True)
    (wave_dir / "Documentation").mkdir(parents=True, exist_ok=True)
    (wave_dir / "_").mkdir(parents=True, exist_ok=True)

    # Record provenance: the WB catalog *id* this directory came from, so
    # discover_waves() can match on identity instead of guessing from a
    # year-derived label.  Only a NEW file receives a routing record now,
    # without a held release.  Existing records are left byte-identical until
    # successful acquisition; an explicit fetch URL routes a different entry
    # without discarding held or unknown facts first (#1128).
    needs_source_override = (
        _extract_catalog_id(_read_source_url(country, wave) or "") != cat_id)
    if (needs_source_override
            and not source_org_path(_COUNTRIES_DIR, country, wave).exists()):
        existing = read_provenance(_COUNTRIES_DIR, country, wave)
        years = None
        if entry is not None:
            ys, ye = entry.get("year_start"), entry.get("year_end")
            years = f"{ys}-{ye}" if ys and ye else (str(ys) if ys else None)
        routing = acquired_release(
            existing, country=country, wave=wave, catalog_id=cat_id,
            idno=None, title=(entry or {}).get("title") or None,
            years=years, repository=(entry or {}).get("repository") or None,
            url=catalog_url, method="add-wave")
        write_provenance(_COUNTRIES_DIR, routing)
    log(f"Created {country}/{wave}/ directory structure")

    # --- Download -----------------------------------------------------------
    with status(f"Downloading Stata zip from World Bank ..."):
        _ACQUIRED_RELEASES.pop(key, None)  # this call's, only
        dummy = f"{country}/{wave}/Data/_probe_.dta"
        # Without subdir= the call is exactly the pre-#1276 one.
        confine = {"_subdir": subdir} if subdir is not None else {}
        if refresh:
            confine["_refresh_only"] = True
        if needs_source_override:
            # Route this acquisition explicitly without replacing any existing
            # record before the requested release actually lands (#1128).
            get_data_file(dummy, populate_cache=True, _source_url=catalog_url,
                          **confine)
        else:
            get_data_file(dummy, populate_cache=True, **confine)

    data_dir = _acquisition_data_dir(country, wave, subdir)
    data_files = (_acquired_data_files(country, wave, subdir)
                  if data_dir.exists() else [])

    if not data_files:
        _ACQUIRED_RELEASES.pop(key, None)
        logger.warning("No data files found in %s", data_dir)
        return []

    total_bytes = sum(f.stat().st_size for f in data_files)
    log(f"Extracted {len(data_files)} files "
        f"({total_bytes / 1e6:.1f} MB)")

    _run_acquisition_missing_code_scan(
        country, wave, data_files, subdir=subdir, con=con,
    )

    # --- DVC add + push -----------------------------------------------------
    if push:
        rel_paths = [f.relative_to(_COUNTRIES_DIR) for f in data_files]

        with status(f"dvc add ({len(data_files)} files) ..."):
            try:
                pushed = push_to_cache_batch(
                    rel_paths, remote=remote, dvc_add=True)
            except BaseException:
                _ACQUIRED_RELEASES.pop(key, None)
                raise

        elapsed = time.time() - t0

        if pushed:
            log(f"Pushed {len(pushed)} files to S3 "
                f"in {elapsed:.0f}s", style="bold green")
        else:
            log("Push failed -- see log for details", style="bold red")
        result = pushed
    else:
        elapsed = time.time() - t0
        log(f"Downloaded {len(data_files)} files "
            f"(push=False) in {elapsed:.0f}s")
        result = data_files

    # Ledger section 4: a requested push is part of acquisition success, while
    # push=False deliberately records a complete local download.  Neither a
    # failed/partial push nor a same-length list of other files certifies it.
    try:
        expected = {f.resolve() for f in data_files}
        confirmed = {(_COUNTRIES_DIR / Path(p)).resolve() for p in result}
    except BaseException:
        _ACQUIRED_RELEASES.pop(key, None)
        raise
    if not push or confirmed == expected:
        held = _record_acquired_release(country, wave, entry=entry,
                                        subdir=subdir)
        if held is not None and held.catalog_id == cat_id:
            log(f"SOURCE.org: holds {held.idno}")
        elif held is not None:
            log(f"SOURCE.org: holds {idno} of secondary entry {cat_id} "
                f"beside primary {held.catalog_id}")
    else:
        _ACQUIRED_RELEASES.pop(key, None)
        logger.warning(
            "%s/%s: push did not confirm every downloaded file; "
            "SOURCE.org not updated, held release and latest queue kept.",
            country, wave)

    if documentation:
        # Document membership must never enter the raw release completion gate.
        fetch_documentation(country, wave, cat_id, push=push, remote=remote)

    # --- Summary table ------------------------------------------------------
    if con is not None and result:
        from rich.table import Table
        tbl = Table(title=f"{country} {wave}", show_lines=False)
        tbl.add_column("File", style="cyan")
        tbl.add_column("Size", justify="right")
        for f in result:
            size = f.stat().st_size
            if size > 1e6:
                sz = f"{size / 1e6:.1f} MB"
            else:
                sz = f"{size / 1e3:.0f} KB"
            tbl.add_row(f.name, sz)
        tbl.add_section()
        tbl.add_row(f"{len(result)} files",
                    f"{total_bytes / 1e6:.1f} MB total")
        con.print(tbl)

    return result


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def _as_countries_relative(path: Path) -> Path:
    """Normalise the path conventions callers actually use (GH #716).

    ``get_data_file`` is documented as taking a path *relative to the
    countries directory* (``GhanaLSS/1998-99/Documentation/x.pdf``).  But
    :func:`local_tools.get_dataframe` -- the accessor ``CLAUDE.md`` points
    everyone at first -- also accepts the **repo-relative** form
    (``lsms_library/countries/GhanaLSS/.../x.pdf``), which is how paths are
    written in scripts and in every ``CONTENTS.org`` example.  Passing that
    form here used to build ``…/countries/lsms_library/countries/…``, derive
    ``country='lsms_library'``/``wave='countries'``, and return ``None`` for a
    file sitting on disk.

    Accepted, in order:

    * absolute under the countries root -> made relative to it;
    * relative, carrying any trailing run of the countries-root parts as a
      prefix (``lsms_library/countries/X``, ``countries/X``) -> prefix stripped;
    * already countries-relative -> unchanged.

    A path this cannot interpret is returned unchanged, so genuinely
    unavailable files behave exactly as before.  The normalisation is
    **structural**, not existence-based, because the whole point of this
    function is to fetch files that are not on disk yet.
    """
    if path.is_absolute():
        try:
            return path.relative_to(_COUNTRIES_DIR)
        except ValueError:
            return path

    root_parts = _COUNTRIES_DIR.parts
    parts = path.parts
    # Longest match first: strip 'lsms_library/countries' before 'countries'.
    for n in range(min(len(root_parts), len(parts) - 1), 0, -1):
        if parts[:n] == root_parts[-n:]:
            return Path(*parts[n:])
    return path


_L1_PART = re.compile(r"[0-9a-f]{2}")
_L1_REST = re.compile(r"[0-9a-f]{30}")


def _copy_local_l1_blob(intree_path: Path, abs_path: Path) -> Path | None:
    """Materialise ``abs_path`` from an L1 blob already on disk (GH #2024).

    The blob is located from the ``.dvc`` sidecar beside ``intree_path`` in
    either cache layout, flat (DVC 2) or ``files/md5`` (DVC 3), by
    :func:`local_tools._dvc_cache_path`, which reads the sidecar and stats
    the two candidates: no network and no lock, as for ``get_dataframe``.
    The path it returns is served only if it is one of those two layouts
    under the L1 directory, by its lexical path: a sidecar whose md5 is not
    32 lower-case hex digits, or that points outside the cache, is no hit.
    The blob is trusted by its content address, as ``get_dataframe`` trusts
    it; it is not re-hashed.  The copy keeps the file's own name, so its
    extension still selects the parser, and is written beside the target and
    renamed into place, so a concurrent reader never sees a partial file.
    ``None`` when there is no sidecar, no valid blob, or the copy fails.
    """
    try:
        from . import local_tools
        blob = local_tools._dvc_cache_path(intree_path)
        cache = Path(os.path.normpath(local_tools._DVC_CACHE_DIR))
    except (OSError, ValueError, KeyError, ImportError) as e:
        logger.debug("L1 lookup failed for %s: %s", intree_path, e)
        return None
    if blob is None:
        return None
    try:
        parts = Path(os.path.normpath(blob)).relative_to(cache).parts
    except ValueError:
        return None
    if parts[:2] == ("files", "md5"):
        parts = parts[2:]
    if (len(parts) != 2 or not _L1_PART.fullmatch(parts[0])
            or not _L1_REST.fullmatch(parts[1]) or not Path(blob).is_file()):
        return None
    tmp = abs_path.with_name(f".{abs_path.name}.{os.getpid()}.{uuid.uuid4().hex}.part")
    try:
        abs_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(blob, tmp)
        os.replace(tmp, abs_path)
    except OSError as e:
        logger.debug("L1 copy failed for %s: %s", abs_path, e)
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        return None
    return abs_path


def get_data_file(path: str | Path,
                  populate_cache: bool = False, *,
                  _source_url: str | None = None,
                  _subdir: str | None = None,
                  _refresh_only: bool = False) -> Path | None:
    """Obtain a raw data file, trying local -> DVC remotes -> World Bank.

    Parameters
    ----------
    path : str or Path
        Relative path like ``Uganda/2013-14/Data/GSEC1.dta``.
        Interpreted relative to the countries directory.
    populate_cache : bool
        If True and the file is downloaded from the WB, also extract
        all files from the zip (not just the one requested).
    _source_url : str, optional
        Internal acquisition-only routing override. Requires populate_cache
        and the acquisition opt-in context; ordinary reads use SOURCE.org.
        This keeps an existing record intact until add_wave succeeds.
    _subdir : str, optional
        Internal acquisition-only confinement (GH #1276): extract the release
        into ``Data/<_subdir>/`` and match sidecars only there.  Same guard as
        *_source_url*.
    _refresh_only : bool
        Internal, with *_subdir* only: place only release members that match a
        held sidecar there (see :func:`_extract_all_from_zip`).

    Returns
    -------
    Path or None
        Absolute path to the file on local disk, or ``None`` if
        unavailable.
    """
    if _source_url is not None:
        from .local_tools import _ALLOW_INTREE_SOURCES
        if not populate_cache or not _ALLOW_INTREE_SOURCES.get():
            raise ValueError("A source URL override requires acquisition mode")
    if _subdir is not None:
        from .local_tools import _ALLOW_INTREE_SOURCES
        if not populate_cache or not _ALLOW_INTREE_SOURCES.get():
            raise ValueError("A subdir confinement requires acquisition mode")
        _subdir = _normalise_subdir(_subdir)
    if _refresh_only and _subdir is None:
        raise ValueError("A refresh-only acquisition requires a subdir")
    path = _as_countries_relative(Path(path))
    # Read from the config tree if the file is already there (a maintainer
    # checkout with real data in it is a normal working state, and every
    # pre-#831 fetch landed there), but WRITE to data_root().  See
    # _fetch_destination.
    intree_path = _COUNTRIES_DIR / path
    abs_path = _fetch_destination(path, populate_cache)
    target_filename = path.name

    # Parse country/wave from the path
    parts = path.parts
    if len(parts) < 3:
        logger.error("Path too short, expected Country/Wave/Data/file: %s",
                      path)
        return None
    country = parts[0]
    wave = parts[1]

    # 1. Local file already exists -- in the cache, or in the config tree
    #    (where every pre-#831 fetch put it, and where a maintainer's checkout
    #    legitimately holds data).
    for candidate in (abs_path, intree_path):
        if candidate.exists():
            logger.debug("Local hit: %s", candidate)
            return candidate

    # 1b. GH #2024: a tracked file whose L1 blob is already on disk is a
    #     LOCAL hit too, as it is for ``get_dataframe``: no permission check
    #     and no remote operation.  Ordinary reads only; an acquisition keeps
    #     its own route below.
    if not populate_cache and _source_url is None and _subdir is None:
        local = _copy_local_l1_blob(intree_path, abs_path)
        if local is not None:
            logger.info("Local L1 blob: %s", path)
            return local

    perms = permissions(path)
    logger.debug("Permissions: %s", perms)

    # 2. Try DVC (uses whichever remote .dvc/config designates as default).
    #    We gate on whether *any* DVC remote is readable.
    dvc_readable = any(
        level in ("read", "write")
        for resource, level in perms.items()
        if resource != "wb_api"
    )
    if dvc_readable:
        # GH #763: take the SAME lock-free pair ``get_dataframe`` takes --
        # ``_ensure_dvc_pulled`` (parse the sidecar for its md5, then a direct
        # S3 GET of that blob) followed by ``_dvc_cache_path`` (locate the L1
        # blob on disk).  The DVCFileSystem route below does the same job by
        # walking DVC's index over ~10k sidecars on Lustre, which costs ~93 s
        # per call *regardless of file size* and is paid even when the blob is
        # already cached, because ``fs.exists`` walks it too.  The CLAUDE.md
        # access table already describes both readers as sharing one lock-free
        # path; before this they did not.
        #
        # The sidecar lives beside the file in the CONFIG tree (it is reviewed,
        # tracked metadata), so resolution is against ``intree_path`` even
        # though the materialised copy lands under ``data_root()``.
        try:
            from .local_tools import _dvc_cache_path, _ensure_dvc_pulled
            _ensure_dvc_pulled(intree_path)
            blob = _dvc_cache_path(intree_path)
            if blob is not None:
                abs_path.parent.mkdir(parents=True, exist_ok=True)
                # Copy rather than return the blob path directly: the blob is
                # named by its md5 and carries no suffix, and callers (and
                # ``get_dataframe``'s own parser dispatch) key off the
                # extension.  One local copy against ~93 s of index walk.
                shutil.copyfile(blob, abs_path)
                logger.info("Fetched from DVC (sidecar fast path): %s", path)
                return abs_path
        except (OSError, ValueError, KeyError, ImportError) as e:
            logger.debug("DVC sidecar fast path failed: %s", e)

        try:
            # Fallback for a tracked path with no usable sidecar.  Reuse the
            # module-level DVCFS singleton from local_tools rather than
            # constructing a fresh DVCFileSystem here.  Same root, same
            # config; the singleton avoids paying the ~0.5-2s DVC handle
            # construction cost.  See
            # slurm_logs/DESIGN_dvc_layer1_caching.md ("Hot spot 2").
            from .local_tools import DVCFS as fs
            dvc_path = str(path)
            if fs.exists(dvc_path):
                abs_path.parent.mkdir(parents=True, exist_ok=True)
                fs.get_file(dvc_path, str(abs_path))
                logger.info("Fetched from DVC: %s", path)
                return abs_path
        except (OSError, ValueError, KeyError, ImportError) as e:
            # DVC handle / network / config-key issues fall back to WB
            # download.  Programmer bugs (TypeError, AttributeError) propagate.
            logger.debug("DVC fetch failed: %s", e)

    # 3. Try World Bank download
    if "wb_api" not in perms:
        logger.warning("No permissions available to fetch %s", path)
        return None

    # Ordinary reads have no catalog-aware secondary download route: the URL
    # below is the wave's primary, and ZIP extraction matches only a basename.
    # Preserve local/DVC hits above, but never serve a same-named primary file
    # under an explicitly declared secondary component (GH #1276).
    if not populate_cache and _source_url is None:
        prov = read_provenance(_COUNTRIES_DIR, country, wave)
        routes = _subdir_mapping(country, wave, prov)
        component = parts[3] if len(parts) > 3 and parts[2].casefold() == "data" else None
        secondary = next((cid for cid, folder in routes.items()
                          if component is not None
                          and component.casefold() == folder.casefold()
                          and cid != prov.catalog_id), None)
        if secondary is not None:
            logger.warning(
                "%s/%s: refusing World Bank fallback for Data/%s/: this "
                "component belongs to secondary catalog %s, while ordinary "
                "fallback uses primary %s and matches filenames only. Restore "
                "the declared DVC blob, or complete the confined acquisition "
                "layout before explicitly acquiring the secondary entry.",
                country, wave, component, secondary, prov.catalog_id)
            return None

    api_key = config.microdata_api_key()
    if not api_key:
        logger.warning("No MICRODATA_API_KEY set; cannot fetch from "
                        "World Bank.")
        return None

    source_url = (_source_url if _source_url is not None
                  else _read_source_url(country, wave))
    if not source_url:
        logger.warning("No SOURCE.org found for %s/%s", country, wave)
        return None

    if "worldbank.org" not in source_url:
        logger.info("Non-World Bank source for %s/%s, skipping WB download.",
                     country, wave)
        return None

    catalog_id = _extract_catalog_id(source_url)
    if not catalog_id:
        logger.warning("Could not extract catalog ID from %s", source_url)
        return None

    idno = _get_catalog_idno(source_url)
    if not idno:
        logger.warning("Could not resolve idno for catalog %s", catalog_id)
        return None

    parsed = urlparse(source_url)
    api_base = f"{parsed.scheme}://{parsed.netloc}/index.php"

    result = _find_stata_zip_url(api_base, idno, api_key)
    if not result:
        _report_stata_lookup_miss(result, catalog_id, idno, source_url)
        return None

    download_url, zip_filename = result

    if populate_cache:
        # The release's whole scope: Data/, or Data/<subdir>/ (GH #1276).
        data_dir = _acquisition_data_dir(country, wave, _subdir)
        report: dict = {}
        extracted = _extract_all_from_zip(
            download_url, zip_filename, data_dir, api_key, report=report,
            # Without it, the pre-#1276 call.
            **({"refresh_only": True} if _refresh_only else {}))
        _ACQUIRED_RELEASES[_receipt_key(country, wave, _subdir)] = _AcquiredRelease(
            catalog_id=catalog_id, idno=idno, extracted=tuple(extracted),
            skipped=tuple(report["skipped"]), error=report["error"],
            members=tuple(report["members"]), subdir=_subdir,
            refresh_only=_refresh_only,
            not_placed=tuple(report["not_placed"]))
        if report["not_placed"]:
            logger.warning(
                "%s/%s: %d member(s) of %s not placed: outside the held subset "
                "of Data/%s/ (e.g. %s). Nothing was placed, and nothing will "
                "be pushed, for them. Pass add_members=True only when a new "
                "release adds files to a holding that is complete (GH #1276).",
                country, wave, len(report["not_placed"]), idno, _subdir,
                ", ".join(report["not_placed"][:5]))
        if abs_path.exists():
            return abs_path
        for f in report["members"]:
            if f.name.lower() == target_filename.lower():
                return f
        return None
    else:
        abs_path.parent.mkdir(parents=True, exist_ok=True)
        if _download_and_extract(download_url, zip_filename,
                                  target_filename, abs_path, api_key):
            return abs_path
        return None
