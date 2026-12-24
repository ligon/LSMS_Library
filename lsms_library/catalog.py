"""Top-level catalog helpers: enumerate available countries and features.

Public entry points (re-exported from the package root):

- :func:`countries` — names accepted by :class:`lsms_library.Country`.
- :func:`features`  — table names accepted by :class:`lsms_library.Feature`.

Both are config-based (they reflect what's *declared*, i.e. what the
constructors accept), not build-based: a listed country/feature may still
fail at data-access time if its microdata isn't available.  Each is
optionally filterable by the other axis.
"""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

from .paths import countries_root
from .yaml_utils import load_yaml


def _resolves_within(root: Path, name) -> bool:
    """Does ``root / name`` resolve to a path inside the resolved *root*?

    The containment half of the country predicate, shared by
    :func:`_is_country_entry` (hence :func:`countries`) and
    :class:`lsms_library.Country`, which refuses a name failing it as path
    traversal.  Both sides are resolved, so a relative or symlinked root is
    fine (GH #915); an ENTRY that is a symlink to a directory outside the root
    is not, and is neither listed nor accepted (GH #1085, ruling (a),
    2026-12-21).  A symlinked entry whose target stays inside the root passes.
    """
    try:
        return (Path(root) / name).resolve().is_relative_to(Path(root).resolve())
    except (OSError, RuntimeError):   # an unreadable or looping link
        return False


def _is_country_entry(root: Path, name, entries=None) -> bool:
    """Is *name* a non-hidden directory entry directly under *root*?

    The set ``Country(name, allow_unregistered=True)`` accepts.  Exact by
    construction: *name* must be a single path component that appears
    verbatim in ``os.listdir(root)``, so ``'Uganda/2019-20'``, ``'./Uganda'``,
    ``'Uganda/'`` and -- on a case-insensitive filesystem -- ``'uganda'`` are
    not entries even though a directory resolves for each.  It must also
    resolve inside *root* (:func:`_resolves_within`, GH #1085).  *entries* is
    ``os.listdir(root)`` when the caller already holds it.
    """
    if not isinstance(name, str) or not name or name.startswith("."):
        return False
    if Path(name).name != name:
        return False
    if entries is None:
        try:
            entries = os.listdir(root)
        except OSError:
            return False
    return name in entries and (root / name).is_dir() and _resolves_within(root, name)


def _has_data_scheme(root: Path, name: str) -> bool:
    """Does country entry *name* carry a ``_/data_scheme.yml``?"""
    return (root / name / "_" / "data_scheme.yml").exists()


def _is_registered(root: Path, name, entries=None) -> bool:
    """THE registration predicate (GH #915): a country entry under *root*
    whose directory carries a ``_/data_scheme.yml``.

    One composition, so the two readings cannot drift: :func:`_country_dirs`
    (hence :func:`countries`) lists exactly the names it admits, and
    :class:`lsms_library.Country` applies the same two halves in turn --
    :func:`_is_country_entry`, then :func:`_has_data_scheme` unless the caller
    opts in with ``allow_unregistered=True``.
    """
    return _is_country_entry(root, name, entries) and _has_data_scheme(root, name)


@lru_cache(maxsize=1)
def _country_dirs() -> tuple[str, ...]:
    """Country directory names that carry a ``_/data_scheme.yml``.

    This is the REGISTERED list -- what :func:`countries` returns, what
    :class:`lsms_library.Country` suggests near misses from, and exactly the
    set of names ``Country()`` accepts (GH #915, @ligon 2026-10-18): both read
    :func:`_is_registered`.  A directory without ``_/data_scheme.yml`` (staged
    microdata never wired up) is refused with
    :class:`~lsms_library.errors.UnregisteredCountryError` unless the caller
    passes ``allow_unregistered=True``.  Uses ``pathlib`` (not shell globbing)
    so multi-word names like ``"South Africa"`` survive intact.

    Cached for the process; call ``_country_dirs.cache_clear()`` after
    changing ``countries_root()`` (e.g. in tests).  ``Country()`` itself
    checks the filesystem, not this cache.
    """
    root = countries_root()
    entries = os.listdir(root)
    return tuple(n for n in sorted(entries) if _is_registered(root, n, entries))


def _declared_tables(country: str) -> set[str]:
    """The ``Data Scheme`` table names declared in *country*'s data_scheme.yml."""
    f = countries_root() / country / "_" / "data_scheme.yml"
    if not f.exists():
        return set()
    with open(f, encoding="utf-8") as fh:
        data = load_yaml(fh)
    if not isinstance(data, dict):
        return set()
    scheme = data.get("Data Scheme", {})
    return set(scheme) if isinstance(scheme, dict) else set()


@lru_cache(maxsize=1)
def _all_features() -> tuple[str, ...]:
    """Every table name accepted by :class:`lsms_library.Feature`.

    Union of all countries' declared tables, plus auto-derived tables
    (e.g. ``household_characteristics``), minus the dict-valued properties
    (``panel_ids`` / ``updated_ids``) that are not ``Feature``-able.
    """
    # Lazy imports avoid an import cycle (country/feature import the package).
    from .country import JSON_CACHE_METHODS
    from .crop_expenditures import TABLE
    from .feature import _DERIVED_SOURCE

    tables: set[str] = set()
    for c in _country_dirs():
        tables |= _declared_tables(c)
    tables |= {*_DERIVED_SOURCE, TABLE}   # derived features (household_characteristics, food_*)
    tables -= set(JSON_CACHE_METHODS)     # panel_ids / updated_ids: not Feature-able
    return tuple(sorted(tables))


def countries(feature: str | None = None) -> list[str]:
    """List the REGISTERED country names: directories under the config root
    that carry a ``_/data_scheme.yml``.

    This is exactly the set of names :class:`lsms_library.Country` accepts
    (GH #915).  A name with no directory raises ``ValueError`` there, with the
    near misses from this list; a directory that exists but has no
    ``_/data_scheme.yml`` raises
    :class:`~lsms_library.errors.UnregisteredCountryError` (a ``ValueError``)
    -- unless the caller passes ``allow_unregistered=True``, the documented
    opt-in for acquisition / scaffold code working on a directory being built.

    Parameters
    ----------
    feature : str, optional
        Restrict to countries that provide this feature — including
        features auto-derived from a declared source table (e.g.
        ``feature='food_quantities'`` finds countries with ``food_acquired``).

    Returns
    -------
    list[str]
        Sorted country names.

    Raises
    ------
    ValueError
        If *feature* is not a known feature (see :func:`features`).

    Examples
    --------
    >>> import lsms_library as ll
    >>> ll.countries()                       # doctest: +SKIP
    ['Albania', 'Benin', ..., 'Uganda']
    >>> ll.countries(feature='food_acquired')  # doctest: +SKIP
    ['Benin', 'Burkina_Faso', ..., 'Uganda']
    """
    if feature is None:
        return list(_country_dirs())
    valid = _all_features()
    if feature not in valid:
        raise ValueError(
            f"Unknown feature {feature!r}; choose from {list(valid)}"
        )
    from .feature import _discover_countries_for_table
    return sorted(_discover_countries_for_table(feature))


def features(country: str | None = None) -> list[str]:
    """List feature/table names accepted by :class:`lsms_library.Feature`.

    Parameters
    ----------
    country : str, optional
        Restrict to features available for this country — its declared
        tables plus any auto-derived from them.

    Returns
    -------
    list[str]
        Sorted feature names.

    Raises
    ------
    ValueError
        If *country* is not a known country (see :func:`countries`).

    Examples
    --------
    >>> import lsms_library as ll
    >>> ll.features()                  # doctest: +SKIP
    ['assets', 'cluster_features', ..., 'subjective_well_being']
    >>> ll.features(country='Uganda')  # doctest: +SKIP
    ['assets', 'cluster_features', ..., 'shocks']
    """
    if country is None:
        return list(_all_features())
    valid = _country_dirs()
    if country not in valid:
        raise ValueError(
            f"Unknown country {country!r}; choose from {list(valid)}"
        )
    from .country import Country, JSON_CACHE_METHODS
    from . import crop_expenditures
    scheme = Country(country, preload_panel_ids=False).data_scheme
    return sorted({*scheme, *crop_expenditures.listed(country)} - set(JSON_CACHE_METHODS))
