"""LSMS Library: a harmonized interface to Living Standards Measurement Study data.

The library provides a uniform API across 40+ LSMS-ISA and related
household surveys from the World Bank Microdata Library.  Its design
principle is to harmonize the *interface*, not the data: surveys differ
in structure, and the library preserves survey-specific detail while
offering a common way to read it.

Typical usage
-------------
Instantiate a :class:`Country` and call its table methods as attributes.
Table names (``food_acquired``, ``household_roster``, ``shocks``, ...)
come from the country's ``data_scheme.yml``.

.. code-block:: python

    import lsms_library as ll

    uga = ll.Country('Uganda')
    uga.waves              # ['2005-06', '2009-10', ...]
    uga.data_scheme        # ['household_roster', 'food_acquired', ...]

    roster = uga.household_roster()    # harmonized DataFrame across waves
    food   = uga.food_expenditures()   # derived from food_acquired
    chars  = uga.household_characteristics()  # derived from household_roster

:class:`Feature` assembles the same table across every country that
declares it, with a ``country`` index level prepended:

.. code-block:: python

    df = ll.Feature('household_roster')()               # every country
    df = ll.Feature('shocks')(['Ethiopia', 'Niger'])    # subset

Returned DataFrames are indexed by some subset of ``(country, t, v, i,
pid, j)`` — wave (``t``), cluster (``v``), household (``i``), person
(``pid``), item (``j``) — depending on the table.

Public API
----------
- :class:`Country` — top-level per-country interface. Exposes ``waves``,
  ``data_scheme``, and one method per table in the scheme. Derived
  tables (``household_characteristics``, ``food_expenditures``,
  ``food_prices``, ``food_quantities``) are dispatched via
  ``__getattr__`` without needing to be in ``data_scheme.yml``.
- :class:`Wave` — single-wave view of a country, used internally by
  :class:`Country` but occasionally handy for debugging.
- :class:`Feature` — cross-country aggregator for a given table name.
  Pass ``provider=fit`` to read a table from a pinned result.
- :class:`Metrology` — saved price and conversion estimates with optional
  views of the original reports.
- ``tools`` (alias for :mod:`lsms_library.local_tools`) — ``get_dataframe``
  for reading ``.dta``/``.csv``/``.parquet`` with local → DVC → WB NADA
  fallback, ``to_parquet`` for writing caches under ``data_root()``, and
  the ``df_data_grabber`` helper used by wave-level scripts.
- :func:`authenticate` — interactive DVC/S3 credential unlock. Usually
  runs automatically on import when a World Bank Microdata API key is
  available.
- :mod:`lsms_library.transformations` — derivation helpers for
  roster-to-characteristics and food-to-expenditures.

Data access and caching
-----------------------
Reads use a fallback chain: local file on disk → DVC filesystem → World
Bank NADA download. Parquet caches are written under ``data_root()``,
which defaults to ``~/.local/share/lsms_library/`` and can be
overridden via ``LSMS_DATA_DIR`` or the ``data_dir`` key in
``~/.config/lsms_library/config.yml``.

By default, country table reads check the cached parquet against the current
build inputs and requested waves. Changes to those inputs trigger a rebuild
on the next read. See the `caching guide
<https://ligon.github.io/LSMS_Library/guide/caching/>`_ for the inputs
covered and the rules for country and wave caches.

Environment variables
---------------------
- ``MICRODATA_API_KEY`` — World Bank Microdata Library API key (also
  readable from ``~/.config/lsms_library/config.yml``). Required for
  direct downloads; also unlocks the S3 read cache at import time.
- ``LSMS_DATA_DIR`` — override the parquet cache root.
- ``LSMS_NO_CACHE`` — set to ``1``, ``true`` or ``yes`` (case-insensitive)
  to bypass country and YAML-wave cache reads and skip the YAML-wave cache write.
- ``LSMS_BUILD_BACKEND=make`` — select the Make build path. Eligible
  country and wave parquets can still be reused.
- ``LSMS_SKIP_AUTH`` — suppress the import-time authentication attempt.
- ``LSMS_BUILD_WORKERS`` — worker processes for a cold wave-parallel build
  (default: the cgroup-visible CPU count, capped at the number of distinct
  build targets and by the memory guard below; ``1`` = the serial path).
  Waves that share a make target build serially in one worker; output is
  byte-identical to serial.  An explicit value may exceed the memory guard
  (warns once) but never the CPU count.
- ``LSMS_BUILD_WORKER_MEM_GB`` — GiB reserved per build worker (default
  ``4``, covering the largest wave script measured at 3.7 GB).  The default
  worker count is capped at ``visible memory // this``, where visible memory
  is the smallest of MemAvailable, the cgroup memory limit and Slurm's
  ``SLURM_MEM_PER_NODE`` / ``SLURM_MEM_PER_CPU`` allocation.
- ``LSMS_MAKE_JOBS`` — make ``-j`` parallelism for source rebuilds
  (default: half the cgroup-visible CPUs -- ``sched_getaffinity`` capped by
  ``SLURM_CPUS_PER_TASK`` / ``SLURM_CPUS_ON_NODE``, GH #764).  A country
  build runs one wave build per job, i.e. that many concurrent large S3
  fetches; set ``LSMS_MAKE_JOBS=1`` to serialize them on hosts where
  concurrent multipart reads are flaky.  Under ``LSMS_BUILD_WORKERS`` it
  is a ceiling on each worker's ``-j``.
- ``LSMS_QUANTITY_DETAIL`` — ``1``, ``true`` or ``yes`` prints example rows
  (household ids, quantities, prices) in the implausible-quantity warnings and
  errors.  By default they give counts only, which keeps logs short.
- ``LSMS_FETCH_ATTEMPTS`` — retry budget (default ``3``) for a single
  blob's S3 fetch on a transient TLS error before falling back to streaming.

Further reading
---------------
- ``CLAUDE.md`` at the repository root for contributor-facing design
  notes, the canonical schema (``lsms_library/data_info.yml``), and the
  list of cross-cutting gotchas.
- ``.claude/skills/add-feature/`` for adding a new table to a country,
  with sub-skills for ``sample``, ``shocks``, ``assets``,
  ``panel-ids``, ``food-acquired``, and ``pp-ph`` (post-planting /
  post-harvest countries).
- ``CONTRIBUTING.org`` for the new-wave workflow.

Data terms of use
-----------------
Underlying microdata must be obtained from the World Bank Microdata
Library (https://microdata.worldbank.org/) under their terms of use.
The library's S3 bucket is a read cache over the authoritative WB NADA
downloads, unlocked automatically when a valid API key is present.
"""

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _get_version

try:
    __version__ = _get_version("LSMS_Library")
except PackageNotFoundError:
    __version__ = "0.0.0"
del _get_version

from pathlib import Path
import os
import warnings

import logging
from sys import stderr
from . import country
from .country import Country, Wave
from .feature import Feature
from .metrology import Metrology
from .catalog import countries, features
# *** `countries` IS THE THIRD SHADOW, AND IT POINTS THE OTHER WAY.  GH #883. ***
#
# `recall` and `derivations` (documented at the rebind site below) are shadows
# the package WINS: both submodules are imported eagerly during `__init__`, so
# the callable is bound last and stays bound.  `countries` is the inverse and
# is strictly worse, because nothing here can lose a race it does not run in:
# `lsms_library/countries/` is a namespace package imported LAZILY, so the
# import system rebinds this attribute LONG AFTER `__init__` has finished --
#
#     import lsms_library as ll
#     ll.countries          # -> the function
#     from lsms_library.countries.GhanaLSS._.ghanalss import derive_...
#     ll.countries          # -> the MODULE.  TypeError on the next call.
#
# That is reachable from ordinary use, not just from inside the package:
# `DerivationRecord.resolve()` imports whatever module the registry names, and
# most registered derivations live in `lsms_library.countries.*`, so resolving
# one silently breaks `ll.countries()` for the rest of the session.  It is also
# invisible to `tests/test_module_shadowing.py::discover_shadowed`, which reads
# the attribute at test time -- before any such import has happened -- and so
# reports a clean bill right up until something triggers it.
#
# A `property` is a DATA descriptor, and a data descriptor on the type beats an
# entry in the instance `__dict__`.  Binding one on this module's own class
# therefore makes the import system's `setattr(lsms_library, "countries", mod)`
# a no-op, and the public callable wins permanently -- the same outcome #883
# chose for `recall`/`derivations`, reached the only way available when the
# competing binding happens after we have stopped running.
#
# `sys.modules["lsms_library.countries"]` is untouched, so every import form
# still resolves: `import lsms_library.countries`,
# `from lsms_library.countries.X.Y import Z`, `importlib.import_module(...)`.
# Only the ATTRIBUTE is pinned.
def _pin_countries_callable() -> None:
    import sys as _sys
    _module = _sys.modules[__name__]
    _callable = countries

    class _Package(type(_module)):
        @property
        def countries(self):
            return _callable

        @countries.setter
        def countries(self, _value):
            # The import system binds the submodule here on first import of
            # `lsms_library.countries`.  Swallow it: `sys.modules` already
            # holds the module, which is what every import form actually reads.
            pass

    _module.__class__ = _Package


_pin_countries_callable()
from .coverage_matrix import coverage
from .currency import currency_for
from .conversion import convert
from . import local_tools as tools
from . import population
from .population import PopulationRecord, population_records
from . import sampling
from .sampling import SamplingRecord, sampling_records
# *** THESE TWO LINES SHADOW A SUBMODULE NAME.  GH #883. ***
#
# `ll.recall` and `ll.derivations` are the public TABLE FUNCTIONS, chosen
# deliberately -- but `lsms_library.recall` and `lsms_library.derivations` are
# also submodules.  Once the callable is bound here, the package ATTRIBUTE wins
# over the submodule for `from <package> import <name>`, which prefers an
# existing attribute.  So:
#
#     from lsms_library import recall          # -> the FUNCTION, not the module
#     from lsms_library import recall as r; r.recall_records
#                                             # -> AttributeError
#
# and that bites CALLERS OUTSIDE THE PACKAGE too, not only modules inside it --
# it is how the trap was hit a second time, from a one-off script.  The forms
# that always give you the module:
#
#     from lsms_library.recall import recall_records, BASIS_LADDER   # by name
#     importlib.import_module("lsms_library.recall")                 # the module
#
# `sys.modules["lsms_library.recall"]` is still the module either way; only the
# attribute is rebound.  INSIDE this package, never write
# `from . import recall` / `from . import derivations` -- import the symbols by
# name instead (`feature.py` does, and survived only because it is imported
# above this line).  tests/test_module_shadowing.py pins all of it: the set of
# shadowed names, the in-package ban, and the escape hatches.
#
# Renaming either the public callables or the submodules would remove the trap;
# both were declined -- the public names are the documented API.
from . import recall as _recall_mod
from .recall import RecallRecord, recall_records
from .recall_table import recall
from . import derivations as _derivations_mod
from .derivations import DerivationRecord, derivation_records
from .derivations import derivations_table as derivations
from . import transformations
from ._fies_coverage_audit import annotate_fies_coverage as fies_item_coverage
from . import visualizations
from .visualizations import population_pyramid, coordinate_map, lorenz_curve
from .dvc_permissions import authenticate
try:
    from dvc.ui import ui as dvc_ui
    from dvc.logger import LoggerHandler, setup as dvc_log_setup
    from functools import wraps
    import sys

    if hasattr(dvc_ui, "rich_console"):
        try:
            dvc_ui.rich_console.file = stderr
        except (AttributeError, ImportError):
            # Defensive against DVC rich-console API drift; programmer bugs
            # (TypeError, NameError) propagate.
            pass
    if hasattr(dvc_ui, "error_console"):
        try:
            dvc_ui.error_console.file = stderr
        except (AttributeError, ImportError):
            # Defensive against DVC rich-console API drift.
            pass
    original_init = LoggerHandler.__init__

    @wraps(original_init)
    def _patched_logger_handler_init(self, stream, *args, **kwargs):
        if stream is sys.stdout:
            stream = stderr
        original_init(self, stream, *args, **kwargs)

    LoggerHandler.__init__ = _patched_logger_handler_init  # type: ignore[assignment]

    dvc_log_setup()
    for logger_name in ("dvc", "dvc_objects", "dvc_data", ""):
        logger_obj = logging.getLogger(logger_name)
        for handler in logger_obj.handlers:
            if isinstance(handler, LoggerHandler) and getattr(handler, "stream", None) is not stderr:
                handler.stream = stderr
except (ImportError, AttributeError):
    # DVC optional or its UI module changed shape; proceed without
    # UI tweaks.  Programmer bugs surface unchanged.
    pass

from .config import s3_creds_path as _s3_creds_path
creds_file = _s3_creds_path()

SKIP_AUTH = os.getenv("LSMS_SKIP_AUTH", "").lower() in {"1", "true", "yes"}

if not SKIP_AUTH and not creds_file.exists():
    # Try non-interactive S3 unlock first.  This only decrypts the local
    # s3_reader_creds.gpg — no network call required.  WB API key validation
    # (which requires a network round-trip to microdata.worldbank.org) is
    # deferred until the first actual data access via permissions() in
    # data_access.py.  This keeps ``import lsms_library`` fast.
    try:
        from .data_access import _auto_unlock_s3 as _unlock
        _unlocked = _unlock()
        if not _unlocked:
            # Local GPG decryption failed or no .gpg file — fall back to
            # interactive passphrase prompt.
            raise RuntimeError("auto-unlock did not produce S3 credentials")
    except (ImportError, RuntimeError, OSError):
        # Auto-unlock skipped (missing dep), failed (no .gpg / bad
        # passphrase / gpg binary missing).  Fall through to interactive
        # authenticate(); programmer bugs propagate.
        try:
            authenticate()
        except (RuntimeError, OSError) as exc:
            # Auth flow failure (network, subprocess, missing creds).
            # Warn but don't crash import.
            warnings.warn(
                f"Automatic DVC authentication failed: {exc}. "
                "Set LSMS_SKIP_AUTH=1 to suppress, or set "
                "MICRODATA_API_KEY for non-interactive access."
            )

# When the user-config creds already exist there is nothing to do: the
# reader passes ``s3_creds_path()`` to ``DVCFileSystem`` itself
# (``local_tools._build_dvcfs``).  Nothing is mirrored into
# ``countries_root()/.dvc/s3_creds`` -- the config tree is read-only at
# runtime (GH #1001), and the ``dvc.api.open()`` wave scripts that copy
# once served are gone (GH #810).

if not SKIP_AUTH:
    # The DVCFS singleton is built when `local_tools` is imported, which is
    # before the branch above can have written the credentials file.  On a
    # first-ever import it was therefore built without explicit S3
    # credentials, leaving it on the `credentialpath` fallback that an
    # ambient AWS environment silently defeats (see
    # `local_tools._s3_explicit_credentials`).  Rebuild it once, now that
    # the file exists.  No-op when the credentials were already present at
    # import time, which is the common path.
    try:
        from .local_tools import refresh_s3_credentials as _refresh_s3
        _refresh_s3()
    except (ImportError, OSError, AttributeError):
        # Best-effort: a failure here leaves the credentialpath fallback,
        # which is what shipped before.
        pass
